module OzmaDB.HTTP.Realtime

open System
open System.Net.WebSockets
open System.Text
open System.Security.Claims
open System.Security.Cryptography
open Newtonsoft.Json.Linq
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks
open Microsoft.AspNetCore.Http
open Microsoft.Extensions.Caching.Memory
open Giraffe
open Newtonsoft.Json
open OzmaDB.OzmaQL.AST
open OzmaDB.API.Realtime
open OzmaDB.API.Types
open OzmaDB.HTTP.Utils

// The browser cannot attach the API's Authorization header to a WebSocket upgrade.
let private tickets =
    new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable 4096L))

type private Ticket =
    { Feed: Feed
      Owner: string
      Expires: DateTimeOffset
      Read: string -> string -> (IOzmaDBAPI -> Task<HttpJobResponse>) -> CancellationToken -> Task<unit> }

let ticket (utils: HttpJobUtils) : HttpHandler =
    fun next ctx ->
        let read = utils.RealtimeReader ctx

        let expires =
            match Int64.TryParse(ctx.User.FindFirstValue "exp") with
            | true, exp -> DateTimeOffset.FromUnixTimeSeconds exp
            | _ -> DateTimeOffset.UtcNow.AddMinutes 15.

        let issue (api: IOzmaDBAPI) =
            let id = Guid.NewGuid().ToString("N")

            let options =
                MemoryCacheEntryOptions(
                    Size = Nullable 1L,
                    AbsoluteExpirationRelativeToNow = Nullable(TimeSpan.FromSeconds 30.)
                )

            let session =
                { Feed = api.Request.Context.Realtime
                  Owner = api.Request.User.Saved.Name
                  Read = read
                  Expires = expires }

            tickets.Set(id, session, options) |> ignore
            Task.FromResult(jobJson {| ticket = id |})

        utils.PerformReadJob issue next ctx

type private Access =
    | Root
    | Role of ResolvedEntityRef option * bool * bool

let private access =
    function
    | RTRoot -> Root
    | RTRole r -> Role(r.Ref, r.CanRead, r.Role.IsSome)

type private Scope =
    { Saved: string * int option * Access
      Effective: string * int option * Access
      Language: string
      Theme: string
      Privileged: bool }

let private scope (api: IOzmaDBAPI) =
    let user = api.Request.User
    let identity (u: RequestUser) = u.Name, u.Id, access u.Type

    { Saved = identity user.Saved
      Effective = identity user.Effective
      Language = user.Language
      Theme = user.Theme
      Privileged = api.Request.IsPrivileged }

type private Baseline =
    { Feed: Feed
      Scope: Scope
      Request: UserViewRequest
      RequestKey: string
      Snapshot: Snapshot
      Hash: string
      Rows: string[]
      Page: RealtimePage option }

// Keep keys and fingerprints rather than open transactions or full original rows.
let private baselines =
    new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable(64L * 1024L * 1024L)))

let private fingerprint row =
    JsonConvert.SerializeObject(row)
    |> Encoding.UTF8.GetBytes
    |> SHA256.HashData
    |> Convert.ToHexString

let private estimatedSize (state: Baseline) =
    let rowSize = if state.Page.IsSome then 288L else 176L
    2048L + int64 state.Rows.Length * rowSize + int64 state.RequestKey.Length * 4L

let private remember (state: Baseline) =
    let cursor = Guid.NewGuid().ToString("N")

    let opts =
        MemoryCacheEntryOptions(
            Size = Nullable(estimatedSize state),
            SlidingExpiration = Nullable(TimeSpan.FromMinutes 20.)
        )

    baselines.Set(cursor, state, opts) |> ignore

    match baselines.TryGetValue cursor with
    | true, _ ->
        { state.Snapshot with
            Cursor = Some cursor }
    | _ -> state.Snapshot

let initialView (api: IOzmaDBAPI) (req: UserViewRequest) =
    task {
        match! api.UserViews.GetRealtimeView req None with
        | Ok view ->
            let res = view.Entries

            if
                res.Realtime.Topics.IsEmpty
                || Map.tryFind (OzmaQLName "realtime") res.Result.Attributes = Some(OzmaDB.SQL.AST.VBool false)
            then
                return jobJson res
            else
                let snapshot =
                    remember
                        { Feed = api.Request.Context.Realtime
                          Scope = scope api
                          Request = req
                          RequestKey = JsonConvert.SerializeObject req
                          Snapshot = res.Realtime
                          Hash = res.Info.Hash
                          Rows = Array.map fingerprint res.Result.Rows
                          Page = view.Page }

                return jobJson { res with Realtime = snapshot }
        | Error error -> return jobError error
    }

type private Advance = { Next: Baseline; Patch: string }

let private advance (previous: Baseline) currentScope (view: RealtimeView) =
    let res = view.Entries
    let values = res.Result.Rows
    let rows = ResizeArray<_>()
    let add i row = rows.Add {| index = i; row = row |}
    let old = previous.Rows

    let hashes, moves =
        match view.Delta, view.Page with
        | Some delta, Some page ->
            let next =
                if values.Length = 0 && delta.Moves.Length = 0 && page.Keys.Length = old.Length then
                    old
                else
                    let result = Array.zeroCreate<string> page.Keys.Length
                    Array.Copy(old, result, min result.Length old.Length)

                    for move in delta.Moves do
                        result.[move.[0]] <- old.[move.[1]]

                    result

            Array.iter2
                (fun i row ->
                    let hash = fingerprint row

                    if next.[i] <> hash then
                        next.[i] <- hash
                        add i row)
                delta.Destinations
                values

            next, delta.Moves
        | _ ->
            let positions = Collections.Generic.Dictionary<string, int>()
            old |> Array.iteri (fun i hash -> positions.[hash] <- i)
            let moves = ResizeArray<int[]>()
            let next = Array.map fingerprint values

            next
            |> Array.iteri (fun i hash ->
                if i >= old.Length || old.[i] <> hash then
                    match positions.TryGetValue hash with
                    | true, source -> moves.Add [| i; source |]
                    | _ -> add i values.[i])

            next, moves.ToArray()

    let patch =
        {| length = hashes.Length
           moves = moves
           rows = rows
           attributes = res.Result.Attributes
           columnAttributes = res.Result.ColumnAttributes
           argumentAttributes = res.Result.ArgumentAttributes |}

    { Next =
        { previous with
            Scope = currentScope
            Snapshot = res.Realtime
            Rows = hashes
            Page = view.Page }
      Patch = JsonConvert.SerializeObject patch }

// Identical pages in multiple tabs may share a refresh, never a cursor. Check both
// the page contents and the revision range: a commit can overlap an initial read.
[<StructuralEquality; NoComparison>]
type private RefreshKey =
    { Feed: Feed
      Scope: Scope
      Request: string
      Hash: string
      Before: Snapshot
      After: Snapshot
      Rows: string[]
      Keys: OzmaDB.SQL.AST.Value[]
      Total: int option }

let private recent =
    new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable(8L * 1024L * 1024L)))

// Two connections can briefly overlap on the same cursor during a reconnect.
// Move acknowledged sources out of the active budget but let a late reader catch up.
let private acknowledge (cursor: string) =
    match baselines.TryGetValue cursor with
    | true, (:? Baseline as state) ->
        let opts =
            MemoryCacheEntryOptions(
                Size = Nullable(estimatedSize state),
                AbsoluteExpirationRelativeToNow = Nullable(TimeSpan.FromSeconds 3.)
            )

        recent.Set(cursor, state, opts) |> ignore
        baselines.Remove cursor
    | _ -> ()

let private baseline (cursor: string) =
    match baselines.TryGetValue cursor with
    | true, value -> true, value
    | _ -> recent.TryGetValue cursor

let private inFlight =
    Collections.Concurrent.ConcurrentDictionary<RefreshKey, Lazy<Task<Advance option>>>()

let private share
    (key: RefreshKey)
    (previous: Baseline)
    (ct: CancellationToken)
    (compute: unit -> Task<Advance option>)
    =
    task {
        let work =
            lazy
                (task {
                    match recent.TryGetValue key with
                    | true, (:? Advance as cached) ->
                        OzmaDB.Metrics.realtimeRefreshed "shared" 0
                        return Some cached
                    | _ ->
                        let! result = compute ()

                        match result with
                        | Some change when change.Next.Snapshot = key.After ->
                            let size =
                                estimatedSize previous
                                + estimatedSize change.Next
                                + int64 change.Patch.Length * 2L

                            let opts =
                                MemoryCacheEntryOptions(
                                    Size = Nullable size,
                                    AbsoluteExpirationRelativeToNow = Nullable(TimeSpan.FromSeconds 1.)
                                )

                            recent.Set(key, change, opts) |> ignore
                        | _ -> ()

                        return result
                })

        let actual = inFlight.GetOrAdd(key, work)

        if obj.ReferenceEquals(work, actual) then
            try
                return! work.Value
            finally
                inFlight.TryRemove key |> ignore
        else
            try
                let! result = actual.Value.WaitAsync(ct)
                OzmaDB.Metrics.realtimeRefreshed "shared" 0
                return result
            with :? OperationCanceledException when not ct.IsCancellationRequested ->
                return! compute ()
    }

let private refresh (session: Ticket) (current: Snapshot) (cursor: string) ct =
    task {
        let fallback = JsonConvert.SerializeObject({| fallback = cursor |})

        match baseline cursor with
        | true, (:? Baseline as previous) when
            obj.ReferenceEquals(previous.Feed, session.Feed)
            && (let name, _, _ = previous.Scope.Saved in name = session.Owner)
            ->
            let stale =
                previous.Snapshot.Topics
                |> Map.exists (fun key rev ->
                    match Map.tryFind key current.Topics with
                    | Some latest -> latest < 0L || latest > rev
                    | None -> false)

            if previous.Snapshot.Schema <> current.Schema || not stale then
                return None
            else
                let mutable response = (fallback, None)

                let read (api: IOzmaDBAPI) =
                    task {
                        if
                            obj.ReferenceEquals(api.Request.Context.Realtime, session.Feed)
                            && api.Request.User.Saved.Name = session.Owner
                            && api.Request.Context.SchemaVersion = current.Schema
                        then
                            let identity = scope api
                            let req = previous.Request

                            let flags =
                                req.Flags
                                |> Option.map (fun f ->
                                    { f with
                                        DeferRequestLinesNumber = false })

                            let page = if identity = previous.Scope then previous.Page else None

                            let compute () =
                                task {
                                    let basis = Some(previous.Snapshot, page)

                                    match! api.UserViews.GetRealtimeView { req with Flags = flags } basis with
                                    | Ok view when view.Entries.Info.Hash = previous.Hash ->
                                        return Some(advance previous identity view)
                                    | _ -> return None
                                }

                            let! change =
                                match page with
                                | None -> compute ()
                                | Some index ->
                                    let topics = previous.Snapshot.Topics |> Map.keys |> Seq.toArray

                                    let key =
                                        { Feed = session.Feed
                                          Scope = identity
                                          Request = previous.RequestKey
                                          Hash = previous.Hash
                                          Before = previous.Snapshot
                                          After =
                                            session.Feed.Current(
                                                topics,
                                                checkpoint = api.Request.Context.RealtimeCheckpoint
                                            )
                                          Rows = previous.Rows
                                          Keys = index.Keys
                                          Total = index.Total }

                                    share key previous api.Request.Context.CancellationToken compute

                            match change with
                            | Some change ->
                                let snapshot = remember change.Next

                                if snapshot.Cursor.IsSome then
                                    let json =
                                        JsonConvert.SerializeObject(
                                            {| cursor = cursor
                                               realtime = snapshot
                                               patch = JRaw(change.Patch) |}
                                        )

                                    response <- json, snapshot.Cursor
                            | None -> ()

                        return jobJson ()
                    }

                do! session.Read previous.Scope.Language previous.Scope.Theme read ct
                return Some response
        | _ -> return Some(fallback, None)
    }

let private takeTicket (id: string) =
    lock tickets (fun () ->
        match tickets.TryGetValue id with
        | true, (:? Ticket as feed) ->
            tickets.Remove id
            Some feed
        | _ -> None)

let private receive (socket: WebSocket) (buffer: byte[]) (ct: CancellationToken) =
    task {
        let mutable count = 0
        let mutable reading = true

        while reading do
            let! frame = socket.ReceiveAsync(ArraySegment(buffer, count, buffer.Length - count), ct)

            if frame.MessageType <> WebSocketMessageType.Text then
                count <- 0
                reading <- false
            else
                count <- count + frame.Count
                reading <- not frame.EndOfMessage

                if reading && count = buffer.Length then
                    raise (WebSocketException())

        return Encoding.UTF8.GetString(buffer, 0, count)
    }

let private stream (socket: WebSocket) (session: Ticket) (cts: CancellationTokenSource) =
    task {
        let ct = cts.Token
        let signal = Channel.CreateBounded<unit>(1)
        let notify () = signal.Writer.TryWrite(()) |> ignore
        let mutable subscription: string[] * string[] = [||], [||]

        use _subscription =
            session.Feed.Changed.Subscribe(fun changes ->
                match changes with
                | None -> notify ()
                | Some ids when Volatile.Read(&subscription) |> fst |> Array.exists ids.Contains -> notify ()
                | _ -> ())

        let reader =
            task {
                let buffer = Array.zeroCreate<byte> 73728

                try
                    while not ct.IsCancellationRequested do
                        let! message = receive socket buffer ct

                        if message = "" then
                            cts.Cancel()
                        else
                            let payload = JToken.Parse message

                            let topics, cursors =
                                match payload with
                                | :? JArray -> payload.ToObject<string[]>(), [||]
                                | :? JObject as obj when obj.["topics"] <> null && obj.["cursors"] <> null ->
                                    obj.["topics"].ToObject<string[]>(), obj.["cursors"].ToObject<string[]>()
                                | _ -> null, null

                            if
                                isNull topics
                                || isNull cursors
                                || cursors.Length > 256
                                || topics.Length > 1800
                                || Array.exists
                                    (fun (s: string) -> isNull s || s.Length <> 32)
                                    (Array.append topics cursors)
                            then
                                cts.Cancel()
                            else
                                Volatile.Write(&subscription, (topics, cursors))
                                notify ()
                finally
                    cts.Cancel()
            }

        let writer =
            task {
                // One outstanding patch per cursor. The next subscription acknowledges
                // application and compares its new baseline with the latest revisions.
                let mutable sent: Map<string, string option> = Map.empty

                try
                    while not ct.IsCancellationRequested do
                        let! _ = signal.Reader.ReadAsync(ct)
                        let keys, cursors = Volatile.Read(&subscription)
                        let snapshot = session.Feed.Current keys

                        let send (json: string) =
                            socket.SendAsync(
                                ArraySegment(Encoding.UTF8.GetBytes json),
                                WebSocketMessageType.Text,
                                true,
                                ct
                            )

                        do!
                            send (
                                JsonConvert.SerializeObject(
                                    {| schema = snapshot.Schema
                                       topics = snapshot.Topics |}
                                )
                            )

                        let active = Set.ofArray cursors
                        // Keep the source for reconnects until the client actually adopts its successor.
                        for KeyValue(cursor, successor) in sent do
                            if not (active.Contains cursor) && Option.exists active.Contains successor then
                                acknowledge cursor

                        sent <- Map.filter (fun cursor _ -> active.Contains cursor) sent

                        for cursor in active |> Seq.filter (fun cursor -> not (sent.ContainsKey cursor)) do
                            match! refresh session snapshot cursor ct with
                            | Some(json, successor) ->
                                sent <- Map.add cursor successor sent
                                do! send json
                            | None -> ()

                        if cursors.Length > 0 then
                            do! Task.Delay(150, ct)
                finally
                    cts.Cancel()
            }

        do! Task.WhenAll(reader :> Task, writer :> Task)
    }

let connect: HttpHandler =
    fun next ctx ->
        task {
            if not ctx.WebSockets.IsWebSocketRequest then
                return! RequestErrors.BAD_REQUEST "WebSocket required" next ctx
            else
                use! socket = ctx.WebSockets.AcceptWebSocketAsync()
                use cts = CancellationTokenSource.CreateLinkedTokenSource(ctx.RequestAborted)
                cts.CancelAfter(TimeSpan.FromSeconds 10.)

                try
                    let! id = receive socket (Array.zeroCreate 32) cts.Token

                    match takeTicket id with
                    | None -> ()
                    | Some feed ->
                        let remaining =
                            min (TimeSpan.FromMinutes 15.) (feed.Expires - DateTimeOffset.UtcNow)

                        if remaining > TimeSpan.Zero then
                            cts.CancelAfter(remaining)
                            do! stream socket feed cts
                with
                | :? OperationCanceledException
                | :? WebSocketException
                | :? JsonException -> ()

                return Some ctx
        }
