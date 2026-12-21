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

type private Baseline =
    { Feed: Feed
      Owner: string
      Language: string
      Theme: string
      Request: UserViewRequest
      Snapshot: Snapshot
      Hash: string
      Rows: string[] }

// Store the query and row fingerprints, not the query results or a live connection.
let private baselines =
    new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable(64L * 1024L * 1024L)))

let private hashes (res: UserViewEntriesResponse) =
    res.Result.Rows
    |> Array.map (fun row ->
        JsonConvert.SerializeObject(row)
        |> Encoding.UTF8.GetBytes
        |> SHA256.HashData
        |> Convert.ToHexString)

let private remember (api: IOzmaDBAPI) (req: UserViewRequest) (res: UserViewEntriesResponse) rows =
    let cursor = Guid.NewGuid().ToString("N")
    let user = api.Request.User

    let state =
        { Feed = api.Request.Context.Realtime
          Owner = user.Saved.Name
          Language = user.Language
          Theme = user.Theme
          Request = req
          Snapshot = res.Realtime
          Hash = res.Info.Hash
          Rows = rows }

    let size =
        2048L
        + int64 rows.Length * 176L
        + int64 (JsonConvert.SerializeObject(req).Length) * 4L

    let opts =
        MemoryCacheEntryOptions(Size = Nullable size, SlidingExpiration = Nullable(TimeSpan.FromMinutes 20.))

    baselines.Set(cursor, state, opts) |> ignore

    match baselines.TryGetValue cursor with
    | true, _ ->
        { res.Realtime with
            Cursor = Some cursor }
    | _ -> res.Realtime

let initialView (api: IOzmaDBAPI) (req: UserViewRequest) =
    task {
        match! api.UserViews.GetUserView req with
        | Ok res when
            not res.Realtime.Topics.IsEmpty
            && (match Map.tryFind (OzmaQLName "realtime") res.Result.Attributes with
                | Some(OzmaDB.SQL.AST.VBool false) -> false
                | _ -> true)
            ->
            let snapshot = remember api req res (hashes res)
            return jobJson { res with Realtime = snapshot }
        | result -> return jobReply result
    }

let private diff (oldRows: string[]) (newRows: string[]) (res: UserViewEntriesResponse) =
    let positions = Collections.Generic.Dictionary<string, int>()
    oldRows |> Array.iteri (fun i hash -> positions.[hash] <- i)
    let moves = ResizeArray<int[]>()
    let rows = ResizeArray<_>()

    newRows
    |> Array.iteri (fun i hash ->
        if i >= oldRows.Length || oldRows.[i] <> hash then
            match positions.TryGetValue hash with
            | true, source -> moves.Add [| i; source |]
            | _ ->
                rows.Add
                    {| index = i
                       row = res.Result.Rows.[i] |})

    {| length = newRows.Length
       moves = moves
       rows = rows
       attributes = res.Result.Attributes
       columnAttributes = res.Result.ColumnAttributes
       argumentAttributes = res.Result.ArgumentAttributes |}

let private refresh (session: Ticket) (current: Snapshot) (cursor: string) ct =
    task {
        let fallback = JsonConvert.SerializeObject({| fallback = cursor |})

        match baselines.TryGetValue cursor with
        | true, (:? Baseline as previous) when
            obj.ReferenceEquals(previous.Feed, session.Feed)
            && previous.Owner = session.Owner
            ->
            let stale =
                previous.Snapshot.Topics
                |> Map.exists (fun key rev ->
                    match Map.tryFind key current.Topics with
                    | Some latest -> latest > rev
                    | None -> false)

            if previous.Snapshot.Schema <> current.Schema || not stale then
                return None
            else
                let mutable response = fallback

                let read (api: IOzmaDBAPI) =
                    task {
                        if
                            obj.ReferenceEquals(api.Request.Context.Realtime, session.Feed)
                            && api.Request.User.Saved.Name = session.Owner
                            && api.Request.Context.SchemaVersion = current.Schema
                        then
                            let req = previous.Request

                            let flags =
                                req.Flags
                                |> Option.map (fun f ->
                                    { f with
                                        DeferRequestLinesNumber = false })

                            match! api.UserViews.GetUserView { req with Flags = flags } with
                            | Ok res when res.Info.Hash = previous.Hash ->
                                let rows = hashes res
                                let patch = diff previous.Rows rows res
                                let snapshot = remember api req res rows

                                if snapshot.Cursor.IsSome then
                                    response <-
                                        JsonConvert.SerializeObject(
                                            {| cursor = cursor
                                               realtime = snapshot
                                               patch = patch |}
                                        )
                            | _ -> ()

                        return jobJson ()
                    }

                do! session.Read previous.Language previous.Theme read ct
                return Some response
        | _ -> return Some fallback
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
                let mutable sent = Set.empty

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
                        sent <- Set.intersect sent active

                        for cursor in Set.difference active sent do
                            match! refresh session snapshot cursor ct with
                            | Some json ->
                                sent <- Set.add cursor sent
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
