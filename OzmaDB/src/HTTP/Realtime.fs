module OzmaDB.HTTP.Realtime

open System
open System.Net.WebSockets
open System.Text
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks
open Microsoft.AspNetCore.Http
open Microsoft.Extensions.Caching.Memory
open Giraffe
open Newtonsoft.Json
open OzmaDB.API.Realtime
open OzmaDB.API.Types
open OzmaDB.HTTP.Utils

// The browser cannot attach the API's Authorization header to a WebSocket upgrade.
let private tickets =
    new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable 4096L))

let ticket (api: IOzmaDBAPI) =
    let id = Guid.NewGuid().ToString("N")

    let options =
        MemoryCacheEntryOptions(
            Size = Nullable 1L,
            AbsoluteExpirationRelativeToNow = Nullable(TimeSpan.FromSeconds 30.)
        )

    tickets.Set(id, api.Request.Context.Realtime, options) |> ignore
    Task.FromResult(jobJson {| ticket = id |})

let private takeTicket (id: string) =
    lock tickets (fun () ->
        match tickets.TryGetValue id with
        | true, (:? Feed as feed) ->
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

let private stream (socket: WebSocket) (feed: Feed) (cts: CancellationTokenSource) =
    task {
        let ct = cts.Token
        let signal = Channel.CreateBounded<unit>(1)
        let notify () = signal.Writer.TryWrite(()) |> ignore
        let mutable keys: string[] = [||]

        use _subscription =
            feed.Changed.Subscribe(fun changes ->
                match changes with
                | None -> notify ()
                | Some ids when Volatile.Read(&keys) |> Array.exists ids.Contains -> notify ()
                | _ -> ())

        let reader =
            task {
                let buffer = Array.zeroCreate<byte> 65536

                try
                    while not ct.IsCancellationRequested do
                        let! message = receive socket buffer ct

                        if message = "" then
                            cts.Cancel()
                        else
                            let topics = JsonConvert.DeserializeObject<string[]>(message)

                            if
                                isNull topics
                                || topics.Length > 1800
                                || Array.exists (fun (s: string) -> isNull s || s.Length <> 32) topics
                            then
                                cts.Cancel()
                            else
                                Volatile.Write(&keys, topics)
                                notify ()
                finally
                    cts.Cancel()
            }

        let writer =
            task {
                try
                    while not ct.IsCancellationRequested do
                        let! _ = signal.Reader.ReadAsync(ct)
                        let snapshot = feed.Current(Volatile.Read(&keys))

                        let json =
                            JsonConvert.SerializeObject(
                                {| schema = snapshot.Schema
                                   topics = snapshot.Topics |}
                            )

                        do!
                            socket.SendAsync(
                                ArraySegment(Encoding.UTF8.GetBytes json),
                                WebSocketMessageType.Text,
                                true,
                                ct
                            )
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
                        cts.CancelAfter(TimeSpan.FromMinutes 15.)
                        do! stream socket feed cts
                with
                | :? OperationCanceledException
                | :? WebSocketException
                | :? JsonException -> ()

                return Some ctx
        }
