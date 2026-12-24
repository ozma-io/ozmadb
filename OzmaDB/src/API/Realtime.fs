module OzmaDB.API.Realtime

open System
open System.Collections.Generic
open OzmaDB.OzmaQL.AST
open OzmaDB.Operations.Changes

module SQL = OzmaDB.SQL.AST

type Snapshot =
    { Schema: int
      Topics: Map<string, int64>
      Cursor: string option }

// Persistent map shared by all reads begun between two publications.
type Checkpoint = private Checkpoint of Map<string, int64>

type private Topic =
    { Id: string
      Root: ResolvedEntityRef
      IsAccount: bool
      mutable TrackedUntil: int64
      mutable Keys: Map<SQL.ColumnName, int64> }

let private users: ResolvedEntityRef = { Schema = funSchema; Name = funUsers }
let private trackFor = 20L * 60L * 1000L

let private changesAccess (row: RowChange) =
    match row.Kind with
    | Deleted -> true
    | Inserted -> false
    | Updated fields ->
        fields
        |> Set.exists (function
            | SQL.SQLName("role_id" | "is_root" | "is_enabled" | "name") -> true
            | _ -> false)

// One feed per database. Never expose entity names or row data on the socket.
type Feed() =
    let roots = Dictionary<ResolvedEntityRef, Topic>()
    let topics = Dictionary<string, Topic>()
    let accounts = Dictionary<int, Topic>()
    let mutable revisions = Map.empty<string, int64>
    let mutable nextSweep = 0L
    let history = Dictionary<struct (string * int64), RowChange[]>()
    let order = Queue<struct (string * int64)>()
    let mutable historyRows = 0
    let changed = Event<Set<string> option>()
    let mutable schema = None

    let topic (index: Dictionary<'key, Topic>) key entity isAccount =
        match index.TryGetValue key with
        | true, t -> t
        | _ ->
            let t =
                { Id = Guid.NewGuid().ToString("N")
                  Root = entity
                  IsAccount = isAccount
                  TrackedUntil = 0L
                  Keys = Map.empty }

            index.Add(key, t)
            topics.Add(t.Id, t)
            revisions <- Map.add t.Id 0L revisions
            t

    let revisionAt checkpoint (t: Topic) =
        match checkpoint with
        | None -> revisions.[t.Id]
        | Some(Checkpoint before) ->
            match Map.tryFind t.Id before with
            | Some revision -> revision
            | None when t.IsAccount ->
                // If this is the first subscription, a role change between the database
                // read and registration has no account topic yet. Force one recheck.
                match roots.TryGetValue users with
                | true, u when (Map.tryFind u.Id before |> Option.defaultValue 0L) < revisions.[u.Id] -> -1L
                | _ -> 0L
            | None -> 0L

    let sweepAccounts now =
        if now >= nextSweep then
            nextSweep <- now + 60000L

            for KeyValue(id, t) in accounts do
                if t.TrackedUntil <= now then
                    accounts.Remove id |> ignore
                    topics.Remove t.Id |> ignore
                    revisions <- Map.remove t.Id revisions

    let append (t: Topic) (rows: RowChange[]) =
        // A missing revision (eviction, cascade, or oversized write) means "read the whole view".
        while historyRows + rows.Length > 4096 do
            let key = order.Dequeue()
            historyRows <- historyRows - history.[key].Length
            history.Remove(key) |> ignore

        let key = struct (t.Id, revisions.[t.Id])
        order.Enqueue key
        history.Add(key, rows)
        historyRows <- historyRows + rows.Length

    member _.Changed = changed.Publish
    member _.Checkpoint = lock roots (fun () -> Checkpoint revisions)

    member _.Snapshot(version, entities: seq<ResolvedEntityRef>, ?account: int, ?checkpoint: Checkpoint) =
        lock roots (fun () ->
            if schema.IsNone then
                schema <- Some version

            let revisions =
                entities
                |> Seq.map (fun e -> let t = topic roots e e false in t.Id, revisionAt checkpoint t)
                |> Map.ofSeq

            // A role change must wake this account even if its view never reads public.users.
            let revisions =
                match account with
                | Some id when not revisions.IsEmpty ->
                    let now = Environment.TickCount64
                    sweepAccounts now
                    let t = topic accounts id users true
                    t.TrackedUntil <- now + trackFor
                    Map.add t.Id (revisionAt checkpoint t) revisions
                | _ -> revisions

            { Schema = version
              Cursor = None
              Topics = revisions })

    member _.Current(keys: string[], ?checkpoint: Checkpoint) =
        lock roots (fun () ->
            { Schema = defaultArg schema 0
              Cursor = None
              Topics =
                keys
                |> Seq.map (fun id ->
                    match topics.TryGetValue id with
                    | true, t ->
                        if t.IsAccount then
                            t.TrackedUntil <- Environment.TickCount64 + trackFor

                        id, revisionAt checkpoint t
                    | _ -> id, -1L)
                |> Map.ofSeq })

    // Ordinary HTTP reads also get topics. Only active cursor baselines require row tracking.
    member _.Watch(version, root, columns: Set<SQL.ColumnName>) =
        lock roots (fun () ->
            match roots.TryGetValue root with
            | true, t when schema = Some version ->
                let now = Environment.TickCount64
                t.TrackedUntil <- now + trackFor

                if not columns.IsEmpty then
                    t.Keys <- t.Keys |> Map.filter (fun _ expiry -> expiry > now)

                    for column in columns do
                        if t.Keys.Count < 16 || t.Keys.ContainsKey column then
                            t.Keys <- Map.add column t.TrackedUntil t.Keys
            | _ -> ())

    member _.Watched(version, root) =
        lock roots (fun () ->
            let now = Environment.TickCount64

            match roots.TryGetValue root with
            | true, t when schema = Some version && t.TrackedUntil > now ->
                Some(t.Keys |> Map.filter (fun _ expiry -> expiry > now) |> Map.keys |> Set.ofSeq)
            | _ when root = users && schema = Some version ->
                sweepAccounts now
                if accounts.Count > 0 then Some Set.empty else None
            | _ -> None)

    member _.ChangesSince(previous: Snapshot, current: Snapshot) =
        lock roots (fun () ->
            let mutable complete =
                schema = Some current.Schema
                && current.Schema = previous.Schema
                && current.Topics.Count = previous.Topics.Count

            let mutable count = 0
            let mutable changes = Map.empty

            for KeyValue(id, start) in previous.Topics do
                if complete then
                    match topics.TryGetValue id, Map.tryFind id current.Topics with
                    | (true, t), Some last when start >= 0L && start <= last && last <= revisions.[t.Id] ->
                        if last > start then
                            let rows = ResizeArray<RowChange>()
                            let mutable revision = start

                            while complete && revision < last do
                                revision <- revision + 1L

                                match history.TryGetValue(struct (id, revision)) with
                                | true, batch when count + batch.Length <= maxRows ->
                                    count <- count + batch.Length
                                    rows.AddRange batch
                                | _ -> complete <- false

                            if complete then
                                changes <- Map.add t.Root (rows.ToArray()) changes
                    | _ -> complete <- false

            if complete then Some changes else None)

    member _.Publish(version, changes: ChangeSet) =
        let entries = changes.Snapshot()

        let notify =
            lock roots (fun () ->
                let mutable notify = Set.empty

                let bump (t: Topic) =
                    if not (Set.contains t.Id notify) then
                        revisions <- Map.add t.Id (revisions.[t.Id] + 1L) revisions
                        notify <- Set.add t.Id notify

                for root, rows in entries do
                    if root = users && accounts.Count > 0 then
                        match rows with
                        | Some rows when schema = Some version ->
                            for row in rows do
                                match accounts.TryGetValue row.Id with
                                | true, t when changesAccess row -> bump t
                                | _ -> ()
                        | _ -> Seq.iter bump accounts.Values

                    // Even a first-time reader can have a database snapshot predating this write.
                    let t = topic roots root root false
                    bump t

                    if schema = Some version then
                        Option.iter (append t) rows

                notify)

        if not (Set.isEmpty notify) then
            changed.Trigger(Some notify)

    member _.Migrate(version) =
        lock roots (fun () ->
            schema <- Some version
            roots.Clear()
            accounts.Clear()
            topics.Clear()
            revisions <- Map.empty
            history.Clear()
            order.Clear()
            historyRows <- 0)

        changed.Trigger(None)
