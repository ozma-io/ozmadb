module OzmaDB.API.Realtime

open System
open System.Collections.Generic
open OzmaDB.OzmaQL.AST

type Snapshot =
    { Schema: int
      Topics: Map<string, int64>
      Cursor: string option }

// One feed per database. Never expose entity names or row data on the socket.
type Feed() =
    let ids = Dictionary<ResolvedEntityRef, string>()
    let revisions = Dictionary<string, int64>()
    let changed = Event<Set<string> option>()
    let mutable schema = None

    let topic entity =
        match ids.TryGetValue entity with
        | true, id -> id
        | _ ->
            let id = Guid.NewGuid().ToString("N")
            ids.Add(entity, id)
            revisions.Add(id, 0L)
            id

    member _.Changed = changed.Publish

    member _.Snapshot(version, entities: seq<ResolvedEntityRef>) =
        lock ids (fun () ->
            if schema.IsNone then
                schema <- Some version

            { Schema = version
              Cursor = None
              Topics =
                entities
                |> Seq.map (fun e -> let id = topic e in id, revisions.[id])
                |> Map.ofSeq })

    member _.Current(keys: string[]) =
        lock ids (fun () ->
            { Schema = defaultArg schema 0
              Cursor = None
              Topics =
                keys
                |> Seq.map (fun id ->
                    match revisions.TryGetValue id with
                    | true, rev -> id, rev
                    | _ -> id, -1L)
                |> Map.ofSeq })

    member _.Publish(entities: seq<ResolvedEntityRef>) =
        let notify =
            lock ids (fun () ->
                let mutable notify = Set.empty

                for entity in entities do
                    match ids.TryGetValue entity with
                    | true, id ->
                        revisions.[id] <- revisions.[id] + 1L
                        notify <- Set.add id notify
                    | _ -> ()

                notify)

        if not (Set.isEmpty notify) then
            changed.Trigger(Some notify)

    member _.Migrate(version) =
        lock ids (fun () ->
            schema <- Some version
            ids.Clear()
            revisions.Clear())

        changed.Trigger(None)
