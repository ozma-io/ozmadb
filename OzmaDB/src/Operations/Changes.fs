module OzmaDB.Operations.Changes

open System.Collections.Generic
open OzmaDB.Layout.Types
open OzmaDB.OzmaQL.AST
open OzmaDB.SQL.Query

module SQL = OzmaDB.SQL.AST

type WriteKind =
    | Inserted
    | Updated of Set<SQL.ColumnName>
    | Deleted

type RowChange =
    { Id: int
      Kind: WriteKind
      Before: Map<SQL.ColumnName, SQL.Value>
      After: Map<SQL.ColumnName, SQL.Value> }

let maxRows = 512

// An unknown change supersedes all row-level details for its root in this transaction.
type ChangeSet(watched: ResolvedEntityRef -> Set<SQL.ColumnName> option) =
    let pending = Dictionary<ResolvedEntityRef, ResizeArray<RowChange> option>()
    let mutable count = 0

    member _.Invalidate root =
        lock pending (fun () -> pending.[root] <- None)

    member _.Watched root =
        let precise =
            lock pending (fun () ->
                match pending.TryGetValue root with
                | true, None -> false
                | _ -> count < maxRows)

        if precise then watched root else None

    member _.Add(root, row) =
        lock pending (fun () ->
            match pending.TryGetValue root with
            | true, None -> false
            | _ when count >= maxRows ->
                pending.[root] <- None
                false
            | _, existing ->
                let rows =
                    match existing with
                    | Some rows -> rows
                    | None ->
                        let rows = ResizeArray<RowChange>()
                        pending.Add(root, Some rows)
                        rows

                rows.Add row
                count <- count + 1
                true)

    member _.Count = lock pending (fun () -> pending.Count)

    member _.Snapshot() =
        lock pending (fun () ->
            [| for KeyValue(root, rows) in pending -> root, Option.map (fun (r: ResizeArray<_>) -> r.ToArray()) rows |])

// Keep internal keys out of API results. Their positions follow the ordinary returning columns.
type Capture =
    { Columns: SQL.SelectedColumn[]
      Record: int -> SQL.Value[] -> unit }

let untracked =
    { Columns = [||]
      Record = fun _ _ -> () }

let returningColumn table column =
    SQL.SCExpr(None, SQL.VEColumn { Table = Some table; Name = column })

let private oldName = SQL.SQLName "old"

let rec private shadowsOld =
    function
    | SQL.FJoin join -> shadowsOld join.A || shadowsOld join.B
    | SQL.FTable table ->
        (table.Alias
         |> Option.map (fun alias -> alias.Name)
         |> Option.defaultValue table.Table.Name) = oldName
    | SQL.FTableExpr expr -> Option.exists (fun (alias: SQL.TableAlias) -> alias.Name = oldName) expr.Alias

let updateKind (assignments: SQL.UpdateAssignExpr[]) =
    assignments
    |> Seq.collect (function
        | SQL.UAESet(column, _) -> Seq.singleton column.Name
        | SQL.UAESelect(columns, _) -> columns |> Seq.map (fun column -> column.Name))
    |> Set.ofSeq
    |> Updated

let capture
    (connection: QueryConnection)
    (changes: ChangeSet)
    (entity: ResolvedEntity)
    (table: SQL.OperationTable)
    (from: SQL.FromExpr option)
    (kind: WriteKind)
    (watched: Set<SQL.ColumnName>)
    =
    let target = SQL.operationTableRef table
    // A migration can race with subscription planning. Never emit a column missing in this layout.
    let columns =
        if watched.IsEmpty then
            [||]
        else
            entity.ColumnFields
            |> Map.toSeq
            |> Seq.choose (fun (_, field) ->
                match field.FieldType with
                | FTScalar(SFTReference _ | SFTInt | SFTBool) when watched.Contains field.ColumnName ->
                    Some field.ColumnName
                | _ -> None)
            |> Seq.toArray

    let previous =
        match kind with
        | Updated fields when
            not (Array.isEmpty columns)
            && connection.Connection.PostgreSqlVersion.Major >= 18
            && target.Name <> oldName
            && not (Option.exists shadowsOld from)
            ->
            Array.filter fields.Contains columns
        | _ -> [||]

    let old: SQL.TableRef = { Schema = None; Name = oldName }

    let add id (row: SQL.Value[]) =
        let offset = row.Length - columns.Length - previous.Length
        let read i = row.[offset + i]
        let values = Array.mapi (fun i column -> column, read i) columns |> Map.ofArray

        let before, after =
            match kind with
            | Inserted -> Map.empty, values
            | Deleted -> values, Map.empty
            | Updated fields ->
                // Older servers can only return the post-image. An absent old key forces a full refresh.
                let unchanged = Map.filter (fun name _ -> not (fields.Contains name)) values
                let mutable before = unchanged

                previous
                |> Array.iteri (fun i name -> before <- Map.add name (read (columns.Length + i)) before)

                before, values

        changes.Add(
            entity.Root,
            { Id = id
              Kind = kind
              Before = before
              After = after }
        )

    let mutable precise = true

    let record id row =
        if precise then
            precise <- add id row

    { Columns = Array.append (Array.map (returningColumn target) columns) (Array.map (returningColumn old) previous)
      Record = record }

let coarse (changes: ChangeSet) root =
    let mutable recorded = false

    let record _ _ =
        if not recorded then
            changes.Invalidate root
            recorded <- true

    { untracked with Record = record }

let captureEntry connection (changes: ChangeSet) (entity: ResolvedEntity) table from kind =
    match changes.Watched entity.Root with
    | None -> coarse changes entity.Root
    | Some watched -> capture connection changes entity table from kind watched
