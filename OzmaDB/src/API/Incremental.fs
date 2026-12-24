module OzmaDB.API.Incremental

open System.Collections.Generic
open System.Linq
open System.Threading.Tasks
open OzmaDB.API.Types
open OzmaDB.Operations.Changes
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Arguments
open OzmaDB.OzmaQL.Compile
open OzmaDB.OzmaQL.Query
open OzmaDB.API.RealtimePlan

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.Query

let private rowKey (plan: Plan) (row: ExecutedRow) =
    match plan.Group, row.MainId with
    | Some index, _ -> row.Values.[index].Value
    | None, Some id -> SQL.VInt id
    | _ -> raise Unsupported

let private index (keys: SQL.Value[]) total =
    let positions = Dictionary<SQL.Value, int>(keys.Length)

    keys
    |> Array.iteri (fun i key ->
        match key with
        | SQL.VInt _
        | SQL.VBool _
        | SQL.VNull -> require (positions.TryAdd(key, i))
        | _ -> raise Unsupported)

    { Keys = keys
      Positions = positions
      Total = total }

type private Impact =
    { Keys: HashSet<SQL.Value>
      References: Dictionary<SQL.ColumnRef, HashSet<int>>
      Effect: Effect
      Aggregate: bool }

let private affected (plan: Plan) (changes: Map<ResolvedEntityRef, RowChange[]>) =
    let keys = HashSet<SQL.Value>()
    let refs = Dictionary<SQL.ColumnRef, HashSet<int>>()
    let mutable effect = Projection
    let mutable aggregate = plan.Group.IsSome
    let add key = keys.Add key |> ignore

    let addBoth (row: RowChange) name isGroup =
        let read values =
            let value =
                if name = sqlFunId then
                    SQL.VInt row.Id
                else
                    Map.tryFind name values |> Option.defaultWith (fun () -> raise Unsupported)

            match value with
            | SQL.VNull when not isGroup -> ()
            | SQL.VNull
            | SQL.VInt _
            | SQL.VBool _ -> add value
            | _ -> raise Unsupported

        if row.Kind <> Inserted then
            read row.Before

        if row.Kind <> Deleted then
            read row.After

    for KeyValue(root, rows) in changes do
        let sources = plan.Sources |> Array.filter (fun s -> s.Entity.Root = root)
        require (sources.Length > 0)

        for s in sources do
            for row in rows do
                let relevant =
                    match row.Kind with
                    | Inserted
                    | Deleted -> Some s.Effect
                    | Updated fields ->
                        fields
                        |> Seq.choose (fun field ->
                            match s.Fields.TryGetValue field with
                            | true, usage -> Some usage
                            | _ -> None)
                        |> Seq.fold (fun prev value -> max prev (Some value)) None

                match relevant with
                | None -> ()
                | Some useOfField ->
                    effect <- max effect useOfField

                    match s.Route with
                    | Main when plan.Group.IsSome -> addBoth row plan.Key.Name true
                    | Main -> add (SQL.VInt row.Id)
                    | Children fk ->
                        aggregate <- true
                        addBoth row fk false
                    | Attributes -> ()
                    | Reference parent ->
                        if not (refs.ContainsKey parent) then
                            refs.Add(parent, HashSet())

                        refs.[parent].Add row.Id |> ignore
                    | AllRows -> raise Unsupported

    { Keys = keys
      References = refs
      Effect = effect
      Aggregate = aggregate }

let private orElse a b =
    match a, b with
    | None, value
    | value, None -> value
    | Some x, Some y -> Some(SQL.VEOr(x, y))

// Keep key values in parameters. In particular, a large visible page must not turn
// into a different, very long SQL string for each subscription.
type private Restrictions(view: CompiledViewExpr, args: ArgumentValuesMap) =
    let mutable types = view.Query.Arguments
    let mutable values = args

    let ints column (ids: int[]) =
        if ids.Length = 0 then
            None
        else
            let arg, name, updated =
                addAnonymousArgument (requiredArgument (FTArray SFTInt)) types

            require (not (Map.containsKey (PLocal name) types.Types))
            types <- updated
            values <- Map.add (PLocal name) (FIntArray ids) values
            Some(SQL.VEAny(SQL.VEColumn column, SQL.BOEq, SQL.VEPlaceholder arg.PlaceholderId))

    member _.Keys(column, keys: seq<SQL.Value>) =
        let ids = ResizeArray<int>()
        let mutable predicate = None

        for key in keys do
            match key with
            | SQL.VInt id -> ids.Add id
            | SQL.VNull -> predicate <- orElse predicate (Some(SQL.VEIsNull(SQL.VEColumn column)))
            | SQL.VBool _ ->
                predicate <- orElse predicate (Some(SQL.VEBinaryOp(SQL.VEColumn column, SQL.BOEq, SQL.VEValue key)))
            | _ -> raise Unsupported

        orElse predicate (ints column (ids.ToArray()))

    member _.Related(impact: Impact) =
        impact.References
        |> Seq.fold (fun prev (KeyValue(col, ids)) -> orElse prev (ints col (Seq.toArray ids))) None

    member _.Query(select: SQL.SingleSelectExpr) =
        let expression =
            { view.Query.Expression with
                Tree = SQL.SSelect select }

        { view with
            Query =
                { Expression = expression
                  Arguments = types } },
        values

let private readKeys (ctx: IContext) plan view arguments (impact: Impact) =
    task {
        let filter = Restrictions(view, arguments)
        let marker = filter.Related impact

        let columns =
            [| yield SQL.SCExpr(None, SQL.VEColumn plan.Key)
               match marker with
               | Some affected -> yield SQL.SCExpr(None, affected)
               | None -> () |]

        let keysOnly, args = filter.Query { plan.Select with Columns = columns }
        let sql = "/* realtime keys */ " + keysOnly.Query.Expression.ToSQLString()
        let parameters = prepareArguments keysOnly.Query.Arguments args

        let! rows =
            task {
                try
                    return!
                        ctx.Transaction.Connection.Query.ExecuteQuery sql parameters ctx.CancellationToken
                        <| fun _ rows -> rows.ToArrayAsync(ctx.CancellationToken).AsTask()
                with :? SQL.QueryExecutionException as e ->
                    return raise (UserViewExecutionException(convertQueryExecutionException ctx.Layout e, e))
            }

        return
            rows
            |> Array.map (fun row ->
                if marker.IsSome && row.[1] = SQL.VBool true then
                    impact.Keys.Add row.[0] |> ignore

                row.[0])
    }

let private moves (old: RealtimePage) (page: RealtimePage) =
    if obj.ReferenceEquals(old.Keys, page.Keys) then
        [||]
    else
        [| for i in 0 .. page.Keys.Length - 1 do
               match old.Positions.TryGetValue page.Keys.[i] with
               | true, source when source <> i -> yield [| i; source |]
               | _ -> () |]

let private project (plan: Plan) view arguments keys related visible =
    let filter = Restrictions(view, arguments)
    let direct = filter.Keys(plan.Key, keys)

    let reverse =
        match related with
        | None -> None
        | Some impact ->
            let predicate = filter.Related impact

            match predicate, visible with
            | Some expr, Some page ->
                filter.Keys(plan.Key, page)
                |> Option.map (fun condition -> SQL.VEAnd(expr, condition))
            | _ -> predicate

    let predicate = orElse direct reverse
    let restriction = Option.defaultValue (SQL.VEValue(SQL.VBool false)) predicate

    let where =
        match plan.Select.Where with
        | None -> restriction
        | Some original -> SQL.VEAnd(original, restriction)

    let query, args =
        filter.Query
            { plan.Select with
                Where = Some where
                OrderLimit = SQL.emptyOrderLimitClause }

    query, args, predicate.IsNone

// For unpaged results ordered by their own integer/boolean key, group entry/exit
// needs only the touched groups. SQL determines ordering in every other sorted case.
let private localOrder plan =
    let order = plan.Select.OrderLimit

    if order.Limit.IsSome || order.Offset.IsSome then
        None
    else
        match order.OrderBy with
        | [||] -> Some None
        | [| col |] when sameColumn plan.Key col.Expr -> Some(Some col)
        | _ -> None

let private mergeKeys (old: RealtimePage) (impact: Impact) (rows: SQL.Value[]) order =
    let remaining = HashSet<SQL.Value>(rows)

    let keys =
        [| for key in old.Keys do
               if not (impact.Keys.Contains key) || remaining.Remove key then
                   yield key
           for key in rows do
               if remaining.Remove key then
                   yield key |]

    match order with
    | None -> ()
    | Some(col: SQL.OrderColumn) ->
        let direction = if col.Order = Some SQL.Desc then -1 else 1

        let nullsFirst =
            col.Nulls = Some SQL.NullsFirst || (col.Nulls.IsNone && direction < 0)

        let compareKeys a b =
            match a, b with
            | SQL.VNull, SQL.VNull -> 0
            | SQL.VNull, _ -> if nullsFirst then -1 else 1
            | _, SQL.VNull -> if nullsFirst then 1 else -1
            | SQL.VInt x, SQL.VInt y -> direction * compare x y
            | SQL.VBool x, SQL.VBool y -> direction * compare x y
            | _ -> raise Unsupported

        Array.sortInPlaceWith compareKeys keys

    keys

let private partial
    (ctx: IContext)
    (plan: Plan)
    (old: RealtimePage)
    (impact: Impact)
    (view: CompiledViewExpr)
    arguments
    (run: CompiledViewExpr -> ArgumentValuesMap -> int option -> bool -> Task<ExecutedViewExpr * int option>)
    =
    task {
        let stable = impact.Effect = Projection
        let related = impact.References.Count > 0
        let local = if stable || related then None else localOrder plan
        let pageRead = not stable && local.IsNone

        let! current =
            task {
                if pageRead then
                    let! keys = readKeys ctx plan view arguments impact

                    for key in keys do
                        if not (old.Positions.ContainsKey key) then
                            impact.Keys.Add key |> ignore

                    return index keys None
                else
                    return old
            }

        let targets =
            if local.IsSome then
                impact.Keys |> Seq.toArray
            else
                impact.Keys |> Seq.filter current.Positions.ContainsKey |> Seq.toArray

        let limit = plan.Select.OrderLimit

        let visible =
            if limit.Limit.IsSome || limit.Offset.IsSome then
                Some(current.Keys :> seq<_>)
            else
                None

        let reverse = if related && stable then Some impact else None
        let filtered, args, empty = project plan view arguments targets reverse visible
        let knownCount = if impact.Effect = Membership then None else old.Total
        let! result, total = run filtered args knownCount empty
        let rowKeys = Array.map (rowKey plan) result.Rows

        let page =
            match local with
            | Some order -> index (mergeKeys old impact rowKeys order) total
            | None -> { current with Total = total }

        // A mismatch between the key scan and the restricted projection invalidates the patch.
        let seen = HashSet<SQL.Value>()

        let destinations =
            rowKeys
            |> Array.map (fun key ->
                require (seen.Add key)

                match page.Positions.TryGetValue key with
                | true, pos -> pos
                | _ -> raise Unsupported)

        if local.IsNone then
            require (Array.forall seen.Contains targets)

        let delta =
            { Destinations = destinations
              Moves = moves old page }

        let strategy =
            if empty && stable then "skip"
            elif impact.Aggregate then "aggregate"
            elif pageRead then "page"
            elif related then "related"
            else "row"

        OzmaDB.Metrics.realtimeRefreshed strategy result.Rows.Length
        return result, Some page, Some delta
    }

let internal execute
    (ctx: IContext)
    (planned: Plan option)
    (previous: (Realtime.Snapshot * RealtimePage option) option)
    (snapshot: Realtime.Snapshot)
    (view: CompiledViewExpr)
    arguments
    run
    =
    task {
        let full () =
            task {
                let view =
                    match planned with
                    | Some plan ->
                        let expression =
                            { view.Query.Expression with
                                Tree = SQL.SSelect plan.Select }

                        { view with
                            Query =
                                { view.Query with
                                    Expression = expression } }
                    | None -> view

                let! (result: ExecutedViewExpr), total = run view arguments None false

                if previous.IsSome then
                    OzmaDB.Metrics.realtimeRefreshed "full" result.Rows.Length

                let page =
                    planned
                    |> Option.bind (fun plan ->
                        try
                            Some(index (Array.map (rowKey plan) result.Rows) total)
                        with Unsupported ->
                            None)

                return result, page, None
            }

        match planned, previous with
        | Some plan, Some(before, Some old) ->
            match ctx.Realtime.ChangesSince(before, snapshot) with
            | Some changes ->
                try
                    let impact = affected plan changes
                    return! partial ctx plan old impact view arguments run
                with Unsupported ->
                    return! full ()
            | None -> return! full ()
        | _ -> return! full ()
    }
