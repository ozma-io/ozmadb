module internal OzmaDB.API.RealtimePlan

open System.Collections.Generic
open System.Runtime.CompilerServices
open OzmaDB.API.Types
open OzmaDB.Layout.Types
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Arguments
open OzmaDB.OzmaQL.Compile

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.Typecheck

// A column can affect the projection, the position on a page, or membership (and the count).
type Effect =
    | Projection
    | Ordering
    | Membership

type Route =
    | Main
    | Reference of SQL.ColumnRef
    | Children of SQL.ColumnName
    | Attributes
    | AllRows

type Source =
    { Entity: ResolvedEntity
      Route: Route
      Fields: Dictionary<SQL.ColumnName, Effect>
      mutable Effect: Effect }

type Plan =
    { Select: SQL.SingleSelectExpr
      Key: SQL.ColumnRef
      Group: int option
      Sources: Source[] }

exception Unsupported

let require condition =
    if not condition then
        raise Unsupported

let private columnTable (col: SQL.ColumnRef) =
    match col.Table with
    | Some table when table.Schema.IsNone -> table.Name
    | _ -> raise Unsupported

// A polymorphic query can read subtype columns through an alias for the root table.
// Keep the lookup with the layout, including physical names chosen by the compiler.
let private columns =
    ConditionalWeakTable<ResolvedEntity, Dictionary<SQL.ColumnName, ResolvedColumnField>>()

let private columnField (layout: Layout) (entity: ResolvedEntity) name =
    let root = layout.FindEntity entity.Root |> Option.get

    let fields =
        columns.GetValue(
            root,
            fun root ->
                let fields = Dictionary<SQL.ColumnName, ResolvedColumnField>()

                let add (e: ResolvedEntity) =
                    for KeyValue(_, field) in e.ColumnFields do
                        fields.[field.ColumnName] <- field

                add root

                for KeyValue(child, _) in root.Children do
                    add (layout.FindEntity child |> Option.get)

                fields
        )

    match fields.TryGetValue name with
    | true, field -> Some field
    | _ -> None

let private keyColumn layout entity name =
    match columnField layout entity name with
    | Some { ValueType = SQL.VTScalar(SQL.STInt | SQL.STBool) } -> true
    | _ -> false

let sameColumn key =
    function
    | SQL.VEColumn col -> key = col
    | _ -> false

let rec private conjuncts =
    function
    | SQL.VEAnd(a, b) -> Seq.append (conjuncts a) (conjuncts b)
    | e -> Seq.singleton e

let private foreignKey (target: SQL.ColumnRef) (where: SQL.ValueExpr option) =
    where
    |> Option.toList
    |> Seq.collect conjuncts
    |> Seq.tryPick (function
        | SQL.VEBinaryOp(SQL.VEColumn a, SQL.BOEq, SQL.VEColumn b) when a = target -> Some b
        | SQL.VEBinaryOp(SQL.VEColumn a, SQL.BOEq, SQL.VEColumn b) when b = target -> Some a
        | _ -> None)

let private idColumn alias : SQL.ColumnRef =
    { Table = Some { Schema = None; Name = alias }
      Name = sqlFunId }

let private simpleSelect (expr: SQL.SelectExpr) =
    match expr.Tree with
    | SQL.SSelect sel when expr.CTEs.IsNone && not sel.Distinct && sel.Locking.IsNone -> sel
    | _ -> raise Unsupported

let private subtypeCheck =
    function
    | None
    | Some(SQL.VEValue(SQL.VBool _)) -> true
    | Some(SQL.VEBinaryOp(SQL.VEColumn { Table = None; Name = name }, SQL.BOEq, SQL.VEValue(SQL.VString _))) ->
        name = sqlFunSubEntity
    | Some(SQL.VEIn(SQL.VEColumn { Table = None; Name = name }, values)) ->
        name = sqlFunSubEntity
        && Array.forall
            (function
            | SQL.VEValue(SQL.VString _) -> true
            | _ -> false)
            values
    | _ -> false

let private entityTable (layout: Layout) =
    function
    | SQL.FTable({ Extra = :? RealEntityAnnotation as ann } as table) ->
        let entity = layout.FindEntity ann.RealEntity |> Option.get
        fromTableName table, entity
    // Explicit left joins use a transparent wrapper for the nullable side. Restricted
    // or user-defined subqueries have different annotations and cannot use this path.
    | SQL.FTableExpr { Lateral = false
                       Alias = Some { Name = alias; Columns = None }
                       Expression = SQL.TESelect({ Extra = :? RealEntityAnnotation as ann } as expr) } ->
        let sel = simpleSelect expr

        match sel.Columns, sel.From with
        | [| SQL.SCAll None |], Some(SQL.FTable table) when
            subtypeCheck sel.Where
            && sel.GroupBy.Length = 0
            && sel.OrderLimit.OrderBy.Length = 0
            && sel.OrderLimit.Limit.IsNone
            && sel.OrderLimit.Offset.IsNone
            ->
            let entity = layout.FindEntity ann.RealEntity |> Option.get
            require (table.Table = compileResolvedEntityRef entity.Root)
            alias, entity
        | _ -> raise Unsupported
    | _ -> raise Unsupported

// Only accept scalar functions whose output is stable for the same inputs. PostgreSQL
// catalog functions can also be volatile, set-returning, or depend on the current session.
let private stableFunction name arity =
    match name with
    | SQL.SQLName "generate_series"
    | SQL.SQLName "row_number" -> false
    | SQL.SQLName "age" -> arity = 2
    | SQL.SQLName("jsonb_build_object" | "jsonb_build_array" | "concat" | "concat_ws" | "to_jsonb") -> true
    | _ -> Map.containsKey name SQL.sqlKnownFunctions

let private temporal =
    function
    | Some(SQL.VTScalar(SQL.STDate | SQL.STDateTime | SQL.STLocalDateTime))
    | Some(SQL.VTArray(SQL.STDate | SQL.STDateTime | SQL.STLocalDateTime)) -> true
    | _ -> false

// Text such as 'today' and 'now' is interpreted at execution time by temporal casts.
let private stableCast (args: QueryArguments) expr target =
    if not (temporal (SQL.findSimpleValueType target)) then
        true
    else
        match expr with
        | SQL.VEValue(SQL.VNull | SQL.VDate _ | SQL.VDateTime _ | SQL.VLocalDateTime _) -> true
        | SQL.VEPlaceholder id ->
            args.Types
            |> Map.exists (fun _ a -> a.PlaceholderId = id && temporal (SQL.findSimpleValueType a.DbType))
        | SQL.VECast(_, typ) -> temporal (SQL.findSimpleValueType typ)
        | _ -> false

let private stabilizePage key (sel: SQL.SingleSelectExpr) =
    let order = sel.OrderLimit

    if
        (order.Limit.IsNone && order.Offset.IsNone)
        || Array.exists (fun (col: SQL.OrderColumn) -> sameColumn key col.Expr) order.OrderBy
    then
        sel
    else
        // The key-only scan and the initial projection can have different query plans.
        // A unique last sort key keeps equal-ranked rows on the same side of a page boundary.
        let tie: SQL.OrderColumn =
            { Expr = SQL.VEColumn key
              Order = None
              Nulls = None }

        { sel with
            OrderLimit =
                { order with
                    OrderBy = Array.append order.OrderBy [| tie |] } }

let private plan (layout: Layout) (view: CompiledViewExpr) =
    let select = simpleSelect view.Query.Expression
    require (view.Pragmas.IsEmpty && view.SingleRowQuery.CTEs.IsNone)
    require (select.Columns.Length = view.Columns.Length)
    let sources = ResizeArray<Source>()
    let aliases = Dictionary<SQL.TableName, Source>()

    let source entity route effect =
        let item =
            { Entity = entity
              Route = route
              Fields = Dictionary()
              Effect = effect }

        sources.Add item
        item

    let lookup alias =
        match aliases.TryGetValue alias with
        | true, s -> s
        | _ -> raise Unsupported

    let mark (s: Source) name effect =
        // A physical generated column may depend on additional fields. Its SQL name alone
        // cannot prove that an update is irrelevant.
        require (
            name = sqlFunId
            || name = sqlFunSubEntity
            || (columnField layout s.Entity name).IsSome
        )

        s.Effect <- max s.Effect effect

        match s.Fields.TryGetValue name with
        | true, prev when prev >= effect -> false
        | _ ->
            s.Fields.[name] <- effect
            true

    let rec markOuter effect col =
        let s = lookup (columnTable col)

        if mark s col.Name effect then
            match s.Route with
            | Reference parent -> markOuter effect parent
            | _ -> ()

    // Only one-to-one / many-to-one paths preserve uniqueness of the left key.
    // Use the referencing side of the join so losing a match still identifies the owner.
    let rec from =
        function
        | SQL.FJoin join when join.Type = SQL.Left || join.Type = SQL.Inner ->
            let main = from join.A
            let alias, entity = entityTable layout join.B

            let parent =
                foreignKey (idColumn alias) join.Condition
                |> Option.defaultWith (fun () -> raise Unsupported)

            let owner = lookup (columnTable parent)

            require (
                Option.isSome (columnField layout owner.Entity parent.Name)
                || parent.Name = sqlFunId
            )

            let effect = if join.Type = SQL.Inner then Membership else Projection
            markOuter effect parent

            match join.Condition with
            | Some(SQL.VEBinaryOp(_, SQL.BOEq, _)) -> ()
            | _ -> raise Unsupported

            require (aliases.TryAdd(alias, source entity (Reference parent) effect))
            main
        | table ->
            let alias, entity = entityTable layout table
            aliases.Add(alias, source entity Main Membership)
            alias

    let main = select.From |> Option.defaultWith (fun () -> raise Unsupported) |> from
    let primary = idColumn main

    let key, group =
        match select.GroupBy with
        | [||] ->
            let hasMain =
                Array.exists2
                    (fun (info: CompiledColumnInfo) col ->
                        match info.Type, col with
                        | CTMeta CMMainId, SQL.SCExpr(_, expr) -> sameColumn primary expr
                        | _ -> false)
                    view.Columns
                    select.Columns

            require hasMain
            primary, None
        | [| SQL.VEColumn col |] when aliases.Count = 1 && columnTable col = main ->
            let entity = (lookup main).Entity
            require (col.Name = sqlFunId || keyColumn layout entity col.Name)

            let projected =
                Array.zip view.Columns select.Columns
                |> Array.choose (function
                    | { Type = CTColumn _ }, SQL.SCExpr(_, expr) -> Some expr
                    | _ -> None)

            let i =
                projected
                |> Array.tryFindIndex (sameColumn col)
                |> Option.defaultWith (fun () -> raise Unsupported)

            markOuter Membership col
            col, Some i
        | _ -> raise Unsupported

    let volatileArgs =
        view.Query.Arguments.Types
        |> Map.toSeq
        |> Seq.choose (function
            | PGlobal(OzmaQLName("transaction_time" | "transaction_id")), arg -> Some arg.PlaceholderId
            | _ -> None)
        |> Set.ofSeq

    let rec inspect allowAggregate markColumn inspectQuery expr =
        SQL.iterValueExpr
            { SQL.idValueExprIter with
                Visit =
                    function
                    | SQL.VEWindowFunc _ -> raise Unsupported
                    | SQL.VEAggFunc _ when not allowAggregate -> raise Unsupported
                    | SQL.VEAggFunc(SQL.SQLName("array_agg" | "string_agg" | "jsonb_agg" | "jsonb_object_agg"), _, _) ->
                        raise Unsupported
                    | SQL.VECast(expr, target) -> require (stableCast view.Query.Arguments expr target)
                    | SQL.VEFunc(name, args) -> require (stableFunction name args.Length)
                    | _ -> ()
                Placeholder = fun n -> require (not (Set.contains n volatileArgs))
                ColumnReference = markColumn
                Query = inspectQuery }
            expr

    and subquery effect attributesOnly outerReference canCorrelate expr =
        let inner = simpleSelect expr
        let tables = Dictionary<SQL.TableName, ResolvedEntity>()
        let conditions = ResizeArray<SQL.ValueExpr>()

        let rec collect =
            function
            | SQL.FJoin join ->
                collect join.A
                collect join.B
                Option.iter conditions.Add join.Condition
            | table ->
                let alias, entity = entityTable layout table
                require (tables.TryAdd(alias, entity))

        Option.iter collect inner.From

        // Correlation must be a mandatory conjunct, and an inner alias cannot shadow
        // the main table. Other local sources may still invalidate the whole result.
        let canCorrelate = canCorrelate && not (tables.ContainsKey main)

        let correlation =
            if canCorrelate then
                foreignKey primary inner.Where
            else
                None

        let local = Dictionary<SQL.TableName, Source>()

        for KeyValue(alias, child) in tables do
            let route =
                match correlation with
                | _ when attributesOnly -> Attributes
                | Some col when columnTable col = alias && keyColumn layout child col.Name -> Children col.Name
                | _ -> AllRows

            local.Add(alias, source child route effect)

        if inner.OrderLimit.Offset.IsSome || inner.OrderLimit.Limit.IsSome then
            require (
                tables.Count = 1
                && (inner.OrderLimit.OrderBy
                    |> Array.exists (fun o -> sameColumn (idColumn (Seq.head tables.Keys)) o.Expr))
            )

        let reference col =
            match local.TryGetValue(columnTable col) with
            | true, s -> mark s col.Name effect |> ignore
            | _ -> outerReference col

        let walk =
            inspect true reference (subquery effect attributesOnly reference canCorrelate)

        for expr in conditions do
            walk expr

        inspectSelect walk inner

    and inspectSelect walk (sel: SQL.SingleSelectExpr) =
        for col in sel.Columns do
            match col with
            | SQL.SCExpr(_, expr) -> walk expr
            | _ -> raise Unsupported

        Option.iter walk sel.Where
        Array.iter walk sel.GroupBy

        for ord in sel.OrderLimit.OrderBy do
            walk ord.Expr

        Option.iter walk sel.OrderLimit.Limit
        Option.iter walk sel.OrderLimit.Offset

    let read effect =
        let reference = markOuter effect
        inspect group.IsSome reference (subquery effect false reference group.IsNone)

    for col in select.Columns do
        match col with
        | SQL.SCExpr(_, expr) -> read Projection expr
        | _ -> raise Unsupported

    Option.iter (read Membership) select.Where

    for order in select.OrderLimit.OrderBy do
        // Positional and output-alias references would change meaning in the keys-only query.
        match order.Expr with
        | SQL.VEValue _ -> raise Unsupported
        | _ -> read Ordering order.Expr

    let constant =
        inspect false (fun _ -> raise Unsupported) (fun _ -> raise Unsupported)

    Option.iter constant select.OrderLimit.Limit
    Option.iter constant select.OrderLimit.Offset

    // View, column and argument attributes have their own SQL statement on refresh.
    // Reading a dependency here does not by itself invalidate every projected row.
    let reject _ = raise Unsupported

    for _, expr in view.SingleRowQuery.SingleRowColumns do
        inspect false reject (subquery Projection true reject false) expr

    { Select = select
      Key = key
      Group = group
      Sources = sources.ToArray() }

// The restricted view is already cached by role. A chunk with search or a custom
// predicate changes the expression tree and must be analyzed independently.
let private plans = ConditionalWeakTable<CompiledViewExpr, Lazy<Plan option>>()

let private analyze layout (view: CompiledViewExpr) =
    try
        if view.Query.Expression.CTEs.IsSome then
            None
        else
            Some(plan layout view)
    with Unsupported ->
        None

let tryPlan (ctx: IContext) template (view: CompiledViewExpr) =
    let layout = ctx.Layout

    let planned =
        match template with
        | Some baseView -> plans.GetValue(baseView, (fun source -> lazy (analyze layout source))).Value
        | None -> analyze layout view

    match planned, view.Query.Expression.Tree with
    | Some p, SQL.SSelect select ->
        for s in p.Sources do
            let columns =
                match s.Route with
                | Children fk -> Set.singleton fk
                | Main when p.Group.IsSome && p.Key.Name <> sqlFunId -> Set.singleton p.Key.Name
                | _ -> Set.empty

            ctx.Realtime.Watch(ctx.SchemaVersion, s.Entity.Root, columns)

        Some
            { p with
                Select = stabilizePage p.Key select }
    | _ -> None
