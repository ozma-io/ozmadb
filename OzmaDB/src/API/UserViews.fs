module OzmaDB.API.UserViews

open FSharpPlus
open System.Linq
open System.Threading.Tasks
open Microsoft.Extensions.Logging
open Microsoft.EntityFrameworkCore

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Arguments
open OzmaDB.OzmaQL.Compile
open OzmaDB.OzmaQL.Query
open OzmaDB.OzmaQL.Chunk
open OzmaDB.OzmaQL.UsedReferences
open OzmaDB.Permissions.Types
open OzmaDB.Permissions.Apply
open OzmaDB.Permissions.View
open OzmaDB.UserViews.DryRun
open OzmaDB.UserViews.Resolve
open OzmaDB.API.Types

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.Query

let private canExplain: RoleType -> bool =
    function
    | RTRoot -> true
    | RTRole role -> role.CanRead

let private userViewComments
    (source: UserViewSource)
    (role: RoleType)
    (_arguments: ArgumentValuesMap)
    (_chunk: SourceQueryChunk)
    =
    let sourceStr =
        match source with
        | UVAnonymous _ -> "anonymous view"
        | UVNamed ref -> ref.ToOzmaQLString()

    let roleStr =
        match role with
        | RTRoot -> ""
        | RTRole role when role.CanRead -> ""
        | RTRole role -> sprintf ", role %O" role.Ref

    String.concat "" [ sourceStr; roleStr ]

// Same semantics as `getReadRole`, but keeps the role reference around so that the restricted
// view can be memoized per role.
let private getReadRoleWithRef =
    function
    | RTRoot -> None
    | RTRole role when role.CanRead -> None
    | RTRole role -> role.Role |> Option.map (fun r -> (role.Ref, r))

// Restricting a view to a role rewrites the whole query AST, so go through the context cache
// whenever we have a role reference to key it on.
let private applyReadRole (ctx: IContext) (roleType: RoleType) (compiled: CompiledViewExpr) =
    OzmaDB.Metrics.measureStage "permissions"
    <| fun () ->
        match getReadRoleWithRef roleType with
        | None -> compiled
        | Some(Some roleRef, role) -> ctx.GetRoleView compiled roleRef role
        | Some(None, role) ->
            let appliedDb = applyPermissions ctx.Layout role compiled.UsedDatabase
            applyRoleViewExpr ctx.Layout appliedDb compiled

let private readDependencies (ctx: IContext) roleType (compiled: CompiledViewExpr) =
    seq {
        yield! Map.keys compiled.UsedDatabase

        for entity in compiled.RootReads do
            match ctx.Layout.FindEntity entity with
            | Some e -> yield e.Root
            | None -> ()

        match getReadRoleWithRef roleType with
        | None -> ()
        | Some(_, role) ->
            for KeyValue(root, _) in compiled.UsedDatabase do
                match Map.tryFind root role.Flattened.Entities with
                | None -> ()
                | Some allowed ->
                    for KeyValue(roleRef, access) in allowed.Roles do
                        match ctx.Permissions.Find roleRef with
                        | Some(Ok source) ->
                            for entity in Map.keys access.Children do
                                match source.Permissions.FindEntity entity with
                                | Some(Ok permission) ->
                                    for db in Map.values permission.UsedDatabases do
                                        yield! flattenUsedDatabase ctx.Layout db |> Map.keys
                                | _ -> ()
                        | _ -> ()
    }
    |> Seq.distinct
    |> Seq.toArray

let private removeColumnAttributes (col: UserViewColumn) =
    { col with
        AttributeTypes = Map.empty
        CellAttributeTypes = Map.empty }

let private applyFlags (flags: UserViewFlags) (view: PrefetchedUserView) =
    let view =
        if not flags.NoAttributes then
            view
        else
            let info =
                { view.Info with
                    AttributeTypes = Map.empty
                    RowAttributeTypes = Map.empty
                    Columns = Array.map removeColumnAttributes view.Info.Columns }
            // FIXME: implement!
            view

    view

type UserViewsAPI(api: IOzmaDBAPI) =
    let rctx = api.Request
    let ctx = rctx.Context
    let logger = ctx.LoggerFactory.CreateLogger<UserViewsAPI>()

    let checkDeniedUserView (ref: ResolvedUserViewRef) : Result<unit, UserViewErrorInfo> =
        match rctx.User.Effective.Type with
        | RTRoot -> Ok()
        | RTRole role when role.CanRead -> Ok()
        | RTRole role ->
            let deniedViews =
                match role.Role with
                | None -> Set.empty
                | Some r -> r.DeniedUserViews

            if Set.contains ref deniedViews then
                Error(UVEAccessDenied(sprintf "Access to user view %O is denied" ref))
            else
                Ok()

    let resolveSource
        (source: UserViewSource)
        (flags: UserViewFlags)
        : Task<Result<PrefetchedUserView, UserViewErrorInfo>> =
        task {
            try
                match source with
                | UVAnonymous query ->
                    let! anon =
                        if flags.ForceRecompile then
                            ctx.ResolveAnonymousView rctx.IsPrivileged None query
                        else
                            ctx.GetAnonymousView rctx.IsPrivileged query

                    return Ok anon
                | UVNamed ref ->
                    match checkDeniedUserView ref with
                    | Error e -> return Error e
                    | Ok() ->

                        if flags.ForceRecompile then
                            let! uv =
                                ctx.Transaction.System.UserViews
                                    .AsQueryable()
                                    .Where(fun uv -> uv.Schema.Name = string ref.Schema && uv.Name = string ref.Name)
                                    .FirstOrDefaultAsync(ctx.CancellationToken)

                            if isNull uv then
                                return Error UVENotFound
                            else
                                let! anon = ctx.ResolveAnonymousView true (Some ref.Schema) uv.Query
                                return Ok <| applyFlags flags anon
                        else
                            match ctx.UserViews.Find ref with
                            | None -> return Error UVENotFound
                            | Some(Error e) ->
                                logger.LogError(e.Error, "Requested user view {uv} is broken", ref)
                                let msg = sprintf "User view %O is broken: %s" ref (fullUserMessage e.Error)
                                return Error <| UVEOther msg
                            | Some(Ok cached) -> return Ok <| applyFlags flags cached
            with
            | :? UserViewResolveException as ex when ex.IsUserException ->
                logger.LogError(ex, "Failed to compile user view {uv}", source)
                return Error <| UVERequest(fullUserMessage ex)
            | :? UserViewDryRunException as ex when ex.IsUserException ->
                logger.LogError(ex, "Failed to dry run user view {uv}", source)
                return Error <| UVERequest(fullUserMessage ex)
        }

    member this.GetUserViewInfo(req: UserViewInfoRequest) : Task<Result<UserViewInfoResponse, UserViewErrorInfo>> =
        wrapAPINoResult rctx "getUserViewInfo" req
        <| fun () ->
            task {
                let flags = Option.defaultValue emptyUserViewFlags req.Flags

                match! resolveSource req.Source flags with
                | Error e -> return Error e
                | Ok uv ->
                    try
                        match rctx.User.Effective.Type with
                        | RTRoot -> ()
                        | RTRole role when role.CanRead -> ()
                        | RTRole role ->
                            ignore
                            <| applyPermissions
                                ctx.Layout
                                (Option.defaultValue emptyResolvedRole role.Role)
                                uv.UserView.Compiled.UsedDatabase

                        return
                            Ok
                                { Info = uv.Info
                                  Realtime = ctx.Realtime.Snapshot(ctx.SchemaVersion, Seq.empty)
                                  ConstAttributes = uv.ConstAttributes.Attributes
                                  ConstColumnAttributes = uv.ConstAttributes.ColumnAttributes
                                  ConstArgumentAttributes = uv.ConstAttributes.ArgumentAttributes }
                    with :? PermissionsApplyException as ex when ex.IsUserException ->
                        logger.LogError(ex, "Access denied to info for user view {uv}", req.Source)
                        return Error <| UVEAccessDenied(fullUserMessage ex)
            }

    member this.GetUserViewExplain(req: UserViewExplainRequest) : Task<Result<ExplainedViewExpr, UserViewErrorInfo>> =
        wrapAPINoResult rctx "getUserViewExplain" req
        <| fun () ->
            task {
                if not (canExplain rctx.User.Saved.Type) then
                    logger.LogError("Explain access denied")
                    return Error(UVEAccessDenied "Explain access denied")
                else
                    let flags = Option.defaultValue emptyUserViewFlags req.Flags

                    match! resolveSource req.Source flags with
                    | Error e -> return Error e
                    | Ok uv ->
                        try
                            let compiled = applyReadRole ctx rctx.User.Effective.Type uv.UserView.Compiled

                            let chunk = Option.defaultValue emptySourceQueryChunk req.Chunk
                            let resolvedChunk = resolveViewExprChunk ctx.Layout compiled chunk

                            let (extraLocalArgs, query, baseQuery) =
                                if Option.isSome compiled.RequestLinesNumberPlaceholderId then
                                    queryExprChunkWithRequestLinesBase ctx.Layout resolvedChunk compiled.Query
                                else
                                    let (extraLocalArgs, query) = queryExprChunk ctx.Layout resolvedChunk compiled.Query

                                    (extraLocalArgs, query, query)

                            let extraArgValues = Map.mapKeys PLocal extraLocalArgs

                            let compiled =
                                { compiled with
                                    Query = query
                                    RequestLinesNumberBaseExpression =
                                        if Option.isSome compiled.RequestLinesNumberPlaceholderId then
                                            Some baseQuery.Expression
                                        else
                                            None }

                            let maybeArgs =
                                Option.map
                                    (fun args ->
                                        convertQueryArguments
                                            rctx.GlobalArguments
                                            extraArgValues
                                            args
                                            compiled.Query.Arguments)
                                    req.Args

                            let explainFlags = Option.defaultValue SQL.defaultExplainOptions req.ExplainFlags

                            let! res =
                                explainViewExpr
                                    ctx.Transaction.Connection.Query
                                    ctx.Layout
                                    compiled
                                    maybeArgs
                                    explainFlags
                                    ctx.CancellationToken

                            return Ok res
                        with
                        | :? ChunkException as e when e.IsUserException ->
                            return Error <| UVERequest(sprintf "Error in the chunk spec: %s" (fullUserMessage e))
                        | :? ArgumentCheckException as e -> return Error <| UVEExecution(UVEArgument e.Details)
                        | :? PermissionsApplyException as e when e.IsUserException ->
                            logger.LogError(e, "Access denied to user view {uv}", req.Source)
                            return Error <| UVEAccessDenied(fullUserMessage e)
                        | :? UserViewExecutionException as e when e.IsUserException ->
                            logger.LogError(e, "Failed to execute user view {uv}", req.Source)
                            return Error(UVEExecution e.Details)
            }

    member private this.Execute(req: UserViewRequest, track, previous) : Task<Result<RealtimeView, UserViewErrorInfo>> =
        wrapAPIError rctx "getUserView" req
        <| fun () ->
            task {
                let flags = Option.defaultValue emptyUserViewFlags req.Flags

                match! resolveSource req.Source flags with
                | Error e -> return Error e
                | Ok uv ->
                    try
                        let compiled = applyReadRole ctx rctx.User.Effective.Type uv.UserView.Compiled

                        let chunk = Option.defaultValue emptySourceQueryChunk req.Chunk
                        let resolvedChunk = resolveViewExprChunk ctx.Layout compiled chunk

                        let template = if resolvedChunk.Where.IsNone then Some compiled else None

                        // Counting all matching rows requires running the query without a limit, which
                        // roughly doubles the cost. Clients that render the count lazily ask us to skip it.
                        let deferRequestLinesNumber =
                            flags.DeferRequestLinesNumber
                            && Option.isSome compiled.RequestLinesNumberPlaceholderId

                        let (extraLocalArgs, query, baseQuery) =
                            if
                                Option.isSome compiled.RequestLinesNumberPlaceholderId
                                && not deferRequestLinesNumber
                            then
                                queryExprChunkWithRequestLinesBase ctx.Layout resolvedChunk compiled.Query
                            else
                                let (extraLocalArgs, query) = queryExprChunk ctx.Layout resolvedChunk compiled.Query
                                (extraLocalArgs, query, query)

                        let extraArgValues = Map.mapKeys PLocal extraLocalArgs

                        let compiled =
                            { compiled with
                                Query = query
                                DeferRequestLinesNumber = deferRequestLinesNumber
                                RequestLinesNumberBaseExpression =
                                    if
                                        Option.isSome compiled.RequestLinesNumberPlaceholderId
                                        && not deferRequestLinesNumber
                                    then
                                        Some baseQuery.Expression
                                    else
                                        None }

                        let arguments =
                            convertQueryArguments rctx.GlobalArguments extraArgValues req.Args compiled.Query.Arguments

                        let dependencies = readDependencies ctx rctx.User.Effective.Type compiled

                        let tracked =
                            track
                            && Map.tryFind (OzmaQLName "realtime") uv.ConstAttributes.Attributes
                               <> Some(SQL.VBool false)

                        let account = if tracked then rctx.User.Saved.Id else None

                        let snapshot =
                            ctx.Realtime.Snapshot(
                                ctx.SchemaVersion,
                                dependencies,
                                ?account = account,
                                checkpoint = ctx.RealtimeCheckpoint
                            )

                        let getResult info (res: ExecutingViewExpr) =
                            task {
                                let! rows = res.Rows.ToArrayAsync(ctx.CancellationToken)

                                return
                                    { ArgumentAttributes =
                                        Map.unionWith
                                            Map.unionUnique
                                            uv.ConstAttributes.ArgumentAttributes
                                            res.ArgumentAttributes
                                      Attributes = Map.unionUnique uv.ConstAttributes.Attributes res.Attributes
                                      ColumnAttributes =
                                        Array.map2
                                            Map.unionUnique
                                            uv.ConstAttributes.ColumnAttributes
                                            res.ColumnAttributes
                                      Rows = rows }
                            }

                        let comments = userViewComments req.Source rctx.User.Effective.Type arguments chunk

                        let run (view: CompiledViewExpr) values knownCount empty =
                            if empty && Array.isEmpty view.SingleRowQuery.SingleRowColumns then
                                let attrs = uv.ConstAttributes

                                let result: ExecutedViewExpr =
                                    { Attributes = attrs.Attributes
                                      ColumnAttributes = attrs.ColumnAttributes
                                      ArgumentAttributes = attrs.ArgumentAttributes
                                      Rows = [||] }

                                Task.FromResult((result, knownCount))
                            else
                                runViewExprWithCount
                                    ctx.Transaction.Connection.Query
                                    ctx.Layout
                                    view
                                    knownCount
                                    (Some comments)
                                    values
                                    ctx.CancellationToken
                                    getResult

                        let plan =
                            if tracked && not snapshot.Topics.IsEmpty then
                                RealtimePlan.tryPlan ctx template compiled
                            else
                                None

                        let! result, page, delta = Incremental.execute ctx plan previous snapshot compiled arguments run

                        return
                            Ok
                                { Entries =
                                    { Info = uv.Info
                                      Realtime = snapshot
                                      Result = result
                                      DeferredRequestLinesNumber = deferRequestLinesNumber }
                                  Page = page
                                  Delta = delta }
                    with
                    | :? ChunkException as e when e.IsUserException ->
                        logger.LogError(e, "Failed to parse chunk for user view {uv}", req.Source)
                        return Error <| UVERequest(sprintf "Error in the chunk spec: %s" (fullUserMessage e))
                    | :? ArgumentCheckException as e when e.IsUserException ->
                        logger.LogError(e, "Failed to parse arguments for user view {uv}", req.Source)
                        return Error <| UVEExecution(UVEArgument e.Details)
                    | :? UserViewExecutionException as e when e.IsUserException ->
                        logger.LogError(e, "Failed to execute user view {uv}", req.Source)
                        return Error(UVEExecution e.Details)
                    | :? PermissionsApplyException as e when e.IsUserException ->
                        logger.LogError(e, "Access denied to user view {uv}", req.Source)
                        return Error <| UVEAccessDenied(fullUserMessage e)
            }

    member this.GetUserView(req: UserViewRequest) =
        task {
            let! result = this.Execute(req, false, None)
            return Result.map (fun (view: RealtimeView) -> view.Entries) result
        }

    interface IUserViewsAPI with
        member this.GetUserViewInfo req = this.GetUserViewInfo req
        member this.GetUserViewExplain req = this.GetUserViewExplain req
        member this.GetUserView req = this.GetUserView req
        member this.GetRealtimeView req previous = this.Execute(req, true, previous)
