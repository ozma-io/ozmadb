module OzmaDB.Operations.Command

open System.Linq
open System.Threading
open System.Threading.Tasks
open FSharpPlus
open System.Runtime.Serialization

open OzmaDB.OzmaUtils
open OzmaDB.OzmaUtils.Serialization
open OzmaDB.Exception
open OzmaDB.Parsing
open OzmaDB.Layout.Types
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Lex
open OzmaDB.OzmaQL.Parse
open OzmaDB.OzmaQL.Resolve
open OzmaDB.OzmaQL.Arguments
open OzmaDB.OzmaQL.Compile
open OzmaDB.OzmaQL.Query
open OzmaDB.Triggers.Merge
open OzmaDB.Permissions.Types
open OzmaDB.Permissions.Apply
open OzmaDB.Permissions.View
open OzmaDB.SQL.Query

module SQL = OzmaDB.SQL.Utils
module SQL = OzmaDB.SQL.AST

[<SerializeAsObject("error")>]
type CommandError =
    | [<CaseKey(null, Type = CaseSerialization.InnerObject)>] CEExecution of OzmaQLExecutionError
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] CERequest of Details: string
    | [<CaseKey("accessDenied", IgnoreFields = [| "Details" |])>] CEAccessDenied of Details: string
    | [<CaseKey("other", IgnoreFields = [| "Details" |])>] CEOther of Details: string

    member this.LogMessage =
        match this with
        | CEExecution e -> e.LogMessage
        | CERequest msg -> msg
        | CEAccessDenied details -> details
        | CEOther details -> details

    [<DataMember>]
    member this.Message =
        match this with
        | CEExecution e -> e.Message
        | CEAccessDenied details -> "Access denied"
        | _ -> this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | CEExecution e -> e.HTTPResponseCode
        | CERequest details -> 422
        | CEAccessDenied details -> 403
        | CEOther details -> 500

    member this.ShouldLog =
        match this with
        | CEExecution e -> e.ShouldLog
        | CERequest details -> false
        | CEAccessDenied details -> true
        | CEOther details -> false

    member this.Details =
        match this with
        | CEExecution e -> e.Details
        | _ -> Map.empty

    static member private LookupKey = prepareLookupCaseKey<CommandError>

    member this.Error =
        match this with
        | CEExecution e -> e.Error
        | _ -> CommandError.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

type CommandException(details: CommandError, innerException: exn) =
    inherit UserException(details.Message, innerException, true)
    new(details: CommandError) = CommandException(details, null)

    member this.Details = details

let resolveCommand (layout: Layout) (isPrivileged: bool) (rawCommand: string) : ResolvedCommandExpr =
    let parsed =
        match parse tokenizeOzmaQL commandExpr rawCommand with
        | Error msg -> raise <| CommandException(CERequest <| sprintf "Parse error: %s" msg)
        | Ok rawExpr -> rawExpr

    let callbacks = resolveCallbacks layout

    let resolved =
        try
            resolveCommandExpr
                callbacks
                { emptyExprResolutionFlags with
                    Privileged = isPrivileged
                    AnyFunction = isPrivileged }
                parsed
        with :? QueryResolveException as e when e.IsUserException ->
            raise <| CommandException(CERequest(fullUserMessage e), e)

    resolved

type private TriggerType =
    | TTInsert
    | TTUpdate of Set<FieldName>
    | TTDelete

// TODO: Not complete: doesn't look for nested DML statements.
// OzmaQL, though, doesn't support them as of now.
let private getTriggeredEntities =
    function
    | SQL.DESelect sel -> Seq.empty
    | SQL.DEInsert insert ->
        let tableInfo = insert.Table.Extra :?> RealEntityAnnotation
        Seq.singleton (TTInsert, tableInfo.RealEntity)
    | SQL.DEUpdate update ->
        let tableInfo = update.Table.Extra :?> RealEntityAnnotation

        let getField (name: SQL.UpdateColumnName) =
            let ann = name.Extra :?> RealFieldAnnotation
            ann.Name

        let getFields =
            function
            | SQL.UAESet(name, expr) -> Seq.singleton <| getField name
            | SQL.UAESelect(cols, select) -> Seq.map getField cols

        let fields = update.Assignments |> Seq.collect getFields |> Set.ofSeq
        Seq.singleton (TTUpdate fields, tableInfo.RealEntity)
    | SQL.DEDelete delete ->
        let tableInfo = delete.Table.Extra :?> RealEntityAnnotation
        Seq.singleton (TTDelete, tableInfo.RealEntity)

let private hasTriggers (typ: TriggerType) (triggers: MergedTriggersTime) =
    match typ with
    | TTInsert -> not <| Array.isEmpty triggers.OnInsert
    | TTUpdate fields ->
        let inline checkFields () =
            Seq.exists (fun field -> Map.containsKey (MUFField field) triggers.OnUpdateFields) fields

        not (Set.isEmpty fields)
        && (Map.containsKey MUFAll triggers.OnUpdateFields || checkFields ())
    | TTDelete -> not <| Array.isEmpty triggers.OnDelete

type CommandEffect =
    | NoChanges
    | CapturedChanges
    | UnknownChanges

let private captureCommand connection (changes: Changes.ChangeSet) (layout: Layout) expr =
    let prepare (table: SQL.OperationTable) from kind rewrite =
        let annotation = table.Extra :?> RealEntityAnnotation
        let entity = layout.FindEntity annotation.RealEntity |> Option.get

        changes.Watched entity.Root
        |> Option.map (fun watched ->
            let capture = Changes.capture connection changes entity table from kind watched
            let id = Changes.returningColumn (SQL.operationTableRef table) sqlFunId
            rewrite (Array.append [| id |] capture.Columns), capture)

    // A top-level returning list cannot account for writes in a CTE.
    match expr with
    | SQL.DEInsert insert when insert.CTEs.IsNone && insert.OnConflict.IsNone && Array.isEmpty insert.Returning ->
        prepare insert.Table None Changes.Inserted (fun cols -> SQL.DEInsert { insert with Returning = cols })
    | SQL.DEUpdate update when update.CTEs.IsNone && Array.isEmpty update.Returning ->
        prepare update.Table update.From (Changes.updateKind update.Assignments) (fun cols ->
            SQL.DEUpdate { update with Returning = cols })
    | SQL.DEDelete delete when delete.CTEs.IsNone && Array.isEmpty delete.Returning ->
        prepare delete.Table None Changes.Deleted (fun cols -> SQL.DEDelete { delete with Returning = cols })
    | _ -> None

let executeCommand
    (connection: QueryConnection)
    (changes: Changes.ChangeSet)
    (triggers: MergedTriggers)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (cmdExpr: CompiledCommandExpr)
    (comments: string option)
    (rawArgs: RawArguments)
    (cancellationToken: CancellationToken)
    : Task<CommandEffect> =
    task {
        for (typ, entityRef) in getTriggeredEntities cmdExpr.Command.Expression do
            match triggers.FindEntity entityRef with
            | Some entityTriggers when hasTriggers typ entityTriggers.Before || hasTriggers typ entityTriggers.After ->
                raise
                <| CommandException(CEOther "Mass modification on entities with triggers is not supported")
            | _ -> ()

        let query =
            match applyRole with
            | None -> cmdExpr.Command
            | Some role ->
                let appliedDb =
                    try
                        applyPermissions layout role cmdExpr.UsedDatabase
                    with :? PermissionsApplyException as e when e.IsUserException ->
                        raise <| CommandException(CEAccessDenied(fullUserMessage e), e)

                for KeyValue(rootRef, allowedEntity) in appliedDb do
                    match allowedEntity.Check with
                    | Some FUnfiltered
                    | None -> ()
                    | Some(FFiltered filter) ->
                        raise
                        <| CommandException(CEOther "Check restrictions are not supported for commands")

                applyRoleDataExpr layout appliedDb cmdExpr.Command

        let arguments =
            try
                convertQueryArguments globalArgs Map.empty rawArgs query.Arguments
            with :? ArgumentCheckException as e ->
                raise <| CommandException(CEExecution(UVEArgument e.Details), e)

        let prefix = SQL.convertComments comments

        try
            do! setPragmas connection cmdExpr.Pragmas cancellationToken

            let parameters = prepareArguments query.Arguments arguments

            let! effect =
                match captureCommand connection changes layout query.Expression with
                | Some(expr, capture) ->
                    connection.ExecuteQuery (prefix + SQL.toSQLString expr) parameters cancellationToken
                    <| fun _ rows ->
                        task {
                            let mutable effect = NoChanges

                            let processRow (row: SQL.Value[]) =
                                capture.Record (SQL.parseIntValue row.[0] |> int) row
                                effect <- CapturedChanges

                            do! rows.ForEachAsync(processRow, cancellationToken)
                            return effect
                        }
                | None ->
                    task {
                        let! affected =
                            connection.ExecuteNonQuery
                                (prefix + SQL.toSQLString query.Expression)
                                parameters
                                cancellationToken

                        match query.Expression with
                        | SQL.DEInsert insert when insert.CTEs.IsNone && affected = 0 -> return NoChanges
                        | SQL.DEUpdate update when update.CTEs.IsNone && affected = 0 -> return NoChanges
                        | SQL.DEDelete delete when delete.CTEs.IsNone && affected = 0 -> return NoChanges
                        | _ -> return UnknownChanges
                    }

            do! unsetPragmas connection cmdExpr.Pragmas cancellationToken
            return effect
        with :? QueryExecutionException as e ->
            return
                raise
                <| CommandException(CEExecution <| convertQueryExecutionException layout e)
    }
