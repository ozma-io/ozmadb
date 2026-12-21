module OzmaDB.Operations.Entity

open FSharpPlus
open System.Linq
open System.Threading
open System.Threading.Tasks
open System.Runtime.Serialization
open Newtonsoft.Json.Linq

open OzmaDB.OzmaUtils
open OzmaDB.OzmaUtils.Serialization
open OzmaDB.Exception
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Arguments
open OzmaDB.OzmaQL.Compile
open OzmaDB.OzmaQL.UsedReferences
open OzmaDB.OzmaQL.Query
open OzmaDB.Layout.Types
open OzmaDB.Layout.Info
open OzmaDB.Permissions.Types
open OzmaDB.Permissions.Resolve
open OzmaDB.Permissions.Apply
open OzmaDB.Permissions.View
open OzmaDB.Permissions.Entity
open OzmaDB.Triggers.Merge
open OzmaDB.SQL.Query

module SQL = OzmaDB.SQL.Utils
module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.Rename

type RowId = int

[<SerializeAsObject("error")>]
type EntityOperationError =
    | [<CaseKey(null, Type = CaseSerialization.InnerObject)>] EOEExecution of OzmaQLExecutionError
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] EOERequest of Details: string
    | [<CaseKey("entryNotFound")>] EOEEntryNotFound
    | [<CaseKey("accessDenied", IgnoreFields = [| "Details" |])>] EOEAccessDenied of Details: string
    | [<CaseKey(null, Type = CaseSerialization.InnerObject, IgnoreFields = [| "Id" |])>] EOEWithId of
        Id: RowId *
        Inner: EntityOperationError

    member this.LogMessage =
        match this with
        | EOEExecution e -> e.LogMessage
        | EOERequest msg -> msg
        | EOEEntryNotFound -> "Entry not found"
        | EOEAccessDenied details -> details
        | EOEWithId(id, inner) -> inner.LogMessage

    [<DataMember>]
    member this.Message =
        match this with
        | EOEExecution e -> e.Message
        | EOEAccessDenied details -> "Access denied"
        | EOEWithId(id, inner) -> inner.Message
        | _ -> this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | EOEExecution e -> e.HTTPResponseCode
        | EOERequest msg -> 422
        | EOEEntryNotFound -> 404
        | EOEAccessDenied details -> 403
        | EOEWithId(id, inner) -> inner.HTTPResponseCode

    member this.ShouldLog =
        match this with
        | EOEExecution e -> e.ShouldLog
        | EOERequest msg -> false
        | EOEEntryNotFound -> false
        | EOEAccessDenied details -> true
        | EOEWithId(id, inner) -> inner.ShouldLog

    member this.Details =
        match this with
        | EOEExecution e -> e.Details
        | EOEWithId(id, inner) -> inner.Details |> Map.add "id" (JToken.op_Implicit id)
        | _ -> Map.empty

    static member private LookupKey = prepareLookupCaseKey<EntityOperationError>

    member this.Error =
        match this with
        | EOEExecution e -> e.Error
        | _ -> EntityOperationError.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.LogMessage = this.LogMessage
        member this.Message = this.Message
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

type EntityOperationException(details: EntityOperationError, innerException: exn) =
    inherit UserException(details.Message, innerException, true)

    new(details: EntityOperationError) = EntityOperationException(details, null)

    member this.Details = details

type RowKey =
    | RKPrimary of RowId
    | RKAlt of Alt: ConstraintName * Keys: LocalArgumentsMap

let private subEntityColumn = SQL.VEColumn { Table = None; Name = sqlFunSubEntity }

let private runQuery
    (runFunc: string -> ExprParameters -> CancellationToken -> Task<'a>)
    (maybeLayout: Layout option)
    (query: Query<'q>)
    (comments: string option)
    (placeholders: ArgumentValuesMap)
    (cancellationToken: CancellationToken)
    : Task<'a> =
    task {
        try
            let prefix = SQL.convertComments comments

            return!
                runFunc
                    (prefix + query.Expression.ToSQLString())
                    (prepareArguments query.Arguments placeholders)
                    cancellationToken
        with :? QueryExecutionException as e ->
            let details =
                match maybeLayout with
                | None ->
                    let userMessage = fullUserMessage e
                    EOEExecution <| UVEExecution userMessage
                | Some layout -> EOEExecution(convertQueryExecutionException layout e)

            return raise <| EntityOperationException(details, e)
    }

let private runNonQuery (connection: QueryConnection) = runQuery connection.ExecuteNonQuery

let private runIntQuery (connection: QueryConnection) maybeLayout query comments placeholders cancellationToken =
    task {
        match! runQuery connection.ExecuteValueQuery maybeLayout query comments placeholders cancellationToken with
        | None -> return failwith "Unexpected empty result"
        | Some(name, typ, ret) -> return SQL.parseIntValue ret
    }

let private runOptionalIntQuery
    (connection: QueryConnection)
    maybeLayout
    query
    comments
    placeholders
    cancellationToken
    =
    task {
        match! runQuery connection.ExecuteValueQuery maybeLayout query comments placeholders cancellationToken with
        | None -> return None
        | Some(name, typ, ret) -> return Some(SQL.parseIntValue ret)
    }

let private runOptionalValuesQuery
    (connection: QueryConnection)
    query
    maybeLayout
    comments
    placeholders
    cancellationToken
    =
    runQuery connection.ExecuteRowValuesQuery query maybeLayout comments placeholders cancellationToken

let private databaseArg = PLocal(OzmaQLName "database")

let private databaseSizeQuery: Lazy<Query<SQL.SelectExpr>> =
    lazy
        (let (nameArg, arguments) =
            addArgument databaseArg (requiredArgument <| FTScalar SFTString) emptyArguments

         let dbSizeExpr =
             SQL.VEFunc(SQL.SQLName "pg_database_size", [| SQL.VEPlaceholder nameArg.PlaceholderId |])

         let dbSizeSelect =
             { SQL.emptySingleSelectExpr with
                 Columns = [| SQL.SCExpr(None, dbSizeExpr) |] }

         let query = dbSizeSelect |> SQL.SSelect |> SQL.selectExpr

         { Expression = query
           Arguments = arguments })

let getDatabaseSize (connection: QueryConnection) (cancellationToken: CancellationToken) : Task<int64> =
    let args = Map.singleton databaseArg (FString connection.Connection.Database)
    runIntQuery connection None databaseSizeQuery.Value None args cancellationToken

let getEntityInfo
    (layout: Layout)
    (triggers: MergedTriggers)
    (role: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    : SerializedEntity =
    match role with
    | None ->
        let entity = layout.FindEntity entityRef |> Option.get

        let entityTriggers =
            Option.defaultValue emptyMergedTriggersEntity (triggers.FindEntity entityRef)

        serializeEntity layout entityTriggers entity
    | Some role ->
        try
            serializeEntityRestricted layout triggers role entityRef
        with :? PermissionsEntityException as e when isUserException e ->
            raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

let private countAndThrow
    (connection: QueryConnection)
    (applyRole: ResolvedRole option)
    (tableRef: SQL.TableRef)
    (whereExpr: SQL.ValueExpr)
    (arguments: QueryArguments)
    (argumentValues: ArgumentValuesMap)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        if Option.isNone applyRole then
            raise <| EntityOperationException(EOEEntryNotFound)
        else
            let testExpr =
                { SQL.emptySingleSelectExpr with
                    Columns = [| SQL.SCExpr(None, SQL.VEColumn { Table = None; Name = sqlFunId }) |]
                    From = Some <| SQL.FTable(SQL.fromTable tableRef)
                    Where = Some whereExpr }

            let testQuery =
                { Expression = SQL.SSelect testExpr
                  Arguments = arguments }

            let! maybeId =
                runOptionalIntQuery
                    connection
                    None
                    testQuery
                    (Some "Check if entry exists")
                    argumentValues
                    cancellationToken

            match maybeId with
            | None -> raise <| EntityOperationException EOEEntryNotFound
            // FIXME: Use int64 here!
            | Some id ->
                raise
                <| EntityOperationException(EOEWithId(int id, EOEAccessDenied "The entry is not accessible"))
    }

let private runQueryAndGetId
    (connection: QueryConnection)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (tableRef: SQL.TableRef)
    (entity: ResolvedEntity)
    (query: Query<'a>)
    (comments: string option)
    (argumentValues: ArgumentValuesMap)
    (whereExprWithoutRole: SQL.ValueExpr)
    (argumentsWithoutRole: QueryArguments)
    (key: RowKey)
    (knownSubEntity: ResolvedEntityRef option)
    (capture: Changes.Capture)
    (cancellationToken: CancellationToken)
    : Task<RowId * ResolvedEntityRef> =
    task {
        let! rowInfo =
            task {
                match (key, knownSubEntity) with
                | (RKPrimary id, Some subEntity) when Array.isEmpty capture.Columns ->
                    match! runNonQuery connection (Some layout) query comments argumentValues cancellationToken with
                    | 0 -> return None
                    | 1 ->
                        capture.Record id [||]
                        return Some(id, subEntity)
                    | _ -> return failwith "Impossible"
                | _ ->
                    match!
                        runOptionalValuesQuery connection (Some layout) query comments argumentValues cancellationToken
                    with
                    | None -> return None
                    | Some values ->
                        let findValue wantedName =
                            let (name, typ, value) =
                                values |> Seq.find (fun (name, typ, value) -> name = wantedName)

                            value

                        let id =
                            match key with
                            | RKPrimary id -> id
                            // FIXME: can overflow in future!
                            | RKAlt _ -> findValue sqlFunId |> SQL.parseIntValue |> int

                        let subEntity =
                            match knownSubEntity with
                            | Some subEntity -> subEntity
                            | None -> findValue sqlFunSubEntity |> SQL.parseStringValue |> parseTypeName entity.Root

                        capture.Record id (Array.map (fun (_, _, value) -> value) values)
                        return Some(id, subEntity)
            }

        match rowInfo with
        | None ->
            // Notice we don't pass `Where` with applied role -- our aim here is to check if the row exists at all.
            do!
                countAndThrow
                    connection
                    applyRole
                    tableRef
                    whereExprWithoutRole
                    argumentsWithoutRole
                    argumentValues
                    cancellationToken

            return failwith "Impossible"
        | Some(id, subEntity) -> return (id, subEntity)
    }

let private realEntityAnnotation (entityRef: ResolvedEntityRef) : RealEntityAnnotation =
    { RealEntity = entityRef
      FromPath = false
      IsInner = true
      AsRoot = false }

type private AltKeyResult =
    { Arguments: QueryArguments
      ArgumentValues: ArgumentValuesMap
      Where: SQL.ValueExpr
      UsedFields: (ResolvedFieldRef * UsedField) seq }

let private altKeyCheck
    (layout: Layout)
    (entityRef: ResolvedEntityRef)
    (keyName: ConstraintName)
    (keyArgs: LocalArgumentsMap)
    (aliasRef: SQL.TableRef)
    : AltKeyResult =
    let entity = layout.FindEntity entityRef |> Option.get

    let constr =
        match Map.tryFind keyName entity.UniqueConstraints with
        | None ->
            let err = sprintf "Unique constraint %O not found" keyName
            raise <| EntityOperationException(EOERequest err)
        | Some constr when not constr.IsAlternateKey ->
            let err = sprintf "Unique constraint %O is not an alternative key" keyName
            raise <| EntityOperationException(EOERequest err)
        | Some constr -> constr

    let mutable arguments = emptyArguments
    let mutable argumentValues = Map.empty
    let mutable usedFields = []

    let getCheck (fieldName: FieldName) =
        match Map.tryFind fieldName keyArgs with
        | None ->
            raise
            <| EntityOperationException(
                EOEExecution(
                    UVEArgument
                        { Argument = fieldName
                          Inner = ACERequired }
                )
            )
        | Some arg ->
            let field = Map.find fieldName entity.ColumnFields
            let argName = PLocal fieldName

            let (argInfo, newArguments) =
                addArgument argName (requiredArgument field.FieldType) arguments

            arguments <- newArguments
            argumentValues <- Map.add argName arg argumentValues

            let usedField =
                { Entity = Option.defaultValue entityRef field.InheritedFrom
                  Name = fieldName }

            usedFields <- (usedField, usedFieldSelect) :: usedFields

            SQL.VEBinaryOp(
                SQL.VEColumn
                    { Table = Some aliasRef
                      Name = field.ColumnName },
                SQL.BOEq,
                SQL.VEPlaceholder argInfo.PlaceholderId
            )

    let check = constr.Columns |> Seq.map getCheck |> Seq.fold1 (curry SQL.VEAnd)

    { Arguments = arguments
      ArgumentValues = argumentValues
      Where = check
      UsedFields = usedFields }

let private funIdArg = requiredArgument <| FTScalar SFTInt

let private rowKeyCheck
    (layout: Layout)
    (entityRef: ResolvedEntityRef)
    (key: RowKey)
    (aliasRef: SQL.TableRef)
    : AltKeyResult =
    match key with
    | RKPrimary id ->
        let entity = layout.FindEntity entityRef |> Option.get
        let (idArg, arguments) = addArgument (PLocal funId) funIdArg emptyArguments
        let argumentValues = Map.singleton (PLocal funId) (FInt id)

        let tableRef = compileResolvedEntityRef entity.Root
        let aliasRef = { Schema = None; Name = tableRef.Name }: SQL.TableRef

        let whereId =
            SQL.VEBinaryOp(
                SQL.VEColumn
                    { Table = Some aliasRef
                      Name = sqlFunId },
                SQL.BOEq,
                SQL.VEPlaceholder idArg.PlaceholderId
            )

        { Arguments = arguments
          ArgumentValues = argumentValues
          Where = whereId
          UsedFields = Seq.empty }
    | RKAlt(name, keys) -> altKeyCheck layout entityRef name keys aliasRef

type private SelectOperationBits =
    { Arguments: QueryArguments
      Where: SQL.ValueExpr
      Columns: SQL.ValueExpr seq
      UsedFields: (ResolvedFieldRef * UsedField) seq }

type private SelectOperationQuery =
    { Query: Query<SQL.SelectExpr>
      ArgumentsWithoutRole: QueryArguments
      Table: SQL.TableRef
      WhereWithoutRole: SQL.ValueExpr }

let private buildSelectOperation
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (getBits: SQL.TableRef -> SelectOperationBits)
    =
    let entity = layout.FindEntity entityRef |> Option.get

    let tableRef = compileResolvedEntityRef entity.Root
    let aliasRef = { Schema = None; Name = tableRef.Name }: SQL.TableRef
    let bits = getBits aliasRef

    let checkExpr = makeCheckExpr subEntityColumn layout entityRef
    let whereExpr = Option.addWith (curry SQL.VEAnd) bits.Where checkExpr

    let fromExpr =
        SQL.FTable
            { Table = compileResolvedEntityRef entity.Root
              Alias = None
              Extra = ObjectMap.empty }

    let entityInfo =
        { Ref = entityRef
          IsInner = true
          AsRoot = false
          Check = checkExpr }

    let selectInfo =
        { Entities = Map.singleton aliasRef.Name entityInfo
          Joins = emptyJoinPaths
          WhereWithoutSubentities = Some bits.Where }
        : SelectFromInfo

    let results =
        bits.Columns |> Seq.map (fun expr -> SQL.SCExpr(None, expr)) |> Seq.toArray

    let single =
        { SQL.emptySingleSelectExpr with
            Columns = results
            From = Some fromExpr
            Where = Some whereExpr
            Extra = ObjectMap.singleton selectInfo }

    let compiled = SQL.selectExpr (SQL.SSelect single)

    let query =
        { Expression = compiled
          Arguments = bits.Arguments }

    let query =
        match applyRole with
        | None -> query
        | Some role ->
            let usedDatabase =
                singleKnownFlatEntity entity.Root entityRef usedEntitySelect bits.UsedFields

            let appliedDb =
                try
                    applyPermissions layout role usedDatabase
                with :? PermissionsApplyException as e when e.IsUserException ->
                    raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

            applyRoleSelectExpr layout appliedDb query

    { Query = query
      Table = tableRef
      WhereWithoutRole = whereExpr
      ArgumentsWithoutRole = bits.Arguments }

let private runCheckExpr
    (connection: QueryConnection)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (entityRef: ResolvedEntityRef)
    (checkExpr: ResolvedFieldExpr)
    (ids: RowId[])
    (cancellationToken: CancellationToken)
    : Task =
    task {
        let aggExpr = FEAggFunc(OzmaQLName "bool_and", AEAll([| checkExpr |], [||]), None)

        let idsPlaceholder = PLocal <| OzmaQLName "ids"
        let idsArgumentInfo = requiredArgument <| FTArray(SFTReference(entityRef, None))
        let (idsArg, arguments) = addArgument idsPlaceholder idsArgumentInfo emptyArguments

        let result = queryColumnResult aggExpr
        let myFromEntity = fromEntity <| relaxEntityRef entityRef

        let idCol =
            resolvedRefFieldExpr
            <| VRColumn
                { Entity = Some <| relaxEntityRef entityRef
                  Name = funId }
            : ResolvedFieldExpr

        let arrayArg = resolvedRefFieldExpr <| VRArgument idsPlaceholder
        let whereExpr = FEAny(idCol, BOEq, arrayArg)

        let singleSelect =
            { emptySingleSelectExpr with
                Results = [| QRExpr result |]
                From = Some(FEntity myFromEntity)
                Where = Some whereExpr }

        let select = selectExpr (SSelect singleSelect)
        let (exprInfo, compiledSelect) = compileSelectExpr layout arguments select

        // The check expression was compiled with ForceSQLTable = "__restricted", but the FROM clause
        // uses the standard entity alias (e.g. "schema__entity"). Rename to match.
        let entityTableName = renameResolvedEntityRef entityRef
        let renamesMap = Map.singleton restrictedTableRef.Name entityTableName
        let compiledSelect = SQL.naiveRenameTablesSelectExpr renamesMap compiledSelect

        let localArgumentValues = Map.singleton idsPlaceholder <| FIntArray ids
        let argumentValues = Map.union (Map.mapKeys PGlobal globalArgs) localArgumentValues

        let query =
            { Expression = compiledSelect
              Arguments = exprInfo.Arguments }

        match! runQuery connection.ExecuteValueQuery (Some layout) query None argumentValues cancellationToken with
        | None -> ()
        | Some(name, typ, SQL.VNull) -> ()
        | Some(name, typ, SQL.VBool true) -> ()
        | Some(name, typ, SQL.VBool false) ->
            raise
            <| EntityOperationException(EOEAccessDenied "Access to the entries is denied")
        | Some(name, typ, ret) -> failwithf "Unexpected result of a permissions check: %O" ret
    }

let resolveAltKey
    (connection: QueryConnection)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (comments: string option)
    (keyName: ConstraintName)
    (keyArgs: LocalArgumentsMap)
    (cancellationToken: CancellationToken)
    : Task<RowId> =
    task {
        let mutable argumentValues = Map.mapKeys PGlobal globalArgs

        let opQuery =
            buildSelectOperation layout applyRole entityRef
            <| fun aliasRef ->
                let alt = altKeyCheck layout entityRef keyName keyArgs aliasRef
                argumentValues <- Map.unionUnique argumentValues alt.ArgumentValues

                let entityId =
                    SQL.VEColumn
                        { Table = Some aliasRef
                          Name = sqlFunId }

                { Where = alt.Where
                  Columns = seq { entityId }
                  UsedFields =
                    Seq.append alt.UsedFields (Seq.singleton ({ Entity = entityRef; Name = funId }, usedFieldSelect))
                  Arguments = alt.Arguments }

        match! runOptionalIntQuery connection (Some layout) opQuery.Query comments argumentValues cancellationToken with
        | None ->
            do!
                countAndThrow
                    connection
                    applyRole
                    opQuery.Table
                    opQuery.WhereWithoutRole
                    opQuery.ArgumentsWithoutRole
                    argumentValues
                    cancellationToken

            return failwith "Impossible"
        | Some rawId ->
            // FIXME: will overflow in future.
            return int rawId
    }

let resolveKey
    (connection: QueryConnection)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (comments: string option)
    (key: RowKey)
    (cancellationToken: CancellationToken)
    : Task<RowId> =
    task {
        match key with
        | RKPrimary id -> return id
        | RKAlt(name, args) ->
            return! resolveAltKey connection globalArgs layout applyRole entityRef comments name args cancellationToken
    }

let insertEntries
    (connection: QueryConnection)
    (changes: Changes.ChangeSet)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (comments: string option)
    (entitiesArgs: LocalArgumentsMap seq)
    (cancellationToken: CancellationToken)
    : Task<int[]> =
    task {
        let entity = layout.FindEntity entityRef |> Option.get

        // We only check database consistency here; user restriction flags like IsHidden and IsFrozen are checked at API level.
        if entity.IsAbstract then
            let msg = sprintf "Entity %O is abstract" entityRef
            raise <| EntityOperationException(EOERequest msg)

        let mutable arguments = emptyArguments
        let mutable argumentValues = Map.mapKeys PGlobal globalArgs

        let (subEntityColumn, subEntityValue) =
            if hasSubType entity then
                let (argInfo, argName, newArguments) =
                    addAnonymousArgument (requiredArgument <| FTScalar SFTString) arguments

                arguments <- newArguments
                argumentValues <- Map.add (PLocal argName) (FString entity.TypeName) argumentValues

                (Seq.singleton (null, sqlFunSubEntity),
                 Seq.singleton (argInfo.PlaceholderId |> SQL.VEPlaceholder |> SQL.IVExpr))
            else
                (Seq.empty, Seq.empty)

        let getColumn (fieldName: FieldName, field: ResolvedColumnField) =
            let extra = { Name = fieldName }: RealFieldAnnotation
            (extra :> obj, field.ColumnName)

        let getField (fieldName: FieldName) =
            let field = Map.find fieldName entity.ColumnFields
            (fieldName, field)

        let dataFields =
            entitiesArgs
            |> Seq.map Map.keysSet
            |> Seq.fold Set.union Set.empty
            |> Set.toSeq
            |> Seq.map getField
            |> Seq.toArray

        let dataColumns = dataFields |> Seq.map getColumn
        let idColumn = Seq.singleton (null, sqlFunId)

        let insertColumns =
            Seq.append idColumn (Seq.append subEntityColumn dataColumns) |> Seq.toArray

        let idValue = Seq.singleton SQL.IVDefault
        let prefixValues = Seq.append idValue subEntityValue |> Seq.toArray

        let getRow (rowArgs: LocalArgumentsMap) =
            let getValue (fieldName: FieldName, field: ResolvedColumnField) =
                match Map.tryFind fieldName rowArgs with
                | None -> SQL.IVDefault
                | Some arg ->
                    let (argInfo, argName, newArguments) =
                        addAnonymousArgument (requiredArgument field.FieldType) arguments

                    arguments <- newArguments
                    argumentValues <- Map.add (PLocal argName) arg argumentValues
                    SQL.IVExpr(SQL.VEPlaceholder argInfo.PlaceholderId)

            for requiredName in entity.RequiredFields do
                if not <| Map.containsKey requiredName rowArgs then
                    raise
                    <| EntityOperationException(
                        EOEExecution(
                            UVEArgument
                                { Argument = requiredName
                                  Inner = ACERequired }
                        )
                    )

            let rowValues = dataFields |> Seq.map getValue
            Seq.append prefixValues rowValues |> Seq.toArray

        let insertValues = entitiesArgs |> Seq.map getRow |> Seq.toArray

        let opTable =
            { SQL.operationTable (compileResolvedEntityRef entity.Root) with
                Extra = realEntityAnnotation entityRef }

        let capture =
            Changes.captureEntry connection changes entity opTable None Changes.Inserted

        let expr =
            { SQL.insertExpr opTable (SQL.ISValues insertValues) with
                Columns = insertColumns
                Returning =
                    Array.append [| SQL.SCExpr(None, SQL.VEColumn { Table = None; Name = sqlFunId }) |] capture.Columns }

        match applyRole with
        | None -> ()
        | Some role ->
            // We circumvent full `flattenUsedDatabase` call for performance.
            let getUsedField (fieldName, field: ResolvedColumnField) =
                let fieldEntity = Option.defaultValue entityRef field.InheritedFrom

                let fieldRef =
                    { Entity = fieldEntity
                      Name = fieldName }

                (fieldRef, usedFieldInsert)

            let usedFields = dataFields |> Seq.map getUsedField

            let usedDatabase =
                singleKnownFlatEntity entity.Root entityRef usedEntityInsert usedFields

            try
                checkPermissions layout role usedDatabase
            with :? PermissionsApplyException as e when e.IsUserException ->
                raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

        let query =
            { Expression = expr
              Arguments = arguments }

        let getId (row: SQL.Value[]) =
            let id = SQL.parseIntValue row.[0] |> int
            capture.Record id row
            id

        let execute sql args ct =
            connection.ExecuteQuery sql args ct
            <| fun _ rows -> task { return! rows.Select(getId).ToArrayAsync(ct) }

        let! ids = runQuery execute (Some layout) query comments argumentValues cancellationToken

        match applyRole with
        | None -> ()
        | Some role ->
            let usedFields = dataFields |> Seq.map fst

            try
                match getSingleCheckExpression layout role entityRef usedFields with
                | FUnfiltered -> ()
                | FFiltered checkExpr ->
                    do! runCheckExpr connection globalArgs layout entityRef checkExpr ids cancellationToken
            with :? PermissionsApplyException as e when e.IsUserException ->
                raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

        return ids
    }

let updateEntry
    (connection: QueryConnection)
    (changes: Changes.ChangeSet)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (key: RowKey)
    (comments: string option)
    (updateArgs: LocalArgumentsMap)
    (cancellationToken: CancellationToken)
    : Task<RowId * ResolvedEntityRef> =
    task {
        let entity = layout.FindEntity entityRef |> Option.get

        let tableRef = compileResolvedEntityRef entity.Root
        let aliasRef = { Schema = None; Name = tableRef.Name }: SQL.TableRef
        let keyCheck = rowKeyCheck layout entityRef key aliasRef

        let mutable arguments = keyCheck.Arguments

        let mutable argumentValues =
            Map.unionUnique (Map.mapKeys PGlobal globalArgs) keyCheck.ArgumentValues

        let getValue (fieldName: FieldName, fieldValue: FieldValue) =
            let field = Map.find fieldName entity.ColumnFields

            if field.IsImmutable then
                let msg = sprintf "Field %O is immutable" fieldName
                raise <| EntityOperationException(EOERequest msg)

            let argument =
                { requiredArgument field.FieldType with
                    Optional = fieldIsOptional field }

            let (argInfo, newArguments) = addArgument (PLocal fieldName) argument arguments
            arguments <- newArguments
            argumentValues <- Map.add (PLocal fieldName) fieldValue argumentValues
            let extra = { Name = fieldName }: RealFieldAnnotation

            let colName =
                { Name = field.ColumnName
                  Extra = extra :> obj }
                : SQL.UpdateColumnName

            SQL.UAESet(colName, SQL.IVExpr <| SQL.VEPlaceholder argInfo.PlaceholderId)

        let assigns = updateArgs |> Map.toSeq |> Seq.map getValue |> Seq.toArray

        let checkExpr = makeCheckExpr subEntityColumn layout entityRef
        let whereExpr = Option.addWith (curry SQL.VEAnd) keyCheck.Where checkExpr

        let opTable =
            { SQL.operationTable tableRef with
                Extra = realEntityAnnotation entityRef }

        let returningId =
            seq {
                match key with
                | RKPrimary id -> ()
                | RKAlt(name, keys) ->
                    let entityId =
                        SQL.VEColumn
                            { Table = Some aliasRef
                              Name = sqlFunId }

                    yield SQL.SCExpr(None, entityId)
            }

        let (returningSubEntity, knownSubEntity) =
            if hasSubType entity then
                let subEntity =
                    SQL.VEColumn
                        { Table = Some aliasRef
                          Name = sqlFunSubEntity }

                (Seq.singleton <| SQL.SCExpr(None, subEntity), None)
            else
                (Seq.empty, Some entityRef)

        let returning = Seq.append returningId returningSubEntity |> Seq.toArray

        let expr =
            { SQL.updateExpr opTable with
                Assignments = assigns
                Where = Some whereExpr
                Returning = returning }

        let query =
            { Expression = expr
              Arguments = arguments }

        let query =
            match applyRole with
            | None -> query
            | Some role ->
                let getUsedField fieldName =
                    let field = Map.find fieldName entity.ColumnFields
                    let fieldEntity = Option.defaultValue entityRef field.InheritedFrom

                    let fieldRef =
                        { Entity = fieldEntity
                          Name = fieldName }

                    (fieldRef, usedFieldUpdate)

                let usedFields =
                    updateArgs |> Map.keys |> Seq.map getUsedField |> Seq.append keyCheck.UsedFields

                let usedDatabase =
                    singleKnownFlatEntity entity.Root entityRef usedEntityUpdate usedFields

                let appliedDb =
                    try
                        applyPermissions layout role usedDatabase
                    with :? PermissionsApplyException as e when e.IsUserException ->
                        raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

                applyRoleUpdateExpr layout appliedDb query

        let capture =
            Changes.captureEntry connection changes entity opTable query.Expression.From (Changes.updateKind assigns)

        let query =
            { query with
                Expression =
                    { query.Expression with
                        Returning = Array.append returning capture.Columns } }

        let! (id, subEntity) =
            runQueryAndGetId
                connection
                layout
                applyRole
                tableRef
                entity
                query
                comments
                argumentValues
                whereExpr
                arguments
                key
                knownSubEntity
                capture
                cancellationToken

        match applyRole with
        | None -> ()
        | Some role ->
            try
                match getSingleCheckExpression layout role subEntity (Map.keys updateArgs) with
                | FUnfiltered -> ()
                | FFiltered checkExpr ->
                    do! runCheckExpr connection globalArgs layout subEntity checkExpr [| id |] cancellationToken
            with :? PermissionsApplyException as e when e.IsUserException ->
                raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

        return (id, subEntity)
    }

let deleteEntry
    (connection: QueryConnection)
    (changes: Changes.ChangeSet option)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (key: RowKey)
    (comments: string option)
    (cancellationToken: CancellationToken)
    : Task<RowId> =
    task {
        let entity = layout.FindEntity entityRef |> Option.get

        let tableRef = compileResolvedEntityRef entity.Root
        let aliasRef = { Schema = None; Name = tableRef.Name }: SQL.TableRef
        let keyCheck = rowKeyCheck layout entityRef key aliasRef

        let argumentValues =
            Map.unionUnique (Map.mapKeys PGlobal globalArgs) keyCheck.ArgumentValues

        if entity.IsAbstract then
            let msg = sprintf "Entity %O is abstract" entityRef
            raise <| EntityOperationException(EOERequest msg)

        let whereExpr =
            if hasSubType entity then
                let subEntityCheck =
                    SQL.VEBinaryOp(
                        SQL.VEColumn
                            { Table = Some aliasRef
                              Name = sqlFunSubEntity },
                        SQL.BOEq,
                        SQL.VEValue(SQL.VString entity.TypeName)
                    )

                SQL.VEAnd(subEntityCheck, keyCheck.Where)
            else
                keyCheck.Where

        let opTable =
            { SQL.operationTable tableRef with
                Extra = realEntityAnnotation entityRef }

        let returning =
            match key with
            | RKPrimary id -> [||]
            | RKAlt(name, keys) ->
                let entityId =
                    SQL.VEColumn
                        { Table = Some aliasRef
                          Name = sqlFunId }

                [| SQL.SCExpr(None, entityId) |]

        let capture =
            match changes with
            | None -> Changes.untracked
            | Some changes -> Changes.captureEntry connection changes entity opTable None Changes.Deleted

        let expr =
            { SQL.deleteExpr opTable with
                Where = Some whereExpr
                Returning = Array.append returning capture.Columns }

        let query =
            { Expression = expr
              Arguments = keyCheck.Arguments }

        let query =
            match applyRole with
            | None -> query
            | Some role ->
                let getUsedField (fieldName, field: ResolvedColumnField) =
                    let fieldEntity = Option.defaultValue entityRef field.InheritedFrom

                    let fieldRef =
                        { Entity = fieldEntity
                          Name = fieldName }

                    (fieldRef, usedFieldSelect)

                let usedFields =
                    entity.ColumnFields
                    |> Map.toSeq
                    |> Seq.map getUsedField
                    |> Seq.append keyCheck.UsedFields

                let usedDatabase =
                    singleKnownFlatEntity entity.Root entityRef usedEntityDelete usedFields

                let appliedDb =
                    try
                        applyPermissions layout role usedDatabase
                    with :? PermissionsApplyException as e when isUserException e ->
                        raise <| EntityOperationException(EOEAccessDenied(fullUserMessage e), e)

                applyRoleDeleteExpr layout appliedDb query

        let! (id, subEntity) =
            runQueryAndGetId
                connection
                layout
                applyRole
                tableRef
                entity
                query
                comments
                argumentValues
                whereExpr
                keyCheck.Arguments
                key
                (Some entityRef)
                capture
                cancellationToken

        return id
    }

let private getSubEntity
    (connection: QueryConnection)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (entityRef: ResolvedEntityRef)
    (key: RowKey)
    (comments: string option)
    (cancellationToken: CancellationToken)
    : Task<RowId * ResolvedEntityRef> =
    task {
        let possibleTypes = allPossibleEntitiesList layout entityRef |> Seq.toArray

        match possibleTypes with
        | [||] -> return raise <| EntityOperationException(EOEEntryNotFound)
        | [| (realRef, bits) |] ->
            let! id = resolveKey connection globalArgs layout applyRole entityRef comments key cancellationToken
            return (id, realRef)
        | _ ->
            let entity = layout.FindEntity entityRef |> Option.get

            let mutable argumentValues = Map.mapKeys PGlobal globalArgs

            let opQuery =
                buildSelectOperation layout applyRole entityRef
                <| fun aliasRef ->
                    let keyCheck = rowKeyCheck layout entityRef key aliasRef
                    argumentValues <- Map.unionUnique argumentValues keyCheck.ArgumentValues

                    let entitySubEntity =
                        SQL.VEColumn
                            { Table = Some aliasRef
                              Name = sqlFunSubEntity }

                    let results =
                        match key with
                        | RKPrimary id -> seq { entitySubEntity }
                        | RKAlt(name, args) ->
                            let entityId =
                                SQL.VEColumn
                                    { Table = Some aliasRef
                                      Name = sqlFunId }

                            seq {
                                entityId
                                entitySubEntity
                            }

                    { Where = keyCheck.Where
                      Columns = results
                      UsedFields = keyCheck.UsedFields
                      Arguments = keyCheck.Arguments }

            let execute query args cancellationToken =
                connection.ExecuteRowValuesQuery query args cancellationToken

            match! runQuery execute (Some layout) opQuery.Query comments argumentValues cancellationToken with
            | None ->
                do!
                    countAndThrow
                        connection
                        applyRole
                        opQuery.Table
                        opQuery.WhereWithoutRole
                        opQuery.ArgumentsWithoutRole
                        argumentValues
                        cancellationToken

                return failwith "Impossible"
            | Some row ->
                match key with
                | RKPrimary id ->
                    match row with
                    | [| (_, _, subEntityValue) |] ->
                        let rawSubEntity = SQL.parseStringValue subEntityValue
                        let subEntity = parseTypeName entity.Root rawSubEntity
                        return (id, subEntity)
                    | _ -> return failwith "Impossible"
                | RKAlt(name, args) ->
                    match row with
                    | [| (_, _, idValue); (_, _, subEntityValue) |] ->
                        let rawSubEntity = SQL.parseStringValue subEntityValue
                        let subEntity = parseTypeName entity.Root rawSubEntity
                        // FIXME: will overflow in future.
                        let id = idValue |> SQL.parseIntValue |> int
                        return (id, subEntity)
                    | _ -> return failwith "Impossible"
    }

let private funRelatedId = OzmaQLName "related_id"

let private getRelatedRowIds
    (connection: QueryConnection)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (fieldRef: ResolvedFieldRef)
    (relatedId: RowId)
    (comments: string option)
    (cancellationToken: CancellationToken)
    : Task<(RowId * ResolvedEntityRef)[]> =
    task {
        let entity = layout.FindEntity fieldRef.Entity |> Option.get
        let field = Map.find fieldRef.Name entity.ColumnFields
        let possibleTypes = allPossibleEntitiesList layout fieldRef.Entity |> Seq.toArray

        let singleSubEntity =
            match possibleTypes with
            | [||] -> raise <| EntityOperationException(EOEEntryNotFound)
            | [| (realRef, bits) |] -> Some realRef
            | _ -> None

        let initialArgumentValues = Map.singleton (PLocal funRelatedId) (FInt relatedId)

        let argumentValues =
            Map.unionUnique (Map.mapKeys PGlobal globalArgs) initialArgumentValues

        let opQuery =
            buildSelectOperation layout applyRole fieldRef.Entity
            <| fun aliasRef ->
                let (idArg, arguments) = addArgument (PLocal funRelatedId) funIdArg emptyArguments

                let whereRelated =
                    SQL.VEBinaryOp(
                        SQL.VEColumn
                            { Table = Some aliasRef
                              Name = field.ColumnName },
                        SQL.BOEq,
                        SQL.VEPlaceholder idArg.PlaceholderId
                    )

                let entityId =
                    SQL.VEColumn
                        { Table = Some aliasRef
                          Name = sqlFunId }

                let usedFields =
                    Seq.singleton (
                        { Entity = Option.defaultValue fieldRef.Entity field.InheritedFrom
                          Name = fieldRef.Name },
                        usedFieldSelect
                    )

                let results =
                    if Option.isSome singleSubEntity then
                        seq { entityId }
                    else
                        let entitySubEntity =
                            SQL.VEColumn
                                { Table = Some aliasRef
                                  Name = sqlFunSubEntity }

                        seq {
                            entityId
                            entitySubEntity
                        }

                { Where = whereRelated
                  Columns = results
                  UsedFields = usedFields
                  Arguments = arguments }

        let processOne =
            match singleSubEntity with
            | None ->
                function
                | [| idValue; subEntityValue |] ->
                    let rawSubEntity = SQL.parseStringValue subEntityValue
                    let subEntity = parseTypeName entity.Root rawSubEntity
                    // FIXME: will overflow in future.
                    let id = idValue |> SQL.parseIntValue |> int
                    (id, subEntity)
                | _ -> failwith "Impossible"
            | Some subEntity ->
                function
                | [| idValue |] ->
                    // FIXME: will overflow in future.
                    let id = idValue |> SQL.parseIntValue |> int
                    (id, subEntity)
                | _ -> failwith "Impossible"

        let execute query args cancellationToken =
            connection.ExecuteQuery query args cancellationToken
            <| fun columns rows -> task { return! rows.Select(processOne).ToArrayAsync(cancellationToken) }

        return! runQuery execute (Some layout) opQuery.Query comments argumentValues cancellationToken
    }

type ReferencesRowIndex = int

type ReferencesChild =
    { Field: FieldName
      Row: ReferencesRowIndex
      DeleteAction: ReferenceDeleteAction }

and ReferencesNode =
    { Entity: ResolvedEntityRef
      Id: RowId
      References: ReferencesChild[] }

type ReferencesTree =
    { Nodes: ReferencesNode[]
      Root: ReferencesRowIndex }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

let iterDeleteReferences
    (f: ResolvedEntityRef -> RowId -> Task)
    (tree: ReferencesTree)
    : Task<Set<ReferencesRowIndex>> =
    let mutable visited = Set.empty

    let rec go deleteAction i =
        task {
            visited <- Set.add i visited
            let node = tree.Nodes.[i]

            for child in node.References do
                match child.DeleteAction with
                // Walk into CASCADE and NO ACTION nodes, as they are deleted explicitly (in NO ACTION case)
                // or their children need to be inspected (in CASCADE case).
                | RDACascade
                | RDANoAction when not (Set.contains child.Row visited) -> do! go (Some child.DeleteAction) child.Row
                | _ -> ()
            // Don't explicitly delete CASCADE nodes.
            match deleteAction with
            | Some RDACascade -> ()
            | _ -> do! f node.Entity node.Id
        }

    task {
        do! go None tree.Root
        return visited
    }

let getRelatedEntries
    (connection: QueryConnection)
    (globalArgs: LocalArgumentsMap)
    (layout: Layout)
    (applyRole: ResolvedRole option)
    (filterFields: ResolvedEntityRef -> RowId -> ResolvedFieldRef -> bool)
    (initialEntityRef: ResolvedEntityRef)
    (key: RowKey)
    (comments: string option)
    (cancellationToken: CancellationToken)
    : Task<ReferencesTree> =
    let mutable processed = Map.empty
    let mutable nodes = Map.empty
    let mutable lastId = 0

    let rec findOne (id: RowId) (entityRef: ResolvedEntityRef) (entity: ResolvedEntity) : Task<int> =
        task {
            let idx = lastId
            processed <- Map.add (entity.Root, id) idx processed
            lastId <- lastId + 1
            let! referenceLists = entity.ReferencingFields |> Map.toSeq |> Seq.mapTask (findRelated entityRef id)

            let node =
                { Entity = entityRef
                  Id = id
                  References = referenceLists |> Seq.concat |> Seq.toArray }

            nodes <- Map.add idx node nodes
            return idx
        }

    and findRelated
        (entityRef: ResolvedEntityRef)
        (relatedId: RowId)
        (refFieldRef: ResolvedFieldRef, deleteAction: ReferenceDeleteAction)
        : Task<ReferencesChild seq> =
        task {
            if not <| filterFields entityRef relatedId refFieldRef then
                return Seq.empty
            else
                let! related =
                    getRelatedRowIds
                        connection
                        globalArgs
                        layout
                        applyRole
                        refFieldRef
                        relatedId
                        comments
                        cancellationToken

                let getOne (id, subEntityRef) =
                    task {
                        let entity = layout.FindEntity subEntityRef |> Option.get

                        let! idx =
                            task {
                                match Map.tryFind (entity.Root, id) processed with
                                | Some idx -> return idx
                                | None -> return! findOne id subEntityRef entity
                            }

                        return
                            { Field = refFieldRef.Name
                              Row = idx
                              DeleteAction = deleteAction }
                    }

                return! Seq.mapTask getOne related
        }

    task {
        let! (id, subEntityRef) =
            getSubEntity connection globalArgs layout applyRole initialEntityRef key comments cancellationToken

        let subEntity = layout.FindEntity subEntityRef |> Option.get
        let! root = findOne id subEntityRef subEntity

        let nodes =
            seq { 0 .. lastId - 1 } |> Seq.map (fun idx -> nodes.[idx]) |> Seq.toArray

        return { Nodes = nodes; Root = root }
    }
