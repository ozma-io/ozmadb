module rec OzmaDB.API.Types

open System
open System.Runtime.Serialization
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Logging
open Newtonsoft.Json
open Newtonsoft.Json.Linq
open NodaTime

open OzmaDB.OzmaUtils
open OzmaDB.OzmaUtils.Serialization.Utils
open OzmaDB.Exception
open OzmaDBSchema.System
open OzmaDB.Connection
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Compile
open OzmaDB.OzmaQL.Chunk
open OzmaDB.OzmaQL.Arguments
open OzmaDB.Layout.Types
open OzmaDB.UserViews.DryRun
open OzmaDB.Actions.Types
open OzmaDB.Actions.Run
open OzmaDB.Triggers.Types
open OzmaDB.Triggers.Merge
open OzmaDB.Triggers.Run
open OzmaDB.JavaScript.Runtime
open OzmaDB.Permissions.Types
open OzmaDB.Attributes.Merge
open OzmaDB.Layout.Info
open OzmaDB.OzmaQL.Query
open OzmaDB.Layout.Domain
open OzmaDB.Operations.Preload
open OzmaDB.Operations.SaveRestore
open OzmaDB.Operations.Domain
open OzmaDB.Operations.Entity
open OzmaDB.Operations.Command

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.DDL
module SQL = OzmaDB.SQL.Query
module SQL = OzmaDB.SQL.Typecheck

[<SerializeAsObject("error")>]
type GenericErrorInfo =
    | [<CaseKey("quotaExceeded", IgnoreFields = [| "Details" |])>] GEQuotaExceeded of Details: string
    | [<CaseKey("commit")>] GECommit of Inner: IErrorDetails
    | [<CaseKey("migrationConflict")>] GEMigrationConflict
    | [<CaseKey("migration", IgnoreFields = [| "Details" |])>] GEMigration of Details: string
    | [<CaseKey("other", IgnoreFields = [| "Details" |])>] GEOther of Details: string

    member this.LogMessage =
        match this with
        | GEQuotaExceeded details -> sprintf "Quota exceeded: %s" details
        | GEMigrationConflict -> "Another migration is in progress"
        | GEMigration details -> sprintf "Failed to validate or perform the migration: %s" details
        | GECommit inner -> inner.LogMessage
        | GEOther details -> details

    [<DataMember>]
    member this.Message =
        match this with
        | GECommit inner -> inner.Message
        | _ -> this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | GEQuotaExceeded details -> 403
        | GEMigrationConflict -> 503
        | GEMigration details -> 422
        | GECommit inner -> inner.HTTPResponseCode
        | GEOther details -> 500

    member this.ShouldLog =
        match this with
        | GEQuotaExceeded details -> false
        | GEMigrationConflict -> false
        | GEMigration details -> false
        | GECommit inner -> inner.ShouldLog
        | GEOther details -> false

    member this.Details =
        match this with
        | GECommit inner -> inner.Details
        | _ -> Map.empty

    static member private LookupKey = prepareLookupCaseKey<GenericErrorInfo>
    member this.Error = GenericErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

type IContext =
    inherit IDisposable
    inherit IAsyncDisposable

    abstract member Realtime: Realtime.Feed
    abstract member RealtimeCheckpoint: Realtime.Checkpoint
    abstract member SchemaVersion: int
    abstract member Changes: OzmaDB.Operations.Changes.ChangeSet
    abstract member Transaction: DatabaseTransaction
    abstract member Preload: Preload
    abstract member TransactionId: int
    abstract member TransactionTime: Instant
    abstract member LoggerFactory: ILoggerFactory
    abstract member Engine: JSEngine

    abstract member Layout: Layout
    abstract member UserViews: PrefetchedUserViews
    abstract member Permissions: Permissions
    abstract member DefaultAttrs: MergedDefaultAttributes
    abstract member Triggers: MergedTriggers
    abstract member Domains: LayoutDomains
    abstract member PgFunctions: Map<SQL.SQLName, SQL.FunctionSignaturesMap>

    abstract member CancellationToken: CancellationToken with get, set
    // Cancellation token that is used to commit all changes.
    // Expected to be cancelled at the same time or after the primary cancellation token.
    // Its purpose is to allow long migrations without bumping max request time for users.
    abstract member CommitCancellationToken: CancellationToken with get, set
    // Set when something that a rollback does not undo has happened, for example an HTTP POST from JavaScript.
    // Such work must not be silently retried from scratch.
    abstract member HasExternalEffects: bool with get, set

    abstract member SetForceAllowBroken: unit -> unit
    abstract member ScheduleMigration: unit -> unit
    // Validates the scheduled migration without committing it or touching the cached state.
    abstract member ValidateMigration: DryRunMode -> Task<MigrationValidation>
    abstract member ScheduleBeforeCommit: string -> (Layout -> Task<Result<unit, GenericErrorInfo>>) -> unit
    abstract member Commit: unit -> Task<Result<unit, GenericErrorInfo>>
    abstract member CheckIntegrity: unit -> Task
    abstract member GetAnonymousView: bool -> string -> Task<PrefetchedUserView>
    abstract member GetAnonymousCommand: bool -> string -> Task<CompiledCommandExpr>
    abstract member ResolveAnonymousView: bool -> SchemaName option -> string -> Task<PrefetchedUserView>
    abstract member WriteEvent: EventEntry -> unit
    abstract member SetAPI: IOzmaDBAPI -> unit
    abstract member FindAction: ActionRef -> Result<ActionScript, exn> option
    abstract member FindTrigger: TriggerRef -> PreparedTrigger option
    // Apply a role's permissions to a compiled user view, reusing a previously computed result
    // when the same view has already been restricted for the same role.
    abstract member GetRoleView: CompiledViewExpr -> ResolvedRoleRef -> ResolvedRole -> CompiledViewExpr

[<NoEquality; NoComparison>]
type RoleInfo =
    { Role: ResolvedRole option
      Ref: ResolvedRoleRef option
      CanRead: bool }

[<NoEquality; NoComparison>]
type RoleType =
    | RTRoot
    | RTRole of RoleInfo

    member this.IsRoot =
        match this with
        | RTRoot -> true
        | _ -> false

type RequestQuota =
    { MaxSize: int option // MiB
      MaxUsers: int option }

[<NoEquality; NoComparison>]
type RequestUser =
    { Id: int option
      Type: RoleType
      Name: UserName }

[<NoEquality; NoComparison>]
type RequestUserInfo =
    { Saved: RequestUser
      Effective: RequestUser
      Language: string
      Theme: string }

[<SerializeAsObject("type")>]
type EventSource =
    | [<CaseKey("api")>] ESAPI
    | [<CaseKey("trigger", Type = CaseSerialization.InnerObject)>] ESTrigger of TriggerRef
    | [<CaseKey("action", Type = CaseSerialization.InnerObject)>] ESAction of ActionRef

    override this.ToString() =
        match this with
        | ESAPI -> "API"
        | ESTrigger trig -> sprintf "(trigger %O)" trig
        | ESAction ref -> sprintf "(action %O)" ref

[<JsonConverter(typeof<PretendRoleConverter>)>]
type PretendRole =
    | PRRole of ResolvedRoleRef
    | PRRoot

and PretendRoleConverter() =
    inherit JsonConverter<PretendRole>()

    override this.ReadJson
        (reader: JsonReader, objectType: Type, existingValue, hasExistingValue, serializer: JsonSerializer)
        : PretendRole =
        match reader.Value with
        | :? string as "root" -> PRRoot
        | _ ->
            let ref = serializer.Deserialize<ResolvedRoleRef>(reader)
            PRRole ref

    override this.WriteJson(writer: JsonWriter, value: PretendRole, serializer: JsonSerializer) : unit =
        match value with
        | PRRole role -> serializer.Serialize(writer, role)
        | PRRoot -> writer.WriteValue "root"

type PretendRoleRequest =
    { AsRole: PretendRole }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

type PretendUserRequest = { AsUser: UserName }

type PretendErrorInfo =
    | PEUserNotFound
    | PERoleNotFound
    | PEAccessDenied
    | PENoUserRole

    member this.LogMessage =
        match this with
        | PEUserNotFound -> "User not found"
        | PERoleNotFound -> "Role not found"
        | PEAccessDenied -> "Access denied"
        | PENoUserRole -> "User has no role"

    [<DataMember>]
    member this.Message = this.LogMessage

    member this.ShouldLog =
        match this with
        | PEUserNotFound -> false
        | PERoleNotFound -> false
        | PEAccessDenied -> true
        | PENoUserRole -> false

    member this.Details = Map.empty

    member this.HTTPResponseCode =
        match this with
        | PEUserNotFound -> 404
        | PERoleNotFound -> 404
        | PEAccessDenied -> 403
        | PENoUserRole -> 422

    static member private LookupKey = prepareLookupCaseKey<PretendErrorInfo>
    member this.Error = PretendErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.LogMessage = this.LogMessage
        member this.Message = this.Message
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

type IRequestContext =
    abstract Context: IContext with get
    abstract User: RequestUserInfo with get
    abstract GlobalArguments: LocalArgumentsMap with get
    abstract Source: EventSource with get
    abstract Quota: RequestQuota with get
    abstract Logger: ILogger with get
    // Set for `/introspection/dry_run`: outbound HTTP is refused and out-of-transaction events are dropped.
    abstract IsDryRun: bool with get, set

    abstract member WriteEvent: (EventEntry -> unit) -> unit
    abstract member WriteEventSync: (EventEntry -> unit) -> Task
    abstract member RunWithSource: EventSource -> (unit -> Task<'a>) -> Task<'a>
    abstract member PretendRole: PretendRoleRequest -> (unit -> Task<'a>) -> Task<Result<'a, PretendErrorInfo>>
    abstract member PretendUser: PretendUserRequest -> (unit -> Task<'a>) -> Task<Result<'a, PretendErrorInfo>>
    abstract member IsPrivileged: bool

[<SerializeAsObject("error")>]
type UserViewErrorInfo =
    | [<CaseKey("accessDenied", IgnoreFields = [| "Details" |])>] UVEAccessDenied of Details: string
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] UVERequest of Details: string
    | [<CaseKey("other", IgnoreFields = [| "Details" |])>] UVEOther of Details: string
    | [<CaseKey("notFound", IgnoreFields = [| "Details" |])>] UVENotFound
    | [<CaseKey(null, Type = CaseSerialization.InnerObject)>] UVEExecution of OzmaQLExecutionError

    member this.LogMessage =
        match this with
        | UVEAccessDenied msg -> sprintf "User view access denied: %s" msg
        | UVERequest msg -> msg
        | UVEOther msg -> msg
        | UVENotFound -> "User view not found"
        | UVEExecution inner -> sprintf "User view execution failed: %s" inner.LogMessage

    [<DataMember>]
    member this.Message =
        match this with
        | UVEAccessDenied msg -> "User view access denied"
        | UVEExecution inner -> sprintf "User view execution failed: %s" inner.Message
        | _ -> this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | UVEAccessDenied msg -> 403
        | UVERequest msg -> 422
        | UVEOther msg -> 500
        | UVENotFound -> 404
        | UVEExecution inner -> inner.HTTPResponseCode

    member this.ShouldLog =
        match this with
        | UVEAccessDenied msg -> true
        | UVERequest msg -> false
        | UVEOther msg -> false
        | UVENotFound -> false
        | UVEExecution inner -> inner.ShouldLog

    member this.Details =
        match this with
        | UVEExecution inner -> inner.Details
        | _ -> Map.empty

    static member private LookupKey = prepareLookupCaseKey<UserViewErrorInfo>

    member this.Error =
        match this with
        | UVEExecution inner -> inner.Error
        | _ -> UserViewErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

[<SerializeAsObject("type")>]
type UserViewSource =
    | [<CaseKey("anonymous")>] UVAnonymous of Query: string
    | [<CaseKey("named", Type = CaseSerialization.InnerObject)>] UVNamed of ResolvedUserViewRef

    override this.ToString() =
        match this with
        | UVNamed ref -> string ref
        | UVAnonymous query -> sprintf "(anonymous: %s)" query

[<NoEquality; NoComparison>]
type ExecutedViewExpr =
    { Attributes: ExecutedAttributesMap
      ColumnAttributes: ExecutedAttributesMap[]
      ArgumentAttributes: Map<ArgumentName, ExecutedAttributesMap>
      Rows: ExecutedRow[] }

[<NoEquality; NoComparison>]
type UserViewEntriesResponse =
    { Realtime: Realtime.Snapshot
      Info: UserViewInfo
      Result: ExecutedViewExpr
      // Set when the view uses `request_lines_number()` but the client asked to defer counting;
      // attributes are returned with a `NULL` count and the client is expected to fetch it separately.
      [<DataMember(EmitDefaultValue = false)>]
      DeferredRequestLinesNumber: bool }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

[<NoEquality; NoComparison>]
type UserViewInfoResponse =
    { Realtime: Realtime.Snapshot
      Info: UserViewInfo
      ConstAttributes: ExecutedAttributesMap
      ConstColumnAttributes: ExecutedAttributesMap[]
      ConstArgumentAttributes: Map<ArgumentName, ExecutedAttributesMap> }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

type UserViewFlags =
    { [<DataMember(EmitDefaultValue = false)>]
      ForceRecompile: bool
      [<DataMember(EmitDefaultValue = false)>]
      NoAttributes: bool
      [<DataMember(EmitDefaultValue = false)>]
      NoTracking: bool
      [<DataMember(EmitDefaultValue = false)>]
      NoPuns: bool
      [<DataMember(EmitDefaultValue = false)>]
      DeferRequestLinesNumber: bool }

let emptyUserViewFlags =
    { ForceRecompile = false
      NoAttributes = false
      NoTracking = false
      NoPuns = false
      DeferRequestLinesNumber = false }
    : UserViewFlags

type UserViewInfoRequest =
    { Source: UserViewSource
      [<DataMember(EmitDefaultValue = false)>]
      Flags: UserViewFlags option }

type UserViewExplainRequest =
    { Source: UserViewSource
      [<DataMember(EmitDefaultValue = false)>]
      Args: RawArguments option
      [<DataMember(EmitDefaultValue = false)>]
      Chunk: SourceQueryChunk option
      [<DataMember(EmitDefaultValue = false)>]
      Flags: UserViewFlags option
      [<DataMember(EmitDefaultValue = false)>]
      ExplainFlags: SQL.ExplainOptions option }

type UserViewRequest =
    { Source: UserViewSource
      [<DataMember(EmitDefaultValue = false)>]
      Args: RawArguments
      [<DataMember(EmitDefaultValue = false)>]
      Chunk: SourceQueryChunk option
      [<DataMember(EmitDefaultValue = false)>]
      Flags: UserViewFlags option }

// The index stays inside the server. Positions refer to the last acknowledged page.
[<NoEquality; NoComparison>]
type RealtimePage =
    { Keys: SQL.Value[]
      Positions: Collections.Generic.IReadOnlyDictionary<SQL.Value, int>
      Total: int option }

[<NoEquality; NoComparison>]
type RealtimeDelta = { Destinations: int[]; Moves: int[][] }

[<NoEquality; NoComparison>]
type RealtimeView =
    { Entries: UserViewEntriesResponse
      Page: RealtimePage option
      Delta: RealtimeDelta option }

type IUserViewsAPI =
    abstract member GetUserViewInfo: UserViewInfoRequest -> Task<Result<UserViewInfoResponse, UserViewErrorInfo>>
    abstract member GetUserViewExplain: UserViewExplainRequest -> Task<Result<ExplainedViewExpr, UserViewErrorInfo>>
    abstract member GetUserView: UserViewRequest -> Task<Result<UserViewEntriesResponse, UserViewErrorInfo>>

    abstract member GetRealtimeView:
        UserViewRequest ->
        (Realtime.Snapshot * RealtimePage option) option ->
            Task<Result<RealtimeView, UserViewErrorInfo>>

[<SerializeAsObject("error")>]
type EntityErrorInfo =
    | [<CaseKey("exception", IgnoreFields = [| "Details" |])>] EEException of Details: string * UserData: JToken option
    | [<CaseKey("trigger")>] EETrigger of Schema: SchemaName * Name: TriggerName * Inner: IErrorDetails
    | [<CaseKey(null, Type = CaseSerialization.InnerObject)>] EEOperation of EntityOperationError
    | [<CaseKey(null, Type = CaseSerialization.InnerObject)>] EECommand of CommandError

    member this.LogMessage =
        match this with
        | EEException(msg, data) -> msg
        | EETrigger(schema, name, inner) -> sprintf "Error while running trigger %O.%O: %s" schema name inner.Message
        | EEOperation err -> err.LogMessage
        | EECommand err -> err.LogMessage

    [<DataMember>]
    member this.Message =
        match this with
        | EEOperation err -> err.Message
        | EECommand err -> err.Message
        | _ -> this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | EEException(details, data) -> 500
        | EETrigger(schema, name, inner) -> 500
        | EEOperation inner -> inner.HTTPResponseCode
        | EECommand inner -> inner.HTTPResponseCode

    member this.ShouldLog =
        match this with
        | EEException(details, data) -> Option.isNone data
        // Better to log any errors from triggers.
        | EETrigger(schema, name, inner) -> inner.ShouldLog
        | EEOperation inner -> inner.ShouldLog
        | EECommand inner -> inner.ShouldLog

    member this.Details =
        match this with
        | EEException(details, data) -> Map.empty
        | EETrigger(schema, name, inner) -> inner.Details
        | EEOperation inner -> inner.Details
        | EECommand inner -> inner.Details

    static member private LookupKey = prepareLookupCaseKey<EntityErrorInfo>

    member this.Error =
        match this with
        | EEOperation inner -> inner.Error
        | EECommand inner -> inner.Error
        | _ -> EntityErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

[<SerializeAsObject("type")>]
type RawRowKey =
    | [<CaseKey("primary", Type = CaseSerialization.InnerValue)>] RRKPrimary of RowId
    | [<CaseKey(null)>] RRKAlt of Alt: ConstraintName * Keys: RawArguments

[<NoEquality; NoComparison>]
type InsertEntryRequest =
    { Entity: ResolvedEntityRef
      mutable Fields: RawArguments }

    [<System.ComponentModel.DefaultValue(null)>]
    [<DataMember>]
    [<JsonProperty(Required = Required.DisallowNull, DefaultValueHandling = DefaultValueHandling.Ignore)>]
    member private this.Entries
        with set fields = this.Fields <- fields

[<NoEquality; NoComparison>]
type UpdateEntryRequest =
    { Entity: ResolvedEntityRef
      Id: RawRowKey
      mutable Fields: RawArguments }

    [<System.ComponentModel.DefaultValue(null)>]
    [<DataMember>]
    [<JsonProperty(Required = Required.DisallowNull, DefaultValueHandling = DefaultValueHandling.Ignore)>]
    member private this.Entries
        with set fields = this.Fields <- fields

[<NoEquality; NoComparison>]
type DeleteEntryRequest =
    { Entity: ResolvedEntityRef
      Id: RawRowKey }

[<NoEquality; NoComparison>]
type CommandRequest =
    { Command: string
      [<DataMember(EmitDefaultValue = false)>]
      Args: RawArguments }

[<SerializeAsObject("type")>]
[<NoEquality; NoComparison>]
type TransactionOp =
    | [<CaseKey("insert", Type = CaseSerialization.InnerObject)>] TInsertEntity of InsertEntryRequest
    | [<CaseKey("update", Type = CaseSerialization.InnerObject)>] TUpdateEntity of UpdateEntryRequest
    | [<CaseKey("delete", Type = CaseSerialization.InnerObject)>] TDeleteEntity of DeleteEntryRequest
    | [<CaseKey("recursiveDelete", Type = CaseSerialization.InnerObject)>] TRecursiveDeleteEntity of DeleteEntryRequest
    | [<CaseKey("command", Type = CaseSerialization.InnerObject)>] TCommand of CommandRequest

type InsertEntryResponse =
    { Id: RowId option }

    member this.ShouldLog = true

    member this.Details =
        match this.Id with
        | Some id -> Map.singleton "id" (JToken.op_Implicit id)
        | None -> Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

type UpdateEntryResponse =
    { Id: RowId }

    member this.ShouldLog = true

    member this.Details = Map.singleton "id" (JToken.op_Implicit this.Id)

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

type DeleteEntryResponse =
    { Id: RowId }

    member this.ShouldLog = true

    member this.Details = Map.singleton "id" (JToken.op_Implicit this.Id)

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

[<SerializeAsObject("type")>]
type TransactionOpResponse =
    | [<CaseKey("insert", Type = CaseSerialization.InnerObject)>] TRInsertEntity of InsertEntryResponse
    | [<CaseKey("update", Type = CaseSerialization.InnerObject)>] TRUpdateEntity of UpdateEntryResponse
    | [<CaseKey("delete", Type = CaseSerialization.InnerObject)>] TRDeleteEntity
    | [<CaseKey("recursiveDelete", Type = CaseSerialization.InnerObject)>] TRRecursiveDeleteEntity of
        Deleted: ReferencesTree
    | [<CaseKey("command", Type = CaseSerialization.InnerObject)>] TRCommand

[<NoEquality; NoComparison>]
type TransactionRequest = { Operations: TransactionOp[] }

[<NoEquality; NoComparison>]
type TransactionErrorInfo =
    { Operation: int
      Inner: IErrorDetails }

    member this.LogMessage = this.Inner.LogMessage

    [<DataMember>]
    member this.Message = this.Inner.Message

    member this.HTTPResponseCode = this.Inner.HTTPResponseCode
    member this.ShouldLog = this.Inner.ShouldLog
    member this.Details = this.Inner.Details

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    [<DataMember>]
    member this.Error = "transaction"

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

[<NoEquality; NoComparison>]
type TransactionResponse =
    { Results: TransactionOpResponse[] }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

[<NoEquality; NoComparison>]
type GetEntityInfoRequest = { Entity: ResolvedEntityRef }

[<NoEquality; NoComparison>]
type GetRelatedEntriesRequest =
    { Entity: ResolvedEntityRef
      Id: RawRowKey }

[<NoEquality; NoComparison>]
type InsertEntriesRequest =
    { Entity: ResolvedEntityRef
      Entries: RawArguments seq }

type InsertEntriesResponse = { Entries: InsertEntryResponse[] }

type IEntitiesAPI =
    abstract member GetEntityInfo: GetEntityInfoRequest -> Task<Result<SerializedEntity, EntityErrorInfo>>
    abstract member InsertEntries: InsertEntriesRequest -> Task<Result<InsertEntriesResponse, TransactionErrorInfo>>
    abstract member UpdateEntry: UpdateEntryRequest -> Task<Result<UpdateEntryResponse, EntityErrorInfo>>
    abstract member DeleteEntry: DeleteEntryRequest -> Task<Result<unit, EntityErrorInfo>>
    abstract member GetRelatedEntries: GetRelatedEntriesRequest -> Task<Result<ReferencesTree, EntityErrorInfo>>
    abstract member RecursiveDeleteEntry: DeleteEntryRequest -> Task<Result<ReferencesTree, EntityErrorInfo>>
    abstract member RunCommand: CommandRequest -> Task<Result<unit, EntityErrorInfo>>
    abstract member RunTransaction: TransactionRequest -> Task<Result<TransactionResponse, TransactionErrorInfo>>
    abstract member DeferConstraints: (unit -> Task<'a>) -> Task<Result<'a, EntityErrorInfo>>

[<SerializeAsObject("error")>]
type SaveErrorInfo =
    | [<CaseKey("accessDenied")>] RSEAccessDenied
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] RSERequest of Details: string

    member this.LogMessage =
        match this with
        | RSEAccessDenied -> "Dump access denied"
        | RSERequest msg -> msg

    [<DataMember>]
    member this.Message = this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | RSEAccessDenied -> 403
        | RSERequest msg -> 422

    member this.ShouldLog =
        match this with
        | RSEAccessDenied -> true
        | RSERequest msg -> false

    member this.Details = Map.empty

    static member private LookupKey = prepareLookupCaseKey<SaveErrorInfo>
    member this.Error = SaveErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

[<SerializeAsObject("error")>]
type RestoreErrorInfo =
    | [<CaseKey("accessDenied")>] RREAccessDenied
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] RRERequest of Details: string

    member this.LogMessage =
        match this with
        | RREAccessDenied -> "Restore access denied"
        | RRERequest msg -> msg

    [<DataMember>]
    member this.Message = this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | RREAccessDenied -> 403
        | RRERequest msg -> 422

    member this.ShouldLog =
        match this with
        | RREAccessDenied -> true
        | RRERequest msg -> false

    member this.Details = Map.empty

    static member private LookupKey = prepareLookupCaseKey<RestoreErrorInfo>
    member this.Error = RestoreErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

[<JsonConverter(typeof<OnlyCustomEntitiesConverter>)>]
type OnlyCustomEntities =
    | OCFalse
    | OCTrue
    | OCPreloaded

and OnlyCustomEntitiesConverter() =
    inherit JsonConverter<OnlyCustomEntities>()

    override this.ReadJson
        (reader: JsonReader, objectType: Type, existingValue, hasExistingValue, serializer: JsonSerializer)
        : OnlyCustomEntities =
        match reader.TokenType with
        | JsonToken.String ->
            match reader.ReadAsString() with
            | "preloaded" -> OCPreloaded
            | _ -> raise <| JsonSerializationException("Invalid value for OnlyCustomEntities")
        | JsonToken.Boolean ->
            let value = reader.ReadAsBoolean()
            assert value.HasValue
            if value.Value then OCTrue else OCFalse
        | _ -> raise <| JsonSerializationException("Invalid value for OnlyCustomEntities")

    override this.WriteJson(writer: JsonWriter, value: OnlyCustomEntities, serializer: JsonSerializer) : unit =
        match value with
        | OCTrue -> writer.WriteValue true
        | OCFalse -> writer.WriteValue false
        | OCPreloaded -> writer.WriteValue "preloaded"

type SaveSchemaSettings =
    { OnlyCustomEntities: OnlyCustomEntities option }

[<SerializeAsObject("type"); NoEquality; NoComparison>]
type SaveSchemasRequest =
    | [<CaseKey("specified")>] SRSpecified of Schemas: Map<SchemaName, SaveSchemaSettings>
    | [<CaseKey("all", Type = CaseSerialization.InnerObject)>] SRAll of Settings: SaveSchemaSettings
    | [<CaseKey("nonPreloaded", Type = CaseSerialization.InnerObject)>] SRNonPreloaded of Settings: SaveSchemaSettings

[<NoEquality; NoComparison>]
type SaveSchemasResponse =
    { Schemas: Map<SchemaName, SavedSchemaData> }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

[<NoEquality; NoComparison>]
type RestoreSchemasFlags =
    { [<DataMember(EmitDefaultValue = false)>]
      DropOthers: bool }

let emptyRestoreSchemasFlags = { DropOthers = false }: RestoreSchemasFlags

[<NoEquality; NoComparison>]
type RestoreSchemasRequest =
    { Schemas: Map<SchemaName, SavedSchemaData>
      [<DataMember(EmitDefaultValue = false)>]
      Flags: RestoreSchemasFlags option }

[<NoEquality; NoComparison>]
type RestoreStreamSchemasRequest =
    { [<DataMember(EmitDefaultValue = false)>]
      Flags: RestoreSchemasFlags option }

type ISaveRestoreAPI =
    abstract member SaveSchemas: SaveSchemasRequest -> Task<Result<SaveSchemasResponse, SaveErrorInfo>>
    abstract member RestoreSchemas: RestoreSchemasRequest -> Task<Result<unit, RestoreErrorInfo>>

[<NoEquality; NoComparison>]
type RunActionRequest =
    { Action: ActionRef
      [<DataMember(EmitDefaultValue = false)>]
      Args: JObject option }

module ActionFinishStatus =
    [<Literal>]
    let Success = "success"

    [<Literal>]
    let Warning = "warning"

    [<Literal>]
    let Error = "error"

[<NoEquality; NoComparison>]
type ActionFinishInfo =
    { Status: string // "success" | "warning" | "error"
      UserData: JToken option
      Message: string option }

    member this.IsSuccess = this.Status = ActionFinishStatus.Success

[<NoEquality; NoComparison>]
type ActionResponse =
    { Result: JObject option
      FinishInfo: ActionFinishInfo option }

    // Successful runs are far too noisy to keep, but an action that finished
    // with a warning or an error is exactly what one needs in the event log
    // when a user reports a toast nobody can account for afterwards.
    member this.ShouldLog =
        match this.FinishInfo with
        | Some info -> not info.IsSuccess
        | None -> false

    member this.Details =
        match this.FinishInfo with
        | Some info when not info.IsSuccess ->
            let details = Map.singleton "status" (JToken.op_Implicit info.Status: JToken)

            match info.Message with
            | Some message -> Map.add "message" (JToken.op_Implicit message: JToken) details
            | None -> details
        | _ -> Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

[<SerializeAsObject("error")>]
[<NoEquality; NoComparison>]
type ActionErrorInfo =
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] AERequest of Details: string
    | [<CaseKey("exception", IgnoreFields = [| "Details" |])>] AEException of Details: string * UserData: JToken option
    | [<CaseKey("other", IgnoreFields = [| "Details" |])>] AEOther of Details: string

    member this.LogMessage =
        match this with
        | AERequest msg -> msg
        | AEException(msg, userData) -> msg
        | AEOther msg -> msg

    [<DataMember>]
    member this.Message = this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | AERequest msg -> 412
        | AEException(details, userData) -> 500
        | AEOther msg -> 500

    member this.ShouldLog =
        match this with
        | AERequest msg -> false
        | AEException(details, data) -> Option.isNone data
        | AEOther details -> false

    member this.Details = Map.empty

    static member private LookupKey = prepareLookupCaseKey<ActionErrorInfo>
    member this.Error = ActionErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

type IActionsAPI =
    abstract member RunAction: RunActionRequest -> Task<Result<ActionResponse, ActionErrorInfo>>

[<NoEquality; NoComparison>]
type UserPermissions = { IsRoot: bool }

type IPermissionsAPI =
    abstract member UserPermissions: UserPermissions

[<NoEquality; NoComparison>]
type DomainValuesResponse =
    { Values: DomainValue[]
      PunType: SQL.SimpleValueType
      Hash: string }

    member this.ShouldLog = false
    member this.Details = Map.empty

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

[<SerializeAsObject("error")>]
type DomainErrorInfo =
    | [<CaseKey("request", IgnoreFields = [| "Details" |])>] DERequest of Details: string
    | [<CaseKey(null, Type = CaseSerialization.InnerObject)>] DEDomain of DomainError

    member this.LogMessage =
        match this with
        | DERequest msg -> msg
        | DEDomain inner -> inner.LogMessage

    [<DataMember>]
    member this.Message =
        match this with
        | DEDomain inner -> inner.Message
        | _ -> this.LogMessage

    member this.HTTPResponseCode =
        match this with
        | DERequest details -> 422
        | DEDomain inner -> inner.HTTPResponseCode

    member this.ShouldLog =
        match this with
        | DERequest details -> false
        | DEDomain inner -> inner.ShouldLog

    member this.Details =
        match this with
        | DERequest details -> Map.empty
        | DEDomain inner -> inner.Details

    static member private LookupKey = prepareLookupCaseKey<DomainErrorInfo>

    member this.Error =
        match this with
        | DEDomain inner -> inner.Error
        | _ -> DomainErrorInfo.LookupKey this |> Option.get

    interface ILoggableResponse with
        member this.ShouldLog = this.ShouldLog
        member this.Details = this.Details

    interface IErrorDetails with
        member this.Message = this.Message
        member this.LogMessage = this.LogMessage
        member this.HTTPResponseCode = this.HTTPResponseCode
        member this.Error = this.Error

type DomainFlags = { ForceRecompile: bool }

let emptyDomainFlags = { ForceRecompile = false }: DomainFlags

type GetDomainValuesRequest =
    { Field: ResolvedFieldRef
      [<DataMember(EmitDefaultValue = false)>]
      Id: RawRowKey option
      [<DataMember(EmitDefaultValue = false)>]
      Chunk: SourceQueryChunk option
      [<DataMember(EmitDefaultValue = false)>]
      Flags: DomainFlags option }

type GetDomainExplainRequest =
    { Field: ResolvedFieldRef
      [<DataMember(EmitDefaultValue = false)>]
      Id: RawRowKey option
      [<DataMember(EmitDefaultValue = false)>]
      Chunk: SourceQueryChunk option
      [<DataMember(EmitDefaultValue = false)>]
      Flags: DomainFlags option
      [<DataMember(EmitDefaultValue = false)>]
      ExplainFlags: SQL.ExplainOptions option }

type IDomainsAPI =
    abstract member GetDomainValues: GetDomainValuesRequest -> Task<Result<DomainValuesResponse, DomainErrorInfo>>
    abstract member GetDomainExplain: GetDomainExplainRequest -> Task<Result<ExplainedQuery, DomainErrorInfo>>

type ValidateQueryRequest =
    { Query: string
      [<DataMember(EmitDefaultValue = false)>]
      HomeSchema: SchemaName option }

type ValidateErrorKind =
    | [<CaseKey("parse")>] VEKParse
    | [<CaseKey("resolve")>] VEKResolve
    | [<CaseKey("compile")>] VEKCompile
    | [<CaseKey("syntax")>] VEKSyntax
    | [<CaseKey("migration")>] VEKMigration
    | [<CaseKey("migration_conflict")>] VEKMigrationConflict
    | [<CaseKey("lock_timeout")>] VEKLockTimeout
    | [<CaseKey("timeout")>] VEKTimeout
    | [<CaseKey("read_only")>] VEKReadOnly
    | [<CaseKey("sql")>] VEKSql
    | [<CaseKey("extension_missing")>] VEKExtensionMissing
    | [<CaseKey("result_too_large")>] VEKResultTooLarge

type ValidateErrorItem =
    { Message: string
      Kind: ValidateErrorKind
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Line: int option
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Column: int option
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Path: string option }

type DryRunMode =
    // Resolve everything without executing DDL or user view queries.
    | DRPlan
    // Also apply DDL and run user views, like a real migration, but never commit.
    | DRFull

type MigrationValidation =
    { Ok: bool
      Errors: ValidateErrorItem list
      Ddl: string list
      BrokenObjects: string list }

type ValidateColumn =
    { Name: string
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      ValueType: string option }

type ValidateArgument =
    { Name: string
      ArgType: string
      Optional: bool }

// Absent values are sent as explicit `null`s, overriding the global `NullValueHandling.Ignore`.
[<NoEquality; NoComparison>]
type ValidateResult =
    { Ok: bool
      Errors: ValidateErrorItem[]
      Columns: ValidateColumn[]
      Arguments: ValidateArgument[]
      // Schema -> entity -> sorted field names.
      Used: Map<string, Map<string, string[]>>
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Sql: string option }

type SchemaEntitySummary =
    { Name: string
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Parent: string option
      IsAbstract: bool
      IsFrozen: bool }

type SchemaSummary =
    { Schema: string
      Entities: SchemaEntitySummary[] }

type EntityColumnField =
    { Name: string
      Type: string
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Default: string option
      IsNullable: bool
      IsImmutable: bool
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      InheritedFrom: string option }

// `Expression` is the stored source text, `ResolvedExpression` its resolved rendering.
type EntityComputedField =
    { Name: string
      Expression: string
      IsVirtual: bool
      IsMaterialized: bool
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      InheritedFrom: string option
      IsBroken: bool
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Error: string option
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      ResolvedExpression: string option }

type EntityCheckConstraint =
    { Name: string
      Expression: string
      ResolvedExpression: string }

type EntityUniqueConstraint = { Name: string; Columns: string[] }

type EntityIndex =
    { Name: string
      Expressions: string[]
      IsUnique: bool }

type EntityReference = { Field: string; Target: string }

type EntityDetails =
    { Name: string
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Parent: string option
      Children: string[]
      MainField: string
      ColumnFields: EntityColumnField[]
      ComputedFields: EntityComputedField[]
      CheckConstraints: EntityCheckConstraint[]
      UniqueConstraints: EntityUniqueConstraint[]
      Indexes: EntityIndex[]
      References: EntityReference[] }

type DependencyItem =
    { Kind: string
      Schema: string
      Name: string
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Entity: string option
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Detail: string option
      Confidence: string }

type DependenciesResult = { Ok: bool; Items: DependencyItem[] }

type DependenciesError =
    | DEEntityNotFound
    | DEFieldNotFound

// Search `kinds` parameter value -> kind of the reported matches.
let searchKinds =
    Map.ofList
        [ ("actions", "action")
          ("triggers", "trigger")
          ("modules", "module")
          ("user_views", "user_view")
          ("computed_fields", "computed_field")
          ("check_constraints", "check_constraint")
          ("role_rules", "role_rule") ]

type SearchRequest =
    { Query: string
      IsRegex: bool
      CaseSensitive: bool
      Kinds: string[]
      Limit: int }

type SearchMatch =
    { Kind: string
      Schema: string
      Name: string
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Entity: string option
      // Rule part ("select", "update", "delete", "check") for role rules.
      [<JsonProperty(NullValueHandling = NullValueHandling.Include)>]
      Part: string option
      Line: int
      Column: int
      Excerpt: string }

type SearchError = { Kind: string; Message: string }

type SearchResult =
    { Ok: bool
      Errors: SearchError[]
      Truncated: bool
      Matches: SearchMatch[] }

// Accepted `kind` values of a code check; all of them are loaded as ES modules.
let codeCheckKinds = set [ "action"; "trigger"; "module" ]

type CodeCheckRequest = { Kind: string; Source: string }

type CodeCheckResult =
    { Ok: bool
      Errors: ValidateErrorItem[]
      Warnings: string[] }

type SqlParam =
    | SPString of string
    | SPInt of int64
    | SPDecimal of decimal
    | SPBool of bool
    | SPNull

type SqlQueryRequest =
    { Sql: string
      Params: SqlParam[]
      TimeoutMs: int
      MaxRows: int }

type SqlColumn =
    { Name: string
      PgType: string
      // `Some true` when some json/jsonb values of the column are returned as strings because of their size.
      [<DataMember(EmitDefaultValue = false)>]
      JsonAsText: bool option }

[<NoEquality; NoComparison>]
type SqlQueryResult =
    { Ok: bool
      Errors: ValidateErrorItem[]
      Columns: SqlColumn[]
      Rows: JToken[][]
      Truncated: bool }

type RunSqlError =
    // dblink/postgres_fdw open separate read-write connections, and privileged roles can bypass read-only.
    | RSEUnsafeDatabase

type IIntrospectionAPI =
    abstract member ValidateQuery: ValidateQueryRequest -> Task<ValidateResult>
    abstract member GetSchemas: unit -> Task<SchemaSummary[]>
    abstract member GetEntity: ResolvedEntityRef -> Task<EntityDetails option>

    abstract member GetDependencies:
        ResolvedEntityRef -> FieldName option -> Task<Result<DependenciesResult, DependenciesError>>

    abstract member Search: SearchRequest -> Task<SearchResult>
    abstract member CheckCode: CodeCheckRequest -> Task<CodeCheckResult>
    abstract member RunSql: SqlQueryRequest -> Task<Result<SqlQueryResult, RunSqlError>>
    // `None` for an unknown report.
    abstract member PgReport: string -> Task<SqlQueryResult option>

type IOzmaDBAPI =
    abstract member Request: IRequestContext
    abstract member UserViews: IUserViewsAPI
    abstract member Entities: IEntitiesAPI
    abstract member SaveRestore: ISaveRestoreAPI
    abstract member Actions: IActionsAPI
    abstract member Permissions: IPermissionsAPI
    abstract member Domains: IDomainsAPI
    abstract member Introspection: IIntrospectionAPI

let dummyOzmaDBAPI =
    { new IOzmaDBAPI with
        member this.Request = failwith "Attempted to access dummy API"
        member this.UserViews = failwith "Attempted to access dummy API"
        member this.Entities = failwith "Attempted to access dummy API"
        member this.SaveRestore = failwith "Attempted to access dummy API"
        member this.Actions = failwith "Attempted to access dummy API"
        member this.Permissions = failwith "Attempted to access dummy API"
        member this.Domains = failwith "Attempted to access dummy API"
        member this.Introspection = failwith "Attempted to access dummy API" }

type EmptyRequest =
    new() = { }

let emptyRequest = EmptyRequest()

let getReadRole =
    function
    | RTRoot -> None
    | RTRole role when role.CanRead -> None
    | RTRole role -> role.Role

let getWriteRole =
    function
    | RTRoot -> None
    | RTRole role -> Some(Option.defaultValue emptyResolvedRole role.Role)

let logAPIResponse<'Request, 'Response when 'Response :> ILoggableResponse>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    (response: 'Response)
    =
    task {
        let responseStr = JsonConvert.SerializeObject response

        if response.ShouldLog then
            do!
                rctx.WriteEventSync(fun event ->
                    event.Type <- name
                    event.Request <- JsonConvert.SerializeObject request
                    event.Response <- responseStr
                    event.Details <- JsonConvert.SerializeObject response.Details)

        rctx.Logger.LogInformation(
            "Request {name} from {source} is finished with result {response}",
            name,
            rctx.Source,
            responseStr
        )
    }

let logAPISuccess<'Request> (rctx: IRequestContext) (name: string) (request: 'Request) : Task =
    task {
        do!
            rctx.WriteEventSync(fun event ->
                event.Type <- name
                event.Request <- JsonConvert.SerializeObject request
                event.Response <- "{}"
                event.Details <- "{}")

        rctx.Logger.LogInformation("Request {name} from {source} is finished", name, rctx.Source)
    }

let logAPIError<'Request, 'Error when 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    (error: 'Error)
    =
    if error.ShouldLog then
        rctx.WriteEvent(fun event ->
            let json = JObject.FromObject error
            json.["message"] <- error.LogMessage
            event.Type <- name
            event.Request <- JsonConvert.SerializeObject request
            event.Error <- json.ToString()
            event.Details <- JsonConvert.SerializeObject error.Details)

let logAPIResult<'Request, 'Response, 'Error when 'Response :> ILoggableResponse and 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    (result: Result<'Response, 'Error>)
    : Task =
    task {
        match result with
        | Ok response -> do! logAPIResponse rctx name request response
        | Error error -> logAPIError rctx name request error
    }

let logAPINoResult<'Request, 'Response, 'Error when 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    (result: Result<'Response, 'Error>)
    : Task =
    task {
        match result with
        | Ok _ -> do! logAPISuccess rctx name request
        | Error error -> logAPIError rctx name request error
    }


let logAPIIfError<'Request, 'Response, 'Error when 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    (result: Result<'Response, 'Error>)
    : Task =
    task {
        match result with
        | Ok response -> ()
        | Error error -> logAPIError rctx name request error
    }

let logAPIRequest<'Request> (rctx: IRequestContext) (name: string) (request: 'Request) =
    let args = JsonConvert.SerializeObject request
    rctx.Logger.LogInformation("Request {name} from {source} started with arguments {args}", name, rctx.Source, args)

let inline wrapAPIResult<'Request, 'Response, 'Error when 'Response :> ILoggableResponse and 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    ([<InlineIfLambda>] f: unit -> Task<Result<'Response, 'Error>>)
    : Task<Result<'Response, 'Error>> =
    task {
        logAPIRequest rctx name request
        let! result = f ()
        do! logAPIResult rctx name request result
        return result
    }

let inline wrapAPINoResult<'Request, 'Response, 'Error when 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    ([<InlineIfLambda>] f: unit -> Task<Result<'Response, 'Error>>)
    : Task<Result<'Response, 'Error>> =
    task {
        logAPIRequest rctx name request
        let! result = f ()
        do! logAPINoResult rctx name request result
        return result
    }

let inline wrapAPIError<'Request, 'Response, 'Error when 'Error :> IErrorDetails>
    (rctx: IRequestContext)
    (name: string)
    (request: 'Request)
    ([<InlineIfLambda>] f: unit -> Task<Result<'Response, 'Error>>)
    : Task<Result<'Response, 'Error>> =
    task {
        logAPIRequest rctx name request
        let! result = f ()
        do! logAPIIfError rctx name request result
        return result
    }
