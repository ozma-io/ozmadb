/// SQL triggers that keep the queue of time triggers in sync with the data.
///
/// They cover every way to change a row: the entries API, commands, cascades and plain SQL.
module OzmaDB.Triggers.TimeSQL

open System.Threading
open System.Threading.Tasks

open OzmaDB.OzmaUtils
open OzmaDB.OzmaQL.AST
open OzmaDB.Layout.Types
open OzmaDB.Triggers.Merge
open OzmaDB.Triggers.Time
open OzmaDB.SQL.Query
open OzmaDB.SQL.Migration

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.DDL
module SQL = OzmaDB.SQL.Utils
module PLPgSQL = OzmaDB.SQL.PLPgSQL

/// Time triggers of one field for rows of exactly one entity type.
[<NoEquality; NoComparison>]
type private TimeField =
    { EventEntity: ResolvedEntityRef
      TypeName: string
      FieldName: FieldName
      ColumnName: SQL.ColumnName
      Triggers: MergedTrigger[] }

[<NoEquality; NoComparison>]
type private TimeTable =
    { Ref: ResolvedEntityRef
      Root: ResolvedEntity
      Fields: TimeField[] }

    member this.TableName =
        ({ Schema = Some(compileName this.Ref.Schema)
           Name = compileName this.Ref.Name }
        : SQL.TableRef)
            .ToSQLString()

    member this.HasSubEntities = not (Map.isEmpty this.Root.Children)

let private functionPrefix = "__time_trigger__"

let private getTimeTables (layout: Layout) (triggers: MergedTriggers) : TimeTable[] =
    let getFields (entityRef: ResolvedEntityRef) (entity: ResolvedEntity) =
        findMergedTriggersTime entityRef triggers
        |> Map.toSeq
        |> Seq.filter (fun (_, fieldTriggers) -> not (Array.isEmpty fieldTriggers))
        |> Seq.map (fun (fieldName, fieldTriggers) ->
            (entity.Root,
             { EventEntity = entityRef
               TypeName = entity.TypeName
               FieldName = fieldName
               ColumnName = (Map.find fieldName entity.ColumnFields).ColumnName
               Triggers = fieldTriggers }))

    seq {
        for KeyValue(schemaName, schema) in layout.Schemas do
            for KeyValue(entityName, entity) in schema.Entities do
                if not entity.IsAbstract then
                    let ref =
                        { Schema = schemaName
                          Name = entityName }

                    yield! getFields ref entity
    }
    |> Seq.groupBy fst
    |> Seq.map (fun (rootRef, fields) ->
        { Ref = rootRef
          Root = Option.get (layout.FindEntity rootRef)
          Fields = fields |> Seq.map snd |> Seq.toArray })
    |> Seq.toArray

let private sqlString (value: obj) = SQL.renderSqlString (string value)

let private rootCondition (rootRef: ResolvedEntityRef) =
    sprintf "root_entity_schema = %s and root_entity_name = %s" (sqlString rootRef.Schema) (sqlString rootRef.Name)

let private dueExpression (column: string) (trigger: MergedTrigger) =
    let unitName =
        match trigger.OnTimeOffsetUnit with
        | Source.TTOUMinutes -> "mins"
        | Source.TTOUHours -> "hours"
        | Source.TTOUDays -> "days"

    sprintf "%s - make_interval(%s => %i)" column unitName trigger.OnTimeOffsetValue

let private taskColumns =
    "trigger_schema, trigger_entity_schema, trigger_entity_name, trigger_name, event_entity_schema, event_entity_name, root_entity_schema, root_entity_name, field_name, offset_value, offset_unit, row_id, due_at, locked_until, attempts, last_error"

/// Values for all `taskColumns` up to `offset_unit`.
let private taskConstants (table: TimeTable) (field: TimeField) (trigger: MergedTrigger) =
    let triggerRef = triggerRefForEvent field.EventEntity trigger

    [ sqlString triggerRef.Schema
      sqlString triggerRef.Entity.Schema
      sqlString triggerRef.Entity.Name
      sqlString triggerRef.Name
      sqlString field.EventEntity.Schema
      sqlString field.EventEntity.Name
      sqlString table.Ref.Schema
      sqlString table.Ref.Name
      sqlString field.FieldName
      SQL.renderSqlInt trigger.OnTimeOffsetValue
      sqlString trigger.OnTimeOffsetUnit ]
    |> String.concat ", "

let private triggerFunctionBody (table: TimeTable) =
    let deleteTasks row extraCondition =
        [ queueTableName; firedTableName ]
        |> Seq.map (fun tableName ->
            sprintf
                "delete from %s where %s and row_id = %s.\"id\"%s;"
                tableName
                (rootCondition table.Ref)
                row
                extraCondition)
        |> String.concat "\n    "

    let fieldBlock (field: TimeField) =
        let column = field.ColumnName.ToSQLString()

        let typeCondition =
            if table.HasSubEntities then
                sprintf "new.%s = %s and " (sqlFunSubEntity.ToSQLString()) (sqlString field.TypeName)
            else
                ""

        let values =
            field.Triggers
            |> Seq.map (fun trigger ->
                sprintf
                    "(%s, new.\"id\", greatest(%s, transaction_timestamp()), null, 0, null)"
                    (taskConstants table field trigger)
                    (dueExpression (sprintf "new.%s" column) trigger))
            |> String.concat ",\n      "

        $"""  if {typeCondition}(tg_op = 'INSERT' or new.{column} is distinct from old.{column}) then
    if tg_op = 'UPDATE' then
    {deleteTasks "new" (sprintf " and field_name = %s" (sqlString field.FieldName))}
    end if;
    if new.{column} is not null then
      insert into {queueTableName} ({taskColumns})
      values
      {values}
      on conflict (trigger_schema, trigger_entity_schema, trigger_entity_name, trigger_name, event_entity_schema, event_entity_name, row_id, field_name)
      do update set offset_value = excluded.offset_value, offset_unit = excluded.offset_unit, due_at = excluded.due_at, locked_until = null, attempts = 0, last_error = null;
    end if;
  end if;"""

    let fieldBlocks = table.Fields |> Seq.map fieldBlock |> String.concat "\n"

    $"""
begin
  if tg_op = 'DELETE' then
    {deleteTasks "old" ""}
    return null;
  end if;
{fieldBlocks}
  return null;
end
"""

/// `userLayout` contains the entities whose tables are managed by the usual migrations.
let buildTimeTriggersMeta (layout: Layout) (userLayout: Layout) (triggers: MergedTriggers) : SQL.DatabaseMeta =
    let buildOne (table: TimeTable) : SQL.DatabaseMeta =
        let functionName = SQL.SQLName(functionPrefix + table.Root.HashName)
        let functionKey = sprintf "%s%O__%O" functionPrefix table.Ref.Schema table.Ref.Name

        let functionDefinition =
            { Arguments = [||]
              ReturnValue = SQL.FRValue(SQL.SQLRawString "trigger")
              Behaviour = SQL.FBVolatile
              Language = PLPgSQL.plPgSQLName
              Definition = triggerFunctionBody table }
            : SQL.FunctionDefinition

        let columns =
            table.Fields
            |> Seq.map (fun field -> field.ColumnName)
            |> Seq.distinct
            |> Seq.toArray

        let triggerDefinition =
            { IsConstraint = None
              Order = SQL.TOAfter
              Events = [| SQL.TEInsert; SQL.TEDelete; SQL.TEUpdate(Some columns) |]
              Mode = SQL.TMEachRow
              Condition = None
              FunctionName =
                { Schema = Some(compileName table.Ref.Schema)
                  Name = functionName }
              FunctionArgs = [||] }
            : SQL.TriggerDefinition

        let triggerName = SQL.SQLName(sprintf "02_time_trigger__%s" table.Root.HashName)

        let tableObjects =
            { SQL.emptyTableObjectsMeta with
                Triggers = Map.singleton triggerName (Set.singleton functionKey, triggerDefinition) }

        let schema =
            { Relations = Map.singleton (compileName table.Ref.Name) (SQL.OMTable tableObjects)
              Functions = Map.singleton functionName (Set.singleton functionKey, Map.singleton [||] functionDefinition) }
            : SQL.SchemaMeta

        { SQL.emptyDatabaseMeta with
            Schemas = Map.singleton (compileName table.Ref.Schema) (Set.empty, schema) }

    getTimeTables layout triggers
    |> Seq.filter (fun table -> Option.isSome (userLayout.FindEntity table.Ref))
    |> Seq.map buildOne
    |> Seq.fold SQL.unionDatabaseMeta SQL.emptyDatabaseMeta

/// Entities with time triggers whose tables belong to the system, so the queue is not maintained for them.
let unsupportedTimeTriggers (layout: Layout) (userLayout: Layout) (triggers: MergedTriggers) : ResolvedEntityRef[] =
    getTimeTables layout triggers
    |> Seq.map (fun table -> table.Ref)
    |> Seq.filter (userLayout.FindEntity >> Option.isNone)
    |> Seq.toArray

let private changesTimeTriggers (operation: SQL.SchemaOperation) =
    let isTimeFunction (func: SQL.SchemaObject) =
        (string func.Name).StartsWith functionPrefix

    match operation with
    | SQL.SOCreateOrReplaceFunction(func, _, _) -> isTimeFunction func
    | SQL.SODropFunction(func, _) -> isTimeFunction func
    | _ -> false

let private syncField (query: QueryConnection) (table: TimeTable) (field: TimeField) cancellationToken : Task =
    task {
        let column = sprintf "t.%s" (field.ColumnName.ToSQLString())

        let rowCondition =
            if table.HasSubEntities then
                sprintf "%s is not null and t.%s = %s" column (sqlFunSubEntity.ToSQLString()) (sqlString field.TypeName)
            else
                sprintf "%s is not null" column

        for trigger in field.Triggers do
            let triggerRef = triggerRefForEvent field.EventEntity trigger
            let due = dueExpression column trigger

            let taskCondition =
                [ ("trigger_schema", string triggerRef.Schema)
                  ("trigger_entity_schema", string triggerRef.Entity.Schema)
                  ("trigger_entity_name", string triggerRef.Entity.Name)
                  ("trigger_name", string triggerRef.Name)
                  ("event_entity_schema", string field.EventEntity.Schema)
                  ("event_entity_name", string field.EventEntity.Name)
                  ("field_name", string field.FieldName) ]
                |> Seq.map (fun (name, value) -> sprintf "%s = %s" name (sqlString value))
                |> String.concat " and "

            let queries =
                [ $"""delete from {queueTableName}
where {taskCondition} and row_id not in (select t."id" from {table.TableName} as t where {rowCondition})"""
                  // Failed and running tasks keep their own schedule. Overdue ones are about to run anyway.
                  $"""update {queueTableName} as q
set due_at = greatest({due}, transaction_timestamp()),
    offset_value = {SQL.renderSqlInt trigger.OnTimeOffsetValue},
    offset_unit = {sqlString trigger.OnTimeOffsetUnit}
from {table.TableName} as t
where {taskCondition} and q.row_id = t."id" and {rowCondition}
  and q.attempts = 0 and q.locked_until is null
  and {due} <> q.due_at
  and ({due} > transaction_timestamp() or q.due_at > transaction_timestamp())"""
                  // Rows with a missed time are skipped on purpose: running all of them at once would be a surprise.
                  $"""insert into {queueTableName} ({taskColumns})
select {taskConstants table field trigger}, t."id", {due}, null, 0, null
from {table.TableName} as t
where {rowCondition} and {due} > transaction_timestamp()
  and t."id" not in (select row_id from {queueTableName} where {taskCondition})
  and t."id" not in (select row_id from {firedTableName} where {taskCondition})""" ]

            for q in queries do
                let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
                ()
    }

/// Brings the queue in line with the triggers and the data after `migration` has changed the SQL triggers.
let syncTimeTriggerTasks
    (query: QueryConnection)
    (layout: Layout)
    (userLayout: Layout)
    (triggers: MergedTriggers)
    (migration: MigrationPlan)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        if Array.exists changesTimeTriggers migration then
            let tables =
                getTimeTables layout triggers
                |> Array.filter (fun table -> Option.isSome (userLayout.FindEntity table.Ref))

            let definitions =
                seq {
                    for table in tables do
                        for field in table.Fields do
                            for trigger in field.Triggers do
                                let ref = triggerRefForEvent field.EventEntity trigger

                                yield
                                    [ string ref.Schema
                                      string ref.Entity.Schema
                                      string ref.Entity.Name
                                      string ref.Name
                                      string field.EventEntity.Schema
                                      string field.EventEntity.Name
                                      string field.FieldName ]
                                    |> Seq.map sqlString
                                    |> String.concat ", "
                                    |> sprintf "(%s)"
                }
                |> Seq.toArray

            let staleCondition =
                if Array.isEmpty definitions then
                    ""
                else
                    definitions
                    |> String.concat ", "
                    |> sprintf
                        " where (trigger_schema, trigger_entity_schema, trigger_entity_name, trigger_name, event_entity_schema, event_entity_name, field_name) not in (%s)"

            let! _ =
                query.ExecuteNonQuery
                    (sprintf "delete from %s%s" queueTableName staleCondition)
                    Map.empty
                    cancellationToken

            for table in tables do
                for field in table.Fields do
                    do! syncField query table field cancellationToken
    }
