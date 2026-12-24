module OzmaDB.Triggers.Time

open System
open System.Threading
open System.Threading.Tasks
open NodaTime

open OzmaDB.OzmaUtils
open OzmaDB.OzmaQL.AST
open OzmaDB.Layout.Types
open OzmaDB.Triggers.Source
open OzmaDB.Triggers.Types
open OzmaDB.Triggers.Merge
open OzmaDB.SQL.Query

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.Utils

[<NoEquality; NoComparison>]
type ClaimedTimeTriggerTask =
    { Id: int
      Attempts: int
      DueAt: Instant
      OffsetValue: int
      OffsetUnit: TriggerTimeOffsetUnit
      Trigger: TriggerRef
      EventEntity: ResolvedEntityRef
      RootEntity: ResolvedEntityRef
      RowId: int
      FieldName: FieldName }

let private queueTableName = "public.time_trigger_tasks"
let private firedTableName = "public.time_trigger_fired_rows"

let private triggerRefForEvent (eventEntity: ResolvedEntityRef) (trigger: MergedTrigger) : TriggerRef =
    let entityRef = Option.defaultValue eventEntity trigger.Inherited

    { Schema = trigger.Schema
      Entity = entityRef
      Name = trigger.Name }

let private deleteRowTasks
    (query: QueryConnection)
    (rootEntity: ResolvedEntityRef)
    (rowId: int)
    (fields: FieldName seq option)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        let fieldsFilter =
            match fields with
            | None -> ""
            | Some fields ->
                fields
                |> Seq.map (string >> SQL.renderSqlString)
                |> String.concat ", "
                |> sprintf " AND field_name IN (%s)"

        for tableName in [| queueTableName; firedTableName |] do
            let q =
                sprintf
                    "DELETE FROM %s WHERE root_entity_schema = %s AND root_entity_name = %s AND row_id = %s%s"
                    tableName
                    (SQL.renderSqlString (string rootEntity.Schema))
                    (SQL.renderSqlString (string rootEntity.Name))
                    (SQL.renderSqlInt rowId)
                    fieldsFilter

            let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
            ()
    }

let private enqueueSingleField
    (query: QueryConnection)
    (eventEntity: ResolvedEntityRef)
    (rootEntity: ResolvedEntityRef)
    (rowId: int)
    (fieldName: FieldName)
    (columnName: SQL.ColumnName)
    (triggers: MergedTrigger[])
    (cancellationToken: CancellationToken)
    : Task =
    if Array.isEmpty triggers then
        Task.CompletedTask
    else
        task {
            let rootTable: SQL.TableRef =
                { Schema = Some(SQL.SQLName(string rootEntity.Schema))
                  Name = SQL.SQLName(string rootEntity.Name) }

            let values =
                triggers
                |> Seq.map (fun trig ->
                    (triggerRefForEvent eventEntity trig, trig.OnTimeOffsetValue, trig.OnTimeOffsetUnit))
                |> Seq.map (fun (triggerRef: TriggerRef, offsetValue: int, offsetUnit: TriggerTimeOffsetUnit) ->
                    sprintf
                        "(%s, %s, %s, %s, %s, %s)"
                        (SQL.renderSqlString (string triggerRef.Schema))
                        (SQL.renderSqlString (string triggerRef.Entity.Schema))
                        (SQL.renderSqlString (string triggerRef.Entity.Name))
                        (SQL.renderSqlString (string triggerRef.Name))
                        (SQL.renderSqlInt offsetValue)
                        (SQL.renderSqlString (offsetUnit.ToString())))
                |> String.concat ", "

            let q =
                sprintf
                    """
INSERT INTO %s (
  trigger_schema,
  trigger_entity_schema,
  trigger_entity_name,
  trigger_name,
  event_entity_schema,
  event_entity_name,
  root_entity_schema,
  root_entity_name,
  row_id,
  field_name,
  offset_value,
  offset_unit,
  due_at,
  locked_until,
  attempts,
  last_error
)
SELECT
  v.trigger_schema,
  v.trigger_entity_schema,
  v.trigger_entity_name,
  v.trigger_name,
  %s,
  %s,
  %s,
  %s,
  t.%s,
  %s,
  v.offset_value,
  v.offset_unit,
  GREATEST(
    CASE v.offset_unit
      WHEN 'MINUTES' THEN t.%s - make_interval(mins => v.offset_value)
      WHEN 'HOURS' THEN t.%s - make_interval(hours => v.offset_value)
      WHEN 'DAYS' THEN t.%s - make_interval(days => v.offset_value)
      ELSE t.%s
    END,
    transaction_timestamp()
  ),
  NULL,
  0,
  NULL
FROM %s AS t
JOIN (VALUES %s) AS v(trigger_schema, trigger_entity_schema, trigger_entity_name, trigger_name, offset_value, offset_unit) ON TRUE
WHERE t.%s = %s
  AND t.%s IS NOT NULL
  AND NOT EXISTS (
    SELECT 1
    FROM %s AS fired
    WHERE fired.trigger_schema = v.trigger_schema
      AND fired.trigger_entity_schema = v.trigger_entity_schema
      AND fired.trigger_entity_name = v.trigger_entity_name
      AND fired.trigger_name = v.trigger_name
      AND fired.event_entity_schema = %s
      AND fired.event_entity_name = %s
      AND fired.row_id = t.%s
      AND fired.field_name = %s
  )
ON CONFLICT (
  trigger_schema,
  trigger_entity_schema,
  trigger_entity_name,
  trigger_name,
  event_entity_schema,
  event_entity_name,
  row_id,
  field_name
) DO UPDATE SET
  offset_value = EXCLUDED.offset_value,
  offset_unit = EXCLUDED.offset_unit,
  due_at = EXCLUDED.due_at,
  locked_until = NULL,
  attempts = 0,
  last_error = NULL
"""
                    queueTableName
                    (SQL.renderSqlString (string eventEntity.Schema))
                    (SQL.renderSqlString (string eventEntity.Name))
                    (SQL.renderSqlString (string rootEntity.Schema))
                    (SQL.renderSqlString (string rootEntity.Name))
                    (SQL.renderSqlName "id")
                    (SQL.renderSqlString (string fieldName))
                    (columnName.ToSQLString())
                    (columnName.ToSQLString())
                    (columnName.ToSQLString())
                    (columnName.ToSQLString())
                    (rootTable.ToSQLString())
                    values
                    (SQL.renderSqlName "id")
                    (SQL.renderSqlInt rowId)
                    (columnName.ToSQLString())
                    firedTableName
                    (SQL.renderSqlString (string eventEntity.Schema))
                    (SQL.renderSqlString (string eventEntity.Name))
                    (SQL.renderSqlName "id")
                    (SQL.renderSqlString (string fieldName))

            let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
            return ()
        }

let private scheduleFields
    (query: QueryConnection)
    (layout: Layout)
    (eventEntity: ResolvedEntityRef)
    (rowId: int)
    (byField: Map<FieldName, MergedTrigger[]>)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        match layout.FindEntity eventEntity with
        | Some entity when not <| Map.isEmpty byField ->
            // Other fields of the row must keep their fired markers, or their triggers run again.
            do! deleteRowTasks query entity.Root rowId (Some(Map.keys byField)) cancellationToken

            for KeyValue(fieldName, mergedTriggers) in byField do
                let columnName = (Map.find fieldName entity.ColumnFields).ColumnName

                do!
                    enqueueSingleField
                        query
                        eventEntity
                        entity.Root
                        rowId
                        fieldName
                        columnName
                        mergedTriggers
                        cancellationToken
        | _ -> ()
    }

let scheduleRowTimeTriggers
    (query: QueryConnection)
    (layout: Layout)
    (triggers: MergedTriggers)
    (eventEntity: ResolvedEntityRef)
    (rowId: int)
    (cancellationToken: CancellationToken)
    : Task =
    let byField = findMergedTriggersTime eventEntity triggers
    scheduleFields query layout eventEntity rowId byField cancellationToken

let scheduleUpdatedRowTimeTriggers
    (query: QueryConnection)
    (layout: Layout)
    (triggers: MergedTriggers)
    (eventEntity: ResolvedEntityRef)
    (rowId: int)
    (updatedFields: Set<FieldName>)
    (cancellationToken: CancellationToken)
    : Task =
    let byField =
        findMergedTriggersTime eventEntity triggers
        |> Map.filter (fun fieldName _ -> Set.contains fieldName updatedFields)

    scheduleFields query layout eventEntity rowId byField cancellationToken

// The deleted row may belong to any entity of the hierarchy.
let private hierarchyHasTimeTriggers (layout: Layout) (triggers: MergedTriggers) (rootEntity: ResolvedEntityRef) =
    triggers.Schemas
    |> Map.exists (fun schemaName schema ->
        schema.Entities
        |> Map.exists (fun entityName entityTriggers ->
            not (Map.isEmpty entityTriggers.OnTimeFields)
            && (match
                    layout.FindEntity
                        { Schema = schemaName
                          Name = entityName }
                with
                | Some entity -> entity.Root = rootEntity
                | None -> false)))

let removeRowTimeTriggers
    (query: QueryConnection)
    (layout: Layout)
    (triggers: MergedTriggers)
    (eventEntity: ResolvedEntityRef)
    (rowId: int)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        match layout.FindEntity eventEntity with
        | Some entity when hierarchyHasTimeTriggers layout triggers entity.Root ->
            do! deleteRowTasks query entity.Root rowId None cancellationToken
        | _ -> ()
    }

let private parseClaimedTask (row: (SQL.SQLName * SQL.SimpleValueType * SQL.Value)[]) : ClaimedTimeTriggerTask =
    let get idx =
        let (_, _, value) = row.[idx]
        value

    let parseName idx =
        match get idx with
        | SQL.VString s -> OzmaQLName s
        | v -> failwithf "Invalid trigger queue name value: %O" v

    let parseInt idx =
        match get idx with
        | SQL.VInt i -> i
        | v -> failwithf "Invalid trigger queue int value: %O" v

    let parseInstant idx =
        match get idx with
        | SQL.VDateTime ts -> ts
        | v -> failwithf "Invalid trigger queue timestamp value: %O" v

    let triggerRef: TriggerRef =
        { Schema = parseName 1
          Entity =
            { Schema = parseName 2
              Name = parseName 3 }
          Name = parseName 4 }

    { Id = parseInt 0
      Trigger = triggerRef
      EventEntity =
        { Schema = parseName 5
          Name = parseName 6 }
      RootEntity =
        { Schema = parseName 7
          Name = parseName 8 }
      RowId = parseInt 9
      FieldName = parseName 10
      OffsetValue = parseInt 11
      OffsetUnit =
        match parseName 12 with
        | OzmaQLName "MINUTES" -> TTOUMinutes
        | OzmaQLName "HOURS" -> TTOUHours
        | OzmaQLName "DAYS" -> TTOUDays
        | OzmaQLName unit -> failwithf "Invalid time-trigger offset unit: %s" unit
      DueAt = parseInstant 13
      Attempts = parseInt 14 }

let tryClaimDueTimeTrigger
    (query: QueryConnection)
    (leaseSeconds: int)
    (cancellationToken: CancellationToken)
    : Task<ClaimedTimeTriggerTask option> =
    task {
        let q =
            sprintf
                """
WITH claimed AS (
  SELECT id
  FROM %s
  WHERE due_at <= transaction_timestamp()
    AND (locked_until IS NULL OR locked_until < transaction_timestamp())
  ORDER BY due_at, id
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
UPDATE %s AS q
SET locked_until = transaction_timestamp() + make_interval(secs => %s),
    attempts = q.attempts + 1
FROM claimed
WHERE q.id = claimed.id
RETURNING
  q.id,
  q.trigger_schema,
  q.trigger_entity_schema,
  q.trigger_entity_name,
  q.trigger_name,
  q.event_entity_schema,
  q.event_entity_name,
  q.root_entity_schema,
  q.root_entity_name,
  q.row_id,
  q.field_name,
  q.offset_value,
  q.offset_unit,
  q.due_at,
  q.attempts
"""
                queueTableName
                queueTableName
                (SQL.renderSqlInt leaseSeconds)

        match! query.ExecuteRowValuesQuery q Map.empty cancellationToken with
        | None -> return None
        | Some row -> return Some(parseClaimedTask row)
    }

let completeClaimedTimeTrigger (query: QueryConnection) (taskId: int) (cancellationToken: CancellationToken) : Task =
    task {
        let q =
            sprintf
                """
WITH moved AS (
  DELETE FROM %s
  WHERE id = %s
  RETURNING
    trigger_schema,
    trigger_entity_schema,
    trigger_entity_name,
    trigger_name,
    event_entity_schema,
    event_entity_name,
    root_entity_schema,
    root_entity_name,
    row_id,
    field_name,
    offset_value,
    offset_unit,
    due_at
)
INSERT INTO %s (
  trigger_schema,
  trigger_entity_schema,
  trigger_entity_name,
  trigger_name,
  event_entity_schema,
  event_entity_name,
  root_entity_schema,
  root_entity_name,
  row_id,
  field_name,
  offset_value,
  offset_unit,
  due_at,
  fired_at
)
SELECT
  trigger_schema,
  trigger_entity_schema,
  trigger_entity_name,
  trigger_name,
  event_entity_schema,
  event_entity_name,
  root_entity_schema,
  root_entity_name,
  row_id,
  field_name,
  offset_value,
  offset_unit,
  due_at,
  transaction_timestamp()
FROM moved
ON CONFLICT (
  trigger_schema,
  trigger_entity_schema,
  trigger_entity_name,
  trigger_name,
  event_entity_schema,
  event_entity_name,
  row_id,
  field_name
) DO NOTHING
"""
                queueTableName
                (SQL.renderSqlInt taskId)
                firedTableName

        let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
        return ()
    }

let failClaimedTimeTrigger
    (query: QueryConnection)
    (taskId: int)
    (attempts: int)
    (error: string)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        let retrySeconds = min 300 (max 5 (attempts * 5))
        let maxErrorLength = 3000

        let safeError =
            if String.IsNullOrEmpty(error) then "unknown"
            elif error.Length <= maxErrorLength then error
            else error.Substring(0, maxErrorLength)

        let q =
            sprintf
                """
UPDATE %s
SET due_at = transaction_timestamp() + make_interval(secs => %s),
    locked_until = NULL,
    last_error = %s
WHERE id = %s
"""
                queueTableName
                (SQL.renderSqlInt retrySeconds)
                (SQL.renderSqlString safeError)
                (SQL.renderSqlInt taskId)

        let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
        return ()
    }
