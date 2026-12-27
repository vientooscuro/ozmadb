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

let queueTableName = "public.time_trigger_tasks"
let firedTableName = "public.time_trigger_fired_rows"

/// Tasks of one trigger for one field of one entity.
type TaskDefinition =
    { Trigger: TriggerRef
      EventEntity: ResolvedEntityRef
      FieldName: FieldName }

let private definitionFields: (string * (TaskDefinition -> string))[] =
    [| ("trigger_schema", (fun def -> string def.Trigger.Schema))
       ("trigger_entity_schema", (fun def -> string def.Trigger.Entity.Schema))
       ("trigger_entity_name", (fun def -> string def.Trigger.Entity.Name))
       ("trigger_name", (fun def -> string def.Trigger.Name))
       ("event_entity_schema", (fun def -> string def.EventEntity.Schema))
       ("event_entity_name", (fun def -> string def.EventEntity.Name))
       ("field_name", (fun def -> string def.FieldName)) |]

let taskDefinitionColumns = Array.map fst definitionFields

/// Values for `taskDefinitionColumns`.
let taskDefinitionValues (def: TaskDefinition) : string[] =
    definitionFields |> Array.map (fun (_, getValue) -> getValue def)

/// Reads the values of `taskDefinitionColumns` back.
let parseTaskDefinition (values: string[]) : TaskDefinition =
    let get column =
        OzmaQLName values.[Array.findIndex (fun name -> name = column) taskDefinitionColumns]

    { Trigger =
        { Schema = get "trigger_schema"
          Entity =
            { Schema = get "trigger_entity_schema"
              Name = get "trigger_entity_name" }
          Name = get "trigger_name" }
      EventEntity =
        { Schema = get "event_entity_schema"
          Name = get "event_entity_name" }
      FieldName = get "field_name" }

/// The unique key of both tables.
let taskKeyColumns =
    Array.append taskDefinitionColumns [| "row_id" |] |> String.concat ", "

let triggerRefForEvent (eventEntity: ResolvedEntityRef) (trigger: MergedTrigger) : TriggerRef =
    let entityRef = Option.defaultValue eventEntity trigger.Inherited

    { Schema = trigger.Schema
      Entity = entityRef
      Name = trigger.Name }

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
ON CONFLICT (%s) DO NOTHING
"""
                queueTableName
                (SQL.renderSqlInt taskId)
                firedTableName
                taskKeyColumns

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
