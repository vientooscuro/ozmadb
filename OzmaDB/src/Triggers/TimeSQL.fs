/// SQL triggers that keep the queue of time triggers in sync with the data.
///
/// They cover every way to change a row: the entries API, commands, cascades and plain SQL.
module OzmaDB.Triggers.TimeSQL

open System.Linq
open System.Threading
open System.Threading.Tasks

open OzmaDB.OzmaUtils
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Compile
open OzmaDB.Layout.Types
open OzmaDB.Triggers.Types
open OzmaDB.Triggers.Merge
open OzmaDB.Triggers.Time
open OzmaDB.SQL.Query
open OzmaDB.SQL.Migration

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.DDL
module SQL = OzmaDB.SQL.Utils
module PLPgSQL = OzmaDB.SQL.PLPgSQL

let private functionPrefix = "__time_trigger__"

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

    member this.HasSubEntities = not (Map.isEmpty this.Root.Children)

    member this.FunctionRef: SQL.SchemaObject =
        { Schema = Some(compileName this.Ref.Schema)
          Name = SQL.SQLName(functionPrefix + this.Root.HashName) }

/// Time triggers of user entities, grouped by table.
[<NoEquality; NoComparison>]
type TimeTriggers =
    private
        {
            Tables: TimeTable[]
            /// Whether the trigger and the field exist, even if the trigger does not use the field now.
            Exists: TaskDefinition -> bool
        }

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

let prepareTimeTriggers (layout: Layout) (triggers: ResolvedTriggers) (mergedTriggers: MergedTriggers) : TimeTriggers =
    let triggerExists (ref: TriggerRef) =
        Map.tryFind ref.Schema triggers.Schemas
        |> Option.bind (fun db -> db.FindEntity ref.Entity)
        |> Option.exists (fun entity -> Map.containsKey ref.Name entity.Triggers)

    let fieldExists (def: TaskDefinition) =
        layout.FindEntity def.EventEntity
        |> Option.exists (fun entity -> Map.containsKey def.FieldName entity.ColumnFields)

    { Tables = getTimeTables layout mergedTriggers
      Exists = fun def -> triggerExists def.Trigger && fieldExists def }

let private taskDefinition (field: TimeField) (trigger: MergedTrigger) : TaskDefinition =
    { Trigger = triggerRefForEvent field.EventEntity trigger
      EventEntity = field.EventEntity
      FieldName = field.FieldName }

let private sqlString (value: obj) = SQL.renderSqlString (string value)

let private rootCondition (rootRef: ResolvedEntityRef) =
    sprintf "root_entity_schema = %s and root_entity_name = %s" (sqlString rootRef.Schema) (sqlString rootRef.Name)

let private offsetInterval (trigger: MergedTrigger) =
    let unitName =
        match trigger.OnTimeOffsetUnit with
        | Source.TTOUMinutes -> "mins"
        | Source.TTOUHours -> "hours"
        | Source.TTOUDays -> "days"

    sprintf "make_interval(%s => %i)" unitName trigger.OnTimeOffsetValue

let private definitionColumns = String.concat ", " taskDefinitionColumns

let private definitionValues (def: TaskDefinition) =
    taskDefinitionValues def |> Seq.map sqlString |> String.concat ", "

let private taskColumns =
    definitionColumns
    + ", offset_value, offset_unit, root_entity_schema, root_entity_name, row_id, due_at, locked_until, attempts, last_error"

/// Values for `taskColumns` up to `offset_unit`.
let private triggerValues (field: TimeField) (trigger: MergedTrigger) =
    sprintf
        "%s, %s, %s"
        (definitionValues (taskDefinition field trigger))
        (SQL.renderSqlInt trigger.OnTimeOffsetValue)
        (sqlString trigger.OnTimeOffsetUnit)

let private rootValues (rootRef: ResolvedEntityRef) =
    sprintf "%s, %s" (sqlString rootRef.Schema) (sqlString rootRef.Name)

let private idColumn = sqlFunId.ToSQLString()

/// Condition for rows of the exact entity type of `field`, or `None` if the table has only one type.
let private typeCondition (row: string) (table: TimeTable) (field: TimeField) =
    if table.HasSubEntities then
        Some
        <| sprintf "%s.%s = %s" row (sqlFunSubEntity.ToSQLString()) (sqlString field.TypeName)
    else
        None

let private triggerFunctionBody (table: TimeTable) =
    let deleteTasks (condition: string) =
        [ queueTableName; firedTableName ]
        |> Seq.map (fun tableName -> sprintf "delete from %s where %s%s;" tableName (rootCondition table.Ref) condition)
        |> String.concat "\n    "

    let fieldBlock (field: TimeField) =
        let column = field.ColumnName.ToSQLString()

        let condition =
            match typeCondition "new" table field with
            | None -> ""
            | Some check -> sprintf "%s and " check

        let values =
            field.Triggers
            |> Seq.map (fun trigger ->
                sprintf
                    "(%s, %s, new.%s, greatest(new.%s - %s, transaction_timestamp()), null, 0, null)"
                    (triggerValues field trigger)
                    (rootValues table.Ref)
                    idColumn
                    column
                    (offsetInterval trigger))
            |> String.concat ",\n      "

        $"""  if {condition}(tg_op = 'INSERT' or new.{column} is distinct from old.{column}) then
    if tg_op = 'UPDATE' then
    {deleteTasks (sprintf " and row_id = new.%s and field_name = %s" idColumn (sqlString field.FieldName))}
    end if;
    if new.{column} is not null then
      insert into {queueTableName} ({taskColumns})
      values
      {values}
      on conflict ({taskKeyColumns})
      do update set offset_value = excluded.offset_value, offset_unit = excluded.offset_unit, due_at = excluded.due_at, locked_until = null, attempts = 0, last_error = null;
    end if;
  end if;"""

    let fieldBlocks = table.Fields |> Seq.map fieldBlock |> String.concat "\n"

    $"""
begin
  if tg_op = 'TRUNCATE' then
    {deleteTasks ""}
    return null;
  end if;
  if tg_op = 'DELETE' then
    {deleteTasks (sprintf " and row_id = old.%s" idColumn)}
    return null;
  end if;
{fieldBlocks}
  return null;
end
"""

let buildTimeTriggersMeta (timeTriggers: TimeTriggers) : SQL.DatabaseMeta =
    let buildOne (table: TimeTable) : SQL.DatabaseMeta =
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

        let makeTrigger prefix mode events =
            let definition =
                { IsConstraint = None
                  Order = SQL.TOAfter
                  Events = events
                  Mode = mode
                  Condition = None
                  FunctionName = table.FunctionRef
                  FunctionArgs = [||] }
                : SQL.TriggerDefinition

            let key = sprintf "%s%O__%O" prefix table.Ref.Schema table.Ref.Name
            (SQL.SQLName(sprintf "02_%s%s" prefix table.Root.HashName), (Set.singleton key, definition))

        let tableObjects =
            { SQL.emptyTableObjectsMeta with
                Triggers =
                    Map.ofList
                        [ makeTrigger
                              "time_trigger__"
                              SQL.TMEachRow
                              [| SQL.TEInsert; SQL.TEDelete; SQL.TEUpdate(Some columns) |]
                          makeTrigger "time_trigger_truncate__" SQL.TMEachStatement [| SQL.TETruncate |] ] }

        let schema =
            { Relations = Map.singleton (compileName table.Ref.Name) (SQL.OMTable tableObjects)
              Functions =
                Map.singleton table.FunctionRef.Name (Set.singleton functionKey, Map.singleton [||] functionDefinition) }
            : SQL.SchemaMeta

        { SQL.emptyDatabaseMeta with
            Schemas = Map.singleton (compileName table.Ref.Schema) (Set.empty, schema) }

    timeTriggers.Tables
    |> Seq.map buildOne
    |> Seq.fold SQL.unionDatabaseMeta SQL.emptyDatabaseMeta

let private changedTimeFunctions (migration: MigrationPlan) : Set<string> =
    migration
    |> Seq.mapMaybe (function
        | SQL.SOCreateOrReplaceFunction(func, _, _)
        | SQL.SODropFunction(func, _) when (string func.Name).StartsWith functionPrefix -> Some(func.ToSQLString())
        | _ -> None)
    |> Set.ofSeq

/// Deletes tasks of removed definitions. Fired rows are kept while the trigger and the field exist,
/// so that a time field that is turned off and on again does not repeat old runs.
let private deleteStaleTasks (query: QueryConnection) (timeTriggers: TimeTriggers) cancellationToken : Task =
    task {
        let definitions =
            seq {
                for table in timeTriggers.Tables do
                    for field in table.Fields do
                        for trigger in field.Triggers do
                            yield taskDefinition field trigger
            }
            |> Set.ofSeq

        let deleteWhere (tableName: string) (isStale: TaskDefinition -> bool) =
            task {
                let decode =
                    Array.map (function
                        | SQL.VString value -> value
                        | value -> failwithf "Invalid time trigger task key: %O" value)
                    >> parseTaskDefinition

                let! existing =
                    query.ExecuteQuery
                        (sprintf "select distinct %s from %s" definitionColumns tableName)
                        Map.empty
                        cancellationToken
                    <| fun _ rows -> task { return! rows.Select(decode).ToArrayAsync(cancellationToken) }

                let stale = Array.filter isStale existing

                if not (Array.isEmpty stale) then
                    let keys =
                        stale |> Seq.map (definitionValues >> sprintf "(%s)") |> String.concat ", "

                    let q = sprintf "delete from %s where (%s) in (%s)" tableName definitionColumns keys

                    let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
                    ()
            }

        do! deleteWhere queueTableName (fun def -> not (Set.contains def definitions))
        do! deleteWhere firedTableName (timeTriggers.Exists >> not)
    }

let private syncField (query: QueryConnection) (table: TimeTable) (field: TimeField) cancellationToken : Task =
    task {
        let column = sprintf "t.%s" (field.ColumnName.ToSQLString())
        let tableName = (compileResolvedEntityRef table.Ref).ToSQLString()

        let rowCondition =
            match typeCondition "t" table field with
            | None -> sprintf "%s is not null" column
            | Some check -> sprintf "%s is not null and %s" column check

        let fieldCondition =
            sprintf
                "q.event_entity_schema = %s and q.event_entity_name = %s and q.field_name = %s"
                (sqlString field.EventEntity.Schema)
                (sqlString field.EventEntity.Name)
                (sqlString field.FieldName)

        let triggers =
            field.Triggers
            |> Seq.map (fun trigger -> sprintf "(%s, %s)" (triggerValues field trigger) (offsetInterval trigger))
            |> String.concat ", "
            |> fun values -> sprintf "(values %s) as v(%s, offset_value, offset_unit, shift)" values definitionColumns

        let definitionKey (alias: string) =
            taskDefinitionColumns
            |> Seq.map (sprintf "%s.%s" alias)
            |> String.concat ", "
            |> sprintf "array[%s]"

        // Compared as a whole: the planner takes separate conditions for independent, expects a single row
        // and rescans all tasks of the trigger for every row of the table.
        let sameTask (alias: string) =
            sprintf "%s.row_id = t.%s and %s = %s" alias idColumn (definitionKey alias) (definitionKey "v")

        let due = sprintf "%s - v.shift" column

        let triggerColumns =
            Array.append taskDefinitionColumns [| "offset_value"; "offset_unit" |]
            |> Seq.map (sprintf "v.%s")
            |> String.concat ", "

        // Anti-joins are written as outer joins: PostgreSQL rescans big `not in` subqueries for every row,
        // and PGRust does not support correlated ones.
        let queries =
            [ $"""delete from {queueTableName}
where id in (
  select q.id
  from {queueTableName} as q
  left join {tableName} as t on t.{idColumn} = q.row_id and {rowCondition}
  where {fieldCondition} and t.{idColumn} is null
)"""
              // Failed and running tasks keep their own schedule. Overdue ones are about to run anyway.
              $"""update {queueTableName} as q
set due_at = greatest({due}, transaction_timestamp()),
    offset_value = v.offset_value,
    offset_unit = v.offset_unit
from {tableName} as t, {triggers}
where {sameTask "q"} and {rowCondition}
  and q.attempts = 0 and q.locked_until is null
  and {due} <> q.due_at
  and ({due} > transaction_timestamp() or q.due_at > transaction_timestamp())"""
              // Rows with a missed time are skipped on purpose: running all of them at once would be a surprise.
              $"""insert into {queueTableName} ({taskColumns})
select {triggerColumns}, {rootValues table.Ref}, t.{idColumn}, {due}, null, 0, null
from {tableName} as t
cross join {triggers}
left join {queueTableName} as q on {sameTask "q"}
left join {firedTableName} as f on {sameTask "f"}
where {rowCondition} and {due} > transaction_timestamp()
  and q.id is null and f.id is null""" ]

        for q in queries do
            let! _ = query.ExecuteNonQuery q Map.empty cancellationToken
            ()
    }

/// Brings the queue in line with the triggers and the data after `migration` has changed the SQL triggers.
let private syncTimeTriggerTasks
    (query: QueryConnection)
    (timeTriggers: TimeTriggers)
    (migration: MigrationPlan)
    (isInitial: bool)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        let changed = changedTimeFunctions migration

        if isInitial || not (Set.isEmpty changed) then
            do! deleteStaleTasks query timeTriggers cancellationToken

            for table in timeTriggers.Tables do
                if Set.contains (table.FunctionRef.ToSQLString()) changed then
                    for field in table.Fields do
                        do! syncField query table field cancellationToken
    }

/// Migrates user tables and the queue of time triggers together.
/// The initial migration always cleans the queue: it may contain tasks from older versions.
let migrateUserDatabase
    (query: QueryConnection)
    (timeTriggers: TimeTriggers)
    (migration: MigrationPlan)
    (isInitial: bool)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        do! migrateDatabase query migration cancellationToken
        do! syncTimeTriggerTasks query timeTriggers migration isInitial cancellationToken
    }
