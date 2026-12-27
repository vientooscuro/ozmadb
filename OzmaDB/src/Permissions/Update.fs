module OzmaDB.Permissions.Update

open System.Linq
open System.Threading
open System.Threading.Tasks
open Microsoft.FSharp.Quotations
open Microsoft.EntityFrameworkCore

open OzmaDB.OzmaUtils
open OzmaDBSchema.System
open OzmaDB.Operations.Update
open OzmaDB.OzmaQL.AST
open OzmaDB.Permissions.Source
open OzmaDB.Permissions.Types
open OzmaDB.Permissions.Schema
open OzmaDB.Triggers.Types

type private PrivilegeIds =
    { Actions: Map<ResolvedEntityRef, int>
      Triggers: Map<TriggerRef, int> }

// Rows that only link a role to another object have nothing to update.
let private wantedLinks (refs: Set<'ref>) : Map<'ref, unit> =
    refs |> Seq.map (fun ref -> (ref, ())) |> Map.ofSeq

let private existingLinks (refOf: 'link -> 'ref) (links: 'link seq) : Map<'ref, 'link> =
    links |> Seq.ofObj |> Seq.map (fun link -> (refOf link, link)) |> Map.ofSeq

let private keepLink _ref () _link = ()

type private PermissionsUpdater(db: SystemContext, allSchemas: Schema seq, privilegeIds: PrivilegeIds) as this =
    inherit SystemUpdater(db)

    let allEntitiesMap = makeAllEntitiesMap allSchemas

    let allSchemasMap =
        allSchemas
        |> Seq.map (fun schema -> (OzmaQLName schema.Name, schema))
        |> Map.ofSeq

    let findOrFail (what: string) (ref: 'ref) (objects: Map<'ref, 'obj>) : 'obj =
        match Map.tryFind ref objects with
        | Some obj -> obj
        | None -> raisef SystemUpdaterException "Unknown %s %O" what ref

    let updateAllowedField (field: SourceAllowedField) (existingField: RoleColumnField) : unit =
        existingField.Insert <- field.Insert
        existingField.Select <- Option.toObj field.Select
        existingField.Update <- Option.toObj field.Update
        existingField.Check <- Option.toObj field.Check

    let updateAllowedFields (entityRef: ResolvedEntityRef) (entity: SourceAllowedEntity) (existingEntity: RoleEntity) =
        let oldFieldsMap =
            existingEntity.ColumnFields
            |> Seq.ofObj
            |> Seq.map (fun roleField -> (OzmaQLName roleField.ColumnName, roleField))
            |> Map.ofSeq

        let updateFunc _ = updateAllowedField

        let createFunc (OzmaQLName fieldName) =
            RoleColumnField(ColumnName = fieldName, RoleEntity = existingEntity)

        ignore <| this.UpdateDifference updateFunc createFunc entity.Fields oldFieldsMap

    let updateAllowedEntity
        (entityRef: ResolvedEntityRef)
        (entity: SourceAllowedEntity)
        (existingEntity: RoleEntity)
        : unit =
        updateAllowedFields entityRef entity existingEntity

        existingEntity.AllowBroken <- entity.AllowBroken
        existingEntity.AllowAllFields <- entity.AllowAllFields
        existingEntity.Insert <- entity.Insert
        existingEntity.Check <- Option.toObj entity.Check
        existingEntity.Select <- Option.toObj entity.Select
        existingEntity.Update <- Option.toObj entity.Update
        existingEntity.Delete <- Option.toObj entity.Delete

    let updateAllowedActions (role: SourceRole) (existingRole: Role) : unit =
        let createFunc ref =
            RoleAllowedAction(ActionId = findOrFail "action" ref privilegeIds.Actions, Role = existingRole)

        existingLinks (fun (link: RoleAllowedAction) -> actionRefOf link.Action) existingRole.AllowedActions
        |> this.UpdateDifference keepLink createFunc (wantedLinks role.PrivilegedActions.Refs)
        |> ignore

    let updateAllowedTriggers (role: SourceRole) (existingRole: Role) : unit =
        let createFunc ref =
            RoleAllowedTrigger(TriggerId = findOrFail "trigger" ref privilegeIds.Triggers, Role = existingRole)

        existingLinks (fun (link: RoleAllowedTrigger) -> triggerRefOf link.Trigger) existingRole.AllowedTriggers
        |> this.UpdateDifference keepLink createFunc (wantedLinks role.PrivilegedTriggers.Refs)
        |> ignore

    let updateDeniedUserViews (role: SourceRole) (existingRole: Role) : unit =
        let createFunc (ref: ResolvedUserViewRef) =
            RoleDeniedUserView(
                UserViewSchema = findOrFail "schema" ref.Schema allSchemasMap,
                UserViewName = string ref.Name,
                Role = existingRole
            )

        existingLinks deniedUserViewRefOf existingRole.DeniedUserViews
        |> this.UpdateDifference keepLink createFunc (wantedLinks role.DeniedUserViews)
        |> ignore

    let updateAllowedDatabase (role: SourceRole) (existingRole: Role) : unit =
        let oldEntitiesMap =
            existingRole.Entities
            |> Seq.ofObj
            |> Seq.map (fun roleEntity ->
                ({ Schema = OzmaQLName roleEntity.Entity.Schema.Name
                   Name = OzmaQLName roleEntity.Entity.Name },
                 roleEntity))
            |> Map.ofSeq

        let entitiesMap =
            role.Permissions.Schemas
            |> Map.toSeq
            |> Seq.collect (fun (schemaName, entities) ->
                entities.Entities
                |> Map.toSeq
                |> Seq.map (fun (entityName, entity) ->
                    ({ Schema = schemaName
                       Name = entityName },
                     entity)))
            |> Map.ofSeq

        existingRole.AllowBroken <- role.AllowBroken
        existingRole.AllowAllEntities <- role.AllowAllEntities
        existingRole.AllowAllInsert <- role.AllowAllInsert
        existingRole.AllowAllUpdate <- role.AllowAllUpdate
        existingRole.AllowAllDelete <- role.AllowAllDelete
        existingRole.AllowAllActions <- role.PrivilegedActions.All
        existingRole.AllowAllActionsForSchemas <- role.PrivilegedActions.Schemas |> Seq.map string |> Array.ofSeq
        existingRole.AllowAllTriggers <- role.PrivilegedTriggers.All
        existingRole.AllowAllTriggersForSchemas <- role.PrivilegedTriggers.Schemas |> Seq.map string |> Array.ofSeq

        let updateFunc = updateAllowedEntity

        let createFunc entityRef =
            let entity =
                match Map.tryFind entityRef allEntitiesMap with
                | Some id -> id
                | None -> raisef SystemUpdaterException "Unknown entity %O" entityRef

            RoleEntity(Entity = entity, Role = existingRole)

        ignore <| this.UpdateDifference updateFunc createFunc entitiesMap oldEntitiesMap
        updateAllowedActions role existingRole
        updateAllowedTriggers role existingRole
        updateDeniedUserViews role existingRole

    let updatePermissionsSchema (schema: SourcePermissionsSchema) (existingSchema: Schema) : unit =
        let oldRolesMap =
            existingSchema.Roles
            |> Seq.map (fun role -> (OzmaQLName role.Name, role))
            |> Map.ofSeq

        let updateFunc name schema existingSchema =
            try
                updateAllowedDatabase schema existingSchema
            with e ->
                raisefWithInner SystemUpdaterException e "In allowed schema %O" name

        let createFunc (OzmaQLName name) =
            Role(Name = name, Schema = existingSchema)

        ignore <| this.UpdateDifference updateFunc createFunc schema.Roles oldRolesMap

    let updateSchemas (schemas: Map<SchemaName, SourcePermissionsSchema>) (existingSchemas: Map<SchemaName, Schema>) =
        let updateFunc name schema existingSchema =
            try
                updatePermissionsSchema schema existingSchema
            with e ->
                raisefWithInner SystemUpdaterException e "In schema %O" name

        this.UpdateRelatedDifference updateFunc schemas existingSchemas

    member this.UpdateSchemas schemas existingSchemas = updateSchemas schemas existingSchemas

let private getPrivilegeIds
    (db: SystemContext)
    (permissions: SourcePermissions)
    (cancellationToken: CancellationToken)
    : Task<PrivilegeIds> =
    task {
        let roles =
            permissions.Schemas
            |> Map.values
            |> Seq.collect (fun schema -> Map.values schema.Roles)
            |> Seq.cache

        let actionNames =
            roles
            |> Seq.collect (fun role -> role.PrivilegedActions.Refs)
            |> Seq.map (fun ref -> string ref.Name)
            |> Seq.distinct
            |> Seq.toArray

        let triggerNames =
            roles
            |> Seq.collect (fun role -> role.PrivilegedTriggers.Refs)
            |> Seq.map (fun ref -> string ref.Name)
            |> Seq.distinct
            |> Seq.toArray

        let! actions =
            task {
                if Array.isEmpty actionNames then
                    return Map.empty
                else
                    let! rows =
                        db.Actions
                            .AsQueryable()
                            .Where(fun action -> actionNames.Contains(action.Name))
                            .Select(fun action -> struct (action.Id, action.Schema.Name, action.Name))
                            .ToArrayAsync(cancellationToken)

                    return
                        rows
                        |> Seq.map (fun struct (id, schemaName, name) ->
                            ({ Schema = OzmaQLName schemaName
                               Name = OzmaQLName name }
                            : ResolvedEntityRef),
                            id)
                        |> Map.ofSeq
            }

        let! triggers =
            task {
                if Array.isEmpty triggerNames then
                    return Map.empty
                else
                    let! rows =
                        db.Triggers
                            .AsQueryable()
                            .Where(fun trigger -> triggerNames.Contains(trigger.Name))
                            .Select(fun trigger ->
                                struct (trigger.Id,
                                        trigger.Schema.Name,
                                        trigger.TriggerEntity.Schema.Name,
                                        trigger.TriggerEntity.Name,
                                        trigger.Name))
                            .ToArrayAsync(cancellationToken)

                    return
                        rows
                        |> Seq.map (fun struct (id, schemaName, entitySchemaName, entityName, name) ->
                            ({ Schema = OzmaQLName schemaName
                               Entity =
                                 { Schema = OzmaQLName entitySchemaName
                                   Name = OzmaQLName entityName }
                               Name = OzmaQLName name }
                            : TriggerRef),
                            id)
                        |> Map.ofSeq
            }

        return
            { Actions = actions
              Triggers = triggers }
    }

let updatePermissions
    (db: SystemContext)
    (roles: SourcePermissions)
    (cancellationToken: CancellationToken)
    : Task<UpdateResult> =
    genericSystemUpdate db cancellationToken
    <| fun () ->
        task {
            let currentSchemas = db.GetRolesObjects()

            let! allSchemas = currentSchemas.AsTracking().ToListAsync(cancellationToken)
            // We don't touch in any way schemas not in layout.
            let schemasMap =
                allSchemas
                |> Seq.map (fun schema -> (OzmaQLName schema.Name, schema))
                |> Seq.filter (fun (name, schema) -> Map.containsKey name roles.Schemas)
                |> Map.ofSeq

            let! privilegeIds = getPrivilegeIds db roles cancellationToken
            let updater = PermissionsUpdater(db, allSchemas, privilegeIds)
            ignore <| updater.UpdateSchemas roles.Schemas schemasMap
            return updater
        }

type private RoleErrorRef =
    | ERRole of RoleRef
    | EREntity of AllowedEntityRef

let private findBrokenAllowedSchema
    (roleRef: RoleRef)
    (allowedSchemaName: SchemaName)
    (schema: AllowedSchema)
    : RoleErrorRef seq =
    seq {
        for KeyValue(allowedEntityName, maybeEntity) in schema.Entities do
            let markBroken =
                match maybeEntity with
                | Ok entity -> not entity.AllowBroken && allowedEntityIsHalfBroken entity
                | Error e -> not e.AllowBroken

            if markBroken then
                yield
                    EREntity
                        { Role = roleRef
                          Entity =
                            { Schema = allowedSchemaName
                              Name = allowedEntityName } }
    }

let private findBrokenRole (roleRef: RoleRef) (role: ResolvedRole) : RoleErrorRef seq =
    seq {
        for KeyValue(allowedSchemaName, schema) in role.Permissions.Schemas do
            yield! findBrokenAllowedSchema roleRef allowedSchemaName schema
    }

let private findBrokenRolesSchema (schemaName: SchemaName) (schema: PermissionsSchema) : RoleErrorRef seq =
    seq {
        for KeyValue(roleName, maybeRole) in schema.Roles do
            let ref = { Schema = schemaName; Name = roleName }

            match maybeRole with
            | Ok role -> yield! findBrokenRole ref role
            | Error e ->
                if not e.AllowBroken then
                    yield ERRole ref
    }

let private findBrokenPermissions (roles: Permissions) : RoleErrorRef seq =
    seq {
        for KeyValue(schemaName, schema) in roles.Schemas do
            yield! findBrokenRolesSchema schemaName schema
    }

let private checkRoleName (ref: RoleRef) : Expr<Role -> bool> =
    let checkSchema = checkSchemaName ref.Schema
    let roleName = string ref.Name
    <@ fun role -> (%checkSchema) role.Schema && role.Name = roleName @>

let private checkAllowedEntityName (ref: AllowedEntityRef) : Expr<RoleEntity -> bool> =
    let checkEntity = checkEntityName ref.Entity
    let checkRole = checkRoleName ref.Role
    <@ fun allowed -> (%checkRole) allowed.Role && (%checkEntity) allowed.Entity @>

let markBrokenPermissions (db: SystemContext) (roles: Permissions) (cancellationToken: CancellationToken) : Task =
    task {
        let broken = findBrokenPermissions roles

        let roleChecks =
            broken
            |> Seq.mapMaybe (function
                | ERRole ref -> Some ref
                | _ -> None)
            |> Seq.map checkRoleName

        do! genericMarkBroken db.Roles roleChecks cancellationToken

        let allowedEntityChecks =
            broken
            |> Seq.mapMaybe (function
                | EREntity ref -> Some ref
                | _ -> None)
            |> Seq.map checkAllowedEntityName

        do! genericMarkBroken db.RoleEntities allowedEntityChecks cancellationToken
    }
