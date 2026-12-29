module OzmaDB.Permissions.Entity

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Optimize
open OzmaDB.Layout.Types
open OzmaDB.Layout.Info
open OzmaDB.Triggers.Merge
open OzmaDB.Permissions.Types

module SQL = OzmaDB.SQL.AST

type PermissionsEntityException(message: string, innerException: exn, isUserException: bool) =
    inherit UserException(message, innerException, isUserException)

    new(message: string, innerException: exn) =
        PermissionsEntityException(message, innerException, isUserException innerException)

    new(message: string) = PermissionsEntityException(message, null, true)

// The dry-run permission report and the entity API must agree on inherited access.
let private accessForEntity (entityRef: ResolvedEntityRef) (flattened: FlatAllowedEntity) =
    let checkRoles (f: FlatAllowedDerivedEntity -> bool) : bool =
        let checkRole roleRef (flatAllowedEntity: FlatAllowedRoleEntity) =
            match Map.tryFind entityRef flatAllowedEntity.Children with
            | None -> false
            | Some child -> f child

        Map.exists checkRole flattened.Roles

    let entityAccess: SerializedEntityAccess =
        { Select = checkRoles (fun entity -> entity.CombinedSelect)
          Insert = checkRoles (fun entity -> entity.CombinedInsert)
          Delete = checkRoles (fun entity -> entity.CombinedDelete) }

    let accessForField name inheritedFrom =
        let parentEntity = Option.defaultValue entityRef inheritedFrom
        let fieldRef: ResolvedFieldRef = { Entity = parentEntity; Name = name }

        let checkRoleFields (f: AllowedField -> bool) : bool =
            let checkOne roleRef (flatAllowedEntity: FlatAllowedRoleEntity) =
                match Map.tryFind fieldRef flatAllowedEntity.Fields with
                | None -> false
                | Some child -> f child

            Map.exists checkOne flattened.Roles

        if not (checkRoleFields (fun _ -> true)) then
            None
        else
            let access: SerializedFieldAccess =
                let select =
                    entityAccess.Select
                    && checkRoleFields (fun field -> not (optimizedIsFalse field.Select))

                let insert = checkRoleFields (fun field -> field.Insert)
                let update = checkRoleFields (fun field -> not (optimizedIsFalse field.Update))

                { Select = select
                  Insert = entityAccess.Insert && insert
                  Update = select && update }

            Some access

    checkRoles (fun _ -> true), entityAccess, accessForField

/// Metadata-level grants. A conditional filter counts as possible access.
let roleGrants (layout: Layout) (role: ResolvedRole) =
    seq {
        for KeyValue(_, flattened) in role.Flattened.Entities do
            let entities =
                flattened.Roles
                |> Seq.collect (fun (KeyValue(_, source)) -> Map.keys source.Children)
                |> Seq.distinct

            for ref in entities do
                let entity = layout.FindEntity ref |> Option.get
                let _, access, accessForField = accessForEntity ref flattened

                yield
                    (ref, None),
                    [ if access.Select then
                          "select"
                      if access.Insert then
                          "insert"
                      if access.Delete then
                          "delete" ]

                for KeyValue(name, column) in entity.ColumnFields do
                    match accessForField name column.InheritedFrom with
                    | None -> ()
                    | Some rights ->
                        yield
                            (ref, Some name),
                            [ if rights.Select then
                                  "select"
                              if rights.Insert then
                                  "insert"
                              if rights.Update then
                                  "update" ]
    }
    |> Map.ofSeq

let serializeEntityRestricted
    (layout: Layout)
    (triggers: MergedTriggers)
    (role: ResolvedRole)
    (entityRef: ResolvedEntityRef)
    : SerializedEntity =
    let entity = layout.FindEntity entityRef |> Option.get

    let flattened =
        match Map.tryFind entity.Root role.Flattened.Entities with
        | None -> raisef PermissionsEntityException "Access denied"
        | Some access -> access

    let visible, entityAccess, accessForField = accessForEntity entityRef flattened

    if not visible then
        raisef PermissionsEntityException "Access denied to get info"

    let triggersEntity =
        Option.defaultValue emptyMergedTriggersEntity (triggers.FindEntity entityRef)

    let serialized = serializeEntity layout triggersEntity entity

    let applyToField name (field: SerializedColumnField) =
        accessForField name field.InheritedFrom
        |> Option.map (fun access -> { field with Access = access })

    let columnFields = serialized.ColumnFields |> Map.mapMaybe applyToField

    { serialized with
        ColumnFields = columnFields
        Access = entityAccess }
