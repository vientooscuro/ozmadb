module OzmaDB.Permissions.Resolve

open FSharpPlus
open Microsoft.Extensions.Logging

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.Parsing
open OzmaDB.OzmaQL.Utils
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Lex
open OzmaDB.OzmaQL.Parse
open OzmaDB.OzmaQL.Resolve
open OzmaDB.OzmaQL.Compile
open OzmaDB.OzmaQL.UsedReferences
open OzmaDB.OzmaQL.Optimize
open OzmaDB.Layout.Types
open OzmaDB.Permissions.Source
open OzmaDB.Permissions.Types
open OzmaDB.Objects.Types

type ResolvePermissionsException(message: string, innerException: exn, isUserException: bool) =
    inherit UserException(message, innerException, isUserException)

    new(message: string, innerException: exn) =
        ResolvePermissionsException(message, innerException, isUserException innerException)

    new(message: string) = ResolvePermissionsException(message, null, true)

type ResolvePermissionsParentException(message: string, innerException: exn, isUserException: bool) =
    inherit UserException(message, innerException, isUserException)

    new(message: string, innerException: exn) =
        ResolvePermissionsParentException(message, innerException, isUserException innerException)

    new(message: string) = ResolvePermissionsParentException(message, null, true)

// Name for the restricted table in the restriction expressions. Used to simplify the renaming later.
let restrictedEntityRef =
    { Schema = None
      Name = OzmaQLName "__restricted" }
    : EntityRef

let restrictedTableRef = compileEntityRef restrictedEntityRef

let private checkName (OzmaQLName name) : unit =
    if not <| goodName name then
        raisef ResolvePermissionsException "Invalid role name"

type private HalfAllowedEntity =
    { Allowed: AllowedEntity
      Flattened: FlatAllowedDerivedEntity }

let private flattenAllowedEntity
    (entityRef: ResolvedEntityRef)
    (parentEntity: HalfAllowedEntity option)
    (entity: AllowedEntity)
    : Map<ResolvedFieldRef, AllowedField> * FlatAllowedDerivedEntity =
    let parentAllowed =
        match parentEntity with
        | None ->
            // Current entity is root.
            fullFlatAllowedDerivedEntity
        | Some ent -> ent.Flattened

    let fields =
        entity.Fields
        |> Map.toSeq
        |> Seq.map (fun (name, field) -> ({ Entity = entityRef; Name = name }, field))
        |> Map.ofSeq

    let delete = Result.defaultValue OFEFalse entity.Delete
    let insert = Result.defaultValue false entity.Insert

    let combinedSelect =
        parentAllowed.CombinedSelect && not (optimizedIsFalse entity.Select)

    let combinedDelete =
        parentAllowed.CombinedDelete && combinedSelect && not (optimizedIsFalse delete)

    let ret =
        { Check = entity.Check
          Insert = insert
          Select = entity.Select
          Update = entity.Update
          Delete = delete
          CombinedInsert = parentAllowed.Insert && insert
          CombinedDelete = combinedDelete
          CombinedSelect = combinedSelect }

    (fields, ret)

let private unionFlatEntities (a: FlatAllowedEntity) (b: FlatAllowedEntity) : FlatAllowedEntity =
    { // Same roles may be encountered on both sides on diamond inheritance; this is harmless, since they should both be the same.
      Roles = Map.union a.Roles b.Roles }

let private unionFlatAllowedDatabases: FlatAllowedDatabase -> FlatAllowedDatabase -> FlatAllowedDatabase =
    Map.unionWith unionFlatEntities

let private unionFlatRoles (a: FlatRole) (b: FlatRole) : FlatRole =
    { Entities = unionFlatAllowedDatabases a.Entities b.Entities }

type private RoleResolver
    (
        logger: ILogger,
        systemSchemas: Set<SchemaName>,
        layout: Layout,
        forceAllowBroken: bool,
        hasUserView: HasUserView,
        allowedDb: SourceAllowedDatabase,
        allowAllEntities: bool,
        allowAllInsert: bool,
        allowAllUpdate: bool,
        allowAllDelete: bool,
        roleRef: ResolvedRoleRef
    ) =

    // Default SourceAllowedEntity used when allow_all_entities=true and no explicit record exists.
    // There is no record to mark as broken either, so a problem with one entity must not break the whole role.
    let defaultAllowedEntity: SourceAllowedEntity =
        { AllowBroken = true
          AllowAllFields = true
          Check =
            if allowAllInsert || allowAllUpdate then
                Some "true"
            else
                None
          Insert = allowAllInsert
          Select = Some "true"
          Update = if allowAllUpdate then Some "true" else None
          Delete = if allowAllDelete then Some "true" else None
          Fields = Map.empty }

    let isAutoEntity (ref: ResolvedEntityRef) (entity: ResolvedEntity) =
        allowAllEntities
        && not entity.IsHidden
        && not (Set.contains ref.Schema systemSchemas)
        && Option.isNone (allowedDb.FindEntity ref)

    let defaultCallbacks = resolveCallbacks layout

    let mutable resolved: Map<ResolvedEntityRef, PossiblyBroken<HalfAllowedEntity>> =
        Map.empty

    let mutable flattened: Map<ResolvedEntityRef, FlatAllowedRoleEntity> = Map.empty

    let resolveRestriction
        (entityRef: ResolvedEntityRef)
        (entity: ResolvedEntity)
        (allowIds: bool)
        (where: string)
        : UsedDatabase * ResolvedOptimizedFieldExpr =
        let whereExpr =
            match parse tokenizeOzmaQL fieldExpr where with
            | Ok r -> r
            | Error msg -> raisef ResolvePermissionsException "Error parsing: %s" msg

        let entityInfo =
            SFEntity
                { customEntityMapping entityRef with
                    ForceSQLTable = Some restrictedTableRef }

        let (exprInfo, expr) =
            try
                // TODO: allow to specify `__self` as home schema.
                resolveSingleFieldExpr
                    defaultCallbacks
                    OrderedMap.empty
                    { emptyExprResolutionFlags with
                        AnyFunction = true }
                    entityInfo
                    whereExpr
            with :? QueryResolveException as e ->
                raisefWithInner ResolvePermissionsException e "Failed to resolve restriction expression"

        let usedReferences = fieldExprUsedReferences layout expr

        if exprInfo.Flags.HasAggregates then
            raisef ResolvePermissionsException "Forbidden aggregate function in a restriction"

        if
            not allowIds
            && Option.isSome (usedReferences.UsedDatabase.FindField entityRef funId)
        then
            raisef ResolvePermissionsException "Cannot use id in this restriction"

        (usedReferences.UsedDatabase, optimizeFieldExpr expr)

    let resolveAllowedField
        (fieldRef: ResolvedFieldRef)
        (entity: ResolvedEntity)
        (allowedField: SourceAllowedField)
        : AllowedField * Map<RestrictionKind, UsedDatabase> =
        let field =
            match Map.tryFind fieldRef.Name entity.ColumnFields with
            | None -> raisef ResolvePermissionsException "Unknown field"
            | Some f -> f

        if Option.isSome field.InheritedFrom then
            raisef ResolvePermissionsException "Cannot define restrictions on parent entity fields in children"

        let resolveOne allowIds =
            Option.map (resolveRestriction fieldRef.Entity entity allowIds)
            >> Option.defaultValue (emptyUsedDatabase, OFEFalse)

        let (updateUsed, update) = resolveOne true allowedField.Update
        let (selectUsed, select) = resolveOne true allowedField.Select
        let (checkUsed, check) = resolveOne false allowedField.Check

        let field =
            { Insert = allowedField.Insert
              Update = update
              Select = select
              Check = check }

        let used =
            Map.ofList [ (RKUpdate, updateUsed); (RKSelect, selectUsed); (RKCheck, checkUsed) ]

        (field, used)

    let resolveSelfAllowedEntity
        (entityRef: ResolvedEntityRef)
        (entity: ResolvedEntity)
        (parentEntity: HalfAllowedEntity option)
        (allowedEntity: SourceAllowedEntity)
        : AllowedEntity =
        let mapField name (allowedField: SourceAllowedField) =
            try
                resolveAllowedField { Entity = entityRef; Name = name } entity allowedField
            with e ->
                raisefWithInner ResolvePermissionsException e "In allowed field %O" name

        let propagateFromParent accessor allowIds mexpr =
            match mexpr with
            | Some expr -> resolveRestriction entityRef entity allowIds expr
            | None ->
                match parentEntity with
                | None -> (emptyUsedDatabase, OFEFalse)
                | Some parent ->
                    match accessor parent.Allowed with
                    | OFEFalse -> (emptyUsedDatabase, OFEFalse)
                    | _ -> (emptyUsedDatabase, OFETrue)

        let (checkUsed, check) =
            propagateFromParent (fun pent -> pent.Check) false allowedEntity.Check

        let (selectUsed, select) =
            propagateFromParent (fun pent -> pent.Select) true allowedEntity.Select

        let (updateUsed, update) =
            propagateFromParent (fun pent -> pent.Update) true allowedEntity.Update

        let (deleteUsed, delete) =
            propagateFromParent (fun pent -> Result.defaultValue OFEFalse pent.Delete) true allowedEntity.Delete

        let explicitFields = Map.map mapField allowedEntity.Fields

        let entityUsed =
            Map.ofList
                [ (RKCheck, checkUsed)
                  (RKSelect, selectUsed)
                  (RKUpdate, updateUsed)
                  (RKDelete, deleteUsed) ]

        let used =
            explicitFields
            |> Map.fold (fun acc _ (_, fieldUsed) -> Map.unionWith unionUsedDatabases acc fieldUsed) entityUsed

        let fields =
            if allowedEntity.AllowAllFields then
                // Blacklist mode: start with all entity fields allowed, then apply explicit overrides.
                // Field-level insert/update/check mirror entity-level permissions.
                // This ensures that a read-only entity (insert=false, update=OFEFalse) does not
                // trigger check requirements just because allow_all_fields=true.
                let allowAllField =
                    { Insert = allowedEntity.Insert
                      Update = if optimizedIsFalse update then OFEFalse else OFETrue
                      Select = OFETrue
                      Check = if optimizedIsFalse check then OFEFalse else OFETrue }

                let allFields =
                    entity.ColumnFields
                    |> Map.filter (fun _ field -> Option.isNone field.InheritedFrom)
                    |> Map.map (fun _ _ -> allowAllField)
                // Apply explicit overrides (blacklist entries) on top.
                Map.fold (fun acc name (field, _) -> Map.add name field acc) allFields explicitFields
            else
                explicitFields |> Map.map (fun _ (field, _) -> field)

        { AllowBroken = allowedEntity.AllowBroken
          Fields = fields
          Check = check
          Insert = Ok allowedEntity.Insert
          Select = select
          Update = update
          Delete = Ok delete
          UsedDatabases = used }

    // Closest parent with its own rows, or `None` if there isn't one. Inner option is `None` when there is no access to the parent.
    let rec findRowParent (entity: ResolvedEntity) : AllowedEntity option option =
        match entity.Parent with
        | None -> None
        | Some parent ->
            let parentEntity = layout.FindEntity parent |> Option.get

            if parentEntity.IsAbstract then
                findRowParent parentEntity
            else
                Map.tryFind parent resolved
                |> Option.bind Result.getOption
                |> Option.map (fun ent -> ent.Allowed)
                |> Some

    let checkParentRowAccess (entity: ResolvedEntity) (check: AllowedEntity option -> unit) =
        Option.iter check (findRowParent entity)

    let checkEntity (entity: ResolvedEntity) (allowedEntity: AllowedEntity) : AllowedEntity =
        let iterField (name: FieldName) (allowedField: AllowedField) =
            try
                let noCheck =
                    optimizedIsFalse allowedEntity.Check || optimizedIsFalse allowedField.Check

                if allowedField.Insert && noCheck then
                    raisef ResolvePermissionsException "Cannot allow to insert without providing a check expression"

                match allowedField.Update with
                | OFEFalse -> ()
                | expr ->
                    if noCheck then
                        raisef ResolvePermissionsException "Cannot allow to update without providing a check expression"
            with e ->
                raisefWithInner ResolvePermissionsException e "In allowed field %O" name

        Map.iter iterField allowedEntity.Fields

        let allowedEntity =
            if Result.defaultValue false allowedEntity.Insert then
                try
                    if entity.IsAbstract then
                        raisef ResolvePermissionsException "Cannot allow insertion of abstract entities"

                    checkParentRowAccess entity
                    <| function
                        | Some { Insert = Ok true } -> ()
                        | Some { Insert = Error err } ->
                            raisefWithInner ResolvePermissionsException err "Parent entity insert is broken"
                        | _ -> raisef ResolvePermissionsException "Parent entity insert is forbidden"
                    // Check that we can change all required fields.
                    if optimizedIsFalse allowedEntity.Check then
                        raisef ResolvePermissionsException "Cannot allow to insert without providing a check expression"

                    for KeyValue(fieldName, field) in entity.ColumnFields do
                        if Option.isNone field.InheritedFrom && not (fieldIsOptional field) then
                            match Map.tryFind fieldName allowedEntity.Fields with
                            | Some { Insert = true } -> ()
                            | _ ->
                                raisef
                                    ResolvePermissionsException
                                    "Required field %O is not allowed for inserting"
                                    fieldName

                    allowedEntity
                with :? ResolvePermissionsException as e when allowedEntity.AllowBroken || forceAllowBroken ->
                    { allowedEntity with Insert = Error e }
            else
                allowedEntity

        if not (optimizedIsFalse allowedEntity.Update) then
            // Check that we can change all required fields.
            if optimizedIsFalse allowedEntity.Check then
                raisef ResolvePermissionsException "Cannot allow to update without providing a check expression"

        let allowedEntity =
            if allowedEntity.Delete |> Result.defaultValue OFEFalse |> optimizedIsFalse |> not then
                try
                    checkParentRowAccess entity
                    <| function
                        | Some { Delete = Ok delete } when not <| optimizedIsFalse delete -> ()
                        | _ ->
                            raisef
                                ResolvePermissionsException
                                "Cannot delete from the child entity when parent entity delete is forbidden"
                    // Check that we can can view all column fields.
                    for KeyValue(fieldName, field) in entity.ColumnFields do
                        if Option.isNone field.InheritedFrom then
                            match Map.tryFind fieldName allowedEntity.Fields with
                            | Some f when not (optimizedIsFalse f.Select) -> ()
                            | _ ->
                                raisef
                                    ResolvePermissionsException
                                    "Field %O is not allowed for selection, which is required for deletion"
                                    fieldName

                    allowedEntity
                with :? ResolvePermissionsException as e when allowedEntity.AllowBroken || forceAllowBroken ->
                    { allowedEntity with Delete = Error e }
            else
                allowedEntity

        allowedEntity

    // Recursively resolve access rights for entity parents.
    let rec resolveParentEntity (entity: ResolvedEntity) : HalfAllowedEntity option =
        match entity.Parent with
        | None -> None
        | Some parentRef ->
            let parentRights =
                match Map.tryFind parentRef.Schema allowedDb.Schemas with
                | None -> None
                | Some parentSchema -> Map.tryFind parentRef.Name parentSchema.Entities

            match parentRights with
            | Some right ->
                match resolveAllowedEntity parentRef right with
                | Ok ret -> Some ret
                | Error err -> raisefWithInner ResolvePermissionsParentException err.Error "In parent %O" parentRef
            | None ->
                let parentEntity = layout.FindEntity parentRef |> Option.get
                resolveParentEntity parentEntity

    and resolveOneAllowedEntity (entityRef: ResolvedEntityRef) (source: SourceAllowedEntity) : HalfAllowedEntity =
        let entity =
            match layout.FindEntity entityRef with
            | Some s when not s.IsHidden -> s
            | _ -> raisef ResolvePermissionsException "Undefined entity"

        let parentEntity = resolveParentEntity entity
        resolveAutoParents entity

        let resolved = resolveSelfAllowedEntity entityRef entity parentEntity source
        let resolved = checkEntity entity resolved
        let (fields, myFlat) = flattenAllowedEntity entityRef parentEntity resolved

        let (myFlat, flatEntity) =
            match Map.tryFind entity.Root flattened with
            | None ->
                let flatEntity =
                    { Children = Map.singleton entityRef myFlat
                      Fields = fields }

                (myFlat, flatEntity)
            | Some oldFlat ->
                let flatEntity =
                    { Children = Map.add entityRef myFlat oldFlat.Children
                      Fields = Map.unionUnique fields oldFlat.Fields }

                (myFlat, flatEntity)

        let ret =
            { Allowed = resolved
              Flattened = myFlat }
            : HalfAllowedEntity

        flattened <- Map.add entity.Root flatEntity flattened
        ret

    and resolveAllowedEntity
        (entityRef: ResolvedEntityRef)
        (source: SourceAllowedEntity)
        : PossiblyBroken<HalfAllowedEntity> =
        match Map.tryFind entityRef resolved with
        | Some ret -> ret
        | None ->
            try
                let ret = Ok <| resolveOneAllowedEntity entityRef source
                resolved <- Map.add entityRef ret resolved
                ret
            with :? ResolvePermissionsException as e when source.AllowBroken || forceAllowBroken ->
                let ret =
                    Error
                        { Error = e
                          AllowBroken = source.AllowBroken }

                resolved <- Map.add entityRef ret resolved
                ret

    // Automatic parents affect only the row access checks. Restrictions are inherited just from the explicit parents,
    // otherwise an explicit entity without `select` would no longer hide a child.
    and resolveAutoParents (entity: ResolvedEntity) : unit =
        match entity.Parent with
        | None -> ()
        | Some parentRef ->
            let parentEntity = layout.FindEntity parentRef |> Option.get

            if isAutoEntity parentRef parentEntity then
                ignore <| resolveAutoEntity parentRef parentEntity
            else if Option.isNone (allowedDb.FindEntity parentRef) then
                resolveAutoParents parentEntity

    and resolveAutoEntity (entityRef: ResolvedEntityRef) (entity: ResolvedEntity) : PossiblyBroken<HalfAllowedEntity> =
        match Map.tryFind entityRef resolved with
        | Some ret -> ret
        | None ->
            let ret =
                try
                    ignore <| resolveParentEntity entity
                    resolveAutoParents entity
                    let rowParent = findRowParent entity

                    // Insert and delete can't be allowed when an explicit parent forbids them.
                    let parentAllowsInsert =
                        match rowParent with
                        | None
                        | Some(Some { Insert = Ok true }) -> true
                        | _ -> false

                    let parentAllowsDelete =
                        match rowParent with
                        | None -> true
                        | Some(Some { Delete = Ok delete }) -> not (optimizedIsFalse delete)
                        | _ -> false

                    // Abstract entities can't be inserted themselves, but their fields are set by the children.
                    let fields =
                        if entity.IsAbstract && defaultAllowedEntity.Insert then
                            let field: SourceAllowedField =
                                { Insert = true
                                  Select = defaultAllowedEntity.Select
                                  Update = defaultAllowedEntity.Update
                                  Check = defaultAllowedEntity.Check }

                            entity.ColumnFields
                            |> Map.filter (fun _ field -> Option.isNone field.InheritedFrom)
                            |> Map.map (fun _ _ -> field)
                        else
                            Map.empty

                    let source =
                        { defaultAllowedEntity with
                            Fields = fields
                            Insert = defaultAllowedEntity.Insert && not entity.IsAbstract && parentAllowsInsert
                            Delete =
                                if parentAllowsDelete then
                                    defaultAllowedEntity.Delete
                                else
                                    None }

                    resolveAllowedEntity entityRef source
                with
                | :? ResolvePermissionsException
                | :? ResolvePermissionsParentException as e -> Error { Error = e; AllowBroken = true }

            let logBroken (e: exn) =
                logger.LogWarning(e, "Role {role} has only limited access to entity {entity}", roleRef, entityRef)

            match ret with
            | Error err -> logBroken err.Error
            | Ok { Allowed = allowed } ->
                match allowed with
                | { Insert = Error err }
                | { Delete = Error err } -> logBroken err
                | _ -> ()

            resolved <- Map.add entityRef ret resolved
            ret

    let resolveAllowedSchema
        (schemaName: SchemaName)
        (schema: ResolvedSchema)
        (allowedSchema: SourceAllowedSchema)
        : AllowedSchema =
        let mapEntity name (allowedEntity: SourceAllowedEntity) : PossiblyBroken<AllowedEntity> =
            try
                let entityRef = { Schema = schemaName; Name = name }

                resolveAllowedEntity entityRef allowedEntity
                |> Result.map (fun ret -> ret.Allowed)
            with e ->
                raisefWithInner ResolvePermissionsException e "In allowed entity %O" name

        { Entities = allowedSchema.Entities |> Map.map mapEntity }

    let resolveAllowedDatabase () : AllowedDatabase =
        let mapSchema name allowedSchema =
            try
                let schema =
                    match Map.tryFind name layout.Schemas with
                    | None -> raisef ResolvePermissionsException "Undefined schema"
                    | Some s -> s

                resolveAllowedSchema name schema allowedSchema
            with e ->
                raisefWithInner ResolvePermissionsException e "In allowed schema %O" name

        let explicitSchemas = allowedDb.Schemas |> Map.map mapSchema

        if not allowAllEntities then
            { Schemas = explicitSchemas }
        else
            // Explicit entities are resolved by now, so only automatic ones are left.
            let autoSchemas =
                layout.Schemas
                |> Map.toSeq
                |> Seq.choose (fun (schemaName, layoutSchema) ->
                    let resolveEntity (name: EntityName, entity: ResolvedEntity) =
                        let entityRef = { Schema = schemaName; Name = name }

                        if isAutoEntity entityRef entity then
                            Some(name, resolveAutoEntity entityRef entity |> Result.map (fun r -> r.Allowed))
                        else
                            None

                    let autoEntities =
                        layoutSchema.Entities |> Map.toSeq |> Seq.choose resolveEntity |> Map.ofSeq

                    if Map.isEmpty autoEntities then
                        None
                    else
                        Some(schemaName, autoEntities))
                |> Map.ofSeq

            // Merge: explicit entries take priority; auto entries fill the rest.
            let mergedSchemas =
                Map.fold
                    (fun (acc: Map<SchemaName, AllowedSchema>) schemaName autoSchema ->
                        match Map.tryFind schemaName acc with
                        | None -> Map.add schemaName { Entities = autoSchema } acc
                        | Some existing ->
                            let merged = Map.fold (fun m k v -> Map.add k v m) existing.Entities autoSchema
                            Map.add schemaName { Entities = merged } acc)
                    explicitSchemas
                    autoSchemas

            { Schemas = mergedSchemas }

    member this.ResolveAllowedDatabase() = resolveAllowedDatabase ()
    member this.Flattened = flattened

type private Phase1Resolver
    (
        logger: ILogger,
        systemSchemas: Set<SchemaName>,
        layout: Layout,
        forceAllowBroken: bool,
        hasUserView: HasUserView,
        permissions: SourcePermissions
    ) =
    let mutable resolved: Map<ResolvedRoleRef, PossiblyBroken<ResolvedRole>> = Map.empty

    let rec resolveOneRole (stack: Set<ResolvedRoleRef>) (ref: ResolvedRoleRef) (role: SourceRole) : ResolvedRole =
        if Set.contains ref stack then
            raisef ResolvePermissionsException "Cycle detected: %O" stack

        let newStack = Set.add ref stack

        let resolveParent parentRef =
            let schema =
                match Map.tryFind parentRef.Schema permissions.Schemas with
                | None -> raisef ResolvePermissionsException "Undefined parent schema for %O" parentRef
                | Some s -> s

            let parentRole =
                match Map.tryFind parentRef.Name schema.Roles with
                | None -> raisef ResolvePermissionsException "Undefined parent role for %O" parentRef
                | Some s -> s

            match resolveRole newStack parentRef parentRole with
            | Ok role -> role
            | Error e -> raisefWithInner ResolvePermissionsParentException e.Error "Error in parent %O" parentRef

        let resolver =
            RoleResolver(
                logger,
                systemSchemas,
                layout,
                forceAllowBroken,
                hasUserView,
                role.Permissions,
                role.AllowAllEntities,
                role.AllowAllInsert,
                role.AllowAllUpdate,
                role.AllowAllDelete,
                ref
            )

        let parents = role.Parents |> Seq.map resolveParent |> Seq.toArray

        let resolvedDb = resolver.ResolveAllowedDatabase()

        let flattened =
            { Entities = Map.map (fun name roleEntity -> { Roles = Map.singleton ref roleEntity }) resolver.Flattened }

        let ownRole =
            { Parents = role.Parents
              Permissions = resolvedDb
              Flattened = flattened
              DeniedUserViews = role.DeniedUserViews
              PrivilegedActions = role.PrivilegedActions
              PrivilegedTriggers = role.PrivilegedTriggers }

        let inheritFrom (role: ResolvedRole) (parent: ResolvedRole) =
            { role with
                Flattened = unionFlatRoles parent.Flattened role.Flattened
                DeniedUserViews = Set.union parent.DeniedUserViews role.DeniedUserViews
                PrivilegedActions = unionSourcePrivileges parent.PrivilegedActions role.PrivilegedActions
                PrivilegedTriggers = unionSourcePrivileges parent.PrivilegedTriggers role.PrivilegedTriggers }

        Array.fold inheritFrom ownRole parents

    and resolveRole
        (stack: Set<ResolvedRoleRef>)
        (ref: ResolvedRoleRef)
        (role: SourceRole)
        : PossiblyBroken<ResolvedRole> =
        match Map.tryFind ref resolved with
        | Some ret -> ret
        | None ->
            try
                let ret = resolveOneRole stack ref role
                resolved <- Map.add ref (Ok ret) resolved
                Ok ret
            with :? ResolvePermissionsException as e when role.AllowBroken || forceAllowBroken ->
                Error
                    { Error = e
                      AllowBroken = role.AllowBroken }

    let resolvePermissionsSchema (schemaName: SchemaName) (schema: SourcePermissionsSchema) : PermissionsSchema =
        let mapRole name role =
            try
                checkName name
                let ref = { Schema = schemaName; Name = name }
                resolveRole Set.empty ref role
            with e ->
                raisefWithInner ResolvePermissionsException e "In role %O" name

        { Roles = schema.Roles |> Map.map mapRole }

    let resolvePermissions () : Permissions =
        let mapSchema name schema =
            try
                if not <| Map.containsKey name layout.Schemas then
                    raisef ResolvePermissionsException "Unknown schema name"

                resolvePermissionsSchema name schema
            with e ->
                raisefWithInner ResolvePermissionsException e "In schema %O" name

        { Schemas = permissions.Schemas |> Map.map mapSchema }

    member this.ResolvePermissions = resolvePermissions

// `systemSchemas` are never covered by `allow_all_entities`.
let resolvePermissions
    (logger: ILogger)
    (systemSchemas: Set<SchemaName>)
    (layout: Layout)
    (hasUserView: HasUserView)
    (forceAllowBroken: bool)
    (source: SourcePermissions)
    : Permissions =
    let phase1 =
        Phase1Resolver(logger, systemSchemas, layout, forceAllowBroken, hasUserView, source)

    phase1.ResolvePermissions()

// Denied views are stored by name, so a mistake or a rename would silently make a view visible.
let checkDeniedUserViews (hasUserView: HasUserView) (source: SourcePermissions) : unit =
    for KeyValue(schemaName, schema) in source.Schemas do
        for KeyValue(roleName, role) in schema.Roles do
            for ref in role.DeniedUserViews do
                if not <| hasUserView ref then
                    raisef
                        ResolvePermissionsException
                        "Role %O.%O denies access to user view %O, which does not exist"
                        schemaName
                        roleName
                        ref
