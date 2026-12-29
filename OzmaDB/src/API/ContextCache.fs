module OzmaDB.API.ContextCache

open FSharpPlus
open System
open System.Reflection
open System.Data
open System.Diagnostics
open System.Collections.Concurrent
open System.Runtime.CompilerServices
open System.IO
open System.Linq
open Microsoft.EntityFrameworkCore
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Logging
open Microsoft.Extensions.ObjectPool
open FluidCaching
open Npgsql

open OzmaDBSchema.System
open OzmaDB.OzmaUtils
open OzmaDB.OzmaUtils.Parsing
open OzmaDB.Exception
open OzmaDB.Connection
open OzmaDB.EventLogger
open OzmaDB.Layout.Types
open OzmaDB.Layout.Schema
open OzmaDB.Layout.Resolve
open OzmaDB.OzmaQL.AST
open OzmaDB.OzmaQL.Compile
open OzmaDB.Permissions.Types
open OzmaDB.Permissions.Apply
open OzmaDB.Permissions.View
open OzmaDB.Permissions.Schema
open OzmaDB.Permissions.Resolve
open OzmaDB.Attributes.Schema
open OzmaDB.Attributes.Parse
open OzmaDB.Attributes.Resolve
open OzmaDB.Attributes.Merge
open OzmaDB.Triggers.Run
open OzmaDB.Triggers.Schema
open OzmaDB.Triggers.Resolve
open OzmaDB.Triggers.Merge
open OzmaDB.Triggers.TimeSQL
open OzmaDB.Modules.Load
open OzmaDB.Modules.Schema
open OzmaDB.Modules.Resolve
open OzmaDB.Actions.Types
open OzmaDB.Actions.Schema
open OzmaDB.Actions.Resolve
open OzmaDB.Actions.Run
open OzmaDB.UserViews.Source
open OzmaDB.UserViews.Types
open OzmaDB.UserViews.Resolve
open OzmaDB.UserViews.Update
open OzmaDB.UserViews.Schema
open OzmaDB.UserViews.DryRun
open OzmaDB.UserViews.Generate
open OzmaDB.Layout.Domain
open OzmaDB.Layout.Integrity
open OzmaDB.Operations.Update
open OzmaDB.SQL.Query
open OzmaDB.SQL.Meta
open OzmaDB.SQL.Migration

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.DDL
module SQL = OzmaDB.SQL.Typecheck

open OzmaDB.JavaScript.Runtime
open OzmaDB.Operations.UserDefinedDDL
open OzmaDB.Operations.Preload
open OzmaDB.Operations.Command
open OzmaDB.API.Types
open OzmaDB.API.JavaScript

let private loadPgFunctions
    (transaction: DatabaseTransaction)
    (cancellationToken: CancellationToken)
    : Task<SQL.PgFunctions> =
    task {
        use pg = createPgCatalogContext transaction
        let! catalog = pg.GetPgCatalogFunctions(cancellationToken)

        let! userFunctions =
            transaction.System.UserFunctions
                .Where(fun func -> func.Enabled)
                .Select(fun func -> func.Name)
                .ToListAsync(cancellationToken)

        let functions: SQL.PgFunctions =
            { Signatures = SQL.buildPgCatalogFunctions catalog.Functions
              // User functions are registered by an administrator to be called from queries.
              Unprivileged = Seq.append catalog.SafeNames userFunctions |> Seq.map SQL.SQLName |> Set.ofSeq }

        return functions
    }

type ContextException(details: GenericErrorInfo, innerException: exn) =
    inherit UserException(details.LogMessage, innerException, true)

    new(details: GenericErrorInfo) = ContextException(details, null)

    member this.Details = details

[<NoEquality; NoComparison>]
type private AnonymousUserView =
    { Query: string
      UserView: PrefetchedUserView }

[<NoEquality; NoComparison>]
type private AnonymousCommand =
    { Query: string
      Privileged: bool
      Command: CompiledCommandExpr }

let private databaseField = "DatabaseVersion"
let private versionField = "StateVersion"
// Capacity of the anonymous user view / command caches.
let private anonymousCacheCapacity = 1024

let private fallbackVersion = 0
let private migrationLockNumber = 0
let private migrationLockParams = Map.singleton 0 (SQL.VInt migrationLockNumber)

let private assemblyId =
    Assembly.GetExecutingAssembly().ManifestModule.ModuleVersionId

type private MigrationMode =
    | MMCommit
    | MMDryRun of DryRunMode

[<NoEquality; NoComparison>]
type private BrokenObject =
    { Name: string
      Error: exn
      // Fails the migration even with `forceAllowBroken`, as preloaded objects are never marked as broken.
      IsFatal: bool }

// Everything a validated migration produces that is needed to commit it.
[<NoEquality; NoComparison>]
type private ValidatedMigration =
    { Layout: Layout
      Migration: MigrationPlan
      UserDefinedDDL: UserDefinedDDL
      PgFunctions: SQL.PgFunctions
      JSEngines: RuntimeLocal<OzmaJSEngine>
      Actions: ResolvedActions
      Triggers: OzmaDB.Triggers.Types.ResolvedTriggers
      MergedTriggers: MergedTriggers
      SourceUserViews: SourceUserViews
      MergedAttrs: MergedDefaultAttributes
      UserViews: UserViews
      Permissions: Permissions
      CheckedPrefetchedUserViews: PrefetchedUserViews
      // Objects that would be broken and are not allowed to be; filled only in dry-run mode.
      BrokenObjects: BrokenObject list }

let private collectBrokenObjects
    (preload: Preload)
    (layout: Layout)
    (actions: PreparedActions)
    (triggers: PreparedTriggers)
    (attrs: OzmaDB.Attributes.Types.DefaultAttributes)
    (userViews: (SchemaName * UserViewName option * exn) seq)
    (perms: Permissions)
    : BrokenObject list =
    let broken schemaName name error =
        { Name = name
          Error = error
          IsFatal = Map.containsKey schemaName preload.Schemas }

    // User views are checked after a forced commit, so they can't fail it.
    let brokenView name error =
        { Name = name
          Error = error
          IsFatal = false }

    [ for (ref, e) in brokenComputedFields layout do
          broken ref.Entity.Schema (sprintf "Computed field %O" ref) e

      for (schemaName, ref, e) in brokenAttributes attrs do
          broken schemaName (sprintf "Default attributes from %O for field %O" schemaName ref) e

      for (ref, e) in brokenActions actions do
          broken ref.Schema (sprintf "Action %O" ref) e

      for (ref, e) in brokenTriggers triggers do
          broken ref.Schema (sprintf "Trigger %O" ref) e

      for (schemaName, maybeName, e) in userViews do
          match maybeName with
          | Some name ->
              let ref: ResolvedUserViewRef = { Schema = schemaName; Name = name }
              brokenView (sprintf "User view %O" ref) e
          | None -> brokenView (sprintf "User view generator for schema %O" schemaName) e

      for (roleRef, maybeEntity, e) in brokenPermissions perms do
          match maybeEntity with
          | Some entityRef -> broken roleRef.Schema (sprintf "Role %O for entity %O" roleRef entityRef) e
          | None -> broken roleRef.Schema (sprintf "Role %O" roleRef) e ]

// Only calculated for the root-only migration preview. Bound the response and
// compare one role at a time to avoid materializing both full grant matrices.
let private permissionChanges oldLayout (oldPermissions: Permissions) newLayout (newPermissions: Permissions) =
    let roles (permissions: Permissions) =
        seq {
            for KeyValue(schema, info) in permissions.Schemas do
                for KeyValue(name, _) in info.Roles do
                    yield ({ Schema = schema; Name = name }: ResolvedRoleRef)
        }

    let grants layout (permissions: Permissions) role =
        match permissions.Find role with
        | Some(Ok resolved) -> OzmaDB.Permissions.Entity.roleGrants layout resolved
        | _ -> Map.empty

    let limit = 1000

    let changes =
        seq {
            for role in Seq.append (roles oldPermissions) (roles newPermissions) |> Seq.distinct do
                let before = grants oldLayout oldPermissions role
                let after = grants newLayout newPermissions role

                for key in Set.union (Map.keysSet before) (Map.keysSet after) do
                    let previous = Map.findWithDefault key [] before
                    let current = Map.findWithDefault key [] after

                    if previous <> current then
                        yield
                            { Role = role
                              Entity = fst key
                              Field = snd key
                              Before = List.toArray previous
                              After = List.toArray current }
        }
        |> Seq.truncate (limit + 1)
        |> Seq.toArray

    { Changes = Array.truncate limit changes
      Truncated = changes.Length > limit }

let private isResolveError (e: exn) =
    match e with
    | :? ResolveLayoutException
    | :? ResolveModulesException
    | :? JavaScriptRuntimeException
    | :? ResolveActionsException
    | :? ActionRunException
    | :? ResolveTriggersException
    | :? TriggerRunException
    | :? UserViewGenerateException
    | :? ParseAttributesException
    | :? ResolveAttributesException
    | :? UserViewResolveException
    | :? ResolvePermissionsException
    | :? UserViewDryRunException -> true
    | _ -> false

let private migrationErrorItem (e: exn) : ValidateErrorItem =
    let (kind, message) =
        match e with
        | IsPostgresException pe when pe.SqlState = "55P03" -> (VEKLockTimeout, fullUserMessage e)
        | IsPostgresException pe when pe.SqlState = "57014" -> (VEKTimeout, fullUserMessage e)
        | :? ContextException as ce ->
            match ce.Details with
            | GEMigrationConflict -> (VEKMigrationConflict, ce.Details.LogMessage)
            | GEQuotaExceeded _ -> (VEKQuotaExceeded, ce.Details.LogMessage)
            | _ when isResolveError ce.InnerException -> (VEKResolve, ce.Details.LogMessage)
            | _ -> (VEKMigration, ce.Details.LogMessage)
        | _ -> (VEKMigration, fullUserMessage e)

    { Message = message
      Kind = kind
      Line = None
      Column = None
      Path = None }

[<NoEquality; NoComparison>]
type private CachedContext =
    { Layout: Layout
      UserViews: PrefetchedUserViews
      Permissions: Permissions
      DefaultAttrs: MergedDefaultAttributes
      Domains: LayoutDomains
      Actions: ResolvedActions
      JSEngine: RuntimeLocal<OzmaJSEngine>
      ActionScripts: RuntimeLocal<PreparedActions>
      Triggers: MergedTriggers
      TriggerScripts: RuntimeLocal<PreparedTriggers>
      SystemViews: SourceUserViews
      UserMeta: SQL.DatabaseMeta
      PgFunctions: SQL.PgFunctions }

[<NoEquality; NoComparison>]
type private CachedState =
    { Version: int; Context: CachedContext }

// Memoized role-restricted views for one compiled user view, tied to the layout they were
// computed against.
type private RoleViewEntry(layout: Layout) =
    let views = ConcurrentDictionary<ResolvedRoleRef, Lazy<CompiledViewExpr>>()
    member this.Layout = layout
    member this.Views = views

let instanceIsInitialized (conn: DatabaseTransaction) =
    task {
        use pg = createPgCatalogContext conn

        let! stateCount =
            pg.Classes.CountAsync(fun cl ->
                cl.RelName = "state"
                && cl.RelKind = 'r'
                && cl.Namespace.NspName = string funSchema)

        return stateCount > 0
    }

let private maxPendingEvents = 1000

[<NoEquality; NoComparison>]
type ContextCacheParams =
    { LoggerFactory: ILoggerFactory
      // Whether to allow automatically marking objects as broken.
      AllowAutoMark: bool
      MainFieldSearchIndexes: bool
      Preload: HashedPreload
      ConnectionString: string
      // How long to trust a previously read state version before checking the database again. Verifying it
      // costs a separate transaction and a round trip on every request; zero disables the trust.
      VersionCheckInterval: TimeSpan
      EventLogger: EventLogger
      JSHostSettings: JSHostSettings }

type ContextCacheStore(cacheParams: ContextCacheParams, realtime: Realtime.Feed) =
    let preload = cacheParams.Preload.Preload
    let logger = cacheParams.LoggerFactory.CreateLogger<ContextCacheStore>()

    let resolvePermissions = resolvePermissions logger (Map.keysSet preload.Schemas)

    // A miss here means recompiling the query from scratch, which is by far the most
    // expensive thing we can do per request, so keep the cache generous.
    // FIXME: move these to configuration, too much logic in this class.
    let anonymousViewsCache =
        FluidCache<AnonymousUserView>(
            anonymousCacheCapacity,
            TimeSpan.FromSeconds(0.0),
            TimeSpan.FromSeconds(600.0),
            fun () -> DateTime.UtcNow
        )

    let anonymousViewsIndex =
        anonymousViewsCache.AddIndex("byQuery", (fun uv -> uv.Query))

    let anonymousCommandsCache =
        FluidCache<AnonymousCommand>(
            anonymousCacheCapacity,
            TimeSpan.FromSeconds(0.0),
            TimeSpan.FromSeconds(600.0),
            fun () -> DateTime.UtcNow
        )

    let anonymousCommandsIndex =
        anonymousCommandsCache.AddIndex("byQuery", (fun uv -> uv.Query))

    // Restricting a compiled view to a role rewrites the whole query AST and is pure in
    // (view, layout, role), yet it used to run on every single request. Key the memo on the
    // identity of the compiled view object; those are rebuilt whenever the cached state changes.
    // The layout is stored alongside and compared by reference as a belt-and-braces check, so a
    // view that somehow outlived its layout can never be served with stale permissions.
    // The table holds its keys weakly: entries die together with the views they belong to.
    let roleViewsCache = ConditionalWeakTable<CompiledViewExpr, RoleViewEntry>()

    let getRoleView (layout: Layout) (compiled: CompiledViewExpr) (roleRef: ResolvedRoleRef) (role: ResolvedRole) =
        let entry = roleViewsCache.GetValue(compiled, (fun _ -> RoleViewEntry(layout)))

        if not <| obj.ReferenceEquals(entry.Layout, layout) then
            // Should not happen, but never serve a view restricted against a different layout.
            restrictViewToRole layout role compiled
        else
            let applied =
                match entry.Views.TryGetValue roleRef with
                | true, cached ->
                    OzmaDB.Metrics.roleViewCacheHit ()
                    cached
                | _ ->
                    let pending = lazy (restrictViewToRole layout role compiled)
                    let winner = entry.Views.GetOrAdd(roleRef, pending)

                    if obj.ReferenceEquals(winner, pending) then
                        OzmaDB.Metrics.roleViewCacheMiss ()
                    else
                        OzmaDB.Metrics.roleViewCacheHit ()

                    winner

            try
                applied.Value
            with _ ->
                // Remove only this failed computation, never a later retry for the same role.
                entry.Views.TryRemove(System.Collections.Generic.KeyValuePair(roleRef, applied))
                |> ignore

                reraise ()

    let clearCaches () =
        anonymousViewsCache.Clear()
        anonymousCommandsCache.Clear()

    // A change of settings which affect the database structure has to run the migration too.
    let currentDatabaseVersion =
        let indexesStr =
            if cacheParams.MainFieldSearchIndexes then
                " indexes"
            else
                ""

        sprintf "%O %s%s" assemblyId cacheParams.Preload.Hash indexesStr

    let mutable jsRuntimeParams = noJSRuntimeLimits

    let jsRuntimes =
        let policy =
            { new IPooledObjectPolicy<JSRuntime> with
                member this.Create() = JSRuntime jsRuntimeParams

                member this.Return runtime =
                    not runtime.MemoryLimitCancellationToken.IsCancellationRequested
                    && runtime.Limits = jsRuntimeParams }

        DefaultObjectPool(policy, Environment.ProcessorCount)

    let filterSystemViews (views: SourceUserViews) : SourceUserViews =
        let schemas = filterPreloadedSchemas preload views.Schemas

        // Filter out generated user views, so that later comparison doesn't include them.
        let mapOne schemaName (uvSchema: SourceUserViewsSchema) =
            match uvSchema.GeneratorScript with
            | None -> uvSchema
            | Some script -> { uvSchema with UserViews = Map.empty }

        let pristineSchemas = Map.map mapOne schemas

        { Schemas = pristineSchemas }

    let userFunctionsTableQuery =
        """
{
    $schema reference(public.schemas) null @{
        caption = { schema: 'admin', message: 'Schema' }
    }
}:
select
    @type = 'table',
    @title = { schema: 'admin', message: 'User Functions' },
    @disable_auto_save = true,
    @show_argument_button = true,

    signature @{
        column_width = 150
    },
    name @{
        column_width = 220
    },
    schema_id @{
        visible = $schema is null,
        default_value = $schema
    },
    priority @{
        column_width = 70
    },
    enabled @{
        column_width = 70
    },
    ddl @{
        column_width = 550,
        control_height = 250
    },
    id @{
        column_width = 50,
        text_align = 'center'
    }
from
    public.user_functions
where
    $schema is null or schema_id = $schema
order by
    id
for insert into
    public.user_functions
"""

    let userTypesTableQuery =
        """
{
    $schema reference(public.schemas) null @{
        caption = { schema: 'admin', message: 'Schema' }
    }
}:
select
    @type = 'table',
    @title = { schema: 'admin', message: 'User Types' },
    @disable_auto_save = true,
    @show_argument_button = true,

    name @{
        column_width = 220
    },
    schema_id @{
        visible = $schema is null,
        default_value = $schema
    },
    priority @{
        column_width = 70
    },
    enabled @{
        column_width = 70
    },
    ddl @{
        column_width = 550,
        control_height = 250
    },
    id @{
        column_width = 50,
        text_align = 'center'
    }
from
    public.user_types
where
    $schema is null or schema_id = $schema
order by
    id
for insert into
    public.user_types
"""

    let schemaFormInsertionBlock =
        """
    {
        ref: &admin.user_functions_table,
        args: { schema: $id }
    } as user_functions @{
        control = 'user_view',
        form_block = 0,
    },
    {
        ref: &admin.user_types_table,
        args: { schema: $id }
    } as user_types @{
        control = 'user_view',
        form_block = 0,
    },
"""

    let ensureSchemaFormLists (query: string) : string =
        if query.Contains("as user_functions") && query.Contains("as user_types") then
            query
        else
            let marker =
                """    {
        ref: &admin.user_view_generators_table,"""

            let idx = query.IndexOf(marker, StringComparison.Ordinal)

            if idx < 0 then
                logger.LogWarning(
                    "Can't add lists of user functions and types to admin.schema_form, add admin.user_functions_table and admin.user_types_table manually"
                )

                query
            else
                query.Insert(idx, schemaFormInsertionBlock)

    let upsertBuiltinViewIfMissing
        (viewName: string)
        (query: string)
        (views: Map<UserViewName, SourceUserView>)
        : Map<UserViewName, SourceUserView> =
        let key = OzmaQLName viewName

        match Map.tryFind key views with
        | Some _ -> views
        | None -> Map.add key { AllowBroken = false; Query = query } views

    // Applied after generators, which replace all views of the schema. The result is saved to the database.
    let upgradeSystemAdminViews (views: GeneratedUserViews) : GeneratedUserViews =
        let adminName = OzmaQLName "admin"
        let schemaFormName = OzmaQLName "schema_form"

        match Map.tryFind adminName views.Schemas with
        | Some(Ok adminSchema) ->
            let upgradeSchemaForm (schemaForm: SourceUserView) =
                { schemaForm with
                    Query = ensureSchemaFormLists schemaForm.Query }

            let upgradedViews =
                adminSchema.UserViews
                |> upsertBuiltinViewIfMissing "user_functions_table" userFunctionsTableQuery
                |> upsertBuiltinViewIfMissing "user_types_table" userTypesTableQuery
                |> Map.change schemaFormName (Option.map upgradeSchemaForm)

            { views with
                Schemas = Map.add adminName (Ok { UserViews = upgradedViews }) views.Schemas }
        | _ -> views

    let resolveTriggers =
        resolveTriggers (fun name -> Map.containsKey name preload.Schemas)

    let filterUserLayout (layout: Layout) : Layout =
        { Schemas = filterUserSchemas preload layout.Schemas
          SaveRestoredEntities = layout.SaveRestoredEntities }

    // If `None` cold rebuild is needed.
    let getCurrentVersion (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) =
        task {
            try
                let! versionEntry =
                    transaction.System.State.FirstOrDefaultAsync((fun x -> x.Name = versionField), cancellationToken)

                let version =
                    match versionEntry with
                    | null -> None
                    | entry -> tryIntInvariant entry.Value

                return (transaction, version)
            with :? PostgresException when transaction.Connection.Connection.State = ConnectionState.Open ->
                // Most likely we couldn't execute the statement itself because there is no "state" table yet.
                do! (transaction :> IAsyncDisposable).DisposeAsync()
                let! transaction = DatabaseTransaction.Begin(transaction.Connection)
                return (transaction, None)
        }

    let continueAndGetCurrentVersion (connection: DatabaseConnection) (cancellationToken: CancellationToken) =
        task {
            let! transaction = DatabaseTransaction.Begin(connection)
            return! getCurrentVersion transaction cancellationToken
        }

    let openAndGetCurrentVersion (cancellationToken: CancellationToken) : Task<DatabaseTransaction * int option> =
        openAndCheckTransaction
            cacheParams.LoggerFactory
            cacheParams.ConnectionString
            IsolationLevel.ReadCommitted
            cancellationToken
            (fun ts -> getCurrentVersion ts cancellationToken)

    let ensureAndGetVersion
        (conn: DatabaseTransaction)
        (bump: bool)
        (cancellationToken: CancellationToken)
        : Task<int> =
        task {
            let! versionEntry =
                conn.System.State
                    .AsTracking()
                    .FirstOrDefaultAsync((fun x -> x.Name = versionField), cancellationToken)

            match versionEntry with
            | null ->
                let newEntry = StateValue(Name = versionField, Value = string fallbackVersion)
                ignore <| conn.System.State.Add(newEntry)
                let! _ = conn.SystemSaveChangesAsync(cancellationToken)
                return fallbackVersion
            | entry ->
                match tryIntInvariant entry.Value with
                | Some v ->
                    if bump then
                        let newVersion = v + 1
                        entry.Value <- string newVersion
                        let! _ = conn.SystemSaveChangesAsync(cancellationToken)
                        return newVersion
                    else
                        return v
                | None ->
                    entry.Value <- string fallbackVersion
                    let! _ = conn.SystemSaveChangesAsync(cancellationToken)
                    return fallbackVersion
        }

    let getDatabaseVersion
        (transaction: DatabaseTransaction)
        (cancellationToken: CancellationToken)
        : Task<string option> =
        task {
            let! databaseEntry =
                transaction.System.State.FirstOrDefaultAsync((fun x -> x.Name = databaseField), cancellationToken)

            match databaseEntry with
            | null -> return None
            | entry -> return Some entry.Value
        }

    let ensureDatabaseVersion (conn: DatabaseTransaction) (cancellationToken: CancellationToken) : Task =
        task {
            let! databaseEntry =
                conn.System.State
                    .AsTracking()
                    .FirstOrDefaultAsync((fun x -> x.Name = databaseField), cancellationToken)

            match databaseEntry with
            | null ->
                let newEntry = StateValue(Name = databaseField, Value = currentDatabaseVersion)
                ignore <| conn.System.State.Add(newEntry)
                let! _ = conn.SystemSaveChangesAsync(cancellationToken)
                ()
            | entry when entry.Value <> currentDatabaseVersion ->
                entry.Value <- currentDatabaseVersion
                let! _ = conn.SystemSaveChangesAsync(cancellationToken)
                ()
            | _ -> ()
        }

    let makeJSEngines files =
        RuntimeLocal(fun runtime ->
            let env =
                { Files = files
                  SearchPath = seq { moduleDirectory } }

            OzmaJSEngine(runtime, env, cacheParams.JSHostSettings))

    let rec finishColdRebuild
        (transaction: DatabaseTransaction)
        (layout: Layout)
        (userMeta: SQL.DatabaseMeta)
        (isChanged: bool)
        (cancellationToken: CancellationToken)
        : Task<CachedState> =
        task {
            let runtime = jsRuntimes.Get()
            let! pgFunctions = loadPgFunctions transaction cancellationToken

            try
                let! (currentVersion,
                      jsEngine,
                      mergedAttrs,
                      triggers,
                      mergedTriggers,
                      permissions,
                      actions,
                      sourceViews,
                      userViews) =
                    task {
                        try
                            let systemViews = preloadUserViews preload
                            let! sourceViews = buildSchemaUserViews transaction.System None cancellationToken

                            let sourceViews =
                                { Schemas = Map.union systemViews.Schemas sourceViews.Schemas }: SourceUserViews

                            let! sourceModules = buildSchemaModules transaction.System None cancellationToken
                            let modules = resolveModules layout sourceModules true

                            let jsEngines = makeJSEngines (moduleFiles modules)
                            let jsEngine = jsEngines.GetValue runtime
                            let modules = resolvedLoadedModules modules jsEngine true cancellationToken

                            do!
                                checkBrokenModules
                                    logger
                                    cacheParams.AllowAutoMark
                                    preload
                                    transaction
                                    modules
                                    cancellationToken

                            let! sourceTriggers = buildSchemaTriggers transaction.System None cancellationToken
                            let triggers = resolveTriggers layout true sourceTriggers
                            let triggerScripts = prepareTriggers jsEngine true triggers cancellationToken
                            let mergedTriggers = mergeTriggers layout triggers

                            do!
                                checkBrokenTriggers
                                    logger
                                    cacheParams.AllowAutoMark
                                    preload
                                    transaction
                                    triggerScripts
                                    cancellationToken

                            let generatedViews =
                                generateUserViews jsEngine layout mergedTriggers true sourceViews cancellationToken
                                |> upgradeSystemAdminViews

                            let sourceViews = generatedUserViewsSource sourceViews generatedViews
                            let! userViewsUpdate = updateUserViews transaction.System sourceViews cancellationToken

                            let! sourceAttrs = buildSchemaAttributes transaction.System None cancellationToken
                            let parsedAttrs = parseAttributes true sourceAttrs

                            let defaultAttrs =
                                resolveAttributes layout (generatedViews.Find >> Option.isSome) true parsedAttrs

                            let mergedAttrs = mergeDefaultAttributes layout defaultAttrs

                            do!
                                checkBrokenAttributes
                                    logger
                                    cacheParams.AllowAutoMark
                                    preload
                                    transaction
                                    defaultAttrs
                                    cancellationToken

                            let userViews = resolveUserViews layout mergedAttrs true generatedViews pgFunctions

                            let jsEngine = jsEngines.GetValue runtime

                            let! sourceActions = buildSchemaActions transaction.System None cancellationToken
                            let actions = resolveActions layout true sourceActions
                            let preparedActions = prepareActions jsEngine true actions cancellationToken

                            do!
                                checkBrokenActions
                                    logger
                                    cacheParams.AllowAutoMark
                                    preload
                                    transaction
                                    preparedActions
                                    cancellationToken

                            let! sourcePermissions = buildSchemaPermissions transaction.System None cancellationToken

                            let permissions =
                                resolvePermissions layout (generatedViews.Find >> Option.isSome) true sourcePermissions

                            do!
                                checkBrokenPermissions
                                    logger
                                    cacheParams.AllowAutoMark
                                    preload
                                    transaction
                                    permissions
                                    cancellationToken

                            do! deleteDeferredFromUpdate layout transaction userViewsUpdate cancellationToken

                            let! currentVersion =
                                ensureAndGetVersion
                                    transaction
                                    (isChanged || not (updateResultIsEmpty userViewsUpdate))
                                    cancellationToken

                            // To dry-run user views we need to stop the transaction.
                            let! _ = transaction.Commit(cancellationToken)

                            return
                                (currentVersion,
                                 jsEngines,
                                 mergedAttrs,
                                 triggers,
                                 mergedTriggers,
                                 permissions,
                                 actions,
                                 sourceViews,
                                 userViews)
                        with ex ->
                            do! transaction.Rollback()
                            return reraise' ex
                    }

                let! prefetchedViews =
                    dryRunUserViews
                        transaction.Connection.Query
                        layout
                        mergedTriggers
                        true
                        None
                        userViews
                        cancellationToken

                let! (transaction, newCurrentVersion) =
                    continueAndGetCurrentVersion transaction.Connection cancellationToken

                if newCurrentVersion <> Some currentVersion then
                    let! sourceLayout = buildFullSchemaLayout transaction.System preload cancellationToken
                    let layout = resolveLayout false sourceLayout
                    let! userMeta = buildUserDatabaseMeta transaction preload cancellationToken
                    return! finishColdRebuild transaction layout userMeta false cancellationToken
                else
                    try
                        do!
                            checkBrokenUserViews
                                logger
                                cacheParams.AllowAutoMark
                                preload
                                transaction
                                prefetchedViews
                                cancellationToken

                        let! _ = transaction.Commit(cancellationToken)

                        let systemViews = filterSystemViews sourceViews
                        let domains = buildLayoutDomains layout

                        let state =
                            { Layout = layout
                              Permissions = permissions
                              DefaultAttrs = mergedAttrs
                              JSEngine = jsEngine
                              Actions = actions
                              ActionScripts =
                                RuntimeLocal(fun runtime ->
                                    prepareActions (jsEngine.GetValue runtime) false actions cancellationToken)
                              Triggers = mergedTriggers
                              TriggerScripts =
                                RuntimeLocal(fun runtime ->
                                    prepareTriggers (jsEngine.GetValue runtime) false triggers cancellationToken)
                              UserViews = prefetchedViews
                              Domains = domains
                              SystemViews = systemViews
                              UserMeta = userMeta
                              PgFunctions = pgFunctions }

                        return
                            { Version = currentVersion
                              Context = state }
                    with ex ->
                        do! transaction.Rollback()
                        return reraise' ex
            finally
                jsRuntimes.Return runtime
        }

    let rec getMigrationLock (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) : Task<bool> =
        task {
            // Try to get a lock. If we fail, wait till someone else releases it and then _restart the transaction and try again_.
            // This is because otherwise transaction gets to see older state of the database.
            let! ret =
                task {
                    try
                        return!
                            transaction.Connection.Query.ExecuteValueQuery
                                "SELECT pg_try_advisory_xact_lock(@0)"
                                migrationLockParams
                                cancellationToken
                    with ex ->
                        do! transaction.Rollback()
                        return reraise' ex
                }

            match ret with
            | None -> return failwith "Impossible"
            | Some(_, _, SQL.VBool true) -> return true
            | _ ->
                try
                    let! _ =
                        transaction.Connection.Query.ExecuteNonQuery
                            "SELECT pg_advisory_xact_lock(@0)"
                            migrationLockParams
                            cancellationToken

                    ()
                with ex ->
                    do! transaction.Rollback()
                    reraise' ex

                do! transaction.Rollback()
                return false
        }

    let coldRebuildFromDatabase
        (transaction: DatabaseTransaction)
        (cancellationToken: CancellationToken)
        : Task<CachedState option> =
        task {
            logger.LogInformation("Starting cold rebuild")

            match! getMigrationLock transaction cancellationToken with
            | false -> return None
            | true ->
                let! (userMeta, layout, isChanged) =
                    task {
                        try
                            let! (isChanged, layout, userMeta) =
                                initialMigratePreload
                                    logger
                                    cacheParams.AllowAutoMark
                                    cacheParams.MainFieldSearchIndexes
                                    preload
                                    transaction
                                    cancellationToken

                            do! ensureDatabaseVersion transaction cancellationToken
                            return (userMeta, layout, isChanged)
                        with ex ->
                            do! transaction.Rollback()
                            return reraise' ex
                    }

                let! ret = finishColdRebuild transaction layout userMeta isChanged cancellationToken
                return Some ret
        }

    // Called when state update by another instance is detected. More lightweight than full `coldRebuildFromDatabase`.
    let rec rebuildFromDatabase
        (transaction: DatabaseTransaction)
        (currentVersion: int)
        (cancellationToken: CancellationToken)
        : Task<CachedState option> =
        task {
            let! (layout, mergedAttrs, triggers, mergedTriggers, sourceUvs, userViews) =
                task {
                    try
                        let! sourceLayout = buildFullSchemaLayout transaction.System preload cancellationToken
                        let layout = resolveLayout false sourceLayout


                        let! sourceTriggers = buildSchemaTriggers transaction.System None cancellationToken
                        let triggers = resolveTriggers layout false sourceTriggers
                        let mergedTriggers = mergeTriggers layout triggers

                        let! sourceUvs = buildSchemaUserViews transaction.System None cancellationToken

                        let! sourceAttrs = buildSchemaAttributes transaction.System None cancellationToken
                        let parsedAttrs = parseAttributes false sourceAttrs

                        let defaultAttrs =
                            resolveAttributes layout (sourceUvs.Find >> Option.isSome) false parsedAttrs

                        let mergedAttrs = mergeDefaultAttributes layout defaultAttrs

                        let! pgFunctions = loadPgFunctions transaction cancellationToken

                        let userViews =
                            resolveUserViews layout mergedAttrs false (passthruGeneratedUserViews sourceUvs) pgFunctions

                        // To dry-run user views we need to stop the transaction.
                        let! _ = transaction.Rollback()
                        // `forceAllowBroken` is set to `true` to overcome potential race condition between this call and `forceAllowBroken` update during migration.
                        return (layout, mergedAttrs, triggers, mergedTriggers, sourceUvs, userViews)
                    with ex ->
                        do! transaction.Rollback()
                        return reraise' ex
                }

            let! prefetchedViews =
                dryRunUserViews transaction.Connection.Query layout mergedTriggers true None userViews cancellationToken

            let! (transaction, newCurrentVersion) =
                continueAndGetCurrentVersion transaction.Connection cancellationToken

            if newCurrentVersion <> Some currentVersion then
                match newCurrentVersion with
                | None -> return! coldRebuildFromDatabase transaction cancellationToken
                | Some ver -> return! rebuildFromDatabase transaction ver cancellationToken
            else
                try
                    do!
                        checkBrokenUserViews
                            logger
                            cacheParams.AllowAutoMark
                            preload
                            transaction
                            prefetchedViews
                            cancellationToken

                    let! sourceModules = buildSchemaModules transaction.System None cancellationToken
                    let! sourceActions = buildSchemaActions transaction.System None cancellationToken
                    let! sourcePermissions = buildSchemaPermissions transaction.System None cancellationToken
                    let! userMeta = buildUserDatabaseMeta transaction preload cancellationToken
                    let! pgFunctions = loadPgFunctions transaction cancellationToken

                    let! _ = transaction.Commit cancellationToken

                    let actions = resolveActions layout false sourceActions

                    let modules = resolveModules layout sourceModules false
                    let jsEngines = makeJSEngines (moduleFiles modules)

                    let actionScripts =
                        RuntimeLocal(fun runtime ->
                            prepareActions (jsEngines.GetValue runtime) false actions cancellationToken)

                    let triggerScripts =
                        RuntimeLocal(fun runtime ->
                            prepareTriggers (jsEngines.GetValue runtime) false triggers cancellationToken)

                    do
                        let myIsolate = jsRuntimes.Get()

                        try
                            ignore <| actionScripts.GetValue myIsolate
                            ignore <| triggerScripts.GetValue myIsolate
                            ()
                        finally
                            jsRuntimes.Return myIsolate

                    let permissions =
                        resolvePermissions
                            layout
                            (prefetchedViews.Find >> Option.bind Result.getOption >> Option.isSome)
                            false
                            sourcePermissions

                    // Another instance has already rebuilt them, so just load them from the database.
                    let systemViews = filterSystemViews sourceUvs
                    let domains = buildLayoutDomains layout

                    let newState =
                        { Layout = layout
                          Permissions = permissions
                          DefaultAttrs = mergedAttrs
                          JSEngine = jsEngines
                          Actions = actions
                          ActionScripts = actionScripts
                          Triggers = mergedTriggers
                          TriggerScripts = triggerScripts
                          UserViews = prefetchedViews
                          Domains = domains
                          SystemViews = systemViews
                          UserMeta = userMeta
                          PgFunctions = pgFunctions }

                    return
                        Some
                            { Version = currentVersion
                              Context = newState }
                with ex ->
                    do! transaction.Rollback()
                    return reraise' ex
        }

    let mutable cachedState: CachedState option = None
    // Stopwatch timestamp taken right before `cachedState` was last confirmed to be current.
    let mutable lastVersionCheck = 0L

    let replaceState (recreated: bool) (newState: CachedState) =
        clearCaches ()
        cachedState <- Some newState
        realtime.Migrate(newState.Version, force = recreated)

    let openConnection (cancellationToken: CancellationToken) : Task<DatabaseConnection> =
        task {
            let connection =
                new DatabaseConnection(cacheParams.LoggerFactory, cacheParams.ConnectionString)

            do! connection.OpenAsync cancellationToken
            return connection
        }

    // Signatures committed before this check existed stay valid, only new ones are rejected.
    let checkFunctionSignatures (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) : Task =
        task {
            let! invalid = invalidFunctionSignatures transaction cancellationToken

            if not (Set.isEmpty invalid) then
                use! connection = openConnection cancellationToken
                let! committed = DatabaseTransaction.Begin(connection)
                use _ = committed
                let! known = invalidFunctionSignatures committed cancellationToken

                for struct (schema, name, signature) in Set.difference invalid known do
                    let msg =
                        sprintf
                            "Invalid signature of registered function %s.%s: %s. Only list types of input arguments, like (int, text)"
                            schema
                            name
                            signature

                    raise <| ContextException(GEMigration msg)
        }

    // Used to detect simultaneous migrations.
    let cachedStateLock = new SemaphoreSlim 1

    // Run a function that atomically updates database state and release a connection.
    let updateStateAndRelease
        (transaction: DatabaseTransaction)
        (cancellationToken: CancellationToken)
        (next: unit -> Task)
        : Task<bool> =
        task {
            use _ = transaction
            use _ = transaction.Connection
            let! success = cachedStateLock.WaitAsync(0)

            if not success then
                do! cachedStateLock.WaitAsync(cancellationToken)
                ignore <| cachedStateLock.Release()
                return false
            else
                try
                    do! next ()
                    return true
                finally
                    ignore <| cachedStateLock.Release()
        }

    let rec getCachedState (cancellationToken: CancellationToken) : Task<DatabaseConnection * CachedState> =
        task {
            let checkedAt = Stopwatch.GetTimestamp()
            let! (transaction, ret) = openAndGetCurrentVersion cancellationToken

            match (cachedState, ret) with
            | (None, Some ver) ->
                let! _ =
                    updateStateAndRelease transaction cancellationToken
                    <| fun () ->
                        task {
                            let! databaseVersion = getDatabaseVersion transaction cancellationToken

                            // A warm start skips migrations unless the registry needs repair under the migration lock.
                            let! needsMigration =
                                if databaseVersion = Some currentDatabaseVersion then
                                    hasMissingUserFunctions logger transaction cancellationToken
                                else
                                    Task.FromResult true

                            if not needsMigration then
                                match! rebuildFromDatabase transaction ver cancellationToken with
                                | None -> ()
                                | Some newState -> replaceState false newState
                            else
                                match! coldRebuildFromDatabase transaction cancellationToken with
                                | None -> ()
                                | Some newState -> replaceState false newState
                        }

                return! getCachedState cancellationToken
            | (Some oldState, Some ver) ->
                if oldState.Version <> ver then
                    let! _ =
                        updateStateAndRelease transaction cancellationToken
                        <| fun () ->
                            task {
                                transaction.Connection.Connection.UnprepareAll()

                                match! rebuildFromDatabase transaction ver cancellationToken with
                                | None -> ()
                                | Some newState -> replaceState false newState
                            }

                    return! getCachedState cancellationToken
                else
                    lastVersionCheck <- checkedAt
                    // Another store of the same database can have left the shared feed on a different version.
                    realtime.Migrate(ver)
                    do! (transaction :> IAsyncDisposable).DisposeAsync()
                    return (transaction.Connection, oldState)
            | (_, None)
            | (None, _) ->
                let! _ =
                    updateStateAndRelease transaction cancellationToken
                    <| fun () ->
                        task {
                            transaction.Connection.Connection.UnprepareAll()

                            match! coldRebuildFromDatabase transaction cancellationToken with
                            | None -> ()
                            | Some newState -> replaceState true newState
                        }

                return! getCachedState cancellationToken
        }

    let readTransactionInfo (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) =
        task {
            let! systemInfo =
                transaction.Connection.Query.ExecuteRowValuesQuery
                    "SELECT transaction_timestamp(), txid_current()"
                    Map.empty
                    cancellationToken

            match systemInfo with
            | Some [| (tsName, tsTyp, SQL.VDateTime ts); (idName, idTyp, SQL.VBigInt txid) |] ->
                return (transaction, ts, int txid)
            | _ -> return failwith "Impossible"
        }

    // Also runs the first statement of the transaction, which takes its snapshot.
    let openStateTransaction (cancellationToken: CancellationToken) =
        task {
            match cachedState with
            | Some oldState when Stopwatch.GetElapsedTime lastVersionCheck < cacheParams.VersionCheckInterval ->
                let! (transaction, transactionTime, transactionId) =
                    openAndCheckTransaction
                        cacheParams.LoggerFactory
                        cacheParams.ConnectionString
                        IsolationLevel.Serializable
                        cancellationToken
                        (fun transaction -> readTransactionInfo transaction cancellationToken)

                return (oldState, transaction, transactionTime, transactionId)
            | _ ->
                let! (connection, oldState) = getCachedState cancellationToken
                let! transaction = DatabaseTransaction.Begin(connection)

                try
                    let! (_, transactionTime, transactionId) = readTransactionInfo transaction cancellationToken
                    return (oldState, transaction, transactionTime, transactionId)
                with e ->
                    do! (transaction :> IAsyncDisposable).DisposeAsync()
                    do! (connection :> IAsyncDisposable).DisposeAsync()
                    return reraise' e
        }

    member this.LoggerFactory = cacheParams.LoggerFactory
    member this.Preload = preload
    member this.EventLogger = cacheParams.EventLogger
    member this.ConnectionString = cacheParams.ConnectionString

    member this.JSRuntimeParams
        with get () = jsRuntimeParams
        and set v =
            if v <> jsRuntimeParams then
                jsRuntimeParams <- v

    member this.GetCache(initialCancellationToken: CancellationToken) =
        task {
            // Pin revisions before the first statement takes the serializable snapshot.
            // A later commit must remain visible to the next subscription refresh.
            let realtimeCheckpoint = realtime.Checkpoint

            // We get the cached state in a separate transaction to minimize locking, and trust it for
            // `VersionCheckInterval`. A migration committed by another replica is therefore noticed by requests
            // that start at most this much later; until then they can fail on a changed layout and still use the
            // old permissions. With a zero interval only the gap between the check and `BEGIN` remains.
            let! (oldState, transaction, transactionTime, transactionId) =
                OzmaDB.Metrics.measureStageTask "state" (fun () -> openStateTransaction initialCancellationToken)

            try
                let mutable isDisposed = false

                let runtime = lazy (jsRuntimes.Get())

                let mutable forceAllowBroken = false

                let mutable scheduledBeforeCommit =
                    OrderedMap.empty: OrderedMap<string, Layout -> Task<Result<unit, GenericErrorInfo>>>

                let runCommitCallbacks layout =
                    task {
                        for cb in OrderedMap.values scheduledBeforeCommit do
                            match! cb layout with
                            | Ok() -> ()
                            | Error e -> raise <| ContextException(e)
                    }

                let mutable cancellationToken = initialCancellationToken
                let mutable commitCancellationToken = initialCancellationToken
                let mutable hasExternalEffects = false
                let pendingEvents = System.Collections.Generic.List<EventEntry>()

                let flushEvents () =
                    for event in pendingEvents do
                        cacheParams.EventLogger.WriteEvent(cacheParams.ConnectionString, event)

                    pendingEvents.Clear()

                // `oldState` may be stale, and DDL must not be planned from it then. `FOR UPDATE` also raises a
                // serialization error if the version was changed after our snapshot; either way the whole request
                // is retried with the new state.
                let checkStateIsCurrent () =
                    task {
                        lastVersionCheck <- 0L

                        match!
                            transaction.Connection.Query.ExecuteValueQuery
                                "SELECT value FROM public.state WHERE name = @0 FOR UPDATE"
                                (Map.singleton 0 (SQL.VString versionField))
                                cancellationToken
                        with
                        | Some(_, _, SQL.VString version) when version = string oldState.Version -> ()
                        | _ -> raise <| ConcurrentUpdateException("Database was migrated by another instance")
                    }

                let acquireMigrationLock () =
                    task {
                        match!
                            transaction.Connection.Query.ExecuteValueQuery
                                "SELECT pg_try_advisory_xact_lock(@0)"
                                migrationLockParams
                                cancellationToken
                        with
                        | None -> failwith "Impossible"
                        | Some(lockName, lockRet, SQL.VBool true) -> ()
                        | _ -> raise <| ContextException(GEMigrationConflict)

                        do! checkStateIsCurrent ()
                    }

                let validateMigration (mode: MigrationMode) : Task<ValidatedMigration> =
                    task {
                        // The commit path behaves exactly as before; a dry run resolves with broken objects
                        // allowed to collect all of them, and never marks them.
                        let (allowBroken, markBroken) =
                            match mode with
                            | MMCommit -> (forceAllowBroken, forceAllowBroken)
                            | MMDryRun _ -> (true, false)

                        let executeDDL =
                            match mode with
                            | MMCommit
                            | MMDryRun DRFull -> true
                            | MMDryRun DRPlan -> false

                        let runViews =
                            match mode with
                            | MMCommit -> not forceAllowBroken
                            | MMDryRun DRFull -> true
                            | MMDryRun DRPlan -> false

                        // A forced commit runs the views after committing and marks the failed ones as broken.
                        let allowBrokenViews = mode = MMDryRun DRFull && forceAllowBroken

                        match mode with
                        | MMCommit -> logger.LogInformation("Starting migration")
                        | MMDryRun _ -> logger.LogInformation("Starting migration dry run")

                        if mode = MMDryRun DRFull then
                            let! _ =
                                transaction.Connection.Query.ExecuteNonQuery
                                    "SET LOCAL lock_timeout = '2s'"
                                    Map.empty
                                    cancellationToken

                            // Bounds every statement of the dry run, as it holds the locks until the request ends.
                            let! _ =
                                transaction.Connection.Query.ExecuteNonQuery
                                    "SET LOCAL statement_timeout = '30s'"
                                    Map.empty
                                    cancellationToken

                            ()

                        // Careful here not to evaluate user views before we do migration.

                        let! sourceLayout = buildSchemaLayout transaction.System None cancellationToken
                        let sourceLayout = applyHiddenLayoutData sourceLayout (preloadLayout preload)

                        if not <| preloadLayoutIsUnchanged sourceLayout preload then
                            raise <| ContextException(GEMigration("Cannot modify preloaded layout"))

                        let layout =
                            try
                                let layout = resolveLayout allowBroken sourceLayout
                                checkSaveRestoredArrays layout
                                layout
                            with :? ResolveLayoutException as e when e.IsUserException ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve layout: " + fullUserMessage e), e)

                        if markBroken then
                            do! checkBrokenLayout logger true preload transaction layout cancellationToken

                        do! checkFunctionSignatures transaction cancellationToken

                        let! userDefinedDDL =
                            task {
                                try
                                    return! loadUserDefinedDDL transaction cancellationToken
                                with e ->
                                    return
                                        raise
                                        <| ContextException(
                                            GEMigration(
                                                "Failed to load user-defined DDL registry: " + fullUserMessage e
                                            ),
                                            e
                                        )
                            }

                        // Apply user-defined DDL prelude before migration so dependent schema operations can succeed.
                        // It may itself depend on the migration, so failures only matter after it.
                        if executeDDL then
                            try
                                do! tryApplyUserDefinedDDL logger transaction userDefinedDDL cancellationToken
                            with e ->
                                raise
                                <| ContextException(
                                    GEMigration(
                                        "Failed to apply user-defined DDL (pre-migration): " + fullUserMessage e
                                    ),
                                    e
                                )

                        let! sourceTriggers = buildSchemaTriggers transaction.System None cancellationToken

                        if not <| preloadTriggersAreUnchanged sourceTriggers preload then
                            raise <| ContextException(GEMigration("Cannot modify preloaded triggers"))

                        let triggers =
                            try
                                resolveTriggers layout allowBroken sourceTriggers
                            with :? ResolveTriggersException as e ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve triggers: " + fullUserMessage e), e)

                        let mergedTriggers = mergeTriggers layout triggers
                        let userLayout = filterUserLayout layout

                        let timeTriggers = prepareTimeTriggers layout triggers mergedTriggers

                        // Actually migrate.
                        let (newAssertions, wantedLayoutMeta) =
                            buildUserLayoutMeta cacheParams.MainFieldSearchIndexes layout userLayout timeTriggers

                        let protectedFunctions = getProtectedUserFunctions userDefinedDDL

                        let migration =
                            planDatabaseMigration oldState.Context.UserMeta wantedLayoutMeta
                            |> protectUserFunctions protectedFunctions

                        if executeDDL then
                            try
                                do!
                                    migrateUserDatabase
                                        transaction.Connection.Query
                                        timeTriggers
                                        migration
                                        false
                                        cancellationToken
                            with :? QueryExecutionException as e ->
                                raise
                                <| ContextException(
                                    GEMigration("Failed to update the database: " + fullUserMessage e),
                                    e
                                )

                            // Re-apply user-defined registry after migration to keep DDL in sync.
                            try
                                do! applyUserDefinedDDL transaction userDefinedDDL cancellationToken
                            with e ->
                                raise
                                <| ContextException(
                                    GEMigration(
                                        "Failed to apply user-defined DDL (post-migration): " + fullUserMessage e
                                    ),
                                    e
                                )

                            try
                                do! checkFunctionsCreated transaction cancellationToken
                            with e ->
                                raise <| ContextException(GEMigration(fullUserMessage e), e)

                        let oldAssertions =
                            buildAssertions oldState.Context.Layout (filterUserLayout oldState.Context.Layout)

                        let addedAssertions = differenceLayoutAssertions newAssertions oldAssertions

                        // Assertions query the migrated tables, so they can only be checked after DDL.
                        if executeDDL then
                            try
                                do!
                                    checkAssertions
                                        transaction.Connection.Query
                                        layout
                                        addedAssertions
                                        cancellationToken
                            with :? LayoutIntegrityException as e ->
                                raise <| ContextException(GEMigration(fullUserMessage e), e)

                        let! sourceModules = buildSchemaModules transaction.System None cancellationToken

                        if not <| preloadModulesAreUnchanged sourceModules preload then
                            raise <| ContextException(GEMigration("Cannot modify preloaded modules"))

                        let modules =
                            try
                                resolveModules layout sourceModules false
                            with :? ResolveModulesException as e ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve modules: " + fullUserMessage e), e)

                        let jsEngines = makeJSEngines (moduleFiles modules)

                        let jsEngine =
                            try
                                jsEngines.GetValue runtime.Value
                            with :? JavaScriptRuntimeException as e ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve modules: " + fullUserMessage e), e)

                        let! sourceActions = buildSchemaActions transaction.System None cancellationToken

                        if not <| preloadActionsAreUnchanged sourceActions preload then
                            raise <| ContextException(GEMigration("Cannot modify preloaded actions"))

                        let actions =
                            try
                                resolveActions layout allowBroken sourceActions
                            with :? ResolveActionsException as e ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve actions: " + fullUserMessage e), e)

                        let preparedActions =
                            try
                                prepareActions jsEngine allowBroken actions cancellationToken
                            with :? ActionRunException as e ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve actions: " + fullUserMessage e), e)

                        if markBroken then
                            do! checkBrokenActions logger true preload transaction preparedActions cancellationToken

                        let preparedTriggers =
                            try
                                prepareTriggers jsEngine allowBroken triggers cancellationToken
                            with :? TriggerRunException as e ->
                                raise
                                <| ContextException(GEMigration("Failed to resolve triggers: " + fullUserMessage e), e)

                        if markBroken then
                            do! checkBrokenTriggers logger true preload transaction preparedTriggers cancellationToken

                        let! sourceUserViews = buildSchemaUserViews transaction.System None cancellationToken

                        if filterSystemViews sourceUserViews <> oldState.Context.SystemViews then
                            raise <| ContextException(GEMigration("Cannot modify preloaded user views"))

                        logger.LogInformation("Updating generated user views")

                        let generatedUserViews =
                            try
                                generateUserViews
                                    jsEngine
                                    layout
                                    mergedTriggers
                                    allowBroken
                                    sourceUserViews
                                    cancellationToken
                                |> upgradeSystemAdminViews
                            with :? UserViewGenerateException as e ->
                                raise
                                <| ContextException(
                                    GEMigration("Failed to generate user views: " + fullUserMessage e),
                                    e
                                )

                        let! userViewsUpdate =
                            updateUserViews
                                transaction.System
                                (generatedUserViewsSource sourceUserViews generatedUserViews)
                                cancellationToken

                        do! deleteDeferredFromUpdate layout transaction userViewsUpdate cancellationToken

                        let! sourceAttrs = buildSchemaAttributes transaction.System None cancellationToken

                        if not <| preloadAttributesAreUnchanged sourceAttrs preload then
                            raise
                            <| ContextException(GEMigration("Cannot modify preloaded default attributes"))

                        let parsedAttrs =
                            try
                                parseAttributes allowBroken sourceAttrs
                            with :? ParseAttributesException as e ->
                                raise
                                <| ContextException(
                                    GEMigration("Failed to resolve default attributes: " + fullUserMessage e),
                                    e
                                )

                        let defaultAttrs =
                            try
                                resolveAttributes
                                    layout
                                    (generatedUserViews.Find >> Option.isSome)
                                    allowBroken
                                    parsedAttrs
                            with :? ResolveAttributesException as e ->
                                raise
                                <| ContextException(
                                    GEMigration("Failed to resolve default attributes: " + fullUserMessage e),
                                    e
                                )

                        let mergedAttrs = mergeDefaultAttributes layout defaultAttrs

                        if markBroken then
                            do! checkBrokenAttributes logger true preload transaction defaultAttrs cancellationToken

                        let! pgFunctions = loadPgFunctions transaction cancellationToken

                        let userViews =
                            try
                                resolveUserViews layout mergedAttrs allowBroken generatedUserViews pgFunctions
                            with :? UserViewResolveException as e ->
                                raise
                                <| ContextException(
                                    GEMigration("Failed to resolve user views: " + fullUserMessage e),
                                    e
                                )

                        let! sourcePermissions = buildSchemaPermissions transaction.System None cancellationToken

                        if not <| preloadPermissionsAreUnchanged sourcePermissions preload then
                            raise <| ContextException(GEMigration("Cannot modify preloaded permissions"))

                        // Generated views come and go with the layout, so denies for them can stay unused.
                        let canDenyUserView (ref: ResolvedUserViewRef) =
                            match Map.tryFind ref.Schema sourceUserViews.Schemas with
                            | Some { GeneratorScript = Some _ } -> true
                            | _ -> Option.isSome (sourceUserViews.Find ref)

                        let permissions =
                            try
                                if not forceAllowBroken then
                                    checkDeniedUserViews canDenyUserView sourcePermissions

                                resolvePermissions
                                    layout
                                    (userViews.Find >> Option.bind Result.getOption >> Option.isSome)
                                    allowBroken
                                    sourcePermissions
                            with :? ResolvePermissionsException as e ->
                                raise
                                <| ContextException(
                                    GEMigration("Failed to resolve permissions: " + fullUserMessage e),
                                    e
                                )

                        if markBroken then
                            do! checkBrokenPermissions logger true preload transaction permissions cancellationToken

                        let! checkedPrefetchedUserViews =
                            task {
                                if not runViews then
                                    return emptyPrefetchedUserViews
                                else if allowBrokenViews then
                                    return!
                                        dryRunUserViewsInTransaction
                                            transaction.Connection.Query
                                            layout
                                            mergedTriggers
                                            userViews
                                            cancellationToken
                                else
                                    try
                                        return!
                                            dryRunUserViews
                                                transaction.Connection.Query
                                                layout
                                                mergedTriggers
                                                false
                                                (Some false)
                                                userViews
                                                cancellationToken
                                    with :? UserViewDryRunException as e ->
                                        return
                                            raise
                                            <| ContextException(
                                                GEMigration("Failed to resolve user views: " + fullUserMessage e),
                                                e
                                            )
                            }

                        let brokenObjects =
                            match mode with
                            | MMCommit -> []
                            | MMDryRun _ ->
                                let brokenViews =
                                    if allowBrokenViews then
                                        brokenUserViews checkedPrefetchedUserViews.Schemas (fun schema ->
                                            schema.UserViews)
                                    else
                                        brokenUserViews userViews.Schemas (fun schema -> schema.UserViews)

                                collectBrokenObjects
                                    preload
                                    layout
                                    preparedActions
                                    preparedTriggers
                                    defaultAttrs
                                    brokenViews
                                    permissions

                        return
                            ({ Layout = layout
                               Migration = migration
                               UserDefinedDDL = userDefinedDDL
                               PgFunctions = pgFunctions
                               JSEngines = jsEngines
                               Actions = actions
                               Triggers = triggers
                               MergedTriggers = mergedTriggers
                               SourceUserViews = sourceUserViews
                               MergedAttrs = mergedAttrs
                               UserViews = userViews
                               Permissions = permissions
                               CheckedPrefetchedUserViews = checkedPrefetchedUserViews
                               BrokenObjects = brokenObjects }
                            : ValidatedMigration)
                    }

                let migrate () =
                    task {
                        let! localSuccess = cachedStateLock.WaitAsync(0)

                        if not localSuccess then
                            raise <| ContextException(GEMigrationConflict)

                        try
                            do! acquireMigrationLock ()
                            let! validated = validateMigration MMCommit
                            let layout = validated.Layout
                            let migration = validated.Migration
                            // Actual user metadata after migration and user-defined DDL execution; no DDL runs later.
                            let! wantedUserMeta = buildUserDatabaseMeta transaction preload cancellationToken
                            let jsEngines = validated.JSEngines
                            let actions = validated.Actions
                            let triggers = validated.Triggers
                            let mergedTriggers = validated.MergedTriggers
                            let sourceUserViews = validated.SourceUserViews
                            let mergedAttrs = validated.MergedAttrs
                            let userViews = validated.UserViews
                            let permissions = validated.Permissions
                            let checkedPrefetchedUserViews = validated.CheckedPrefetchedUserViews

                            do! runCommitCallbacks layout

                            // We update state now and check user views _after_ that.
                            // At this point we are sure there is a valid versionEntry because GetCache should have been called.
                            let! newVersion = ensureAndGetVersion transaction true cancellationToken

                            let! _ =
                                transaction.System.State
                                    .AsQueryable()
                                    .Where(fun x -> x.Name = versionField)
                                    .ExecuteUpdateAsync(
                                        (fun setters ->
                                            ignore <| setters.SetProperty((fun x -> x.Value), string newVersion)),
                                        cancellationToken
                                    )

                            try
                                let! _ = transaction.Commit(cancellationToken)
                                ()
                            with :? DbUpdateException as e ->
                                raise <| ContextException(GEMigration(fullUserMessage e), e)

                            let! prefetchedUserViews =
                                task {
                                    if forceAllowBroken then
                                        let! prefetchedViews =
                                            dryRunUserViews
                                                transaction.Connection.Query
                                                layout
                                                mergedTriggers
                                                true
                                                None
                                                userViews
                                                cancellationToken

                                        let! (transaction, newVersion) =
                                            continueAndGetCurrentVersion transaction.Connection cancellationToken
                                        // In the rare event we have a race condition, don't mark user views as broken -- something might have changed.
                                        // They will be marked later by some other instance.
                                        if newVersion = Some oldState.Version then
                                            do!
                                                checkBrokenUserViews
                                                    logger
                                                    true
                                                    preload
                                                    transaction
                                                    prefetchedViews
                                                    cancellationToken

                                        return prefetchedViews
                                    else
                                        let! uncheckedViews =
                                            dryRunUserViews
                                                transaction.Connection.Query
                                                layout
                                                mergedTriggers
                                                false
                                                (Some true)
                                                userViews
                                                cancellationToken

                                        return mergePrefetchedUserViews checkedPrefetchedUserViews uncheckedViews
                                }

                            let domains = buildLayoutDomains layout

                            let newState =
                                { Layout = layout
                                  Permissions = permissions
                                  DefaultAttrs = mergedAttrs
                                  JSEngine = jsEngines
                                  Actions = actions
                                  ActionScripts =
                                    RuntimeLocal(fun runtime ->
                                        prepareActions (jsEngines.GetValue runtime) false actions cancellationToken)
                                  Triggers = mergedTriggers
                                  TriggerScripts =
                                    RuntimeLocal(fun runtime ->
                                        prepareTriggers (jsEngines.GetValue runtime) false triggers cancellationToken)
                                  UserViews = prefetchedUserViews
                                  Domains = domains
                                  SystemViews = filterSystemViews sourceUserViews
                                  UserMeta = wantedUserMeta
                                  PgFunctions = validated.PgFunctions }

                            if not <| Array.isEmpty migration then
                                // There is no way to force-clear prepared statements for all connections in the pool, so we clear the pool itself instead.
                                NpgsqlConnection.ClearPool(transaction.Connection.Connection)

                            replaceState
                                false
                                { Version = newVersion
                                  Context = newState }
                        finally
                            ignore <| cachedStateLock.Release()
                    }

                let resolveAnonymousView (isPrivileged: bool) (homeSchema: SchemaName option) (query: string) =
                    task {
                        let findExistingView =
                            oldState.Context.UserViews.Find
                            >> Option.map (Result.map (fun pref -> pref.UserView))

                        let uv =
                            resolveAnonymousUserView
                                oldState.Context.Layout
                                isPrivileged
                                oldState.Context.DefaultAttrs
                                findExistingView
                                oldState.Context.PgFunctions
                                homeSchema
                                query

                        return!
                            dryRunAnonymousUserView
                                transaction.Connection.Query
                                oldState.Context.Layout
                                oldState.Context.Triggers
                                uv
                                cancellationToken
                    }

                let getAnonymousView (isPrivileged: bool) (query: string) : Task<PrefetchedUserView> =
                    task {
                        let createNew query =
                            task {
                                let! uv = resolveAnonymousView isPrivileged None query
                                let ret = { UserView = uv; Query = query }
                                return ret
                            }

                        let isMiss = ref false

                        let createCached query =
                            isMiss.Value <- true
                            createNew query

                        let! ret = anonymousViewsIndex.GetItem(query, ItemCreator(createCached))

                        if isMiss.Value then
                            OzmaDB.Metrics.anonymousViewCacheMiss ()
                        else
                            OzmaDB.Metrics.anonymousViewCacheHit ()

                        if not isPrivileged && ret.UserView.UserView.Resolved.Privileged then
                            // Throws the exception with a proper explanation.
                            let! unprivileged = createNew query
                            return unprivileged.UserView
                        else
                            return ret.UserView
                    }

                let getAnonymousCommand (isPrivileged: bool) (query: string) : Task<CompiledCommandExpr> =
                    task {
                        let createNew query =
                            task {
                                let resolved = resolveCommand oldState.Context.Layout isPrivileged query
                                let compiled = compileCommandExpr oldState.Context.Layout resolved

                                let ret =
                                    { Command = compiled
                                      Privileged = resolved.Privileged
                                      Query = query }

                                return ret
                            }

                        let! ret = anonymousCommandsIndex.GetItem(query, ItemCreator(createNew))

                        if not isPrivileged && ret.Privileged then
                            // Throws the exception with a proper explanation.
                            let! unprivileged = createNew query
                            return unprivileged.Command
                        else
                            return ret.Command
                    }


                let changes =
                    OzmaDB.Operations.Changes.ChangeSet(fun root -> realtime.Watched(oldState.Version, root))

                let mutable needMigration = false

                // Rollback of the request transaction undoes everything done here, including the advisory lock.
                let validateMigrationDryRun (mode: DryRunMode) : Task<MigrationValidation> =
                    task {
                        let failed (e: exn) =
                            { Ok = false
                              Errors = [ migrationErrorItem e ]
                              Ddl = []
                              BrokenObjects = []
                              PermissionChanges = None }

                        let checkCommitCallbacks layout =
                            task {
                                try
                                    do! runCommitCallbacks layout
                                    return []
                                with :? ContextException as e ->
                                    return [ migrationErrorItem e ]
                            }

                        let brokenObjectError (broken: BrokenObject) =
                            let problem =
                                if forceAllowBroken then
                                    "is broken and cannot be marked as such"
                                else
                                    "is broken"

                            { Message = sprintf "%s %s: %s" broken.Name problem (fullUserMessage broken.Error)
                              Kind = VEKResolve
                              Line = None
                              Column = None
                              Path = None }

                        let validate () =
                            task {
                                do! acquireMigrationLock ()
                                let! validated = validateMigration (MMDryRun mode)

                                let ddl =
                                    userDefinedDDLStatements validated.UserDefinedDDL
                                    @ (validated.Migration |> Seq.map (fun op -> op.ToSQLString()) |> Seq.toList)

                                let brokenErrors =
                                    validated.BrokenObjects
                                    |> List.filter (fun broken -> not forceAllowBroken || broken.IsFatal)
                                    |> List.map brokenObjectError

                                let! callbackErrors = checkCommitCallbacks validated.Layout
                                let errors = brokenErrors @ callbackErrors

                                return
                                    { Ok = List.isEmpty errors
                                      Errors = errors
                                      Ddl = ddl
                                      BrokenObjects = validated.BrokenObjects |> List.map (fun broken -> broken.Name)
                                      PermissionChanges =
                                        Some(
                                            permissionChanges
                                                oldState.Context.Layout
                                                oldState.Context.Permissions
                                                validated.Layout
                                                validated.Permissions
                                        ) }
                            }

                        try
                            if not needMigration then
                                let! errors = checkCommitCallbacks oldState.Context.Layout

                                return
                                    { Ok = List.isEmpty errors
                                      Errors = errors
                                      Ddl = []
                                      BrokenObjects = []
                                      PermissionChanges = None }
                            else
                                let! localSuccess = cachedStateLock.WaitAsync(0)

                                if not localSuccess then
                                    return failed (ContextException(GEMigrationConflict))
                                else
                                    try
                                        return! validate ()
                                    finally
                                        ignore <| cachedStateLock.Release()
                        with
                        | :? ContextException as e when not cancellationToken.IsCancellationRequested -> return failed e
                        // Serialization failures are left to the caller, which retries the request.
                        | IsPostgresException pe as e when
                            pe.SqlState <> "40001" && not cancellationToken.IsCancellationRequested
                            ->
                            return failed e
                    }

                let commit () =
                    task {
                        cancellationToken <- commitCancellationToken

                        try
                            if needMigration then
                                do! migrate ()
                                return Ok()
                            else
                                do! runCommitCallbacks oldState.Context.Layout
                                let! _ = transaction.Commit(cancellationToken)

                                if changes.Count > 0 then
                                    realtime.Publish(oldState.Version, changes)

                                return Ok()
                        with
                        | :? ContextException as e ->
                            logger.LogError(e, "Error during commit")
                            return Error <| GECommit(e.Details)
                        | :? DbUpdateException as e ->
                            logger.LogError(e, "Error during commit")
                            return Error <| GECommit(GEOther(fullUserMessage e))
                    }

                let checkIntegrity () : Task =
                    task {
                        let assertions =
                            buildAssertions oldState.Context.Layout (filterUserLayout oldState.Context.Layout)

                        try
                            do!
                                checkAssertions
                                    transaction.Connection.Query
                                    oldState.Context.Layout
                                    assertions
                                    cancellationToken
                        with :? LayoutIntegrityException as e ->
                            raise
                            <| ContextException(GEOther("Failed to perform integrity checks: " + fullUserMessage e))
                    }

                let mutable maybeApi = None

                let setAPI api =
                    match maybeApi with
                    | Some oldApi -> failwith "Cannot set API more than once"
                    | None -> maybeApi <- Some api

                let jsEngine =
                    lazy
                        (let jsEngine = oldState.Context.JSEngine.GetValue runtime.Value
                         jsEngine.SetAPI(Option.get maybeApi)
                         jsEngine)

                let actionScripts =
                    lazy
                        (
                         // To set the API.
                         ignore <| jsEngine.Force()
                         oldState.Context.ActionScripts.GetValue runtime.Value)

                let triggerScripts =
                    lazy
                        (
                         // To set the API.
                         ignore <| jsEngine.Force()
                         oldState.Context.TriggerScripts.GetValue runtime.Value)

                return
                    { new IContext with
                        member this.Realtime = realtime
                        member this.RealtimeCheckpoint = realtimeCheckpoint
                        member this.SchemaVersion = oldState.Version

                        member this.Changes = changes

                        member this.Transaction = transaction
                        member this.TransactionId = transactionId
                        member this.TransactionTime = transactionTime
                        member this.LoggerFactory = cacheParams.LoggerFactory
                        member this.Preload = preload
                        member this.Engine = jsEngine.Value

                        member this.CancellationToken
                            with get () = cancellationToken
                            and set value = cancellationToken <- value

                        member this.CommitCancellationToken
                            with get () = commitCancellationToken
                            and set value = commitCancellationToken <- value

                        member this.HasExternalEffects
                            with get () = hasExternalEffects
                            and set value = hasExternalEffects <- value

                        member this.Layout = oldState.Context.Layout
                        member this.UserViews = oldState.Context.UserViews
                        member this.Permissions = oldState.Context.Permissions
                        member this.DefaultAttrs = oldState.Context.DefaultAttrs
                        member this.Triggers = oldState.Context.Triggers
                        member this.Domains = oldState.Context.Domains
                        member this.PgFunctions = oldState.Context.PgFunctions

                        member this.Commit() = commit ()
                        member this.ScheduleMigration() = needMigration <- true
                        member this.ValidateMigration mode = validateMigrationDryRun mode

                        member this.ScheduleBeforeCommit name cb =
                            if not <| OrderedMap.containsKey name scheduledBeforeCommit then
                                scheduledBeforeCommit <- OrderedMap.add name cb scheduledBeforeCommit

                        member this.SetForceAllowBroken() = forceAllowBroken <- true

                        member this.CheckIntegrity() = checkIntegrity ()
                        member this.GetAnonymousView isPrivileged query = getAnonymousView isPrivileged query

                        member this.GetRoleView compiled roleRef role =
                            getRoleView oldState.Context.Layout compiled roleRef role

                        member this.GetAnonymousCommand isPrivileged query = getAnonymousCommand isPrivileged query

                        member this.ResolveAnonymousView isPrivileged homeSchema query =
                            resolveAnonymousView isPrivileged homeSchema query

                        member this.WriteEvent event =
                            pendingEvents.Add(event)

                            // Bounds the memory used by a long job.
                            if pendingEvents.Count >= maxPendingEvents then
                                flushEvents ()

                        member this.DiscardEvents() = pendingEvents.Clear()

                        member this.SetAPI api = setAPI api

                        member this.FindAction ref =
                            actionScripts.Value.FindAction ref
                            |> Option.map (Result.mapError (fun err -> err.Error))

                        member this.FindTrigger ref = triggerScripts.Value.FindTrigger ref

                        member this.Dispose() =
                            if not isDisposed then
                                flushEvents ()

                                if jsEngine.IsValueCreated then
                                    jsEngine.Value.ResetAPI()

                                if runtime.IsValueCreated then
                                    jsRuntimes.Return runtime.Value

                                (transaction :> IDisposable).Dispose()
                                (transaction.Connection :> IDisposable).Dispose()
                                isDisposed <- true

                        member this.DisposeAsync() =
                            task {
                                if not isDisposed then
                                    flushEvents ()

                                    if jsEngine.IsValueCreated then
                                        jsEngine.Value.ResetAPI()

                                    if runtime.IsValueCreated then
                                        jsRuntimes.Return runtime.Value

                                    do! (transaction :> IAsyncDisposable).DisposeAsync()
                                    do! (transaction.Connection :> IAsyncDisposable).DisposeAsync()
                                    isDisposed <- true
                            }
                            |> ValueTask }
            with e ->
                do! (transaction :> IAsyncDisposable).DisposeAsync()
                do! (transaction.Connection :> IAsyncDisposable).DisposeAsync()
                return reraise' e
        }
