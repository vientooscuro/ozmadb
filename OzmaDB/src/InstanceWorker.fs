/// Shared polling loop for background workers that serve every instance.
module OzmaDB.InstanceWorker

open System
open System.Collections.Generic
open System.Data
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Logging
open Npgsql

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.Connection
open OzmaDB.SQL.Query
open OzmaDB.API.Types
open OzmaDB.API.Request
open OzmaDB.API.API
open OzmaDB.API.InstancesCache
open OzmaDB.HTTP.Utils

[<NoComparison; NoEquality>]
type InstanceWorkerSettings =
    { PollDelayMs: int
      // The delay of an instance without jobs doubles up to this value.
      MaxIdlePollDelayMs: int
      MaxBatchPerConnection: int
      MaxParallelInstances: int }

let defaultInstanceWorkerSettings =
    { PollDelayMs = 1000
      MaxIdlePollDelayMs = 5000
      MaxBatchPerConnection = 64
      MaxParallelInstances = 16 }

let private maxFailureDelaySeconds = 60.0
let private discoveryDelay = TimeSpan.FromSeconds(5.0)
// An instance with more jobs lets the others go first after this time.
let private maxTurnTime = TimeSpan.FromSeconds(10.0)

/// Connection strings of the instances served by this server. Shared by all workers.
type InstanceDiscovery(instancesSource: IInstancesSource) =
    let refreshLock = new SemaphoreSlim(1, 1)
    let mutable lastRefresh: int64 voption = ValueNone
    let mutable connectionStrings = Set.empty: Set<string>

    let isHome (instance: IInstance) =
        match (instancesSource.Region, instance.Region) with
        | (Some homeRegion, Some instanceRegion) -> homeRegion = instanceRegion
        | _ -> true

    let discover (cancellationToken: CancellationToken) : Task<Set<string>> =
        task {
            let! sourceInstances = instancesSource.GetAllInstances(cancellationToken)
            let instances = Seq.toArray sourceInstances

            try
                return
                    instances
                    |> Seq.filter isHome
                    |> Seq.map (fun instance ->
                        instanceConnectionString instance instancesSource.SetExtraConnectionOptions)
                    |> Set.ofSeq
            finally
                for instance in instances do
                    instance.Dispose()
        }

    member this.GetConnectionStrings(cancellationToken: CancellationToken) : Task<Set<string>> =
        task {
            do! refreshLock.WaitAsync(cancellationToken)

            try
                let isFresh =
                    match lastRefresh with
                    // Workers poll with the same delay, so leave some room for timers.
                    | ValueSome time -> Stopwatch.GetElapsedTime(time) < discoveryDelay / 2.0
                    | ValueNone -> false

                if not isFresh then
                    let! discovered = discover cancellationToken
                    connectionStrings <- discovered
                    lastRefresh <- ValueSome(Stopwatch.GetTimestamp())

                return connectionStrings
            finally
                ignore <| refreshLock.Release()
        }

// 42P01: undefined table, 42703: undefined column.
let rec private isOutdatedSchemaException (e: exn) =
    match e with
    | null -> false
    | :? PostgresException as e when e.SqlState = "42P01" || e.SqlState = "42703" -> true
    | e -> isOutdatedSchemaException e.InnerException

let private describeConnection (connectionString: string) =
    let builder = NpgsqlConnectionStringBuilder(connectionString)
    sprintf "%s:%i/%s" builder.Host builder.Port builder.Database

/// Queue bookkeeping runs in short transactions of its own, so that no transaction stays open during a job
/// and an unrelated conflict can't roll its outcome back.
let withShortTransaction
    (loggerFactory: ILoggerFactory)
    (connectionString: string)
    (cancellationToken: CancellationToken)
    (f: QueryConnection -> Task<'a>)
    : Task<'a> =
    openAndCheckTransaction loggerFactory connectionString IsolationLevel.ReadCommitted cancellationToken
    <| fun trans ->
        task {
            let! ret = f trans.Connection.Query
            let! _ = trans.Commit(cancellationToken)
            do! (trans.Connection :> IAsyncDisposable).DisposeAsync()
            return ret
        }

let private maxConflictRetries = 5
let private baseConflictDelayMs = 100
let private maxConflictDelayMs = 2000
let private conflictJitterMs = 50

/// Runs a job as root and commits if it succeeds. Everything is rolled back on `Error`.
/// Conflicts with other transactions are retried, unless the job has already done something that can't be undone.
let runInstanceJob
    (logger: ILogger)
    (instancesCache: InstancesCacheStore)
    (connectionString: string)
    (userName: string)
    (jobName: string)
    (maxRunTime: TimeSpan)
    (run: IContext -> IOzmaDBAPI -> Task<Result<unit, string>>)
    (cancellationToken: CancellationToken)
    : Task<Result<unit, string>> =
    let runOnce (canRetry: bool) (jobToken: CancellationToken) =
        task {
            let! cache = instancesCache.GetContextCache(connectionString)
            // The cached state keeps this token, so it has to outlive the job.
            use! ctx = cache.GetCache(cancellationToken)
            ctx.CancellationToken <- jobToken
            ctx.CommitCancellationToken <- jobToken

            try
                let! rctx =
                    RequestContext.Create
                        { Context = ctx
                          UserName = userName
                          IsRoot = true
                          CanRead = true
                          Language = "en"
                          Theme = "default"
                          Quota = { MaxSize = None; MaxUsers = None } }

                match! run ctx (OzmaDBAPI rctx) with
                | Error e ->
                    logger.LogError("Failed to run {job}: {error}", jobName, e)
                    return Some(Error e)
                | Ok() ->
                    match! ctx.Commit() with
                    | Ok() -> return Some(Ok())
                    | Error e ->
                        logger.LogError("Failed to commit {job}: {error}", jobName, e.LogMessage)
                        return Some(Error e.LogMessage)
            with IsConcurrentUpdateException e when canRetry && not ctx.HasExternalEffects ->
                logger.LogWarning(e, "Concurrent update in {job}, retrying", jobName)
                ctx.DiscardEvents()
                return None
        }

    task {
        use jobCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
        jobCts.CancelAfter(maxRunTime)
        let mutable attempt = 0
        let mutable result = None

        while Option.isNone result do
            try
                let! attemptResult = runOnce (attempt < maxConflictRetries) jobCts.Token
                result <- attemptResult

                if Option.isNone attemptResult then
                    let delay = min maxConflictDelayMs (baseConflictDelayMs * (1 <<< attempt))
                    do! Task.Delay(delay + Random.Shared.Next(conflictJitterMs), jobCts.Token)
                    attempt <- attempt + 1
            with e ->
                logger.LogError(e, "Failed to run {job}", jobName)

                let reason =
                    if cancellationToken.IsCancellationRequested then
                        "Cancelled because of shutdown: "
                    elif jobCts.IsCancellationRequested then
                        sprintf "Cancelled after %O: " maxRunTime
                    else
                        ""

                result <- Some(Error(reason + fullUserMessage e))

        return Option.get result
    }

type private InstanceLoop() =
    let mutable isActive = true

    member this.IsActive
        with get () = Volatile.Read(&isActive)
        and set value = Volatile.Write(&isActive, value)

    member val Task = Task.CompletedTask with get, set

/// Calls `processNext` for every instance until cancelled. It runs one job and returns `false` if there was nothing to do.
///
/// Every instance has a loop of its own, so its jobs never overlap, and a failing or a slow instance does not
/// hold up the others. A failing instance is retried with a growing delay.
let runInstanceWorker
    (logger: ILogger)
    (instancesCache: InstancesCacheStore)
    (discovery: InstanceDiscovery)
    (settings: InstanceWorkerSettings)
    (processNext: string -> CancellationToken -> Task<bool>)
    (cancellationToken: CancellationToken)
    : Task =
    let pollDelayMs = max 100 settings.PollDelayMs
    let maxIdlePollDelayMs = max pollDelayMs settings.MaxIdlePollDelayMs
    let maxBatch = max 1 settings.MaxBatchPerConnection

    // Returns the number of finished jobs and whether there may be more.
    let runTurn (connectionString: string) : Task<struct (int * bool)> =
        task {
            let startTime = Stopwatch.GetTimestamp()
            let mutable processed = 0
            let mutable hasMore = true

            while hasMore
                  && processed < maxBatch
                  && Stopwatch.GetElapsedTime(startTime) < maxTurnTime
                  && not cancellationToken.IsCancellationRequested do
                let! isProcessed = processNext connectionString cancellationToken
                hasMore <- isProcessed

                if isProcessed then
                    processed <- processed + 1

            return struct (processed, hasMore)
        }

    let tryMigrate (connectionString: string) : Task =
        task {
            try
                // Loading the context migrates system tables.
                let! cache = instancesCache.GetContextCache(connectionString)
                use! _ctx = cache.GetCache(cancellationToken)
                ()
            with e ->
                logger.LogError(e, "Failed to migrate instance {instance}", describeConnection connectionString)
        }

    let runLoop (slots: SemaphoreSlim) (connectionString: string) (loop: InstanceLoop) : Task =
        task {
            let mutable failures = 0
            let mutable idleDelayMs = pollDelayMs

            try
                while loop.IsActive do
                    do! slots.WaitAsync(cancellationToken)
                    let mutable delay = TimeSpan.Zero

                    try
                        try
                            let! struct (processed, hasMore) = runTurn connectionString
                            failures <- 0

                            if processed > 0 then
                                idleDelayMs <- pollDelayMs

                            if not hasMore then
                                delay <- TimeSpan.FromMilliseconds(int64 idleDelayMs)
                                idleDelayMs <- min maxIdlePollDelayMs (idleDelayMs * 2)
                        with e when not cancellationToken.IsCancellationRequested ->
                            failures <- failures + 1

                            delay <-
                                TimeSpan.FromSeconds(
                                    min maxFailureDelaySeconds (Math.Pow(2.0, float (min failures 10)))
                                )

                            logger.LogError(
                                e,
                                "Worker failed for instance {instance}, next attempt in {delay}s",
                                describeConnection connectionString,
                                delay.TotalSeconds
                            )

                            if isOutdatedSchemaException e then
                                do! tryMigrate connectionString
                    finally
                        ignore <| slots.Release()

                    if delay > TimeSpan.Zero then
                        do! Task.Delay(delay, cancellationToken)
            with _ when cancellationToken.IsCancellationRequested ->
                ()
        }

    task {
        use slots = new SemaphoreSlim(max 1 settings.MaxParallelInstances)
        let loops = Dictionary<string, InstanceLoop>()

        while not cancellationToken.IsCancellationRequested do
            try
                let! connectionStrings = discovery.GetConnectionStrings cancellationToken

                for KeyValue(connectionString, loop) in Seq.toArray loops do
                    // A loop that is being stopped may still run a job, so it is reused if the instance returns.
                    loop.IsActive <- connectionStrings.Contains connectionString

                    if loop.Task.IsCompleted then
                        ignore <| loops.Remove(connectionString)

                for connectionString in connectionStrings do
                    if not <| loops.ContainsKey connectionString then
                        let loop = InstanceLoop()
                        loop.Task <- Task.Run(Func<Task>(fun () -> runLoop slots connectionString loop))
                        loops.Add(connectionString, loop)
            with
            | _ when cancellationToken.IsCancellationRequested -> ()
            | e -> logger.LogError(e, "Failed to discover instances")

            // Cancellation is handled by the loop condition.
            do! Task.WhenAny(Task.Delay(discoveryDelay, cancellationToken)) :> Task

        // Let running jobs save their outcome.
        do! loops.Values |> Seq.map (fun loop -> loop.Task) |> Task.WhenAll
    }
