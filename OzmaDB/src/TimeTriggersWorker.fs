module OzmaDB.TimeTriggersWorker

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.SQL.Query
open OzmaDB.API.Types
open OzmaDB.API.InstancesCache
open OzmaDB.Actions.Schedule
open OzmaDB.Triggers.Time
open OzmaDB.InstanceWorker

[<NoComparison; NoEquality>]
type TimeTriggersWorkerSettings =
    { // A trigger or a scheduled action is cancelled after this time.
      MaxRunTime: TimeSpan
      // A job that keeps failing is given up after this many attempts.
      MaxAttempts: int
      Worker: InstanceWorkerSettings }

let defaultTimeTriggersWorkerSettings =
    { MaxRunTime = TimeSpan.FromMinutes(10.0)
      MaxAttempts = 100
      Worker = defaultInstanceWorkerSettings }

[<NoComparison; NoEquality>]
type private ClaimedJob =
    | CJTimeTrigger of ClaimedTimeTriggerTask
    | CJActionSchedule of ClaimedActionSchedule

    member this.Name =
        match this with
        | CJTimeTrigger task -> sprintf "time trigger %O (task %i)" task.Trigger task.Id
        | CJActionSchedule schedule -> sprintf "scheduled action %O (schedule %i)" schedule.Action schedule.Id

    member this.Attempts =
        match this with
        | CJTimeTrigger task -> task.Attempts
        | CJActionSchedule schedule -> schedule.Attempts

type TimeTriggersWorker
    (
        loggerFactory: ILoggerFactory,
        instancesCache: InstancesCacheStore,
        discovery: InstanceDiscovery,
        settings: TimeTriggersWorkerSettings
    ) =
    inherit BackgroundService()

    let logger = loggerFactory.CreateLogger<TimeTriggersWorker>()
    let maxAttempts = max 1 settings.MaxAttempts

    // The lease has to outlive the job, otherwise another replica runs it in parallel. It can't be
    // renewed instead: updating the row conflicts with the job's own transaction completing it.
    let leaseSeconds = int (ceil settings.MaxRunTime.TotalSeconds) + 60

    // Failures are saved even during shutdown, so that the job does not wait for its lease to expire.
    let persistTimeout = TimeSpan.FromSeconds(10.0)

    // SSI is not needed here: FOR UPDATE SKIP LOCKED already guarantees exclusive claims.
    let claimNextDue (connectionString: string) (cancellationToken: CancellationToken) : Task<ClaimedJob option> =
        withShortTransaction loggerFactory connectionString cancellationToken
        <| fun query ->
            task {
                match! tryClaimDueTimeTrigger query maxAttempts leaseSeconds cancellationToken with
                | Some task -> return Some(CJTimeTrigger task)
                | None ->
                    let! schedule = tryClaimDueActionSchedule query leaseSeconds cancellationToken
                    return Option.map CJActionSchedule schedule
            }

    let persistFailure (connectionString: string) (job: ClaimedJob) (error: string) : Task =
        task {
            use cts = new CancellationTokenSource(persistTimeout)

            do!
                withShortTransaction loggerFactory connectionString cts.Token (fun query ->
                    task {
                        match job with
                        | CJTimeTrigger task -> do! failClaimedTimeTrigger query task.Id task.Attempts error cts.Token
                        | CJActionSchedule schedule ->
                            do! failClaimedActionSchedule query schedule maxAttempts error cts.Token
                    })
        }

    let runTimeTrigger
        (ctx: IContext)
        (api: IOzmaDBAPI)
        (claimed: ClaimedTimeTriggerTask)
        : Task<Result<unit, string>> =
        task {
            match ctx.FindTrigger claimed.Trigger with
            | None ->
                logger.LogWarning(
                    "Time trigger {trigger} (task {id}) no longer exists, removing stale task",
                    claimed.Trigger,
                    claimed.Id
                )
            | Some prepared ->
                do!
                    api.Request.RunWithSource(ESTrigger claimed.Trigger)
                    <| fun () ->
                        task {
                            do!
                                prepared.Script.RunTimeTrigger
                                    claimed.EventEntity
                                    claimed.RowId
                                    claimed.FieldName
                                    claimed.DueAt
                                    claimed.OffsetValue
                                    claimed.OffsetUnit
                                    ctx.CancellationToken
                        }

            do! completeClaimedTimeTrigger ctx.Transaction.Connection.Query claimed.Id ctx.CancellationToken
            return Ok()
        }

    let runActionSchedule
        (ctx: IContext)
        (api: IOzmaDBAPI)
        (claimed: ClaimedActionSchedule)
        : Task<Result<unit, string>> =
        task {
            let! result =
                task {
                    match ctx.FindAction claimed.Action with
                    | None ->
                        logger.LogWarning(
                            "Scheduled action {action} (schedule {id}) no longer exists, skipping it",
                            claimed.Action,
                            claimed.Id
                        )

                        return Ok()
                    | Some _ ->
                        let! result =
                            api.Actions.RunAction
                                { Action = claimed.Action
                                  Args = Some claimed.Args }

                        return result |> Result.map ignore |> Result.mapError (fun e -> e.LogMessage)
                }

            match result with
            | Error e -> return Error e
            | Ok() ->
                do!
                    completeClaimedActionSchedule
                        ctx.Transaction.Connection.Query
                        claimed.Id
                        claimed.DueAt
                        ctx.CancellationToken

                return Ok()
        }

    let processNext (connectionString: string) (cancellationToken: CancellationToken) : Task<bool> =
        task {
            match! claimNextDue connectionString cancellationToken with
            | None -> return false
            | Some job ->
                let run ctx api =
                    match job with
                    | CJTimeTrigger task -> runTimeTrigger ctx api task
                    | CJActionSchedule schedule -> runActionSchedule ctx api schedule

                let! result =
                    runInstanceJob
                        logger
                        instancesCache
                        connectionString
                        "__time_trigger_worker"
                        job.Name
                        settings.MaxRunTime
                        run
                        cancellationToken

                match result with
                | Ok() -> return true
                | Error err ->
                    if job.Attempts >= maxAttempts then
                        logger.LogError("Giving up on {job} after {attempts} attempts", job.Name, job.Attempts)

                    try
                        do! persistFailure connectionString job err
                        return true
                    with e ->
                        logger.LogError(e, "Failed to save the failure of {job}", job.Name)
                        return false
        }

    override this.ExecuteAsync(cancellationToken: CancellationToken) : Task =
        runInstanceWorker logger instancesCache discovery settings.Worker processNext cancellationToken
