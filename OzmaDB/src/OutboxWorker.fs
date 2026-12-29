module OzmaDB.OutboxWorker

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging
open Newtonsoft.Json.Linq

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.OzmaQL.AST
open OzmaDB.API.Types
open OzmaDB.API.InstancesCache
open OzmaDB.InstanceWorker
open OzmaDB.SQL.Query
open OzmaDB.Outbox.HTTP
open OzmaDB.Outbox.Queue

[<NoComparison; NoEquality>]
type OutboxWorkerSettings =
    { // An `onResponse` action is cancelled after this time.
      CallbackMaxRunTime: TimeSpan
      // A running `onResponse` action is cancelled this long after the start of a shutdown.
      ShutdownGracePeriod: TimeSpan
      RetryClientErrors: bool
      PayloadRetentionDays: int
      Worker: InstanceWorkerSettings }

// The host waits for 30 seconds. The grace period leaves time to save the outcome after it.
let defaultOutboxWorkerSettings =
    { CallbackMaxRunTime = TimeSpan.FromMinutes(10.0)
      ShutdownGracePeriod = TimeSpan.FromSeconds(20.0)
      RetryClientErrors = false
      PayloadRetentionDays = 0
      Worker = defaultInstanceWorkerSettings }

type OutboxWorker
    (
        loggerFactory: ILoggerFactory,
        instancesCache: InstancesCacheStore,
        discovery: InstanceDiscovery,
        httpPolicy: OutboundHttpPolicy,
        settings: OutboxWorkerSettings
    ) =
    inherit BackgroundService()

    let logger = loggerFactory.CreateLogger<OutboxWorker>()

    // Delivery and callback leases are independent.
    let leaseSeconds = max 1 httpPolicy.MaxTimeoutMs / 1000 + 60
    let maxPersistAttempts = 5

    // Cancelled when the grace period ends. Never disposed, because cached contexts keep the token.
    let graceCts = new CancellationTokenSource()

    // Losing the delivery outcome means sending the request again: retry, and don't stop on shutdown.
    let persistOutcome
        (connectionString: string)
        (outcome: string)
        (messageId: int)
        (f: QueryConnection -> CancellationToken -> Task)
        : Task<bool> =
        task {
            let mutable attempt = 1
            let mutable result = None

            while Option.isNone result do
                try
                    use cts = new CancellationTokenSource(TimeSpan.FromSeconds(10.0))

                    do!
                        withShortTransaction loggerFactory connectionString cts.Token (fun query ->
                            task {
                                do! f query cts.Token
                                return ()
                            })

                    result <- Some true
                with e ->
                    if attempt >= maxPersistAttempts then
                        logger.LogCritical(
                            e,
                            "Failed to save the {outcome} outcome of outbox message {id}",
                            outcome,
                            messageId
                        )

                        result <- Some false
                    else
                        logger.LogWarning(
                            e,
                            "Failed to save the {outcome} outcome of outbox message {id}, retrying",
                            outcome,
                            messageId
                        )

                        do! Task.Delay(200 * attempt)
                        attempt <- attempt + 1

            return Option.get result
        }

    // Notifies the action named in `onResponse` about the delivery outcome.
    //
    // Runs in its own transaction, deliberately: delivery is already committed by now.
    // Doing this inside the delivery transaction would mean a failing callback rolls the
    // delivery back and the worker sends the request again — for something like a fiscal
    // receipt a duplicate is far worse than a missing notification.
    let runDeliveryCallback
        (connectionString: string)
        (claimed: ClaimedOutboxMessage)
        (status: int option)
        (body: string)
        (deliveryError: string option)
        (lease: OzmaDB.SQL.AST.Value)
        : Task =
        task {
            match claimed.CallbackSchema, claimed.CallbackName with
            | Some schemaName, Some actionName ->
                let args =
                    match claimed.CallbackArgs with
                    | Some raw when not (String.IsNullOrWhiteSpace raw) ->
                        try
                            JObject.Parse raw
                        with _ ->
                            JObject()
                    | _ -> JObject()

                // The answer itself: parsed JSON when the body is JSON, raw text otherwise.
                let bodyToken: JToken =
                    if String.IsNullOrWhiteSpace body then
                        JValue.CreateNull()
                    else
                        try
                            JToken.Parse body
                        with _ ->
                            JValue(body)

                args.["ok"] <- JValue(Option.isNone deliveryError)
                args.["messageId"] <- JValue(claimed.Id)
                args.["url"] <- JValue(claimed.Url)
                args.["body"] <- bodyToken

                args.["status"] <-
                    match status with
                    | Some code -> JValue(code)
                    | None -> JValue.CreateNull()

                args.["error"] <-
                    match deliveryError with
                    | Some err -> JValue(err)
                    | None -> JValue.CreateNull()

                let actionRef: ResolvedEntityRef =
                    { Schema = OzmaQLName schemaName
                      Name = OzmaQLName actionName }

                let! result =
                    runInstanceJob
                        logger
                        instancesCache
                        connectionString
                        "__outbox_worker"
                        (sprintf "callback %O of outbox message %i" actionRef claimed.Id)
                        settings.CallbackMaxRunTime
                        (fun ctx api ->
                            task {
                                match! api.Actions.RunAction { Action = actionRef; Args = Some args } with
                                | Error e -> return Error e.LogMessage
                                | Ok _ ->
                                    do!
                                        recordCallbackOutcome
                                            ctx.Transaction.Connection.Query
                                            claimed.Id
                                            lease
                                            None
                                            ctx.CancellationToken

                                    return Ok()
                            })
                        graceCts.Token

                match result with
                | Ok() -> ()
                | Error err ->
                    let! _ =
                        persistOutcome connectionString "callback" claimed.Id (fun query cancellationToken ->
                            recordCallbackOutcome query claimed.Id lease (Some err) cancellationToken)

                    ()
            | _ -> ()
        }

    let processNext (connectionString: string) (cancellationToken: CancellationToken) : Task<bool> =
        task {
            let! maybeClaimed =
                withShortTransaction loggerFactory connectionString cancellationToken (fun query ->
                    tryClaimDueOutboxMessage query leaseSeconds cancellationToken)

            match maybeClaimed with
            | None -> return false
            | Some claimed ->
                let request =
                    { Method = claimed.Method
                      Url = claimed.Url
                      Headers = claimed.Headers
                      Body = claimed.Body
                      TimeoutMs = claimed.TimeoutMs
                      Retries = Some 0
                      RetryBaseDelayMs = None
                      // The receiver has already handled the request, so a huge answer is not a reason to send it again.
                      TruncateBody = true }

                // A started delivery is finished even during shutdown: a cancelled request may have arrived,
                // and would be sent again. Its timeout is limited by the policy.
                let! sendResult =
                    task {
                        try
                            let! response = dispatchHttp httpPolicy request CancellationToken.None
                            return Ok response
                        with e ->
                            return Error(fullUserMessage e)
                    }

                let failed (status: int option) (body: string) (error: string) =
                    // URLs and response bodies may contain secrets; the full error is in the outbox table.
                    logger.LogWarning(
                        "Outbox delivery failed for message {id}, status {status}",
                        claimed.Id,
                        Option.toNullable status
                    )

                    fun query cancellationToken ->
                        failClaimedOutboxMessage
                            query
                            claimed
                            settings.RetryClientErrors
                            body
                            status
                            error
                            cancellationToken

                let persist =
                    match sendResult with
                    | Ok response ->
                        if response.IsTruncated then
                            logger.LogWarning("Response to outbox message {id} is too large and was cut", claimed.Id)

                        if response.Status >= 200 && response.Status < 300 then
                            fun query cancellationToken ->
                                completeClaimedOutboxMessage
                                    query
                                    claimed.Id
                                    response.Status
                                    response.Body
                                    cancellationToken

                        else
                            sprintf
                                "HTTP %d from %s: %s"
                                response.Status
                                response.Url
                                (String.truncate 600 response.Body)
                            |> failed (Some response.Status) response.Body
                    | Error err -> failed None "" err

                return! persistOutcome connectionString "delivery" claimed.Id persist
        }

    let processCallback (connectionString: string) (ct: CancellationToken) =
        task {
            let seconds = int (ceil settings.CallbackMaxRunTime.TotalSeconds) + 60

            let! claimed =
                withShortTransaction loggerFactory connectionString ct (fun query -> tryClaimCallback query seconds ct)

            match claimed with
            | None -> return false
            | Some(message, status, body, error, lease) ->
                do! runDeliveryCallback connectionString message status body error lease
                return true
        }

    let cleanup (connectionString: string) (ct: CancellationToken) =
        withShortTransaction loggerFactory connectionString ct (fun query ->
            redactCompleted query settings.PayloadRetentionDays ct)

    override this.ExecuteAsync(cancellationToken: CancellationToken) : Task =
        if not httpPolicy.Enabled then
            logger.LogWarning("Outbox worker is started while outbound HTTP is disabled")

        task {
            use _ =
                cancellationToken.Register(fun () -> graceCts.CancelAfter(settings.ShutdownGracePeriod))

            let run config f =
                runInstanceWorker logger instancesCache discovery config f cancellationToken

            let maintenance =
                { settings.Worker with
                    PollDelayMs = 3600000
                    MaxIdlePollDelayMs = 3600000
                    MaxParallelInstances = 1 }

            do!
                Task.WhenAll(
                    [| run settings.Worker processNext
                       run settings.Worker processCallback
                       if settings.PayloadRetentionDays > 0 then
                           run maintenance cleanup |]
                )
        }
