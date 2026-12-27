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
      Worker: InstanceWorkerSettings }

// The host waits for 30 seconds. The grace period leaves time to save the outcome after it.
let defaultOutboxWorkerSettings =
    { CallbackMaxRunTime = TimeSpan.FromMinutes(10.0)
      ShutdownGracePeriod = TimeSpan.FromSeconds(20.0)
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

    // Callbacks run after the message is completed and can't be claimed any more, so the lease covers only the delivery.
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
                            recordCallbackOutcome query claimed.Id (Some err) cancellationToken)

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

                    let persist query cancellationToken =
                        failClaimedOutboxMessage query claimed status error cancellationToken

                    // Only report a failure the caller can act on: while retries remain,
                    // the request is still on its way and nothing is decided yet.
                    let outcome =
                        if claimed.Attempts > claimed.MaxRetries then
                            Some(status, body, Some error)
                        else
                            None

                    (persist, outcome)

                let (persist, callbackOutcome) =
                    match sendResult with
                    | Ok response ->
                        if response.IsTruncated then
                            logger.LogWarning("Response to outbox message {id} is too large and was cut", claimed.Id)

                        if response.Status >= 200 && response.Status < 300 then
                            let persist query cancellationToken =
                                completeClaimedOutboxMessage
                                    query
                                    claimed.Id
                                    response.Status
                                    response.Body
                                    cancellationToken

                            (persist, Some(Some response.Status, response.Body, None))
                        else
                            sprintf
                                "HTTP %d from %s: %s"
                                response.Status
                                response.Url
                                (String.truncate 600 response.Body)
                            |> failed (Some response.Status) response.Body
                    | Error err -> failed None "" err

                match! persistOutcome connectionString "delivery" claimed.Id persist with
                | false -> return false
                | true ->
                    match callbackOutcome with
                    | Some(status, body, deliveryError) ->
                        do! runDeliveryCallback connectionString claimed status body deliveryError
                    | None -> ()

                    return true
        }

    override this.ExecuteAsync(cancellationToken: CancellationToken) : Task =
        if not httpPolicy.Enabled then
            logger.LogWarning("Outbox worker is started while outbound HTTP is disabled")

        task {
            use _ =
                cancellationToken.Register(fun () -> graceCts.CancelAfter(settings.ShutdownGracePeriod))

            do! runInstanceWorker logger instancesCache discovery settings.Worker processNext cancellationToken
        }
