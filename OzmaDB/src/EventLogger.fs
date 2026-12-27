module OzmaDB.EventLogger

open System
open System.Data
open System.Collections.Generic
open System.Text
open System.Threading
open System.Threading.Tasks
open System.Threading.Channels
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging
open Newtonsoft.Json
open Npgsql

open OzmaDB.OzmaUtils
open OzmaDBSchema.System
open OzmaDB.Connection

type EventLoggerSettings =
    { QueueCapacity: int
      MaxFieldLength: int }

let defaultEventLoggerSettings =
    { QueueCapacity = 10000
      MaxFieldLength = 16384 }

// PostgreSQL has rejected the data itself, so other entries may still be fine.
let rec private isInvalidEntryException (e: exn) =
    match e with
    | null -> false
    // Data exceptions and constraint violations.
    | :? PostgresException as e when e.SqlState.StartsWith "22" || e.SqlState.StartsWith "23" -> true
    | :? EncoderFallbackException -> true
    | e -> isInvalidEntryException e.InnerException

type EventLogger(loggerFactory: ILoggerFactory, settings: EventLoggerSettings) =
    inherit BackgroundService()

    let queueCapacity = max 1 settings.QueueCapacity
    let boundedOptions = BoundedChannelOptions(queueCapacity)

    do
        boundedOptions.SingleReader <- true
        boundedOptions.SingleWriter <- false
        boundedOptions.FullMode <- BoundedChannelFullMode.DropOldest

    let mutable droppedCount = 0L

    // With `DropOldest` writes always succeed, so this callback is the only way to notice lost entries.
    let chan =
        Channel.CreateBounded<string * EventEntry>(
            boundedOptions,
            Action<string * EventEntry>(fun _ -> ignore <| Interlocked.Increment(&droppedCount))
        )

    let logger = loggerFactory.CreateLogger<EventLogger>()

    // These columns are jsonb, so the result has to stay valid JSON.
    let truncateField (value: string) =
        if
            settings.MaxFieldLength <= 0
            || isNull value
            || value.Length <= settings.MaxFieldLength
        then
            value
        else
            JsonConvert.SerializeObject
                {| truncated = true
                   value = String.truncate settings.MaxFieldLength value |}

    let saveEntries
        (connectionString: string)
        (entries: EventEntry seq)
        (cancellationToken: CancellationToken)
        : Task<int> =
        openAndCheckTransaction loggerFactory connectionString IsolationLevel.ReadCommitted cancellationToken
        <| fun transaction ->
            task {
                transaction.System.Events.AddRange(entries)
                let! changed = transaction.Commit(cancellationToken)
                do! (transaction.Connection :> IAsyncDisposable).DisposeAsync()
                return changed
            }

    let saveInstanceEntries
        (connectionString: string)
        (entries: List<EventEntry>)
        (cancellationToken: CancellationToken)
        : Task<int> =
        task {
            try
                return! saveEntries connectionString entries cancellationToken
            with e when entries.Count > 1 && isInvalidEntryException e ->
                logger.LogWarning(e, "Failed to save {count} events together, saving them one by one", entries.Count)
                let mutable totalChanged = 0

                for entry in entries do
                    try
                        let! changed = saveEntries connectionString [| entry |] cancellationToken
                        totalChanged <- totalChanged + changed
                    with e ->
                        logger.LogError(e, "Exception while logging event")

                return totalChanged
        }

    override this.ExecuteAsync(cancellationToken: CancellationToken) : Task =
        task {
            while not cancellationToken.IsCancellationRequested do
                match! chan.Reader.WaitToReadAsync cancellationToken with
                | false -> ()
                | true ->
                    let batches = Dictionary<string, List<EventEntry>>()
                    let mutable hasEntries = true

                    while hasEntries do
                        match chan.Reader.TryRead() with
                        | (false, _) -> hasEntries <- false
                        | (true, (connectionString, entry)) ->
                            match batches.TryGetValue(connectionString) with
                            | (true, entries) -> entries.Add(entry)
                            | (false, _) -> batches.Add(connectionString, List<EventEntry>([| entry |]))

                    let dropped = Interlocked.Exchange(&droppedCount, 0L)

                    if dropped > 0L then
                        logger.LogWarning("Event queue is full; dropped {count} oldest entries", dropped)

                    let mutable totalChanged = 0

                    for KeyValue(connectionString, entries) in batches do
                        try
                            let! changed = saveInstanceEntries connectionString entries cancellationToken
                            totalChanged <- totalChanged + changed
                        with ex ->
                            logger.LogError(ex, "Exception while logging {count} events", entries.Count)

                    if totalChanged > 0 then
                        logger.LogInformation("Logged {count} events into databases", totalChanged)
        }

    member this.WriteEvent(connectionString: string, entry: EventEntry) =
        entry.Request <- truncateField entry.Request
        entry.Response <- truncateField entry.Response
        entry.Details <- truncateField entry.Details
        entry.Error <- truncateField entry.Error
        ignore <| chan.Writer.TryWrite((connectionString, entry))
