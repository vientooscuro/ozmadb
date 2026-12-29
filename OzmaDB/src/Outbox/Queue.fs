module OzmaDB.Outbox.Queue

open System
open System.Threading
open System.Threading.Tasks
open NodaTime

open OzmaDB.OzmaUtils
open OzmaDB.SQL.Query
open OzmaDB.Outbox.HTTP

module SQL = OzmaDB.SQL.AST
module SQL = OzmaDB.SQL.Utils

[<NoComparison; NoEquality>]
type ClaimedOutboxMessage =
    { Id: int
      Method: string
      Url: string
      Headers: Map<string, string>
      Body: string option
      TimeoutMs: int option
      MaxRetries: int
      RetryBaseDelayMs: int
      Attempts: int
      // Action to notify once delivery finishes, with its raw JSON arguments.
      CallbackSchema: string option
      CallbackName: string option
      CallbackArgs: string option }

let private outboxTableName = "public.outbox_messages"

let private parseHeaders (raw: string) : Map<string, string> =
    let parsed = Newtonsoft.Json.JsonConvert.DeserializeObject<Map<string, string>>(raw)

    if isRefNull parsed then Map.empty else parsed

let private parseClaimedOutboxMessage (row: (SQL.SQLName * SQL.SimpleValueType * SQL.Value)[]) : ClaimedOutboxMessage =
    let get idx =
        let (_, _, value) = row.[idx]
        value

    let parseString idx fieldName =
        match get idx with
        | SQL.VString s -> s
        | v -> failwithf "Invalid outbox %s value: %O" fieldName v

    let parseInt idx fieldName =
        match get idx with
        | SQL.VInt i -> i
        | v -> failwithf "Invalid outbox %s value: %O" fieldName v

    let parseOptionalInt idx fieldName =
        match get idx with
        | SQL.VInt i -> Some i
        | SQL.VNull -> None
        | v -> failwithf "Invalid outbox %s value: %O" fieldName v

    let parseOptionalString idx fieldName =
        match get idx with
        | SQL.VString s -> Some s
        | SQL.VNull -> None
        | v -> failwithf "Invalid outbox %s value: %O" fieldName v

    let parseJsonValue idx =
        match get idx with
        | SQL.VJson j -> Some(j.Json.ToString(Newtonsoft.Json.Formatting.None))
        | SQL.VString s -> Some s
        | SQL.VNull -> None
        | v -> failwithf "Invalid outbox json value: %O" v

    let parseHeadersValue idx =
        match get idx with
        | SQL.VJson j ->
            match j.Json with
            | :? Newtonsoft.Json.Linq.JObject as obj -> parseHeaders (obj.ToString(Newtonsoft.Json.Formatting.None))
            | _ -> Map.empty
        | SQL.VNull -> Map.empty
        | v -> failwithf "Invalid outbox headers value: %O" v

    { Id = parseInt 0 "id"
      Method = parseString 1 "method"
      Url = parseString 2 "url"
      Headers = parseHeadersValue 3
      Body = parseOptionalString 4 "body"
      TimeoutMs = parseOptionalInt 5 "timeout_ms"
      MaxRetries = parseInt 6 "max_retries"
      RetryBaseDelayMs = parseInt 7 "retry_base_delay_ms"
      Attempts = parseInt 8 "attempts"
      CallbackSchema = parseOptionalString 9 "callback_schema"
      CallbackName = parseOptionalString 10 "callback_name"
      CallbackArgs = parseJsonValue 11 }

/// The lease must outlive the longest possible delivery, otherwise another worker sends the same request.
let tryClaimDueOutboxMessage
    (query: QueryConnection)
    (leaseSeconds: int)
    (cancellationToken: CancellationToken)
    : Task<ClaimedOutboxMessage option> =
    task {
        let q =
            sprintf
                """
WITH claimed AS (
  SELECT m.id
  FROM %s AS m
  WHERE m.completed_at IS NULL
    AND m.due_at <= transaction_timestamp()
    AND (m.locked_until IS NULL OR m.locked_until < transaction_timestamp())
  ORDER BY m.due_at, m.id
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
UPDATE %s AS m
SET locked_until = transaction_timestamp() + make_interval(secs => %s),
    attempts = m.attempts + 1
FROM claimed AS c
WHERE m.id = c.id
RETURNING
  m.id,
  m.method,
  m.url,
  m.headers,
  m.body,
  m.timeout_ms,
  m.max_retries,
  m.retry_base_delay_ms,
  m.attempts,
  m.callback_schema,
  m.callback_name,
  m.callback_args
"""
                outboxTableName
                outboxTableName
                (SQL.renderSqlInt leaseSeconds)

        match! query.ExecuteRowValuesQuery q Map.empty cancellationToken with
        | None -> return None
        | Some row -> return Some(parseClaimedOutboxMessage row)
    }

// A completed delivery with a non-null lease is a durable callback job.
// Legacy completed messages have no lease and must never be replayed automatically.
let tryClaimCallback (query: QueryConnection) (leaseSeconds: int) (ct: CancellationToken) =
    task {
        let q =
            """
WITH claimed AS (
  SELECT id FROM public.outbox_messages
  WHERE completed_at IS NOT NULL AND callback_completed_at IS NULL
    AND callback_schema IS NOT NULL AND callback_name IS NOT NULL
    AND locked_until <= transaction_timestamp()
  ORDER BY locked_until, id LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE public.outbox_messages m
SET locked_until = transaction_timestamp() + make_interval(secs => @0)
FROM claimed c WHERE m.id = c.id
RETURNING m.id, m.method, m.url, '{}'::jsonb, null::text, m.timeout_ms,
          m.max_retries, m.retry_base_delay_ms, m.attempts,
          m.callback_schema, m.callback_name, m.callback_args, m.last_error, m.locked_until, m.last_response_body, m.last_status_code
"""

        match! query.ExecuteRowValuesQuery q (Map.singleton 0 (SQL.VInt leaseSeconds)) ct with
        | None -> return None
        | Some row ->
            let _, _, error = row.[12]
            let _, _, lease = row.[13]

            let deliveryError =
                match error with
                | SQL.VString err -> Some err
                | _ -> None

            let _, _, response = row.[14]
            let _, _, code = row.[15]

            let body =
                match response with
                | SQL.VString text -> text
                | _ -> ""

            let status =
                match code with
                | SQL.VInt value -> Some value
                | _ -> None

            return Some(parseClaimedOutboxMessage row, status, body, deliveryError, lease)
    }

let private responseArgs (body: string) =
    Map.singleton 0 (SQL.VString(body.Replace("\000", "")))

let completeClaimedOutboxMessage
    (query: QueryConnection)
    (messageId: int)
    (statusCode: int)
    (responseBody: string)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        // The body is kept because a 2xx does not mean success for every API:
        // plenty of them answer 200 with an error inside the payload.
        let q =
            sprintf
                """
UPDATE %s
SET completed_at = transaction_timestamp(),
    locked_until = CASE WHEN callback_name IS NOT NULL THEN transaction_timestamp() END,
    last_status_code = %s,
    last_error = NULL,
    last_response_body = CASE WHEN callback_name IS NOT NULL THEN @0 ELSE left(nullif(@0, ''), 4000) END
WHERE id = %s AND completed_at IS NULL
"""
                outboxTableName
                (SQL.renderSqlInt statusCode)
                (SQL.renderSqlInt messageId)

        let! _ = query.ExecuteNonQuery q (responseArgs responseBody) cancellationToken
        return ()
    }

/// Records the outcome of the callback. Delivery is already committed at this point,
/// so a failure here must never put the message back into the queue: re-delivering
/// would send a second request, and for something like a fiscal receipt that is fatal.
let recordCallbackOutcome
    (query: QueryConnection)
    (messageId: int)
    (lease: SQL.Value)
    (error: string option)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        let errorSql =
            match error with
            | Some err -> SQL.renderSqlErrorText err
            | None -> "NULL"

        let q =
            sprintf
                """
UPDATE %s
SET callback_completed_at = transaction_timestamp(),
    locked_until = NULL,
    last_response_body = left(nullif(last_response_body, ''), 4000),
    callback_error = %s
WHERE id = %s AND callback_completed_at IS NULL AND locked_until = @0
"""
                outboxTableName
                errorSql
                (SQL.renderSqlInt messageId)

        let! count = query.ExecuteNonQuery q (Map.singleton 0 lease) cancellationToken

        if count <> 1 && Option.isNone error then
            failwith "Outbox callback lease expired"

        return ()
    }

let failClaimedOutboxMessage
    (query: QueryConnection)
    (message: ClaimedOutboxMessage)
    (retryClientErrors: bool)
    (responseBody: string)
    (statusCode: int option)
    (error: string)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        let errorSql = SQL.renderSqlErrorText error

        let permanentFailure =
            match statusCode with
            | Some code when code >= 400 && code < 500 && not retryClientErrors ->
                code <> 408 && code <> 425 && code <> 429
            | _ -> false

        let attemptsExceeded = permanentFailure || message.Attempts > message.MaxRetries

        let retrySeconds =
            let exponent = message.Attempts - 1 |> max 0 |> min 30
            let delayMs = int64 (max 1 message.RetryBaseDelayMs) <<< exponent
            int (min 300L (max 5L (delayMs / 1000L)))

        let statusCodeSql =
            match statusCode with
            | Some code -> SQL.renderSqlInt code
            | None -> "NULL"

        let q =
            if attemptsExceeded then
                sprintf
                    """
UPDATE %s
SET completed_at = transaction_timestamp(),
    locked_until = CASE WHEN callback_name IS NOT NULL THEN transaction_timestamp() END,
    last_response_body = CASE WHEN callback_name IS NOT NULL THEN @0 ELSE left(nullif(@0, ''), 4000) END,
    last_status_code = %s,
    last_error = %s
WHERE id = %s AND completed_at IS NULL
"""
                    outboxTableName
                    statusCodeSql
                    errorSql
                    (SQL.renderSqlInt message.Id)
            else
                sprintf
                    """
UPDATE %s
SET due_at = transaction_timestamp() + make_interval(secs => %s),
    locked_until = NULL,
    last_status_code = %s,
    last_error = %s
WHERE id = %s AND completed_at IS NULL
"""
                    outboxTableName
                    (SQL.renderSqlInt retrySeconds)
                    statusCodeSql
                    errorSql
                    (SQL.renderSqlInt message.Id)

        let args =
            if attemptsExceeded then
                responseArgs responseBody
            else
                Map.empty

        let! _ = query.ExecuteNonQuery q args cancellationToken
        return ()
    }

let redactCompleted (query: QueryConnection) (days: int) (ct: CancellationToken) =
    task {
        let q =
            """
WITH expired AS (
  SELECT id FROM public.outbox_messages
  WHERE completed_at IS NOT NULL AND locked_until IS NULL
    AND (callback_name IS NULL OR callback_completed_at IS NOT NULL)
    AND coalesce(callback_completed_at, completed_at) < transaction_timestamp() - make_interval(days => @0)
    AND url <> '[redacted]'
  ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED
)
UPDATE public.outbox_messages m
SET url = '[redacted]', headers = '{}'::jsonb, body = NULL, callback_args = NULL,
    last_response_body = NULL,
    last_error = CASE WHEN last_error IS NOT NULL THEN '[redacted]' END,
    callback_error = CASE WHEN callback_error IS NOT NULL THEN '[redacted]' END
FROM expired e WHERE m.id = e.id
"""

        let! count = query.ExecuteNonQuery q (Map.singleton 0 (SQL.VInt days)) ct
        return count = 500
    }
