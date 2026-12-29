module OzmaDB.HTTP.Realtime

open System
open System.Collections.Generic
open System.Net.WebSockets
open System.Text
open System.Security.Claims
open System.Security.Cryptography
open System.Runtime.CompilerServices
open Newtonsoft.Json.Linq
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks
open Microsoft.AspNetCore.Http
open Microsoft.Extensions.Caching.Memory
open Microsoft.Extensions.Logging
open Microsoft.Extensions.Configuration
open Giraffe
open Newtonsoft.Json
open OzmaDB.OzmaQL.AST
open OzmaDB.SQL.Query
open OzmaDB.API.Realtime
open OzmaDB.API.Types
open OzmaDB.HTTP.Utils

// Keys and fingerprints of the pages clients have, see `Baseline`. The estimated size of one database
// is always limited, and beyond the guaranteed share the total of the process is limited too.
let private databaseBudget = 64L * 1024L * 1024L
let private guaranteedShare = 16L * 1024L * 1024L
let private processBudget = 256L * 1024L * 1024L

type private DatabaseState() =
    member val Baselines =
        new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable databaseBudget, TrackStatistics = true))

    member val Recent = new MemoryCache(MemoryCacheOptions(SizeLimit = Nullable(8L * 1024L * 1024L)))

    // Guarded by the lock on `tickets`.
    member val PendingTickets = 0 with get, set

    member this.BaselinesSize =
        this.Baselines.GetCurrentStatistics().CurrentEstimatedSize.GetValueOrDefault()

// Dropped together with the feed.
let private databaseStates = ConditionalWeakTable<Feed, DatabaseState>()

let private databaseState (feed: Feed) =
    databaseStates.GetValue(feed, (fun _ -> DatabaseState()))

type private Ticket =
    { Feed: Feed
      Owner: string
      Expires: DateTimeOffset
      Read:
          string
              -> string
              -> ((unit -> Task<bool>) -> IOzmaDBAPI -> Task<HttpJobResponse>)
              -> CancellationToken
              -> Task<unit> }

// The browser cannot attach the API's Authorization header to a WebSocket upgrade.
let private tickets = Dictionary<string, Ticket>()
let private ticketOrder = Queue<struct (string * int64)>()
let private ticketLifetime = 30L * 1000L
let private maxTickets = 16384
let private maxDatabaseTickets = 1024

let private removeTicket (id: string) =
    match tickets.TryGetValue id with
    | true, session ->
        tickets.Remove id |> ignore
        let state = databaseState session.Feed
        state.PendingTickets <- state.PendingTickets - 1
        Some session
    | _ -> None

let private dropExpiredTickets () =
    let now = Environment.TickCount64

    while ticketOrder.Count > 0
          && (let struct (_, expires) = ticketOrder.Peek() in expires <= now) do
        let struct (id, _) = ticketOrder.Dequeue()
        removeTicket id |> ignore

let private tryIssueTicket (session: Ticket) =
    lock tickets (fun () ->
        dropExpiredTickets ()
        let state = databaseState session.Feed

        if tickets.Count >= maxTickets || state.PendingTickets >= maxDatabaseTickets then
            None
        else
            let id = Guid.NewGuid().ToString("N")
            tickets.Add(id, session)
            ticketOrder.Enqueue(struct (id, Environment.TickCount64 + ticketLifetime))
            state.PendingTickets <- state.PendingTickets + 1
            Some id)

let private takeTicket (id: string) =
    lock tickets (fun () ->
        dropExpiredTickets ()
        removeTicket id)

let ticket (utils: HttpJobUtils) : HttpHandler =
    fun next ctx ->
        let read = utils.RealtimeReader ctx

        let expires =
            match Int64.TryParse(ctx.User.FindFirstValue "exp") with
            | true, exp -> DateTimeOffset.FromUnixTimeSeconds exp
            | _ -> DateTimeOffset.UtcNow.AddMinutes 15.

        let issue (api: IOzmaDBAPI) =
            let session =
                { Feed = api.Request.Context.Realtime
                  Owner = api.Request.User.Saved.Name
                  Read = read
                  Expires = expires }

            match tryIssueTicket session with
            | Some id -> jobJson {| ticket = id |}
            | None -> jobError (RIRateExceeded "Too many pending realtime connections, try again later")
            |> Task.FromResult

        utils.PerformReadJob issue next ctx

type private Access =
    | Root
    | Role of ResolvedEntityRef option * bool * bool

let private access =
    function
    | RTRoot -> Root
    | RTRole r -> Role(r.Ref, r.CanRead, r.Role.IsSome)

type private Scope =
    { Saved: string * int option * Access
      Effective: string * int option * Access
      Language: string
      Theme: string
      Privileged: bool }

let private scope (api: IOzmaDBAPI) =
    let user = api.Request.User
    let identity (u: RequestUser) = u.Name, u.Id, access u.Type

    { Saved = identity user.Saved
      Effective = identity user.Effective
      Language = user.Language
      Theme = user.Theme
      Privileged = api.Request.IsPrivileged }

type private Baseline =
    { Scope: Scope
      Request: UserViewRequest
      RequestKey: string
      Snapshot: Snapshot
      Hash: string
      Rows: string[]
      Page: RealtimePage option }

let private fingerprint row =
    JsonConvert.SerializeObject(row)
    |> Encoding.UTF8.GetBytes
    |> SHA256.HashData
    |> Convert.ToHexString

let private estimatedSize (state: Baseline) =
    let rowSize = if state.Page.IsSome then 288L else 176L
    2048L + int64 state.Rows.Length * rowSize + int64 state.RequestKey.Length * 4L

let private hasRoom (db: DatabaseState) =
    db.BaselinesSize <= guaranteedShare
    || (databaseStates |> Seq.sumBy (fun entry -> entry.Value.BaselinesSize)) < processBudget

let private remember (db: DatabaseState) (state: Baseline) =
    if not (hasRoom db) then
        db.Baselines.Compact 0.1
        state.Snapshot
    else
        let cursor = Guid.NewGuid().ToString("N")

        let opts =
            MemoryCacheEntryOptions(
                Size = Nullable(estimatedSize state),
                SlidingExpiration = Nullable(TimeSpan.FromMinutes 20.)
            )

        db.Baselines.Set(cursor, state, opts) |> ignore

        match db.Baselines.TryGetValue cursor with
        | true, _ ->
            { state.Snapshot with
                Cursor = Some cursor }
        | _ -> state.Snapshot

let initialView (api: IOzmaDBAPI) (req: UserViewRequest) =
    task {
        match! api.UserViews.GetRealtimeView req None with
        | Ok view ->
            let res = view.Entries

            if res.Realtime.Topics.IsEmpty || not view.Tracked then
                return jobJson res
            else
                let snapshot =
                    remember
                        (databaseState api.Request.Context.Realtime)
                        { Scope = scope api
                          Request = req
                          RequestKey = JsonConvert.SerializeObject req
                          Snapshot = res.Realtime
                          Hash = res.Info.Hash
                          Rows = Array.map fingerprint res.Result.Rows
                          Page = view.Page }

                return jobJson { res with Realtime = snapshot }
        | Error error -> return jobError error
    }

type private Advance = { Next: Baseline; Patch: string }

let private advance (previous: Baseline) currentScope (view: RealtimeView) =
    let res = view.Entries
    let values = res.Result.Rows
    let rows = ResizeArray<_>()
    let add i row = rows.Add {| index = i; row = row |}
    let old = previous.Rows

    let hashes, moves =
        match view.Delta, view.Page with
        | Some delta, Some page ->
            let next =
                if values.Length = 0 && delta.Moves.Length = 0 && page.Keys.Length = old.Length then
                    old
                else
                    let result = Array.zeroCreate<string> page.Keys.Length
                    Array.Copy(old, result, min result.Length old.Length)

                    for move in delta.Moves do
                        result.[move.[0]] <- old.[move.[1]]

                    result

            Array.iter2
                (fun i row ->
                    let hash = fingerprint row

                    if next.[i] <> hash then
                        next.[i] <- hash
                        add i row)
                delta.Destinations
                values

            next, delta.Moves
        | _ ->
            let positions = Collections.Generic.Dictionary<string, int>()
            old |> Array.iteri (fun i hash -> positions.[hash] <- i)
            let moves = ResizeArray<int[]>()
            let next = Array.map fingerprint values

            next
            |> Array.iteri (fun i hash ->
                if i >= old.Length || old.[i] <> hash then
                    match positions.TryGetValue hash with
                    | true, source -> moves.Add [| i; source |]
                    | _ -> add i values.[i])

            next, moves.ToArray()

    let patch =
        {| length = hashes.Length
           moves = moves
           rows = rows
           attributes = res.Result.Attributes
           columnAttributes = res.Result.ColumnAttributes
           argumentAttributes = res.Result.ArgumentAttributes |}

    { Next =
        { previous with
            Scope = currentScope
            Snapshot = res.Realtime
            Rows = hashes
            Page = view.Page }
      Patch = JsonConvert.SerializeObject patch }

// Identical pages in multiple tabs may share a refresh, never a cursor. Check both
// the page contents and the revision range: a commit can overlap an initial read.
[<StructuralEquality; NoComparison>]
type private RefreshKey =
    { Feed: Feed
      Scope: Scope
      Request: string
      Hash: string
      Before: Snapshot
      After: Snapshot
      Rows: string[]
      Keys: OzmaDB.SQL.AST.Value[]
      Total: int option }

// Two connections can briefly overlap on the same cursor during a reconnect.
// Move acknowledged sources out of the active budget but let a late reader catch up.
let private acknowledge (db: DatabaseState) (cursor: string) =
    match db.Baselines.TryGetValue cursor with
    | true, (:? Baseline as state) ->
        let opts =
            MemoryCacheEntryOptions(
                Size = Nullable(estimatedSize state),
                AbsoluteExpirationRelativeToNow = Nullable(TimeSpan.FromSeconds 3.)
            )

        db.Recent.Set(cursor, state, opts) |> ignore
        db.Baselines.Remove cursor
    | _ -> ()

let private tryBaseline (db: DatabaseState) (cursor: string) =
    let found =
        match db.Baselines.TryGetValue cursor with
        | true, value -> true, value
        | _ -> db.Recent.TryGetValue cursor

    match found with
    | true, (:? Baseline as state) -> Some state
    | _ -> None

let private inFlight =
    Collections.Concurrent.ConcurrentDictionary<RefreshKey, Lazy<Task<Advance option>>>()

let private share
    (db: DatabaseState)
    (key: RefreshKey)
    (previous: Baseline)
    (ct: CancellationToken)
    (compute: unit -> Task<Advance option>)
    =
    task {
        let work =
            lazy
                (task {
                    match db.Recent.TryGetValue key with
                    | true, (:? Advance as cached) ->
                        OzmaDB.Metrics.realtimeRefreshed "shared" 0
                        return Some cached
                    | _ ->
                        let! result = compute ()

                        match result with
                        | Some change when change.Next.Snapshot = key.After ->
                            let size =
                                estimatedSize previous
                                + estimatedSize change.Next
                                + int64 change.Patch.Length * 2L

                            let opts =
                                MemoryCacheEntryOptions(
                                    Size = Nullable size,
                                    AbsoluteExpirationRelativeToNow = Nullable(TimeSpan.FromSeconds 1.)
                                )

                            db.Recent.Set(key, change, opts) |> ignore
                        | _ -> ()

                        return result
                })

        let actual = inFlight.GetOrAdd(key, work)

        if obj.ReferenceEquals(work, actual) then
            try
                return! work.Value
            finally
                inFlight.TryRemove key |> ignore
        else
            try
                let! result = actual.Value.WaitAsync(ct)
                OzmaDB.Metrics.realtimeRefreshed "shared" 0
                return result
            with :? OperationCanceledException when not ct.IsCancellationRequested ->
                return! compute ()
    }

// Hard limits of one subscription. Each message replaces the subscription of its socket.
let private maxCursors = 256
let private maxTopics = 1800

// A read limit unit pays for this many queries of one refresh.
let private queriesPerReadUnit = 16

// `Snapshot` has the revisions of a successful refresh.
type private Frame =
    { Json: string
      Successor: string option
      Snapshot: Snapshot option }

let private fallbackFrame (cursor: string) =
    { Json = JsonConvert.SerializeObject({| fallback = cursor |})
      Successor = None
      Snapshot = None }

let private isStale (current: Snapshot) (previous: Baseline) =
    previous.Snapshot.Schema = current.Schema
    && previous.Snapshot.Topics
       |> Map.exists (fun key rev ->
           match Map.tryFind key current.Topics with
           | Some latest -> latest < 0L || latest > rev
           | None -> false)

let private revisionsOf (previous: Baseline) (current: Snapshot) =
    previous.Snapshot.Topics
    |> Map.map (fun key _ -> Map.tryFind key current.Topics |> Option.defaultValue -1L)

// State of one `Read`, whose first unit has already been taken.
type private ReadPass() =
    member val Queries = 0 with get, set
    member val AllowedQueries = queriesPerReadUnit with get, set
    member val OutOfQuota = false with get, set
    // The transaction may be aborted.
    member val Failed = false with get, set

let private reserveQuery (pass: ReadPass) (charge: unit -> Task<bool>) =
    task {
        if pass.Queries >= pass.AllowedQueries then
            let! allowed = charge ()

            if allowed then
                pass.AllowedQueries <- pass.AllowedQueries + queriesPerReadUnit
            else
                pass.OutOfQuota <- true

        return not pass.OutOfQuota
    }

// Raises on database errors.
let private refreshOne
    (session: Ticket)
    (db: DatabaseState)
    (api: IOzmaDBAPI)
    (cursor: string)
    (previous: Baseline)
    (pass: ReadPass)
    (charge: unit -> Task<bool>)
    =
    task {
        let identity = scope api
        let req = previous.Request

        let flags =
            req.Flags
            |> Option.map (fun f ->
                { f with
                    DeferRequestLinesNumber = false })

        let page = if identity = previous.Scope then previous.Page else None

        let compute () =
            task {
                pass.Queries <- pass.Queries + 1
                let basis = Some(previous.Snapshot, page)

                match! api.UserViews.GetRealtimeView { req with Flags = flags } basis with
                | Ok view when view.Entries.Info.Hash = previous.Hash -> return Some(advance previous identity view)
                | Ok _ -> return None
                | Error _ ->
                    pass.Failed <- true
                    return None
            }

        let computeReserved () =
            task {
                match! reserveQuery pass charge with
                | true -> return! compute ()
                | false -> return None
            }

        let! change =
            match page with
            | None -> computeReserved ()
            | Some index ->
                let topics = previous.Snapshot.Topics |> Map.keys |> Seq.toArray

                let key =
                    { Feed = session.Feed
                      Scope = identity
                      Request = previous.RequestKey
                      Hash = previous.Hash
                      Before = previous.Snapshot
                      After = session.Feed.Current(topics, checkpoint = api.Request.Context.RealtimeCheckpoint)
                      Rows = previous.Rows
                      Keys = index.Keys
                      Total = index.Total }

                // Reserve outside of the shared work, others must not depend on this quota.
                task {
                    let isShared = fst (db.Recent.TryGetValue key) || inFlight.ContainsKey key

                    let! allowed =
                        if isShared then
                            Task.FromResult true
                        else
                            reserveQuery pass charge

                    if allowed then
                        return! share db key previous api.Request.Context.CancellationToken compute
                    else
                        return None
                }

        match change with
        | None -> return None
        | Some change ->
            let snapshot = remember db change.Next

            if snapshot.Cursor.IsNone then
                return None
            else
                let json =
                    JsonConvert.SerializeObject(
                        {| cursor = cursor
                           realtime = snapshot
                           patch = JRaw(change.Patch) |}
                    )

                return
                    Some
                        { Json = json
                          Successor = snapshot.Cursor
                          Snapshot = Some snapshot }
    }

// Refreshes all cursors of one language and theme in a single context. A failed refresh can abort
// its transaction, so only then the remaining cursors continue in a new one. Cursors left when the
// read quota runs out get fallbacks.
let private refreshBatch
    (logger: ILogger)
    (session: Ticket)
    (db: DatabaseState)
    (schema: int)
    (batch: struct (string * Baseline)[])
    (ct: CancellationToken)
    =
    task {
        let frames =
            batch |> Array.map (fun (struct (cursor, _)) -> cursor, fallbackFrame cursor)

        let struct (_, first) = batch.[0]
        let next = ref 0
        let mutable running = true

        let read (pass: ReadPass) (charge: unit -> Task<bool>) (api: IOzmaDBAPI) =
            task {
                let mutable usable =
                    obj.ReferenceEquals(api.Request.Context.Realtime, session.Feed)
                    && api.Request.User.Saved.Name = session.Owner
                    && api.Request.Context.SchemaVersion = schema

                while usable && next.Value < batch.Length do
                    let index = next.Value
                    let struct (cursor, previous) = batch.[index]
                    next.Value <- index + 1

                    try
                        match! refreshOne session db api cursor previous pass charge with
                        | Some frame -> frames.[index] <- cursor, frame
                        | None -> ()
                    with
                    | IsConcurrentUpdateException e ->
                        // Retried by the caller, starting from this cursor.
                        next.Value <- index
                        raise e
                    | e when not ct.IsCancellationRequested ->
                        logger.LogError(e, "Failed to refresh a realtime view {source}", previous.Request.Source)
                        pass.Failed <- true

                    usable <- not (pass.Failed || pass.OutOfQuota)

                return jobJson ()
            }

        while running do
            let start = next.Value
            let pass = ReadPass()

            try
                do! session.Read first.Scope.Language first.Scope.Theme (read pass) ct
            with e when not ct.IsCancellationRequested ->
                logger.LogError(e, "Failed to refresh realtime views")

            running <- not pass.OutOfQuota && next.Value > start && next.Value < batch.Length

        return frames
    }

[<Struct>]
type private Message =
    | Text of string
    | Invalid
    | Closed

let private receive (socket: WebSocket) (buffer: byte[]) (ct: CancellationToken) =
    task {
        let mutable count = 0
        let mutable result = ValueNone

        while ValueOption.isNone result do
            let! frame = socket.ReceiveAsync(ArraySegment(buffer, count, buffer.Length - count), ct)
            count <- count + frame.Count

            if frame.MessageType = WebSocketMessageType.Close then
                result <- ValueSome Closed
            elif frame.MessageType <> WebSocketMessageType.Text then
                result <- ValueSome Invalid
            elif frame.EndOfMessage then
                result <- ValueSome(Text(Encoding.UTF8.GetString(buffer, 0, count)))
            elif count = buffer.Length then
                result <- ValueSome Invalid

        return ValueOption.get result
    }

type private Subscription =
    { Topics: string[]
      TopicSet: HashSet<string>
      Cursors: string[] }

let private emptySubscription =
    { Topics = [||]
      TopicSet = HashSet()
      Cursors = [||] }

let private tryParseSubscription (message: string) =
    try
        let topics, cursors =
            match JToken.Parse message with
            | :? JArray as topics -> topics.ToObject<string[]>(), [||]
            | :? JObject as obj when obj.["topics"] <> null && obj.["cursors"] <> null ->
                obj.["topics"].ToObject<string[]>(), obj.["cursors"].ToObject<string[]>()
            | _ -> null, null

        let isId (s: string) = not (isNull s) && s.Length = 32

        if
            isNull topics
            || isNull cursors
            || cursors.Length > maxCursors
            || topics.Length > maxTopics
            || not (Array.forall isId topics)
            || not (Array.forall isId cursors)
        then
            None
        else
            Some
                { Topics = topics
                  TopicSet = HashSet topics
                  Cursors = cursors }
    with
    | :? JsonException
    | :? ArgumentException -> None

let private closeTimeout = TimeSpan.FromSeconds 10.

// `stop` ends the session, `abort` kills the connection. Cancelling a pending socket operation aborts
// the socket, so only `abort` is used for those to be able to send a close frame.
let private stream
    (logger: ILogger)
    (socket: WebSocket)
    (session: Ticket)
    (reconcileSeconds: int)
    (stop: CancellationTokenSource)
    (abort: CancellationToken)
    =
    task {
        let ct = stop.Token
        let db = databaseState session.Feed
        let signal = Channel.CreateBounded<unit>(1)
        let notify () = signal.Writer.TryWrite(()) |> ignore
        let subscription = ref emptySubscription
        let status = ref WebSocketCloseStatus.NormalClosure

        // External SQL and commits on other processes don't touch this feed. Stagger
        // full HTTP rechecks across sockets. Coalesce ticks with pending notifications
        // and keep all sends on the single writer, even during a slow refresh.
        let reconcile = ref 0

        let interval =
            if reconcileSeconds <= 0 then
                Timeout.Infinite
            else
                1000 * min 900 reconcileSeconds

        let reconcileTick _ =
            let current = Volatile.Read(&subscription.contents)

            if current.Topics.Length > 0 || current.Cursors.Length > 0 then
                Interlocked.Exchange(&reconcile.contents, 1) |> ignore
                notify ()

        let firstTick =
            if interval = Timeout.Infinite then
                Timeout.Infinite
            else
                Random.Shared.Next(interval * 4 / 5, interval)

        use _timer = new Timer(TimerCallback reconcileTick, null, firstTick, interval)

        // Runs on the committing request's thread for every open socket.
        use _subscription =
            session.Feed.Changed.Subscribe(fun changes ->
                match changes with
                | None -> notify ()
                | Some ids ->
                    if ids |> Set.exists (Volatile.Read(&subscription.contents).TopicSet.Contains) then
                        notify ())

        let reader =
            task {
                let buffer = Array.zeroCreate<byte> 73728
                let mutable reading = true

                let reject () =
                    status.Value <- WebSocketCloseStatus.PolicyViolation
                    stop.Cancel()

                try
                    try
                        while reading do
                            match! receive socket buffer abort with
                            | Closed -> reading <- false
                            // The close frame has been sent, wait for the answer.
                            | _ when ct.IsCancellationRequested -> ()
                            | Invalid -> reject ()
                            | Text message ->
                                match tryParseSubscription message with
                                | None -> reject ()
                                | Some parsed ->
                                    Volatile.Write(&subscription.contents, parsed)
                                    notify ()
                    with
                    | :? OperationCanceledException
                    | :? WebSocketException -> ()
                finally
                    stop.Cancel()
            }

        let send (json: string) =
            socket.SendAsync(ArraySegment(Encoding.UTF8.GetBytes json), WebSocketMessageType.Text, true, abort)

        let writer =
            task {
                // One outstanding patch per cursor. The next subscription acknowledges
                // application and compares its new baseline with the latest revisions.
                let mutable sent: Map<string, string option> = Map.empty
                // Revisions at which this connection has already answered a cursor. Removing the cursor
                // from the subscription and adding it back must not repeat the query.
                let answered = Dictionary<string, Map<string, int64>>()

                try
                    try
                        while not ct.IsCancellationRequested do
                            let! _ = signal.Reader.ReadAsync(ct)
                            let current = Volatile.Read(&subscription.contents)
                            let recheck = Interlocked.Exchange(&reconcile.contents, 0) <> 0
                            let snapshot = session.Feed.Current current.Topics

                            let topics =
                                if recheck then
                                    Map.map (fun _ _ -> -1L) snapshot.Topics
                                else
                                    snapshot.Topics

                            do!
                                send (
                                    JsonConvert.SerializeObject(
                                        {| schema = snapshot.Schema
                                           topics = topics |}
                                    )
                                )

                            let active = Set.ofArray current.Cursors
                            // Keep the source for reconnects until the client actually adopts its successor.
                            for KeyValue(cursor, successor) in sent do
                                if not (active.Contains cursor) && Option.exists active.Contains successor then
                                    acknowledge db cursor

                            sent <- Map.filter (fun cursor _ -> active.Contains cursor) sent

                            let stale = ResizeArray<struct (string * Baseline)>()

                            for cursor in active do
                                if not (sent.ContainsKey cursor) then
                                    match tryBaseline db cursor with
                                    | _ when recheck ->
                                        // Never diff against a history that may omit external changes.
                                        sent <- Map.add cursor None sent
                                        do! send (fallbackFrame cursor).Json
                                    | Some previous when (let name, _, _ = previous.Scope.Saved in name = session.Owner) ->
                                        if isStale snapshot previous then
                                            match answered.TryGetValue cursor with
                                            | true, revisions when revisions = revisionsOf previous snapshot ->
                                                sent <- Map.add cursor None sent
                                                do! send (fallbackFrame cursor).Json
                                            | _ -> stale.Add(struct (cursor, previous))
                                    | _ ->
                                        sent <- Map.add cursor None sent
                                        do! send (fallbackFrame cursor).Json

                            for _, batch in
                                stale
                                |> Seq.groupBy (fun (struct (_, previous)) ->
                                    struct (previous.Scope.Language, previous.Scope.Theme)) do
                                let batch = Seq.toArray batch
                                let! frames = refreshBatch logger session db snapshot.Schema batch ct

                                for struct (cursor, previous), (_, frame) in Seq.zip batch frames do
                                    let refreshed = Option.defaultValue snapshot frame.Snapshot
                                    answered.[cursor] <- revisionsOf previous refreshed
                                    sent <- Map.add cursor frame.Successor sent
                                    do! send frame.Json

                            // Expired and acknowledged baselines can't be queried anyway.
                            if answered.Count > 2 * maxCursors then
                                for cursor in Seq.toArray answered.Keys do
                                    if (tryBaseline db cursor).IsNone then
                                        answered.Remove cursor |> ignore

                            if current.Cursors.Length > 0 then
                                do! Task.Delay(150, ct)
                    with
                    | :? OperationCanceledException when ct.IsCancellationRequested -> ()
                    | :? WebSocketException -> ()
                    | e ->
                        logger.LogError(e, "Realtime connection failed")
                        status.Value <- WebSocketCloseStatus.InternalServerError
                finally
                    stop.Cancel()

                match socket.State with
                | WebSocketState.Open
                | WebSocketState.CloseReceived -> do! socket.CloseOutputAsync(status.Value, null, abort)
                | _ -> ()
            }

        do! Task.WhenAll(reader :> Task, writer :> Task)
    }

let connect: HttpHandler =
    fun next ctx ->
        task {
            if not ctx.WebSockets.IsWebSocketRequest then
                return! RequestErrors.BAD_REQUEST "WebSocket required" next ctx
            else
                let logger = ctx.GetLogger "OzmaDB.HTTP.Realtime"
                use! socket = ctx.WebSockets.AcceptWebSocketAsync()
                use abort = CancellationTokenSource.CreateLinkedTokenSource(ctx.RequestAborted)
                abort.CancelAfter closeTimeout

                try
                    let! message = receive socket (Array.zeroCreate 32) abort.Token

                    let session =
                        match message with
                        | Text id -> takeTicket id
                        | _ -> None

                    let remaining =
                        match session with
                        | Some session -> min (TimeSpan.FromMinutes 15.) (session.Expires - DateTimeOffset.UtcNow)
                        | None -> TimeSpan.Zero

                    match session with
                    | Some session when remaining > TimeSpan.Zero ->
                        abort.CancelAfter Timeout.InfiniteTimeSpan
                        use stop = CancellationTokenSource.CreateLinkedTokenSource(abort.Token)
                        use _ = stop.Token.Register(fun () -> abort.CancelAfter closeTimeout)
                        stop.CancelAfter remaining
                        let config = ctx.GetService<IConfiguration>()
                        let seconds = config.GetValue("OzmaDB:Realtime:ReconcileSeconds", 300)
                        do! stream logger socket session seconds stop abort.Token
                    | _ -> do! socket.CloseAsync(WebSocketCloseStatus.PolicyViolation, "Invalid ticket", abort.Token)
                with
                | :? OperationCanceledException
                | :? WebSocketException -> ()
                // The response has already started, so the usual error handler can't be used.
                | e -> logger.LogError(e, "Realtime connection failed")

                return Some ctx
        }
