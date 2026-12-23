module OzmaDB.OutboxWorker

open System
open System.Data
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging

open OzmaDB.OzmaUtils
open OzmaDB.Exception
open OzmaDB.OzmaQL.AST
open OzmaDB.API.Types
open OzmaDB.API.Request
open OzmaDB.API.API
open OzmaDB.API.InstancesCache
open OzmaDB.HTTP.Utils
open OzmaDB.InstanceWorker
open OzmaDB.Connection
open OzmaDB.SQL.Query
open OzmaDB.Outbox.HTTP
open OzmaDB.Outbox.Queue

[<NoComparison; NoEquality>]
type OutboxWorkerSettings =
    { PollDelayMs: int
      MaxBatchPerConnection: int }

let defaultOutboxWorkerSettings =
    { PollDelayMs = 1000
      MaxBatchPerConnection = 64 }

type OutboxWorker
    (
        loggerFactory: ILoggerFactory,
        instancesCache: InstancesCacheStore,
        instancesSource: IInstancesSource,
        httpPolicy: OutboundHttpPolicy,
        settings: OutboxWorkerSettings
    ) =
    inherit BackgroundService()

    let logger = loggerFactory.CreateLogger<OutboxWorker>()

    let pollDelay: TimeSpan =
        TimeSpan.FromMilliseconds(int64 (max 100 settings.PollDelayMs))

    let maxBatchPerConnection = max 1 settings.MaxBatchPerConnection
    let httpPolicy = normalizePolicy httpPolicy

    let leaseSeconds = max 1 httpPolicy.MaxTimeoutMs / 1000 + 60
    let maxPersistAttempts = 5

    // Queue bookkeeping runs in short transactions of its own, so that no transaction stays open
    // during the HTTP call and an unrelated conflict can't roll a finished delivery back.
    let withQueueTransaction
        (connectionString: string)
        (cancellationToken: CancellationToken)
        (f: QueryConnection -> Task<'a>)
        =
        openAndCheckTransaction loggerFactory connectionString IsolationLevel.ReadCommitted cancellationToken
        <| fun trans ->
            task {
                try
                    let! ret = f trans.Connection.Query
                    let! _ = trans.Commit(cancellationToken)
                    return ret
                finally
                    (trans.Connection :> IDisposable).Dispose()
            }

    // The request is already sent, so losing its outcome means sending it again: retry, and don't stop on shutdown.
    let persistOutcome
        (connectionString: string)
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
                        withQueueTransaction connectionString cts.Token (fun query ->
                            task {
                                do! f query cts.Token
                                return ()
                            })

                    result <- Some true
                with e ->
                    if attempt >= maxPersistAttempts then
                        logger.LogCritical(
                            e,
                            "Failed to save the delivery outcome of outbox message {id}, it will be sent again",
                            messageId
                        )

                        result <- Some false
                    else
                        logger.LogWarning(
                            e,
                            "Failed to save the delivery outcome of outbox message {id}, retrying",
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
        (cancellationToken: CancellationToken)
        : Task =
        task {
            match claimed.CallbackSchema, claimed.CallbackName with
            | Some schemaName, Some actionName ->
                try
                    let! cache = instancesCache.GetContextCache(connectionString)
                    use! ctx = cache.GetCache(cancellationToken)

                    let reqParams =
                        { Context = ctx
                          UserName = "__outbox_worker"
                          IsRoot = true
                          CanRead = true
                          Language = "en"
                          Theme = "default"
                          Quota = { MaxSize = None; MaxUsers = None } }

                    let! rctx = RequestContext.Create(reqParams)
                    let api = OzmaDBAPI(rctx)

                    let args =
                        match claimed.CallbackArgs with
                        | Some raw when not (String.IsNullOrWhiteSpace raw) ->
                            try
                                Newtonsoft.Json.Linq.JObject.Parse raw
                            with _ ->
                                Newtonsoft.Json.Linq.JObject()
                        | _ -> Newtonsoft.Json.Linq.JObject()

                    // The answer itself: parsed JSON when the body is JSON, raw text otherwise.
                    let bodyToken: Newtonsoft.Json.Linq.JToken =
                        if String.IsNullOrWhiteSpace body then
                            Newtonsoft.Json.Linq.JValue.CreateNull() :> Newtonsoft.Json.Linq.JToken
                        else
                            try
                                Newtonsoft.Json.Linq.JToken.Parse body
                            with _ ->
                                Newtonsoft.Json.Linq.JValue(body) :> Newtonsoft.Json.Linq.JToken

                    args.["ok"] <- Newtonsoft.Json.Linq.JValue(Option.isNone deliveryError)
                    args.["messageId"] <- Newtonsoft.Json.Linq.JValue(claimed.Id)
                    args.["url"] <- Newtonsoft.Json.Linq.JValue(claimed.Url)
                    args.["body"] <- bodyToken

                    args.["status"] <-
                        match status with
                        | Some code -> Newtonsoft.Json.Linq.JValue(code) :> Newtonsoft.Json.Linq.JToken
                        | None -> Newtonsoft.Json.Linq.JValue.CreateNull() :> Newtonsoft.Json.Linq.JToken

                    args.["error"] <-
                        match deliveryError with
                        | Some err -> Newtonsoft.Json.Linq.JValue(err) :> Newtonsoft.Json.Linq.JToken
                        | None -> Newtonsoft.Json.Linq.JValue.CreateNull() :> Newtonsoft.Json.Linq.JToken

                    let actionRef =
                        { Schema = OzmaQLName schemaName
                          Name = OzmaQLName actionName }
                        : ResolvedEntityRef

                    let! actionResult = api.Actions.RunAction { Action = actionRef; Args = Some args }

                    let callbackError =
                        match actionResult with
                        | Ok _ -> None
                        | Error err ->
                            let message = sprintf "%O" err

                            logger.LogWarning(
                                "Outbox callback {schema}.{name} failed for message {id}: {error}",
                                schemaName,
                                actionName,
                                claimed.Id,
                                message
                            )

                            Some message

                    do!
                        recordCallbackOutcome
                            ctx.Transaction.Connection.Query
                            claimed.Id
                            callbackError
                            cancellationToken

                    let! commitResult = ctx.Commit()

                    match commitResult with
                    | Ok() -> ()
                    | Error err ->
                        logger.LogError(
                            "Failed to commit outbox callback for message {id}: {error}",
                            claimed.Id,
                            err.LogMessage
                        )
                with e ->
                    logger.LogError(e, "Unhandled exception in outbox callback for message {id}", claimed.Id)
            | _ -> ()
        }

    let processOneConnection (connectionString: string) (cancellationToken: CancellationToken) : Task<int> =
        task {
            let mutable processed = 0
            let mutable shouldContinue = true

            while shouldContinue
                  && processed < maxBatchPerConnection
                  && not cancellationToken.IsCancellationRequested do
                let! maybeClaimed =
                    withQueueTransaction connectionString cancellationToken (fun query ->
                        tryClaimDueOutboxMessage query leaseSeconds cancellationToken)

                match maybeClaimed with
                | None -> shouldContinue <- false
                | Some claimed ->
                    let request =
                        { Method = claimed.Method
                          Url = claimed.Url
                          Headers = claimed.Headers
                          Body = claimed.Body
                          TimeoutMs = claimed.TimeoutMs
                          Retries = Some 0
                          RetryBaseDelayMs = Some claimed.RetryBaseDelayMs }

                    let! sendResult =
                        task {
                            try
                                let! response = dispatchHttp httpPolicy request cancellationToken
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
                        | Ok response when response.Status >= 200 && response.Status < 300 ->
                            let persist query cancellationToken =
                                completeClaimedOutboxMessage
                                    query
                                    claimed.Id
                                    response.Status
                                    response.Body
                                    cancellationToken

                            (persist, Some(Some response.Status, response.Body, None))
                        | Ok response ->
                            let bodyPreview =
                                if String.IsNullOrEmpty(response.Body) then ""
                                elif response.Body.Length <= 600 then response.Body
                                else response.Body.Substring(0, 600)

                            sprintf "HTTP %d from %s: %s" response.Status response.Url bodyPreview
                            |> failed (Some response.Status) response.Body
                        | Error err -> failed None "" err

                    let! persisted = persistOutcome connectionString claimed.Id persist

                    if persisted then
                        processed <- processed + 1

                        match callbackOutcome with
                        | Some(status, body, deliveryError) ->
                            do! runDeliveryCallback connectionString claimed status body deliveryError cancellationToken
                        | None -> ()
                    else
                        shouldContinue <- false

            return processed
        }

    override this.ExecuteAsync(cancellationToken: CancellationToken) : Task =
        task {
            if not httpPolicy.Enabled then
                logger.LogWarning("Outbox worker is started while outbound HTTP is disabled")

            do! runInstanceWorker logger instancesCache instancesSource pollDelay processOneConnection cancellationToken
        }
