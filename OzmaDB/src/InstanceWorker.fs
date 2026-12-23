/// Shared polling loop for background workers that serve every instance.
module OzmaDB.InstanceWorker

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Tasks
open Microsoft.Extensions.Logging
open Npgsql

open OzmaDB.OzmaUtils
open OzmaDB.API.InstancesCache
open OzmaDB.HTTP.Utils

let private maxFailureDelaySeconds = 60.0

let private discoverConnectionStrings
    (instancesSource: IInstancesSource)
    (cancellationToken: CancellationToken)
    : Task<Set<string>> =
    task {
        let! sourceInstances = instancesSource.GetAllInstances(cancellationToken)
        let instances = Seq.toArray sourceInstances

        try
            return
                instances
                |> Seq.map (fun instance -> instanceConnectionString instance instancesSource.SetExtraConnectionOptions)
                |> Set.ofSeq
        finally
            for instance in instances do
                instance.Dispose()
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

/// Runs `processInstance` for every enabled instance until cancelled. A failing instance is retried
/// with a growing delay and does not affect the others.
let runInstanceWorker
    (logger: ILogger)
    (instancesCache: InstancesCacheStore)
    (instancesSource: IInstancesSource)
    (pollDelay: TimeSpan)
    (processInstance: string -> CancellationToken -> Task<int>)
    (cancellationToken: CancellationToken)
    : Task =
    task {
        // Consecutive failures and the time of the next attempt.
        let failures = Dictionary<string, struct (int * DateTime)>()

        let processOne (connectionString: string) : Task<int> =
            task {
                try
                    let! processed = processInstance connectionString cancellationToken
                    ignore <| failures.Remove(connectionString)
                    return processed
                with
                | :? OperationCanceledException when cancellationToken.IsCancellationRequested -> return 0
                | e ->
                    let count =
                        match failures.TryGetValue(connectionString) with
                        | (true, struct (count, _)) -> count + 1
                        | (false, _) -> 1

                    let delay = min maxFailureDelaySeconds (Math.Pow(2.0, float (min count 10)))
                    failures.[connectionString] <- struct (count, DateTime.UtcNow.AddSeconds(delay))

                    logger.LogError(
                        e,
                        "Worker failed for instance {instance}, next attempt in {delay}s",
                        describeConnection connectionString,
                        delay
                    )

                    if isOutdatedSchemaException e then
                        try
                            // Loading the context migrates system tables.
                            let! cache = instancesCache.GetContextCache(connectionString)
                            use! _ctx = cache.GetCache(cancellationToken)
                            ()
                        with e ->
                            logger.LogError(
                                e,
                                "Failed to migrate instance {instance}",
                                describeConnection connectionString
                            )

                    return 0
            }

        while not cancellationToken.IsCancellationRequested do
            try
                let mutable totalProcessed = 0
                let! connectionStrings = discoverConnectionStrings instancesSource cancellationToken

                for removed in failures.Keys |> Seq.filter (connectionStrings.Contains >> not) |> Seq.toArray do
                    ignore <| failures.Remove(removed)

                for connectionString in connectionStrings do
                    let isDelayed =
                        match failures.TryGetValue(connectionString) with
                        | (true, struct (_, nextAttempt)) -> nextAttempt > DateTime.UtcNow
                        | (false, _) -> false

                    if not isDelayed then
                        let! processed = processOne connectionString
                        totalProcessed <- totalProcessed + processed

                if totalProcessed = 0 then
                    do! Task.Delay(pollDelay, cancellationToken)
            with
            | :? OperationCanceledException when cancellationToken.IsCancellationRequested -> ()
            | e ->
                logger.LogError(e, "Failed to poll instances")
                // Cancellation is handled by the loop condition.
                do! Task.WhenAny(Task.Delay(pollDelay, cancellationToken)) :> Task
    }
