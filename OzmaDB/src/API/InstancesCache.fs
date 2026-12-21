module OzmaDB.API.InstancesCache

open System
open System.Threading.Tasks
open System.Collections.Concurrent
open Microsoft.Extensions.Logging
open FluidCaching

open OzmaDB.OzmaUtils
open OzmaDB.EventLogger
open OzmaDB.Operations.Preload
open OzmaDB.API.ContextCache
open OzmaDB.API.JavaScript

type InstancesCacheParams =
    { LoggerFactory: ILoggerFactory
      Preload: Preload
      AllowAutoMark: bool
      EventLogger: EventLogger
      JSHostSettings: JSHostSettings }

type InstancesCacheStore(cacheParams: InstancesCacheParams) =
    let hashedPreload = HashedPreload cacheParams.Preload
    // Live sockets can outlast eviction of a compiled context.
    let knownConnections = ConcurrentDictionary<string, Realtime.Feed>()

    // FIXME: random values
    let instancesMemCache =
        FluidCache<ContextCacheStore>(
            16,
            TimeSpan.FromSeconds(60.0),
            TimeSpan.FromSeconds(60.0 * 60.0),
            (fun () -> DateTime.Now)
        )

    let instancesMemIndex =
        instancesMemCache.AddIndex("ByConnectionString", (fun entry -> entry.ConnectionString))

    let createInstance (connectionString: string) =
        let cacheParams =
            { ConnectionString = connectionString
              AllowAutoMark = cacheParams.AllowAutoMark
              LoggerFactory = cacheParams.LoggerFactory
              Preload = hashedPreload
              EventLogger = cacheParams.EventLogger
              JSHostSettings = cacheParams.JSHostSettings }

        let feed = knownConnections.GetOrAdd(connectionString, (fun _ -> Realtime.Feed()))
        Task.FromResult <| ContextCacheStore(cacheParams, feed)

    let instanceCreator = ItemCreator createInstance

    member this.GetContextCache(connectionString: string) =
        instancesMemIndex.GetItem(connectionString, instanceCreator)

    member this.KnownConnectionStrings = knownConnections.Keys :> seq<string>

    member this.Clear() = instancesMemCache.Clear()
