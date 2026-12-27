module OzmaDB.API.InstancesCache

open System
open System.Threading.Tasks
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
      MainFieldSearchIndexes: bool
      VersionCheckInterval: TimeSpan
      EventLogger: EventLogger
      JSHostSettings: JSHostSettings }

type InstancesCacheStore(cacheParams: InstancesCacheParams) =
    let hashedPreload = HashedPreload cacheParams.Preload
    // Live sockets can outlast eviction of a compiled context.
    let feeds = Realtime.FeedRegistry()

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
              MainFieldSearchIndexes = cacheParams.MainFieldSearchIndexes
              VersionCheckInterval = cacheParams.VersionCheckInterval
              LoggerFactory = cacheParams.LoggerFactory
              Preload = hashedPreload
              EventLogger = cacheParams.EventLogger
              JSHostSettings = cacheParams.JSHostSettings }

        Task.FromResult <| ContextCacheStore(cacheParams, feeds.Get connectionString)

    let instanceCreator = ItemCreator createInstance

    member this.GetContextCache(connectionString: string) =
        instancesMemIndex.GetItem(connectionString, instanceCreator)

    member this.Clear() = instancesMemCache.Clear()
