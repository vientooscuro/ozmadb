// Run with dotnet fsi --lib:<host build output> after a host-native build.
#r "Npgsql.dll"
#r "OzmaDB.dll"

open System
open System.Runtime.CompilerServices
open OzmaDB.OzmaQL.AST
open OzmaDB.Operations.Changes
open OzmaDB.API.Realtime

let check message ok =
    if not ok then
        failwith message

let connection host database password =
    $"Host={host};Port=5432;Username=ozma;Database={database};Password={password}"

let entity =
    { Schema = OzmaQLName "usr"
      Name = OzmaQLName "orders" }

let publish version (feed: Feed) =
    let changes = ChangeSet(fun _ -> None)
    changes.Invalidate entity
    feed.Publish(version, changes)

let collect () =
    for _ in 1..3 do
        GC.Collect()
        GC.WaitForPendingFinalizers()

let registry = FeedRegistry()
let feed = registry.Get(connection "db" "one" "old")

check "Credentials must not split a feed" (obj.ReferenceEquals(feed, registry.Get(connection "DB" "one" "new")))
check "Databases must not share a feed" (not (obj.ReferenceEquals(feed, registry.Get(connection "db" "two" "old"))))

// Only a listener is left, like an open socket after the eviction of its store.
[<MethodImpl(MethodImplOptions.NoInlining)>]
let addMany () =
    for i in 1..100 do
        registry.Get(connection "db" $"unused{i}" "") |> ignore

addMany ()
collect ()
check "A referenced feed must survive" (obj.ReferenceEquals(feed, registry.Get(connection "db" "one" "new")))
let another = registry.Get(connection "db" "three" "")
check $"Unused feeds must be evicted, {registry.Count} left" (registry.Count < 10)

feed.Migrate 5
let before = feed.Snapshot(5, [ entity ])
let topic = Seq.exactlyOne before.Topics.Keys
let notified = ResizeArray<Set<string> option>()
let subscription = feed.Changed.Subscribe notified.Add

publish 5 feed
check "A commit must notify" (List.ofSeq notified = [ Some(Set.singleton topic) ])
notified.Clear()

// A re-created store loads the version the feed already has.
feed.Migrate 5
check "The same version must not reset topics" (notified.Count = 0 && feed.Current([| topic |]).Topics.[topic] = 1L)

// A re-created store finds a version which another process has set.
feed.Migrate 6
check "A new version must notify" (List.ofSeq notified = [ None ] && feed.Current([||]).Schema = 6)
check "Old topics must be unknown" (feed.Current([| topic |]).Topics.[topic] = -1L)

let next = feed.Snapshot(6, [ entity ]).Topics |> Map.keys |> Seq.exactlyOne
feed.Migrate(6, force = true)
check "A recreated database must reset topics" (feed.Current([| next |]).Topics.[next] = -1L)

GC.KeepAlive(struct (another, subscription))
printfn "Feed checks passed"
