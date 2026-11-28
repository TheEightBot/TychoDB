using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Shouldly;
using TychoDB;
using static TychoDB.UnitTests.StoreFixture;

namespace TychoDB.UnitTests;

/// <summary>
/// Proves <c>Connect</c>, <c>Disconnect</c>, <c>Dispose</c> and <c>Backup</c> take the
/// connection gate like every other operation: they wait for the operation in progress
/// instead of closing the connection under it, and leave no operation waiting for good.
/// Also proves a store takes one connected instance in a process: a second instance's
/// <c>Connect</c> throws at once, also through a symbolic link, and <c>Disconnect</c>,
/// <c>Dispose</c>, a failed <c>Connect</c> and the collection of a dropped instance free
/// the store, while an instance that never connects does not hold it.
/// </summary>
[TestClass]
public class ConnectionLifecycleTests
{
    [TestMethod]
    public async Task ConcurrentConnects_OpenOneConnection()
    {
        var (path, dbName) = NewDbPath();

        using var db = BuildDb(path, dbName);

        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(db.Connect)));

        await db.WriteObjectsAsync(Items(), x => x.Key);
        (await db.CountObjectsAsync<Item>()).ShouldBe(100);
    }

    [TestMethod]
    public async Task Disconnect_DuringOperations_LeavesAnInstanceThatReconnects()
    {
        const int rows = 5_000;

        var dbFile = await SeedLegacyStore(rows);
        var (path, dbName) = Split(dbFile);

        using var db = await ReopenDb(path, dbName).ConnectAsync();

        foreach (int delay in new[] { 0, 1, 2, 5, 10 })
        {
            var reads = StartReads(db);

            await Task.Delay(delay);
            db.Disconnect();

            (await Task.WhenAll(reads)).ShouldAllBe(count => count == rows || count == -1);

            db.Connect();
            (await db.CountObjectsAsync<Item>()).ShouldBe(rows);
        }
    }

    [TestMethod]
    public async Task Dispose_WithOperationsWaiting_LeavesNoneOfThemHanging()
    {
        const int rows = 5_000;

        var dbFile = await SeedLegacyStore(rows);
        var (path, dbName) = Split(dbFile);

        foreach (int delay in new[] { 0, 1, 2, 5, 10 })
        {
            var db = await ReopenDb(path, dbName).ConnectAsync();
            var reads = StartReads(db);

            await Task.Delay(delay);
            db.Dispose();

            (await Task.WhenAll(reads).WaitAsync(TimeSpan.FromSeconds(30)))
                .ShouldAllBe(count => count == rows || count == -1);
        }
    }

    [TestMethod]
    public async Task Operations_AfterDispose_ThrowObjectDisposed()
    {
        var (path, dbName) = NewDbPath();

        var db = await BuildDb(path, dbName).ConnectAsync();
        db.Dispose();

        Should.Throw<ObjectDisposedException>(() => db.Connect());
        await Should.ThrowAsync<ObjectDisposedException>(async () => await db.ConnectAsync());
        await Should.ThrowAsync<ObjectDisposedException>(async () => await db.CountObjectsAsync<Item>());
    }

#if !ENCRYPTED
    [DataTestMethod]
    [DataRow(true)]
    [DataRow(false)]
    public async Task Backup_CopiesTheStore(bool persistConnection)
    {
        var dbFile = await SeedLegacyStore();
        var (path, dbName) = Split(dbFile);

        using var db = await ReopenDb(path, dbName, persistConnection: persistConnection).ConnectAsync();
        using var destination = new SqliteConnection("Data Source=:memory:");
        destination.Open();

        db.Backup(destination);

        using var command = destination.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM JsonValue";
        command.ExecuteScalar().ShouldBe(100L);
    }
#endif

    [DataTestMethod]
    [DataRow(true)]
    [DataRow(false)]
    public async Task Connect_OfASecondInstance_ThrowsAtOnce_AndLeavesTheFirstServing(bool persistConnection)
    {
        var dbFile = await SeedLegacyStore();
        var (path, dbName) = Split(dbFile);

        using var db = await ReopenDb(path, dbName, persistConnection, useConnectionPooling: persistConnection).ConnectAsync();
        using var other = ReopenDb(path, dbName, persistConnection, useConnectionPooling: persistConnection);

        var timer = Stopwatch.StartNew();

        Should.Throw<TychoException>(() => other.Connect());
        await Should.ThrowAsync<TychoException>(async () => await other.ConnectAsync());

        timer.Elapsed.ShouldBeLessThan(TimeSpan.FromSeconds(5));
        await AssertLookup(db);
        (await db.CountObjectsAsync<Item>()).ShouldBe(100);
    }

    [TestMethod]
    public async Task Connect_ThroughASymbolicLink_SeesTheStoreItPointsAt()
    {
        if (OperatingSystem.IsWindows())
        {
            Assert.Inconclusive("Creating a symbolic link needs a privilege on Windows.");
        }

        var dbFile = await SeedLegacyStore();
        var (path, dbName) = Split(dbFile);
        var linkName = $"{Guid.NewGuid()}.db";

        File.CreateSymbolicLink(Path.Combine(path, linkName), dbFile);

        using (await ReopenDb(path, dbName, persistConnection: false, useConnectionPooling: false).ConnectAsync())
        {
            Should.Throw<TychoException>(() => ReopenDb(path, linkName, persistConnection: false, useConnectionPooling: false).Connect());
        }

        using (await ReopenDb(path, linkName, persistConnection: false, useConnectionPooling: false).ConnectAsync())
        {
            Should.Throw<TychoException>(() => ReopenDb(path, dbName, persistConnection: false, useConnectionPooling: false).Connect());
        }
    }

    [TestMethod]
    public async Task DisconnectAndDispose_FreeTheStore()
    {
        var dbFile = await SeedLegacyStore();
        var (path, dbName) = Split(dbFile);

        using var db = await ReopenDb(path, dbName).ConnectAsync();
        using var other = ReopenDb(path, dbName);

        Should.Throw<TychoException>(() => other.Connect());

        await db.DisconnectAsync();
        SqliteConnection.ClearAllPools();

        await other.ConnectAsync();
        await AssertLookup(other);
        Should.Throw<TychoException>(() => db.Connect());

        other.Dispose();
        SqliteConnection.ClearAllPools();

        db.Connect();
        await AssertLookup(db);
    }

    [TestMethod]
    public async Task Connect_ThatFails_FreesTheStore()
    {
        var (path, dbName) = NewDbPath();
        var dbFile = Path.Combine(path, dbName);

        File.WriteAllText(dbFile, new string('x', 8192));

        using var db = ReopenDb(path, dbName);

        Should.Throw<Exception>(() => db.Connect()).ShouldNotBeOfType<TychoException>();

        File.Delete(dbFile);

        using var other = await ReopenDb(path, dbName).ConnectAsync();

        await other.WriteObjectAsync(new Item { Key = "item-new", Group = "G0", Seq = 1 }, x => x.Key);
        (await other.CountObjectsAsync<Item>()).ShouldBe(1);
    }

    [TestMethod]
    public async Task Instance_ThatNeverConnects_DoesNotHoldTheStore()
    {
        var dbFile = await SeedLegacyStore();
        var (path, dbName) = Split(dbFile);

        var bystander = ReopenDb(path, dbName);

        using var db = await ReopenDb(path, dbName).ConnectAsync();

        bystander.Dispose();

        Should.Throw<TychoException>(() => ReopenDb(path, dbName).Connect());
        await AssertLookup(db);
    }

    [TestMethod]
    public async Task Instance_DroppedWithoutDispose_FreesTheStoreOnceCollected()
    {
        var dbFile = await SeedLegacyStore();
        var (path, dbName) = Split(dbFile);

        ConnectAndDrop(path, dbName);

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        using var db = await ReopenDb(path, dbName, persistConnection: false, useConnectionPooling: false).ConnectAsync();

        await AssertLookup(db);
    }

    /// <summary>
    /// Reads that run to their end when they have the gate first, and fail as a call on a
    /// closed instance does when they do not.
    /// </summary>
    private static List<Task<int>> StartReads(Tycho db)
        => Enumerable.Range(0, 4)
            .Select(_ => Task.Run(async () =>
            {
                try
                {
                    return (await db.ReadObjectsAsync<Item>()).Count();
                }
                catch (Exception ex) when (ex is TychoException or ArgumentNullException or ObjectDisposedException)
                {
                    return -1;
                }
            }))
            .ToList();

    [DataTestMethod]
    [DataRow(true)]
    [DataRow(false)]
    public async Task RebuildCache_AfterADispose_WritesToTheNewFile(bool persistConnection)
    {
        var (path, dbName) = NewDbPath();
        var dbFile = Path.Combine(path, dbName);

        using (var db = NewInstance(path, dbName, persistConnection, rebuildCache: false).Connect())
        {
            await db.WriteObjectAsync(new Item { Key = "item-old", Group = "G0", Seq = 1 }, x => x.Key);
        }

        using (var db = NewInstance(path, dbName, persistConnection, rebuildCache: true).Connect())
        {
            (await db.CountObjectsAsync<Item>()).ShouldBe(0);

            await db.WriteObjectAsync(new Item { Key = "item-new", Group = "G0", Seq = 2 }, x => x.Key);
        }

        File.Exists(dbFile).ShouldBeTrue();
        ReadScalar(dbFile, "SELECT COUNT(*) FROM JsonValue").ShouldBe(1);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ConnectAndDrop(string path, string dbName)
        => ReopenDb(path, dbName, persistConnection: false, useConnectionPooling: false).Connect();

    private static Tycho NewInstance(string path, string dbName, bool persistConnection, bool rebuildCache)
    {
#if ENCRYPTED
        return new Tycho(path, Serializer, dbName, DbPassword, persistConnection: persistConnection, rebuildCache: rebuildCache, requireTypeRegistration: false);
#else
        return new Tycho(path, Serializer, dbName, persistConnection: persistConnection, rebuildCache: rebuildCache, requireTypeRegistration: false);
#endif
    }
}
