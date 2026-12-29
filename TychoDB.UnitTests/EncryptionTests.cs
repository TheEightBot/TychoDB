using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Shouldly;
using static TychoDB.UnitTests.StoreFixture;

namespace TychoDB.UnitTests;

/// <summary>
/// Encrypting, decrypting and re-keying a store, and the copy <c>Backup</c> writes, on the
/// engine of the configuration under test. The engine without encryption has to refuse a
/// password instead of writing an unencrypted file.
/// </summary>
[TestClass]
public class EncryptionTests
{
    private const string Password = "x'5EC2E75EC2E75EC2E75EC2E75EC2E75EC2E75EC2E75EC2E75EC2E75EC2E75EC2'";
    private const string OtherPassword = "x'07BE2707BE2707BE2707BE2707BE2707BE2707BE2707BE2707BE2707BE2707BE'";

    [TestMethod]
    public async Task CopyDatabase_WithoutPasswords_CopiesEveryRowAndIndex()
    {
        var source = await SeedPlainStore();
        var copy = NewFile();

        Tycho.CopyDatabase(source, copy);

        IsPlain(copy).ShouldBeTrue();
        await AssertContents(copy, null, null);
        Schema(copy).ShouldBe(Schema(source));
        Pragma(copy, "auto_vacuum").ShouldBe(2);
    }

    [TestMethod]
    public async Task CopyDatabase_ExistingDestination_IsLeftAlone()
    {
        var source = await SeedPlainStore();
        var copy = NewFile();
        File.WriteAllText(copy, "not mine");

        Should.Throw<IOException>(() => Tycho.CopyDatabase(source, copy));

        File.ReadAllText(copy).ShouldBe("not mine");
    }

    [TestMethod]
    public void CopyDatabase_MissingSource_CreatesNothing()
    {
        var source = NewFile();
        var copy = NewFile();

        Should.Throw<FileNotFoundException>(() => Tycho.CopyDatabase(source, copy));

        File.Exists(source).ShouldBeFalse();
        File.Exists(copy).ShouldBeFalse();
    }

    [TestMethod]
    public async Task Backup_WithoutAPassword_IsPlain()
    {
        var (path, dbName) = NewDbPath();
        var backup = NewFile();

        using (var db = await BuildDb(path, dbName).ConnectAsync())
        {
            await Fill(db);

            db.Backup(backup);

            (await db.CountObjectsAsync<Item>()).ShouldBe(100);
        }

        IsPlain(backup).ShouldBeTrue();
        await AssertContents(backup, null, null);
        Directory.GetFiles(Path.GetDirectoryName(backup), Path.GetFileName(backup) + "-tycho*").ShouldBeEmpty();
    }

    [TestMethod]
    public async Task IsEncrypted_MatchesHowTheStoreWasWritten()
    {
        var (path, dbName) = NewDbPath();
        var file = Path.Combine(path, dbName);

        using (var db = await BuildDb(path, dbName).ConnectAsync())
        {
            await Fill(db);
        }

        SqliteConnection.ClearAllPools();

        Tycho.IsEncrypted(file).ShouldBe(DbPassword is not null);
        Tycho.IsEncrypted(await SeedPlainStore()).ShouldBeFalse();

        var empty = NewFile();
        File.WriteAllBytes(empty, Array.Empty<byte>());
        Tycho.IsEncrypted(empty).ShouldBeFalse();
    }

    [TestMethod]
    public async Task OpenConnection_ReadsTheStoreAndCreatesNothing()
    {
        var (path, dbName) = NewDbPath();
        var missing = NewFile();

        using (var db = await BuildDb(path, dbName).ConnectAsync())
        {
            await Fill(db);
        }

        SqliteConnection.ClearAllPools();

        using (var connection = Tycho.OpenConnection(Path.Combine(path, dbName), DbPassword, Cipher))
        using (var command = connection.CreateCommand())
        {
            command.CommandText = "SELECT COUNT(*) FROM JsonValue";
            command.ExecuteScalar().ShouldBe(100L);
        }

        Should.Throw<SqliteException>(() => Tycho.OpenConnection(missing, DbPassword, Cipher));
        File.Exists(missing).ShouldBeFalse();
    }

    [TestMethod]
    public void CipherWithoutAPassword_IsRefused()
    {
        var (path, dbName) = NewDbPath();

        Should.Throw<ArgumentException>(() => new Tycho(path, Serializer, dbName, cipher: "aegis"));
    }

#if !ENCRYPTED
    [TestMethod]
    public async Task EngineWithoutEncryption_RefusesAPassword()
    {
        var source = await SeedPlainStore();
        var copy = NewFile();

        Should.Throw<InvalidOperationException>(() => Tycho.CopyDatabase(source, copy, destinationPassword: Password));

        File.Exists(copy).ShouldBeFalse();
        await AssertContents(source, null, null);
    }
#else
    [TestMethod]
    public async Task NewStore_IsEncrypted()
    {
        var file = NewFile();

        using (var db = await Open(file, Password, Cipher).ConnectAsync())
        {
            await Fill(db);
        }

        SqliteConnection.ClearAllPools();

        IsPlain(file).ShouldBeFalse();
        File.ReadAllBytes(file).AsSpan().IndexOf("item-1"u8).ShouldBe(-1);
        await AssertContents(file, Password, Cipher);
    }

    [TestMethod]
    public async Task CopyDatabase_EncryptsRekeysAndDecrypts()
    {
        var source = await SeedPlainStore();
        var hash = FileHash(source);
        var encrypted = NewFile();
        var rekeyed = NewFile();
        var decrypted = NewFile();

        Tycho.CopyDatabase(source, encrypted, destinationPassword: Password, destinationCipher: Cipher);
        Tycho.CopyDatabase(encrypted, rekeyed, Password, Cipher, OtherPassword, Cipher);
        Tycho.CopyDatabase(rekeyed, decrypted, OtherPassword, Cipher);

        FileHash(source).ShouldBe(hash);
        IsPlain(encrypted).ShouldBeFalse();
        IsPlain(rekeyed).ShouldBeFalse();
        IsPlain(decrypted).ShouldBeTrue();
        await AssertContents(encrypted, Password, Cipher);
        await AssertContents(rekeyed, OtherPassword, Cipher);
        await AssertContents(decrypted, null, null);
        Schema(decrypted).ShouldBe(Schema(source));
    }

    [TestMethod]
    public async Task CopyDatabase_IncludesWhatIsOnlyInTheWal()
    {
        var source = await SeedPlainStore();
        var live = NewFile();
        var copy = NewFile();

        using (var writer = OpenPlain(source))
        {
            Run(writer, "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; DELETE FROM JsonValue WHERE Key = 'item-7';");
            new FileInfo(source + "-wal").Length.ShouldBeGreaterThan(0);
            File.Copy(source, live);
            File.Copy(source + "-wal", live + "-wal");
        }

        Tycho.CopyDatabase(live, copy, destinationPassword: Password, destinationCipher: Cipher);

        using var db = await Open(copy, Password, Cipher).ConnectAsync();
        (await db.CountObjectsAsync<Item>()).ShouldBe(99);
    }

    [TestMethod]
    public async Task CopyDatabase_WrongPassword_LeavesNothingAndKeepsBothPasswordsOutOfTheError()
    {
        var source = await SeedPlainStore();
        var encrypted = NewFile();
        var copy = NewFile();

        Tycho.CopyDatabase(source, encrypted, destinationPassword: Password, destinationCipher: Cipher);

        var error = Should.Throw<SqliteException>(() => Tycho.CopyDatabase(encrypted, copy, OtherPassword, Cipher, Password, Cipher));

        AssertNoPassword(error);
        File.Exists(copy).ShouldBeFalse();
        await AssertContents(encrypted, Password, Cipher);
    }

    [TestMethod]
    public async Task CopyDatabase_DestinationCannotBeCreated_KeepsThePasswordOutOfTheError()
    {
        var source = await SeedPlainStore();
        var folder = NewFile();

        AssertNoPassword(Should.Throw<Exception>(
            () => Tycho.CopyDatabase(source, Path.Combine(folder, "store.db"), destinationPassword: Password, destinationCipher: Cipher)));

        Directory.CreateDirectory(folder);
        File.SetUnixFileMode(folder, UnixFileMode.UserRead | UnixFileMode.UserExecute);

        AssertNoPassword(Should.Throw<Exception>(
            () => Tycho.CopyDatabase(source, Path.Combine(folder, "store.db"), destinationPassword: Password, destinationCipher: Cipher)));

        File.SetUnixFileMode(folder, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);

        AssertNoPassword(Should.Throw<Exception>(
            () => Tycho.CopyDatabase(source, folder, destinationPassword: Password, destinationCipher: Cipher)));
    }

    [TestMethod]
    public async Task Connect_WrongPassword_FailsAndKeepsThePasswordOutOfTheError()
    {
        var file = NewFile();

        using (var db = await Open(file, Password, Cipher).ConnectAsync())
        {
            await Fill(db);
        }

        var hash = FileHash(file);

        using (var db = Open(file, OtherPassword, Cipher))
        {
            AssertNoPassword(Should.Throw<Exception>(() => db.Connect()));
        }

        FileHash(file).ShouldBe(hash);
        await AssertContents(file, Password, Cipher);
    }

    [TestMethod]
    public async Task Backup_WithItsOwnPassword_OpensWithThatOneOnly()
    {
        var file = NewFile();
        var backup = NewFile();

        using (var db = await Open(file, Password, Cipher).ConnectAsync())
        {
            await Fill(db);

            db.Backup(backup, OtherPassword, Cipher);
        }

        IsPlain(backup).ShouldBeFalse();
        await AssertContents(backup, OtherPassword, Cipher);

        using var wrong = Open(backup, Password, Cipher);
        Should.Throw<Exception>(() => wrong.Connect());
    }

    [TestMethod]
    public async Task UnknownCipher_IsRefusedInsteadOfFallingBack()
    {
        var source = await SeedPlainStore();
        var copy = NewFile();

        Should.Throw<Exception>(() => Tycho.CopyDatabase(source, copy, destinationPassword: Password, destinationCipher: "no-such-cipher"));
        File.Exists(copy).ShouldBeFalse();

        using var db = Open(NewFile(), Password, "no-such-cipher");
        Should.Throw<Exception>(() => db.Connect());
    }

    [TestMethod]
    public async Task Optimize_CompactsAnEncryptedStoreIntoAnEncryptedStore()
    {
        var file = await SeedLegacyStore();
        var (path, dbName) = Split(file);

        using (var db = await ReopenDb(path, dbName).ConnectAsync())
        {
            db.Optimize();
        }

        SqliteConnection.ClearAllPools();

        IsPlain(file).ShouldBeFalse();
        ReadPragma(file, "auto_vacuum").ShouldBe(2);
    }

    private static void AssertNoPassword(Exception error)
    {
        error.ToString().ShouldNotContain("5EC2E7", Case.Insensitive);
        error.ToString().ShouldNotContain("07BE27", Case.Insensitive);
    }
#endif

    private static async Task<string> SeedPlainStore()
    {
        var file = NewFile();

        using (var db = await Open(file, null, null).ConnectAsync())
        {
            await Fill(db);
        }

        SqliteConnection.ClearAllPools();

        return file;
    }

    private static async Task Fill(Tycho db)
    {
        db.CreateIndex<Item>(x => x.Seq, IndexName);
        await db.WriteObjectsAsync(Items(), x => x.Key);
        await db.WriteBlobAsync(new MemoryStream(Encoding.UTF8.GetBytes("a blob")), "blob-1");
    }

    private static async Task AssertContents(string file, string password, string cipher)
    {
        using (var db = await Open(file, password, cipher).ConnectAsync())
        {
            (await db.CountObjectsAsync<Item>()).ShouldBe(100);
            await AssertLookup(db);

            using var blob = await db.ReadBlobAsync("blob-1");
            using var reader = new StreamReader(blob);
            (await reader.ReadToEndAsync()).ShouldBe("a blob");
        }

        SqliteConnection.ClearAllPools();
    }

    private static Tycho Open(string file, string password, string cipher)
        => new(Path.GetDirectoryName(file), Serializer, Path.GetFileName(file), password, requireTypeRegistration: false, cipher: cipher);

    private static string NewFile()
    {
        var folder = Path.Combine(Path.GetTempPath(), "tycho store tests #1%20");
        Directory.CreateDirectory(folder);

        return Path.Combine(folder, $"{Guid.NewGuid()}.db");
    }

    private static bool IsPlain(string file) => File.ReadAllBytes(file).AsSpan().StartsWith("SQLite format 3\0"u8);

    private static SqliteConnection OpenPlain(string file)
    {
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = file, Pooling = false }.ToString());
        connection.Open();

        return connection;
    }

    private static void Run(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
#pragma warning disable CA2100
        command.CommandText = sql;
#pragma warning restore CA2100
        command.ExecuteNonQuery();
    }

    private static List<string> Schema(string file)
    {
        using var connection = OpenPlain(file);
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT type || ' ' || name || ' ' || sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY type, name";

        using var reader = command.ExecuteReader();
        var schema = new List<string>();

        while (reader.Read())
        {
            schema.Add(reader.GetString(0));
        }

        return schema;
    }

    private static long Pragma(string file, string name)
    {
        using var connection = OpenPlain(file);
        using var command = connection.CreateCommand();
#pragma warning disable CA2100
        command.CommandText = $"PRAGMA {name};";
#pragma warning restore CA2100

        return (long)command.ExecuteScalar();
    }
}
