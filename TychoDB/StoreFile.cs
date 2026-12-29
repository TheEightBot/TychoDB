using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Microsoft.Data.Sqlite;

namespace TychoDB;

/// <summary>
/// A database file together with the password and cipher it is opened with, and the means of
/// copying one into another with a different password or cipher.
/// </summary>
internal sealed class StoreFile
{
    private static readonly byte[] UnencryptedHeader = "SQLite format 3\0"u8.ToArray();

    public StoreFile(string path, string? password, string? cipher)
    {
        if (cipher is not null && string.IsNullOrEmpty(password))
        {
            throw new ArgumentException("A cipher needs a password: without one the database is not encrypted.", nameof(cipher));
        }

        Path = path;
        Password = password ?? string.Empty;
        Cipher = cipher;
    }

    public string Path { get; }

    public string Password { get; }

    public string? Cipher { get; }

    /// <summary>
    /// Gets the path as SQLite takes it. A cipher can only be chosen before the key is applied, and
    /// Microsoft.Data.Sqlite applies the key as it opens the connection, so the cipher travels
    /// in the file name, as a URI parameter. The password never does: SQLite repeats the file
    /// name in the error of a file it cannot open.
    /// </summary>
    public string DataSource => Cipher is null ? Path : FileUri;

    private string FileUri
        => $"file:{string.Join('/', System.IO.Path.GetFullPath(Path).Replace('\\', '/').Split('/').Select(Uri.EscapeDataString))}"
           + (Cipher is null ? string.Empty : $"?cipher={string.Join('&', Cipher.Split('&').Select(EscapeParameter))}");

    private static string EscapeParameter(string parameter) => string.Join('=', parameter.Split('=', 2).Select(Uri.EscapeDataString));

    public bool IsEncrypted()
    {
        Span<byte> header = stackalloc byte[UnencryptedHeader.Length];

        using var stream = File.OpenRead(Path);

        return stream.ReadAtLeast(header, header.Length, throwOnEndOfStream: false) == header.Length
               && !header.SequenceEqual(UnencryptedHeader);
    }

    /// <summary>
    /// Copies every table, index, view and trigger into <paramref name="destination"/>, a new
    /// file, and proves the copy before returning: it opens with its own password and cipher,
    /// passes the integrity check, holds as many rows as this one, and is encrypted exactly
    /// when a password was given. A copy that fails is deleted; the data here is never changed.
    /// </summary>
    public void CopyTo(StoreFile destination)
    {
        if (!File.Exists(Path))
        {
            throw new FileNotFoundException("The database to copy does not exist.", Path);
        }

        if (File.Exists(destination.Path))
        {
            throw new IOException($"The file '{destination.Path}' already exists.");
        }

        try
        {
            var expected = Write(destination);

            using (var copy = destination.Open(SqliteOpenMode.ReadWrite))
            {
                if (!"ok".Equals(Scalar(copy, "PRAGMA integrity_check;")) || !CountRows(copy, "main", expected.Keys).SequenceEqual(expected))
                {
                    throw new TychoException("The copy of the database does not match the original.");
                }
            }

            if (destination.IsEncrypted() != (destination.Password.Length > 0))
            {
                throw new TychoException("The SQLite engine in use did not encrypt the copy of the database.");
            }

            using var stream = new FileStream(destination.Path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            stream.Flush(flushToDisk: true);
        }
        catch
        {
            File.Delete(destination.Path);
            throw;
        }
    }

    /// <summary>
    /// Fails when the engine does not use <paramref name="cipher"/>. An engine without a choice
    /// of ciphers ignores the parameter, and would encrypt with its own. Settings after the
    /// name are not compared: a file they do not fit does not open.
    /// </summary>
    public static void EnsureCipher(SqliteConnection connection, string? cipher)
    {
        if (cipher is not null && !cipher.Split('&')[0].Equals(Scalar(connection, "PRAGMA cipher;") as string, StringComparison.OrdinalIgnoreCase))
        {
            throw new TychoException($"The SQLite engine in use does not support the cipher '{cipher}'.");
        }
    }

    private SortedDictionary<string, long> Write(StoreFile destination)
    {
        using var connection = destination.Open(SqliteOpenMode.ReadWriteCreate);

        using (var attach = connection.CreateCommand())
        {
            attach.CommandText = "ATTACH DATABASE $path AS source KEY $password;";
            attach.Parameters.AddWithValue("$path", FileUri);
            attach.Parameters.AddWithValue("$password", Password);
            attach.ExecuteNonQuery();
        }

        // The copy is worthless until it is complete and proven, so nothing is spent on
        // surviving an interruption; CopyTo flushes the finished file.
        Execute(connection, "PRAGMA main.auto_vacuum = INCREMENTAL; PRAGMA main.journal_mode = OFF; PRAGMA main.synchronous = OFF;");
        Execute(connection, $"PRAGMA main.user_version = {Scalar(connection, "PRAGMA source.user_version;")};");

        var schema = ReadSchema(connection);
        var tables = schema.Where(x => x.Type == "table").Select(x => x.Name).ToArray();

        using (var transaction = connection.BeginTransaction())
        {
            // With the indexes in place SQLite copies their pages too, instead of
            // evaluating every index expression again.
            foreach (var item in schema.Where(x => x.Type is "table" or "index"))
            {
                Execute(connection, item.Sql);
            }

            foreach (string table in tables)
            {
                Execute(connection, $"INSERT INTO main.{Quote(table)} SELECT * FROM source.{Quote(table)};");
            }

            foreach (var item in schema.Where(x => x.Type is not ("table" or "index")))
            {
                Execute(connection, item.Sql);
            }

            transaction.Commit();
        }

        var rows = CountRows(connection, "source", tables);

        Execute(connection, "DETACH DATABASE source;");

        return rows;
    }

    /// <summary>
    /// Opens by URI even without a cipher: SQLite reads the parameters of an attached file
    /// only on a connection that was itself opened by one.
    /// </summary>
    public SqliteConnection Open(SqliteOpenMode mode)
    {
        var connection = new SqliteConnection(
            new SqliteConnectionStringBuilder
            {
                DataSource = FileUri,
                Mode = mode,
                Password = Password,
                Pooling = false,
            }.ToString());

        try
        {
            connection.Open();
            EnsureCipher(connection, Cipher);

            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    private static List<(string Type, string Name, string Sql)> ReadSchema(SqliteConnection connection)
    {
        var schema = new List<(string Type, string Name, string Sql)>();

        using var command = connection.CreateCommand();
        command.CommandText =
            "SELECT type, name, sql FROM source.sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY type = 'index', rowid;";

        using var reader = command.ExecuteReader();

        while (reader.Read())
        {
            schema.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
        }

        return schema;
    }

    private static SortedDictionary<string, long> CountRows(SqliteConnection connection, string database, IEnumerable<string> tables)
        => new(tables.ToDictionary(x => x, x => (long)Scalar(connection, $"SELECT count(*) FROM {database}.{Quote(x)};")!), StringComparer.Ordinal);

    private static string Quote(string name) => $"\"{name.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";

#pragma warning disable CA2100 // Statements composed from this file's constants and the database's own schema.
    private static void Execute(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.CommandTimeout = 0;
        command.ExecuteNonQuery();
    }

    private static object? Scalar(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.CommandTimeout = 0;

        return command.ExecuteScalar();
    }
#pragma warning restore CA2100
}
