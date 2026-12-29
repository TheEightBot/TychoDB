using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Linq;
using System.Linq.Expressions;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Microsoft.IO;

namespace TychoDB;

public class Tycho : IDisposable
{
    // Constants for parameter names - using static fields avoids string allocations
    private const string
        ParameterFullTypeName = "$fullTypeName",
        ParameterPartition = "$partition",
        ParameterKey = "$key",
        ParameterKeys = "$keys",
        ParameterJson = "$json",
        ParameterBlob = "$blob",
        ParameterBlobLength = "$blobLength",
        TableStreamValue = "StreamValue",
        TableStreamValueDataColumn = "Data";

    /// <summary>
    /// Version of the generated index shape. Bumping this invalidates every stored
    /// index definition so the next CreateIndex call rebuilds it in the new shape.
    /// v2 = partial indexes led by Partition, scoped by FullTypeName.
    /// </summary>
    private const int IndexShapeVersion = 2;

    // SQLite result codes for the failures maintenance leaves for a later call instead of
    // raising: another connection holds the file, a statement or blob stream of this
    // connection is still open, and the volume has no room for a write.
    private const int SqliteBusy = 5;
    private const int SqliteLocked = 6;
    private const int SqliteFull = 13;

    // How long a maintenance step retries those first two, in seconds. The default command
    // timeout would hold the gate for 30 s, with every other operation waiting behind it.
    private const int MaintenanceBusyTimeout = 1;

    // Between two maintenance steps the gate stays free this long, because a SemaphoreSlim
    // is not fair: a thread that releases and at once waits again can beat the synchronous
    // waiter it just woke, and that waiter would sit out the whole of Optimize.
    private const int StepPauseMilliseconds = 1;

    // Parameter cache - reuse parameter objects to reduce allocations
    private readonly ConcurrentDictionary<string, SqliteParameter> _parameterCache = new();

    private readonly string _dbConnectionString;

    // Per-connection setup scripts (profile PRAGMAs + schema DDL), built once: one for
    // opening an existing file and one, with the creation-only pragma, for a new one.
    private readonly string _connectionScript;
    private readonly string _creationScript;
    private readonly string _databasePath;
    private readonly StoreFile _storeFile;
    private readonly IJsonSerializer _jsonSerializer;
    private readonly bool _persistConnection;
    private readonly bool _requireTypeRegistration;
    private readonly bool _autoOptimize;

    // Declarations CreateIndex left for Optimize under autoOptimize: false, keyed as
    // TychoIndex is. Read and written under the gate. Kept in memory because apps declare
    // their indexes on every launch: a declaration is never read back out of the file.
    private readonly Dictionary<(string IndexName, string TypeName), IndexDefinition> _deferredIndexes = new();

    // One rewrite per type, so its divergence verdict is probed once and reused.
    private readonly ConcurrentDictionary<Type, KeyColumnRewrite> _keyColumnRewrites = new();
    private readonly int _commandTimeout;
    private readonly Dictionary<Type, RegisteredTypeInformation> _registeredTypeInformation = new();

    // One command builder per database, written to only from inside a connection block. The gate
    // admits a single operation at a time, so the builder is never touched concurrently, and
    // capturing it at a call site is a side-effect-free reference read. The previous ThreadLocal
    // version cleared the builder *at capture time* on the calling thread, which raced with an
    // in-flight operation still appending to it on a pool thread; every block clears the builder
    // itself as its first statement, so nothing outside the gate needs to.
    private readonly StringBuilder _commandBuilder = new(1024);

    // RecyclableMemoryStream for efficient memory management - optimized for mobile
    private static readonly RecyclableMemoryStreamManager _memoryStreamManager = new(
        new RecyclableMemoryStreamManager.Options
        {
            BlockSize = 4096,                          // 4KB blocks (mobile-friendly)
            LargeBufferMultiple = 1024 * 1024,         // 1MB large buffer multiple
            MaximumBufferSize = 16 * 1024 * 1024,      // 16MB max buffer
            MaximumSmallPoolFreeBytes = 256 * 1024,    // 256KB max small pool (mobile-friendly)
            MaximumLargePoolFreeBytes = 4 * 1024 * 1024, // 4MB max large pool (mobile-friendly)
            AggressiveBufferReturn = true,             // Return buffers immediately for mobile
        });

    // Serializes all access to the single SQLite connection. A SemaphoreSlim is
    // lighter than a rate limiter for this "one operation at a time" gate and,
    // unlike the previous AttemptAcquire path (which ignored whether a permit was
    // actually obtained), its synchronous Wait genuinely serializes sync callers.
    // Never disposed: an operation waiting on a disposed SemaphoreSlim is never woken, and
    // Dispose cannot know who is waiting. Without AvailableWaitHandle it holds nothing to free.
#pragma warning disable CA2213
    private readonly SemaphoreSlim _connectionGate = new(1, 1);
#pragma warning restore CA2213

    private SqliteConnection? _connection;
    private bool _isDisposed;

    /// <summary>
    /// Gets the serializer's JSON member-name resolver, or <see langword="null"/> when the
    /// configured serializer does not implement <see cref="IJsonPropertyNameResolver"/> — in
    /// which case property paths fall back to CLR property names, as they always did.
    /// </summary>
    private IJsonPropertyNameResolver? NameResolver => _jsonSerializer as IJsonPropertyNameResolver;

    /// <summary>
    /// Initializes a new instance of the <see cref="Tycho"/> class.
    /// </summary>
    /// <param name="dbPath">The path to the directory where the database file will be stored.</param>
    /// <param name="jsonSerializer">The JSON serializer used for serializing and deserializing objects.</param>
    /// <param name="dbName">The name of the database file. Default is "tycho_cache.db".</param>
    /// <param name="password">The password for the database file. Default is null.</param>
    /// <param name="persistConnection">Indicates whether the database connection should be persisted. Default is true.</param>
    /// <param name="rebuildCache">Indicates whether to rebuild the cache by deleting the existing database file. Default is false.</param>
    /// <param name="requireTypeRegistration">Indicates whether type registration is required. Default is true.</param>
    /// <param name="useConnectionPooling">Indicates whether to use connection pooling. Default is true.</param>
    /// <param name="commandTimeout">The timeout for commands in seconds. Default is 30 seconds.</param>
    /// <param name="performanceProfile">Selects device-appropriate SQLite PRAGMA tuning. Default is <see cref="TychoPerformanceProfile.Mobile"/>.</param>
    /// <param name="cacheSizeKb">Optional override for the SQLite page cache size, in KiB. Overrides the profile default.</param>
    /// <param name="mmapSizeBytes">Optional override for the SQLite memory-map size, in bytes (0 disables mmap). Overrides the profile default.</param>
    /// <param name="autoOptimize">
    /// Whether the one-time work an upgraded store needs runs inline: connecting drops the
    /// four redundant indexes 4.x created, and <c>CreateIndex</c> rebuilds an index whose
    /// stored shape is out of date. Both run on the calling thread and took seconds to
    /// tens of seconds on a large store upgraded from 4.x. Pass false to skip both —
    /// connect leaves those indexes in place, and <c>CreateIndex</c> leaves a declaration
    /// the previous release's index can still serve to <see cref="Optimize"/> — and call
    /// <see cref="Optimize"/> or <see cref="OptimizeAsync"/> at a convenient time, after
    /// declaring the indexes. Default is true.
    /// </param>
    /// <param name="cipher">
    /// The cipher to encrypt with, by the name the SQLite engine gives it, for an engine that
    /// offers a choice. The engine's settings for that cipher can follow the name, as in
    /// <c>sqlcipher&amp;legacy=4</c>. Needs a password, and is part of what opens the database:
    /// the same password with another cipher does not. Default is null, the engine's own default.
    /// </param>
    public Tycho(
        string dbPath,
        IJsonSerializer jsonSerializer,
        string dbName = "tycho_cache.db",
        string? password = null,
        bool persistConnection = true,
        bool rebuildCache = false,
        bool requireTypeRegistration = true,
        bool useConnectionPooling = true,
        int commandTimeout = 30,
        TychoPerformanceProfile performanceProfile = TychoPerformanceProfile.Mobile,
        int? cacheSizeKb = null,
        long? mmapSizeBytes = null,
        bool autoOptimize = true,
        string? cipher = null)
    {
#if !CORE
        SQLitePCL.Batteries_V2.Init();
#endif

        _jsonSerializer = jsonSerializer ?? throw new ArgumentNullException(nameof(jsonSerializer));
        _commandTimeout = commandTimeout;

        string databasePath = Path.Join(dbPath, dbName);
        var storeFile = new StoreFile(databasePath, password, cipher);

        var connectionStringBuilder =
            new SqliteConnectionStringBuilder
            {
                DataSource = storeFile.DataSource,

                // A single persistent connection with locking_mode=EXCLUSIVE owns the
                // database, so a shared cache (which is for coordinating multiple
                // connections) would contradict that; use a private cache.
                Cache = SqliteCacheMode.Private,
                Mode = SqliteOpenMode.ReadWriteCreate,
            };

        if (password is not null)
        {
            connectionStringBuilder.Password = password;
        }

        // Add pooling configuration
        connectionStringBuilder.Pooling = useConnectionPooling;

        _dbConnectionString = connectionStringBuilder.ToString();

        if (rebuildCache && File.Exists(databasePath))
        {
            using var pooledConnections = new SqliteConnection(_dbConnectionString);

            SqliteConnection.ClearPool(pooledConnections);
            File.Delete(databasePath);
        }

        _persistConnection = persistConnection;
        _requireTypeRegistration = requireTypeRegistration;
        _autoOptimize = autoOptimize;
        _databasePath = databasePath;
        _storeFile = storeFile;
        _connectionScript = Queries.BuildConnectionScript(performanceProfile, cacheSizeKb, mmapSizeBytes, autoOptimize, newDatabase: false);
        _creationScript = Queries.BuildConnectionScript(performanceProfile, cacheSizeKb, mmapSizeBytes, autoOptimize, newDatabase: true);
    }

    /// <inheritdoc cref="Tycho(string, IJsonSerializer, string, string?, bool, bool, bool, bool, int, TychoPerformanceProfile, int?, long?, bool, string?)"/>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public Tycho(
        string dbPath,
        IJsonSerializer jsonSerializer,
        string dbName,
        string? password,
        bool persistConnection,
        bool rebuildCache,
        bool requireTypeRegistration,
        bool useConnectionPooling,
        int commandTimeout,
        TychoPerformanceProfile performanceProfile,
        int? cacheSizeKb,
        long? mmapSizeBytes,
        bool autoOptimize)
        : this(
            dbPath,
            jsonSerializer,
            dbName,
            password,
            persistConnection,
            rebuildCache,
            requireTypeRegistration,
            useConnectionPooling,
            commandTimeout,
            performanceProfile,
            cacheSizeKb,
            mmapSizeBytes,
            autoOptimize,
            cipher: null)
    {
    }

    /// <inheritdoc cref="Tycho(string, IJsonSerializer, string, string?, bool, bool, bool, bool, int, TychoPerformanceProfile, int?, long?, bool, string?)"/>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public Tycho(
        string dbPath,
        IJsonSerializer jsonSerializer,
        string dbName,
        string? password,
        bool persistConnection,
        bool rebuildCache,
        bool requireTypeRegistration,
        bool useConnectionPooling,
        int commandTimeout,
        TychoPerformanceProfile performanceProfile,
        int? cacheSizeKb,
        long? mmapSizeBytes)
        : this(
            dbPath,
            jsonSerializer,
            dbName,
            password,
            persistConnection,
            rebuildCache,
            requireTypeRegistration,
            useConnectionPooling,
            commandTimeout,
            performanceProfile,
            cacheSizeKb,
            mmapSizeBytes,
            autoOptimize: true)
    {
    }

    /// <summary>
    /// Adds type registration with a custom ID property selector.
    /// </summary>
    /// <typeparam name="T">The type of objects to be registered.</typeparam>
    /// <typeparam name="TId">The type of the ID property.</typeparam>
    /// <param name="idPropertySelector">An expression that selects the ID property from the object.</param>
    /// <param name="idComparer">Optional custom equality comparer for the ID type.</param>
    /// <returns>The current Tycho instance for method chaining.</returns>
    public Tycho AddTypeRegistration<T, TId>(
        Expression<Func<T, object>> idPropertySelector,
        EqualityComparer<TId>? idComparer = null)
        where T : class
    {
        var rti = RegisteredTypeInformation.Create(idPropertySelector, idComparer);

        _registeredTypeInformation[rti.ObjectType] = rti;

        // The rewrite caches the id path resolved from the previous registration. Re-registering
        // a type can change that path — or remove the id property altogether — so the cached
        // entry has to go, or filters would be rewritten against a path the stored keys no
        // longer come from.
        _keyColumnRewrites.TryRemove(rti.ObjectType, out _);

        return this;
    }

    /// <summary>
    /// Adds type registration using convention-based ID property detection.
    /// </summary>
    /// <typeparam name="T">The type of objects to be registered.</typeparam>
    /// <returns>The current Tycho instance for method chaining.</returns>
    /// <remarks>This method attempts to find an ID property based on naming conventions.</remarks>
    public Tycho AddTypeRegistration<T>()
        where T : class
    {
        var rti = RegisteredTypeInformation.Create<T>();

        _registeredTypeInformation[rti.ObjectType] = rti;

        // The rewrite caches the id path resolved from the previous registration. Re-registering
        // a type can change that path — or remove the id property altogether — so the cached
        // entry has to go, or filters would be rewritten against a path the stored keys no
        // longer come from.
        _keyColumnRewrites.TryRemove(rti.ObjectType, out _);

        return this;
    }

    /// <summary>
    /// Adds type registration with a custom key selector function.
    /// </summary>
    /// <typeparam name="T">The type of objects to be registered.</typeparam>
    /// <param name="keySelector">A function that extracts the key from an object instance.</param>
    /// <param name="idComparer">Optional custom equality comparer for string IDs.</param>
    /// <returns>The current Tycho instance for method chaining.</returns>
    public Tycho AddTypeRegistrationWithCustomKeySelector<T>(
        Func<T, object> keySelector,
        EqualityComparer<string>? idComparer = null)
        where T : class
    {
        var rti = RegisteredTypeInformation.CreateFromFunc(keySelector, idComparer);

        _registeredTypeInformation[rti.ObjectType] = rti;

        // The rewrite caches the id path resolved from the previous registration. Re-registering
        // a type can change that path — or remove the id property altogether — so the cached
        // entry has to go, or filters would be rewritten against a path the stored keys no
        // longer come from.
        _keyColumnRewrites.TryRemove(rti.ObjectType, out _);

        return this;
    }

    /// <summary>
    /// Opens a connection to the database.
    /// </summary>
    /// <returns>The current Tycho instance for method chaining.</returns>
    public Tycho Connect()
    {
        if (_connection is not null)
        {
            return this;
        }

        _connectionGate.Wait();

        try
        {
            _connection ??= OpenConnection();
        }
        finally
        {
            _connectionGate.Release();
        }

        return this;
    }

    /// <summary>
    /// Asynchronously opens a connection to the database.
    /// </summary>
    /// <returns>A ValueTask containing the current Tycho instance for method chaining.</returns>
    public async ValueTask<Tycho> ConnectAsync()
    {
        if (_connection is not null)
        {
            return this;
        }

        await _connectionGate.WaitAsync().ConfigureAwait(false);

        try
        {
            _connection ??= OpenConnection();
        }
        finally
        {
            _connectionGate.Release();
        }

        return this;
    }

    /// <summary>
    /// Closes the current database connection, once the operation in progress has finished.
    /// </summary>
    public void Disconnect()
    {
        _connectionGate.Wait();

        try
        {
            CloseConnection();
        }
        finally
        {
            _connectionGate.Release();
        }
    }

    /// <summary>
    /// Asynchronously closes the current database connection, once the operation in
    /// progress has finished.
    /// </summary>
    /// <returns>A ValueTask representing the asynchronous operation.</returns>
    public async ValueTask DisconnectAsync()
    {
        await _connectionGate.WaitAsync().ConfigureAwait(false);

        try
        {
            CloseConnection();
        }
        finally
        {
            _connectionGate.Release();
        }
    }

    [MemberNotNull(nameof(_connection))]
    private void EnsureConnected()
    {
        ObjectDisposedException.ThrowIf(_isDisposed, this);
        ArgumentNullException.ThrowIfNull(_connection);
    }

    /// <summary>Closes the connection. Runs under the gate.</summary>
    private void CloseConnection()
    {
        _connection?.Close();
        _connection?.Dispose();
        _connection = null;
    }

    public void Backup(SqliteConnection backupDatabaseConnection)
    {
        _connection?.WithConnectionBlock(
            _connectionGate,
            backupDatabaseConnection,
            static (conn, destination) => conn.BackupDatabase(destination),
            _persistConnection);
    }

    /// <summary>
    /// Writes a copy of the connected database to a new file, which opens with
    /// <paramref name="password"/> and <paramref name="cipher"/> whatever this database is
    /// opened with. Without a password the copy is not encrypted.
    /// </summary>
    /// <param name="destinationPath">The file to create. It must not exist.</param>
    /// <param name="password">The password for the copy. Default is null, not encrypted.</param>
    /// <param name="cipher">The cipher for the copy. Default is null, the engine's own default.</param>
    public void Backup(string destinationPath, string? password = null, string? cipher = null)
    {
        EnsureConnected();

        var destination = new StoreFile(destinationPath, password, cipher);
        var snapshot = new StoreFile(destinationPath + Queries.BackupFileSuffix, _storeFile.Password, _storeFile.Cipher);

        try
        {
            File.Delete(snapshot.Path);

            _connection!.WithConnectionBlock(
                _connectionGate,
                snapshot.Path,
                static (conn, path) =>
                {
                    using var vacuum = conn.CreateCommand();
                    vacuum.CommandText = Queries.VacuumInto;
                    vacuum.Parameters.Add(new SqliteParameter("$path", SqliteType.Text) { Value = path });
                    vacuum.ExecuteNonQuery();
                },
                _persistConnection);

            snapshot.CopyTo(destination);
        }
        finally
        {
            File.Delete(snapshot.Path);
        }
    }

    /// <summary>
    /// Copies a database that is not open into a new file with another password or cipher:
    /// encrypts one, decrypts one, or changes what opens it. The original is not changed, so
    /// an interrupted copy loses nothing; replacing or deleting it is up to the caller.
    /// </summary>
    /// <param name="sourcePath">The database to copy. No instance may have it open.</param>
    /// <param name="destinationPath">The file to create. It must not exist.</param>
    /// <param name="sourcePassword">The password of the original. Default is null, not encrypted.</param>
    /// <param name="sourceCipher">The cipher of the original. Default is null, the engine's own default.</param>
    /// <param name="destinationPassword">The password for the copy. Default is null, not encrypted.</param>
    /// <param name="destinationCipher">The cipher for the copy. Default is null, the engine's own default.</param>
    public static void CopyDatabase(
        string sourcePath,
        string destinationPath,
        string? sourcePassword = null,
        string? sourceCipher = null,
        string? destinationPassword = null,
        string? destinationCipher = null)
    {
        new StoreFile(sourcePath, sourcePassword, sourceCipher)
            .CopyTo(new StoreFile(destinationPath, destinationPassword, destinationCipher));
    }

    /// <summary>
    /// Whether a database file is encrypted, told from its first bytes, so it needs no
    /// password. An empty file is not.
    /// </summary>
    /// <param name="path">The database to look at.</param>
    /// <returns>True when the file is encrypted; otherwise false.</returns>
    public static bool IsEncrypted(string path) => new StoreFile(path, null, null).IsEncrypted();

    /// <summary>
    /// Opens a plain connection to an existing database, for work done before an instance
    /// takes it. Close it first: a store takes one connection at a time.
    /// </summary>
    /// <param name="path">The database to open. It must exist.</param>
    /// <param name="password">The password of the database. Default is null, not encrypted.</param>
    /// <param name="cipher">The cipher of the database. Default is null, the engine's own default.</param>
    /// <returns>The open connection. It is not pooled.</returns>
    public static SqliteConnection OpenConnection(string path, string? password = null, string? cipher = null)
        => new StoreFile(path, password, cipher).Open(SqliteOpenMode.ReadWrite);

    /// <summary>
    /// Writes a single object to the database using registered type information to determine the ID.
    /// </summary>
    /// <typeparam name="T">The type of the object to write.</typeparam>
    /// <param name="obj">The object to write.</param>
    /// <param name="partition">Optional partition key to organize objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> WriteObjectAsync<T>(T obj, string? partition = null, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        return WriteObjectsAsync([obj,], GetIdSelectorFor<T>(), partition, withTransaction, cancellationToken);
    }

    /// <summary>
    /// Writes a single object to the database using a custom key selector.
    /// </summary>
    /// <typeparam name="T">The type of the object to write.</typeparam>
    /// <param name="obj">The object to write.</param>
    /// <param name="keySelector">A function that extracts the key from the object.</param>
    /// <param name="partition">Optional partition key to organize objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    /// <remarks>
    /// The key this selector returns is the key the row is stored under, and it overrides any
    /// key the type's registration would supply. If the two disagree, the by-object overloads
    /// keep using the <em>registered</em> key and stop finding the row:
    /// <see cref="ReadObjectAsync{T}(T, string?, bool, IProgress{double}?, CancellationToken)"/>
    /// returns null and <c>DeleteObjectAsync(obj)</c> returns false without deleting anything,
    /// while the row is still there under the key this selector produced.
    /// <para>
    /// Under <c>requireTypeRegistration</c>, a type registered by id property will not let that
    /// happen: a selector that disagrees with the registration throws <see cref="TychoException"/>
    /// rather than writing a row the by-object overloads cannot reach. Outside strict mode the
    /// override is permitted and unchecked.
    /// </para>
    /// </remarks>
    public ValueTask<bool> WriteObjectAsync<T>(T obj, Func<T, object> keySelector, string? partition = null,
        bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        return WriteObjectsAsync([obj,], keySelector, partition, withTransaction, cancellationToken);
    }

    /// <summary>
    /// Writes multiple objects to the database using registered type information to determine the IDs.
    /// </summary>
    /// <typeparam name="T">The type of the objects to write.</typeparam>
    /// <param name="objs">The collection of objects to write.</param>
    /// <param name="partition">Optional partition key to organize objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> WriteObjectsAsync<T>(IEnumerable<T> objs, string? partition = null,
        bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        return WriteObjectsAsync(objs, GetIdSelectorFor<T>(), partition, withTransaction, cancellationToken);
    }

    /// <summary>
    /// Writes multiple objects to the database using a custom key selector.
    /// </summary>
    /// <typeparam name="T">The type of the objects to write.</typeparam>
    /// <param name="objs">The collection of objects to write.</param>
    /// <param name="keySelector">A function that extracts the key from each object.</param>
    /// <param name="partition">Optional partition key to organize objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    /// <remarks>
    /// The key this selector returns is the key the row is stored under, and it overrides any
    /// key the type's registration would supply. If the two disagree, the by-object overloads
    /// keep using the <em>registered</em> key and stop finding the row:
    /// <see cref="ReadObjectAsync{T}(T, string?, bool, IProgress{double}?, CancellationToken)"/>
    /// returns null and <c>DeleteObjectAsync(obj)</c> returns false without deleting anything,
    /// while the row is still there under the key this selector produced.
    /// <para>
    /// Under <c>requireTypeRegistration</c>, a type registered by id property will not let that
    /// happen: a selector that disagrees with the registration throws <see cref="TychoException"/>
    /// rather than writing a row the by-object overloads cannot reach. Outside strict mode the
    /// override is permitted and unchecked.
    /// </para>
    /// </remarks>
    public ValueTask<bool> WriteObjectsAsync<T>(IEnumerable<T> objs, Func<T, object> keySelector,
        string? partition = null, bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(objs);
        ArgumentNullException.ThrowIfNull(keySelector);
        EnsureConnected();

        keySelector = GuardAgainstKeyDivergence(keySelector);

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (objs, keySelector, partition, withTransaction, _commandTimeout, _jsonSerializer, cancellationToken),
                static (conn, state) =>
                {
                    int writeCount = 0;

                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        // Avoid multiple enumeration. Arrays and lists (the common inputs,
                        // including the single-element array from WriteObjectAsync) already
                        // implement IList<T>, so this avoids a per-call copy for them.
                        var objsList = state.objs as IList<T> ?? state.objs.ToList();
                        int potentialTotalCount = objsList.Count;

                        if (potentialTotalCount == 0)
                        {
                            // Nothing to write
                            transaction?.Commit();
                            return true;
                        }

                        // Rows are written in multi-row INSERT batches (one execution per
                        // batch instead of per row) with FullTypeName/Partition shared and
                        // each row binding its own $key{n}/$json{n}. 100 rows * 2 params + 2
                        // shared = 202 parameters, well under SQLite's 999 variable limit.
                        // (Empirically 100 beats 200: larger batches pay more SQL-prepare cost
                        // than they save in round trips on this workload.)
                        const int batchSize = 100;
                        int fullBatchCount = potentialTotalCount / batchSize;

                        var fullTypeNameValue = TypeCache<T>.FullName;
                        var partitionValue = state.partition.AsValueOrEmptyString();

                        // Prepared command for full-size batches, reused across all of them.
                        SqliteCommand? fullBatchCommand = null;
                        SqliteParameter[]? fullKeyParams = null;
                        SqliteParameter[]? fullJsonParams = null;

                        if (fullBatchCount > 0)
                        {
                            (fullBatchCommand, fullKeyParams, fullJsonParams) =
                                BuildBatchCommand(conn, transaction, batchSize, fullTypeNameValue, partitionValue, state._commandTimeout);
                        }

                        // Use RecyclableMemoryStream for efficient serialization.
                        using var serializationStream = _memoryStreamManager.GetStream("TychoDB.WriteObjects");

                        int index = 0;
                        while (index < potentialTotalCount)
                        {
                            if (state.cancellationToken.IsCancellationRequested)
                            {
                                break;
                            }

                            int currentBatchSize = Math.Min(batchSize, potentialTotalCount - index);

                            SqliteCommand batchCommand;
                            SqliteParameter[] keyParams;
                            SqliteParameter[] jsonParams;

                            if (currentBatchSize == batchSize)
                            {
                                batchCommand = fullBatchCommand!;
                                keyParams = fullKeyParams!;
                                jsonParams = fullJsonParams!;
                            }
                            else
                            {
                                // Final partial batch: build a right-sized command once.
                                (batchCommand, keyParams, jsonParams) =
                                    BuildBatchCommand(conn, transaction, currentBatchSize, fullTypeNameValue, partitionValue, state._commandTimeout);
                            }

                            for (int j = 0; j < currentBatchSize; j++)
                            {
                                var obj = objsList[index + j];
                                keyParams[j].Value = state.keySelector(obj);

                                serializationStream.SetLength(0);
                                state._jsonSerializer.Serialize(obj, serializationStream);

                                // Each row's blob must stay alive until the batch executes,
                                // so an exact-size array per row is required here.
                                jsonParams[j].Value = serializationStream.ToArray();
                            }

                            writeCount += batchCommand.ExecuteNonQuery();

                            if (currentBatchSize != batchSize)
                            {
                                batchCommand.Dispose();
                            }

                            index += currentBatchSize;
                        }

                        fullBatchCommand?.Dispose();

                        bool successful = writeCount == potentialTotalCount;

                        if (successful && !state.cancellationToken.IsCancellationRequested)
                        {
                            transaction?.Commit();
                        }
                        else
                        {
                            transaction?.Rollback();
                        }

                        return successful;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed Writing Objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Writes a single object and reports whether the write created the row or replaced an
    /// existing one, using registered type information to determine the ID.
    /// </summary>
    /// <typeparam name="T">The type of the object to write.</typeparam>
    /// <param name="obj">The object to write.</param>
    /// <param name="partition">Optional partition key to organize objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>
    /// <see cref="UpsertResult.Inserted"/> when no row existed for the key in that partition,
    /// <see cref="UpsertResult.Updated"/> when one did and its data was replaced.
    /// </returns>
    /// <remarks>
    /// Stored contents are identical to <see cref="WriteObjectAsync{T}(T, string?, bool, CancellationToken)"/>;
    /// the difference is only the answer. The insert/update decision is made inside the
    /// connection gate (and, when <paramref name="withTransaction"/> is true, the
    /// transaction), so a caller keeping an incremental view of the store (a queue count, an
    /// added/removed signal) can rely on it without a read-then-write pair and an outer lock
    /// of its own.
    /// <para>
    /// There is no failure value: the result is only ever one of the two outcomes, and a call
    /// that returns has written the object. Every failure throws <see cref="TychoException"/>
    /// and leaves the row exactly as it was - only one of the two statements ever modifies
    /// data, so with a transaction it is rolled back and without one the failed statement is
    /// atomic on its own. That covers the insert being ignored for a reason other than an
    /// existing row (the follow-up update then affects nothing), the update affecting anything
    /// other than one row, and any serializer or SQLite error on either statement.
    /// </para>
    /// </remarks>
    public ValueTask<UpsertResult> UpsertObjectAsync<T>(T obj, string? partition = null, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        return UpsertObjectAsync(obj, GetIdSelectorFor<T>(), partition, withTransaction, cancellationToken);
    }

    /// <summary>
    /// Writes a single object using a custom key selector and reports whether the write created
    /// the row or replaced an existing one.
    /// </summary>
    /// <typeparam name="T">The type of the object to write.</typeparam>
    /// <param name="obj">The object to write.</param>
    /// <param name="keySelector">A function that extracts the key from the object.</param>
    /// <param name="partition">Optional partition key to organize objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>
    /// <see cref="UpsertResult.Inserted"/> when no row existed for the key in that partition,
    /// <see cref="UpsertResult.Updated"/> when one did and its data was replaced.
    /// </returns>
    /// <remarks>
    /// The key selector follows the same rules as
    /// <see cref="WriteObjectAsync{T}(T, Func{T, object}, string?, bool, CancellationToken)"/>,
    /// including the strict-mode divergence guard. Failure semantics are those of
    /// <see cref="UpsertObjectAsync{T}(T, string?, bool, CancellationToken)"/>: never a third
    /// result value, always a <see cref="TychoException"/> with the row left as it was.
    /// </remarks>
    public ValueTask<UpsertResult> UpsertObjectAsync<T>(T obj, Func<T, object> keySelector, string? partition = null,
        bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(obj);
        ArgumentNullException.ThrowIfNull(keySelector);
        EnsureConnected();

        keySelector = GuardAgainstKeyDivergence(keySelector);

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (obj, keySelector, partition, withTransaction, _commandTimeout, _jsonSerializer),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        var keyValue = state.keySelector(state.obj);
                        var fullTypeNameValue = TypeCache<T>.FullName;
                        var partitionValue = state.partition.AsValueOrEmptyString();

                        using var serializationStream = _memoryStreamManager.GetStream("TychoDB.UpsertObject");
                        state._jsonSerializer.Serialize(state.obj, serializationStream);
                        var json = serializationStream.ToArray();

                        // INSERT OR IGNORE affects one row only when the key was absent, which is
                        // exactly the answer; if it affected nothing the row exists and the data
                        // is replaced in place. Both statements run under the same gate and
                        // transaction, so no other writer can slip between them.
                        using var insertCommand = conn.CreateCommand();
                        if (transaction is not null)
                        {
                            insertCommand.Transaction = transaction;
                        }

                        insertCommand.CommandTimeout = state._commandTimeout;
                        insertCommand.CommandText = Queries.InsertOrIgnore;
                        insertCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = keyValue;
                        insertCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = fullTypeNameValue;
                        insertCommand.Parameters.Add(ParameterJson, SqliteType.Blob).Value = json;
                        insertCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value = partitionValue;

                        var result = UpsertResult.Inserted;
                        var affected = insertCommand.ExecuteNonQuery();

                        if (affected == 0)
                        {
                            using var updateCommand = conn.CreateCommand();
                            if (transaction is not null)
                            {
                                updateCommand.Transaction = transaction;
                            }

                            updateCommand.CommandTimeout = state._commandTimeout;
                            updateCommand.CommandText = Queries.UpdateDataWithKeyAndFullTypeName;
                            updateCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = keyValue;
                            updateCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = fullTypeNameValue;
                            updateCommand.Parameters.Add(ParameterJson, SqliteType.Blob).Value = json;
                            updateCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value = partitionValue;

                            affected = updateCommand.ExecuteNonQuery();
                            result = UpsertResult.Updated;
                        }

                        // Two outcomes only. INSERT OR IGNORE can be ignored for a constraint
                        // other than the existing-row case, and then the UPDATE finds nothing;
                        // either way anything but exactly one affected row is a failure, and a
                        // failure is an exception plus rollback - never a quiet "Updated".
                        // (SQLite's change count is the number of rows the UPDATE matched, so a
                        // rewrite with identical JSON still reports 1 - see the idempotent test.)
                        if (affected != 1)
                        {
                            throw new TychoException($"Upsert affected {affected} rows; expected exactly one ({result})");
                        }

                        transaction?.Commit();

                        return result;
                    }
                    catch (TychoException)
                    {
                        transaction?.Rollback();
                        throw;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException("Failed Upserting Object", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Counts objects matching the optional filter criteria.
    /// </summary>
    /// <typeparam name="T">The type of objects to count.</typeparam>
    /// <param name="partition">Optional partition to restrict the count to.</param>
    /// <param name="filter">Optional filter to apply to the objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the count of matching objects.</returns>
    public ValueTask<int> CountObjectsAsync<T>(string? partition = null, FilterBuilder<T>? filter = null,
        bool withTransaction = false, CancellationToken cancellationToken = default)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<T>();
        }

        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (partition, filter, withTransaction, commandBuilder: _commandBuilder, _jsonSerializer, keyRewrite: GetKeyColumnRewriteFor<T>()),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.RepeatableRead);
                    }

                    try
                    {
                        using var selectCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.SelectCountFromJsonValueWithFullTypeName);

                        selectCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = TypeCache<T>.FullName;
                        selectCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

                        var filterParameters = new FilterParameters();
                        if (state.filter is not null)
                        {
                            state.filter.Build(
                                state.commandBuilder,
                                state._jsonSerializer,
                                filterParameters,
                                state.keyRewrite?.VerifiedFor(conn, TypeCache<T>.FullName));
                        }

#pragma warning disable CA2100 // Comparison values are parameterized (AddFilterParameters); only validated JSON paths/identifiers are concatenated.
                        selectCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100
                        selectCommand.AddFilterParameters(filterParameters);

                        using var reader = selectCommand.ExecuteReader();

                        // One row holding the count, rather than one row per match.
                        int count = reader.Read() ? checked((int)reader.GetInt64(0)) : 0;

                        transaction?.Commit();

                        return count;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed Reading Objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Checks if an object exists in the database by using the object instance to determine the ID.
    /// </summary>
    /// <typeparam name="T">The type of the object to check.</typeparam>
    /// <param name="obj">The object to check for existence.</param>
    /// <param name="partition">Optional partition to check within.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating if the object exists.</returns>
    public ValueTask<bool> ObjectExistsAsync<T>(T obj, string? partition = null, bool withTransaction = false,
        CancellationToken cancellationToken = default)
    {
        return ObjectExistsAsync<T>(GetIdFor(obj), partition, withTransaction, cancellationToken);
    }

    /// <summary>
    /// Checks if an object exists in the database by its key.
    /// </summary>
    /// <typeparam name="T">The type of the object to check.</typeparam>
    /// <param name="key">The key of the object to check for existence.</param>
    /// <param name="partition">Optional partition to check within.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating if the object exists.</returns>
    public ValueTask<bool> ObjectExistsAsync<T>(object key, string? partition = null, bool withTransaction = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (key, partition, withTransaction, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.RepeatableRead);
                    }

                    try
                    {
                        using var selectCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.SelectExistsFromJsonValueWithKeyAndFullTypeName);

                        selectCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;
                        selectCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = TypeCache<T>.FullName;
                        selectCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        selectCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        using var reader = selectCommand.ExecuteReader();

                        bool returnValue = false;
                        while (reader.Read())
                        {
                            returnValue = true;
                        }

                        transaction?.Commit();

                        return returnValue;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed Reading Object with key \"{state.key}\"", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Reads an object from the database by using the object instance to determine the ID.
    /// </summary>
    /// <typeparam name="T">The type of the object to read.</typeparam>
    /// <param name="obj">An object with the same ID as the one to read.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// /// <param name="progress">Optional progress reporter for deserialization. Reports a value between 0.0 and 1.0 as the object is read.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the retrieved object or default value if not found.</returns>
    public ValueTask<T> ReadObjectAsync<T>(T obj, string? partition = null, bool withTransaction = false,
        IProgress<double>? progress = null, CancellationToken cancellationToken = default)
    {
        return ReadObjectAsync<T>(GetIdFor(obj), partition, withTransaction, progress, cancellationToken);
    }

    /// <summary>
    /// Reads an object from the database by its key.
    /// </summary>
    /// <typeparam name="T">The type of the object to read.</typeparam>
    /// <param name="key">The key of the object to read.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// /// <param name="progress">Optional progress reporter for deserialization. Reports a value between 0.0 and 1.0 as the object is read.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the retrieved object or default value if not found.</returns>
    public ValueTask<T> ReadObjectAsync<T>(object key, string? partition = null, bool withTransaction = false,
        IProgress<double>? progress = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (key, partition, withTransaction, progress, commandBuilder: _commandBuilder, _jsonSerializer, cancellationToken),
                static async (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.RepeatableRead);
                    }

                    try
                    {
                        await using var selectCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.SelectDataFromJsonValueWithKeyAndFullTypeName);

                        selectCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;
                        selectCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = TypeCache<T>.FullName;
                        selectCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        selectCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        await using var reader = await selectCommand.ExecuteReaderAsync(state.cancellationToken).ConfigureAwait(false);

                        T returnValue = default(T);
                        while (reader.Read())
                        {
                            await using var stream = reader.GetStream(reader.GetOrdinal(Queries.DataColumn));

                            if (state.progress is not null)
                            {
                                await using var progressStream = new ProgressStream(stream, state.progress);
                                returnValue = await state._jsonSerializer.DeserializeAsync<T>(progressStream, state.cancellationToken)
                                    .ConfigureAwait(false);
                            }
                            else
                            {
                                returnValue = await state._jsonSerializer.DeserializeAsync<T>(stream, state.cancellationToken)
                                    .ConfigureAwait(false);
                            }
                        }

                        transaction?.Commit();

                        return returnValue;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed Reading Object with key \"{state.key}\"", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Reads the first object that matches the filter criteria.
    /// </summary>
    /// <typeparam name="T">The type of the object to read.</typeparam>
    /// <param name="filter">The filter to apply to the objects.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="progress">Optional progress reporter for deserialization. Reports a value between 0.0 and 1.0 as the object is read.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the first matching object or default value if none found.</returns>
    public async ValueTask<T> ReadFirstObjectAsync<T>(
        FilterBuilder<T> filter,
        string? partition = null,
        bool withTransaction = false,
        IProgress<double>? progress = null,
        CancellationToken cancellationToken = default)
    {
        var results =
            await ReadObjectsAsync(partition, filter, null, 1, withTransaction, progress, cancellationToken)
                .ConfigureAwait(false);

        return results.FirstOrDefault();
    }

    /// <summary>
    /// Reads a single object that matches the filter criteria. Throws an exception if multiple matches are found.
    /// </summary>
    /// <typeparam name="T">The type of the object to read.</typeparam>
    /// <param name="filter">The filter to apply to the objects.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// /// <param name="progress">Optional progress reporter for deserialization. Reports a value between 0.0 and 1.0 as the object is read.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the matching object or default value if none found.</returns>
    /// <exception cref="TychoException">Thrown when multiple matching objects are found.</exception>
    public async ValueTask<T> ReadObjectAsync<T>(
        FilterBuilder<T> filter,
        string? partition = null,
        bool withTransaction = false,
        IProgress<double>? progress = null,
        CancellationToken cancellationToken = default)
    {
        int matches = await CountObjectsAsync(partition, filter, withTransaction, cancellationToken)
            .ConfigureAwait(false);

        if (matches > 1)
        {
            throw new TychoException(
                "Too many matching values were found, please refine your query to limit it to a single match");
        }

        var results =
            await ReadObjectsAsync(partition, filter, null, 1, withTransaction, progress, cancellationToken)
                .ConfigureAwait(false);

        return results.FirstOrDefault();
    }

    /// <summary>
    /// Reads all objects of a specific type matching the optional filter and sort criteria.
    /// </summary>
    /// <typeparam name="T">The type of objects to read.</typeparam>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="filter">Optional filter to apply to the objects.</param>
    /// <param name="sort">Optional sorting to apply to the result set.</param>
    /// <param name="top">Optional limit on the number of objects to return.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="progress">
    ///     Optional progress reporter for the overall read. Reports a value between 0.0 and 1.0 based on rows
    ///     read out of the total matching rows, throttled to whole-percent steps (at most ~100 reports per read).
    ///     The matching rows are counted up front with the same predicate, so supplying a reporter adds one
    ///     count query but does not change how rows are deserialized.
    /// </param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing an enumerable of the matching objects.</returns>
    public ValueTask<IEnumerable<T>> ReadObjectsAsync<T>(
        string? partition = null,
        FilterBuilder<T>? filter = null,
        SortBuilder<T>? sort = null,
        int? top = null,
        bool withTransaction = false,
        IProgress<double>? progress = null,
        CancellationToken cancellationToken = default)
        => ReadObjectsCoreAsync(partition, filter, sort, top, withTransaction, progress, null, cancellationToken);

    /// <summary>
    /// Reads the objects stored under a set of keys, in one round trip.
    /// <para>
    /// Keys lead the primary key, so each is a primary-key probe; a filter on the key
    /// <em>property</em> goes through <c>JSON_EXTRACT</c> instead and scans. Prefer this over a
    /// loop of <see cref="ReadObjectAsync{T}(object, string?, bool, IProgress{double}?, CancellationToken)"/>:
    /// it takes the connection gate once rather than once per key, which matters under
    /// contention, and it measured 2.1–2.7x faster end to end than the loop across batches of
    /// 200 to 24,000 keys on a 250,000-row store. Both include deserialization, which is
    /// identical between them and dominates the remainder; the query alone is roughly 2.5x
    /// faster again.
    /// </para>
    /// <para>
    /// Keys are bound as a single JSON array, so there is no limit on how many may be passed
    /// and no chunking to think about. Keys that are not present are simply absent from the
    /// result, so the result may be shorter than the key set, and its order is the database's,
    /// not the key set's. Duplicate keys yield one object each.
    /// </para>
    /// </summary>
    /// <typeparam name="T">The type of objects to read.</typeparam>
    /// <param name="keys">The keys to read. An empty set returns no objects without querying.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="sort">Optional sorting to apply to the result set.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="progress">Optional progress reporter; see <see cref="ReadObjectsAsync{T}"/>.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the objects found for those keys.</returns>
    public ValueTask<IEnumerable<T>> ReadObjectsByKeysAsync<T>(
        IEnumerable<object> keys,
        string? partition = null,
        SortBuilder<T>? sort = null,
        bool withTransaction = false,
        IProgress<double>? progress = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(keys);

        var keysJson = BuildKeyArrayJson(keys);

        if (keysJson is null)
        {
            return new ValueTask<IEnumerable<T>>(Array.Empty<T>());
        }

        return ReadObjectsCoreAsync<T>(partition, null, sort, null, withTransaction, progress, keysJson, cancellationToken);
    }

    /// <summary>
    /// Renders the key set as a JSON array of strings for JSON_EACH to expand, using the same
    /// ToString() form the single-key overloads bind. Returns null for an empty set, which has
    /// no query to run.
    /// </summary>
    private static string? BuildKeyArrayJson(IEnumerable<object> keys)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartArray();

            var any = false;
            foreach (var key in keys)
            {
                ArgumentNullException.ThrowIfNull(key, nameof(key));

                writer.WriteStringValue(key.ToString());
                any = true;
            }

            if (!any)
            {
                return null;
            }

            writer.WriteEndArray();
        }

        return Encoding.UTF8.GetString(buffer.GetBuffer(), 0, (int)buffer.Length);
    }

    private ValueTask<IEnumerable<T>> ReadObjectsCoreAsync<T>(
        string? partition,
        FilterBuilder<T>? filter,
        SortBuilder<T>? sort,
        int? top,
        bool withTransaction,
        IProgress<double>? progress,
        string? keysJson,
        CancellationToken cancellationToken)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<T>();
        }

        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync<IEnumerable<T>, (string? partition, FilterBuilder<T>? filter, SortBuilder<T>? sort, int? top, bool withTransaction, IProgress<double>? progress, StringBuilder commandBuilder, int commandTimeout, IJsonSerializer jsonSerializer, string? keysJson, KeyColumnRewrite? keyRewrite, CancellationToken cancellationToken)>(
                _connectionGate,
                (partition, filter, sort, top, withTransaction, progress, _commandBuilder, _commandTimeout, _jsonSerializer, keysJson, GetKeyColumnRewriteFor<T>(), cancellationToken),
                static async (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.RepeatableRead);
                    }

                    var commandBuilder = state.commandBuilder;
                    commandBuilder.Clear().Append(
                        state.keysJson is null
                            ? Queries.SelectDataFromJsonValueWithFullTypeName
                            : Queries.SelectDataFromJsonValueWithFullTypeNameAndKeys);

                    // Apply filters and sorting
                    var filterParameters = new FilterParameters();

                    // Resolved once and reused by the progress pre-count below, so the count and
                    // the rows it is measuring can never be built from different predicates.
                    var keyRewrite = state.keyRewrite?.VerifiedFor(conn, TypeCache<T>.FullName);

                    if (state.filter is not null)
                    {
                        state.filter.Build(commandBuilder, state.jsonSerializer, filterParameters, keyRewrite);
                    }

                    if (state.sort is not null)
                    {
                        state.sort.Build(commandBuilder, state.jsonSerializer);
                    }

                    if (state.top is not null)
                    {
                        // The base query and filter/sort fragments do not end with a newline, so
                        // one must be inserted here or LIMIT fuses onto the previous token
                        // (e.g. "$partitionLIMIT 50") and fails to parse.
                        commandBuilder.AppendLine().AppendLine(Queries.Limit(state.top.Value));
                    }

                    using var selectCommand = conn.CreateCommand();

#pragma warning disable CA2100 // Comparison values are parameterized (AddFilterParameters); only validated JSON paths/identifiers are concatenated.
                    selectCommand.CommandText = commandBuilder.ToString();
#pragma warning restore CA2100
                    selectCommand.CommandTimeout = state.commandTimeout;

                    try
                    {
                        // Use cached parameters
                        selectCommand.Parameters.Add(new SqliteParameter(ParameterFullTypeName, SqliteType.Text) { Value = TypeCache<T>.FullName });
                        selectCommand.Parameters.Add(new SqliteParameter(ParameterPartition, SqliteType.Text) { Value = state.partition.AsValueOrEmptyString() });
                        if (state.keysJson is not null)
                        {
                            selectCommand.Parameters.Add(new SqliteParameter(ParameterKeys, SqliteType.Text) { Value = state.keysJson });
                        }

                        selectCommand.AddFilterParameters(filterParameters);

                        // Overall progress needs the result-set size up front. Count with the same
                        // predicate before streaming rows; the select command's text is already
                        // captured, so the shared builder can be reused for the count SQL.
                        long totalRows = 0;
                        var lastReportedStep = -1;

                        if (state.progress is not null)
                        {
                            commandBuilder.Clear().Append(
                                state.keysJson is null
                                    ? Queries.SelectCountFromJsonValueWithFullTypeName
                                    : Queries.SelectCountFromJsonValueWithFullTypeNameAndKeys);

                            var countFilterParameters = new FilterParameters();
                            if (state.filter is not null)
                            {
                                state.filter.Build(commandBuilder, state.jsonSerializer, countFilterParameters, keyRewrite);
                            }

                            using var countCommand = conn.CreateCommand();

#pragma warning disable CA2100 // Comparison values are parameterized (AddFilterParameters); only validated JSON paths/identifiers are concatenated.
                            countCommand.CommandText = commandBuilder.ToString();
#pragma warning restore CA2100
                            countCommand.CommandTimeout = state.commandTimeout;
                            countCommand.Parameters.Add(new SqliteParameter(ParameterFullTypeName, SqliteType.Text) { Value = TypeCache<T>.FullName });
                            countCommand.Parameters.Add(new SqliteParameter(ParameterPartition, SqliteType.Text) { Value = state.partition.AsValueOrEmptyString() });
                            if (state.keysJson is not null)
                            {
                                countCommand.Parameters.Add(new SqliteParameter(ParameterKeys, SqliteType.Text) { Value = state.keysJson });
                            }

                            countCommand.AddFilterParameters(countFilterParameters);

                            await using var countReader = await countCommand.ExecuteReaderAsync(state.cancellationToken).ConfigureAwait(false);
                            if (countReader.Read())
                            {
                                totalRows = countReader.GetInt64(0);
                            }

                            if (state.top is not null && totalRows > state.top.Value)
                            {
                                totalRows = state.top.Value;
                            }

                            state.progress.Report(0.0);
                            lastReportedStep = 0;
                        }

                        // Use CommandBehavior.SequentialAccess for better performance
                        await using var reader = await selectCommand.ExecuteReaderAsync(CommandBehavior.SequentialAccess, state.cancellationToken).ConfigureAwait(false);

                        // Pre-allocate collection to reduce resizing
                        List<T> objects;

                        if (state.top.HasValue)
                        {
                            objects = new List<T>(state.top.Value);
                        }
                        else
                        {
                            objects = new List<T>(128); // Default capacity to avoid too many resizes
                        }

                        // Read each row's bytes into a reused in-memory stream, then
                        // deserialize from it. Deserializing from the in-memory stream is
                        // materially cheaper than deserializing directly from the SqliteBlob
                        // reader stream (measured), because the serializer's async path over an
                        // in-memory stream completes synchronously without per-read allocations.
                        const int bufferSize = 32768; // 32 KB buffer
                        byte[] buffer = ArrayPool<byte>.Shared.Rent(bufferSize);

                        // Reuse single RecyclableMemoryStream across all rows to avoid per-row allocation
                        using var memoryStream = _memoryStreamManager.GetStream("TychoDB.ReadObjects");

                        try
                        {
                            int dataOrdinal = reader.GetOrdinal(Queries.DataColumn);

                            // Fast path is available when the serializer can deserialize straight
                            // from a UTF-8 span. Resolved once per read, not per row. Progress is
                            // row-count based, so reporting never forces the slow streaming path.
                            var utf8Deserializer = state.jsonSerializer as IUtf8JsonDeserializer;

                            long rowsRead = 0;

                            while (reader.Read())
                            {
                                if (state.cancellationToken.IsCancellationRequested)
                                {
                                    break;
                                }

                                if (utf8Deserializer is not null)
                                {
                                    // The reader has already materialized the row's value, so hand
                                    // its UTF-8 bytes straight to the serializer. Avoids, per row:
                                    // an extra Stream allocation, a second full copy of every byte
                                    // into the scratch stream, and the ~4 async state-machine
                                    // transitions (ReadAsync loop, DeserializeAsync, DisposeAsync)
                                    // that dominated large reads.
                                    objects.Add(
                                        utf8Deserializer.Deserialize<T>(
                                            reader.GetFieldValue<byte[]>(dataOrdinal)));
                                }
                                else
                                {
                                    // Reset stream for reuse
                                    memoryStream.SetLength(0);

                                    int bytesRead;

                                    await using var stream = reader.GetStream(dataOrdinal);

                                    while ((bytesRead = await stream
                                               .ReadAsync(buffer, 0, buffer.Length, state.cancellationToken)
                                               .ConfigureAwait(false)) > 0)
                                    {
                                        memoryStream.Write(buffer, 0, bytesRead);
                                    }

                                    memoryStream.Position = 0;
                                    objects.Add(await state.jsonSerializer
                                        .DeserializeAsync<T>(memoryStream, state.cancellationToken).ConfigureAwait(false));
                                }

                                ++rowsRead;

                                if (state.progress is not null && totalRows > 0)
                                {
                                    // Throttle to whole-percent steps so a large read posts at most
                                    // ~100 reports instead of one per row.
                                    var step = (int)Math.Min(100, rowsRead * 100 / totalRows);
                                    if (step != lastReportedStep)
                                    {
                                        lastReportedStep = step;
                                        state.progress.Report(Math.Min(1.0, (double)rowsRead / totalRows));
                                    }
                                }
                            }

                            if (state.progress is not null
                                && lastReportedStep < 100
                                && !state.cancellationToken.IsCancellationRequested)
                            {
                                state.progress.Report(1.0);
                            }
                        }
                        finally
                        {
                            // Return the rented buffer
                            ArrayPool<byte>.Shared.Return(buffer);
                        }

                        transaction?.Commit();

                        return objects;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed Reading Objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Reads a specific property from objects of a given type matching the optional filter criteria.
    /// </summary>
    /// <typeparam name="TIn">The type of the source objects.</typeparam>
    /// <typeparam name="TOut">The type of the property to extract.</typeparam>
    /// <param name="innerObjectSelection">An expression that selects the property to extract.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="filter">Optional filter to apply to the objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing an array of the extracted property values.</returns>
    public async ValueTask<TOut[]> ReadObjectsAsync<TIn, TOut>(
        Expression<Func<TIn, TOut>> innerObjectSelection,
        string? partition = null,
        FilterBuilder<TIn>? filter = null,
        bool withTransaction = false,
        CancellationToken cancellationToken = default)
    {
        var results =
            await ReadObjectsWithKeysAsync(innerObjectSelection, partition, filter, withTransaction, cancellationToken)
                .ConfigureAwait(false);

        return results.Select(x => x.InnerObject).ToArray();
    }

    /// <summary>
    /// Reads a specific property from objects of a given type along with their keys.
    /// </summary>
    /// <typeparam name="TIn">The type of the source objects.</typeparam>
    /// <typeparam name="TOut">The type of the property to extract.</typeparam>
    /// <param name="innerObjectSelection">An expression that selects the property to extract.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="filter">Optional filter to apply to the objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing an enumerable of tuples with each object's key and the extracted property.</returns>
    public ValueTask<IEnumerable<(string Key, TOut InnerObject)>> ReadObjectsWithKeysAsync<TIn, TOut>(
        Expression<Func<TIn, TOut>> innerObjectSelection,
        string? partition = null,
        FilterBuilder<TIn>? filter = null,
        bool withTransaction = false,
        CancellationToken cancellationToken = default)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<TIn>();
        }

        EnsureConnected();

        string selectionPath = QueryPropertyPath.BuildPath(innerObjectSelection, NameResolver);

        return _connection
            .WithConnectionBlockAsync<IEnumerable<(string Key, TOut InnerObject)>, (string selectionPath, string? partition, FilterBuilder<TIn>? filter, bool withTransaction, StringBuilder commandBuilder, IJsonSerializer jsonSerializer, KeyColumnRewrite? keyRewrite, CancellationToken cancellationToken)>(
                _connectionGate,
                (selectionPath, partition, filter, withTransaction, _commandBuilder, _jsonSerializer, keyRewrite: GetKeyColumnRewriteFor<TIn>(), cancellationToken),
                static async (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.RepeatableRead);
                    }

                    var objects = new List<(string, TOut)>();

                    try
                    {
                        await using var selectCommand = conn.CreateCommand();

                        var commandBuilder = state.commandBuilder;
                        commandBuilder.Clear().Append(Queries.ExtractDataAndKeyFromJsonValueWithFullTypeName(state.selectionPath));

                        selectCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value =
                            typeof(TIn).FullName;
                        selectCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

                        var filterParameters = new FilterParameters();
                        if (state.filter is not null)
                        {
                            state.filter.Build(
                                commandBuilder,
                                state.jsonSerializer,
                                filterParameters,
                                state.keyRewrite?.VerifiedFor(conn, typeof(TIn).FullName!));
                        }

#pragma warning disable CA2100 // Comparison values are parameterized (AddFilterParameters); only validated JSON paths/identifiers are concatenated.
                        selectCommand.CommandText = commandBuilder.ToString();
#pragma warning restore CA2100
                        selectCommand.AddFilterParameters(filterParameters);

                        await using var reader = await selectCommand.ExecuteReaderAsync(state.cancellationToken).ConfigureAwait(false);

                        int keyOrdinal = reader.GetOrdinal(Queries.KeyColumn);
                        int dataOrdinal = reader.GetOrdinal(Queries.DataColumn);

                        while (reader.Read())
                        {
                            string key = reader.GetString(keyOrdinal);

                            // The member is absent from this document (never written, or
                            // stored as JSON null). There is nothing to deserialize, and the
                            // absence is not an error, so yield the default for TOut.
                            if (reader.IsDBNull(dataOrdinal))
                            {
                                objects.Add((key, default!));
                                continue;
                            }

                            await using var innerObjectStream = reader.GetStream(dataOrdinal);
                            var innerObject = await state.jsonSerializer
                                .DeserializeAsync<TOut>(innerObjectStream, state.cancellationToken).ConfigureAwait(false);

                            objects.Add((key, innerObject));
                        }

                        transaction?.Commit();
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException("Failed Reading Objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }

                    return objects;
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Deletes an object from the database by using the object instance to determine the ID.
    /// </summary>
    /// <typeparam name="T">The type of the object to delete.</typeparam>
    /// <param name="obj">The object to delete.</param>
    /// <param name="partition">Optional partition containing the object.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> DeleteObjectAsync<T>(T obj, string? partition = null, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        return DeleteObjectWithKeyAsync<T>(GetIdFor(obj), partition, withTransaction, cancellationToken);
    }

    /// <summary>
    /// Deletes an object from the database by its key.
    /// </summary>
    /// <typeparam name="T">The type of the object to delete.</typeparam>
    /// <param name="key">The key of the object to delete.</param>
    /// <param name="partition">Optional partition containing the object.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> DeleteObjectWithKeyAsync<T>(object key, string? partition = null, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<T>();
        }

        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (key, partition, withTransaction, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        using var deleteCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.DeleteDataFromJsonValueWithKeyAndFullTypeName);

                        deleteCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;
                        deleteCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = TypeCache<T>.FullName;
                        deleteCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        deleteCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        int deletionCount = deleteCommand.ExecuteNonQuery();

                        transaction?.Commit();

                        return deletionCount == 1;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed to delete object with key \"{state.key}\"", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Deletes objects of a specific type matching the optional filter criteria.
    /// </summary>
    /// <typeparam name="T">The type of objects to delete.</typeparam>
    /// <param name="partition">Optional partition containing the objects.</param>
    /// <param name="filter">Optional filter to apply to the objects.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the count of deleted objects.</returns>
    public ValueTask<int> DeleteObjectsAsync<T>(string? partition = null, FilterBuilder<T>? filter = null,
        bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<T>();
        }

        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (partition, filter, withTransaction, commandBuilder: _commandBuilder, _jsonSerializer, keyRewrite: GetKeyColumnRewriteFor<T>()),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        using var deleteCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.DeleteDataFromJsonValueWithFullTypeName);

                        deleteCommand.Parameters.Add(ParameterFullTypeName, SqliteType.Text).Value = TypeCache<T>.FullName;
                        deleteCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

                        var filterParameters = new FilterParameters();
                        if (state.filter is not null)
                        {
                            state.filter.Build(
                                state.commandBuilder,
                                state._jsonSerializer,
                                filterParameters,
                                state.keyRewrite?.VerifiedFor(conn, TypeCache<T>.FullName));
                        }

#pragma warning disable CA2100 // Comparison values are parameterized (AddFilterParameters); only validated JSON paths/identifiers are concatenated.
                        deleteCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100
                        deleteCommand.AddFilterParameters(filterParameters);

                        int deletionCount = deleteCommand.ExecuteNonQuery();

                        transaction?.Commit();

                        return deletionCount;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException("Failed to delete objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Deletes all objects from a specific partition.
    /// </summary>
    /// <param name="partition">The partition to delete all objects from.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the count of deleted objects.</returns>
    public ValueTask<int> DeleteObjectsAsync(string partition, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (partition, withTransaction, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        using var deleteCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.DeleteDataFromJsonValueWithPartition);

                        deleteCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        deleteCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        int deletionCount = deleteCommand.ExecuteNonQuery();

                        transaction?.Commit();

                        return deletionCount;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException("Failed to delete objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Deletes all objects from the database.
    /// </summary>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the count of deleted objects.</returns>
    public ValueTask<int> DeleteObjectsAsync(bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (withTransaction, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        using var deleteCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.DeleteDataFromJsonValue);

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        deleteCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        int deletionCount = deleteCommand.ExecuteNonQuery();

                        transaction?.Commit();

                        return deletionCount;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException("Failed to delete objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Writes a binary large object (BLOB) to the database.
    /// </summary>
    /// <param name="stream">The stream containing the BLOB data.</param>
    /// <param name="key">The key to identify the BLOB.</param>
    /// <param name="partition">Optional partition to store the BLOB in.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> WriteBlobAsync(Stream stream, object key, string? partition = null,
        bool withTransaction = true, CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (stream, key, partition, withTransaction, cancellationToken),
                static async (conn, state) =>
                {
                    int writeCount = 0;

                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        await using var insertCommand = conn.CreateCommand();
                        insertCommand.CommandText = Queries.InsertOrReplaceBlob;

                        insertCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;
                        insertCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();
                        insertCommand.Parameters.AddWithValue(ParameterBlobLength, state.stream.Length);

                        long rowId = insertCommand.ExecuteScalar() is long id ? id : 0;

                        writeCount += rowId > 0 ? 1 : 0;

                        if (writeCount > 0)
                        {
                            await using (var writeStream = new SqliteBlob(conn, TableStreamValue, TableStreamValueDataColumn,
                                             rowId))
                            {
                                await state.stream.CopyToAsync(writeStream, state.cancellationToken).ConfigureAwait(false);
                            }
                        }

                        transaction?.Commit();
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed Writing Objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }

                    return writeCount == 1;
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Checks if a BLOB exists in the database by its key.
    /// </summary>
    /// <param name="key">The key of the BLOB to check for existence.</param>
    /// <param name="partition">Optional partition to check within.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating if the BLOB exists.</returns>
    public ValueTask<bool> BlobExistsAsync(object key, string? partition = null,
        CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (key, partition, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    try
                    {
                        using var selectCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.SelectExistsFromStreamValueWithKey);

                        selectCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;

                        selectCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        selectCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        using var reader = selectCommand.ExecuteReader();

                        bool returnValue = false;
                        while (reader.Read())
                        {
                            returnValue = true;
                        }

                        return returnValue;
                    }
                    catch (Exception ex)
                    {
                        throw new TychoException($"Failed Reading Object with key \"{state.key}\"", ex);
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Reads a BLOB from the database by its key.
    /// </summary>
    /// <param name="key">The key of the BLOB to read.</param>
    /// <param name="partition">Optional partition to read from.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a Stream with the BLOB data, or Stream.Null if not found.</returns>
    public ValueTask<Stream> ReadBlobAsync(object key, string? partition = null,
        CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (key, partition, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    try
                    {
                        using var selectCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.SelectDataFromStreamValueWithKey);

                        selectCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;

                        selectCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        selectCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        using var reader = selectCommand.ExecuteReader();

                        Stream returnValue = Stream.Null;
                        while (reader.Read())
                        {
                            returnValue = reader.GetStream(reader.GetOrdinal(Queries.DataColumn));
                        }

                        return returnValue;
                    }
                    catch (Exception ex)
                    {
                        throw new TychoException($"Failed Reading Object with key \"{state.key}\"", ex);
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Deletes a BLOB from the database by its key.
    /// </summary>
    /// <param name="key">The key of the BLOB to delete.</param>
    /// <param name="partition">Optional partition containing the BLOB.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> DeleteBlobAsync(object key, string? partition = null, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (key, partition, withTransaction, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        using var deleteCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.DeleteDataFromStreamValueWithKey);

                        deleteCommand.Parameters.Add(ParameterKey, SqliteType.Text).Value = state.key;
                        deleteCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        deleteCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        int deletionCount = deleteCommand.ExecuteNonQuery();

                        transaction?.Commit();

                        return deletionCount == 1;
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException($"Failed to delete object with key \"{state.key}\"", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Deletes all BLOBs from a specific partition.
    /// </summary>
    /// <param name="partition">The partition to delete all BLOBs from.</param>
    /// <param name="withTransaction">Whether to use a transaction for the operation.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a tuple with success flag and count of deleted BLOBs.</returns>
    public ValueTask<(bool Successful, int Count)> DeleteBlobsAsync(string partition, bool withTransaction = true,
        CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (partition, withTransaction, commandBuilder: _commandBuilder),
                static (conn, state) =>
                {
                    SqliteTransaction? transaction = null;

                    if (state.withTransaction)
                    {
                        transaction = conn.BeginTransaction(IsolationLevel.Serializable);
                    }

                    try
                    {
                        using var deleteCommand = conn.CreateCommand();

                        state.commandBuilder.Clear().Append(Queries.DeleteDataFromStreamValueWithPartition);
                        deleteCommand.Parameters.Add(ParameterPartition, SqliteType.Text).Value =
                            state.partition.AsValueOrEmptyString();

#pragma warning disable CA2100 // Review SQL queries for security vulnerabilities
                        deleteCommand.CommandText = state.commandBuilder.ToString();
#pragma warning restore CA2100 // Review SQL queries for security vulnerabilities

                        int deletionCount = deleteCommand.ExecuteNonQuery();

                        transaction?.Commit();

                        return (deletionCount > 0, deletionCount);
                    }
                    catch (Exception ex)
                    {
                        transaction?.Rollback();
                        throw new TychoException("Failed to delete objects", ex);
                    }
                    finally
                    {
                        transaction?.Dispose();
                    }
                },
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Creates an index for a specific property of a registered type.
    /// </summary>
    /// <typeparam name="TObj">The type of objects to index.</typeparam>
    /// <param name="propertyPath">An expression that defines the property path to index.</param>
    /// <param name="indexName">The name to give to the index.</param>
    /// <returns>The current Tycho instance for method chaining.</returns>
    public Tycho CreateIndex<TObj>(Expression<Func<TObj, object>> propertyPath, string indexName)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<TObj>();
        }

        return CreateIndexCore(
            indexName,
            ToSafeIdentifier(GetSafeTypeName<TObj>()),
            new[] { (QueryPropertyPath.BuildPath(propertyPath, NameResolver), QueryPropertyPath.IsNumeric(propertyPath)) },
            TypeCache<TObj>.FullName);
    }

    /// <summary>
    /// Describes one logical index: the physical SQLite index name, the DDL, and the
    /// identity under which it is recorded in the TychoIndex metadata table.
    /// </summary>
    private readonly record struct IndexDefinition(
        string IndexName,
        string MetadataTypeName,
        string PhysicalName,
        string LegacyPhysicalName,
        string CommandText,
        (string PropertyPathString, bool IsNumeric)[] PropertyPaths);

    /// <summary>
    /// Builds the physical index name and the CREATE INDEX statement for a set of
    /// indexed property paths. Every CreateIndex overload funnels through here, so
    /// the generated DDL has exactly one definition.
    /// <para>
    /// When <paramref name="fullTypeName"/> is known (the generic overloads) the index
    /// is partial and scoped to that type, and its physical name is suffixed with a
    /// stable hash of the full type name so two same-named types in different
    /// namespaces no longer collide on one index.
    /// </para>
    /// </summary>
    private static IndexDefinition BuildIndexDefinition(
        string indexName,
        string objectTypeName,
        (string PropertyPathString, bool IsNumeric)[] propertyPaths,
        string? fullTypeName)
    {
        string legacyName = $"idx_{indexName}_{objectTypeName}";

        string physicalName = fullTypeName is null
            ? legacyName
            : $"{legacyName}_{StableHashSuffix(fullTypeName)}";

        return new IndexDefinition(
            indexName,
            fullTypeName ?? objectTypeName,
            physicalName,
            legacyName,
            Queries.CreateIndexForJsonValue(physicalName, propertyPaths, fullTypeName),
            propertyPaths);
    }

    /// <summary>
    /// Deterministic 32-bit FNV-1a hash rendered as 8 hex chars. String.GetHashCode
    /// is randomized per process and must not be used for a name persisted in the
    /// database schema.
    /// </summary>
    private static string StableHashSuffix(string value)
    {
        const uint offsetBasis = 2166136261;
        const uint prime = 16777619;

        uint hash = offsetBasis;
        foreach (char c in value)
        {
            hash = (hash ^ (byte)(c & 0xFF)) * prime;
            hash = (hash ^ (byte)(c >> 8)) * prime;
        }

        return hash.ToString("x8", System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Validates the identifiers and paths that are concatenated into index DDL
    /// (they cannot be parameterized) and returns the path/numeric pairs.
    /// </summary>
    private static (string PropertyPathString, bool IsNumeric)[] ValidateIndexInputs(
        string indexName,
        string objectTypeName,
        (string PropertyPathString, bool IsNumeric)[] propertyPaths,
        string pathParamName)
    {
        QueryPropertyPath.ValidateIdentifier(objectTypeName, nameof(objectTypeName));
        QueryPropertyPath.ValidateIdentifier(indexName, nameof(indexName));

        for (int i = 0; i < propertyPaths.Length; i++)
        {
            // Name the offending element so the exception identifies which path failed
            // rather than only the collection it came from.
            var paramName = propertyPaths.Length == 1
                ? pathParamName
                : $"{pathParamName}[{i.ToString(System.Globalization.CultureInfo.InvariantCulture)}]";

            QueryPropertyPath.ValidatePath(propertyPaths[i].PropertyPathString, paramName);
        }

        return propertyPaths;
    }

    /// <summary>
    /// Validates an index name loaded from the <c>TychoIndex</c> metadata table before
    /// it is concatenated into DDL. Tycho only ever writes validated names there, but
    /// the value is read back out of the database file, so it is re-checked rather than
    /// trusted.
    /// </summary>
    private static string ValidateStoredIndexName(string physicalName)
    {
        QueryPropertyPath.ValidateIdentifier(physicalName, nameof(physicalName));
        return physicalName;
    }

    private static void ExecuteNonQuery(SqliteConnection conn, string commandText)
    {
        using var command = conn.CreateCommand();

#pragma warning disable CA2100 // Only validated identifiers/paths are concatenated (ValidateIndexInputs).
        command.CommandText = commandText;
#pragma warning restore CA2100

        command.ExecuteNonQuery();
    }

    /// <summary>
    /// Brings the schema in line with one index declaration.
    /// <para>
    /// Mobile apps declare their indexes on every launch, so the already-current case
    /// must be cheap: one metadata lookup and two sqlite_master probes, no DDL. The probe
    /// reads the physical index's stored DDL rather than its mere presence, so a
    /// same-named index of another shape — the one 4.x built under the name the string
    /// overload still uses, which <c>CREATE INDEX IF NOT EXISTS</c> would keep without a
    /// word — counts as stale, and a stale index is rebuilt.
    /// </para>
    /// <para>
    /// With <paramref name="migrateInline"/> every change happens here. Without it, nothing
    /// is written while the index an earlier release built for this declaration can stand
    /// in for it, and the work is left to <see cref="Optimize"/>; a declaration with no such
    /// index is built here either way, because no index is the slower outcome.
    /// </para>
    /// <para>
    /// An index under the legacy name goes once the current one serves — unless another
    /// TychoIndex row records that name as its own index, as the string overload's does
    /// when an app declares one name through both overloads; that index is not this
    /// declaration's, so it neither serves it nor is dropped for it.
    /// </para>
    /// </summary>
    /// <returns>True when work was left to <see cref="Optimize"/>.</returns>
    private static bool ExecuteCreateIndex(SqliteConnection conn, IndexDefinition definition, bool migrateInline)
    {
        using var transaction = conn.BeginTransaction(IsolationLevel.Serializable);

        try
        {
            var recorded = ReadRecordedIndex(conn, definition.IndexName, definition.MetadataTypeName);
            string? physicalSql = ReadIndexSql(conn, definition.PhysicalName);
            bool hasLegacyName = !string.Equals(definition.LegacyPhysicalName, definition.PhysicalName, StringComparison.Ordinal);
            string? legacySql = hasLegacyName ? ReadIndexSql(conn, definition.LegacyPhysicalName) : null;
            bool legacyOrphan = legacySql is not null
                && !IsRecordedByAnotherIndex(conn, definition.LegacyPhysicalName, definition.IndexName, definition.MetadataTypeName);

            if (string.Equals(physicalSql, Queries.StoredIndexSql(definition.CommandText), StringComparison.Ordinal))
            {
                if (!IsRecorded(recorded, definition))
                {
                    UpsertIndexMetadata(conn, definition);
                }

                if (legacyOrphan && migrateInline)
                {
                    ExecuteNonQuery(conn, Queries.DropIndex(definition.LegacyPhysicalName));
                }

                transaction.Commit();
                return legacyOrphan && !migrateInline;
            }

            string? previousSql = hasLegacyName ? (legacyOrphan ? legacySql : null) : physicalSql;

            if (!migrateInline
                && previousSql is not null
                && definition.PropertyPaths.Length > 0
                && Queries.IndexStandsInFor(previousSql, definition.PropertyPaths[0]))
            {
                transaction.Commit();
                return true;
            }

            if (recorded is { } stale && !string.Equals(stale.PhysicalName, definition.PhysicalName, StringComparison.Ordinal))
            {
                ExecuteNonQuery(conn, Queries.DropIndex(ValidateStoredIndexName(stale.PhysicalName)));
            }

            if (physicalSql is not null)
            {
                ExecuteNonQuery(conn, Queries.DropIndex(definition.PhysicalName));
            }

            if (legacyOrphan)
            {
                ExecuteNonQuery(conn, Queries.DropIndex(definition.LegacyPhysicalName));
            }

            ExecuteNonQuery(conn, definition.CommandText);
            UpsertIndexMetadata(conn, definition);

            transaction.Commit();
            return false;
        }
        catch (Exception ex)
        {
            transaction.Rollback();
            throw new TychoException($"Failed to Create Index: {definition.PhysicalName}", ex);
        }
    }

    /// <summary>
    /// Applies a declaration and notes whether it left work for <see cref="Optimize"/>.
    /// Runs under the gate.
    /// </summary>
    private bool DeclareIndex(SqliteConnection conn, IndexDefinition definition)
    {
        var key = (definition.IndexName, definition.MetadataTypeName);

        if (ExecuteCreateIndex(conn, definition, migrateInline: _autoOptimize))
        {
            _deferredIndexes[key] = definition;
        }
        else
        {
            _deferredIndexes.Remove(key);
        }

        return true;
    }

    /// <summary>One row of the TychoIndex metadata table, as stored.</summary>
    private readonly record struct IndexMetadataRow(string PhysicalName, string Definition, long ShapeVersion);

    private static IndexMetadataRow? ReadRecordedIndex(SqliteConnection conn, string indexName, string typeName)
    {
        using var lookup = conn.CreateCommand();
        lookup.CommandText = Queries.SelectIndexMetadata;
        lookup.Parameters.Add(new SqliteParameter("$indexName", SqliteType.Text) { Value = indexName });
        lookup.Parameters.Add(new SqliteParameter("$fullTypeName", SqliteType.Text) { Value = typeName });

        using var reader = lookup.ExecuteReader();

        return reader.Read()
            ? new IndexMetadataRow(reader.GetString(0), reader.GetString(1), reader.GetInt64(2))
            : null;
    }

    private static bool IsRecorded(IndexMetadataRow? recorded, IndexDefinition definition)
        => recorded is { } row
           && row.ShapeVersion == IndexShapeVersion
           && string.Equals(row.Definition, definition.CommandText, StringComparison.Ordinal);

    /// <summary>The stored DDL of the index named, or null when the schema has no such index.</summary>
    private static string? ReadIndexSql(SqliteConnection conn, string physicalName)
    {
        using var lookup = conn.CreateCommand();
        lookup.CommandText = Queries.SelectIndexSql;
        lookup.Parameters.Add(new SqliteParameter("$physicalName", SqliteType.Text) { Value = physicalName });
        return lookup.ExecuteScalar() as string;
    }

    /// <summary>
    /// Whether a TychoIndex row other than the one identified records
    /// <paramref name="physicalName"/> as its own index.
    /// </summary>
    private static bool IsRecordedByAnotherIndex(SqliteConnection conn, string physicalName, string indexName, string fullTypeName)
    {
        using var lookup = conn.CreateCommand();
        lookup.CommandText = Queries.SelectIndexRecordedByAnother;
        lookup.Parameters.Add(new SqliteParameter("$physicalName", SqliteType.Text) { Value = physicalName });
        lookup.Parameters.Add(new SqliteParameter("$indexName", SqliteType.Text) { Value = indexName });
        lookup.Parameters.Add(new SqliteParameter("$fullTypeName", SqliteType.Text) { Value = fullTypeName });
        return lookup.ExecuteScalar() is not null;
    }

    private static void UpsertIndexMetadata(SqliteConnection conn, IndexDefinition definition)
    {
        using var upsert = conn.CreateCommand();
        upsert.CommandText = Queries.UpsertIndexMetadata;
        upsert.Parameters.Add(new SqliteParameter("$indexName", SqliteType.Text) { Value = definition.IndexName });
        upsert.Parameters.Add(new SqliteParameter("$fullTypeName", SqliteType.Text) { Value = definition.MetadataTypeName });
        upsert.Parameters.Add(new SqliteParameter("$physicalName", SqliteType.Text) { Value = definition.PhysicalName });
        upsert.Parameters.Add(new SqliteParameter("$definition", SqliteType.Text) { Value = definition.CommandText });
        upsert.Parameters.Add(new SqliteParameter("$shapeVersion", SqliteType.Integer) { Value = IndexShapeVersion });
        upsert.ExecuteNonQuery();
    }

    /// <summary>
    /// The name the same declaration had before physical names carried a hash of the
    /// type: the name 4.x built it under, and the string overload still does. Null when
    /// the recorded name carries no hash of the recorded type — the string overload's
    /// own rows, whose legacy name is their physical name.
    /// </summary>
    private static string? LegacyPhysicalNameOf(string physicalName, string fullTypeName)
    {
        string suffix = string.Concat("_", StableHashSuffix(fullTypeName));

        return physicalName.Length > suffix.Length && physicalName.EndsWith(suffix, StringComparison.Ordinal)
            ? physicalName[..^suffix.Length]
            : null;
    }

    private Tycho CreateIndexCore(
        string indexName,
        string objectTypeName,
        (string PropertyPathString, bool IsNumeric)[] propertyPaths,
        string? fullTypeName = null,
        string pathParamName = "propertyPaths")
    {
        EnsureConnected();

        var definition = BuildIndexDefinition(
            indexName,
            objectTypeName,
            ValidateIndexInputs(indexName, objectTypeName, propertyPaths, pathParamName),
            fullTypeName);

        _connection
            .WithConnectionBlock(
                _connectionGate,
                (tycho: this, definition),
                static (conn, state) => state.tycho.DeclareIndex(conn, state.definition),
                _persistConnection);

        return this;
    }

    private ValueTask<bool> CreateIndexCoreAsync(
        string indexName,
        string objectTypeName,
        (string PropertyPathString, bool IsNumeric)[] propertyPaths,
        CancellationToken cancellationToken,
        string? fullTypeName = null,
        string pathParamName = "propertyPaths")
    {
        EnsureConnected();

        var definition = BuildIndexDefinition(
            indexName,
            objectTypeName,
            ValidateIndexInputs(indexName, objectTypeName, propertyPaths, pathParamName),
            fullTypeName);

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (tycho: this, definition),
                static (conn, state) => state.tycho.DeclareIndex(conn, state.definition),
                _persistConnection,
                cancellationToken);
    }

    /// <summary>
    /// Creates an index for a specific property using manual configuration.
    /// </summary>
    /// <param name="propertyPathString">The JSON path to the property to index.</param>
    /// <param name="isNumeric">Whether the property is numeric (affects index performance).</param>
    /// <param name="objectTypeName">The name of the object type.</param>
    /// <param name="indexName">The name to give to the index.</param>
    /// <returns>The current Tycho instance for method chaining.</returns>
    public Tycho CreateIndex(string propertyPathString, bool isNumeric, string objectTypeName, string indexName)
        => CreateIndexCore(
            indexName,
            objectTypeName,
            new[] { (propertyPathString, isNumeric) },
            pathParamName: nameof(propertyPathString));

    /// <summary>
    /// Asynchronously creates an index for a specific property of a registered type.
    /// </summary>
    /// <typeparam name="TObj">The type of objects to index.</typeparam>
    /// <param name="propertyPath">An expression that defines the property path to index.</param>
    /// <param name="indexName">The name to give to the index.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> CreateIndexAsync<TObj>(Expression<Func<TObj, object>> propertyPath, string indexName,
        CancellationToken cancellationToken = default)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<TObj>();
        }

        return CreateIndexCoreAsync(
            indexName,
            ToSafeIdentifier(GetSafeTypeName<TObj>()),
            new[] { (QueryPropertyPath.BuildPath(propertyPath, NameResolver), QueryPropertyPath.IsNumeric(propertyPath)) },
            cancellationToken,
            TypeCache<TObj>.FullName);
    }

    /// <summary>
    /// Asynchronously creates an index for a specific property using manual configuration.
    /// </summary>
    /// <param name="propertyPathString">The JSON path to the property to index.</param>
    /// <param name="isNumeric">Whether the property is numeric (affects index performance).</param>
    /// <param name="objectTypeName">The name of the object type.</param>
    /// <param name="indexName">The name to give to the index.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> CreateIndexAsync(string propertyPathString, bool isNumeric, string objectTypeName,
        string indexName, CancellationToken cancellationToken = default)
        => CreateIndexCoreAsync(
            indexName,
            objectTypeName,
            new[] { (propertyPathString, isNumeric) },
            cancellationToken,
            pathParamName: nameof(propertyPathString));

    /// <summary>
    /// Creates a composite index on multiple properties of a registered type.
    /// </summary>
    /// <typeparam name="TObj">The type of objects to index.</typeparam>
    /// <param name="propertyPaths">An array of expressions that define the property paths to index.</param>
    /// <param name="indexName">The name to give to the index.</param>
    /// <returns>The current Tycho instance for method chaining.</returns>
    public Tycho CreateIndex<TObj>(Expression<Func<TObj, object>>[] propertyPaths, string indexName)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<TObj>();
        }

        return CreateIndexCore(indexName, ToSafeIdentifier(GetSafeTypeName<TObj>()), ProcessIndexPaths(propertyPaths, NameResolver), TypeCache<TObj>.FullName);
    }

    /// <summary>
    /// Resolves each indexed property expression to its JSON path and numeric
    /// classification. The same <see cref="QueryPropertyPath"/> helpers back the
    /// filter builder, so an index and the filters over it agree on the SQL
    /// expression by construction — including the JSON member names, which both
    /// resolve through <paramref name="nameResolver"/>.
    /// </summary>
    private static (string PropertyPathString, bool IsNumeric)[] ProcessIndexPaths<TObj>(
        Expression<Func<TObj, object>>[] propertyPaths,
        IJsonPropertyNameResolver? nameResolver)
    {
        ArgumentNullException.ThrowIfNull(propertyPaths);

        var processed = new (string PropertyPathString, bool IsNumeric)[propertyPaths.Length];
        for (int i = 0; i < propertyPaths.Length; i++)
        {
            processed[i] = (QueryPropertyPath.BuildPath(propertyPaths[i], nameResolver), QueryPropertyPath.IsNumeric(propertyPaths[i]));
        }

        return processed;
    }

    /// <summary>
    /// Asynchronously creates a composite index on multiple properties of a registered type.
    /// </summary>
    /// <typeparam name="TObj">The type of objects to index.</typeparam>
    /// <param name="propertyPaths">An array of expressions that define the property paths to index.</param>
    /// <param name="indexName">The name to give to the index.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing a boolean indicating success or failure.</returns>
    public ValueTask<bool> CreateIndexAsync<TObj>(Expression<Func<TObj, object>>[] propertyPaths, string indexName,
        CancellationToken cancellationToken = default)
    {
        if (_requireTypeRegistration)
        {
            CheckHasRegisteredType<TObj>();
        }

        return CreateIndexCoreAsync(indexName, ToSafeIdentifier(GetSafeTypeName<TObj>()), ProcessIndexPaths(propertyPaths, NameResolver), cancellationToken, TypeCache<TObj>.FullName);
    }

    /// <summary>
    /// Drops an index previously created for <typeparamref name="TObj"/>, together
    /// with its metadata record.
    /// </summary>
    /// <typeparam name="TObj">The indexed type.</typeparam>
    /// <param name="indexName">The logical index name passed to CreateIndex.</param>
    /// <returns>True if an index was dropped; false if no such index was recorded.</returns>
    public bool DropIndex<TObj>(string indexName)
    {
        EnsureConnected();
        QueryPropertyPath.ValidateIdentifier(indexName, nameof(indexName));

        return _connection
            .WithConnectionBlock(
                _connectionGate,
                (tycho: this, indexName, typeName: TypeCache<TObj>.FullName),
                static (conn, state) => state.tycho.ExecuteDropIndex(conn, state.indexName, state.typeName),
                _persistConnection);
    }

    /// <summary>
    /// Asynchronously drops an index previously created for <typeparamref name="TObj"/>.
    /// </summary>
    /// <typeparam name="TObj">The indexed type.</typeparam>
    /// <param name="indexName">The logical index name passed to CreateIndex.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>True if an index was dropped; false if no such index was recorded.</returns>
    public ValueTask<bool> DropIndexAsync<TObj>(string indexName, CancellationToken cancellationToken = default)
    {
        EnsureConnected();
        QueryPropertyPath.ValidateIdentifier(indexName, nameof(indexName));

        return _connection
            .WithConnectionBlockAsync(
                _connectionGate,
                (tycho: this, indexName, typeName: TypeCache<TObj>.FullName),
                static (conn, state) => state.tycho.ExecuteDropIndex(conn, state.indexName, state.typeName),
                _persistConnection,
                cancellationToken);
    }

    private bool ExecuteDropIndex(SqliteConnection conn, string indexName, string typeName)
    {
        using var transaction = conn.BeginTransaction(IsolationLevel.Serializable);

        try
        {
            string? physicalName = ReadRecordedIndex(conn, indexName, typeName)?.PhysicalName;

            if (_deferredIndexes.Remove((indexName, typeName), out var deferred))
            {
                physicalName ??= deferred.PhysicalName;
            }

            if (physicalName is null)
            {
                transaction.Commit();
                return false;
            }

            ExecuteNonQuery(conn, Queries.DropIndex(ValidateStoredIndexName(physicalName)));

            if (LegacyPhysicalNameOf(physicalName, typeName) is { } legacyName
                && !IsRecordedByAnotherIndex(conn, legacyName, indexName, typeName))
            {
                ExecuteNonQuery(conn, Queries.DropIndex(legacyName));
            }

            using (var delete = conn.CreateCommand())
            {
                delete.CommandText = Queries.DeleteIndexMetadata;
                delete.Parameters.Add(new SqliteParameter("$indexName", SqliteType.Text) { Value = indexName });
                delete.Parameters.Add(new SqliteParameter("$fullTypeName", SqliteType.Text) { Value = typeName });
                delete.ExecuteNonQuery();
            }

            transaction.Commit();
            return true;
        }
        catch (Exception ex)
        {
            transaction.Rollback();
            throw new TychoException($"Failed to Drop Index: {indexName}", ex);
        }
    }

    /// <summary>
    /// Lists the indexes Tycho has created, as recorded in its metadata table.
    /// Indexes created directly against the database outside Tycho are not listed, nor is
    /// a declaration left to <see cref="Optimize"/> until it has been built.
    /// </summary>
    /// <returns>The recorded indexes, ordered by type then index name.</returns>
    public IReadOnlyList<TychoIndexInfo> ListIndexes()
    {
        EnsureConnected();

        return _connection
            .WithConnectionBlock<IReadOnlyList<TychoIndexInfo>, object?>(
                _connectionGate,
                null,
                static (conn, _) =>
                {
                    var results = new List<TychoIndexInfo>();

                    using var command = conn.CreateCommand();
                    command.CommandText = Queries.SelectAllIndexMetadata;

                    using var reader = command.ExecuteReader();
                    while (reader.Read())
                    {
                        results.Add(new TychoIndexInfo(
                            reader.GetString(0),
                            reader.GetString(1),
                            reader.GetString(2),
                            reader.GetString(3)));
                    }

                    return results;
                },
                _persistConnection);
    }

    /// <summary>
    /// Does the one-time work an upgraded store needs: deletes planner statistics an
    /// external <c>ANALYZE</c> left; drops the four redundant indexes 4.x created; builds
    /// every index <c>CreateIndex</c> left for it under <c>autoOptimize: false</c> and drops
    /// the index the previous release built in its place, along with the per-type index a
    /// 4.x rollback recreated next to a current one; and returns the pages all of that freed
    /// to the file system — by rewriting the store into a compacted copy and swapping it in
    /// when the store was created without incremental auto-vacuum (every 4.x store), which
    /// also converts it (see <see cref="CompactStore"/>), or by an in-place
    /// <c>incremental_vacuum</c> when at least a tenth of the file is free. Idempotent:
    /// with nothing to do it reads the schema and writes nothing, so calling it on every
    /// launch is fine. Declare the indexes first: only declarations this instance has seen
    /// are built, and the indexes the others replace would be copied by the compaction.
    /// <para>
    /// Each drop and build is one step, and every other operation on this instance runs
    /// between steps: an operation waits for the step in progress, never for the whole
    /// call. The compaction is one step, and usually the longest: on a 1.76M-row, 2.37 GB
    /// store upgraded from 4.x it took 3 to 13 s on a desktop, depending on its load, and
    /// the call as a whole about 20 s. A phone takes longer. An interruption between or
    /// during steps leaves a working store, and the next call goes on from there. The work
    /// runs on the calling thread, which must not be a UI thread. The compaction replaces the
    /// file, so keep to one instance per file (see <see cref="CompactStore"/>).
    /// </para>
    /// </summary>
    /// <returns>
    /// True when nothing is left to do. False when work remains for a later call: the
    /// volume lacks the free space for the compacted copy or for a rebuild, the file or a
    /// blob stream of this instance is in use, or the instance was disconnected or disposed
    /// during the call. Called on an instance that is not connected, it throws.
    /// </returns>
    public bool Optimize()
    {
        EnsureConnected();

        return RunMaintenance(alwaysReclaim: false);
    }

    /// <summary>
    /// Asynchronously does what <see cref="Optimize"/> does, with the same cost. Only the
    /// first step, which reads the schema, runs on the calling thread. The token is observed
    /// between steps: a step in progress runs to its end.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A ValueTask containing the value <see cref="Optimize"/> returns.</returns>
    public async ValueTask<bool> OptimizeAsync(CancellationToken cancellationToken = default)
    {
        EnsureConnected();

        bool firstStep = true;

        foreach (var step in MaintenanceSteps(alwaysReclaim: false))
        {
            if (!firstStep)
            {
                await Task.Delay(StepPauseMilliseconds, cancellationToken).ConfigureAwait(false);
            }

            firstStep = false;

            await _connectionGate.WaitAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                if (!RunMaintenanceStep(step))
                {
                    return false;
                }
            }
            finally
            {
                _connectionGate.Release();
            }
        }

        return true;
    }

    private bool RunMaintenance(bool alwaysReclaim)
    {
        bool firstStep = true;

        foreach (var step in MaintenanceSteps(alwaysReclaim))
        {
            if (!firstStep)
            {
                Thread.Sleep(StepPauseMilliseconds);
            }

            firstStep = false;

            _connectionGate.Wait();

            try
            {
                if (!RunMaintenanceStep(step))
                {
                    return false;
                }
            }
            finally
            {
                _connectionGate.Release();
            }
        }

        return true;
    }

    /// <summary>
    /// The work of <see cref="Optimize"/> as steps that each take the gate on their own.
    /// Everything a step needs is read under the gate when the step runs, since any other
    /// operation can run between two steps. A step that leaves its work for a later call ends
    /// the run: the compaction, last, would copy whatever the earlier steps did not remove.
    /// </summary>
    private IEnumerable<Func<SqliteConnection, bool>> MaintenanceSteps(bool alwaysReclaim)
    {
        var legacyIndexes = new List<string>();
        var deferredIndexes = new List<(string IndexName, string TypeName)>();

        yield return conn =>
        {
            RemoveLeftoverStatistics(conn);

            foreach (string indexName in Queries.LegacyIndexNames)
            {
                if (ReadIndexSql(conn, indexName) is not null)
                {
                    legacyIndexes.Add(indexName);
                }
            }

            deferredIndexes.AddRange(_deferredIndexes.Keys);
            return true;
        };

        foreach (string indexName in legacyIndexes)
        {
            yield return conn =>
            {
                ExecuteNonQuery(conn, Queries.DropIndex(indexName));
                return true;
            };
        }

        foreach (var key in deferredIndexes)
        {
            yield return conn =>
            {
                if (_deferredIndexes.TryGetValue(key, out var definition))
                {
                    ExecuteCreateIndex(conn, definition, migrateInline: true);
                    _deferredIndexes.Remove(key);
                }

                return true;
            };
        }

        yield return conn => ReclaimFreePages(conn, alwaysReclaim);
    }

    /// <summary>
    /// Runs one step of <see cref="Optimize"/> under the gate, on the connection as it is
    /// now. A disconnected instance ends the work, and a full volume or a file in use leaves
    /// it for a later call; neither is a failure.
    /// </summary>
    private bool RunMaintenanceStep(Func<SqliteConnection, bool> step)
    {
        var connection = _connection;

        if (connection is null)
        {
            return false;
        }

        int defaultTimeout = connection.DefaultTimeout;

        try
        {
            connection.DefaultTimeout = MaintenanceBusyTimeout;

            if (!_persistConnection)
            {
                connection.Open();
            }

            return step(connection);
        }
        catch (Exception ex) when (_connection is not null && CanWaitForALaterCall(ex))
        {
            return false;
        }
        catch (Exception ex) when (ex is not TychoException)
        {
            throw new TychoException("Failed to optimize database", ex);
        }
        finally
        {
            connection.DefaultTimeout = defaultTimeout;

            if (!_persistConnection)
            {
                connection.Close();
            }
        }
    }

    private static bool CanWaitForALaterCall(Exception ex)
        => (ex as SqliteException ?? ex.InnerException as SqliteException) is { } sqliteException
           && (sqliteException.SqliteErrorCode is SqliteBusy or SqliteLocked or SqliteFull
               || sqliteException.Message.Contains(Queries.StatementsInProgress, StringComparison.Ordinal));

    /// <summary>
    /// Returns freed pages to the file system. A store created without incremental
    /// auto-vacuum — every 4.x store: its connect script set the pragma after
    /// <c>journal_mode = WAL</c>, which fixed the mode at NONE — is converted by
    /// <see cref="CompactStore"/>. Later calls reclaim in place, when at least a tenth of the
    /// file is free so that a store with a little churn is left alone, or whenever
    /// <paramref name="always"/> asks for it.
    /// </summary>
    private bool ReclaimFreePages(SqliteConnection conn, bool always)
    {
        if (ReadPragma(conn, Queries.AutoVacuumMode) != 2)
        {
            return CompactStore(conn);
        }

        long freePages = ReadPragma(conn, Queries.FreelistCount);

        if (always || (freePages > 0 && freePages * 10 >= ReadPragma(conn, Queries.PageCount)))
        {
            ExecuteNonQuery(conn, Queries.IncrementalVacuum);
        }

        return true;
    }

    /// <summary>
    /// Rewrites a store that has no incremental auto-vacuum (every 4.x store) into a
    /// compacted copy next to the file, with <c>VACUUM INTO</c>, and swaps the copy in.
    /// Only the live pages are written, once, into the database's own directory — no temp
    /// copy, nothing back through the WAL — so the free space needed is the compacted size.
    /// The copy is flushed to disk, since the SQLite of the SQLCipher build writes it without
    /// syncing, and takes the file's permissions. The connection then closes, which
    /// checkpoints the WAL into the file; the <c>-wal</c> and <c>-shm</c> files are deleted;
    /// the copy is renamed over the database; and the same connection object reopens on it,
    /// so operations already waiting on the gate with that object run on the new file.
    /// <para>
    /// The WAL goes before the rename because SQLite checks a WAL only against its own
    /// header, so one left next to the new file would be replayed into it. A WAL still on
    /// disk with frames after the close means the close could not checkpoint it and the
    /// file may lack commits only the WAL holds, so the copy is discarded. The database is
    /// untouched until the rename, which is atomic: an interruption leaves the old file
    /// working and at most a leftover copy, which the next connect removes.
    /// </para>
    /// <para>
    /// The swap replaces the file, so attributes set on the old one other than its
    /// permissions — a backup exclusion, a file protection class — do not carry over.
    /// Skipped, to be retried by the next call, when the volume lacks the space, SQLite
    /// reports it full, another connection holds a lock on the file, or such a WAL remains.
    /// A connection that has the file open and holds no lock, as one retrying a busy file
    /// does, cannot be seen: it would go on with the replaced file and the <c>-wal</c> of the
    /// new one, which is why a store takes one instance. Runs under the gate.
    /// </para>
    /// </summary>
    /// <returns>True when the store was swapped; false when the compaction was skipped.</returns>
    private bool CompactStore(SqliteConnection connection)
    {
        string databasePath = ResolvedDatabasePath();
        string compactedPath = databasePath + Queries.CompactedFileSuffix;

        DeleteCompactedCopy();

        long liveBytes =
            (ReadPragma(connection, Queries.PageCount) - ReadPragma(connection, Queries.FreelistCount))
            * ReadPragma(connection, Queries.PageSize);

        if (!HasFreeSpaceFor(databasePath, liveBytes))
        {
            return false;
        }

        try
        {
            ExecuteNonQuery(connection, Queries.ExclusiveLockingMode);
            ExecuteNonQuery(connection, Queries.AcquireExclusiveLock);
            ExecuteNonQuery(connection, Queries.SetIncrementalAutoVacuum);

            using (var vacuum = connection.CreateCommand())
            {
                vacuum.CommandText = Queries.VacuumInto;
                vacuum.Parameters.Add(new SqliteParameter("$path", SqliteType.Text) { Value = compactedPath });
                vacuum.ExecuteNonQuery();
            }

            CopyFileMode(databasePath, compactedPath);

            using var copy = new FileStream(compactedPath, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            copy.Flush(flushToDisk: true);
        }
        catch
        {
            DeleteCompactedCopy();
            throw;
        }

        connection.Close();
        SqliteConnection.ClearPool(connection);

        bool swapped = false;
        Exception? swapFailure = null;

        try
        {
            string walPath = databasePath + "-wal";

            if (new FileInfo(walPath) is not { Exists: true, Length: > 0 })
            {
                File.Delete(walPath);
                File.Delete(databasePath + "-shm");
                File.Move(compactedPath, databasePath, overwrite: true);
                swapped = true;
            }
        }
        catch (Exception ex)
        {
            swapFailure = ex;
        }

        if (!swapped)
        {
            DeleteCompactedCopy();
        }

        try
        {
            InitializeConnection(connection, _connectionScript);
        }
        catch (Exception ex)
        {
            CloseConnection();
            throw new TychoException("Failed to reopen the database after compacting it; call Connect to retry", swapFailure ?? ex);
        }

        return swapFailure is null
            ? swapped
            : throw new TychoException("Failed to compact database", swapFailure);
    }

    /// <summary>
    /// Gives <paramref name="destination"/> the permissions of <paramref name="source"/>.
    /// Best-effort: a volume without Unix permissions refuses, and has none to keep.
    /// </summary>
    private static void CopyFileMode(string source, string destination)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        try
        {
            File.SetUnixFileMode(destination, File.GetUnixFileMode(source));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
        }
    }

    /// <summary>
    /// The file SQLite has open: it follows a symbolic link, and keeps the <c>-wal</c> and
    /// <c>-shm</c> files next to the file the link points at.
    /// </summary>
    private string ResolvedDatabasePath()
        => (File.Exists(_databasePath) ? File.ResolveLinkTarget(_databasePath, returnFinalTarget: true)?.FullName : null)
           ?? _databasePath;

    /// <summary>
    /// Deletes the copy an interrupted compaction left, which SQLite would refuse to write
    /// over, and its journal. Best-effort: nothing depends on this having worked.
    /// </summary>
    private void DeleteCompactedCopy()
    {
        try
        {
            string compactedPath = ResolvedDatabasePath() + Queries.CompactedFileSuffix;

            File.Delete(compactedPath);
            File.Delete(compactedPath + "-journal");
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
        }
    }

    /// <summary>
    /// Whether the volume holding <paramref name="filePath"/> has room for
    /// <paramref name="bytes"/> and an eighth more. True when the volume cannot be asked: the
    /// compaction then relies on SQLite reporting a full disk, which leaves the database
    /// untouched.
    /// </summary>
    private static bool HasFreeSpaceFor(string filePath, long bytes)
    {
        try
        {
            string fullPath = Path.GetFullPath(filePath);
            string directory = Path.GetDirectoryName(fullPath) ?? fullPath;

            return new DriveInfo(directory).AvailableFreeSpace >= bytes + (bytes / 8);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
        {
            return true;
        }
    }

    /// <summary>
    /// Deletes planner statistics an earlier release or an external <c>ANALYZE</c> left
    /// in the file and reloads them on this connection. TychoDB gathers none: SQLite's
    /// default heuristics choose the right index for every query it emits. Writes nothing
    /// when there is nothing to delete, so a current store's connect is read-only.
    /// </summary>
    private static void RemoveLeftoverStatistics(SqliteConnection conn)
    {
        if (ExecuteScalar(conn, Queries.SelectStatisticsTableExists) is null
            || ExecuteScalar(conn, Queries.SelectStatisticsRowExists) is null)
        {
            return;
        }

        ExecuteNonQuery(conn, Queries.DeleteStatistics);
    }

    private static object? ExecuteScalar(SqliteConnection conn, string commandText)
    {
        using var command = conn.CreateCommand();

#pragma warning disable CA2100 // Library constants only.
        command.CommandText = commandText;
#pragma warning restore CA2100

        return command.ExecuteScalar();
    }

    private static long ReadPragma(SqliteConnection conn, string pragma)
        => ExecuteScalar(conn, pragma) is long value ? value : 0L;

    /// <summary>
    /// Performs database cleanup operations to optimize performance and reduce size.
    /// </summary>
    /// <param name="shrinkMemory">Whether to release heap memory held by SQLite.</param>
    /// <param name="vacuum">
    /// Whether to reclaim free space to disk. On a database already in incremental
    /// auto-vacuum mode this runs a cheap in-place <c>incremental_vacuum</c>. On a
    /// legacy database that was created without incremental auto-vacuum (e.g. by an
    /// older version, or before the auto_vacuum ordering fix), <c>incremental_vacuum</c>
    /// is a no-op, so this instead rewrites the database into a compacted copy and swaps
    /// it in, which both reclaims the space and converts the database to incremental
    /// auto-vacuum for the future; that needs free disk space for the compacted copy and
    /// is skipped when the space is not there (see <see cref="CompactStore"/>). The swap
    /// replaces the file, so attributes set on it other than its permissions, such as a
    /// backup exclusion or a file protection class, do not carry over. Either way the work
    /// <see cref="Optimize"/> does runs first, in the same steps, so that the indexes it
    /// replaces are not copied.
    /// </param>
    public void Cleanup(bool shrinkMemory = true, bool vacuum = false)
    {
        EnsureConnected();

        if (shrinkMemory)
        {
            _connection
                .WithConnectionBlock(
                    _connectionGate,
                    static conn =>
                    {
                        try
                        {
                            ExecuteNonQuery(conn, Queries.ShrinkMemory);
                        }
                        catch (Exception ex)
                        {
                            throw new TychoException("Failed to clean up database", ex);
                        }
                    },
                    _persistConnection);
        }

        if (vacuum)
        {
            RunMaintenance(alwaysReclaim: true);
        }
    }

    /// <summary>
    /// Gets the key selector function for a registered type.
    /// </summary>
    /// <typeparam name="T">The registered type.</typeparam>
    /// <returns>A function that extracts the key from objects of type T.</returns>
    /// <exception cref="TychoException">Thrown if the type is not registered.</exception>
    public Func<T, object> GetIdSelectorFor<T>()
    {
        var type = typeof(T);
        CheckHasRegisteredType(type);
        if (!_registeredTypeInformation.TryGetValue(type, out var rti) || rti is null)
        {
            throw new TychoException($"Registration missing for type: {type}");
        }

        return rti.GetIdSelector<T>();
    }

    /// <summary>
    /// Builds the key-column rewrite candidate for <typeparamref name="T"/>, or null when the
    /// preconditions do not hold: strict registration must be on (so the write guard forbids a
    /// divergent key) and the type must have been registered by id property (so there is a path
    /// to compare a filter against). The candidate still has to clear its divergence probe
    /// against the data before it is used.
    /// </summary>
    private KeyColumnRewrite? GetKeyColumnRewriteFor<T>()
    {
        if (!_requireTypeRegistration
            || !_registeredTypeInformation.TryGetValue(typeof(T), out var rti)
            || rti is null
            || rti.RequiresIdMapping
            || rti.IdPropertyPathSegments is null)
        {
            return null;
        }

        return _keyColumnRewrites.GetOrAdd(
            typeof(T),
            static (_, state) =>
                new KeyColumnRewrite(
                    QueryPropertyPath.RenderPath(
                        state.Segments,
                        QueryPropertyPath.AsNameResolver(state.Serializer)),
                    state.CommandTimeout),
            (Segments: rti.IdPropertyPathSegments, Serializer: _jsonSerializer, CommandTimeout: _commandTimeout));
    }

    /// <summary>
    /// In strict mode, wraps a caller-supplied key selector so that a key disagreeing with the
    /// type's registered id property is rejected instead of written.
    /// <para>
    /// A row stored under a key the registration would not produce is unreachable by
    /// <c>ReadObjectAsync(obj)</c>, <c>ObjectExistsAsync(obj)</c> and <c>DeleteObjectAsync(obj)</c>,
    /// all of which key off the registration — and the delete failure is silent, returning false
    /// while the row survives. Turning that into an exception at the write is the only point
    /// where the disagreement is still visible.
    /// </para>
    /// <para>
    /// The check is a wrapper rather than a pre-pass so the object sequence is enumerated once:
    /// callers routinely pass a lazy query. It applies only when strict registration is on and
    /// the type was registered by id property — a delegate registration has no property to
    /// compare against, and outside strict mode the override is deliberate and permitted.
    /// </para>
    /// </summary>
    private Func<T, object> GuardAgainstKeyDivergence<T>(Func<T, object> keySelector)
    {
        if (!_requireTypeRegistration
            || !_registeredTypeInformation.TryGetValue(typeof(T), out var rti)
            || rti is null
            || rti.RequiresIdMapping
            || rti.IdPropertyPath is null)
        {
            return keySelector;
        }

        var registeredSelector = rti.GetIdSelector<T>();
        var idProperty = rti.IdProperty;

        return obj =>
        {
            var supplied = keySelector(obj);

            // Compared as text because that is what the Key column stores: both sides go
            // through ToString() on their way into the database.
            var suppliedKey = supplied?.ToString();
            var registeredKey = registeredSelector(obj)?.ToString();

            if (!string.Equals(suppliedKey, registeredKey, StringComparison.Ordinal))
            {
                throw new TychoException(
                    $"The supplied key selector produced \"{suppliedKey}\" for {typeof(T).Name}, but its registered id property {idProperty} gives \"{registeredKey}\". " +
                    $"A row written under \"{suppliedKey}\" could not be read or deleted by object, because those overloads use the registered id. " +
                    "Supply the registered key, register the type with a custom key selector instead, or turn off requireTypeRegistration.");
            }

            // Func<T, object> promises a non-null key; the null-conditional above is defensive
            // against a selector that breaks that contract, not an admission that it may.
            return supplied!;
        };
    }

    /// <summary>
    /// Gets the ID value for an object instance.
    /// </summary>
    /// <typeparam name="T">The type of the object.</typeparam>
    /// <param name="obj">The object to get the ID for.</param>
    /// <returns>The ID value for the object.</returns>
    /// <exception cref="TychoException">Thrown if the type is not registered.</exception>
    public object GetIdFor<T>(T obj)
    {
        var type = typeof(T);
        CheckHasRegisteredType(type);
        if (!_registeredTypeInformation.TryGetValue(type, out var rti) || rti is null)
        {
            throw new TychoException($"Registration missing for type: {type}");
        }

        return rti.GetIdFor(obj);
    }

    /// <summary>
    /// Compares two ID values for a registered type.
    /// </summary>
    /// <typeparam name="T">The registered type.</typeparam>
    /// <param name="id1">The first ID to compare.</param>
    /// <param name="id2">The second ID to compare.</param>
    /// <returns>True if the IDs are equal according to the type's registered comparer, false otherwise.</returns>
    /// <exception cref="TychoException">Thrown if the type is not registered.</exception>
    public bool CompareIdsFor<T>(object id1, object id2)
    {
        var type = typeof(T);
        CheckHasRegisteredType(type);
        if (!_registeredTypeInformation.TryGetValue(type, out var rti) || rti is null)
        {
            throw new TychoException($"Registration missing for type: {type}");
        }

        return rti.CompareIdsFor(id1, id2);
    }

    /// <summary>
    /// Compares two objects of the same type by their IDs.
    /// </summary>
    /// <typeparam name="T">The type of the objects.</typeparam>
    /// <param name="obj1">The first object to compare.</param>
    /// <param name="obj2">The second object to compare.</param>
    /// <returns>True if the objects have the same ID, false otherwise.</returns>
    /// <exception cref="TychoException">Thrown if the type is not registered.</exception>
    public bool CompareIdsFor<T>(T obj1, T obj2)
    {
        var type = typeof(T);
        CheckHasRegisteredType(type);
        if (!_registeredTypeInformation.TryGetValue(type, out var rti) || rti is null)
        {
            throw new TychoException($"Registration missing for type: {type}");
        }

        return rti.CompareIdsFor(obj1, obj2);
    }

    /// <summary>
    /// Gets the registered type information for a type.
    /// </summary>
    /// <typeparam name="T">The type to get information for.</typeparam>
    /// <returns>The registered type information.</returns>
    /// <exception cref="TychoException">Thrown if the type is not registered.</exception>
    public RegisteredTypeInformation GetRegisteredTypeInformationFor<T>()
    {
        var type = typeof(T);

        CheckHasRegisteredType(type);

        return _registeredTypeInformation[type];
    }

    protected virtual void Dispose(bool disposing)
    {
        if (_isDisposed)
        {
            return;
        }

        if (disposing)
        {
            _connectionGate.Wait();

            try
            {
                _isDisposed = true;
                CloseConnection();
            }
            finally
            {
                _connectionGate.Release();
            }
        }

        _isDisposed = true;
    }

    /// <summary>
    /// Releases all resources used by the Tycho instance.
    /// </summary>
    public void Dispose()
    {
        // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    private string GetSafeTypeName<TObj>()
    {
        var type = typeof(TObj);

        return _registeredTypeInformation.ContainsKey(type)
            ? _registeredTypeInformation[type].SafeTypeName
            : type.GetSafeTypeName();
    }

    /// <summary>
    /// Makes a library-derived type name usable as a SQL identifier. Type names for
    /// closed generics are rendered with separators that are not identifier
    /// characters (e.g. <c>Dictionary_2__String,Int32__</c>), which the identifier
    /// validator rejects. These names come from <see cref="Type"/>, not from the
    /// caller, so the right treatment is to normalize them rather than to reject the
    /// call; caller-supplied identifiers are still validated strictly.
    /// </summary>
    private static string ToSafeIdentifier(string derivedTypeName)
    {
        if (derivedTypeName.Length == 0)
        {
            return "_";
        }

        Span<char> buffer = derivedTypeName.Length <= 128
            ? stackalloc char[derivedTypeName.Length]
            : new char[derivedTypeName.Length];

        for (int i = 0; i < derivedTypeName.Length; i++)
        {
            char c = derivedTypeName[i];
            buffer[i] = char.IsLetterOrDigit(c) || c == '_' ? c : '_';
        }

        // Identifiers may not start with a digit.
        return char.IsDigit(buffer[0]) ? string.Concat("_", buffer.ToString()) : buffer.ToString();
    }

    /// <summary>
    /// Opens a connection on the file and sets it up, removing the copy an interrupted
    /// compaction left. Runs under the gate. A connection whose setup fails is disposed
    /// before the failure propagates, so it does not keep the file's lock until the
    /// finalizer runs.
    /// </summary>
    private SqliteConnection OpenConnection()
    {
        ObjectDisposedException.ThrowIf(_isDisposed, this);

        var connection = new SqliteConnection(_dbConnectionString);

        try
        {
            InitializeConnection(connection, ConnectionScript());
            DeleteCompactedCopy();

            if (!_persistConnection)
            {
                connection.Close();
            }

            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Opens <paramref name="connection"/> and runs <paramref name="script"/> on it. The
    /// statistics delete is best-effort: a store on a read-only file or a full volume
    /// connects, and the planner stays misled until a connect that can write;
    /// <see cref="Optimize"/> reports the failure. Runs under the gate.
    /// </summary>
    private void InitializeConnection(SqliteConnection connection, string script)
    {
        connection.Open();

        StoreFile.EnsureCipher(connection, _storeFile.Cipher);

        // JSON support depends only on the process-wide native SQLite build, so
        // it is verified once and cached rather than re-queried on every connect.
        EnsureJsonSupport(connection);

        using var command = connection.CreateCommand();

        // Profile PRAGMAs + idempotent schema/index creation. Composed from
        // library constants and numeric profile values only (no user input).
#pragma warning disable CA2100
        command.CommandText = script;
#pragma warning restore CA2100

        command.ExecuteNonQuery();

        try
        {
            RemoveLeftoverStatistics(connection);
        }
        catch (SqliteException)
        {
        }
    }

    /// <summary>
    /// The setup script for the file as it is now: a new or empty file gets the
    /// creation-only auto_vacuum pragma, an existing one is opened without it.
    /// </summary>
    private string ConnectionScript()
    {
        var file = new FileInfo(_databasePath);

        return file.Exists && file.Length > 0 ? _connectionScript : _creationScript;
    }

    // 0 = not yet verified this process, 1 = verified as supported.
    private static int _jsonSupportVerified;

    /// <summary>
    /// Verifies (once per process) that the native SQLite build provides JSON
    /// support. The SQLite version is constant for the lifetime of the process, so
    /// the version/compile-option query is skipped on all connects after the first.
    /// </summary>
    private static void EnsureJsonSupport(SqliteConnection connection)
    {
        if (Volatile.Read(ref _jsonSupportVerified) == 1)
        {
            return;
        }

        bool supportsJson = false;

        using (var getVersionCommand = connection.CreateCommand())
        {
            getVersionCommand.CommandText = Queries.SqliteVersion;
            string? version = getVersionCommand.ExecuteScalar() as string;
            string[] splitVersion = version?.Split('.') ?? Array.Empty<string>();

            if (splitVersion.Length >= 2 &&
                int.TryParse(splitVersion[0], out int major) && int.TryParse(splitVersion[1], out int minor) &&
                (major > 3 || (major >= 3 && minor >= 38)))
            {
                supportsJson = true;
            }
        }

        if (!supportsJson)
        {
            using var hasJsonCommand = connection.CreateCommand();
            hasJsonCommand.CommandText = Queries.PragmaCompileOptions;
            using var jsonReader = hasJsonCommand.ExecuteReader();

            while (jsonReader.Read())
            {
                if (jsonReader.GetString(0)?.Equals(Queries.EnableJSON1Pragma) ?? false)
                {
                    supportsJson = true;
                    break;
                }
            }
        }

        if (!supportsJson)
        {
            connection.Close();
            throw new TychoException("JSON support is not available for this platform");
        }

        Volatile.Write(ref _jsonSupportVerified, 1);
    }

    private void CheckHasRegisteredType<T>()
    {
        var type = typeof(T);

        CheckHasRegisteredType(type);
    }

    private void CheckHasRegisteredType(Type type)
    {
        if (!_registeredTypeInformation.ContainsKey(type))
        {
            throw new TychoException($"Registration missing for type: {type}");
        }
    }

    /// <summary>
    /// Builds a command for a multi-row INSERT OR REPLACE batch of <paramref name="rowCount"/>
    /// rows, returning the per-row key/json parameter arrays for value binding.
    /// </summary>
    private static (SqliteCommand Command, SqliteParameter[] KeyParams, SqliteParameter[] JsonParams) BuildBatchCommand(
        SqliteConnection conn,
        SqliteTransaction? transaction,
        int rowCount,
        object fullTypeNameValue,
        object partitionValue,
        int commandTimeout)
    {
        var command = conn.CreateCommand();
        if (transaction is not null)
        {
            command.Transaction = transaction;
        }

        command.CommandTimeout = commandTimeout;
#pragma warning disable CA2100 // Query is composed only from constants and integer row indices; row values are parameterized.
        command.CommandText = Queries.BuildBatchInsertOrReplace(rowCount);
#pragma warning restore CA2100

        command.Parameters.Add(new SqliteParameter(ParameterFullTypeName, SqliteType.Text) { Value = fullTypeNameValue });
        command.Parameters.Add(new SqliteParameter(ParameterPartition, SqliteType.Text) { Value = partitionValue });

        var keyParams = new SqliteParameter[rowCount];
        var jsonParams = new SqliteParameter[rowCount];

        for (int i = 0; i < rowCount; i++)
        {
            var indexText = i.ToString(System.Globalization.CultureInfo.InvariantCulture);
            keyParams[i] = command.Parameters.Add("$key" + indexText, SqliteType.Text);
            jsonParams[i] = command.Parameters.Add("$json" + indexText, SqliteType.Blob);
        }

        return (command, keyParams, jsonParams);
    }

    /// <summary>
    /// Gets or creates a SqliteParameter from the parameter cache to reduce allocations.
    /// </summary>
    private SqliteParameter GetCachedParameter(string name, SqliteType type, object value)
    {
        string key = $"{name}_{type}";
        if (!_parameterCache.TryGetValue(key, out var parameter))
        {
            parameter = new SqliteParameter(name, type);
            _parameterCache[key] = parameter;
        }

        parameter.Value = value;
        return parameter;
    }
}

internal static class SqliteExtensions
{
    /// <summary>
    /// Binds filter comparison values collected during query building onto the
    /// command as parameters, so they are never concatenated into the SQL text.
    /// </summary>
    public static void AddFilterParameters(this SqliteCommand command, FilterParameters parameters)
    {
        var values = parameters.Values;
        for (int i = 0; i < values.Count; i++)
        {
            command.Parameters.Add(
                new SqliteParameter(
                    FilterParameters.ParameterPrefix + i.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    values[i] ?? DBNull.Value));
        }
    }

    public static T WithConnectionBlock<T>(this SqliteConnection connection, SemaphoreSlim gate,
        Func<SqliteConnection, T> func, bool persistConnection)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        gate.Wait();

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            return func.Invoke(connection);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    /// <summary>
    /// State-passing overload to avoid closure allocations.
    /// </summary>
    public static T WithConnectionBlock<T, TState>(
        this SqliteConnection connection,
        SemaphoreSlim gate,
        TState state,
        Func<SqliteConnection, TState, T> func,
        bool persistConnection)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        gate.Wait();

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            return func.Invoke(connection, state);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    public static void WithConnectionBlock(this SqliteConnection connection, SemaphoreSlim gate,
        Action<SqliteConnection> action, bool persistConnection)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        gate.Wait();

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            action.Invoke(connection);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    /// <summary>
    /// State-passing overload to avoid closure allocations.
    /// </summary>
    public static void WithConnectionBlock<TState>(
        this SqliteConnection connection,
        SemaphoreSlim gate,
        TState state,
        Action<SqliteConnection, TState> action,
        bool persistConnection)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        gate.Wait();

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            action.Invoke(connection, state);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    public static async ValueTask<T> WithConnectionBlockAsync<T>(
        this SqliteConnection connection,
        SemaphoreSlim gate,
        Func<SqliteConnection, T> func,
        bool persistConnection,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            return func.Invoke(connection);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    /// <summary>
    /// State-passing overload to avoid closure allocations.
    /// </summary>
    public static async ValueTask<T> WithConnectionBlockAsync<T, TState>(
        this SqliteConnection connection,
        SemaphoreSlim gate,
        TState state,
        Func<SqliteConnection, TState, T> func,
        bool persistConnection,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            return func.Invoke(connection, state);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    public static async ValueTask<T> WithConnectionBlockAsync<T>(
        this SqliteConnection connection,
        SemaphoreSlim gate,
        Func<SqliteConnection, ValueTask<T>> func,
        bool persistConnection,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            return await func.Invoke(connection).ConfigureAwait(false);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    /// <summary>
    /// State-passing overload to avoid closure allocations.
    /// </summary>
    public static async ValueTask<T> WithConnectionBlockAsync<T, TState>(
        this SqliteConnection connection,
        SemaphoreSlim gate,
        TState state,
        Func<SqliteConnection, TState, ValueTask<T>> func,
        bool persistConnection,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new TychoException("Please call 'Connect' before performing an operation");
        }

        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            if (!persistConnection)
            {
                connection.Open();
            }

            return await func.Invoke(connection, state).ConfigureAwait(false);
        }
        finally
        {
            if (!persistConnection)
            {
                connection.Close();
            }

            gate.Release();
        }
    }

    public static object AsValueOrDbNull<T>(this T? value)
        where T : class
    {
        return value ?? (object)DBNull.Value;
    }

    public static string AsValueOrEmptyString(this string? value)
    {
        return value ?? string.Empty;
    }
}
