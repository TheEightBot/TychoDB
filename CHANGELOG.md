# Changelog

## Unreleased

### Added

- **`TychoDB.Core`, the library without a SQLite engine.** `TychoDB` and `TychoDB.Encrypted`
  each fix the engine and call its initializer, so an app on another one had to patch the
  source or redirect assemblies at run time. The app now references the engine and
  initializes it. The two existing packages keep their engines and dependencies.
- **`cipher` on the constructor**, for an engine that offers a choice. Connecting fails when
  the engine does not have the cipher, instead of falling back to its own.
- **`Tycho.CopyDatabase`** encrypts, decrypts or re-keys a database into a new file and
  verifies the copy. No error it raises contains a password.
- **`Backup(path, password, cipher)`**, a copy with its own password or none. The overload
  taking a connection cannot write an unencrypted copy of an encrypted database.
- **`Tycho.IsEncrypted` and `Tycho.OpenConnection`**, for work on a file before an instance
  takes it.

### Fixed

- **`ReadObjectsAsync` left its command to the garbage collector**, which finalizes the
  statement on its own thread, outside the connection gate. An engine in serialized mode
  absorbs that with its connection mutex. One in multi-thread mode, such as SQLCipher's
  Android library, corrupts the connection's memory and crashes. The command is now
  disposed inside the gate.

## 5.4.2 — 2026-12-01

First published 5.4 release. Versions 5.4.0 and 5.4.1 were never published to nuget.org:
the `v5.4.1` publish run failed on an expired API key (releases now use NuGet trusted
publishing), and 5.4.0 was never tagged.

### Fixed

- **Indexed lookups on a large type read and parsed every row of the type, because
  planner statistics were sampled.** The `PRAGMA optimize` run on connect and disconnect
  and the `ANALYZE` run after `CreateIndex` set `analysis_limit = 400`, so SQLite read only
  the first ~400 entries of each index. The general `(FullTypeName, Partition)` index is
  ordered by type name, and the types that sort first are typically tiny, so its sample
  credited every type with a handful of rows (`81` on a 1.68M-row store whose largest type
  held 586,986 rows), while the sample of a per-type partial index sat inside a single key
  and credited every key with hundreds (`401`, against a true 542). The planner therefore
  preferred the general index over the partial one: 82–366 ms per lookup, 310 ms for a
  missing key, against 0–1 ms with full statistics or none at all. Results were identical
  throughout; only speed changed. TychoDB no longer gathers statistics at all: SQLite's
  default heuristics choose the right index for every query shape it emits (equality,
  range, sort with a limit, two indexed filters, an unindexed filter, a whole type, a
  count — verified on both bundled engines, and on a 1.8M-row, 3 GB production store the
  plans and timings with and without statistics were identical), while keeping statistics
  correct would have cost a full `ANALYZE` of 3.2 s on the 1.68M-row store and 17.5 s on a
  2.2 GB store, plus a way to tell when they had gone stale. Connect and `Optimize()`
  delete the `sqlite_stat1` rows an earlier release or an external `ANALYZE` left and
  reload, so an upgraded store is repaired on its first connect whether or not
  `autoOptimize` is on; nothing is written when there are no rows, and the table is never
  dropped, since `ANALYZE sqlite_master` would recreate it. At connect the delete is
  best-effort: a store on a read-only file or a full volume still connects, with the planner
  misled until a connect that can write, while `Optimize()` reports the failure. The one
  thing statistics could add — ranking two single-property indexes when a filter ANDs both —
  is what a composite index is for.
- **The string overload of `CreateIndex` silently kept the index 4.x built.** It names its
  index exactly as 4.x did, so its `CREATE INDEX IF NOT EXISTS` met the 4.x index and did
  nothing, while the metadata recorded the new definition as built: queries still matched
  the old `(FullTypeName, expr)` shape, but the index carried every type's rows and the
  metadata lied for good. `CreateIndex` now compares the stored DDL of a same-named index
  with the definition it wants and rebuilds on a mismatch — on the spot, or through
  `Optimize()` under `autoOptimize: false` — which also repairs the stores earlier 5.x
  releases recorded that way.
- **A 4.x rollback left its per-type indexes behind for good.** After 5.x → 4.x → 5.x,
  4.x had recreated `idx_<name>_<Type>` next to the 5.x `idx_<name>_<Type>_<hash>`, and the
  re-declaration found its own index current and never looked at the legacy name, so both
  were maintained on every write and the planner could prefer the wider one. `CreateIndex`
  now probes the legacy name on the current path and drops it (left to `Optimize()` under
  `autoOptimize: false`), and `DropIndex` drops it together with the index. A legacy name
  that another declaration records as its own index is left alone by both: the string
  overload names its index exactly as 4.x did, so an app declaring one name through both
  overloads keeps both indexes instead of dropping and rebuilding the string overload's on
  every launch.
- **Connecting to an existing store wrote page 1 every time.** `PRAGMA auto_vacuum =
  INCREMENTAL` only takes effect on a database being created, but on an auto-vacuum store
  it stores the mode the file already has, in a write transaction that bumps the change
  counter. It now runs only for a new or empty file, so connecting to a current store
  writes nothing: the file is byte-identical afterwards.
- **`Cleanup(vacuum: true)` needed room for two copies of a store without incremental
  auto-vacuum, and failed badly without it.** A full `VACUUM` writes the data twice, to a
  temp copy and back through the WAL: on a 49 MB store with 75 MB free it failed with
  `database or disk is full`, left `temp_store = FILE` on the connection, and failed again
  on every call. It now compacts as `Optimize()` does (see below), and the deferred work
  runs first so that the indexes it replaces are not copied.
- **`Connect`, `Disconnect`, `Dispose` and `Backup` ran outside the connection gate.**
  `Disconnect` or `Dispose` during an operation closed the connection under it, and two
  racing `Connect` calls opened two connections, the second waiting on the first's lock.
  All four now take the gate, so they wait for the operation in progress. `Dispose` no longer
  disposes the gate, on which a waiting operation would never wake; a call after it still
  throws `ObjectDisposedException`.
- **A connection whose setup failed kept the file locked** until the finalizer ran, so the
  retry got `database is locked`. It is disposed before the failure propagates.
- **`rebuildCache` could leave an instance on the deleted file.** After a `Dispose` in the
  same process the pool kept the old connection, and the next `Connect` got it back: the
  instance saw the old rows, and every write it acknowledged went with the deleted file. The
  pool is now cleared before the delete.

### Added

- **`autoOptimize` constructor parameter (default `true`), `Optimize()` and
  `OptimizeAsync()`.** A store written by 4.x needs one-time work that runs on the calling
  thread: connecting drops the four redundant indexes 4.x created — 9 s on a 1.76M-row,
  2.37 GB store, since freeing an index's pages takes time proportional to its size — and
  the first `CreateIndex` for each declaration drops the whole-table index 4.x built for it
  and builds the partial one (15 s for six). Pass `autoOptimize: false` to defer both:
  connect leaves the indexes in place, and `CreateIndex` leaves a declaration to `Optimize()`
  while the index an earlier release built for it can still serve a filter on its first
  property. Nothing is written, and connect and six declarations took 90 ms on that store.
  An index over the whole document, which is what 4.x built for a value-type property, is
  left in place the same way: it never served a query, so nothing is lost. A declaration
  whose old index covers another property is built at once either way. Apps declare their
  indexes on every launch, so a deferred declaration is kept in memory: call `Optimize()`
  after declaring them. Without it a 4.x store keeps its old indexes and its size and
  otherwise behaves as it did.

  An index 4.x built is found only through its declaration, with `autoOptimize` on or off.
  One whose `CreateIndex` call has been removed from the app is not dropped by connect or by
  `Optimize()`, is copied by the compaction, and makes `DropIndex` return false, since
  nothing records it. Keep the declaration until the store has been upgraded; `DropIndex`
  then removes the index.

  `Optimize()` / `OptimizeAsync()` do the work in steps: delete leftover statistics, drop
  each of the four indexes, build each deferred index and drop what it replaces (in one
  transaction, so an interruption leaves one or the other), and return the freed pages to
  the file system. Every other operation runs between steps, so a call waits for the step
  in progress, never for the whole of it: about 20 s in all on that store, with reads and
  writes running throughout, none failing, and none waiting more than about 4 s. In an app
  with 2.6–3.1 GB stores, reads waited up to 11 s and writes up to 7 s. `Optimize()` runs
  on the calling thread, so call it from a background thread; `OptimizeAsync()` runs only
  its first step there, and its token is observed between steps. Both return true when
  nothing is left to do and false when work remains for a later call: the volume lacks the
  space, the file or a blob stream of this instance is in use, or the instance was
  disconnected or disposed during the call. Called on an instance that is not connected,
  they throw. Idempotent: with nothing to do they read the schema and write nothing, so
  calling them on every launch is fine.

  Once a store's indexes are replaced or the store is compacted, a read without a sort can
  return the same rows in another order, and rows with equal sort values can swap. Pass a
  sort where the order matters.

  A store with incremental auto-vacuum reclaims in place when at least a tenth of the file
  is free. One without it — every 4.x store, whose connect script set the pragma too late —
  is compacted: the live pages are written into a copy next to the database with `VACUUM
  INTO`, the copy is flushed to disk and takes the file's permissions, the connection closes,
  the `-wal` and `-shm` are deleted, the copy is renamed over the file, and the same
  connection object reopens on it, so operations waiting on the gate run on the new file.
  That converts the store and returned 1.3 GB on that one (2.37 GB to 1.04 GB). It needs
  free space for the compacted copy only, and leaves the database untouched until the rename,
  which is atomic: an interruption costs at most a leftover copy, which the next connect
  removes. It is skipped, to be retried by the next call, when the volume lacks the space,
  SQLite reports it full, another connection holds a lock on the file, or the WAL survives
  the close, because the close could not checkpoint it. The swap replaces the file, so
  attributes an app set on it other than its permissions, such as an iOS backup exclusion or
  a file protection class, do not carry over. It needs one `Tycho` instance per file, with
  `persistConnection: false` too: a connection that has the file open without holding a
  lock, such as one still connecting, cannot be detected, and after the swap it can lose
  what it writes.

  With the whole-table 4.x indexes gone, 50,000-row bulk writes on a 1.8M-row, 3 GB store ran
  2.1x faster for an indexed type (38k → 80k rows/s) and 3x for an unindexed one (62k → 190k
  rows/s), and partition deletes 2.2–2.7x; none of the timings changed with the file cold on
  disk. The constructor of earlier releases is kept as an overload, so code compiled against
  5.3 keeps running.

## 5.3.1 — 2026-10-05

### Fixed

- **`Filter(NotEquals, x => x.Member, null)` matched nothing.** The scalar path bound the null as a
  parameter and emitted `JSON_EXTRACT(...) <> NULL`, which is never true in SQL, so the "member is
  present" test silently returned no rows on every 5.x release. 4.x concatenated `<> ''`, which
  behaved as `IS NOT NULL` by accident. The scalar path now emits `IS NOT NULL`, exactly as
  `Equals` with null emits `IS NULL` and as the list-member path already did. An empty string is
  present, so it still matches; `NotEquals` with a non-null value still excludes absent members.
  (#34)
- **`NotEquals` with a date-time or numeric value could return the row it should exclude.** The
  negation bound a `DateTime`/`DateTimeOffset` as culture-formatted text rather than in the
  serializer's date format, so no stored value ever compared equal and every present row came
  back; and it compared a numeric member without the `CAST(… as NUMERIC)` that `Equals` uses,
  so a text value such as `"2"` on a numeric path excluded nothing. `Equals` and `NotEquals` now
  share one type dispatch with only the operator swapped, on the scalar and list-member paths
  alike. (#34)
  - **A text value on a date-time path is compared as given.** Passing an already formatted
    string — `Filter(FilterType.NotEquals, x => x.When, "2026-01-01T08:00:00Z")`, until now the
    only way to make `NotEquals` on a date work — keeps returning the same rows. The same value
    with `Equals` was compared against an empty string and matched nothing; it now matches the
    rows storing that text.
  - **`NotEquals` on a numeric member now treats non-numeric text as `0`,** as `Equals` already
    did: both serializers write `double.NaN` as the string `"NaN"`, which `CAST(… as NUMERIC)`
    reads as `0`, so `Filter(FilterType.NotEquals, x => x.Score, 0d)` no longer returns a row
    storing `NaN`.
  - **On a list member, `NotEquals` matches a document when *some* element differs from the
    value,** not when no element equals it. That meaning is unchanged, but it is now observable
    on lists whose elements hold strings or dates.
- **List-member filters raised `malformed JSON` on documents with string-valued elements.**
  The `Filter(FilterType, x => x.Items, x => x.Member, value)` overload walks the list with
  `JSON_TREE` and handed every node it yielded to `JSON_EACH`. `JSON_TREE` yields the scalar
  leaves as well as the element objects, and a string leaf — any `string` member, or a
  `DateTime`, which both serializers write as text — is not JSON, so `JSON_EACH` failed with
  SQLite error 1 `malformed JSON`. `EXISTS` stops at the first element that satisfies the
  predicate, so the error surfaced only for documents whose elements never match: a filter
  appeared to work until the store held a row it had to reject. Only object and array nodes
  are now handed to `JSON_EACH`; scalar leaves contribute nothing, and nested lists of objects
  are still searched. Present since the overload was introduced. (#35)
  - **A string member whose text is JSON no longer matches as if it were an element.** A
    string leaf that happened to parse — `Note = "{\"Amount\":99}"` — was searched like a list
    element, so `Filter(FilterType.Equals, x => x.Items, x => x.Amount, 99)` returned a document
    with no such element. Stored text can no longer decide which documents a list-member
    filter matches, or which `DeleteObjectsAsync` removes.
  - **Lists of strings can be filtered on their own values.**
    `Filter(FilterType.Equals, x => x.Tags, x => x, "red")` raised the same `malformed JSON`
    for any document it had to reject. It now returns the documents holding the value, as the
    same call over a list of numbers or booleans already did.

## 5.3.0 — 2026-09-02

### Added

- **`UpsertObjectAsync` reports whether the write inserted or updated.** Returns
  `UpsertResult.Inserted` when no row existed for the key in that partition and
  `UpsertResult.Updated` when one did and its data was replaced; stored contents are identical
  to `WriteObjectAsync`. Implemented as `INSERT OR IGNORE` plus, only when nothing was inserted,
  an in-place `UPDATE`, both under the connection gate and the transaction — so callers that keep
  an incremental view of the store (a queue count, an added/removed signal) no longer need a
  read-then-write pair guarded by a lock of their own. Registered-id and explicit key-selector
  overloads, same strict-mode divergence guard. There is deliberately no failure value: any
  failure (insert ignored for another constraint, update not affecting exactly one row, a
  serializer or SQLite error) throws `TychoException` and leaves the row as it was — with a
  transaction it is rolled back, without one the single failing statement is atomic on its own.
  (#32)

## 5.0.0 — 2026-07-21 — Security & performance hardening

This release closes a critical SQL-injection vector and a data-integrity bug, and
adds proven write/startup performance improvements. It is a **major** version because
some query behavior changes (see Breaking changes).

### Security

- **Critical: SQL injection via filter values fixed.** Filter comparison values were
  concatenated directly into the SQL text, allowing full data disclosure and
  destruction (a stacked-statement value on a *read* could `DELETE` rows). All filter
  values are now bound as parameters. Genuine numeric/boolean CLR values are emitted
  as validated literals; everything else is parameterized.
- **Path & identifier validation.** The raw-string overloads
  `FilterBuilder.Filter(FilterType, string propertyPath, …)`,
  `SortBuilder.OrderBy(SortDirection, string)`, and `CreateIndex(…)` (property path,
  object type name, and index name) now validate their inputs against a strict grammar
  and throw `ArgumentException` on anything that could be an injection vector.
- **LIKE escaping.** `Contains`/`StartsWith`/`EndsWith` now escape `%`, `_`, and `\`
  with an explicit `ESCAPE` clause, so those characters match literally and cannot be
  used to force full-table scans.
- The `CA2100` analyzer suppressions were narrowed and justified (values are
  parameterized; only validated identifiers/paths remain concatenated).

### Fixed

- **Critical: an ungrouped `Or()` escaped the partition and type predicates.** The caller's
  filter was appended to the generated `WHERE` clause without being bound as a unit:

  ```sql
  WHERE FullTypeName = ? AND Partition = ? AND <term1> OR <term2>
  ```

  `AND` binds tighter than `OR`, so SQL read that as
  `(FullTypeName = ? AND Partition = ? AND term1) OR (term2)` — every term after the first
  `Or()` was matched against **the whole table**. A two-term `Or()` returned rows from other
  partitions, and rows of *other stored types*, which the reader then deserialized as `T` with
  no error. The same clause is used by `DeleteObjectsAsync`, so an ungrouped `Or()` could
  **delete rows in other partitions and of other types**, and by `CountObjectsAsync`, which
  over-counted. The caller's filter is now emitted inside its own parentheses. Losing the
  `Partition` predicate also cost the partition-prefixed indexes, so this was a large
  performance regression as well as a correctness one; grouped OR-chains now use the index.
  Filters already wrapped in `StartGroup()`/`EndGroup()` were unaffected and still are.
- **LINQ predicates lost their own precedence.** `TychoQueryable` translated `&&` and `||` by
  emitting their operands flat, so `Where(x => (x.A || x.B) && x.C)` became `A OR B AND C` —
  read by SQL as `A OR (B AND C)` — and returned rows matching only `A` despite their failing
  `C`. Each composite boolean node is now emitted in its own group. (`.Where(a).Where(b)`
  chains were affected the same way when either predicate contained an `||`.)
- **Data integrity: filter values are now compared in the form the serializer wrote.**
  A filter value was rendered with `ToString()`, which is not how the serializer stores it for
  every type. The clearest case is an enum: both serializers write it as a **number** by
  default, so `Filter(Equals, x => x.StoreAllocation, StoreAllocationType.Produce)` compared
  the stored `0` against the text `"Produce"` and matched **nothing**, while the
  `(int)`-cast workaround matched. With a string-enum converter the name happened to line up —
  unless a naming policy renamed it, which broke it again. A full sweep of the scalar type
  surface found five types affected on both serializers: `enum`, enums renamed by a converter
  or naming policy, nullable enums, `DateOnly`, and `TimeOnly`. The two date types were
  additionally **culture-dependent** — `DateOnly.ToString()` yields `8/28/2026` under `en-US`
  against a stored `2026-08-28` — so the same code matched or failed depending on the
  machine's locale. Values are now resolved through the new `IJsonValueResolver`.
  `string`, `bool`, the numeric primitives, `DateTime` and `DateTimeOffset` are unchanged;
  `Guid`, `TimeSpan`, `Uri` and `char` already agreed with their JSON form and still do.
- **Data integrity: property expressions now honour the serializer's member names.**
  Expressions such as `x => x.Description` built the JSON path from the **CLR** property
  name (`$.Description`), ignoring `PropertyNamingPolicy`, `[JsonPropertyName]`,
  `[JsonProperty]`, and Newtonsoft contract resolvers. Any serializer configuration that
  renames members therefore produced a path matching nothing in the stored document.
  Because an unmatched JSON path is not an error in SQLite, this failed **silently**:
  `ReadObjectsAsync` returned zero rows, `SortBuilder.OrderBy` did not sort, and
  `CreateIndex`/`CreateIndexAsync` built indexes that never matched a row — with no
  exception and nothing logged. Serializers now report their JSON member names via the
  new `IJsonPropertyNameResolver`, and expression paths are resolved against them.
- **The projection overloads now handle every JSON value kind.**
  `ReadObjectsAsync<TIn, TOut>` / `ReadObjectsWithKeysAsync<TIn, TOut>` selected the member
  with `JSON_EXTRACT`, which converts the match to an *SQL* value: a JSON string was
  unwrapped to bare text (`target`, not `"target"`) and `true`/`false` collapsed to the
  integers `1`/`0`. Handing those to a JSON deserializer failed — projecting a `string`
  threw "invalid JSON literal", and projecting a `bool` threw "cannot get the value of a
  token type 'Number' as a boolean" under `System.Text.Json` (Newtonsoft silently coerced
  `1` to `true`). Projection now uses SQLite's `->` operator, which returns the JSON
  representation, so strings, numbers, booleans, objects and arrays all round-trip.
- **Projecting a member that is absent no longer throws.** A member that was never written
  (or stored as JSON null) produced SQL NULL, and the reader called `GetStream` on it —
  failing with `InvalidOperationException: The data is NULL at ordinal 2`. An absent member
  is now reported as `default(TOut)`: `null` for reference and nullable types, zero/`false`
  for value types.
- **Data integrity: `NewtonsoftJsonSerializer` no longer emits a UTF-8 BOM.** The BOM
  made stored JSON malformed for SQLite's `json()` on stricter/older builds — notably
  the SQLCipher bundle — breaking **every** Newtonsoft-serialized write on
  `TychoDB.Encrypted`. Serialization now uses BOM-less UTF-8.

### Indexing overhaul

Indexing was measured end-to-end and rebuilt. Full evidence, before/after benchmarks and
query plans: [docs/indexing-analysis.md](docs/indexing-analysis.md).

- **Critical: indexes on value-type properties indexed the entire document.**
  `CreateIndex<T>(x => x.Age, …)` — and every `int`, `long`, `double`, `bool`,
  `DateTime`, `Guid`, enum, or nullable property — generated
  `JSON_EXTRACT(Data, '$')`, storing a **complete second copy of every document** in the
  index. Those indexes could never be used by any query, so they cost storage and write
  throughput for zero benefit. The boxing `Convert` node introduced by
  `Expression<Func<T, object>>` is now unwrapped, producing the real property path and
  the correct numeric form.
- **Partial expression indexes.** Indexes are now
  `ON JsonValue(Partition, <expr>…) WHERE FullTypeName = '<type>'`: scoped to one stored
  type, led by the `Partition` column every query constrains. Index size on the
  benchmark dataset dropped ~82%.
- **Sorting can now use an index.** `SortBuilder` emitted `Data ->> '$.x'`, which can
  never match a `JSON_EXTRACT` expression index, so every sorted read built a temporary
  b-tree. It now emits the same expression the index is built on.
- **Redundant built-in indexes removed.** Three of the four `JsonValue` indexes and the
  `StreamValue` index duplicated the primary-key autoindexes or a prefix of another
  index. They are dropped (idempotently, so existing databases shed them on connect),
  cutting maintained b-trees from five to two. Query plans are unchanged, which is
  covered by a regression test.
- **Index metadata, dedup and migration.** A `TychoIndex` table records each index, so
  re-declaring an unchanged index is a cheap metadata lookup, changing an index's
  definition rebuilds it and drops the stale b-tree, and indexes from older versions are
  migrated automatically on the next `CreateIndex` call.
- **Cross-namespace index-name collisions fixed.** Physical index names carry a stable
  hash of the full type name. Previously two same-named types in different namespaces
  shared one index name and the second `CREATE INDEX IF NOT EXISTS` silently did nothing.
- **Planner statistics.** A bounded `ANALYZE` runs after an index is created, and
  `PRAGMA optimize` now also runs on connect. Previously `sqlite_stat1` was never
  created at all, so the planner always ran on default heuristics.
- **New API:** `DropIndex<T>`, `DropIndexAsync<T>`, and `ListIndexes()` (additive), plus
  `SortBuilder.OrderBy(SortDirection, string propertyPath, bool isPropertyPathNumeric)`
  so the raw-string sort overload can emit the numeric form its index is built on —
  matching the existing raw-string `FilterBuilder.Filter` overload.
- **Closed generic types are indexable.** Derived type names for closed generics contain
  characters that are not valid in a SQL identifier (e.g. `Dictionary_2__String,Int32__`);
  they are now normalized instead of rejected. Caller-supplied identifiers are still
  validated strictly.

Measured on 25,000 rows: numeric equality **6,320 → 18.5 µs**, numeric range
**6,372 → 85 µs**, sorts **~6,700 → ~53 µs** (all previously gained nothing from an
index); batch writes **−44%**; database file with three indexes **20.2 → 8.4 MiB**.

### Performance

- **`CountObjectsAsync` no longer counts rows on the client.** It issued
  `SELECT 1 FROM JsonValue WHERE …` and incremented a counter once per matching row, costing a
  reader round trip per row. It now issues `SELECT COUNT(*)` and reads the single scalar:
  **16.0 ms → 6.5 ms** counting a 250,000-row partition (2.5x). The same query backs the
  pre-count a progress-reporting `ReadObjectsAsync` performs, so progress-enabled reads pay
  half of what they did. A *filtered* count is still bounded by whether the filtered property
  is indexed — counting a 1-in-200 selective filter on an unindexed path takes ~79 ms on the
  same store, essentially all of it the `JSON_EXTRACT` scan.

- **`PRAGMA optimize` on connect and disconnect.** `Connect`/`ConnectAsync` and
  `Disconnect`/`DisconnectAsync`/`Dispose` run SQLite's recommended `PRAGMA optimize`
  (bounded by `analysis_limit = 400`) so the query planner keeps fresh statistics and
  continues to choose indexes — including expression indexes over `JSON_EXTRACT`. The
  connect-time call matters for long-lived mobile apps that never cleanly disconnect.
- **Bounded WAL on mobile.** The `Mobile` profile sets `journal_size_limit = 8 MB` so
  the WAL file truncates after a checkpoint instead of growing unbounded; `Desktop`
  leaves it unlimited.
- **`Cleanup` truncates the WAL.** `Cleanup(vacuum: true)` now runs
  `wal_checkpoint(TRUNCATE)` after reclaiming free space, returning the WAL file's space
  to disk as well.
- **Device-aware SQLite tuning.** A new `TychoPerformanceProfile` (`Mobile` /
  `Desktop`) constructor parameter selects a preset of PRAGMA tuning, with optional
  `cacheSizeKb` / `mmapSizeBytes` overrides. `Mobile` (the default) uses a small page
  cache (8 MB), a modest 32 MB memory-map, and frequent WAL checkpoints to keep memory
  and the WAL file small; `Desktop` uses a 64 MB cache, a 256 MB memory-map, and less
  frequent checkpoints for read/write throughput. Previously a single fixed set
  (16 MB cache / 128 MB mmap) was used for all devices.
- `Cache=Shared` was removed from the connection string; it contradicted
  `locking_mode = EXCLUSIVE` (single persistent connection), so a private cache is used.
- **Bulk writes batched.** `WriteObjectsAsync` now writes rows in multi-row
  `INSERT OR REPLACE` batches (100 rows/execution) and no longer runs a redundant
  `SELECT last_insert_rowid()` per row. Measured (System.Text.Json, 1000 objects):
  **−16% time, −62% allocations** (1.66 MB → 631 KB). Individual writes: **−21% time**.
- **`cache_size`/`mmap_size` PRAGMAs applied.** The intended page-cache tuning was
  defined but never wired up; it is now applied on connect (helps datasets larger than
  the default cache).
- **Lighter connection gate.** The per-operation `ConcurrencyLimiter` was replaced with
  a `SemaphoreSlim(1,1)`, which is lighter and also genuinely serializes *synchronous*
  callers (the previous `AttemptAcquire()` path did not).
- **Cheaper connect.** The SQLite JSON/version support check is now performed once per
  process instead of on every `Connect()` (**−16%** connect time).
- Single-object writes avoid an extra `List` allocation (`IList<T>` fast path).

### Added

- **`AddTypeRegistration<T>()` now detects the id property by convention, as documented.** It
  previously did nothing of the kind: it recorded no selector, so `WriteObjectAsync(obj)`,
  `ReadObjectAsync(obj)`, `ObjectExistsAsync(obj)`, `DeleteObjectAsync(obj)` and `GetIdFor(obj)`
  all threw `TychoException: An id mapping has not been provided`, on a type whose property was
  literally named `Id`. The property is now found by name — `Id`, then `<TypeName>Id`, matched
  case-insensitively, and it must be public, readable and non-indexed. When no such property
  exists the type is still registered but without an id mapping, exactly as before, so
  registering a key-less type and supplying keys at the call site keeps working.
- **Strict registration now rejects a key that diverges from the registered id property.**
  `WriteObjectsAsync(objs, keySelector, …)` takes a key at the call site and overrides the
  registration. A row written under a key the registration would not produce is unreachable by
  every by-object overload, and the delete failure is silent — `DeleteObjectAsync(obj)` returns
  false while the row survives. With `requireTypeRegistration: true` and a type registered by id
  property, such a write now throws `TychoException` naming both keys. Delegate registrations
  (`AddTypeRegistrationWithCustomKeySelector`) have no property to compare against and are
  unaffected, as is everything outside strict mode. The check wraps the selector rather than
  pre-scanning, so a lazy sequence is still enumerated exactly once.
- **Filters on the id property are answered from the `Key` column where that is provably
  correct.** `Filter(Equals, x => x.Id, …)` and `Filter(In, x => x.Id, …)` previously went
  through `JSON_EXTRACT` and scanned. Under `requireTypeRegistration` with a type registered by
  id property, they are now emitted against the indexed `Key` column instead:

  | filter on the id property, 250,000 rows | scan | rewritten |
  |---|---:|---:|
  | `Equals` | 79.3 ms | **0.0 ms** |
  | `In`, 100 keys | 101.2 ms | **0.2 ms** |

  Soundness comes from two things together: the write guard above means no row written through
  this instance can diverge, and rows already in the database are checked once per type with a
  divergence probe before the rewrite is used (~92 ms on that store, on the first such query
  only, then cached for the connection). A single divergent row disables the rewrite for that
  type and the ordinary predicate is emitted, so the worst case is the behaviour that was there
  before. Negated forms (`NotEquals`, `NotIn`) are deliberately left alone — they cannot use an
  index either way — as is a null comparison value, since `Key` is `NOT NULL`.
- **`ReadObjectsByKeysAsync<T>(keys, partition, sort, …)`.** Reads a batch of keys in one round
  trip. The key set is bound as a **single JSON array** expanded by `JSON_EACH`, not as one
  parameter per key, so there is no `SQLITE_MAX_VARIABLE_NUMBER` ceiling (999 on older SQLite
  builds), no chunking for callers to think about, and one prepared statement regardless of
  batch size. Keys lead the primary key, so each is a primary-key probe. Measured against a
  loop of `ReadObjectAsync` on a 250,000-row store (best of five, after warm-up):

  | batch | looped `ReadObjectAsync` | `ReadObjectsByKeysAsync` |
  |------:|------------------------:|-------------------------:|
  |   200 |                  1.9 ms |                   0.9 ms |
  |   999 |                 10.6 ms |                   4.5 ms |
  | 4,949 |                 36.8 ms |                  16.9 ms |
  |23,784 |                183.2 ms |                  67.3 ms |

  That is 2.1–2.7x end to end. Both figures include deserialization, which is identical between
  them and dominates what is left — the query alone is 27.5 ms at 23,784 keys. The `JSON_EACH`
  shape was chosen by measurement: a single `IN (@p0…@pN)` collapses at scale (1,297.7 ms at
  23,784 keys, because the statement text and plan grow with the batch), a chunked `IN` is
  91.8 ms, and a temp-table join carries ~40 ms of fixed setup. Keys not present are simply
  absent from the result.
- **`FilterType.In` and `FilterType.NotIn`.** Set membership as a single atomic term, via new
  `Filter` overloads taking an `IEnumerable`:

  ```csharp
  FilterBuilder<Item>.Create().Filter(FilterType.In, x => x.DepartmentId, new[] { 33, 47 });
  ```

  It renders to `<path> IN (…)` through the same numeric `CAST` the scalar comparisons use, so
  an expression index over the property still serves the query. Being one term, it cannot be
  mis-grouped the way an `Or()` chain can. Details:
  - Duplicate values are removed; the caller's order is preserved.
  - An empty set matches nothing for `In` and everything for `NotIn` — never `IN ()`, which is
    a syntax error, and never a silently dropped term, which would widen the result set.
  - A `null` in the set is matched against a missing or null member with `IS NULL`, which SQL's
    own `IN` would never do. `NotIn` keeps SQL's semantics for rows whose member is null: they
    are not returned, exactly as `NotEquals` already behaves.
  - Longer lists are split across several `IN` terms to keep each `IN (...)` list reasonably sized.
    (Note: SQLite's `SQLITE_MAX_VARIABLE_NUMBER` limit is statement-wide; very large parameterized
    value sets (e.g., strings) can still exceed it on older builds.)
  - The raw-path overload takes `IEnumerable<object>` rather than a generic parameter on
    purpose: a generic overload there captures an ordinary `string` comparison value, since
    `string` is an `IEnumerable<char>`. A value-type collection needs `Cast<object>()`; the
    expression overload infers the element type from the property and needs no cast.
- **`IJsonValueResolver`.** A second optional serializer capability, feature-detected the same
  way, reporting the scalar form a CLR value takes in JSON so filter comparisons are made
  against what was stored. Implemented by `SystemTextJsonSerializer` and
  `NewtonsoftJsonSerializer`; serializers that do not implement it fall back to `ToString()`.
- **`IJsonPropertyNameResolver`.** An optional serializer capability (feature-detected,
  like `IUtf8JsonDeserializer`) that reports the JSON member name a CLR property is
  serialized as. Implemented by `SystemTextJsonSerializer` and `NewtonsoftJsonSerializer`.
  Third-party serializers that do not implement it keep working unchanged, falling back to
  CLR property names. Resolved names are validated before being emitted into a JSON path,
  so a name carrying a quote is rejected with `ArgumentException` rather than escaping the
  SQL literal.

### Breaking changes

- **`AddTypeRegistration<T>()` on a type with a conventional id property now supplies a key.**
  Previously every by-object operation on such a type threw; they now work. Code that caught
  that exception, or that relied on `WriteObjectsAsync(objs, keySelector)` disagreeing with a
  conventionally-named `Id` property, changes behaviour — under `requireTypeRegistration` the
  disagreement is now an error rather than a silently unreachable row.

- **An ungrouped `Or()` now means what it reads as.** Code that (unknowingly) depended on the
  leaked rows — most plausibly a query written against a single-partition, single-type database
  where the bug was invisible — returns fewer rows now. This is the fix, not a regression.
- **Passing a collection to a scalar `FilterType` now throws `ArgumentException`.** Adding the
  `IEnumerable` overloads changes overload resolution for a collection argument, which
  previously bound to `object` and was rendered as `ToString()` (`"System.Int32[]"`), matching
  nothing silently. Use `FilterType.In`. A literal `null` argument also now binds to the new
  overload, but keeps its old meaning — `Filter(Equals, x => x.Value, null)` is still the
  null comparison.
- **Enum, `DateOnly` and `TimeOnly` filter values now compare against their JSON form.** Code
  that worked around the enum mismatch by casting to `(int)` keeps working. Code that relied on
  a string-enum converter's name matching by coincidence also keeps working, and now stays
  correct when a naming policy renames the member.
- **Property expressions now resolve to the serializer's JSON member names.** Code using
  a naming policy or renaming attributes will start matching rows, sorting, and indexing
  correctly — but the emitted SQL paths change. Indexes created by earlier versions on
  the CLR-named path (e.g. `$.Description`) are now unused and should be dropped and
  recreated. Applications that worked around the bug by storing PascalCase JSON while
  configuring a camelCase policy will see behavior change.
- Filter values are now **bound**, not concatenated. Values containing `'`, `%`, `_`,
  etc. are treated as literal data — correct behavior, but different from before for
  any code that (accidentally or intentionally) relied on the old concatenation.
- `LIKE` metacharacters (`%`, `_`) in `Contains`/`StartsWith`/`EndsWith` values now
  match **literally**; previously they acted as wildcards.
- The raw-string path/index-name overloads now throw `ArgumentException` for inputs
  outside `[A-Za-z0-9_.$\[\]]` (paths) / `[A-Za-z0-9_]` (identifiers).
- **Index DDL and physical index names changed.** Indexes are rebuilt in the new partial
  shape the next time `CreateIndex` is called for them, and the old index is dropped;
  no application change is required, but the first launch after upgrading pays a
  one-time rebuild. Code that inspected TychoDB's index names directly in `sqlite_master`
  must account for the hash suffix — use `ListIndexes()` instead.
- **Sort SQL changed** from `Data ->> '$.x'` to `JSON_EXTRACT(Data, '$.x')` (and
  `CAST(… as NUMERIC)` for numeric properties). Ordering of scalar values is unchanged;
  this is what allows sorts to use an index.
- The three redundant `JsonValue` indexes and `idx_streamvalue_key_partition` are dropped
  on connect. Applications that created their own indexes with those exact names would
  lose them.

### Packaging

- **`TychoDB.Encrypted` now uses the same SQLite version as `TychoDB`.** The encrypted
  build's `Microsoft.Data.Sqlite.Core` was aligned to 9.0.8 (was 8.0.0) and the
  SQLCipher bundle bumped to 2.1.10 (was 2.1.4), so the encrypted package no longer
  ships an older SQLite engine than the standard one.
- The serializer packages (`TychoDB.JsonSerializer`,
  `TychoDB.JsonSerializer.SystemTextJson`, `TychoDB.JsonSerializer.NewtonsoftJson`) now
  multi-target `netstandard2.1;net9.0`.
- **The legacy `Tycho` / older-TFM (netstandard2.1;net7.0) package is not shipped in
  this release.** Its shared source relies on net9-only APIs (`System.Threading.Lock`,
  `FrozenDictionary`) and it had not been building. Reviving it for Xamarin/MAUI
  (via portable-type fallbacks) is tracked as follow-up work. `net9.0` `TychoDB` and
  `TychoDB.Encrypted` are the supported packages.

### Notes

- **Serializer choice is the largest remaining lever on read throughput.** Reading a whole
  250,000-row partition measured 254.7 ms with `SystemTextJsonSerializer` against 358.9 ms with
  `NewtonsoftJsonSerializer` (~1.4x), because the former implements `IUtf8JsonDeserializer` and
  receives rows as UTF-8 spans. Deserialization dominates any large read: of the 67.3 ms
  `ReadObjectsByKeysAsync` takes for 23,784 keys, only 27.5 ms is the query.


- Performance guidance: prefer `WriteObjectsAsync` for writing many objects — it is
  ~10× faster and ~6× lower-allocation than looping `WriteObjectAsync`, and
  `withTransaction: true` is faster than `false` for bulk writes.
