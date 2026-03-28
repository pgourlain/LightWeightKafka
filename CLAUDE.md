# LightWeightKafka — CLAUDE.md

Kafka-style messaging (topics, partitions, consumer groups, per-partition offsets) backed by SQL Server.
No Kafka, no RabbitMQ, no Redis. Just three tables and a NuGet package.

---

## Solution layout

```
LightWeightKafka.sln
├── LightWeightKafka.Core/                   netstandard2.0 — zero dependencies
│   ├── Models/
│   └── Abstractions/
│   
├── LightWeightKafka.SqlServer/                net standard 2.0 — Microsoft.Data.SqlClient
│
└── tests/
    ├── LightWeightKafka.Core.Tests/
    └── LightWeightKafka.SqlServer.Tests/
```

---

## Database schema

Three tables, all prefixed `SqlBus_`. Created idempotently by `SqlBusInitializer.EnsureSchemaAsync()`.
Never modify these tables manually — schema changes require a migration.

### SqlBus_Topics

Stores one row per topic. Created on first produce if absent (MERGE WITH HOLDLOCK).
**Never overwrite existing rows** — the DB is the source of truth after first creation.

| Column | Type | Notes |
|---|---|---|
| TopicName | NVARCHAR(256) PK | Case-insensitive in comparisons |
| PartitionCount | INT NOT NULL DEFAULT 8 | Fixed at topic creation — changing it reroutes existing keys |
| RetentionDays | FLOAT NULL | Per-topic TTL in fractional days. NULL = use global `TtlOptions.MaxAge` |
| CreatedAt | DATETIME2 | |

### SqlBus_Messages

Append-only log. **Never updated, never deleted except by TtlService.**

| Column | Type | Notes |
|---|---|---|
| Id | BIGINT IDENTITY PK | Monotonically increasing — this is the offset |
| TopicName | NVARCHAR(256) | |
| PartitionId | INT | ABS(Murmur2(Key)) % PartitionCount, or round-robin if Key is null |
| Key | NVARCHAR(512) NULL | Routing key; null = keyless message |
| Value | NVARCHAR(MAX) | Payload — always string; serialize before producing |
| CreatedAt | DATETIME2 | |

Indexes:
- `IX_SqlBus_Messages_Topic_Partition_Id` on `(TopicName, PartitionId, Id ASC)` — main consumer query path
- `IX_SqlBus_Messages_Topic_Key` on `(TopicName, Key) WHERE Key IS NOT NULL` — key lookup / dedup

### SqlBus_ConsumerOffsets

One row per `(ConsumerGroup, TopicName, PartitionId)`. Created lazily in `EnsureOffsetRowAsync`.
Position is the **last committed message Id** — next poll fetches `Id > Position`.

| Column | Type | Notes |
|---|---|---|
| ConsumerGroup | NVARCHAR(256) PK part | |
| TopicName | NVARCHAR(256) PK part | |
| PartitionId | INT PK part | |
| Position | BIGINT DEFAULT 0 | Only moves forward — CommitAsync has `AND Position < @Offset` guard |
| UpdatedAt | DATETIME2 | |

---

## Partitioning

**Same key always routes to the same partition.** This is the core ordering guarantee.

Algorithm in `PartitionHelper.Resolve(key, partitionCount)`:
- use a murmur2 algorithm

**The murmur2 algorithm must never change.** Changing it would reroute existing keys to different
partitions, breaking ordering for in-flight messages. The algorithm is intentionally NOT the same
as SQL Server's `CHECKSUM()` — they are equivalent in distribution but not byte-for-byte identical.
If you need exact SQL CHECKSUM parity, replace with a CLR UDF.

`PartitionCount` is fixed at topic creation. Changing it in `SqlBusOptions` has no effect on
existing topics — the value in `SqlBus_Topics` is always used.

---

## Key classes

### IMessageProducer / SqlMessageProducer

- Opens a new `SqlConnection` per call (SqlClient connection pooling handles the underlying pool).
- `ProduceAsync` resolves the partition and inserts one row.
- `ProduceBatchAsync` resolves all partitions first, then wraps all inserts in a single transaction.
- Use `ProduceBatchAsync` for transactional outbox: wrap it with your own business transaction externally.
- Parameters use `SqlDbType`-typed adds (not `AddWithValue`) for `Value` (NVarChar -1) and `Key` (NVarChar 512).

### IMessageConsumer / SqlMessageConsumer

- `SubScribe` subscribe to topics
- `UnSubScribe` unsubscribe from topics
- `CommitAsync` updates Position only if `Position < @Offset` — offsets never go backwards.
- `ConsumeAsync` return a ConsumeResult<T> or null. ConsumeREsult contains TopicName, Offset, and partition
- `DisposeAsync` is a no-op (connections are opened per-call).
- **Delivery guarantee: at-least-once.** Commit happens after processing. Crash before commit = re-delivery.


### IMessageConsumer / MessageConsumerBase
- base classe for consumers that hold algorithm of cooperative rebalancing across partitions.
- Behind `SubScribe`
    - There is a reader task that 'preconsume' in memory buffer for all assigned partitions
    - This task should check is another client wants to consume messages, and release some partitions
    - All clients are in cooperative mode, so they should put an heartbeat to indicates that they are alive
    - When a client is block for any reason (network,...). reader task should not deliver message to ConsumeAsync

### TopicRegistry (internal)

- `ConcurrentDictionary<string, TopicConfig>` in-memory cache, OrdinalIgnoreCase.
- On cache miss: MERGE upsert into `SqlBus_Topics`, then SELECT back actual values.
- Seeds `PartitionCount` and `RetentionDays` from `SqlBusOptions.TopicOptions` at startup.
- The DB is authoritative — if the topic already exists, the seeded values are ignored.

### LightWeightKafkaTtlService

Background service. Runs every `TtlOptions.CleanupInterval` (default 1 hour).
Deletion loop runs in batches of `BatchSize` (default 1000) until fewer rows than batch size are deleted.

A message is eligible for deletion if **either**:
1. Every consumer group has committed past it on that partition (`Id <= MIN(Position)` across all CGs), **or**
2. It is older than its effective retention: `COALESCE(t.RetentionDays, @DefaultMaxAgeDays)`

The two-condition OR means:
- Fully consumed messages are cleaned up eagerly regardless of age.
- Messages from stuck/dead consumers are cleaned up after their retention period (hard cap).
- Topics with no consumer groups are only cleaned by condition 2.

On any SQL exception: logs error, continues loop. Does not crash the host.



---

## DI registration

```csharp
// Once at startup — creates tables if they don't exist
await SqlBusInitializer.EnsureSchemaAsync(connectionString);

services.AddLightWeightKafkaSql(options =>
{
    options.ConnectionString  = connectionString;
    options.DefaultPartitions = 8;           // applied to new topics with no explicit config

    // Per-topic overrides — only effective on first topic creation
    options.ConfigureTopic("orders", t =>
    {
        t.PartitionCount = 16;
        t.RetentionDays  = TimeSpan.FromDays(30);
    });
    options.ConfigureTopic("heartbeats", t =>
    {
        t.RetentionDays = TimeSpan.FromHours(1);
    });
    // Topics not listed here inherit DefaultPartitions and Ttl.MaxAge

    // Global TTL fallback
    options.Ttl.CleanupInterval = TimeSpan.FromHours(1);
    options.Ttl.MaxAge          = TimeSpan.FromDays(7);
    options.Ttl.BatchSize       = 1_000;
    options.Ttl.Enabled         = true;  // set false to use SQL Agent instead
});
```

Registered singletons: `IMessageProducer`.
Registered hosted service: `LightWeightKafkaTtlService` (when `Ttl.Enabled = true`).

---

## Scaling out

Topics have N partitions. Each consumer group tracks its own offset per partition independently.
Scale consumer instances by splitting partition ownership:

```
Topic "orders" — 16 partitions

Instance A  →  AssignPartitions("payments-service", "orders", 0,1,2,3,4,5,6,7)
Instance B  →  AssignPartitions("payments-service", "orders", 8,9,10,11,12,13,14,15)
```

Ordering is guaranteed **within a partition**, not across partitions.
Messages with the same key always land on the same partition → ordered relative to each other.

---

## Testing

Integration tests require a real SQL Server connection. Set env var:

```
SQLBUS_TEST_CONNECTION=Server=localhost;Database=SqlBusTest;Trusted_Connection=true;
```

Tests skip automatically if the variable is not set.
Each test uses a unique topic name (`"test-" + Guid.NewGuid().ToString("N")[..8]`) to avoid interference.
Cleanup: `DELETE FROM SqlBus_Messages WHERE TopicName = @topic` in `Dispose`.

---

## What not to do

- Do not share one `IMessageConsumer` instance across multiple partitions — each instance is scoped to one partition.
- Do not call `CommitAsync` with an Id from a different partition's message — offsets are per-(CG, topic, partition).
- Do not change `PartitionCount` for an existing topic in config and expect it to take effect — the DB value wins.
- Do not change the Murmur2 hash algorithm — it would silently reroute existing keys.
- Do not delete rows from `SqlBus_Messages` manually — let `SqlBusTtlService` handle it so consumer offsets remain consistent.
- Do not use `ConsumeAsync` if you need batch commit semantics — use `PollAsync` + `CommitAsync` on the last message Id of the batch.
