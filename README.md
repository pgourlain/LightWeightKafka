# LightWeightKafka

A lightweight, SQL Server-backed message bus inspired by Apache Kafka — cooperative partition rebalancing, at-least-once delivery, and zero broker dependencies.

---

## Architecture Overview

```
Application Layer
      │ IMessageProducer<K,V>          │ IMessageConsumer<K,V>
      ▼                                ▼
Core Layer  (LightWeightKafka.Core)
      │                                │
      ▼                                ▼
SQL Server Layer  (LightWeightKafka.SqlServer)
      │                                │
      ▼                                ▼
Database Layer  (SQL Server)
```

---

## Layers

### Application Layer

| Component | Interface | Factory method |
|---|---|---|
| `ProducerService` | `IProducerBuilder` | `.CreateProducer<K,V>()` |
| `ConsumerService` | `IConsumerBuilder` | `.CreateConsumer<K,V>(config)` |

---

### Core Layer — `LightWeightKafka.Core` *(zero dependencies)*

#### `IMessageProducer<K,V>`

| Method | Description |
|---|---|
| `ProduceAsync()` | Publish a single message |
| `ProduceBatchAsync()` | Publish multiple messages |

#### `PartitionHelper`

Resolves the target partition for a message key:

| Key | Partition resolution |
|---|---|
| `null` | Round-robin counter `% N` |
| non-null | `Murmur2(key) % N` |

#### `MessageHelper`

Serializes and deserializes message payloads:

| Type | Behavior |
|---|---|
| `byte[]` | Pass-through |
| `string` | UTF-8 encode/decode |
| any other | JSON serialize/deserialize |

#### `MessageConsumerBase<K,V>` *(abstract)*

The core consumer engine. Subclasses provide storage-specific implementations.

**State**

| Field | Type | Purpose |
|---|---|---|
| `_subscribedTopics` | `HashSet<string>` | Topics this instance listens to |
| `_ownedPartitions` | `Dict<topic, HashSet<int>>` | Partitions assigned after rebalance |
| `_positions` | `ConcurrentDict<topic\0p, long>` | Current read position per partition |
| `_buffer` | `Channel<ConsumeResult>` (cap 100) | Pre-buffered messages for consumers |

**Foreground API**

| Method | Behavior |
|---|---|
| `Subscribe(topic)` | Registers topic; starts reader task and heartbeat timer |
| `ConsumeAsync()` | Awaits next message from the internal channel buffer |
| `CommitAsync()` | Persists the current offset to the database |

**Background — reader task**

Runs continuously while subscribed:
1. For each `(topic, partition)` in `_ownedPartitions`: call `PollBatchAsync(topic, partition, position, batchSize=50)`
2. Push results into `_buffer` — blocks on write if the buffer is full (natural backpressure)
3. If no messages were read on any partition: `Task.Delay(500ms)` (backs off up to 2 000 ms)

**Background — heartbeat timer** *(every 5 s)*

1. Call `CheckAndRebalanceAsync()`:
   - Fetch all live instances from `SqlBus_ConsumerHeartbeats`
   - `sortedInstances = sort(all live instance IDs)`
   - `myPartitions = { p | p % count == myIndex }`
   - Update `_ownedPartitions` if the set changed
2. Call `UpsertHeartbeatAsync()` to advertise owned partitions

**Abstract methods** *(implemented by `SqlMessageConsumer`)*

- `PollBatchAsync()`
- `GetPartitionCountAsync()`
- `UpsertHeartbeatAsync()`
- `GetLiveInstancesAsync()`
- `DeleteHeartbeatAsync()`
- `GetCommittedOffsetAsync()`

---

### SQL Server Layer — `LightWeightKafka.SqlServer`

#### `SqlMessageProducer<K,V>`

`ProduceAsync()` pipeline:
1. `TopicRegistry.GetOrCreate()` — resolve (or create) the topic
2. `PartitionHelper.Resolve()` — pick the target partition
3. `MessageHelper.Serialize()` — encode key and value
4. `INSERT INTO SqlBus_Messages`

`ProduceBatchAsync()` — resolves all partitions then inserts in a single transaction.

#### `SqlMessageConsumer<K,V>`

Extends `MessageConsumerBase<K,V>` and implements all abstract methods using SQL queries.

#### `TopicRegistry`

In-memory cache (`ConcurrentDictionary<topic, TopicConfig>`).  
On a cache miss: `MERGE SqlBus_Topics` (DB config wins), then `SELECT` back the actual config.

#### `LightWeightKafkaTtlService`

Background `IHostedService` that cleans up old messages on a configurable interval (default: 1 hour).

Deletes in batches of 1 000 rows until fewer than a full batch are deleted.  
A message is eligible for deletion if **either** condition holds:

| Condition | Rule |
|---|---|
| Fully consumed | `Id <= MIN(committed position)` across all consumer groups |
| Expired | `age > COALESCE(topic.RetentionDays, global MaxAge)` |

#### `SqlBusInitializer`

Calls `EnsureSchemaAsync()` at startup — creates the 4 required tables idempotently (safe to run on every deploy).

---

### Database Layer — SQL Server

#### `SqlBus_Topics`

| Column | Notes |
|---|---|
| `TopicName` | PK |
| `PartitionCount` | |
| `RetentionDays` | `float`, nullable |
| `CreatedAt` | |

#### `SqlBus_Messages` *(append-only log)*

| Column | Notes |
|---|---|
| `Id` | `BIGINT IDENTITY` PK — acts as the offset |
| `TopicName` | FK → `SqlBus_Topics` |
| `PartitionId` | `INT` |
| `Key` | `VARBINARY(512)` NULL |
| `Value` | `VARBINARY(MAX)` |
| `CreatedAt` | `DATETIME2` |

Indexes:
- `(TopicName, PartitionId, Id ASC)` — poll path
- `(TopicName, Key) WHERE Key IS NOT NULL` — keyed lookup

#### `SqlBus_ConsumerOffsets`

| Column | Notes |
|---|---|
| `ConsumerGroup` | PK |
| `TopicName` | PK |
| `PartitionId` | PK |
| `Position` | `BIGINT`, default `0`; guarded with `AND Position < @Offset` to prevent backward movement |
| `UpdatedAt` | |

#### `SqlBus_ConsumerHeartbeats`

| Column | Notes |
|---|---|
| `ConsumerGroup` | PK |
| `TopicName` | PK |
| `InstanceId` | PK (GUID) |
| `PartitionsList` | `NVARCHAR(MAX)` — JSON `int[]` |
| `LastHeartbeat` | `DATETIME2`; instance is considered stale if `LastHeartbeat < NOW - 15s` |

---

## Scaling — Cooperative Rebalancing

Multiple consumer instances sharing the same `ConsumerGroup` automatically split partitions with no external coordinator.

**Example:** topic `orders` with 8 partitions, 2 consumer instances.

```
Instance A (id: aaa…)          Instance B (id: bbb…)
  owns: [0, 2, 4, 6]             owns: [1, 3, 5, 7]
       │  heartbeat every 5s ──────────────────│
       └──────────────────── heartbeat ◄───────┘
                        ▼
            SqlBus_ConsumerHeartbeats
            ┌─────────────────────────────────────┐
            │ (group, orders, aaa) → [0,2,4,6]    │
            │ (group, orders, bbb) → [1,3,5,7]    │
            └─────────────────────────────────────┘
```

**Assignment rule:**
```
sortedInstances = [aaa, bbb]
partition p  →  instance at index (p % instanceCount)

p=0 → aaa  |  p=1 → bbb  |  p=2 → aaa  |  p=3 → bbb  …
```

| Event | Reaction |
|---|---|
| Instance C joins | Rebalance on next heartbeat tick (≤ 5 s) |
| Instance A dies | Remaining instances take over after stale timeout (15 s) |

---

## Ordering & Delivery Guarantees

**Partition routing by key:**

```
Key = "order-123"  →  Murmur2("order-123") % 8  →  always partition 3
Key = "order-456"  →  Murmur2("order-456") % 8  →  always partition 6
Key = null         →  round-robin counter % 8
```

| Property | Guarantee |
|---|---|
| **Ordering** | Guaranteed within a partition; **not** across partitions |
| **Delivery** | At-least-once — commit after processing; a crash before commit causes re-delivery |
| **Offset** | Monotonically increasing only — SQL guard: `AND Position < @Offset` |
