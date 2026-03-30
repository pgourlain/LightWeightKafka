



╔══════════════════════════════════════════════════════════════════════════════════════════════╗
║                                    LightWeightKafka                                          ║
╚══════════════════════════════════════════════════════════════════════════════════════════════╝

┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│  APPLICATION LAYER                                                                           │
│                                                                                              │
│   ProducerService                              ConsumerService                               │
│   ┌──────────────────────┐                    ┌──────────────────────────────────────────┐  │
│   │ IProducerBuilder      │                    │ IConsumerBuilder                          │  │
│   │  .CreateProducer<K,V>()                    │  .CreateConsumer<K,V>(config)             │  │
│   └──────────┬───────────┘                    └────────────────────┬─────────────────────┘  │
└──────────────┼─────────────────────────────────────────────────────┼───────────────────────┘
               │ IMessageProducer<K,V>                                │ IMessageConsumer<K,V>
               ▼                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│  CORE LAYER  (LightWeightKafka.Core — zero deps)                                            │
│                                                                                              │
│  ┌─────────────────────────┐    ┌──────────────────────────────────────────────────────┐   │
│  │  IMessageProducer<K,V>  │    │  MessageConsumerBase<K,V>  (abstract)                 │   │
│  │  ─────────────────────  │    │  ──────────────────────────────────────────────────  │   │
│  │  ProduceAsync()         │    │  STATE                                                │   │
│  │  ProduceBatchAsync()    │    │    _subscribedTopics : HashSet<string>                │   │
│  └─────────────────────────┘    │    _ownedPartitions  : Dict<topic, HashSet<int>>      │   │
│                                 │    _positions        : ConcurrentDict<topic\0p, long> │   │
│  ┌──────────────────────┐       │    _buffer           : Channel<ConsumeResult> (cap100)│   │
│  │  PartitionHelper     │       │                                                        │   │
│  │  ──────────────────  │       │  FOREGROUND                                            │   │
│  │  Resolve(key, N)     │       │    Subscribe(topic)   → start reader + heartbeat       │   │
│  │   null  → roundrobin │       │    ConsumeAsync()     → await _buffer.Reader           │   │
│  │   key   → Murmur2(k) │       │    CommitAsync()      → update offset in DB            │   │
│  │          % N         │       │                                                        │   │
│  └──────────────────────┘       │  BACKGROUND (reader task)                              │   │
│                                 │    loop:                                                │   │
│  ┌──────────────────────┐       │      for (topic, partition) in _ownedPartitions:       │   │
│  │  MessageHelper       │       │        PollBatchAsync(topic, p, position, 50)          │   │
│  │  ──────────────────  │       │        → push to _buffer (backpressure if full)        │   │
│  │  SerializeToBytes()  │       │      if idle → Task.Delay(500ms)                       │   │
│  │  Deserialize()       │       │                                                        │   │
│  │   byte[]  → passthru │       │  BACKGROUND (heartbeat timer, every 5s)                │   │
│  │   string  → UTF-8    │       │    CheckAndRebalanceAsync()                            │   │
│  │   other   → JSON     │       │      sortedInstances = sort(all live instances)        │   │
│  └──────────────────────┘       │      myPartitions = { p : p % count == myIndex }       │   │
│                                 │      update _ownedPartitions if changed                │   │
│                                 │    UpsertHeartbeatAsync()                              │   │
│                                 │                                                        │   │
│                                 │  ABSTRACT (implemented by SqlMessageConsumer)          │   │
│                                 │    PollBatchAsync()                                    │   │
│                                 │    GetPartitionCountAsync()                            │   │
│                                 │    UpsertHeartbeatAsync()                              │   │
│                                 │    GetLiveInstancesAsync()                             │   │
│                                 │    DeleteHeartbeatAsync()                              │   │
│                                 └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────────────────────┘
               │                                                      │
               ▼                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│  SQL SERVER LAYER  (LightWeightKafka.SqlServer)                                             │
│                                                                                              │
│  ┌───────────────────────────────────┐    ┌──────────────────────────────────────────────┐ │
│  │  SqlMessageProducer<K,V>          │    │  SqlMessageConsumer<K,V>                      │ │
│  │  ───────────────────────────────  │    │  ────────────────────────────────────────── │ │
│  │  ProduceAsync()                   │    │  extends MessageConsumerBase<K,V>             │ │
│  │    1. TopicRegistry.GetOrCreate() │    │  implements all abstract methods via SQL      │ │
│  │    2. PartitionHelper.Resolve()   │    └──────────────────────────────────────────────┘ │
│  │    3. MessageHelper.Serialize()   │                                                      │
│  │    4. INSERT SqlBus_Messages      │    ┌──────────────────────────────────────────────┐ │
│  │                                   │    │  TopicRegistry                                │ │
│  │  ProduceBatchAsync()              │    │  ─────────────────────────────────────────── │ │
│  │    resolve all → single TX        │    │  ConcurrentDict<topic, TopicConfig> (cache)   │ │
│  └───────────────────────────────────┘    │  on miss: MERGE SqlBus_Topics (DB wins)       │ │
│                                           │           SELECT back actual config            │ │
│  ┌───────────────────────────────────┐    └──────────────────────────────────────────────┘ │
│  │  LightWeightKafkaTtlService       │                                                      │
│  │  ───────────────────────────────  │    ┌──────────────────────────────────────────────┐ │
│  │  background hosted service        │    │  SqlBusInitializer                            │ │
│  │  runs every CleanupInterval (1h)  │    │  ─────────────────────────────────────────── │ │
│  │  deletes in batches of 1000 until │    │  EnsureSchemaAsync()                          │ │
│  │  < batch rows deleted             │    │  creates 4 tables idempotently                │ │
│  │                                   │    └──────────────────────────────────────────────┘ │
│  │  DELETE IF:                       │                                                      │
│  │    (1) Id <= MIN(committed pos)   │                                                      │
│  │        across all consumer groups │                                                      │
│  │    OR                             │                                                      │
│  │    (2) age > COALESCE(            │                                                      │
│  │         topic.RetentionDays,      │                                                      │
│  │         global MaxAge)            │                                                      │
│  └───────────────────────────────────┘                                                      │
└─────────────────────────────────────────────────────────────────────────────────────────────┘
               │                                                      │
               ▼                                                      ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│  DATABASE LAYER  (SQL Server)                                                                │
│                                                                                              │
│  SqlBus_Topics                      SqlBus_Messages (append-only log)                       │
│  ┌──────────────────────────┐       ┌───────────────────────────────────────────────────┐  │
│  │ TopicName         PK     │◄──┐   │ Id          BIGINT IDENTITY PK  ← offset          │  │
│  │ PartitionCount           │   └───│ TopicName   NVARCHAR(256)                          │  │
│  │ RetentionDays    (float) │       │ PartitionId INT                                    │  │
│  │ CreatedAt                │       │ Key         VARBINARY(512) NULL                    │  │
│  └──────────────────────────┘       │ Value       VARBINARY(MAX)                         │  │
│                                     │ CreatedAt   DATETIME2                              │  │
│                                     │                                                    │  │
│                                     │ IX: (TopicName, PartitionId, Id ASC) ← poll path   │  │
│                                     │ IX: (TopicName, Key) WHERE Key NOT NULL             │  │
│                                     └───────────────────────────────────────────────────┘  │
│                                                                                              │
│  SqlBus_ConsumerOffsets             SqlBus_ConsumerHeartbeats                               │
│  ┌──────────────────────────┐       ┌───────────────────────────────────────────────────┐  │
│  │ ConsumerGroup     PK     │       │ ConsumerGroup   PK                                 │  │
│  │ TopicName         PK     │       │ TopicName       PK                                 │  │
│  │ PartitionId       PK     │       │ InstanceId      PK  (Guid)                         │  │
│  │ Position  BIGINT (=0)    │       │ PartitionsList  NVARCHAR(MAX) (JSON int[])         │  │
│  │ UpdatedAt                │       │ LastHeartbeat   DATETIME2                          │  │
│  │                          │       │                                                    │  │
│  │ guard: AND Position<@Off │       │ stale if LastHeartbeat < NOW - 15s                 │  │
│  └──────────────────────────┘       └───────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────────────────┘

═══════════════════════════════════════════════════════════════════════════════════════════════
 SCALING: cooperative rebalancing across N consumer instances (same ConsumerGroup)
═══════════════════════════════════════════════════════════════════════════════════════════════

  Topic "orders" — 8 partitions

  Instance A  (id: aaa...)          Instance B  (id: bbb...)
  ┌─────────────────────────┐       ┌─────────────────────────┐
  │ owns: [0, 2, 4, 6]      │       │ owns: [1, 3, 5, 7]      │
  │                         │       │                         │
  │ heartbeat every 5s  ────┼──┐ ┌──┼─ heartbeat every 5s    │
  └─────────────────────────┘  │ │  └─────────────────────────┘
                               ▼ ▼
                    SqlBus_ConsumerHeartbeats
                    ┌──────────────────────────────────────────┐
                    │ (group, orders, aaa) → [0,2,4,6]  t=now  │
                    │ (group, orders, bbb) → [1,3,5,7]  t=now  │
                    └──────────────────────────────────────────┘
                               assignment rule:
                               sortedInstances = [aaa, bbb]
                               partition p → instance at index (p % 2)
                               p=0 → aaa, p=1 → bbb, p=2 → aaa ...

  Instance C joins → rebalance on next heartbeat tick (≤ 5s)
  Instance A dies  → C/D take over after stale timeout (15s)

═══════════════════════════════════════════════════════════════════════════════════════════════
 ORDERING & DELIVERY GUARANTEES
═══════════════════════════════════════════════════════════════════════════════════════════════

  Key = "order-123"  →  Murmur2("order-123") % 8  →  always partition 3
  Key = "order-456"  →  Murmur2("order-456") % 8  →  always partition 6
  Key = null         →  round-robin counter % 8

  Ordering: guaranteed within a partition, NOT across partitions
  Delivery: at-least-once (commit after processing; crash before commit = re-delivery)
  Offset:   only moves forward  (SQL guard: AND Position < @Offset)
