using LightWeightKafka.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using SqlBus.Core;
using SqlBus.Core.Abstractions;
using SqlBus.Core.Models;
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;

namespace SqlBus.SqlServer
{
    /// <summary>
    /// SQL Server-backed consumer with cooperative partition rebalancing.
    /// Delivery guarantee: at-least-once (commit after processing).
    /// </summary>
    public sealed class SqlMessageConsumer<TKey, TValue> : MessageConsumerBase<TKey, TValue>
    {
        private readonly SqlBusOptions _options;
        private readonly TopicRegistry _topicRegistry;

        public SqlMessageConsumer(SqlBusOptions options, TopicRegistry topicRegistry,
            string consumerGroup, ILogger<IMessageConsumer>? logger = null)
            : base(consumerGroup, (ILogger?)logger ?? Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance)
        {
            _options = options;
            _topicRegistry = topicRegistry;
        }

        // ── IMessageConsumer.CommitAsync ─────────────────────────────────────────

        public override Task CommitAsync(ConsumeResult<TKey, TValue> cr, CancellationToken cancellationToken = default)
        {
            return CommitAsync(cr.TopicName, cr.PartitionId, cr.Offset, cancellationToken);
        }


        public override async Task CommitAsync(string topicName, int partitionId, long offset,
            CancellationToken cancellationToken = default)
        {
            // Single MERGE replaces the previous two-phase pattern (EnsureOffsetRow + UPDATE),
            // halving the number of SQL round-trips per commit.
            const string sql = @"
MERGE SqlBus_ConsumerOffsets WITH (HOLDLOCK) AS target
USING (SELECT @ConsumerGroup AS ConsumerGroup,
              @TopicName     AS TopicName,
              @PartitionId   AS PartitionId) AS source
ON  target.ConsumerGroup = source.ConsumerGroup
AND target.TopicName     = source.TopicName
AND target.PartitionId   = source.PartitionId
WHEN MATCHED AND target.Position < @Offset THEN
    UPDATE SET Position  = @Offset,
               UpdatedAt = SYSUTCDATETIME()
WHEN NOT MATCHED THEN
    INSERT (ConsumerGroup, TopicName, PartitionId, Position, UpdatedAt)
    VALUES (@ConsumerGroup, @TopicName, @PartitionId, @Offset, SYSUTCDATETIME());";

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.Add(new SqlParameter("@ConsumerGroup", SqlDbType.NVarChar, 256) { Value = ConsumerGroup });
            cmd.Parameters.Add(new SqlParameter("@TopicName",     SqlDbType.NVarChar, 256) { Value = topicName });
            cmd.Parameters.Add(new SqlParameter("@PartitionId",   SqlDbType.Int)           { Value = partitionId });
            cmd.Parameters.Add(new SqlParameter("@Offset",        SqlDbType.BigInt)        { Value = offset });
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            _logger.LogDebug("Committed offset {Offset} for {Topic}/{Partition} in group {ConsumerGroup}",
                offset, topicName, partitionId, ConsumerGroup);
        }

        // ── Abstract overrides ───────────────────────────────────────────────────

        protected override async Task<IReadOnlyList<ConsumeResult<TKey, TValue>>> PollBatchAsync(
            string topicName, int partitionId, long position, int maxCount, CancellationToken cancellationToken)
        {
            const string sql = @"
SELECT TOP (@MaxCount) Id, TopicName, PartitionId, [Key], Value
FROM SqlBus_Messages WITH (NOLOCK)
WHERE TopicName   = @TopicName
  AND PartitionId = @PartitionId
  AND Id          > @Position
ORDER BY Id ASC;";

            try
            {
                using var conn = new SqlConnection(_options.ConnectionString);
                await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.Add(new SqlParameter("@MaxCount",    SqlDbType.Int)            { Value = maxCount });
                cmd.Parameters.Add(new SqlParameter("@TopicName",   SqlDbType.NVarChar, 256)  { Value = topicName });
                cmd.Parameters.Add(new SqlParameter("@PartitionId", SqlDbType.Int)            { Value = partitionId });
                cmd.Parameters.Add(new SqlParameter("@Position",    SqlDbType.BigInt)         { Value = position });

                var results = new List<ConsumeResult<TKey, TValue>>();
                using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {

                    byte[]? keyAsBytes = reader.IsDBNull(3) ? null : (byte[])reader[3];
                    byte[]? valueAsBytes = reader.IsDBNull(4) ? null: (byte[])reader[4];

                    results.Add(new ConsumeResult<TKey, TValue>
                    {
                        Offset      = reader.GetInt64(0),
                        TopicName   = reader.GetString(1),
                        PartitionId = reader.GetInt32(2),
                        Key         = MessageHelper.Deserialize<TKey>(keyAsBytes),
                        Value       = MessageHelper.Deserialize<TValue>(valueAsBytes)
                    });
                }
                return results;
            }
            catch (SqlException ex) when (!cancellationToken.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "SQL error polling {Topic}/{Partition} in group {ConsumerGroup}/{InstanceId} — returning empty batch",
                    topicName, partitionId, ConsumerGroup, InstanceId);
                return Array.Empty<ConsumeResult<TKey, TValue>>();
            }
        }

        protected override async Task<int> GetPartitionCountAsync(string topicName, CancellationToken cancellationToken)
        {
            var config = await _topicRegistry.GetOrCreateAsync(topicName, cancellationToken).ConfigureAwait(false);
            return config.PartitionCount;
        }

        protected override async Task UpsertHeartbeatAsync(string topicName, IReadOnlyList<int> ownedPartitions,
            CancellationToken cancellationToken)
        {
            string partitionsJson = "[" + string.Join(",", ownedPartitions) + "]";

            const string sql = @"
MERGE SqlBus_ConsumerHeartbeats WITH (HOLDLOCK) AS target
USING (SELECT @ConsumerGroup AS ConsumerGroup, @TopicName AS TopicName, @InstanceId AS InstanceId) AS source
ON  target.ConsumerGroup = source.ConsumerGroup
AND target.TopicName     = source.TopicName
AND target.InstanceId    = source.InstanceId
WHEN MATCHED THEN
    UPDATE SET LastHeartbeat  = SYSUTCDATETIME(),
               PartitionsList = @PartitionsList
WHEN NOT MATCHED THEN
    INSERT (ConsumerGroup, TopicName, InstanceId, PartitionsList, LastHeartbeat)
    VALUES (@ConsumerGroup, @TopicName, @InstanceId, @PartitionsList, SYSUTCDATETIME());";

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.Add(new SqlParameter("@ConsumerGroup", SqlDbType.NVarChar, 256) { Value = ConsumerGroup });
            cmd.Parameters.Add(new SqlParameter("@TopicName", SqlDbType.NVarChar, 256) { Value = topicName });
            cmd.Parameters.Add(new SqlParameter("@InstanceId", SqlDbType.NVarChar, 256) { Value = InstanceId });
            cmd.Parameters.Add(new SqlParameter("@PartitionsList", SqlDbType.NVarChar, -1) { Value = partitionsJson });
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        protected override async Task<Dictionary<string, List<int>>> GetLiveInstancesAsync(
            string topicName, CancellationToken cancellationToken)
        {
            const string sql = @"
SELECT InstanceId, PartitionsList
FROM SqlBus_ConsumerHeartbeats
WHERE ConsumerGroup = @ConsumerGroup
  AND TopicName     = @TopicName
  AND LastHeartbeat >= DATEADD(SECOND, -@TimeoutSeconds, SYSUTCDATETIME());";

            var result = new Dictionary<string, List<int>>(StringComparer.Ordinal);

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.Add(new SqlParameter("@ConsumerGroup", SqlDbType.NVarChar, 256) { Value = ConsumerGroup });
            cmd.Parameters.Add(new SqlParameter("@TopicName", SqlDbType.NVarChar, 256) { Value = topicName });
            cmd.Parameters.Add(new SqlParameter("@TimeoutSeconds", SqlDbType.Int) { Value = HeartbeatTimeoutSeconds });

            using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                string instanceId = reader.GetString(0);
                string partitionsJson = reader.GetString(1);
                result[instanceId] = ParsePartitionList(partitionsJson);
            }
            return result;
        }

        protected override async Task DeleteHeartbeatAsync(string topicName, CancellationToken cancellationToken)
        {
            const string sql = @"
DELETE FROM SqlBus_ConsumerHeartbeats
WHERE ConsumerGroup = @ConsumerGroup
  AND TopicName     = @TopicName
  AND InstanceId    = @InstanceId;";

            try
            {
                using var conn = new SqlConnection(_options.ConnectionString);
                await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.Add(new SqlParameter("@ConsumerGroup", SqlDbType.NVarChar, 256) { Value = ConsumerGroup });
                cmd.Parameters.Add(new SqlParameter("@TopicName", SqlDbType.NVarChar, 256) { Value = topicName });
                cmd.Parameters.Add(new SqlParameter("@InstanceId", SqlDbType.NVarChar, 256) { Value = InstanceId });
                await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception) { /* best-effort on dispose */ }
        }

        protected override async Task<long> GetCommittedOffsetAsync(string topicName, int partitionId,
            CancellationToken cancellationToken)
        {
            const string sql = @"
SELECT Position
FROM SqlBus_ConsumerOffsets
WHERE ConsumerGroup = @ConsumerGroup
  AND TopicName     = @TopicName
  AND PartitionId   = @PartitionId;";

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.Add(new SqlParameter("@ConsumerGroup", SqlDbType.NVarChar, 256) { Value = ConsumerGroup });
            cmd.Parameters.Add(new SqlParameter("@TopicName",     SqlDbType.NVarChar, 256) { Value = topicName });
            cmd.Parameters.Add(new SqlParameter("@PartitionId",   SqlDbType.Int)           { Value = partitionId });
            var result = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return result is long offset ? offset : 0L;
        }

        // ── Private helpers ──────────────────────────────────────────────────────

        private static List<int> ParsePartitionList(string json)
        {
            var result = new List<int>();
            json = json.Trim();
            if (json.Length < 2 || json[0] != '[') return result;
            json = json.Substring(1, json.Length - 2).Trim();
            if (string.IsNullOrEmpty(json)) return result;
            foreach (var part in json.Split(','))
            {
                if (int.TryParse(part.Trim(), out int p))
                    result.Add(p);
            }
            return result;
        }
    }
}
