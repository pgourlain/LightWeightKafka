using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using SqlBus.Core.Models;

namespace SqlBus.SqlServer
{
    /// <summary>
    /// In-memory cache of topic configuration backed by SqlBus_Topics.
    /// On cache miss: upserts the row (MERGE WITH HOLDLOCK, never overwrites existing),
    /// then reads back the authoritative values from the DB.
    /// </summary>
    public sealed class TopicRegistry
    {
        private readonly SqlBusOptions _options;
        private readonly ConcurrentDictionary<string, TopicConfig> _cache =
            new ConcurrentDictionary<string, TopicConfig>(StringComparer.OrdinalIgnoreCase);

        public TopicRegistry(SqlBusOptions options)
        {
            _options = options;
        }

        /// <summary>
        /// Returns the authoritative TopicConfig for the given topic name.
        /// Creates the topic row if it does not exist, seeding values from SqlBusOptions.
        /// Subsequent calls for the same topic are cache hits.
        /// </summary>
        public async Task<TopicConfig> GetOrCreateAsync(string topicName, CancellationToken cancellationToken = default)
        {
            if (_cache.TryGetValue(topicName, out var cached))
                return cached;

            // Build the seeded config from options
            var seed = new TopicConfig
            {
                TopicName = topicName,
                PartitionCount = _options.DefaultPartitions,
                RetentionDays = null
            };
            if (_options.TopicConfigurators.TryGetValue(topicName, out var configure))
                configure(seed);

            var authoritative = await UpsertAndSelectAsync(seed, cancellationToken).ConfigureAwait(false);
            return _cache.GetOrAdd(topicName, authoritative);
        }

        /// <summary>
        /// Pre-populates topics listed in SqlBusOptions.TopicConfigurators at startup.
        /// </summary>
        public async Task SeedTopicsAsync(CancellationToken cancellationToken = default)
        {
            foreach (var topicName in _options.TopicConfigurators.Keys)
            {
                await GetOrCreateAsync(topicName, cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task<TopicConfig> UpsertAndSelectAsync(TopicConfig seed, CancellationToken cancellationToken)
        {
            const string sql = @"
MERGE SqlBus_Topics WITH (HOLDLOCK) AS t
USING (SELECT @TopicName AS TopicName) AS s
ON t.TopicName = s.TopicName
WHEN NOT MATCHED THEN
    INSERT (TopicName, PartitionCount, RetentionDays, CreatedAt)
    VALUES (@TopicName, @PartitionCount, @RetentionDays, SYSUTCDATETIME());

SELECT TopicName, PartitionCount, RetentionDays, CreatedAt
FROM SqlBus_Topics
WHERE TopicName = @TopicName;
";
            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.Add(new SqlParameter("@TopicName", System.Data.SqlDbType.NVarChar, 256) { Value = seed.TopicName });
            cmd.Parameters.Add(new SqlParameter("@PartitionCount", System.Data.SqlDbType.Int) { Value = seed.PartitionCount });
            cmd.Parameters.Add(new SqlParameter("@RetentionDays", System.Data.SqlDbType.Float)
            {
                Value = seed.RetentionDays.HasValue ? (object)seed.RetentionDays.Value : DBNull.Value
            });

            using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                throw new InvalidOperationException($"Topic '{seed.TopicName}' not found after upsert.");

            return new TopicConfig
            {
                TopicName = reader.GetString(0),
                PartitionCount = reader.GetInt32(1),
                RetentionDays = reader.IsDBNull(2) ? (double?)null : reader.GetDouble(2),
                CreatedAt = reader.GetDateTime(3)
            };
        }
    }
}
