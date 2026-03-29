using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using LightWeightKafka.Core;
using Microsoft.Data.SqlClient;
using SqlBus.Core;
using SqlBus.Core.Abstractions;
using SqlBus.Core.Models;

namespace SqlBus.SqlServer
{
    public sealed class SqlMessageProducer<TKey, TValue> : IMessageProducer<TKey, TValue>
    {
        private readonly SqlBusOptions _options;
        private readonly TopicRegistry _topicRegistry;
        private int _roundRobinCounter;
        private bool disposedValue;

        public SqlMessageProducer(SqlBusOptions options, TopicRegistry topicRegistry)
        {
            _options = options;
            _topicRegistry = topicRegistry;
        }

        public async Task ProduceAsync(Message<TKey, TValue> message, CancellationToken cancellationToken = default)
        {
            var topic = await _topicRegistry.GetOrCreateAsync(message.TopicName, cancellationToken).ConfigureAwait(false);
            int counter = Interlocked.Increment(ref _roundRobinCounter);


            var messageAsBytes = MessageHelper.CreateMessage(message.TopicName, message.Key, message.Value);
            int partitionId = PartitionHelper.Resolve(messageAsBytes.Key, topic.PartitionCount, counter);

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await InsertMessageAsync(conn, null, message.TopicName, partitionId, messageAsBytes.Key, messageAsBytes.Value, cancellationToken).ConfigureAwait(false);
        }

        public async Task ProduceBatchAsync(IReadOnlyCollection<Message<TKey, TValue>> messages, CancellationToken cancellationToken = default)
        {
            // Resolve all partitions first (may trigger registry lookups per topic)
            var resolved = new List<(string topicName, int partitionId, byte[]? key, byte[] value)>();
            foreach (var message in messages)
            {
                var topic = await _topicRegistry.GetOrCreateAsync(message.TopicName, cancellationToken).ConfigureAwait(false);
                int counter = Interlocked.Increment(ref _roundRobinCounter);
                var messageAsBytes = MessageHelper.CreateMessage(message.TopicName, message.Key, message.Value);
                int partitionId = PartitionHelper.Resolve(messageAsBytes.Key, topic.PartitionCount, counter);
                resolved.Add((message.TopicName, partitionId, messageAsBytes.Key, messageAsBytes.Value));
            }

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var tx = conn.BeginTransaction();
            try
            {
                foreach (var (topicName, partitionId, key, value) in resolved)
                {
                    await InsertMessageAsync(conn, tx, topicName, partitionId, key, value, cancellationToken).ConfigureAwait(false);
                }
                tx.Commit();
            }
            catch
            {
                tx.Rollback();
                throw;
            }
        }

        private static async Task InsertMessageAsync(
            SqlConnection conn,
            SqlTransaction? tx,
            string topicName,
            int partitionId,
            byte[]? key,
            byte[] value,
            CancellationToken cancellationToken)
        {
            const string sql = @"
INSERT INTO SqlBus_Messages (TopicName, PartitionId, [Key], Value, CreatedAt)
VALUES (@TopicName, @PartitionId, @Key, @Value, SYSUTCDATETIME());";

            using var cmd = new SqlCommand(sql, conn, tx);
            cmd.Parameters.Add(new SqlParameter("@TopicName", SqlDbType.NVarChar, 256) { Value = topicName });
            cmd.Parameters.Add(new SqlParameter("@PartitionId", SqlDbType.Int) { Value = partitionId });
            cmd.Parameters.Add(new SqlParameter("@Key", SqlDbType.VarBinary, 512) { Value = (object?)key ?? DBNull.Value });
            cmd.Parameters.Add(new SqlParameter("@Value", SqlDbType.VarBinary, -1) { Value = value });
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        private void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                if (disposing)
                {
                    // TODO: dispose managed state (managed objects)
                }

                // TODO: free unmanaged resources (unmanaged objects) and override finalizer
                // TODO: set large fields to null
                disposedValue = true;
            }
        }

        // // TODO: override finalizer only if 'Dispose(bool disposing)' has code to free unmanaged resources
        // ~SqlMessageProducer()
        // {
        //     // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
        //     Dispose(disposing: false);
        // }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }
    }
}
