using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using SqlBus.Core.Models;

namespace SqlBus.SqlServer
{
    internal sealed class LightWeightKafkaTtlService : BackgroundService
    {
        private readonly SqlBusOptions _options;
        private readonly ILogger<LightWeightKafkaTtlService> _logger;

        public LightWeightKafkaTtlService(SqlBusOptions options, ILogger<LightWeightKafkaTtlService> logger)
        {
            _options = options;
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(_options.Ttl.CleanupInterval, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                await RunCleanupAsync(stoppingToken).ConfigureAwait(false);
            }
        }

        private async Task RunCleanupAsync(CancellationToken cancellationToken)
        {
            int deleted;
            try
            {
                do
                {
                    deleted = await DeleteBatchAsync(cancellationToken).ConfigureAwait(false);
                } while (deleted >= _options.Ttl.BatchSize && !cancellationToken.IsCancellationRequested);
            }
            catch (SqlException ex)
            {
                _logger.LogError(ex, "SqlBus TTL cleanup encountered a SQL error; continuing.");
            }
            catch (Exception ex) when (!(ex is OperationCanceledException))
            {
                _logger.LogError(ex, "SqlBus TTL cleanup encountered an unexpected error; continuing.");
            }
        }

        private async Task<int> DeleteBatchAsync(CancellationToken cancellationToken)
        {
            const string sql = @"
DELETE TOP (@BatchSize) m
FROM SqlBus_Messages m
WHERE
    (
        EXISTS (
            SELECT 1 FROM SqlBus_ConsumerOffsets co
            WHERE co.TopicName = m.TopicName AND co.PartitionId = m.PartitionId
        )
        AND m.Id <= (
            SELECT MIN(co.Position)
            FROM SqlBus_ConsumerOffsets co
            WHERE co.TopicName = m.TopicName AND co.PartitionId = m.PartitionId
        )
    )
    OR m.CreatedAt < DATEADD(DAY, -COALESCE(
        (SELECT t.RetentionDays FROM SqlBus_Topics t WHERE t.TopicName = m.TopicName),
        @DefaultMaxAgeDays
    ), SYSUTCDATETIME());";

            using var conn = new SqlConnection(_options.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = _options.Ttl.BatchSize });
            cmd.Parameters.Add(new SqlParameter("@DefaultMaxAgeDays", SqlDbType.Float)
            {
                Value = _options.Ttl.MaxAge.TotalDays
            });
            return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
