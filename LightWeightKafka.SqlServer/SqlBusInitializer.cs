using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace SqlBus.SqlServer
{
    /// <summary>
    /// Creates the SqlBus schema (4 tables) idempotently.
    /// Call once at application startup before registering services.
    /// </summary>
    public static class SqlBusInitializer
    {
        private const string CreateSchemaSql = @"
IF OBJECT_ID(N'SqlBus_Topics', N'U') IS NULL
CREATE TABLE SqlBus_Topics (
    TopicName      NVARCHAR(256) NOT NULL,
    PartitionCount INT           NOT NULL CONSTRAINT DF_SqlBus_Topics_PartitionCount DEFAULT 8,
    RetentionDays  FLOAT         NULL,
    CreatedAt      DATETIME2     NOT NULL,
    CONSTRAINT PK_SqlBus_Topics PRIMARY KEY CLUSTERED (TopicName)
);

IF OBJECT_ID(N'SqlBus_Messages', N'U') IS NULL
BEGIN
    CREATE TABLE SqlBus_Messages (
        Id          BIGINT IDENTITY(1,1) NOT NULL,
        TopicName   NVARCHAR(256)        NOT NULL,
        PartitionId INT                  NOT NULL,
        [Key]       VARBINARY(512)       NULL,
        Value       VARBINARY(MAX)       NOT NULL,
        CreatedAt   DATETIME2            NOT NULL,
        CONSTRAINT PK_SqlBus_Messages PRIMARY KEY CLUSTERED (Id)
    );

    CREATE INDEX IX_SqlBus_Messages_Topic_Partition_Id
        ON SqlBus_Messages (TopicName, PartitionId, Id ASC);

    CREATE INDEX IX_SqlBus_Messages_Topic_Key
        ON SqlBus_Messages (TopicName, [Key])
        WHERE [Key] IS NOT NULL;
END;

IF OBJECT_ID(N'SqlBus_ConsumerOffsets', N'U') IS NULL
CREATE TABLE SqlBus_ConsumerOffsets (
    ConsumerGroup NVARCHAR(256) NOT NULL,
    TopicName     NVARCHAR(256) NOT NULL,
    PartitionId   INT           NOT NULL,
    Position      BIGINT        NOT NULL CONSTRAINT DF_SqlBus_ConsumerOffsets_Position DEFAULT 0,
    UpdatedAt     DATETIME2     NOT NULL,
    CONSTRAINT PK_SqlBus_ConsumerOffsets
        PRIMARY KEY CLUSTERED (ConsumerGroup, TopicName, PartitionId)
);

IF OBJECT_ID(N'SqlBus_ConsumerHeartbeats', N'U') IS NULL
CREATE TABLE SqlBus_ConsumerHeartbeats (
    ConsumerGroup  NVARCHAR(256) NOT NULL,
    TopicName      NVARCHAR(256) NOT NULL,
    InstanceId     NVARCHAR(256) NOT NULL,
    PartitionsList NVARCHAR(MAX) NOT NULL,
    LastHeartbeat  DATETIME2     NOT NULL,
    CONSTRAINT PK_SqlBus_ConsumerHeartbeats
        PRIMARY KEY CLUSTERED (ConsumerGroup, TopicName, InstanceId)
);
";

        public static async Task EnsureSchemaAsync(string connectionString, CancellationToken cancellationToken = default)
        {
            using var conn = new SqlConnection(connectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            using var cmd = new SqlCommand(CreateSchemaSql, conn);
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
