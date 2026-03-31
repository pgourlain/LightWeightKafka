using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using SqlBus.Core.Abstractions;
using SqlBus.Core.Models;

namespace SqlBus.Core
{
    /// <summary>
    /// Base consumer class that implements cooperative partition rebalancing across instances.
    /// Maintains a background reader that pre-buffers messages into a bounded Channel.
    /// Heartbeat (every 5s) updates the consumer heartbeat store; stale instances (>15s) trigger rebalance.
    /// Subclasses provide the storage-specific implementations of polling, committing, and heartbeating.
    /// </summary>
    public abstract class MessageConsumerBase<TKey, TValue> : IMessageConsumer<TKey, TValue>
    {
        private const int HeartbeatIntervalMs = 5_000;
        protected const int HeartbeatTimeoutSeconds = 15;
        private const int BufferCapacity = 100;
        /// <summary>Maximum messages fetched per partition per poll call. Implementations should honour this in their query (e.g. SELECT TOP <see cref="PollBatchSize"/>).</summary>
        protected const int PollBatchSize = 50;

        protected readonly string InstanceId = Guid.NewGuid().ToString("N");
        protected readonly string ConsumerGroup;
        protected readonly ILogger _logger;
        protected readonly bool _debugEnabled;

        private readonly Channel<ConsumeResult<TKey, TValue>> _buffer;
        private readonly HashSet<string> _subscribedTopics = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        // topic → set of owned partition IDs
        private readonly Dictionary<string, HashSet<int>> _ownedPartitions = new Dictionary<string, HashSet<int>>(StringComparer.OrdinalIgnoreCase);

        // Per (topic, partition) last-read position (ahead of committed position).
        // ConcurrentDictionary removes the explicit lock on the reader-loop hot path.
        private readonly ConcurrentDictionary<string, long> _positions = new ConcurrentDictionary<string, long>(StringComparer.OrdinalIgnoreCase);

        // Pre-allocated list reused every ReaderLoopAsync iteration to avoid per-iteration heap allocation.
        private readonly List<(string topic, int partition)> _pollPairs = new List<(string, int)>(32);

        // topic → set of instanceIds seen on last heartbeat tick; used to detect join/leave events.
        private readonly ConcurrentDictionary<string, HashSet<string>> _lastKnownInstances
            = new ConcurrentDictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);

        private CancellationTokenSource? _readerCts;
        private Task? _readerTask;
        private Timer? _heartbeatTimer;
        private bool _disposed;
        // 0 = idle, 1 = running. Prevents overlapping heartbeat invocations when one takes longer than the interval.
        private int _heartbeatRunning;
        private bool disposedValue;

        protected MessageConsumerBase(string consumerGroup, ILogger logger)
        {
            ConsumerGroup = consumerGroup;
            _logger = logger;
            _debugEnabled = _logger.IsEnabled(LogLevel.Debug);
            _buffer = Channel.CreateBounded<ConsumeResult<TKey, TValue>>(new BoundedChannelOptions(BufferCapacity) {
                FullMode = BoundedChannelFullMode.Wait,
                SingleWriter = true,
                SingleReader = false
            });
        }

        public void Subscribe(string topicName)
        {
            lock (_subscribedTopics)
                _subscribedTopics.Add(topicName);

            _logger.LogInformation("Consumer {InstanceId} subscribed to {Topic} in group {ConsumerGroup}",
                InstanceId, topicName, ConsumerGroup);

            EnsureReaderRunning();
            EnsureHeartbeatRunning();
        }

        public void UnSubscribe(string topicName)
        {
            lock (_subscribedTopics)
                _subscribedTopics.Remove(topicName);

            lock (_ownedPartitions)
                _ownedPartitions.Remove(topicName);

            _logger.LogInformation("Consumer {InstanceId} unsubscribed from {Topic} in group {ConsumerGroup}",
                InstanceId, topicName, ConsumerGroup);

            _ = DeleteHeartbeatAsync(topicName, CancellationToken.None);
        }

        public async Task<ConsumeResult<TKey, TValue>?> ConsumeAsync(CancellationToken cancellationToken = default)
        {
            var result = await _buffer.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }

        public async Task<ConsumeResult<TKey, TValue>?> ConsumeAsync(int timeoutMs, CancellationToken cancellationToken = default)
        {
            // Avoid CreateLinkedTokenSource when there is no external cancellable token —
            // saves one CancellationTokenRegistration allocation per call.
            using var cts = cancellationToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
                : new CancellationTokenSource();
            cts.CancelAfter(timeoutMs);
            try
            {
                return await _buffer.Reader.ReadAsync(cts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                // Timeout elapsed — no message arrived within timeoutMs.
                return null;
            }
        }
        public abstract Task CommitAsync(ConsumeResult<TKey, TValue> cr, CancellationToken cancellationToken = default);

        public abstract Task CommitAsync(string topicName, int partitionId, long offset,
            CancellationToken cancellationToken = default);

        public async ValueTask DisposeAsync()
        {
            if (_disposed) return;
            _disposed = true;

            _logger.LogInformation("Consumer {InstanceId} in group {ConsumerGroup} disposing — releasing partitions",
                InstanceId, ConsumerGroup);

            _heartbeatTimer?.Dispose();

            if (_readerCts != null)
            {
                _readerCts.Cancel();
                if (_readerTask != null)
                {
                    try { await _readerTask.ConfigureAwait(false); }
                    catch (OperationCanceledException) { }
                    catch (Exception ex) { _logger.LogError(ex, "Error stopping reader task."); }
                }
                _readerCts.Dispose();
            }

            string[] topics;
            lock (_subscribedTopics)
            {
                topics = new string[_subscribedTopics.Count];
                _subscribedTopics.CopyTo(topics);
            }

            foreach (var topic in topics)
                await DeleteHeartbeatAsync(topic, CancellationToken.None).ConfigureAwait(false);

            _buffer.Writer.TryComplete();
        }

        // ── Abstract storage operations ──────────────────────────────────────────

        /// <summary>
        /// Fetches up to <paramref name="maxCount"/> messages after <paramref name="position"/> from the given partition.
        /// Return an empty collection (not null) when there are no new messages.
        /// Implementations should use a single batched query (e.g. <c>SELECT TOP @maxCount …</c>) rather than
        /// issuing one round-trip per message.
        /// </summary>
        protected abstract Task<IReadOnlyList<ConsumeResult<TKey, TValue>>> PollBatchAsync(
            string topicName, int partitionId, long position, int maxCount, CancellationToken cancellationToken);

        /// <summary>Returns the total number of partitions for the given topic (creates the topic if needed).</summary>
        protected abstract Task<int> GetPartitionCountAsync(string topicName, CancellationToken cancellationToken);

        /// <summary>Upserts the heartbeat row and advertises the currently owned partitions.</summary>
        protected abstract Task UpsertHeartbeatAsync(string topicName, IReadOnlyList<int> ownedPartitions,
            CancellationToken cancellationToken);

        /// <summary>Returns all live instances (instanceId → partition list) for the consumer group + topic.</summary>
        protected abstract Task<Dictionary<string, List<int>>> GetLiveInstancesAsync(
            string topicName, CancellationToken cancellationToken);

        /// <summary>Removes the heartbeat row for this instance and topic.</summary>
        protected abstract Task DeleteHeartbeatAsync(string topicName, CancellationToken cancellationToken);

        /// <summary>
        /// Returns the last committed offset for the given partition, or 0 if none exists.
        /// Called once per partition when a consumer restarts, to resume from the correct position.
        /// </summary>
        protected abstract Task<long> GetCommittedOffsetAsync(string topicName, int partitionId, CancellationToken cancellationToken);

        // ── Internals ────────────────────────────────────────────────────────────

        private void EnsureReaderRunning()
        {
            if (_readerTask != null && !_readerTask.IsCompleted) return;
            _readerCts?.Cancel();
            _readerCts?.Dispose();
            _readerCts = new CancellationTokenSource();
            _readerTask = Task.Run(() => ReaderLoopAsync(_readerCts.Token));
        }

        private void EnsureHeartbeatRunning()
        {
            if (_heartbeatTimer != null) return;
            if (_debugEnabled)
            {
                _logger.LogDebug("Starting Heartbeat loop for {InstanceId} in group {ConsumerGroup}", InstanceId, ConsumerGroup);
            }
            _heartbeatTimer = new Timer(
                _ => {
                    // Guard: skip this tick if the previous invocation is still running.
                    if (Interlocked.CompareExchange(ref _heartbeatRunning, 1, 0) != 0) return;
                    _ = SendHeartbeatsAsync(CancellationToken.None)
                            .ContinueWith(_ => Interlocked.Exchange(ref _heartbeatRunning, 0),
                                          TaskContinuationOptions.ExecuteSynchronously);
                },
                null,
                TimeSpan.Zero,
                TimeSpan.FromMilliseconds(HeartbeatIntervalMs));
        }

        private async Task ReaderLoopAsync(CancellationToken ct)
        {
            if (_debugEnabled)
            {
                _logger.LogDebug("Starting ReaderLoop for {InstanceId} in group {ConsumerGroup}", InstanceId, ConsumerGroup);
            }
            int idleDelayMs = 500;
            while (!ct.IsCancellationRequested)
            {
                bool anyRead = false;

                // Reuse the pre-allocated list to avoid a heap allocation on every iteration.
                lock (_ownedPartitions)
                {
                    _pollPairs.Clear();
                    foreach (var kv in _ownedPartitions)
                        foreach (var p in kv.Value)
                            _pollPairs.Add((kv.Key, p));
                }

                foreach (var (topic, partition) in _pollPairs)
                {
                    if (ct.IsCancellationRequested) break;
                    long position = GetPosition(topic, partition);
                    // -1 means the position has not been loaded from storage yet (first poll after start/rebalance).
                    if (position < 0)
                    {
                        position = await GetCommittedOffsetAsync(topic, partition, ct).ConfigureAwait(false);
                        SetPosition(topic, partition, position);
                        if (_debugEnabled)
                        {
                            _logger.LogDebug("Loaded committed offset {Offset} for {Topic}/{Partition} in group {ConsumerGroup}/{InstanceId}",
                                position, topic, partition, ConsumerGroup, InstanceId);
                        }
                    }
                    var batch = await PollBatchAsync(topic, partition, position, PollBatchSize, ct).ConfigureAwait(false);
                    if (_debugEnabled && batch.Count > 0)
                        _logger.LogDebug("Polled {Count} message(s) from {Topic}/{Partition} (position {Position}) in group {ConsumerGroup}/{InstanceId}",
                            batch.Count, topic, partition, position, ConsumerGroup, InstanceId);
                    foreach (var result in batch)
                    {
                        SetPosition(topic, partition, result.Offset);
                        //it's bounded, so this will wait if the buffer is full, which provides backpressure to avoid reading too far ahead of what the consumer is processing.
                        await _buffer.Writer.WriteAsync(result, ct).ConfigureAwait(false);
                        anyRead = true;
                    }
                }

                if (!anyRead)
                {
                    try { await Task.Delay(idleDelayMs, ct).ConfigureAwait(false); }
                    catch (OperationCanceledException) { break; }
                    //if no messages were read, increase the delay before the next poll to avoid busy-looping when idle. Reset to 500ms when messages are read.
                    int newDelay = Math.Min(idleDelayMs + 500, 2_000);
                    if (_debugEnabled && newDelay != idleDelayMs)
                        _logger.LogDebug("No messages on any partition — backing off {DelayMs}ms", newDelay);
                    idleDelayMs = newDelay;
                }
                else
                {
                    idleDelayMs = 500;
                }
            }
        }

        private async Task SendHeartbeatsAsync(CancellationToken cancellationToken)
        {
            string[] topics;
            lock (_subscribedTopics)
            {
                topics = new string[_subscribedTopics.Count];
                _subscribedTopics.CopyTo(topics);
            }

            foreach (var topic in topics)
            {
                try
                {
                    await CheckAndRebalanceAsync(topic, cancellationToken).ConfigureAwait(false);

                    List<int> ownedList;
                    lock (_ownedPartitions)
                    {
                        ownedList = _ownedPartitions.TryGetValue(topic, out var set)
                            ? set.OrderBy(p => p).ToList()
                            : new List<int>();
                    }
                    await UpsertHeartbeatAsync(topic, ownedList, cancellationToken).ConfigureAwait(false);
                    if (_debugEnabled)
                    {
                        _logger.LogDebug("Heartbeat sent for {Topic} in group {ConsumerGroup}/{InstanceId} with partitions [{Partitions}]",
                            topic, ConsumerGroup, InstanceId, string.Join(",", ownedList));
                    }
                }
                catch (Exception ex) when (!(ex is OperationCanceledException))
                {
                    _logger.LogError(ex, "Error sending heartbeat for {Topic}", topic);
                }
            }
        }

        private async Task CheckAndRebalanceAsync(string topicName, CancellationToken cancellationToken)
        {
            var allInstances = await GetLiveInstancesAsync(topicName, cancellationToken).ConfigureAwait(false);

            if (!allInstances.ContainsKey(InstanceId))
                allInstances[InstanceId] = new List<int>();

            // Detect join/leave events by diffing against the last known instance set.
            var currentIds = new HashSet<string>(allInstances.Keys, StringComparer.Ordinal);
            var previousIds = _lastKnownInstances.GetOrAdd(topicName, _ => new HashSet<string>(StringComparer.Ordinal));
            lock (previousIds)
            {
                foreach (var id in currentIds)
                {
                    if (!previousIds.Contains(id))
                        _logger.LogInformation(
                            "Instance {NewInstanceId} joined group {ConsumerGroup}/{Topic}. Group now has {Count} member(s): [{Members}]",
                            id, ConsumerGroup, topicName, currentIds.Count, string.Join(",", currentIds.OrderBy(x => x)));
                }
                foreach (var id in previousIds)
                {
                    if (!currentIds.Contains(id))
                        _logger.LogInformation(
                            "Instance {GoneInstanceId} left/timed out from group {ConsumerGroup}/{Topic}",
                            id, ConsumerGroup, topicName);
                }
                previousIds.Clear();
                foreach (var id in currentIds) previousIds.Add(id);
            }

            int totalPartitions = await GetPartitionCountAsync(topicName, cancellationToken).ConfigureAwait(false);

            var sortedInstances = allInstances.Keys.OrderBy(id => id).ToList();
            int instanceIndex = sortedInstances.IndexOf(InstanceId);
            if (instanceIndex < 0) return;

            var myPartitions = new HashSet<int>();
            for (int p = 0; p < totalPartitions; p++)
            {
                if (p % sortedInstances.Count == instanceIndex)
                    myPartitions.Add(p);
            }

            lock (_ownedPartitions)
            {
                if (!_ownedPartitions.TryGetValue(topicName, out var current) ||
                    !current.SetEquals(myPartitions))
                {
                    var gained = string.Join(",", myPartitions.Where(p => current == null || !current.Contains(p)).OrderBy(x => x));
                    var lost = string.Join(",", (current ?? new HashSet<int>()).Where(p => !myPartitions.Contains(p)).OrderBy(x => x));

                    // Invalidate in-memory positions for newly acquired partitions so they
                    // are reloaded from storage (avoids replaying or skipping messages after rebalance).
                    foreach (var p in myPartitions)
                    {
                        if (current == null || !current.Contains(p))
                            _positions.TryRemove(PositionKey(topicName, p), out _);
                    }
                    _ownedPartitions[topicName] = myPartitions;
                    _logger.LogInformation(
                        "Rebalanced {ConsumerGroup}/{Topic} on {InstanceId}: +[{Gained}] -[{Lost}] → owning [{Partitions}]",
                        ConsumerGroup, topicName, InstanceId, gained, lost,
                        string.Join(",", myPartitions.OrderBy(x => x)));

                    // Print a full group assignment snapshot so every consumer can see who owns what.
                    var groupSnapshot = string.Join(" | ", sortedInstances.Select(id => {
                        IEnumerable<int> parts = id == InstanceId
                            ? myPartitions.OrderBy(p => p)
                            : (allInstances.TryGetValue(id, out var known) ? (IEnumerable<int>)known.OrderBy(p => p) : Enumerable.Empty<int>());
                        return $"{id.Substring(0, 8)}→[{string.Join(",", parts)}]";
                    }));
                    _logger.LogInformation(
                        "Group assignment {ConsumerGroup}/{Topic} ({MemberCount} member(s)): {GroupSnapshot}",
                        ConsumerGroup, topicName, sortedInstances.Count, groupSnapshot);
                }
            }
        }

        private long GetPosition(string topicName, int partitionId)
            => _positions.TryGetValue(PositionKey(topicName, partitionId), out var pos) ? pos : -1L;

        private void SetPosition(string topicName, int partitionId, long offset)
            => _positions[PositionKey(topicName, partitionId)] = offset;

        private static string PositionKey(string topicName, int partitionId)
            => topicName + "\0" + partitionId;

        protected virtual void Dispose(bool disposing)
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
        // ~MessageConsumerBase()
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
