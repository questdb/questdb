/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.cairo;

import io.questdb.BuildInformation;
import io.questdb.ConfigPropertyKey;
import io.questdb.ConfigPropertyValue;
import io.questdb.FactoryProvider;
import io.questdb.Metrics;
import io.questdb.TelemetryConfiguration;
import io.questdb.VolumeDefinitions;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.qwp.codec.DefaultQwpServerInfoProvider;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.text.TextConfiguration;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.mp.continuation.DelayedFireable;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.FilesFacade;
import io.questdb.std.IOURingFacade;
import io.questdb.std.IOURingFacadeImpl;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Rnd;
import io.questdb.std.RostiAllocFacade;
import io.questdb.std.RostiAllocFacadeImpl;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.millitime.MillisecondClockImpl;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.std.str.CharSink;
import io.questdb.tasks.ColumnPurgeTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.ObjIntConsumer;

public interface CairoConfiguration {

    int O_ASYNC = 0x40;
    int O_DIRECT = 0x4000;
    int O_NONE = 0;
    int O_SYNC = 0x80;
    ThreadLocal<Rnd> RANDOM = new ThreadLocal<>();

    boolean attachPartitionCopy();

    /**
     * Flag to enable or disable symbol capacity auto-scaling. Auto-scaling means resizing
     * symbol table data structures as the number of symbols in the table grows. Optimal sizing of
     * these data structures ensures optimal ingres performance.
     * <p>
     * By default, the auto-scaling is enabled. This is optimal. You may want to disable auto-scaling in case
     * something goes wrong.
     *
     * @return true - auto-scaling is enabled and false - otherwise.
     */
    boolean autoScaleSymbolCapacity();

    /**
     * No-zero positive value. It is used as percentage of symbol counts in
     * the symbol table relative to the table capacity, after which table is resized. For example 0.8 would indicate
     * that as soon as symbol count goes over 80% of the capacity, the symbol table is resized.
     *
     * @return resize threshold
     */
    double autoScaleSymbolCapacityThreshold();

    boolean cairoResourcePoolTracingEnabled();

    default boolean disableColumnPurgeJob() {
        return false;
    }

    boolean enableTestFactories();

    /**
     * Exports subset of configuration parameters into a sink. Configuration
     * parameters are exported in JSON format.
     *
     * @return true if anything was exported
     */
    default boolean exportConfiguration(CharSink<?> sink) {
        return false;
    }

    default boolean freeLeakedReaders() {
        return true;
    }

    /**
     * All effective configuration values are seen by the server instance.
     *
     * @return key value pairs of the configuration
     */
    default @Nullable ObjObjHashMap<ConfigPropertyKey, ConfigPropertyValue> getAllPairs() {
        return null;
    }

    boolean getAllowTableRegistrySharedWrite();

    // the '+' is used to prevent overlap with table names
    @NotNull
    default String getArchivedCrashFilePrefix() {
        return "crash+";
    }

    boolean getAsyncMunmapEnabled();

    @NotNull
    String getAttachPartitionSuffix();

    int getBinaryEncodingMaxLength();

    int getBindVariablePoolSize();

    @NotNull
    BuildInformation getBuildInformation();

    default boolean getBypassWalFdCache() {
        // If wal fd re-usage is not allowed it means fd cache should not be used for wal and sequencer files.
        // This typically means that those files be renamed/replaced outside QuestDB java code.
        return getWalMaxSegmentFileDescriptorsCache() < 1;
    }

    boolean getCairoSqlLegacyOperatorPrecedence();

    @NotNull
    default CheckpointListener getCheckpointListener() {
        return DefaultCheckpointListener.INSTANCE;
    }

    /**
     * Enable/disable full rebuild of bitmap indexes for symbol columns in partitions
     */
    boolean getCheckpointRecoveryRebuildColumnIndexes();

    /**
     * Maximum thread pool size for checkpoint recovery operations.
     * The actual size is determined by clamping the available processor count between min and max.
     */
    int getCheckpointRecoveryThreadpoolMax();

    /**
     * Minimum thread pool size for checkpoint recovery operations.
     * The actual size is determined by clamping the available processor count between min and max.
     */
    int getCheckpointRecoveryThreadpoolMin();

    @NotNull
    CharSequence getCheckpointRoot(); // same as root/../.checkpoint

    @NotNull
    SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration();

    /**
     * Maximum size for a generated alias, the column will be truncated if it's longer than that. Note
     * that this flag only works if isColumnAliasExpressionEnabled is enabled.
     *
     * @return the maximum size of a generated alias.
     */
    int getColumnAliasGeneratedMaxSize();

    int getColumnIndexerQueueCapacity();

    int getColumnPurgeQueueCapacity();

    long getColumnPurgeRetryDelay();

    long getColumnPurgeRetryDelayLimit();

    double getColumnPurgeRetryDelayMultiplier();

    int getColumnPurgeTaskPoolCapacity();

    /**
     * Receives the task and the offset in {@link ColumnPurgeTask#getUpdatedColumnInfo()} of each entry
     * whose files the column purge job leaves in place because DROP PARTITION, ATTACH, DETACH or
     * TRUNCATE changed the truncate version of the table after the purge was queued. The purge log
     * marks such an entry completed, as it marks a purged one, so tests read the refusals here.
     *
     * @return the listener, or null when nothing listens
     */
    @Nullable
    default ObjIntConsumer<ColumnPurgeTask> getColumnPurgeTruncateRefusalListener() {
        return null;
    }

    long getCommitLatency();

    int getCommitMode();

    /**
     * Minimum interval, in milliseconds, between durable epochs of one table under {@link CommitMode#ADAPTIVE}.
     * {@code 0} advances the epoch on every apply batch; a negative value disables adaptive epochs, including
     * the {@link #getAdaptiveEpochMaxRows()} cap, which is a deliberate opt-out: the WAL is then never purged
     * and recovery replays all of it.
     * <p>This default (1000 ms) serves embedded configurations and tests; the server default is 60000 ms since
     * {@link #getAdaptiveEpochMaxRows()} already bounds the backlog under load.
     *
     * @return the minimum per-table durable-epoch interval in milliseconds; negative disables epochs
     */
    default long getAdaptiveEpochIntervalMs() {
        return 1000;
    }

    /**
     * The maximum rows applied to a table since its last durable epoch before the apply worker advances the
     * epoch, independent of {@link #getAdaptiveEpochIntervalMs()}. Bounds post-epoch WAL retention and
     * post-crash recovery-replay lag so the interval can stay long. {@code <= 0} disables the cap.
     *
     * @return the per-table un-epoched applied-row cap; {@code <= 0} disables it
     */
    default long getAdaptiveEpochMaxRows() {
        return 5_000_000;
    }

    /**
     * The adaptive group-commit window in microseconds ({@code cairo.adaptive.commit.group.window}). Under
     * {@link CommitMode#ADAPTIVE}, {@code commit0} makes the writer's own segment files durable, then returns
     * once the shared sequencer record is in the page cache; the sequencer fdatasync is batched across the
     * commits within the window. {@code localDurableSeqTxn}, the durable-ack frontier, advances only when
     * that fdatasync completes, so a crash loses only commits whose batch fdatasync had not completed.
     * <p>{@code 0} fdatasyncs each commit before {@code commit0} returns, at {@code sync} latency; a negative
     * value counts as {@code 0}. Other modes ignore the setting; the mat-view refresh WAL always fdatasyncs.
     *
     * @return the group-commit window in microseconds; {@code 0} commits synchronously
     */
    default long getAdaptiveCommitGroupWindowUs() {
        return 50_000;
    }

    /**
     * Whether startup recovery ({@link RecoveryCoordinator}) restores each WAL table that has a save point
     * from it, before WAL apply replays the transactions after it. When {@code false}, startup refuses a
     * table that has a save point rather than expose applied state that may be torn; no effect otherwise.
     * Not a server property: only tests turn it off, to drive the refusal path.
     *
     * @return {@code true} to run the adaptive epoch roll-forward on startup
     */
    default boolean isAdaptiveRecoveryRollForwardEnabled() {
        return true;
    }

    /**
     * Whether a clean {@link io.questdb.cairo.TableWriter} close flushes a final durable epoch over any
     * committed tail the last epoch does not cover (ADAPTIVE only). When {@code true} (default), a graceful
     * close advances the durable epoch to the committed frontier, leaving nothing to roll forward; when
     * {@code false}, the tail is left for the next boot's idempotent WAL replay. No effect otherwise.
     *
     * @return {@code true} to flush a durable epoch on a clean writer close
     */
    default boolean isAdaptiveEpochFlushOnClose() {
        return true;
    }

    int getCompileViewModelPoolCapacity();

    @NotNull
    CharSequence getConfRoot(); // same as root/../conf

    /**
     * Returns the forced copier type for testing, or COPIER_TYPE_DEFAULT for auto-selection.
     * See RecordToRowCopierUtils.COPIER_TYPE_* constants.
     */
    default int getCopierType() {
        return 0; // COPIER_TYPE_DEFAULT
    }

    @NotNull
    LongSupplier getCopyIDSupplier();

    int getCopyPoolCapacity();

    int getCountDistinctCapacity();

    double getCountDistinctLoadFactor();

    int getCreateAsSelectRetryCount();

    int getCreateTableColumnModelPoolCapacity();

    long getCreateTableModelBatchSize();

    long getDataAppendPageSize();

    long getDataIndexKeyAppendPageSize();

    long getDataIndexValueAppendPageSize();

    long getDatabaseIdHi();

    long getDatabaseIdLo();

    @NotNull
    CharSequence getDbDirectory(); // env['cairo.root'], defaults to db

    @Nullable
    String getDbLogName();

    @NotNull
    String getDbRoot(); // some folder with suffix env['cairo.root'] e.g. /.../db

    boolean getDebugWalApplyBlockFailureNoRetry();

    /**
     * Upper bound on how many WAL transactions {@code WalTxnDetails.calculateInsertTransactionBlock}
     * may fold into a single commit. Unlimited by default; a small value makes each transaction land
     * on its own, which is what a test needs when it wants a later transaction to merge INTO data an
     * earlier one already put on disk rather than be sorted alongside it into a partition the same
     * commit creates.
     */
    int getDebugWalApplyMaxTxnBlockSize();

    @NotNull
    DateLocale getDefaultDateLocale();

    int getDefaultSeqPartTxnCount();

    boolean getDefaultSymbolCacheFlag();

    int getDefaultSymbolCapacity();

    byte getDefaultSymbolIndexType();

    int getDetachedMkDirMode();

    default Map<String, String> getEnv() {
        return System.getenv();
    }

    int getExplainPoolCapacity();

    @NotNull
    FactoryProvider getFactoryProvider();

    boolean getFileDescriptorCacheEnabled();

    int getFileOperationRetryCount();

    @NotNull
    FilesFacade getFilesFacade();

    long getGroupByAllocatorDefaultChunkSize();

    long getGroupByAllocatorMaxChunkSize();

    int getGroupByBatchSize();

    int getGroupByMapCapacity();

    int getGroupByMergeShardQueueCapacity();

    long getGroupByParallelTopKThreshold();

    int getGroupByPoolCapacity();

    long getGroupByPresizeMaxCapacity();

    long getGroupByPresizeMaxHeapSize();

    int getGroupByShardingThreshold();

    int getGroupByTopKQueueCapacity();

    @NotNull
    default IOURingFacade getIOURingFacade() {
        return IOURingFacadeImpl.INSTANCE;
    }

    int getIdGenerateBatchStep();

    long getIdleCheckInterval();

    int getInactiveReaderMaxOpenPartitions();

    long getInactiveReaderTTL();

    long getInactiveViewWalWriterTTL();

    long getInactiveWalWriterTTL();

    long getInactiveWriterTTL();

    int getIndexValueBlockSize();

    long getInsertModelBatchSize();

    int getInsertModelPoolCapacity();

    /**
     * Installation root, i.e., the directory that usually contains the "conf", "db", etc. directories.
     */
    @NotNull
    String getInstallRoot();

    int getJsonUnnestMaxValueSize();

    int getLatestByQueueCapacity();

    @NotNull
    CharSequence getLegacyCheckpointRoot(); // same as root/../snapshot

    /**
     * Cadence, in live-view checkpoint seals, at which the refresh worker attempts
     * one physical compaction pass over the live view's checkpoint timeline.
     * Compaction repacks the still-live state pages of sparse data segments into a
     * fresh segment and redirects the roots onto it, so the drained segments retire
     * and the purge job reclaims their dead bytes. Zero (the default) disables it,
     * leaving superseded pages to be reclaimed only when their whole segment
     * becomes unreferenced.
     */
    long getLiveViewCheckpointCompactionInterval();

    /**
     * Wall-clock ceiling between consecutive head-checkpoint writes for a
     * live view. The refresh worker writes a fresh head once this duration
     * has elapsed since the prior write, even when
     * {@link #getLiveViewCheckpointRows()} has not been reached. Caps the
     * worst-case O3 / restart replay window for low-rate views.
     */
    long getLiveViewCheckpointMaxDurationMicros();

    /**
     * Cadence, in live-view checkpoint seals, at which the refresh worker sweeps
     * the view's checkpoint directory for segments no generation references any
     * more, unlinking them and staging their catalogue entries for the next seal
     * to remove. Without it a sweep runs only when a worker reconciles the
     * directory - once per process - so every segment a seal, a repair or a
     * compaction supersedes waits for a restart before its bytes come back. Zero
     * disables the cadence, leaving that reconciliation the only sweep.
     */
    long getLiveViewCheckpointPurgeInterval();

    /**
     * Price, in base rows, a keyed repair scan pays per index open; each per-key, per-frame seek is
     * charged this divided by {@code LiveViewCheckpointKeyedScanCost.INDEX_SEEKS_PER_INDEX_OPEN}. A
     * policy price rather than a measurement; see {@code LiveViewCheckpointKeyedScanCost}.
     */
    long getLiveViewCheckpointRepairKeyedScanIndexOpenRows();

    /**
     * Maximum checkpoint boundaries one out-of-order repair may re-version as a chain; past it the
     * repair truncates the ladder above its floor and seals a single fresh head. A value
     * {@code <= 0} disables the chain. A repair also stops keeping the chain, at the boundary
     * where it learns it, once the keys its boundaries image whole would pass the larger of the
     * base rows it reads and {@link #getLiveViewCheckpointRepairScanMaxKeys()}: an out-of-order
     * resume, and a head-miss repair that reaches the end of the base table, measured against the
     * rows its own replay reads.
     */
    int getLiveViewCheckpointRepairMaxChainedBoundaries();

    /**
     * Per-turn budget on the base rows one localized out-of-order repair may
     * replay. The repair's convergence boundary makes its work finite, but a
     * dense interval can still hold more rows than one refresh turn should
     * carry, so a replay that crosses this budget stops at the end of the
     * current timestamp group and continues in a later turn. It publishes
     * nothing while suspended: the replacement stays uncommitted in the
     * live-view writer the repair holds, and no generation names its staged
     * roots. The turn also ends on
     * {@link #getLiveViewRefreshTurnMaxDurationMicros()}, whichever comes
     * first. A value {@code <= 0} disables the row budget, leaving the
     * wall-clock one alone to bound the turn.
     */
    long getLiveViewCheckpointRepairReplayMaxRows();

    /**
     * Budget on the partition keys one localized out-of-order repair may plan
     * to re-emit. A timestamp-global replacement re-emits every key with a
     * qualifying row in the replacement interval, and the repair holds a
     * counter per such key while it discovers its bounds, so the key domain
     * sizes both the planning memory and, for an indexed predecessor search,
     * the number of index seeks. A discovery that crosses this budget reports
     * an explicit budget status and hands the repair back to the unlocalized
     * rebuild instead of planning a replacement of that width. A value
     * {@code <= 0} disables the budget. It is also the floor of what an
     * out-of-order resume's checkpoint chain, and an end-of-table head-miss
     * repair's, may image whole: a chain whose boundaries would image more keys
     * whole than the larger of this and the base rows its own replay reads
     * truncates instead, and {@code <= 0} lifts that floor.
     */
    long getLiveViewCheckpointRepairScanMaxKeys();

    /**
     * Budget on the base rows one localized out-of-order repair may read while
     * discovering its bounds. Counts rows pulled from the base table across
     * every scan of one discovery - forward convergence search, backward
     * predecessor walk, and per-key indexed seeks alike - including rows the
     * view's {@code WHERE} filter then discards, since those cost the same read.
     * A {@code ROWS N PRECEDING} dependency is discovered rather than derived,
     * and a sparse partition key can spread its {@code N} rows over an
     * arbitrary span, so this is the bound that keeps discovery from costing
     * the view's whole history. Crossing it reports an explicit budget status
     * and leaves the conservative bound in place rather than continuing the
     * scan. It also bounds the open-segment row timestamps the change-set walk
     * records; past it the open segment's key domain is incomplete and the
     * repair reads every row above its anchor. A value {@code <= 0} disables
     * the budget.
     */
    long getLiveViewCheckpointRepairScanMaxRows();

    /**
     * Row-count cadence trigger for head-checkpoint writes. The refresh
     * worker writes a fresh head once this many live-view rows have been
     * applied since the prior head. The natural sizing knob for high-rate
     * views: raising it spaces checkpoints further apart at the cost of a
     * larger O3 / restart replay window.
     */
    long getLiveViewCheckpointRows();

    int getLiveViewFlushRetryMax();

    long getLiveViewFlushRetryMaxDurationMicros();

    /**
     * Fast-path growth budget. When the published in-memory slot's footprint
     * already meets or exceeds this size, the refresh worker falls
     * back to a slow-path swap (which evicts rows older than {@code IN MEMORY}
     * and may shrink the slot) instead of appending in place. Acts as a
     * safety backstop against unbounded slot growth between slow-path edges.
     * Operators with an {@code IN MEMORY} window large enough to exceed the
     * default should raise this proportionally to keep the fast-path engaged.
     */
    long getLiveViewInMemoryBufferGrowthBytes();

    long getLiveViewInMemoryBufferInitialBytes();

    long getLiveViewInMemoryMaxMicros();

    /**
     * Minimum share of the anchor map, in percent, a frontier sweep must be able to reclaim before
     * {@code LiveViewWindow} fires one. {@code 0} leaves
     * {@link #getLiveViewPartitionCompactThreshold()} to decide alone.
     */
    int getLiveViewPartitionCompactStalePercent();

    /**
     * Minimum stale-partition count, and anchor map size, a frontier sweep needs before
     * {@code LiveViewWindow} fires one; it keeps the sweep off small maps.
     */
    int getLiveViewPartitionCompactThreshold();

    /**
     * @return the byte limit applied to one live view's refresh, measured as the PEAK of a
     * refresh cycle. {@code 0} means unlimited; only the global RSS limit applies.
     * <p>
     * The tracker is per-view and its lifetime matches the view's cached state, not one
     * refresh attempt, because the persistent part of that state - the anchor map plus each
     * anchored window function's partition map and ring buffers - outlives the cycle that
     * built it. Unlike a query or a materialized-view refresh, this state is what the limit
     * exists to bound: it is the only backstop for a view whose ANCHOR cannot drive frontier
     * compaction (a LONG/INT anchor, or any anchor not provably monotone with the base scan
     * order), since such a view retains every partition key it has ever seen.
     * <p>
     * The tracker also charges the transient per-cycle buffers of the view's compiled SELECT:
     * LiveViewRefreshSqlExecutionContext hands it to AbstractPageFrameRecordCursor, which binds
     * it into the frame memory pool and so into RowGroupBuffers. Parquet decode buffers are
     * therefore charged alongside the persistent state, and freed at cursor close, so the
     * accounting stays symmetric across cycles but the limit bounds the cycle's peak rather
     * than its residue. Size the limit to include those transients: a peak that crosses it
     * invalidates the view (LiveViewRefreshJob.handleRefreshFailure invalidates immediately on
     * a limit breach rather than spending the retry budget), and invalidation is durable and
     * sticky - recovery is an operator DROP + CREATE.
     * <p>
     * Two floors dominate that sizing. A view reading parquet partitions decodes a whole row
     * group at a time. And a view whose SELECT binds a ring buffer - any RANGE frame, or a
     * {@code PARTITION BY} ROWS / lag() / lead() ring - charges a whole
     * {@link #getSqlWindowStorePageSize()} (1 MiB by default) on its first allocation (its
     * first partition, where the frame is partitioned), however small the frame: the ring is
     * created at page granularity. A NON-partitioned ROWS or
     * lag()/lead() ring is fixed by the query text and stays on global accounting, so it
     * imposes no floor here (see {@code WindowFunction.setMemoryTracker}).
     */
    long getLiveViewRefreshMemoryLimitBytes();

    int getLiveViewRefreshTurnMaxCommits();

    long getLiveViewRefreshTurnMaxDurationMicros();

    /**
     * Worker count of the dedicated live-view refresh pool
     * ({@code live.view.refresh.worker.count}). A positive value is what makes
     * {@code ServerMain} start {@code LiveViewRefreshJob}s at all, so it is also the
     * signal {@link #isLiveViewRefreshEnabled()} reads. Lives on the cairo
     * configuration rather than only on the pool configuration because the engine and
     * {@code WalPurgeJob} have to answer "will anything ever refresh a live view?"
     * without reaching into the server configuration.
     */
    int getLiveViewRefreshWorkerCount();

    boolean getLogLevelVerbose();

    boolean getLogSqlQueryProgressExe();

    DateFormat getLogTimestampFormat();

    String getLogTimestampTimezone();

    DateLocale getLogTimestampTimezoneLocale();

    TimeZoneRules getLogTimestampTimezoneRules();

    long getMatViewInsertAsSelectBatchSize();

    int getMatViewMaxRefreshIntervals();

    int getMatViewMaxRefreshRetries();

    long getMatViewMaxRefreshStepUs();

    int getMatViewRefreshBusyRetryLimit();

    long getMatViewRefreshBusyRetryTimeout();

    long getMatViewRefreshIntervalsUpdatePeriod();

    int getMatViewRefreshMaxClusters();

    /**
     * @return the per-event byte limit applied to one materialized view refresh
     * attempt. {@code 0} means unlimited; only the global RSS limit applies.
     */
    long getMatViewRefreshMemoryLimitBytes();

    /**
     * The number of materialized view partitions, across all views, for which the EXPIRE ROWS cleanup job
     * remembers that the partition is unchanged and holds no expired row, so that its next run skips the
     * partition instead of counting its rows again.
     * <p>
     * The job remembers partitions for a policy that decides each row from that row's own data. The
     * exception is a policy that is a single comparison putting the designated timestamp below a
     * TIMESTAMP-typed constant ({@code ts < T}, {@code ts <= T}, {@code T > ts}, {@code T >= ts}); the job
     * decides those partitions from their bounds instead. A string or numeric threshold such as
     * {@code ts < '2024-01-03'} binds as STRING or LONG, so it uses the cache.
     * <p>
     * Once the job remembers this many partitions, it keeps those and adds no more, so each run counts the
     * rows of every other unchanged partition again. The job keeps this information in memory only, so its
     * first run after a restart counts the rows of every partition once. Set 0 to make every run count every
     * partition.
     */
    int getMatViewRowExpiryCleanupMaxCachedPartitions();

    /**
     * The fraction of a materialized view partition's rows that must be expired before the EXPIRE ROWS
     * cleanup job compacts that partition. To compact a partition, the job rewrites all of the rows that
     * are not expired.
     * <p>
     * This value doesn't apply to a fully expired partition because deleting it wholesale is a cheap
     * operation. It concerns a partition that's only partially expired, specifically when the expiration
     * policy is based on wall clock time, such as {@code ts < now() - 7d}. When the job checks this
     * partition, it will find more rows that are newly expired due to the passage of time. It will want
     * to copy all the surviving rows to a new partition file, and this will repeat on every cleanup run.
     * <p>
     * To prevent copying the partition data over and over, there's a threshold configured by this value:
     * what fraction of the partition must be expired to warrant the copying of still-live data.
     * A value of 0 makes the job compact a partition whenever any row expires. A value of 1 stops
     * all compaction, and the job then frees the disk only when it reclaims a full partition.
     * <p>
     * This value applies to clock-based policies only. A clock-free predicate, such as {@code v < 2.0},
     * decides each row from that row's own data, so the expired fraction of a partition changes only when
     * the partition's rows change. One compaction pass clears the partition, and the job leaves it alone
     * until a later refresh back-fills rows into it. The job therefore copies such a partition once per
     * back-fill rather than once per cleanup run, and copies nothing at all while nothing writes to the
     * view.
     */
    double getMatViewRowExpiryCleanupMinExpiredFraction();

    long getMatViewRowsPerQueryEstimate();

    int getMaxCrashFiles();

    int getMaxFileNameLength();

    int getMaxSqlRecompileAttempts();

    int getMaxSwapFileCount();

    int getMaxSymbolNotEqualsCount();

    int getMaxUncommittedRows();

    int getMetadataPoolCapacity();

    Metrics getMetrics();

    @NotNull
    default MicrosecondClock getMicrosecondClock() {
        return MicrosecondClockImpl.INSTANCE;
    }

    @NotNull
    default MillisecondClock getMillisecondClock() {
        return MillisecondClockImpl.INSTANCE;
    }

    long getMiscAppendPageSize();

    int getMkDirMode();

    default NanosecondClock getNanosecondClock() {
        return NanosecondClockImpl.INSTANCE;
    }

    int getO3CallbackQueueCapacity();

    int getO3ColumnMemorySize();

    int getO3CopyQueueCapacity();

    int getO3LagCalculationWindowsSize();

    default double getO3LagDecreaseFactor() {
        return 0.5;
    }

    default double getO3LagIncreaseFactor() {
        return 1.5;
    }

    /**
     * @deprecated Use {@link #getO3PartitionMaxSplits()}.
     */
    @Deprecated
    int getO3LastPartitionMaxSplits();

    /**
     * How many partitions a writer keeps merge-append frames open for across commits - see
     * {@link io.questdb.cairo.frm.file.CompositeFrameCache}. 0 disables the cache.
     */
    int getO3PartitionMergeAppendFrameCacheSize();

    /**
     * Default commit lag in microseconds for new tables. This value
     * can be overridden with 'create table' statement.
     *
     * @return upper bound of "commit lag" in micros
     */
    long getO3MaxLag();

    int getO3MemMaxPages();

    /**
     * Split cap for a logical partition behind the last one of a non-WAL table, applied by the commit. The
     * compaction sweep does not serve non-WAL tables. WAL tables use {@link #getO3PartitionMaxSplits()} for
     * every logical partition and leave folding older days to the sweep.
     */
    int getO3MidPartitionMaxSplits();

    long getO3PartitionClusterBinWidth();

    int getO3PartitionClusterMaxBins();

    default int getO3PartitionMaxSplits() {
        return getO3LastPartitionMaxSplits();
    }

    long getO3MinLag();

    int getO3PartitionPreSplitMaxCuts();

    int getO3OpenColumnQueueCapacity();

    int getO3PartitionPreSplitMinPieceMultiple();

    int getO3PartitionQueueCapacity();

    int getO3PurgeDiscoveryQueueCapacity();

    // the '+' is used to prevent overlap with table names
    @NotNull
    default String getOGCrashFilePrefix() {
        return "hs_err_pid+";
    }

    int getPageFrameReduceColumnListCapacity();

    int getPageFrameReduceQueueCapacity();

    int getPageFrameReduceRowIdListCapacity();

    int getPageFrameReduceShardCount();

    int getParallelIndexThreshold();

    long getParquetExportBatchSize();

    double getParquetExportBloomFilterFpp();

    int getParquetExportCompressionCodec();

    int getParquetExportCompressionLevel();

    int getParquetExportCopyReportFrequencyLines();

    int getParquetExportDataPageSize();

    int getParquetExportRowGroupSize();

    CharSequence getParquetExportTableNamePrefix();

    int getParquetExportVersion();

    long getPartitionCompactionAvgRowsPieceLim();

    long getPartitionCompactionCheckInterval();

    long getPartitionCompactionDeadMinSize();

    double getPartitionCompactionDeadRowsRatio();

    long getPartitionCompactionDeclineBackoffMax();

    long getPartitionCompactionDeclineBackoffMin();

    int getPartitionCompactionDeclineBackoffMultiplier();

    int getPartitionCompactionHotCommits();

    long getPartitionCompactionIdleTimeout();

    long getPartitionCompactionIoBudget();

    int getPartitionCompactionIoCostMultiplier();

    int getPartitionCompactionMoveTailDeadRowsPercent();

    int getPartitionCompactionMoveTailPieceThreshold();

    int getPartitionCompactionMoveTailPrefixMultiple();

    int getPartitionCompactionPieceThreshold();

    /**
     * How long every folder of a logical partition - the main directory and all its MOVE-TAIL splits - has to
     * have been idle before the background sweep merges the whole logical partition into a single folder. Always
     * at or below {@link #getPartitionCompactionIdleTimeout()}, which is the threshold for compacting one
     * composite folder on its own.
     */
    long getPartitionCompactionSquashIdleTimeout();

    int getPartitionCompactionSquashTargetSizeMultiple();

    long getPartitionCompactionSwapTimeout();

    int getPartitionCompactionTableDeadStopPercent();

    int getPartitionCompactionTableDeadStopTriggerPercent();

    long getPartitionCompactionTableDeadThreshold();

    int getPartitionCompactionTableDeadThresholdPercent();

    long getPartitionCompactionTableDeadTrigger();

    default double getPartitionCompactionTablePressureDeadRatio() {
        return 0.5;
    }

    long getPartitionCompactionTimeBudgetMs();

    double getPartitionEncoderParquetBloomFilterFpp();

    int getPartitionEncoderParquetCompressionCodec();

    int getPartitionEncoderParquetCompressionLevel();

    int getPartitionEncoderParquetDataPageSize();

    double getPartitionEncoderParquetMinCompressionRatio();

    long getPartitionEncoderParquetO3RewriteUnusedMaxBytes();

    double getPartitionEncoderParquetO3RewriteUnusedRatio();

    int getPartitionEncoderParquetRowGroupSize();

    int getPartitionEncoderParquetVersion();

    long getPartitionO3SplitMinSize();

    int getPartitionPurgeListCapacity();

    int getPivotColumnPoolCapacity();

    int getPoolSegmentSize();

    /**
     * Threshold at which the adaptive posting-index row-id encoder forces
     * DELTA instead of running the size-only EF-vs-DELTA race. When a key has
     * {@code >= getPostingIndexAdaptiveDeltaAtOrAbove()} row IDs the writer
     * skips EF and emits DELTA directly. Default 2000.
     * <p>
     * The size-only adaptive pick is essentially a coin-flip at large counts
     * because both encodings produce similar byte sizes, but DELTA reads
     * markedly faster (per-block unpack, cache-line-friendly) than EF for
     * dense keys that span a long high-bits bitmap. For Zipfian-skewed
     * workloads with hot keys at 100k+ row IDs the threshold lifts point /
     * scan / range queries by 15-60% with no measurable regression on
     * uniform-distribution scenarios where keys stay below the threshold.
     * <p>
     * Set to {@link Integer#MAX_VALUE} to restore pure size comparison.
     */
    default int getPostingIndexAdaptiveDeltaAtOrAbove() {
        return 2000;
    }

    default double getPostingIndexAlignedBitWidthThreshold() {
        return 0.0;
    }

    /**
     * The symbol ID below which the POSTING index writer indexes a batch by ID. Tests lower it, through
     * debug.cairo.posting.index.direct.key.floor, so that small symbol tables take compact slots.
     */
    default int getPostingIndexDirectKeyFloor() {
        return PostingIndexWriter.DIRECT_KEY_FLOOR;
    }

    default byte getPostingIndexRowIdEncoding() {
        return PostingIndexUtils.ENCODING_ADAPTIVE;
    }

    /**
     * Maximum bytes the posting index writer's per-key spill buffers may hold
     * before it triggers a mid-stream {@code flushAllPending} + free cycle to
     * bound peak RSS during long indexing runs (ALTER ADD INDEX TYPE POSTING,
     * IndexBuilder, the per-O3-seal rebuild loop). Returning {@code 0} or a
     * negative value disables the back-pressure entirely (legacy behaviour:
     * accumulate until {@code seal()}). Default is 256 MiB.
     */
    default long getPostingIndexerSpillBytesMax() {
        return 256L << 20;
    }

    int getPostingSealGenThreshold();

    /**
     * Hard cap on the per-writer in-memory outbox of superseded posting-seal
     * generations awaiting publish to the global purge queue. When the cap
     * is reached the writer evicts the oldest entry and emits a critical
     * log message -- the file the entry pointed at is then left on disk (a
     * bounded leak); no writer-open scan reclaims it.
     * <p>
     * Sized for steady-state operation where the purge queue is healthy. If
     * the queue is saturated for an extended period (e.g. background job
     * disabled) the outbox saturates and oldest entries are dropped, leaking
     * their files until the partition is rewritten -- keep the purge job
     * running to avoid this.
     */
    default int getPostingSealPurgeOutboxMax() {
        return 8192;
    }

    int getPreferencesStringPoolCapacity();

    int getQueryCacheEventQueueCapacity();

    long getQueryContinuationWakeIntervalMillis();

    /**
     * @return the per-query byte limit applied to user SQL execution. {@code 0}
     * means unlimited; only the global RSS limit applies.
     */
    long getQueryMemoryLimitBytes();

    /**
     * @return cumulative slave-row back-scan budget for the adaptive keyed ASOF join. The default
     * (forward-scan Dense) cursor starts with a targeted Fast-style back-scan and switches to the
     * resilient forward scan once cumulative back-scan exceeds this budget. {@code -1} disables the
     * adaptive prelude (pure Dense).
     */
    long getSqlAsOfAdaptiveBackScanBudget();

    /**
     * When true, the optimiser may auto-select asof_index / asof_memoized for single-symbol ASOF.
     */
    boolean isSqlAsOfAutoAlgoEnabled();

    /**
     * Max master/slave row ratio (in basis points, /10000) below which asof_index is auto-selected.
     */
    int getSqlAsOfIndexMaxMasterBp();

    /**
     * Like {@link #getSqlAsOfIndexMaxMasterBp()}, for a slave symbol with a POSTING index. A posting
     * lookup decodes a block per master row, so it repays only a smaller master than a bitmap lookup.
     */
    int getSqlAsOfIndexPostingMaxMasterBp();

    /**
     * Back-scan budget of the Fast prelude on a multi-key Dense ASOF, in percent of the slave's rows.
     * The prelude serves master rows by Fast's per-row back-scan and hands over to the Dense scan once
     * the back-scans have walked this many slave rows in total.
     */
    int getSqlAsOfMultiKeyFastMaxBackScanPct();

    /**
     * Master-row budget of the Fast prelude on a multi-key Dense ASOF, in basis points of the slave's
     * rows (/10000). Past it the master is not small and the join hands over to the Dense scan; at 0
     * the prelude is off.
     */
    int getSqlAsOfMultiKeyFastMaxMasterBp();

    /**
     * Equal-timestamp run length past which the memoized ASOF cursor abandons memoization for a
     * resilient Dense forward scan (guards the dense-timestamp cliff).
     */
    int getSqlAsOfMemoizedDenseRunThreshold();

    int getQueryRegistryPoolSize();

    /**
     * Operator override for the zstd compression level used on QWP egress
     * {@code RESULT_BATCH} frames. Default {@code 0} means "honor the
     * client-negotiated level" -- the server uses whatever the client
     * advertised via {@code X-QWP-Accept-Encoding}, clamped to the wire
     * range {@code [COMPRESSION_ZSTD_MIN_LEVEL, COMPRESSION_ZSTD_MAX_LEVEL]}.
     * <p>
     * A value in {@code [1, 9]} forces every ZSTD-negotiated connection on
     * this server to use that level regardless of what the client asked
     * for; out-of-range values are clamped at the override site. A misbehaving
     * client cannot raise the server's CPU spend above the operator's chosen
     * ceiling. The {@code X-QWP-Content-Encoding} response header echoes
     * the effective (post-override) level so the client can observe what was
     * actually used.
     * <p>
     * Read from the configuration object on every handshake (not cached at
     * processor construction), so a live config reload takes effect on the
     * next new connection. Connections already established keep their
     * already-built ZSTD contexts -- runtime mutation of an in-flight cctx
     * level is not safe.
     */
    default int getQwpEgressForcedZstdLevel() {
        return 0;
    }

    /**
     * QWP egress maps a SYMBOL column's native symbol keys below this to connection dictionary ids
     * with an array (4 bytes per key, sized to the largest key the query sends, kept from one query
     * to the next only up to 16 KiB), and the other keys with a hash map. 0 uses the hash map for
     * every key. The wire bytes are the same either way.
     */
    default int getQwpEgressSymbolDenseMaxKeys() {
        return QwpResultBatchBuffer.DEFAULT_SYMBOL_DENSE_MAX_KEYS;
    }

    /**
     * Source of the role / cluster / node identity emitted in the QWP egress
     * {@code SERVER_INFO} frame. Default is the standalone OSS provider; the
     * Enterprise configuration overrides this with a provider backed by the
     * live replication role so clients can route reads to primary vs replica.
     */
    @NotNull
    default QwpServerInfoProvider getQwpServerInfoProvider() {
        return DefaultQwpServerInfoProvider.INSTANCE;
    }

    @NotNull
    default Rnd getRandom() {
        Rnd rnd = RANDOM.get();
        if (rnd == null) {
            RANDOM.set(rnd = new Rnd(
                            getNanosecondClock().getTicks(),
                            getMicrosecondClock().getTicks()
                    )
            );
        }
        return rnd;
    }

    int getReaderPoolMaxSegments();

    int getRecentWriteTrackerCapacity();

    int getRenameTableModelPoolCapacity();

    int getRepeatMigrationsFromVersion();

    int getRmdirMaxDepth();

    int getRndFunctionMemoryMaxPages();

    int getRndFunctionMemoryPageSize();

    @NotNull
    default RostiAllocFacade getRostiAllocFacade() {
        return RostiAllocFacadeImpl.INSTANCE;
    }

    boolean getSampleByDefaultAlignmentCalendar();

    /**
     * Selects the sort backend the SAMPLE BY FILL fast path stacks above
     * the GROUP BY output. Returns one of {@link SampleBySortStrategy}'s int
     * constants. The default is {@link SampleBySortStrategy#LIGHT_ENCODED}.
     */
    int getSampleByFillSortStrategy();

    int getSampleByIndexSearchPageSize();

    long getSequencerCheckInterval();

    long getSequencerCheckMinInterval();

    /**
     * Returns database instance id. The instance id is used by the snapshot recovery mechanism:
     * on database start the id is compared with the ID stored in the checkpoint, if any. If the ids
     * are different, snapshot recovery is being triggered.
     *
     * @return instance id.
     */
    @NotNull
    CharSequence getSnapshotInstanceId();

    long getSpinLockTimeout();

    int getSqlAsOfJoinLookAhead();

    int getSqlAsOfJoinMapEvacuationThreshold();

    int getSqlAsOfJoinShortCircuitCacheCapacity();

    int getSqlCharacterStoreCapacity();

    int getSqlCharacterStoreSequencePoolCapacity();

    int getSqlColumnPoolCapacity();

    int getSqlCompilerPoolCapacity();

    int getSqlCopyBufferSize();

    int getSqlCopyExportQueueCapacity();

    @Nullable CharSequence getSqlCopyExportRoot();

    @Nullable CharSequence getSqlCopyInputRoot();

    @Nullable CharSequence getSqlCopyInputWorkRoot();

    int getSqlCopyLogRetentionDays();

    long getSqlCopyMaxIndexChunkSize();

    int getSqlCopyQueueCapacity();

    int getSqlDistinctTimestampKeyCapacity();

    double getSqlDistinctTimestampLoadFactor();

    int getSqlExpressionPoolCapacity();

    double getSqlFastMapLoadFactor();

    int getSqlHashJoinLightValueMaxPages();

    int getSqlHashJoinLightValuePageSize();

    int getSqlHashJoinValueMaxPages();

    int getSqlHashJoinValuePageSize();

    long getSqlHorizonJoinBwdScanAbsoluteThreshold();

    long getSqlHorizonJoinBwdScanMinGap();

    long getSqlHorizonJoinBwdScanSwitchFactor();

    int getSqlHorizonJoinMaxOffsets();

    /**
     * Largest number of keys for which {@code ORDER BY <indexed symbol>} over an index key scan
     * ({@code IN}, {@code !=}, {@code NOT IN}, or the sorted symbol index scan) walks each key
     * across all page frames instead of sorting. The key-major scan comes back to every page frame
     * once per key, so a table larger than the page cache can be read up to that many times. This
     * caps re-visits within a partition and applies when a scanned partition spans more than one
     * page frame; re-visits across partitions are capped by
     * {@link #getSqlIndexKeyMajorMaxPartitionPasses()}. 0 disables the key-major scan, and every such
     * query sorts.
     */
    int getSqlIndexKeyMajorMaxKeys();

    /**
     * Caps re-visits across the scan for a key-major index scan (see
     * {@link #getSqlIndexKeyMajorMaxKeys()}): keys x scanned partitions, or keys x page frames when a
     * single partition is scanned, so a large {@code PARTITION BY NONE} table is bounded like a
     * partitioned one. All scanned partitions are also opened before the first row. 0 limits the
     * key-major scan to a single partition of a single page frame.
     */
    long getSqlIndexKeyMajorMaxPartitionPasses();

    /**
     * Most rows in a page frame of a serial scan whose rows come from an index (a symbol index
     * key, with or without a filter). Such a scan walks the index key once per frame, so its cost
     * follows the frames a partition is cut into, not just the rows it returns: it takes frames of
     * up to this many rows, or of {@link #getSqlPageFrameMaxRows()} rows when that is larger.
     */
    default int getSqlIndexScanPageFrameMaxRows() {
        return io.questdb.cairo.map.Map.BATCH_ROW_INDEX_MASK + 1;
    }

    /**
     * When the number of intervals exceeds this threshold during bracket expansion,
     * intervals are merged to prevent unbounded memory growth.
     */
    int getSqlIntervalIncrementalMergeThreshold();

    /**
     * Maximum recursion depth for bracket expansion in interval parsing (one level per bracket group).
     */
    int getSqlIntervalMaxBracketDepth();

    /**
     * Maximum number of intervals allowed after bracket expansion and merging.
     * This limit prevents memory exhaustion from large non-adjacent interval sets.
     */
    int getSqlIntervalMaxIntervalsAfterMerge();

    int getSqlJitBindVarsMemoryMaxPages();

    int getSqlJitBindVarsMemoryPageSize();

    int getSqlJitIRMemoryMaxPages();

    int getSqlJitIRMemoryPageSize();

    int getSqlJitMaxInListSizeThreshold();

    /**
     * The cap on a {@code symbol IN (...)} membership bitset. A bitset holds one bit per symbol key
     * up to the largest key the list resolves to, plus one for NULL; it is used only while every
     * key the list resolves to is below this cap, which bounds it at {@code maxKeys + 1} bits,
     * about {@code maxKeys / 8} bytes. The JIT and the Java filter apply the same test, to the
     * largest key the list resolves to - not to how many symbols the column holds - on every
     * execution, so a cached query meets it again after a rebind or after the table gains
     * symbols. Over the cap, the Java filter tests a hash set, and a JIT-compiled filter runs that
     * Java filter for the execution; at compile time, a list whose literals already exceed it is
     * not JIT-compiled at all. See {@code SymbolKeyBitSet.fitsCap()}.
     */
    int getSqlSymbolInBitsetMaxKeys();

    int getSqlJitMode();

    int getSqlJoinContextPoolCapacity();

    int getSqlJoinMetadataMaxResizes();

    /**
     * These holds table metadata, which is usually quite small. 16K page should be adequate.
     *
     * @return memory page size
     */
    int getSqlJoinMetadataPageSize();

    /**
     * Number of entries at which each master-to-slave symbol key translation cache stops
     * allocating memory. Hash, LT, HORIZON and multi-key ASOF joins on SYMBOL keys build these
     * caches when the two sides have different symbol tables. Past the limit, a cache still
     * stores the symbol keys that fall into its allocated pages, and the join translates the
     * other symbol keys via their string values on every lookup.
     * <p>
     * ASOF joins on a single SYMBOL key, and multi-key ASOF joins where no SYMBOL key can
     * use this cache (e.g. because the master SYMBOL key columns are computed by a function),
     * cache the translations under {@link #getSqlAsOfJoinShortCircuitCacheCapacity()} instead.
     *
     * @return number of symbol key translations per join key column at which the cache stops allocating
     */
    int getSqlJoinSymbolTranslationCacheCapacity();

    long getSqlLatestByRowCount();

    int getSqlLexerPoolCapacity();

    int getSqlMapMaxPages();

    int getSqlMapMaxResizes();

    int getSqlMaxGroupingSets();

    int getSqlMaxNegativeLimit();

    int getSqlModelPoolCapacity();

    int getSqlPageFrameMaxRows();

    int getSqlPageFrameMinRows();

    int getSqlParallelFilterDispatchLimit();

    double getSqlParallelFilterPreTouchThreshold();

    /**
     * Build input rows from which a fused hash join GROUP BY builds on the workers: the build scan's
     * frame rows, before any row filter. Smaller builds run on the query's own thread. Zero builds
     * every fused join on the workers.
     */
    long getSqlParallelHashJoinGroupByBuildParallelMinRows();

    /**
     * Build rows per hash partition of a fused hash join GROUP BY's parallel build, which sets how
     * many partitions the build splits its rows into, up to 256. Each partition gets its own key
     * table, which a worker fills alone.
     */
    long getSqlParallelHashJoinGroupByBuildRowsPerPartition();

    /**
     * Bytes above which a fused hash join GROUP BY keeps reading build payload columns at their
     * build rows instead of copying them: the build's row count times the copied row size. Zero
     * never copies.
     */
    long getSqlParallelHashJoinGroupByPayloadCopyMaxSize();

    /**
     * Probe to build row ratio from which a fused hash join GROUP BY copies its build payload
     * columns after a build on the query's own thread, which then copies them alone: the probe
     * input's frame rows, before any row filter, divided by the build's rows. Zero copies every
     * such build that fits the size bound.
     */
    double getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio();

    /**
     * Probe to build row ratio from which a fused hash join GROUP BY copies its build payload
     * columns after a build on the query workers, which then copy them in parallel. The ratio is
     * the one {@link #getSqlParallelHashJoinGroupByPayloadCopyMinProbeRatio()} describes.
     */
    double getSqlParallelHashJoinGroupByPayloadCopyParallelMinProbeRatio();

    long getSqlParallelWorkStealingSpinTimeout();

    int getSqlParallelWorkStealingThreshold();

    long getSqlParquetCacheMemorySize();

    int getSqlPivotMaxProducedColumns();

    int getSqlSmallMapKeyCapacity();

    long getSqlSmallMapPageSize();

    int getSqlSmallPageFrameMaxRows();

    int getSqlSmallPageFrameMinRows();

    long getSqlSortEncodedParallelThreshold();

    int getSqlSortKeyMaterializationThreshold();

    long getSqlSortKeyMaxBytes();

    long getSqlSortKeyPageSize();

    long getSqlSortLightValueMaxBytes();

    long getSqlSortLightValuePageSize();

    long getSqlSortValueMaxBytes();

    int getSqlSortValuePageSize();

    /**
     * Rows of one key beyond which the parallel window computes that key on the query's own
     * thread, in chunks, instead of buffering the whole key's output for a worker task. Bounds the
     * memory a single task holds.
     */
    long getSqlParallelWindowMaxKeyRows();

    /**
     * Rounds of tasks the parallel window keeps alive at a time: the one whose rows are being
     * returned and those the workers compute ahead of it. Each holds at most
     * {@link #getSqlParallelWindowRoundRows()} rows, so this bounds the buffered output. At least 2.
     */
    int getSqlParallelWindowMaxRounds();

    /**
     * Rows below which a window stays serial: a table smaller than this plans the serial window,
     * and the parallel window computes this many rows of its scan on the query's own thread before
     * it dispatches anything, so a LIMIT or a small result never waits for a round of tasks.
     */
    long getSqlParallelWindowMinRows();

    /**
     * Rows of its scan the parallel window computes on the query's own thread before it dispatches
     * anything, at most {@link #getSqlParallelWindowMinRows()}: a LIMIT within them never waits
     * for a round of tasks, and a result of a few hundred thousand rows, a frequent key's, is still
     * mostly computed by the workers.
     */
    long getSqlParallelWindowPrefixRows();

    /**
     * Rows one round of the parallel window's tasks holds at most, past the last key it takes,
     * whatever the number of workers. Two rounds are live at a time, so this bounds the output
     * the parallel window buffers.
     */
    long getSqlParallelWindowRoundRows();

    /**
     * Rows a task of the parallel window collects before it closes at the next key boundary.
     */
    long getSqlParallelWindowTaskRows();

    int getSqlUnorderedMapMaxEntrySize();

    long getSqlWindowCacheMaxBytes();

    /**
     * Resolves which config key the CachedWindow record-store cap was sourced from. Returned as a
     * property path string (e.g. "cairo.sql.window.cache.max.bytes") so error messages can name the
     * actual binding constraint when growth fails. The new bytes key wins when explicitly set; the
     * legacy pages key wins when only it is explicit; the new bytes default wins otherwise.
     */
    String getSqlWindowCacheMaxPagesConfigKey();

    /**
     * Effective cap (in pages of {@link #getSqlWindowStorePageSize()}) on the CachedWindow record
     * store, after reconciling cairo.sql.window.cache.max.bytes and the legacy
     * cairo.sql.window.store.max.pages. Paired with {@link #getSqlWindowCacheMaxPagesConfigKey()}.
     */
    int getSqlWindowCacheMaxPagesResolved();

    int getSqlWindowInitialRangeBufferSize();

    int getSqlWindowMaxRecursion();

    long getSqlWindowRowIdMaxBytes();

    int getSqlWindowRowIdPageSize();

    int getSqlWindowStoreMaxPages();

    int getSqlWindowStorePageSize();

    long getSqlWindowTreeKeyMaxBytes();

    int getSqlWindowTreeKeyPageSize();

    int getStrFunctionMaxBufferLength();

    default long getSubsampleMaxRows() {
        return 100_000_000L;
    }

    /**
     * Native memory that the readers' shared symbol value caches may hold in total. Once the limit
     * is reached, other values are read from the mapped symbol file. Zero disables the caches.
     */
    long getSymbolCacheMaxSize();

    int getSymbolPatternIndexThreshold();

    long getSymbolTableMaxAllocationPageSize();

    long getSymbolTableMinAllocationPageSize();

    long getSystemDataAppendPageSize();

    int getSystemO3ColumnMemorySize();

    @NotNull
    CharSequence getSystemTableNamePrefix();

    long getSystemWalDataAppendPageSize();

    long getSystemWalEventAppendPageSize();

    long getTableRegistryAutoReloadFrequency();

    int getTableRegistryCompactionThreshold();

    /**
     * Maximum age, in milliseconds, of a partition size that {@code table_storage()} reuses: the longest a change the
     * cache cannot see, such as an edit by an external tool, stays unreported. 0 or less disables the cache. Reloadable,
     * and a new value applies to the sizes cached before it.
     */
    long getTableStorageCacheTTL();

    @NotNull
    TelemetryConfiguration getTelemetryConfiguration();

    CharSequence getTempRenamePendingTablePrefix();

    @NotNull
    TextConfiguration getTextConfiguration();

    /**
     * Number of {@link TimerShards} shards (one daemon thread each) used
     * to fire timer-based wakeups for parked SQL continuations and other
     * {@link DelayedFireable} entries. Higher values reduce
     * {@code DelayQueue} lock contention but cost one always-on thread per shard.
     */
    int getTimerShardCount();

    int getTxnScoreboardEntryCount();

    int getUnorderedPageFrameReduceQueueCapacity();

    int getVectorAggregateQueueCapacity();

    /**
     * Returns the delay, in milliseconds, before the view compiler compiles a view again after its
     * compile found a table locked, for example by a TRUNCATE, DROP or RENAME of a non-WAL table.
     */
    long getViewCompileBusyRetryTimeout();

    int getViewLexerPoolCapacity();

    int getViewWalWriterPoolMaxSegments();

    @NotNull
    VolumeDefinitions getVolumeDefinitions();

    /**
     * Hard cap, in rows, of one WAL apply transaction block while {@code cairo.wal.apply.block.size} is positive:
     * caps both the starting row limit and its growth. At most 2 billion, which keeps block row counts and the
     * look-ahead txn estimates derived from them within int range. Has no effect while
     * {@code cairo.wal.apply.block.size} is 0.
     */
    long getWalApplyBlockMaxRows();

    /**
     * Memory budget of WAL apply transaction blocks above {@link #getWalApplyBlockSize()}, as a percentage of
     * the RSS limit, shared by the {@link #getWalApplyWorkerCount()} workers: one block gets the percentage
     * divided by the worker count. A block grows past the block size only while both of its memory uses fit: anonymous memory
     * (sort index, a copy of the block's rows, and the O3 merge index over them and the existing rows the merge
     * copies again) and page cache (the block's staging plus the existing rows copied again, read and written).
     * The existing rows copied again are estimated from the partitions the block's transactions reach, times a
     * copy ratio learned per table for merge-append partitions and for classic O3 merges. No RSS limit: no growth. Has
     * no effect while {@code cairo.wal.apply.block.size} is 0.
     */
    int getWalApplyBlockMemoryPercent();

    /**
     * Starting size, in bytes, of one WAL apply transaction block, 75 MiB by default. The writer divides it by the
     * table's average record size to get the block's starting row limit. {@code 0} disables adaptive blocks: the
     * block row limit then comes from {@code cairo.wal.max.lag.size} and
     * {@code cairo.wal.squash.uncommitted.rows.multiplier} x the table's max uncommitted rows. When positive, it
     * replaces both for the block row limit (the lag row count still bounds the look-ahead and the in-memory lag).
     * Rows up to the starting size are always applied without a memory check; past it, a block ends early when it
     * no longer fits {@link #getWalApplyBlockMemoryPercent()}. The row limit doubles after every block that the
     * row limit itself cut short, while there is a memory budget; without an RSS limit or at a memory percent of
     * 0 it stays at the starting size. The grown limit is per table writer and resets when the writer reopens.
     * Blocks can still be smaller: they end at the last pending transaction and at transactions that
     * force a full commit. The look-ahead txn count starts at {@code cairo.wal.apply.look.ahead.txn.count} and
     * adapts to one block's worth of transactions, and the table time quota does not stop the look-ahead
     * before it has loaded one block of the transactions visible when it started.
     */
    long getWalApplyBlockSize();

    int getWalApplyLookAheadTransactionCount();

    /**
     * @return the per-event byte limit applied to one WAL apply batch.
     * {@code 0} means unlimited; only the global RSS limit applies.
     */
    long getWalApplyMemoryLimitBytes();

    /**
     * Set of table directory names (e.g. {@code my_table~3}) whose WAL transactions must not be
     * applied by the ApplyWal2Table job ("hard suspended" tables). Directory names are matched, not
     * logical names, so the suspension binds to the physical table across a rename and a fresh table
     * reusing the name is unaffected. Configured via {@code cairo.wal.apply.suspended.tables}
     * (comma-separated) and reloadable. The runtime set extended through
     * {@code ALTER TABLE ... SUSPEND WAL} is held separately on the engine.
     *
     * @return the configured set, or null when none are configured (treated as empty).
     */
    @Nullable
    default ObjHashSet<String> getWalApplySuspendedTables() {
        return null;
    }

    long getWalApplyTableTimeQuota();

    /**
     * Number of threads that run WAL apply: the dedicated WAL apply pool's ({@code wal.apply.worker.count}), or the
     * shared write pool's when there is no dedicated pool. They can apply as many tables at once, so a WAL apply
     * block gets this share of {@link #getWalApplyBlockMemoryPercent()}.
     */
    int getWalApplyWorkerCount();

    /**
     * Whether WAL-apply-suspended tables (see {@link #getWalApplySuspendedTables()} and
     * {@code ALTER TABLE ... SUSPEND WAL}) also deny WAL writes, rejecting commits like a dropped
     * table but with a distinct exception. When false, suspension only excludes the table from WAL
     * apply while writes keep buffering for later. Configured via
     * {@code cairo.wal.apply.suspended.write.denied} and reloadable.
     */
    default boolean isWalApplySuspendedWriteDenied() {
        return false;
    }

    long getWalDataAppendPageSize();

    boolean getWalEnabledDefault();

    long getWalEventAppendPageSize();

    double getWalLagRowsMultiplier();

    long getWalMaxLagSize();

    int getWalMaxLagTxnCount();

    int getWalMaxSegmentFileDescriptorsCache();

    long getWalPurgeInterval();

    default int getWalPurgeWaitBeforeDelete() {
        return 0;
    }

    int getWalRecreateDistressedSequencerAttempts();

    /**
     * If after a commit a WAL segment has more than this number of rows, roll the next transaction onto a new segment.
     * <p>
     *
     * @see #getWalSegmentRolloverSize()
     */
    long getWalSegmentRolloverRowCount();

    /**
     * If after a commit a WAL segment is larger than this size, roll the next transaction onto a new segment.
     * <p>
     *
     * @see #getWalSegmentRolloverRowCount()
     */
    long getWalSegmentRolloverSize();

    int getWalTxnNotificationQueueCapacity();

    int getWalWriterMadviseMode();

    int getWalWriterPoolMaxSegments();

    int getWindowColumnPoolCapacity();

    int getWithClauseModelPoolCapacity();

    long getWorkStealTimeoutNanos();

    long getWriteBackOffTimeoutOnMemPressureMs();

    long getWriterAsyncCommandBusyWaitTimeout();

    long getWriterAsyncCommandMaxTimeout();

    int getWriterCommandQueueCapacity();

    long getWriterCommandQueueSlotSize();

    int getWriterFileOpenOpts();

    int getWriterTickRowsCountMod();

    /**
     * Whether the adaptive durable epoch batches its column flushes (start writeback of every column, wait for
     * it, then one {@code syncfs}) instead of flushing each file with {@code msync(MS_SYNC)}, which is slower
     * but durable on every filesystem.
     *
     * @return {@code true} if the batched adaptive durable-epoch column flush should be used
     */
    default boolean isAdaptiveEpochColumnSyncBatched() {
        return true;
    }

    /**
     * When true, SQL compilation does not reject UPDATE, ALTER COLUMN TYPE and ADD INDEX on
     * tables whose partition layout (parquet, read-only or cold storage partitions) cannot
     * support them. Such statements then fail when applied, which suspends a WAL table.
     */
    boolean isAllPartitionOperationsAllowed();

    /**
     * Whether an ADAPTIVE WAL commit drains writeback across its whole segment before taking barriers: starts
     * every column and {@code _event} file's writeback first ({@code sync_file_range(WRITE)}), then waits on
     * each ({@code WRITE|WAIT_AFTER}), so the device writes files back concurrently instead of serially inside
     * each file's own fdatasync.
     * <p>The pass is advisory and never the barrier: every file still gets its own {@code fdatasync}. Where
     * the call does nothing (ZFS, see {@link io.questdb.std.FilesFacade#isSyncFileRangeEffective(io.questdb.std.str.Utf8Sequence)})
     * the commit only loses the speedup.
     *
     * @return {@code true} if the drain pass should run
     */
    default boolean isWalCommitWritebackDrainEnabled() {
        return true;
    }

    boolean isCairoMetadataCacheSnapshotOrdered();

    /**
     * Rollback flag for the by-name column emit to UNION siblings in the SQL optimizer's top-down
     * column propagation. The optimizer matches UNION columns by position; the legacy by-name emit
     * could prune one branch inconsistently and crash code generation when branch aliases differed.
     * When {@code true}, restores the legacy by-name behavior. Defaults to {@code false}.
     *
     * @return whether to restore the legacy by-name UNION column propagation
     */
    default boolean isCairoSqlLegacyUnionColumnPropagation() {
        return false;
    }

    /**
     * A flag to enable/disable checkpoint recovery mechanism. Defaults to {@code true}.
     *
     * @return enable/disable flag for recovering from the checkpoint
     */
    boolean isCheckpointRecoveryEnabled();

    /**
     * This is a flag to enable/disable the generation of column alias based on the expression passed as a query.
     *
     * @return true if SqlParser should return the expression normalized instead of the default behavior.
     */
    boolean isColumnAliasExpressionEnabled();

    /**
     * Whether this start prepares the database for an older release
     * ({@code cairo.commit.mode.adaptive.downgrade}); the server accepts it under {@link CommitMode#NOSYNC} only.
     * When {@code true}, the start removes the {@code _cv} checksum trailers and the downgrade lock from every
     * table ({@code RecoveryCoordinator.unlockTablesForDowngrade}), and the instance writes neither while it
     * runs. When {@code false}, the default, every commit mode stores the trailers and locks the tables it
     * writes in {@code _meta} ({@link ColumnType#DOWNGRADE_LOCKED_STORAGE_VERSION}).
     */
    boolean isCommitModeAdaptiveDowngrade();

    boolean isCopierChunkedEnabled();

    /**
     * Debug-only: when true, {@link TableWriter} verifies its column-mapping and truncation invariants after
     * every commit, structural change and close, and reports violations to {@link WriterInvariantChecker}.
     * Index writers are not checked. Enabled by the test harness, never in production.
     */
    boolean isDebugWriterInvariantCheckEnabled();

    boolean isDevModeEnabled();

    boolean isGroupByPresizeEnabled();

    boolean isIOURingEnabled();

    /**
     * Whether a live view may shorten its checkpoint duration cadence from observed out-of-order
     * depth. Only a view whose seals image incrementally - it has an ANCHOR window and every
     * stateful window function's seal images only the keys a correction touched - shortens it,
     * and never below the longer of its {@code FLUSH EVERY} interval and one minute. Every
     * other view records the correction depth but keeps
     * {@link #getLiveViewCheckpointMaxDurationMicros()}, so a shallow late row does not make it
     * seal and retain several times the checkpoint roots.
     */
    boolean isLiveViewCheckpointAdaptiveCadenceEnabled();

    /**
     * Whether a converging out-of-order repair replays through a second compiled runtime of the
     * view's SELECT instead of copying the primary runtime's window state aside and back.
     */
    boolean isLiveViewCheckpointRepairIsolatedRuntimeEnabled();

    /**
     * Whether a per-segment out-of-order repair may recompute only the keys a correction touched,
     * via the base's posting index, and copy every other key's row forward from the view's stored
     * segment.
     */
    boolean isLiveViewCheckpointRepairKeyedReplayEnabled();

    /**
     * Whether a repair of a correction in the open anchor segment may follow only the keys it
     * touched and publish them as an upsert; it needs a view created under
     * {@link #isLiveViewCheckpointRepairSparsePublicationEnabled()}.
     */
    boolean isLiveViewCheckpointRepairOpenSegmentKeyedReplayEnabled();

    /**
     * Whether an out-of-order repair repairs each anchor segment it touches over its own range,
     * instead of one union range from the deepest correction's anchor to the frontier.
     */
    boolean isLiveViewCheckpointRepairPerSegmentEnabled();

    /**
     * Whether one anchor segment's out-of-order repair may park on the refresh turn's budget and
     * resume on a later turn; {@link io.questdb.cairo.lv.LiveViewCheckpointRepairSession} carries
     * the parked loop position.
     */
    boolean isLiveViewCheckpointRepairSegmentYieldEnabled();

    /**
     * Whether a live view CREATEd under this configuration marks its designated timestamp and
     * partition key as dedup keys, so a repair can publish only the rows it recomputed. A
     * CREATE-time schema decision: the keys stay for the view's lifetime.
     */
    boolean isLiveViewCheckpointRepairSparsePublicationEnabled();

    boolean isLiveViewEnabled();

    /**
     * True when a {@code LiveViewRefreshJob} will actually run for this configuration:
     * the feature flag is on AND the dedicated refresh pool has at least one worker.
     * <p>
     * Every decision that only makes sense while something advances a live view's
     * watermarks must read THIS, not {@link #isLiveViewEnabled()} alone. Registering an
     * unattended instance pins the base WAL at its genesis watermark forever, because
     * {@code WalPurgeJob} clamps the purge floor to every registered view's
     * {@code lvConsumedSeqTxn} and nothing would ever advance it. The predicate is
     * config-derived and evaluated on the boot thread before the pools start, so the
     * registration guard and the purge gate cannot disagree.
     * <p>
     * Deliberately excludes {@code isReadOnlyInstance()}: a read-only replica runs no
     * refresh job either, but it still needs registered instances for the read path and
     * for a later promote, and it creates no {@code WalPurgeJob} at all, so there is no
     * floor to release there.
     */
    default boolean isLiveViewRefreshEnabled() {
        return isLiveViewEnabled() && getLiveViewRefreshWorkerCount() > 0;
    }

    /**
     * Whether a live view refuses a whole-view rebuild from its base table that would drop output
     * it already retains, and stops refreshing as invalid instead. A view over a materialized view
     * never refuses one. See {@code LiveViewRebuildRestatementGuard}.
     */
    boolean isLiveViewRebuildRestatementGuardEnabled();

    boolean isMatViewCoveringIndexEnabled();

    boolean isMatViewEnabled();

    boolean isMatViewParallelSqlEnabled();

    /**
     * Returns true if the materialized view with the given name is in the configured refresh block
     * list ({@code cairo.mat.view.refresh.block.list}). Blocked views are skipped by every refresh
     * path; they may still be invalidated by a base-table/parent cascade or an explicit INVALIDATE.
     * Invalidation is safe for a blocked view: it runs no view SQL (so it can't trigger the crash
     * the block list guards against) and it releases the base table's WAL retention. This is an
     * operator escape hatch for a view whose refresh keeps crashing the database: blocking it lets
     * the database start and stay up. Because a blocked view that is never invalidated never advances
     * its last refreshed base txn, it can pin the base table's WAL retention until it is dropped or
     * removed from the block list. This applies equally to all
     * refresh types: the block skip in the refresh job short-circuits before the refresh-intervals
     * caching bump, so blocked timer and manual views stop caching intervals just like immediate
     * views, and the base WAL is pinned just as hard.
     */
    default boolean isMatViewRefreshBlocked(CharSequence viewName) {
        return false;
    }

    boolean isMatViewRefreshMissingWalFilesFatal();

    /**
     * When this is false, queries against a materialized view that has an EXPIRE ROWS policy stay correct,
     * because the read-time EXPIRE filter continues to hide the expired rows. But the server does not
     * schedule the background row-expiry cleanup job, so the job never removes an expired row from disk.
     * EXPIRE ROWS applies to materialized views only, so this value schedules no work for an ordinary table.
     */
    boolean isMatViewRowExpiryCleanupEnabled();

    boolean isMultiKeyDedupEnabled();

    boolean isO3PartitionMergeAppendEnabled();

    boolean isO3QuickSortEnabled();

    boolean isParallelIndexingEnabled();

    boolean isParquetExportRawArrayEncoding();

    boolean isParquetExportStatisticsEnabled();

    boolean isPartitionEncoderParquetRawArrayEncoding();

    boolean isPartitionEncoderParquetStatisticsEnabled();

    boolean isPartitionO3OverwriteControlEnabled();

    boolean isPostingIndexAutoIncludeTimestamp();

    boolean isQueryTracingEnabled();

    boolean isReadOnlyInstance();

    // Test-only seam, with no backing production property: always true in a running server, so
    // the optimiser always rewrites SELECT DISTINCT to GROUP BY. Tests override it to false in a
    // CairoConfiguration subclass to keep DISTINCT as a Distinct factory and reach
    // DistinctTimeSeriesRecordCursorFactory.
    boolean isSqlDistinctGroupByRewriteEnabled();

    // Test-only seam, with no backing production property: always true in a running server, so the
    // optimiser always rewrites a LATEST ON over a plain sub-query into a direct table read. Tests
    // override it to false in a CairoConfiguration subclass to obtain the un-rewritten plan, which
    // LatestByHoistEquivalenceTest compares against, shape by shape.
    default boolean isSqlLatestOnHoistEnabled() {
        return true;
    }

    boolean isSqlJitDebugEnabled();

    /**
     * Whether the JIT filter compiler evaluates a {@code symbol IN (...)} list longer than
     * {@link #getSqlJitMaxInListSizeThreshold()} as a bitset over the symbol keys rather than
     * declining the whole filter to the Java one.
     */
    boolean isSqlJitSymbolInBitsetEnabled();

    /**
     * Plans a non-keyed ASOF JOIN whose two sides are filtered by the same SYMBOL equality with a
     * literal, such as (... WHERE sym = 'AAPL') t ASOF JOIN (... WHERE sym = 'AAPL') q, as the keyed
     * parallel ASOF JOIN on those columns. A bind variable ({@code sym = $1}) stays serial.
     */
    default boolean isSqlAsOfJoinVirtualKeyEnabled() {
        return true;
    }

    /**
     * Binds an uncorrelated scalar sub-query compared with a column, such as bid >= (SELECT ...), as a
     * constant of each execution, so the filter stays JIT-compiled.
     */
    default boolean isSqlJitScalarSubQueryEnabled() {
        return true;
    }

    /**
     * Compiles a SYMBOL column compared with the empty string ('') into the JIT filter instead of
     * falling back to the Java filter.
     */
    default boolean isSqlJitSymbolEmptyConstantEnabled() {
        return true;
    }

    /**
     * Whether the Java {@code symbol IN (...)} function tests membership with a bitset over the
     * symbol keys rather than with a hash set probe.
     */
    boolean isSqlSymbolInBitsetEnabled();

    boolean isSqlLatestByJitEnabled();

    boolean isSqlOrderBySortEnabled();

    boolean isSqlParallelFilterEnabled();

    /**
     * Whether the parallel GROUP BY evaluates the arguments of the aggregates that have a batch
     * kernel (weighted_avg, corr, covar_*, stddev/var, and sum/avg/min/max over an expression)
     * column-wise per batch of rows, and updates the groups with the kernel instead of a
     * computeNext() call per row. Read when the query is compiled; EXPLAIN shows it as
     * {@code batchKernels}.
     */
    boolean isSqlParallelGroupByBatchKernelsEnabled();

    /**
     * The share of the scanned rows, between 0 and 1, that a symbol {@code IN}/{@code =} filter
     * over a POSTING index may select for a GROUP BY to read through the index rather than scan.
     * The share is estimated from the index's per-key row counts when the cursor opens, see
     * {@link #isSqlIndexScanChoiceEnabled()}.
     */
    double getSqlIndexScanChoiceMaxSelectivity();

    /**
     * The share of the scanned rows, between 0 and 1, that the symbol keys of a covering-index
     * scan may select for the query to keep the covering plan rather than scan the table. A
     * covering scan reads only the selected rows' covered values, laid out by key, so it pays
     * off up to a larger share than the plain index's gather, see
     * {@link #getSqlIndexScanChoiceMaxSelectivity()}.
     */
    double getSqlCoveringScanChoiceMaxSelectivity();

    /**
     * {@link #getSqlCoveringScanChoiceMaxSelectivity()} for a covering scan whose rows a GROUP BY
     * aggregates rather than the query returning them.
     */
    double getSqlCoveringGroupByScanChoiceMaxSelectivity();

    /**
     * {@link #getSqlCoveringScanChoiceMaxSelectivity()} for a covering scan of more than one key
     * whose rows the query returns. Such a scan merges the keys' rows back into table order, a
     * cost per selected row about ten times a single key's, while the scan's cost is the table's
     * columns, bound by memory bandwidth, not the workers; past about 1% of the rows the scan is
     * faster.
     */
    double getSqlCoveringMultiKeyScanChoiceMaxSelectivity();

    /**
     * Rows of a covering-index scan's page frames, up to the page frame row cap: each frame holds
     * the rows of one key in one partition, which a worker of a parallel GROUP BY or filter reads
     * from the index, row ids and covered values, so a key's rows of a partition spread over the
     * workers in frames of this size.
     */
    long getSqlParallelCoveringFrameRows();

    /**
     * Rows under which a parallel GROUP BY or filter over a covering-index scan reduces its page
     * frames on the query's thread instead of dispatching them to the workers. It is decided each
     * time the cursor opens, from the rows of the frames; 0 always dispatches.
     */
    long getSqlParallelCoveringLocalMaxRows();

    /**
     * Rows of the posting index that one task of an index-driven parallel GROUP BY gathers, see
     * {@link #isSqlParallelIndexGroupByEnabled()}. Keys with fewer rows share a task; a key with
     * more is split by row range.
     */
    long getSqlParallelIndexGroupByTaskRows();

    /**
     * Rows of the page frames an index-driven parallel GROUP BY reads a partition through, see
     * {@link #isSqlParallelIndexGroupByEnabled()}. Its tasks gather rows across frames, so large
     * frames keep a key's rows of a frame in few batches. At most 16777216, the row index range of
     * a batched GROUP BY entry.
     */
    int getSqlParallelIndexGroupByFrameRows();

    /**
     * Whether the shared query workers set up the units of a parallel scan themselves where the
     * query's thread used to: a key-major index walk then only counts each task's rows from the
     * index, and the worker that computes the task reads its row ids. Read when a cursor opens.
     */
    boolean isSqlParallelFrameDispatchEnabled();

    /**
     * Whether a GROUP BY over a symbol {@code IN}/{@code =} filter that a POSTING index serves
     * compiles both an index plan and a scan plan, and chooses between them each time the cursor
     * opens, from the index's per-key row counts. Read when the query is compiled. The
     * {@code no_index} and {@code use_index} hints take one plan only.
     */
    boolean isSqlIndexScanChoiceEnabled();

    /**
     * Whether a GROUP BY over a symbol {@code IN}/{@code =} filter that a POSTING index serves runs
     * on the shared query workers: they read the keys' row ids from the index, gather the columns
     * of those rows only and aggregate them. Read when the query is compiled.
     */
    boolean isSqlParallelIndexGroupByEnabled();

    /**
     * When true, a group by sub-query whose rows reach a consumer that only needs their distinct values
     * (a DISTINCT, or a GROUP BY without aggregates) and that reads only some of its keys groups by those
     * keys alone. For example, {@code SELECT DISTINCT sym FROM (SELECT ts_bucket, sym, avg(x) ... )} groups
     * the source by sym only. The distinct values are the same; their order, which is unspecified, may
     * differ.
     */
    default boolean isSqlDistinctGroupByKeyPruningEnabled() {
        return true;
    }

    /**
     * When true, approx_percentile over a LONG argument keeps its HdrHistogram off-heap in the group by
     * map at every precision, so it runs in parallel GROUP BY and its per-worker partials merge exactly.
     * When false, precision 3..5 and the array form use the original on-heap histograms and run serially.
     * The results are the same either way.
     * <p>
     * Memory: each group stores only its non-zero counts, in a hash table of 12-byte slots (at most 4/3
     * slots per distinct counts index, 64 bytes for a group of up to 3), allocated from the GROUP BY
     * allocator and charged to the query's memory tracker. It grows with the number of distinct
     * HdrHistogram buckets a group records, never with the span of its values. Parallel execution holds
     * one partial per worker and group, plus the merged result. When a per-query memory limit is
     * configured (cairo.query.memory.limit.bytes), the original serial on-heap functions are used instead,
     * so a query that ran within the limit before does not fail on the per-worker partials.
     */
    default boolean isSqlParallelApproxPercentileEnabled() {
        return true;
    }

    boolean isSqlParallelGroupByEnabled();

    /**
     * When true, a PIVOT whose source is a plain projection subquery (no aggregates, window functions,
     * joins, LIMIT, ORDER BY, ...) aggregates the source's rows directly: the projection's expressions are
     * substituted into the PIVOT's inner GROUP BY, so it runs over the source table as a parallel GROUP BY
     * instead of serially over a projection. The rows of each pivot cell are the same, so the results are
     * the same.
     */
    default boolean isSqlPivotFuseSourceEnabled() {
        return true;
    }

    boolean isSqlParallelHashJoinGroupByEnabled();

    /**
     * Whether an inner hash join whose build side is unique on the join key, such as a GROUP BY on
     * that key, may probe its other side on the shared query workers.
     */
    boolean isSqlParallelHashJoinProbeEnabled();

    /**
     * A test seam, false outside tests: whether the planner may take an inner hash join's build
     * side as unique on the join key without proving it, so that a test reaches the parallel
     * probe's run-time handling of repeated keys. The planner reads it once per join it plans.
     */
    default boolean isSqlParallelHashJoinProbeUniqueBuildAssumed() {
        return false;
    }

    boolean isSqlParallelHorizonJoinEnabled();

    boolean isSqlParallelReadParquetEnabled();

    boolean isSqlParallelTopKEnabled();

    /**
     * Whether a window whose every function is partitioned by the key of a key-major index scan
     * runs on the shared query workers, a batch of whole keys per task.
     */
    boolean isSqlParallelWindowEnabled();

    /**
     * Whether a filter on {@code min|max(x) OVER (PARTITION BY ...)} may run as a parallel
     * aggregation per partition followed by a parallel lookup filter.
     */
    boolean isSqlParallelWindowMinMaxRewriteEnabled();

    boolean isSqlParallelWindowJoinEnabled();

    /**
     * Whether a keyed ASOF JOIN on one SYMBOL column may join the master's page frames in parallel
     * (Async AsOf Join). It runs on the parallel window join machinery, so it also needs that
     * enabled for the execution context. Defaults to the parallel window join's setting, so that an
     * implementation that predates it follows that one.
     */
    default boolean isSqlParallelAsOfJoinEnabled() {
        return isSqlParallelWindowJoinEnabled();
    }

    /**
     * Whether a parallel window task whose window functions are all partitioned by the scan's key
     * alone computes each key as a run, with the partition's state held in the functions rather
     * than in their maps. Read when the query is compiled; EXPLAIN shows it as {@code keyRuns}.
     */
    boolean isSqlParallelWindowKeyRunsEnabled();

    /**
     * Whether a streaming window over an Async Window, directly or through a projection, and a
     * filter over one, become steps the Async Window's workers compute after its own window,
     * when they keep its keys apart; otherwise they run serially over its output. Read when the
     * query is compiled; EXPLAIN shows the steps as {@code then}.
     */
    boolean isSqlParallelWindowChainEnabled();

    /**
     * Whether a window partitioned by a symbol column over a whole table, under an ORDER BY that
     * makes the order of the keys invisible, runs on the shared workers with the keys sharded by
     * hash over the plain table scan, see
     * {@link io.questdb.griffin.engine.window.AsyncWindowShardCursor}; otherwise it walks the
     * column's index key by key, when it has one. Read when the query is compiled; EXPLAIN shows
     * {@code hashShards}.
     */
    boolean isSqlParallelWindowShardEnabled();

    boolean isSqlParquetRowGroupPruningEnabled();

    boolean isSqlStreamGroupByEnabled();

    boolean isSqlWindowCachedLightEnabled();

    /**
     * When true (the default), several window functions over one identical window may share a
     * single partition Map: the group keeps one key domain and makes one lookup per row where
     * each function would otherwise keep and probe a Map of its own.
     * <p>
     * The switch changes no answer - a group co-locates state that stays each member's own - so
     * it is an operational escape hatch for a shape whose Map implementation or key distribution
     * regresses in the field, and the control the differential tests compare against. It gates
     * the runtime binding only; the group is compiled either way, and for a plain SQL query
     * nothing user-visible, {@code EXPLAIN} included, differs between the two settings. The
     * key is reloadable and read once per compile, so flipping it moves the next compile and
     * nothing already compiled.
     * <p>
     * An anchored live view reads the switch when {@code LiveViewWindow} builds its window. The
     * checkpoint layout does not depend on it, so a view restarts across a flip from the same
     * window root. Off, it disables the keyed open-segment repair routes, which hand a
     * correction's keys back through the fused map value.
     */
    boolean isSqlWindowMapFusionEnabled();

    boolean isSymbolPatternIndexEnabled();

    boolean isTableTypeConversionEnabled();

    /**
     * When true (the default), TTL enforcement uses the minimum of the max timestamp in the table
     * and the current wall clock time. This prevents accidental data loss when future timestamps
     * are inserted into a table with TTL enabled.
     * <p>
     * When false, TTL enforcement uses only the max timestamp in the table, which can cause
     * unexpected partition eviction if future timestamps are inserted.
     *
     * @return true if wall clock should be used for TTL enforcement (default), false otherwise
     */
    default boolean isTtlWallClockEnabled() {
        return true;
    }

    /**
     * A compatibility switch that controls validation of sample-by fill type.
     * <p>
     * This temporary switch maintains backward compatibility following changes introduced in
     * <a href="https://github.com/questdb/questdb/pull/5324">this PR</a>.
     * The pull request implemented stricter validation of sample validity, where:
     * <p>
     * 1. LINEAR interpolation is disabled by default
     * 2. Group-by functions must explicitly declare support for interpolation
     * <p>
     * Currently, LINEAR interpolation is enabled only for functions with verified test coverage.
     * However, there may be other functions that support interpolation but lack proper testing.
     * The introduction of strict validation could break these untested functions.
     * <p>
     * This switch allows users to disable the validation check and maintain the previous behavior.
     * Note: This configuration option is temporary and will be removed in a future release, at
     * which point sample-by-fill type validation will become mandatory.
     *
     * @return true if sample-by-fill type validation is enabled (default), false otherwise
     */
    default boolean isValidateSampleByFillType() {
        return true;
    }

    boolean isWalApplyEnabled();

    boolean isWalApplyParallelSqlEnabled();

    boolean isWalSupported();

    boolean isWriterMixedIOEnabled();

    /**
     * This is a flag to enable/disable making table directory names different to table names for non-WAL tables.
     * When it is enabled directory name of table TRADE becomes TRADE~, so that ~ sign is added at the end.
     * The flag is enabled in tests and disabled in released code for backward compatibility. Tests verify that
     * we do not rely on the fact that table directory name is the same as table name.
     *
     * @return true if mangling of directory names for non-WAL tables is enabled, false otherwise.
     */
    boolean mangleTableDirNames();

    int maxArrayElementCount();

    default DeltaCheckpoint newDeltaCheckpoint() {
        return new UnsupportedDeltaCheckpoint(this);
    }

    default ParquetPartitionDecoder newParquetPartitionDecoder() {
        return new ParquetPartitionDecoder();
    }

    @Nullable
    default PartitionFrameDecoder newPartitionFrameDecoder() {
        return null;
    }

    @Nullable
    default PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
        return null;
    }

    @Nullable
    default PartitionDeltaWriter newPartitionDeltaWriter() {
        return null;
    }

    @Nullable
    default AbstractTimestampFinder newTimestampFinder() {
        return null;
    }

    boolean useWithinLatestByOptimisation();
}
