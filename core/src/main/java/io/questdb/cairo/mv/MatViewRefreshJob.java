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

package io.questdb.cairo.mv;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CompositeTimestampFinder;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NativeTimestampFinder;
import io.questdb.cairo.ParquetTimestampFinder;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TimestampFinder;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.ExpiryPolicyVersionChangedException;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.Job;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.locks.Lock;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

public class MatViewRefreshJob implements Job, QuietCloseable {
    // The invalidation reason of a view whose base table name now resolves to another table than the one its refresh
    // position and cached intervals belong to.
    public static final String BASE_TABLE_CHANGED_REASON = "base table changed";
    // The invalidation reason of a view that lost the range of a base table UPDATE or ATTACH PARTITION because its WAL
    // was suspended with writes denied, see loseRangeOfSuspendedView().
    public static final String RANGE_LOST_WHILE_SUSPENDED_REASON = "base table UPDATE or ATTACH PARTITION while view WAL was suspended";
    // How a refresh ends when its SQL fails to compile, fails at runtime or keeps losing its compiled plan to schema
    // changes: an incremental, period or FULL refresh invalidates the view, while a user's REFRESH ... RANGE leaves it
    // valid and records the error for materialized_views().last_refresh_error. A missing, replaced or non-WAL base
    // invalidates the view whatever the mode, since the view cannot work then.
    private static final int FAILURE_MODE_INVALIDATE = 0;
    private static final int FAILURE_MODE_USER_RANGE = 1;
    private static final int PREFLIGHT_CONFLICT = -1;
    private static final int PREFLIGHT_DEFERRED = 0;
    private static final int PREFLIGHT_READY = 1;
    // What addRefreshRange0() did with a base table range: dropped it, merged it into a cache that its scan brought up
    // to the operation, or merged it into a cache that its scan cleared because it could not read the base table's WAL.
    private static final int RANGE_DROPPED = 0;
    private static final int RANGE_MERGED = 1;
    private static final int RANGE_MERGED_INTO_CLEARED_CACHE = 2;
    // The error of a user REFRESH ... RANGE whose base table is catching up, see isBaseTableCatchingUp().
    private static final String BASE_TABLE_CATCHING_UP_RANGE_ERROR = "base table has not applied the transactions the view already holds yet, run the REFRESH ... RANGE again";
    private static final String DEFERRED_INVALIDATION_NEEDS_REASON = "a deferred invalidation must carry a reason (null is the full-refresh marker)";
    // Elapsed-time budget for a single run(). See processNotifications().
    private static final long MAX_RUN_DURATION_NANOS = 1_000_000_000L;
    // Refresh tasks a single run() may consume before it yields to the rest of the worker's jobs.
    private static final int MAX_TASKS_PER_RUN = 32;
    // The error of a user REFRESH ... RANGE that meets a pending definition in the refresh job, see rangeRefresh().
    private static final String PENDING_DEFINITION_RANGE_ERROR = "an earlier ALTER MATERIALIZED VIEW ... AS is not applied yet, run the REFRESH ... RANGE again";
    // Not final: LogFactory.enableGuaranteedLogging() swaps in a logger that never drops a line, so a
    // test can assert a line the async log would drop when its ring is full.
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(MatViewRefreshJob.class);
    private final ObjList<TableToken> childViewSink = new ObjList<>();
    // Scratch list for the post-cluster working copy of refresh intervals.
    // Decouples downstream cluster/period/limit mutations from the live
    // viewState.refreshIntervals reference -- mutating the cache would persist
    // lossy clusters on the next cache write and survive across restarts.
    private final LongList clusteredIntervals = new LongList();
    private final long busyRetryTimeoutUs;
    // Scratch list for the sorted exclusive partition boundaries that clusterIntervals() must not merge across
    // when refreshing a view over another view, see collectBaseViewClusterBarriers().
    private final LongList clusterBarriers = new LongList();
    // Reads the timestamps of the view's composite partitions for the partition clip's gap check, see hasViewRows().
    private final CompositeTimestampFinder compositeTimestampFinder = new CompositeTimestampFinder();
    private final CairoConfiguration configuration;
    private final CairoEngine engine;
    private final StringSink errorMsgSink = new StringSink();
    private final @Nullable FiberRuntime fiberRuntime;
    private final @Nullable FiberRefreshTask fiberTask;
    private final FixedOffsetIntervalIterator fixedOffsetIterator = new FixedOffsetIntervalIterator();
    private final DependentViewGraph graph;
    private final LongList intervals = new LongList();
    // Read the timestamps of the view's Parquet partitions for the partition clip's gap check, see hasViewRows().
    private final ParquetPartitionDecoder parquetDecoder;
    private final ParquetTimestampFinder parquetTimestampFinder;
    // Scratch list for the union of the base's partition ranges used by the partition clip.
    private final LongList partitionIntervals = new LongList();
    private final int maxRefreshRetryAttempts;
    private final MicrosecondClock microsecondClock;
    private final NativeTimestampFinder nativeTimestampFinder = new NativeTimestampFinder();
    private final RefreshContext refreshContext = new RefreshContext();
    private final MatViewRefreshSqlExecutionContext refreshSqlExecutionContext;
    private final MatViewRefreshTask refreshTask = new MatViewRefreshTask();
    private boolean refreshQueueDeferred;
    // Scratch list for the base table ranges whose buckets sit in the view's read-only partitions, see
    // clipSealedPartitions().
    private final LongList sealedIntervals = new LongList();
    private final int sharedQueryWorkerCount;
    private final MatViewStateStore stateStore;
    private final TimeZoneIntervalIterator timeZoneIterator = new TimeZoneIntervalIterator();
    private final WalTxnRangeLoader txnRangeLoader;
    // Scratch list for the timestamps of the rows that the view's unapplied WAL transactions write, used by the
    // partition clip's gap check, see mergeGapsWithoutViewRows().
    private final LongList unappliedViewRowIntervals = new LongList();
    // Single-element active column list so mergeGapsWithoutViewRows() opens only the view's timestamp column.
    private final IntList viewTimestampColumnIndex = new IntList(1);
    // Parses a view's SQL for its bare select-list names, see publishBareNameSwitchAboveRefreshPosition(). Allocated on
    // first use.
    private SqlExecutionContextImpl bareNameParseContext;
    @TestOnly
    private long maxRunDurationNanos = MAX_RUN_DURATION_NANOS;
    @TestOnly
    private volatile Runnable onAllRowsRunningRefreshFloorPublishedForTesting;
    @TestOnly
    private volatile Runnable onBaseReaderSnapshotForTesting;
    @TestOnly
    private volatile Runnable onBatchCommittedForTesting;
    @TestOnly
    private volatile Runnable onBeforeCompileForTesting;
    @TestOnly
    private volatile Runnable onBeforeRefreshLockForTesting;
    @TestOnly
    private volatile Runnable onBeforeRunningRefreshFloorPublishForTesting;
    @TestOnly
    private volatile Runnable onCastErrorReplayForTesting;
    @TestOnly
    private volatile Runnable onFullRefreshDefinitionReadForTesting;
    @TestOnly
    private volatile Runnable onFullRefreshTerminalFailureForTesting;
    @TestOnly
    private volatile Runnable onHoldingLockForTesting;
    @TestOnly
    private volatile Runnable onInvalidationPublishedForTesting;
    @TestOnly
    private volatile Runnable onLowestBucketRunningRefreshFloorPublishedForTesting;
    @TestOnly
    private volatile Runnable onRefreshTaskDequeuedForTesting;
    @TestOnly
    private volatile Runnable onRunningRefreshFloorPublishedForTesting;

    public MatViewRefreshJob(int workerId, CairoEngine engine, int sharedQueryWorkerCount) {
        this(engine, sharedQueryWorkerCount);
    }

    public MatViewRefreshJob(CairoEngine engine, int sharedQueryWorkerCount) {
        this(engine, sharedQueryWorkerCount, engine.getMatViewStateStore(), null, false);
    }

    public MatViewRefreshJob(CairoEngine engine, int sharedQueryWorkerCount, @NotNull FiberRuntime fiberRuntime) {
        this(engine, sharedQueryWorkerCount, engine.getMatViewStateStore(), fiberRuntime, false);
    }

    @TestOnly
    public MatViewRefreshJob(CairoEngine engine, int sharedQueryWorkerCount, MatViewStateStore stateStore) {
        this(engine, sharedQueryWorkerCount, stateStore, null, false);
    }

    private MatViewRefreshJob(
            CairoEngine engine,
            int sharedQueryWorkerCount,
            MatViewStateStore stateStore,
            @Nullable FiberRuntime fiberRuntime,
            boolean isFiberExecutor
    ) {
        try {
            this.engine = engine;
            this.fiberRuntime = fiberRuntime;
            this.sharedQueryWorkerCount = sharedQueryWorkerCount;
            this.refreshSqlExecutionContext = new MatViewRefreshSqlExecutionContext(engine, sharedQueryWorkerCount);
            this.fiberTask = fiberRuntime != null && !isFiberExecutor
                    ? new FiberRefreshTask(engine, sharedQueryWorkerCount, stateStore, fiberRuntime)
                    : null;
            this.graph = engine.getDependentViewGraph();
            this.stateStore = stateStore;
            this.configuration = engine.getConfiguration();
            this.txnRangeLoader = new WalTxnRangeLoader(configuration);
            this.parquetDecoder = configuration.newParquetPartitionDecoder();
            this.parquetTimestampFinder = new ParquetTimestampFinder(parquetDecoder);
            this.microsecondClock = configuration.getMicrosecondClock();
            this.busyRetryTimeoutUs = configuration.getMatViewRefreshBusyRetryTimeout() * 1000;
            this.maxRefreshRetryAttempts = configuration.getMatViewRefreshBusyRetryLimit();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Estimates how many buckets are needed to contain a target number of rows.
     * <p>
     * Formula: bucketsForRows = (totalBuckets * targetRows) / tableRows
     * where totalBuckets = (partitionDuration / bucket) * partitionCount
     * <p>
     * An empty table returns {@code Long.MAX_VALUE}. Every query over it reads nothing, so the caller's
     * maximum refresh step alone sizes the step, and the refresh covers its range in as few queries as that
     * cap allows. This matters most for a passthrough view: the step counts buckets, and its bucket is one
     * microsecond.
     */
    // kept public for testing
    public static long estimateBucketsForRows(long targetRows, long tableRows, long bucket, long partitionDuration, int partitionCount) {
        if (partitionCount > 0 && tableRows > 0) {
            // totalBuckets = (partitionDuration / bucket) * partitionCount
            // bucketsForRows = totalBuckets * targetRows / tableRows
            // Reorder to avoid overflow: (partitionDuration * partitionCount * targetRows) / (bucket * tableRows)
            // Use double to handle large values without overflow
            final double totalBuckets = ((double) partitionDuration / bucket) * partitionCount;
            return Math.max(1, (long) ((totalBuckets * targetRows) / tableRows));
        }
        return Long.MAX_VALUE;
    }

    /**
     * Completes a {@link MatViewState#tryLock()} hold, then wakes any invalidation, full refresh or
     * incremental refresh that published its intent while losing the lock. Every lock-holder must
     * route its unlock through here -- including holders outside this class, such as the {@code REFRESH ... STATS} reset in
     * {@code SqlCompilerImpl} -- or a deferral landing during its hold freezes the view
     * valid-but-stale. The deliberate exceptions are the auth-refusal self-deferrals: {@code invalidateView}
     * routes through {@link #finalizeAndUnlock0} with the marker its refused mint attempt consumed, and
     * {@code fullRefresh} with the owner its refused pass carried, so the wake each would otherwise queue
     * cannot feed the refusal loop (see {@link #finalizeAndUnlock0}).
     * {@code shouldIncrementRefreshSeq} additionally bumps
     * {@link MatViewState#incrementRefreshSeq()}
     * before the unlock: incremental and full refresh tasks pass {@code true} when they finish, whether or
     * not they refreshed anything, so {@code MatViewTimerJob} can tell that the task it enqueued has left the
     * queue; the other holders pass {@code false}.
     */
    public static void finalizeAndUnlock(
            CairoEngine engine,
            MatViewStateStore stateStore,
            TableToken viewToken,
            MatViewState viewState,
            boolean shouldIncrementRefreshSeq
    ) {
        finalizeAndUnlock0(engine, stateStore, viewToken, viewState, shouldIncrementRefreshSeq, null, null);
    }

    /**
     * Returns why a view cannot be refreshed from the given base table, judging by the table's kind alone, or null
     * when it can: the base must be a WAL table or a materialized view, not a regular view or a live view.
     * REFRESH ... FULL and RESUME refuse such a base at the statement, and the FULL refresh job checks again before it
     * truncates.
     */
    public static @Nullable CharSequence getBaseTableKindRefusal(@NotNull TableToken viewToken, @NotNull TableToken baseTableToken) {
        if (!baseTableToken.isWal() || baseTableToken.isView() || baseTableToken.isLiveView()) {
            return "base table is not a WAL table or a materialized view [view=" + viewToken.getTableName()
                    + ", baseTable=" + baseTableToken.getTableName()
                    + "]; move the view to another base table with ALTER MATERIALIZED VIEW ... WITH BASE, or re-create the view";
        }
        return null;
    }

    /**
     * Returns why a view on a dependency loop cannot be refreshed, see
     * {@link DependentViewGraph#isOnDependencyLoop(MatViewDefinition)}. REFRESH ... FULL and RESUME refuse such a view
     * at the statement, and the FULL refresh job checks again before it truncates.
     */
    public static String getDependencyLoopRefusal(@NotNull TableToken viewToken, @NotNull CharSequence baseTableName) {
        return "materialized view is on a dependency loop [view=" + viewToken.getTableName()
                + ", baseTable=" + baseTableName
                + "]; move the view to another base table with ALTER MATERIALIZED VIEW ... WITH BASE";
    }

    /**
     * Returns why a view cannot be refreshed from the given base table, judging by the designated timestamp types
     * alone, or null when it can: the base table's must equal the view's. REFRESH ... FULL and RESUME refuse such a
     * base at the statement, after {@link #getBaseTableKindRefusal(TableToken, TableToken)}, and the FULL refresh job
     * checks again before it truncates.
     */
    public static @Nullable CharSequence getBaseTableTimestampRefusal(
            @NotNull TableToken viewToken,
            @NotNull TableToken baseTableToken,
            int viewTimestampType,
            int baseTableTimestampType
    ) {
        if (viewTimestampType != baseTableTimestampType) {
            return "base table designated timestamp type does not match the view's [view=" + viewToken.getTableName()
                    + ", baseTable=" + baseTableToken.getTableName()
                    + ", viewType=" + ColumnType.nameOf(viewTimestampType)
                    + ", baseTableType=" + ColumnType.nameOf(baseTableTimestampType)
                    + "]; move the view to another base table with ALTER MATERIALIZED VIEW ... WITH BASE, or re-create the view";
        }
        return null;
    }

    /**
     * Verifies that the recompiled view query still projects the view's schema, for a view whose SQL relies on
     * generated column names. Its record-to-row copier maps cursor columns onto view columns by position, so a
     * query that quietly changes shape would write each value into the neighbouring column. Refusing the refresh
     * here leaves the view invalid, which is what an operator can see and act on; a copy by position produces a
     * view that reports itself valid and holds garbage. A view whose SQL names its columns maps them by name
     * instead, see {@link MatViewColumnMapping}.
     * <p>
     * The column count must always match. On a view that dropped no column, column names are compared only when
     * the query has a wildcard in its top-level select list, for example {@code SELECT * FROM v} over a regular
     * view that ALTER VIEW can reorder: the expansion then decides which column lands at each position. Without a
     * wildcard the stored query text fixes what every column computes; versions before the explicit column name
     * rules stored a passthrough view's query with its wildcard expanded for that reason. CREATE now stores the
     * query as written, and a top-level wildcard over named columns names the view's columns, which refresh maps
     * by name.
     * <p>
     * The names can also differ in how the alias rules in effect name columns. QuestDB 8.x and
     * {@code cairo.sql.column.alias.expression.enabled=false} name {@code avg(price)} "avg" and a repeated
     * {@code sym} "sym1", the expression rules name them "avg(price)" and "sym_2", and only the expression
     * rules cut a long column reference to {@code cairo.sql.column.alias.generated.max.size}. A wildcard can
     * carry such names, as in {@code SELECT * FROM (SELECT ts, avg(price) FROM t SAMPLE BY 1d)}. So a column
     * fails the check only when its name belongs to a view column at a different position, which marks a
     * moved column. A name that matches no view column is copied by position: an alias the rules now
     * generate differently, or a column the source view renamed or replaced in place. A name can't tell the
     * latter from a redefinition of the column under its old name, which the check accepts as well. A
     * generated name that collides with another view column's name reads as a moved column. Comparing names
     * exactly would invalidate healthy views after an upgrade or a configuration change, and neither
     * REFRESH ... FULL nor any ALTER could repair them.
     * <p>
     * A view that dropped a column keeps the column's slot in its table: the check counts the view's columns, not
     * its slots, and the copier writes the query's i-th column into the view's i-th column, past the dropped slots,
     * see {@link MatViewColumnMapping}. There every query column must carry the name of the view column at its
     * position, under a wildcard or not. A SQL that ALTER ... AS checked follows the view's columns, but one that
     * CREATE stored follows the view's slots, which keep the dropped column and put a column added since last, and
     * a smaller {@code cairo.sql.column.alias.generated.max.size} at a restart can make such a SQL copy by
     * position. The counts cannot tell the two apart, and copied onto the view's columns, the latter would shift
     * every value past the dropped slot into the neighbouring column.
     * <p>
     * Column types are left to the copier, which converts between them.
     *
     * @throws CairoException if the query no longer matches the view schema
     */
    public static void validateViewSchema(
            TableToken viewToken,
            RecordMetadata queryMetadata,
            RecordMetadata viewMetadata,
            boolean hasTopLevelProjectionWildcard
    ) {
        final int queryColumnCount = queryMetadata.getColumnCount();
        final int viewColumnCount = TableUtils.compressColumnCount(viewMetadata);
        if (queryColumnCount != viewColumnCount) {
            throw CairoException.nonCritical()
                    .put("materialized view query does not match view schema [view=").put(viewToken.getTableName())
                    .put(", queryColumnCount=").put(queryColumnCount)
                    .put(", viewColumnCount=").put(viewColumnCount)
                    .put(']');
        }
        final boolean hasDroppedColumn = viewColumnCount != viewMetadata.getColumnCount();
        if (!hasTopLevelProjectionWildcard && !hasDroppedColumn) {
            return;
        }
        for (int i = 0, viewColumnIndex = -1; i < viewColumnCount; i++) {
            viewColumnIndex = MatViewColumnMapping.nextViewColumnIndex(viewMetadata, viewColumnIndex);
            final CharSequence queryColumnName = queryMetadata.getColumnName(i);
            final CharSequence viewColumnName = viewMetadata.getColumnName(viewColumnIndex);
            if (Chars.equalsIgnoreCase(queryColumnName, viewColumnName)) {
                continue;
            }
            if (hasDroppedColumn || viewMetadata.getColumnIndexQuiet(queryColumnName) > -1) {
                throw CairoException.nonCritical()
                        .put("materialized view query does not match view schema [view=").put(viewToken.getTableName())
                        .put(", columnIndex=").put(i)
                        .put(", queryColumn=").put(queryColumnName)
                        .put(", viewColumn=").put(viewColumnName)
                        .put(']');
            }
            LOG.info().$("materialized view column name differs from query column name, copying by position [view=")
                    .$(viewToken)
                    .$(", columnIndex=").$(i)
                    .$(", queryColumn=").$safe(queryColumnName)
                    .$(", viewColumn=").$safe(viewColumnName)
                    .I$();
        }
    }

    @Override
    public Job cloneInstance() {
        final FiberRuntime runtime = fiberRuntime;
        return runtime != null
                ? new MatViewRefreshJob(engine, sharedQueryWorkerCount, runtime)
                : new MatViewRefreshJob(engine, sharedQueryWorkerCount);
    }

    @Override
    public void close() {
        LOG.debug().$("materialized view refresh job closing").$();
        Misc.free(fiberTask);
        Misc.free(refreshSqlExecutionContext);
        Misc.free(txnRangeLoader);
        Misc.free(parquetTimestampFinder);
        Misc.free(parquetDecoder);
        bareNameParseContext = Misc.free(bareNameParseContext);
    }

    @Override
    public void closeInstance() {
        close();
    }

    @Override
    public boolean run(@NotNull WorkerContext workerContext) {
        return processNotifications();
    }

    /**
     * Test seam: the batch bound in {@link #processNotifications()} measures real elapsed time, which
     * no test can afford to spend. Lowering the budget makes the time bound reachable; raising it
     * suppresses it, leaving the task count bound in charge.
     */
    @TestOnly
    public void setMaxRunDurationForTesting(long maxRunDurationNanos) {
        this.maxRunDurationNanos = maxRunDurationNanos;
    }

    /**
     * Test seam: runs when a full refresh that read a definition without REFRESH LIMIT has published its running
     * refresh floor below every row, right before it reads the definition again, which decides its truncate. A test
     * can add a REFRESH LIMIT here, which the refresh then runs under, without a truncate. Persistent: fires on every
     * pass until reset.
     */
    @TestOnly
    public void setOnAllRowsRunningRefreshFloorPublishedForTesting(Runnable onAllRowsRunningRefreshFloorPublishedForTesting) {
        this.onAllRowsRunningRefreshFloorPublishedForTesting = onAllRowsRunningRefreshFloorPublishedForTesting;
    }

    /**
     * Test seam: runs after a full refresh fixes its base-table reader snapshot but before it resets
     * the view state. A test can apply a newer base transaction here to pin snapshot ownership.
     * Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnBaseReaderSnapshotForTesting(Runnable onBaseReaderSnapshotForTesting) {
        this.onBaseReaderSnapshotForTesting = onBaseReaderSnapshotForTesting;
    }

    /**
     * Test seam: runs after insertAsSelect() commits a batch that is not the refresh's last, before it writes the
     * next row. A test can change the view's schema here, as another writer of the view would between two batch
     * commits of a running refresh. Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnBatchCommittedForTesting(Runnable onBatchCommittedForTesting) {
        this.onBatchCommittedForTesting = onBatchCommittedForTesting;
    }

    /**
     * Test seam: runs when insertAsSelect() is about to compile the view's SQL, after the refresh fixed its base
     * reader and before it checks for a pending invalidation. A test can apply a base column change here, as the
     * WAL apply job would between the reader's snapshot and the compile. Persistent: fires on every pass until
     * reset.
     */
    @TestOnly
    public void setOnBeforeCompileForTesting(Runnable onBeforeCompileForTesting) {
        this.onBeforeCompileForTesting = onBeforeCompileForTesting;
    }

    /**
     * Test seam: runs after an incremental refresh, a range refresh or a refresh-intervals update has read
     * the view's state and before it tries the view lock. A test can change that state here, as a lock
     * holder releasing in that window would. Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnBeforeRefreshLockForTesting(Runnable onBeforeRefreshLockForTesting) {
        this.onBeforeRefreshLockForTesting = onBeforeRefreshLockForTesting;
    }

    /**
     * Test seam: runs when a refresh under REFRESH LIMIT that can replace a bucket has taken its base
     * snapshot and computed its frozen-zone boundary floor, right before it publishes the floor as the
     * view's running refresh floor, and when a refresh other than a user REFRESH ... RANGE planned under a
     * definition without REFRESH LIMIT, right before it publishes the floor of its lowest bucket. A test
     * can commit a backfill here, which the floor does not cap yet. Persistent: fires on every pass until
     * reset.
     */
    @TestOnly
    public void setOnBeforeRunningRefreshFloorPublishForTesting(Runnable onBeforeRunningRefreshFloorPublishForTesting) {
        this.onBeforeRunningRefreshFloorPublishForTesting = onBeforeRunningRefreshFloorPublishForTesting;
    }

    /**
     * Test seam: runs when insertAsSelect() is about to replay a row that failed with a value conversion error, to
     * name the column. A test can throw here, as a replay that fails would. Persistent: fires on every replay until
     * reset.
     */
    @TestOnly
    public void setOnCastErrorReplayForTesting(Runnable onCastErrorReplayForTesting) {
        this.onCastErrorReplayForTesting = onCastErrorReplayForTesting;
    }

    /**
     * Test seam: runs when a full refresh has read the view's definition after its check of the view's WAL, and before
     * it opens its base table reader. A test can run ALTER MATERIALIZED VIEW ... AS and base commits here, as other
     * threads would in that window. Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnFullRefreshDefinitionReadForTesting(Runnable onFullRefreshDefinitionReadForTesting) {
        this.onFullRefreshDefinitionReadForTesting = onFullRefreshDefinitionReadForTesting;
    }

    /**
     * Test seam: runs after full refresh records a missing-base failure but before it releases the
     * view latch. Tests use it to stop a broken self-requeue deterministically.
     * Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnFullRefreshTerminalFailureForTesting(Runnable onFullRefreshTerminalFailureForTesting) {
        this.onFullRefreshTerminalFailureForTesting = onFullRefreshTerminalFailureForTesting;
    }

    /**
     * Test seam: runs while a lock-holder (a refresh, or {@code invalidateView} itself) holds the view lock,
     * letting a test mark the view pending mid-hold exactly as a losing concurrent {@code invalidateView}
     * would, so the holder's completion must finalize it. Production never sets it and {@code cloneInstance}
     * does not copy it, so pool workers read {@code null}; {@code volatile} only matches the house seam idiom.
     * Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnHoldingLockForTesting(Runnable onHoldingLockForTesting) {
        this.onHoldingLockForTesting = onHoldingLockForTesting;
    }

    /**
     * Test seam: runs once after an invalidation publishes its marker but before it attempts the view latch.
     * Tests use it to let a concurrent full refresh consume a covered marker before the publisher locks.
     * One-shot: the seam clears itself before firing.
     */
    @TestOnly
    public void setOnInvalidationPublishedForTesting(Runnable onInvalidationPublishedForTesting) {
        this.onInvalidationPublishedForTesting = onInvalidationPublishedForTesting;
    }

    /**
     * Test seam: runs when an incremental or period refresh that planned under a definition without REFRESH LIMIT has
     * published the floor of its lowest bucket as its running refresh floor, right before it reads the definition
     * again. A test can add a REFRESH LIMIT here, under which the refresh then plans again. Persistent: fires on every
     * pass until reset.
     */
    @TestOnly
    public void setOnLowestBucketRunningRefreshFloorPublishedForTesting(Runnable onLowestBucketRunningRefreshFloorPublishedForTesting) {
        this.onLowestBucketRunningRefreshFloorPublishedForTesting = onLowestBucketRunningRefreshFloorPublishedForTesting;
    }

    /**
     * Test seam: runs once for each task a pass takes on, before the task executes. A yield dequeues
     * nothing and so does not fire it; the pass that dequeues and executes the task does.
     * Tests use it to put a deterministic upper bound on self-republishing contender paths.
     * Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnRefreshTaskDequeuedForTesting(Runnable onRefreshTaskDequeuedForTesting) {
        this.onRefreshTaskDequeuedForTesting = onRefreshTaskDequeuedForTesting;
    }

    /**
     * Test seam: runs right after a refresh under REFRESH LIMIT published its running refresh floor, before it
     * reads the view's accepted-backfill frontier. A test can commit a backfill here, which the floor caps but
     * the refresh's range does not see. Persistent: fires on every pass until reset.
     */
    @TestOnly
    public void setOnRunningRefreshFloorPublishedForTesting(Runnable onRunningRefreshFloorPublishedForTesting) {
        this.onRunningRefreshFloorPublishedForTesting = onRunningRefreshFloorPublishedForTesting;
    }

    private static long approxStepDuration(long step, long approxBucketSize) {
        try {
            return Math.multiplyExact(step, approxBucketSize);
        } catch (ArithmeticException ignore) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Fills {@code out} with one step per cached interval (cluster): the
     * smaller of {@code naturalStep} and the cluster's width in buckets.
     * <p>
     * Goes together with {@link #clusterIntervals}: each list entry is one
     * cluster after auto-tuning. A per-cluster step lets the iterator fit
     * each step-group inside a single cluster -- a narrow cluster does not
     * shrink the step on wider clusters, and a wide cluster does not enlarge
     * the step on narrow ones. The iterator's gap-skip then excises the gaps
     * between clusters without dragging unchanged buckets into the cursor's
     * scan range.
     * <p>
     * On overflow or malformed entries the per-cluster step falls back to
     * {@code naturalStep} for that cluster.
     */
    // kept public for testing
    public static void computePerClusterSteps(
            @Nullable LongList intervals,
            long approxBucketSize,
            long naturalStep,
            @NotNull LongList out
    ) {
        out.clear();
        if (intervals == null || intervals.size() < 2) {
            return;
        }
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            if (approxBucketSize <= 0) {
                out.add(naturalStep);
                continue;
            }
            final long widthTsUnits;
            try {
                widthTsUnits = Math.subtractExact(intervals.getQuick(i + 1), intervals.getQuick(i));
            } catch (ArithmeticException overflow) {
                // Pathological interval spans almost the full long range; we
                // can't say anything useful about its width, fall back to
                // naturalStep so the iterator at least makes progress.
                out.add(naturalStep);
                continue;
            }
            if (widthTsUnits < 0) {
                // Malformed (hi < lo) -- be defensive, fall back to naturalStep.
                out.add(naturalStep);
                continue;
            }
            final long widthBuckets = Math.max(1, widthTsUnits / approxBucketSize + 1);
            out.add(Math.min(naturalStep, widthBuckets));
        }
    }

    /**
     * Copies {@code src} into {@code dst} and merges adjacent intervals when the
     * timestamp gap between them is cheaper to scan than to pay for an extra
     * REPLACE_RANGE commit. {@code gapThresholdTsUnits} comes from
     * {@link MatViewState#getCommitGapThresholdTsUnits()} and represents the
     * gap-width below which merging beats splitting; it is derived from the
     * rolling commit and per-unit scan latencies the refresh job records on
     * every iteration. The unit is the base table's timestamp resolution
     * (microseconds for TIMESTAMP, nanoseconds for TIMESTAMP_NS) and is
     * consistent with the cached interval values. A threshold of 0 means
     * gap-based merging is disabled (the cost model has determined that a
     * fresh commit is cheaper than scanning a single ts unit of gap); only
     * the {@code maxClusters} safety cap can still fold intervals together.
     * <p>
     * {@code src} must be sorted and disjoint on entry (as produced by
     * {@link IntervalUtils#unionInPlace}); on return {@code dst} is also sorted
     * and disjoint with at most {@code maxClusters} entries. {@code src} is not
     * mutated -- the separate destination is required so that the cached union
     * of unprocessed WAL ranges (a live {@link MatViewState#getRefreshIntervals()}
     * reference) stays loss-free across refresh retries and restarts.
     *
     * @return number of clusters in the final list (i.e. {@code dst.size() / 2}).
     */
    // kept public for testing
    public static int clusterIntervals(
            @NotNull LongList src,
            @NotNull LongList dst,
            long gapThresholdTsUnits,
            int maxClusters
    ) {
        return clusterIntervals(src, dst, gapThresholdTsUnits, maxClusters, null);
    }

    /**
     * Variant of {@link #clusterIntervals(LongList, LongList, long, int)} that never merges two adjacent intervals
     * {@code [prevLo, prevHi]} and {@code [lo, hi]} when a sorted exclusive boundary timestamp {@code b} in
     * {@code barriers} satisfies {@code prevHi < b <= lo}, even if the gap is below {@code gapThresholdTsUnits} or
     * {@code maxClusters} has been reached.
     */
    // kept public for testing
    public static int clusterIntervals(
            @NotNull LongList src,
            @NotNull LongList dst,
            long gapThresholdTsUnits,
            int maxClusters,
            @Nullable LongList barriers
    ) {
        dst.clear();
        dst.addAll(src);
        final int initialSize = dst.size();
        if (initialSize <= 2) {
            return initialSize / 2;
        }
        assert (initialSize & 1) == 0 : "intervals must contain [lo, hi] pairs";
        if (maxClusters < 1) {
            maxClusters = 1;
        }
        if (gapThresholdTsUnits < 0) {
            gapThresholdTsUnits = 0;
        }
        int write = 2;
        long prevHi = dst.getQuick(1);
        int barrierIndex = 0;
        final int barrierCount = barriers != null ? barriers.size() : 0;
        for (int read = 2; read < initialSize; read += 2) {
            final long lo = dst.getQuick(read);
            final long hi = dst.getQuick(read + 1);
            assert lo >= prevHi : "intervals must be sorted and disjoint";
            boolean isBarrierCrossed = false;
            if (barrierIndex < barrierCount) {
                while (barrierIndex < barrierCount && barriers.getQuick(barrierIndex) <= prevHi) {
                    barrierIndex++;
                }
                isBarrierCrossed = barrierIndex < barrierCount && barriers.getQuick(barrierIndex) <= lo;
            }
            boolean isMergeable = false;
            if (!isBarrierCrossed) {
                // Compute gap via subtractExact; a positive gap that overflows is
                // by definition larger than any possible threshold, so we treat
                // it as not mergeable.
                try {
                    final long gapTsUnits = Math.subtractExact(lo, prevHi);
                    isMergeable = gapTsUnits < gapThresholdTsUnits;
                } catch (ArithmeticException overflow) {
                    isMergeable = false;
                }
                // Force a merge if we've already produced maxClusters clusters --
                // the safety cap prevents pathological refreshes from producing
                // hundreds of tiny commits.
                if (!isMergeable && (write / 2) >= maxClusters) {
                    isMergeable = true;
                }
            }
            if (isMergeable) {
                if (hi > prevHi) {
                    dst.setQuick(write - 1, hi);
                    prevHi = hi;
                }
            } else {
                dst.setQuick(write, lo);
                dst.setQuick(write + 1, hi);
                write += 2;
                prevHi = hi;
            }
        }
        dst.setPos(write);
        return write / 2;
    }

    // Returns the query column that refresh writes into the view's designated timestamp: the column of the timestamp's
    // name, designated or not. Only a positional copy finds none: validateViewSchema() accepts a column whose name
    // changed in place, so the alias rules in effect may name the timestamp differently from the view, and the copier
    // maps columns by position, as this lookup does then. It takes the timestamp's slot for its position, which the
    // slot of a column dropped before the timestamp would shift; but on a view that dropped a column,
    // validateViewSchema() requires the timestamp's name at its position, so the lookup never gets there. Fails the
    // refresh when the column's type is not the view's timestamp type, which would fail every refresh.
    private static int findQueryTimestampIndex(RecordMetadata queryMetadata, WalWriter walWriter, TableToken viewToken) {
        final RecordMetadata viewMetadata = walWriter.getMetadata();
        final int viewTimestampIndex = viewMetadata.getTimestampIndex();
        final CharSequence timestampName = viewMetadata.getColumnName(viewTimestampIndex);
        final int queryTimestampIndex = queryMetadata.getColumnIndexQuiet(timestampName);
        if (queryTimestampIndex < 0) {
            final int queryColumnType = queryMetadata.getColumnType(viewTimestampIndex);
            if (queryColumnType != viewMetadata.getColumnType(viewTimestampIndex)) {
                throw CairoException.nonCritical()
                        .put("materialized view query does not match view schema [view=").put(viewToken.getTableName())
                        .put(", timestampColumn=").put(timestampName)
                        .put(", queryColumnType=").put(ColumnType.nameOf(queryColumnType))
                        .put(']');
            }
            return viewTimestampIndex;
        }
        final int timestampType = queryMetadata.getColumnType(queryTimestampIndex);
        if (timestampType != viewMetadata.getTimestampType()) {
            throw CairoException.nonCritical().put("timestamp type mismatch between materialized view and query [view=")
                    .put(ColumnType.nameOf(viewMetadata.getTimestampType()))
                    .put(", query=")
                    .put(ColumnType.nameOf(timestampType))
                    .put(']');
        }
        return queryTimestampIndex;
    }

    /**
     * Estimates how many buckets are needed to contain a target number of rows.
     */
    private static long estimateBucketsForRows(long targetRows, @NotNull TimestampDriver driver, @NotNull TableReader baseTableReader, long bucket) {
        final long tableRows = baseTableReader.size();
        final long partitionDuration = driver.approxPartitionDuration(baseTableReader.getPartitionedBy());
        final int partitionCount = baseTableReader.getPartitionCount();
        return estimateBucketsForRows(targetRows, tableRows, bucket, partitionDuration, partitionCount);
    }

    /**
     * The worker behind {@link #finalizeAndUnlock}. {@code suppressedInvalidationMarker} is
     * {@code invalidateView}'s auth-refusal self-deferral: the holder that just refused IS the wake-up
     * this post-release read would queue, and with the writer refusal sticky while the engine still
     * reports writable (the enterprise demote TOCTOU), re-queueing it makes the refresh worker drain
     * and re-queue the same INVALIDATE forever. Publications CAS-replace the marker object, so identity
     * proves nothing newer published during the hold and the retained marker waits for
     * out-of-band redelivery (a later lock-holder's handoff, RESUME WAL, or a fresh request).
     * A marker that changed since the refusal is a fresh publication and wakes
     * normally: the woken retry publishes its own marker, refuses, matches identity, and stops, so
     * convergence is bounded by real publications.
     * <p>
     * {@code suppressedFullRefreshOwner} is the same self-deferral for {@code fullRefresh}'s
     * auth-refusal: the refused holder's own owner rides the marker, and waking it re-queues the very
     * task that just refused. Owners are identity objects minted per publication
     * ({@link MatViewState#markAsPendingFullRefreshAndGetOwner()}), so a matching identity proves no
     * newer FULL request published during the hold; a mismatch is a fresh request and wakes normally.
     * An INVALIDATE holder never suppresses the owner facet (it passes {@code null}) -- an owner riding
     * its refused marker published before the refusal and still relies on that wake.
     * <p>
     * A full refresh task that lost the lock during the hold leaves a handoff on the view
     * ({@link #tryLockForFullRefresh}). The release claims it before it reads the marker and then wakes the
     * pending owner with no suppression: the dropped task may be the very re-enqueue that the holder made
     * for its suppressed owner (a deferral or the rename branch), so the wake is that owner's only delivery.
     */
    private static void finalizeAndUnlock0(
            CairoEngine engine,
            MatViewStateStore stateStore,
            TableToken viewToken,
            MatViewState viewState,
            boolean shouldIncrementRefreshSeq,
            @Nullable Object suppressedInvalidationMarker,
            @Nullable Object suppressedFullRefreshOwner
    ) {
        assert viewState.isLocked() : "finalizeAndUnlock requires the caller to hold the view latch";
        try {
            if (shouldIncrementRefreshSeq) {
                viewState.incrementRefreshSeq();
            }
        } finally {
            unlockAndTryClose(viewState);
        }

        if (viewState.isDropped() || viewState.isClosed()) {
            return;
        }
        // The invalidator publishes the marker before attempting the latch. Consequently either it
        // acquires the released latch itself, or this post-release read observes its publication and
        // wakes one authoritative retry. Keep the marker until the operation succeeds: queue growth can
        // throw, and clearing before publication would turn a recoverable OOM into silent stale data.
        // A read-only node keeps its markers for promote-time recovery and wakes none of them.
        //
        // The release claims the full refresh handoff before it reads the marker. The loser publishes its owner
        // before its handoff, so a claimed handoff guarantees that the read below observes that owner, or a
        // newer marker state from a later publication or from a holder that finished the owner.
        //
        // The incremental wake runs on a read-only node too. A demote that the node refuses after it has
        // turned read-only keeps the refresh queue and the view states, and no promote rebuilds them, so a
        // request left on the view would wait for some later lock holder. MatViewTimerJob waits for the
        // refresh sequence to move, so a timer view would stop refreshing. The woken task runs while the
        // node is read-only or after it is writable again. A refused one finishes through
        // finalizeAndUnlock, which increments the sequence, and its refusal is not re-enqueued, so the
        // demote's quiesce drain stays finite. After a demote completes, the store is the no-op one and
        // the wake enqueues nothing.
        final boolean isFullRefreshHandoffClaimed = viewState.claimPendingFullRefreshHandoff();
        final Object pendingMarker = engine.isReadOnlyMode() ? null : viewState.getPendingInvalidationMarker();
        Throwable markerWakeFailure = null;
        try {
            if (pendingMarker != null) {
                wakePendingMarker(
                        engine,
                        stateStore,
                        viewToken,
                        viewState,
                        pendingMarker,
                        suppressedInvalidationMarker,
                        isFullRefreshHandoffClaimed ? null : suppressedFullRefreshOwner
                );
            }
        } catch (Throwable th) {
            markerWakeFailure = th;
            throw th;
        } finally {
            // The incremental wake runs even when the marker wake throws. Each wake records a retry for
            // whatever it could not deliver before it throws, so when both throw, no work is lost, and
            // the incremental wake's failure carries the marker wake's as a suppressed exception. The
            // identity check covers a thread-local exception instance that both wakes throw.
            try {
                wakePendingIncrementalRefresh(engine, stateStore, viewToken, viewState);
            } catch (Throwable th) {
                if (markerWakeFailure != null && markerWakeFailure != th) {
                    th.addSuppressed(markerWakeFailure);
                }
                throw th;
            } finally {
                // The parked range refreshes go on the queue after the INVALIDATE that the marker wake enqueued,
                // see parkRangeRefresh(). The wake throws only on a defect, which then replaces a wake failure
                // above.
                wakeParkedRangeRefreshes(stateStore, viewToken, viewState);
            }
        }
    }

    private static void intersectIntervals(LongList intervals, long lo, long hi) {
        if (intervals != null && intervals.size() > 0) {
            intervals.add(lo, hi);
            IntervalUtils.intersectInPlace(intervals, intervals.size() - 2);
        }
    }

    // A refresh that fixed its base reader, or is about to compile the view's SQL, stops without writing when an
    // invalidation is pending. The bare-name guard publishes it before the base column change it guards against
    // applies, so a reader that sees the change, and the compile that reads the base through it, would read a bare
    // name of the view's SQL the other way than the rows the view holds. A refresh whose reader predates the change
    // could still write correct rows, but it stops too, as the view goes invalid anyway. The release of the view
    // lock wakes the invalidation, which marks the view invalid.
    private static boolean isInvalidationPublished(MatViewState viewState, boolean isCompiling) {
        if (viewState.hasPendingInvalidationReason()) {
            LOG.info().$("materialized view invalidation is pending, ending refresh without writing [view=")
                    .$(viewState.getViewDefinition().getMatViewToken())
                    .$(", stage=").$(isCompiling ? "compile" : "reader")
                    .I$();
            return true;
        }
        return false;
    }

    // Debug, since the refresh of a base commit comes back until the base table's reader reaches it.
    private static void logBaseTableCatchingUp(TableToken viewToken, MatViewState viewState, TableReader baseTableReader, String refreshKind) {
        LOG.debug().$("skipping materialized view refresh, base table has not applied the transactions the view holds [view=").$(viewToken)
                .$(", baseTable=").$(baseTableReader.getTableToken())
                .$(", refresh=").$(refreshKind)
                .$(", viewBaseTxn=").$(viewState.getLastRefreshBaseTxn())
                .$(", appliedBaseTxn=").$(baseTableReader.getSeqTxn())
                .I$();
    }

    // Logs that a refresh waits for a pending definition, once per definition event, whichever refresh meets it first.
    private static void logDefinitionWait(TableToken viewToken, MatViewState viewState, String refreshKind) {
        if (viewState.claimDefinitionWaitLog()) {
            LOG.info().$("materialized view definition is not applied yet, refresh waits for it [view=").$(viewToken)
                    .$(", definitionSeqTxn=").$(viewState.getPendingDefinitionSeqTxn())
                    .$(", refresh=").$(refreshKind)
                    .I$();
        }
    }

    // Whether a base table range that an ATTACH PARTITION or an UPDATE changed goes into the view's cache: a valid
    // view's, even while an invalidation is pending, whose invalidation then persists the cache, the range included, as
    // the backlog the view starts with, and an invalid view's while its backlog is tracked.
    private static boolean isRefreshRangeAccepted(MatViewState viewState) {
        return !viewState.isInvalid() || viewState.hasTrackedBacklog();
    }

    // Whether a pending invalidation, rather than the view's invalid or dropped state, stops an incremental refresh of
    // the view, see requestRefreshAfterInvalidation(). The caller holds the view lock, which every holder that clears
    // the marker takes, so the marker that stopped the refresh is still pending here.
    private static boolean isStoppedByPendingInvalidation(MatViewState viewState) {
        return viewState.hasPendingInvalidationReason() && !viewState.isInvalid() && !viewState.isDropped();
    }

    // Recognizes the "table is suspended" refusal that CairoEngine.getWalWriter raises for a hard-suspended
    // view when cairo.wal.apply.suspended.write.denied is on. It backstops the up-front isViewWriteSuspended
    // gate: a view can be suspended in the narrow window between that gate and the getWalWriter acquire, in
    // which case the throw lands in the refresh path's outer catch. The refresh job must treat it as a skip
    // (leave the view valid, do not re-enqueue) rather than a refresh failure -- invalidating a suspended
    // view is wrong (resume recovers it) and re-enqueueing would busy-loop the worker until resume. For the task
    // that adds a base table range to a view's cache, the refusal is the gate itself, and it loses the range, see
    // loseRangeOfSuspendedView(), unless the range reached the cache.
    private static boolean isTableSuspendedError(Throwable th) {
        return th instanceof CairoException ce && ce.isTableSuspended();
    }

    /**
     * Parks a user's REFRESH ... RANGE that a pending invalidation stopped on the view, for the next release of the
     * view lock to enqueue again ({@link #wakeParkedRangeRefreshes}). The invalidation can leave the view valid: the
     * INVALIDATE handler declines a view that never completed a refresh, and a FULL refresh whose base snapshot covers
     * the invalidation consumes it. No incremental refresh recomputes the user's range, so without the park the range
     * refresh would be lost after its statement succeeded, and with it, for example, the rebuild of a view partition
     * that ALTER MATERIALIZED VIEW ... DROP PARTITION removed. Whoever settles the invalidation holds the view lock,
     * and its release enqueues the range refresh, which runs on a valid view and finishes without writing on an
     * invalid one.
     * <p>
     * As for an incremental refresh ({@link #requestRefreshAfterInvalidation}), a range refresh that holds the lock
     * leaves the range to its own release, which wakes the invalidation too, and one that stopped before the lock reads
     * the marker again after the park and enqueues the range itself when the invalidation was settled meanwhile. A range
     * refresh that stops before the lock takes no lock and wakes nothing, so it does not cycle with an invalidation
     * that stays pending, as on a read-only node or a suspended view: it waits parked for the release that follows
     * the settle.
     */
    private static void parkRangeRefresh(
            MatViewStateStore stateStore,
            TableToken viewToken,
            MatViewState viewState,
            long rangeFrom,
            long rangeTo,
            boolean isLockHeld
    ) {
        final TimestampDriver driver = viewState.getViewDefinition().getBaseTableTimestampDriver();
        LOG.info().$("materialized view invalidation is pending, range refresh waits for it [view=").$(viewToken)
                .$(", from=").$ts(driver, rangeFrom)
                .$(", to=").$ts(driver, rangeTo)
                .I$();
        viewState.parkRangeRefresh(rangeFrom, rangeTo);
        if (!isLockHeld && !viewState.hasPendingInvalidationReason()) {
            wakeParkedRangeRefreshes(stateStore, viewToken, viewState);
        }
    }

    // insertAsSelect() ran the refresh to its end. A user RANGE that succeeds clears the error of the one that failed
    // before it.
    private static void refreshSucceeded(MatViewState viewState, int failureMode) {
        if (failureMode == FAILURE_MODE_USER_RANGE) {
            viewState.rangeRefreshSucceeded();
        }
    }

    /**
     * Leaves the run of an incremental refresh that a pending invalidation stopped on the view, as a refresh that
     * loses the lock does ({@link #tryLockForIncrementalRefresh}). The invalidation can leave the view valid: the
     * INVALIDATE handler declines a view that never completed a refresh, and a FULL refresh whose base snapshot
     * covers the invalidation consumes it. Without the request, the view would then lack the base commits whose
     * refresh the invalidation stopped until the base commits again. Whoever settles the invalidation holds the view
     * lock, and its release wakes the request ({@link #wakePendingIncrementalRefresh}), which runs as a refresh that
     * finishes without refreshing when the view went invalid.
     * <p>
     * A refresh that holds the lock leaves the request to its own release, whose wake meets the invalidation again
     * while it is pending. One that stopped before it took the lock reads the marker again after the request: either
     * that read sees the invalidation settled, and the refresh wakes the request itself, or the settler's release
     * reads the request.
     */
    private static void requestRefreshAfterInvalidation(
            CairoEngine engine,
            MatViewStateStore stateStore,
            TableToken viewToken,
            MatViewState viewState,
            boolean isLockHeld
    ) {
        viewState.requestPendingIncrementalRefresh();
        if (!isLockHeld && !viewState.hasPendingInvalidationReason()) {
            wakePendingIncrementalRefresh(engine, stateStore, viewToken, viewState);
        }
    }

    // A view-scoped incremental refresh task that finishes without refreshing still increments the view's
    // refresh sequence, so MatViewTimerJob sees that the task it enqueued has left the queue and enqueues the
    // next one on its next firing.
    private static boolean skipIncrementalRefresh(MatViewState viewState) {
        viewState.incrementRefreshSeq();
        return false;
    }

    /**
     * Takes the view lock for a full refresh, or leaves the delivery of the task's owner to the lock holder.
     * A full refresh that loses the lock publishes a handoff on the view and tries the lock once more. When
     * the second attempt fails too, a holder still has the lock, and its release claims the handoff and
     * enqueues the pending owner ({@link #finalizeAndUnlock0}), so the caller drops its task. The release
     * enqueues the owner even when the holder suppressed its own wake: a full refresh that defers re-enqueues
     * its owner while it still holds the lock, and that re-enqueued task is the one a second worker can
     * dequeue and lose here.
     * <p>
     * The handoff goes out only after a lost attempt. Once the caller holds the lock, whichever attempt won,
     * it claims every handoff on the view: its own after a second-attempt win, and any that another loser
     * published before the claim. A loser publishes its owner before its handoff, so the winner's rebuild,
     * which starts after the claim, covers each claimed request. While the winner's owner is still the
     * pending owner, the winner runs that owner itself and clears it unless it defers. When a loser published
     * a newer owner, the winner clears only its own, and on a writable node its release wakes the newer one:
     * the release suppresses at most the winner's own owner.
     */
    private static boolean tryLockForFullRefresh(MatViewState viewState) {
        if (viewState.tryLock()) {
            return true;
        }
        viewState.requestPendingFullRefreshHandoff();
        return viewState.tryLock();
    }

    /**
     * Takes the view lock for an incremental refresh, or leaves the refresh to the lock holder. A refresh
     * that loses the lock records its request on the view and tries the lock once more. When the second
     * attempt fails too, a holder still has the lock, and its release claims the request and enqueues one
     * incremental refresh ({@link #wakePendingIncrementalRefresh}), so the caller drops its task. A long hold,
     * such as a row-expiry cleanup sweep, then leaves the refresh workers idle: none of them takes the task
     * back from the queue while the holder works, and the refreshes that lost the lock during the hold
     * collapse into the one the release enqueues.
     * <p>
     * The request goes out only after a lost attempt, so a refresh that takes the lock outright never asks
     * for another run of itself. One that wins on its second attempt claims its own request, along with any
     * other, once it holds the lock ({@link #lockForIncrementalRefresh}).
     */
    private static boolean tryLockForIncrementalRefresh(MatViewState viewState) {
        if (viewState.tryLock()) {
            return true;
        }
        viewState.requestPendingIncrementalRefresh();
        return viewState.tryLock();
    }

    private static void unionIntervals(LongList intervals, long lo, long hi) {
        if (intervals != null) {
            intervals.add(lo, hi);
            IntervalUtils.unionInPlace(intervals, intervals.size() - 2);
        }
    }

    // Shared unlock tail for every latch hold: the tryCloseIf* calls free the parked cursor factory
    // when a teardown (close/drop) raced this hold and lost the latch to it.
    private static void unlockAndTryClose(MatViewState viewState) {
        viewState.unlock();
        viewState.tryCloseIfDropped();
        viewState.tryCloseIfClosed();
    }

    // Enqueues the range refreshes that parkRangeRefresh() parked on the view. A queue growth failure (OutOfMemoryError)
    // keeps the ranges it did not deliver parked for the next release of the view lock, so the wake logs it and does
    // not rethrow it. Any other throwable is a defect, and the wake rethrows it.
    private static void wakeParkedRangeRefreshes(MatViewStateStore stateStore, TableToken viewToken, MatViewState viewState) {
        try {
            viewState.enqueueParkedRangeRefreshes(stateStore, viewToken);
        } catch (OutOfMemoryError e) {
            LOG.error().$("could not enqueue range refresh, the next release of the view lock delivers it [view=").$(viewToken)
                    .$(", ex=").$(e)
                    .I$();
        }
    }

    // An incremental refresh that lost the lock during this hold published its request before its final
    // lock attempt (see tryLockForIncrementalRefresh). Either that attempt won, or this post-release read
    // observes the request and enqueues the refresh the loser left behind.
    //
    // On a failed enqueue the wake records the request for the store's retry scan, which delivers the
    // refresh from there, so the wake logs a queue growth failure (OutOfMemoryError) and does not rethrow
    // it. Any other throwable is a defect, and the wake rethrows it.
    private static void wakePendingIncrementalRefresh(
            CairoEngine engine,
            MatViewStateStore stateStore,
            TableToken viewToken,
            MatViewState viewState
    ) {
        if (viewState.claimPendingIncrementalRefresh()) {
            try {
                stateStore.enqueueIncrementalRefresh(viewToken);
            } catch (Throwable th) {
                engine.getMatViewStateStore().requestPendingIncrementalRefreshReenqueue(viewState);
                if (!(th instanceof OutOfMemoryError)) {
                    throw th;
                }
                LOG.error().$("could not enqueue incremental refresh, the retry scan delivers it [view=").$(viewToken)
                        .$(", ex=").$(th)
                        .I$();
            }
        }
    }

    private static void wakePendingMarker(
            CairoEngine engine,
            MatViewStateStore stateStore,
            TableToken viewToken,
            MatViewState viewState,
            Object pendingMarker,
            @Nullable Object suppressedInvalidationMarker,
            @Nullable Object suppressedFullRefreshOwner
    ) {
        final String pendingInvalidationReason = viewState.getPendingInvalidationReason(pendingMarker);
        final Object fullRefreshOwner = viewState.getPendingFullRefreshOwner(pendingMarker);
        // A successful invalidation already covers reason-bearing publications that raced its WAL mint,
        // but it does not satisfy an independently requested full rebuild. Keep the gates separate so an
        // INVALIDATE holder cannot strand a FULL task that published while losing this latch.
        if (pendingInvalidationReason != null
                && pendingMarker != suppressedInvalidationMarker
                && !viewState.isInvalid()) {
            try {
                stateStore.enqueueInvalidate(
                        viewToken,
                        pendingInvalidationReason,
                        viewState.getPendingInvalidationBaseTableToken(pendingMarker),
                        viewState.getPendingInvalidationBaseTxn(pendingMarker),
                        viewState.isPendingInvalidationForced(pendingMarker)
                );
            } catch (Throwable th) {
                // The store passed here may be a test/interposition wrapper. Signal the engine's
                // canonical store so a normal job tick can discover this allocation-free retry state.
                final MatViewStateStore engineStateStore = engine.getMatViewStateStore();
                engineStateStore.requestPendingInvalidationReenqueue(viewState);
                if (fullRefreshOwner != null) {
                    engineStateStore.requestPendingFullRefreshReenqueue(viewState);
                }
                throw th;
            }
        }
        if (fullRefreshOwner != null && fullRefreshOwner != suppressedFullRefreshOwner) {
            try {
                stateStore.enqueueFullRefresh(viewToken, fullRefreshOwner);
            } catch (Throwable th) {
                engine.getMatViewStateStore().requestPendingFullRefreshReenqueue(viewState);
                throw th;
            }
        }
    }

    /**
     * Adds a base table range that an ATTACH PARTITION or an UPDATE changed to the view's refresh-interval cache.
     * The WAL interval scan of a refresh skips both, since they commit as SQL transactions, so the WAL apply job
     * queues their range once the batch that applied them has committed. The range then goes through the
     * incremental refresh path, which honours REFRESH LIMIT, period completeness and the partition clip: at once
     * for an IMMEDIATE view, at the next REFRESH ... INCREMENTAL for a MANUAL view and at the next timer firing for a
     * TIMER view. An invalid view takes the range into its backlog while the backlog is tracked, see
     * {@link MatViewBacklog}, and recomputes it after REFRESH ... RESUME.
     * <p>
     * A valid view takes the range even while an invalidation is pending: only this task carries the range, since the
     * base table's WAL scan skips UPDATE and ATTACH, and the invalidation persists the cache, the range included, as the
     * backlog the view starts with.
     * <p>
     * A failure invalidates a valid view, whose cache becomes its backlog: the backlog is lost, since only this task
     * carries the range, unless the task's scan brought the cache up to the operation and merged the range into it, as
     * when the view state event fails. A failure loses an invalid view's backlog.
     * <p>
     * A view whose WAL is suspended with cairo.wal.apply.suspended.write.denied on takes no write, so the range is lost,
     * unless it reached the view's cache as above. An invalid view loses its backlog. A valid view that has completed a
     * refresh loses its backlog too, and goes invalid, see {@link #loseRangeOfSuspendedView}: its next refresh would move
     * past the operation without recomputing the range.
     * <p>
     * A view that follows another base table by the time the task holds the latch, after ALTER MATERIALIZED VIEW ...
     * WITH BASE and REFRESH ... RESUME, drops the range, which belongs to the table it no longer follows.
     */
    private void addRefreshRange(@NotNull MatViewRefreshTask refreshTask) {
        final TableToken viewToken = refreshTask.matViewToken;
        assert viewToken != null;
        final MatViewState viewState = stateStore.getViewState(viewToken);
        if (viewState == null || viewState.isDropped() || !isRefreshRangeAccepted(viewState)) {
            // An invalid view whose backlog is lost, or that never completed a refresh, does not track its base's
            // changes.
            return;
        }

        // A view whose WAL is suspended with writes denied goes on to the latch too, where the view's WAL refuses the
        // writer, and the refusal loses the range, see loseRangeOfSuspendedView().
        runBeforeRefreshLockSeamForTesting();
        if (!viewState.tryLock()) {
            // The task goes back on the queue as a deferral. The deferral ends this dispatch pass, so the worker
            // does not take the task straight back while the lock holder works.
            LOG.debug().$("could not lock materialized view to add base table range, will retry [view=").$(viewToken).I$();
            deferRefreshSameKind(viewToken, refreshTask);
            return;
        }
        if (viewState.isDropped() || !isRefreshRangeAccepted(viewState)) {
            finalizeAndUnlock(viewToken, viewState, false);
            return;
        }
        // Read under the latch so the definition names the base table the view follows now (even after ALTER ... WITH
        // BASE and RESUME), and reconcile against dependentViewGraph in case a Window P2 apply bypassed the store.
        final MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);

        // The view's validity cannot change while the task holds the latch.
        final boolean isBacklog = viewState.isInvalid();
        int rangeOutcome = RANGE_DROPPED;
        boolean isRangeAdded = false;
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            try {
                runHoldingLockSeamForTesting();
                rangeOutcome = addRefreshRange0(refreshTask, viewDefinition, viewState, walWriter, isBacklog);
                if (rangeOutcome != RANGE_DROPPED) {
                    persistRefreshIntervals(walWriter, viewState, isBacklog);
                    LOG.info().$("added base table range to materialized view refresh intervals [view=").$(viewToken)
                            .$(", baseTable=").$(refreshTask.baseTableToken)
                            .$(", operationTxn=").$(refreshTask.baseTableTxn)
                            .$(", from=").$ts(viewDefinition.getBaseTableTimestampDriver(), refreshTask.rangeFrom)
                            .$(", to=").$ts(viewDefinition.getBaseTableTimestampDriver(), refreshTask.rangeTo)
                            .I$();
                    isRangeAdded = true;
                }
            } catch (Throwable th) {
                if (!isBacklog || isTableSuspendedError(th)) {
                    throw th;
                }
                // A failure loses an invalid view's backlog and keeps its invalidation reason. A read-only refusal is
                // a role switch, not a failure: the outer catch re-schedules the task.
                rethrowReadOnlyRefusal(th);
                LOG.error().$("could not add base table range to materialized view backlog [view=").$(viewToken)
                        .$(", ex=").$(th)
                        .I$();
                MatViewBacklog.markLost(engine, walWriter, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
            }
        } catch (Throwable th) {
            if (isTableSuspendedError(th)) {
                // The view's WAL refused the writer or the view state event: the view's WAL is suspended with writes
                // denied.
                LOG.info().$("dropping base table range, materialized view is suspended [view=").$(viewToken)
                        .$(", from=").$ts(viewDefinition.getBaseTableTimestampDriver(), refreshTask.rangeFrom)
                        .$(", to=").$ts(viewDefinition.getBaseTableTimestampDriver(), refreshTask.rangeTo)
                        .I$();
                if (rangeOutcome != RANGE_MERGED) {
                    loseRangeOfSuspendedView(viewState, refreshTask, isBacklog);
                }
                return;
            }
            if (handleErrorRetryRefresh(th, viewToken, stateStore, refreshTask)) {
                // A read-only refusal or a view rename in progress: the task is re-scheduled.
                return;
            }
            // The view's WAL writer could not be acquired, or the cache could not be persisted.
            LOG.error().$("could not add base table range to materialized view refresh intervals [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
            if (isBacklog) {
                MatViewBacklog.markLost(engine, null, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
            } else {
                refreshFailState(viewDefinition, viewState, null, th);
                // The view goes invalid, and its cache becomes the backlog it starts with. The base table's WAL scan
                // skips UPDATE and ATTACH, so only this task carries the range: the backlog stays tracked only when
                // the range is in the cache, merged after a scan that read the base table's WAL up to the operation.
                if (rangeOutcome != RANGE_MERGED && viewState.hasTrackedBacklog()) {
                    MatViewBacklog.markLost(engine, null, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
                }
            }
        } finally {
            finalizeAndUnlock(viewToken, viewState, false);
        }

        if (isRangeAdded && !isBacklog && viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
            stateStore.enqueueIncrementalRefresh(viewToken);
        }
    }

    // Runs under the view latch. Brings the view's cache up to the operation and merges the range into it in memory;
    // the caller persists it. A range it drops it returns as RANGE_DROPPED, after persisting the cache its scan
    // changed. isBacklog tells an invalid view, whose cache holds its backlog, from a valid one.
    private int addRefreshRange0(
            @NotNull MatViewRefreshTask refreshTask,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            boolean isBacklog
    ) {
        assert viewState.isLocked();
        final TableToken viewToken = viewDefinition.getMatViewToken();
        final TimestampDriver driver = viewDefinition.getBaseTableTimestampDriver();

        // The range belongs to the table that applied the operation. A table now under the base's name with another
        // id replaced it: the base was dropped and re-created, or renamed while a new table took its name. Or the view
        // follows another base table now, after ALTER MATERIALIZED VIEW ... WITH BASE.
        final TableToken baseTableToken = engine.getTableTokenIfExists(viewDefinition.getBaseTableName());
        if (baseTableToken == null || baseTableToken.getTableId() != refreshTask.baseTableToken.getTableId()) {
            LOG.info().$("dropping base table range, base table was replaced or is no longer the view's [view=").$(viewToken)
                    .$(", baseTable=").$(refreshTask.baseTableToken)
                    .$(", viewBaseTable=").$safe(viewDefinition.getBaseTableName())
                    .$(", from=").$ts(driver, refreshTask.rangeFrom)
                    .$(", to=").$ts(driver, refreshTask.rangeTo)
                    .I$();
            return RANGE_DROPPED;
        }

        if (viewState.getLastRefreshBaseTxn() == -1) {
            // The view never completed a refresh, and its first build recomputes the whole base.
            return RANGE_DROPPED;
        }

        // Bring the cache up to the base's applied transaction, and at least up to the operation. The WAL apply job
        // queues the range once the batch that applied the operation has committed, so readers see the operation, but
        // it moves the base's SeqTxnTracker only after it has released the writer, so the tracker can trail the
        // operation. A cache position below the operation would leave a TRUNCATE applied before the operation to the
        // next scan, whose cut would drop the range with the intervals queued before the truncate. The scan applies the
        // TRUNCATE cut, so a truncate applied after the operation has cleared the intervals queued before it by now.
        final long lastBaseTxn = Math.max(
                engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getWriterTxn(),
                refreshTask.baseTableTxn
        );
        // The scan leaves the cache it brings up to date to this task's view state event, so that the task writes
        // one view WAL transaction.
        final long scannedFromTxn = viewState.getRefreshIntervalsBaseTxn();
        boolean isCacheCleared = false;
        if (isBacklog) {
            // The backlog update checks the base table's identity, and a mismatch loses the backlog instead of
            // invalidating the view again.
            if (!MatViewBacklog.update(
                    engine,
                    txnRangeLoader,
                    intervals,
                    viewState,
                    walWriter,
                    baseTableToken,
                    lastBaseTxn,
                    engine.getTableSequencerAPI().lastTxn(baseTableToken),
                    true,
                    false
            )) {
                LOG.info().$("dropping base table range, materialized view backlog is lost [view=").$(viewToken)
                        .$(", from=").$ts(driver, refreshTask.rangeFrom)
                        .$(", to=").$ts(driver, refreshTask.rangeTo)
                        .I$();
                return RANGE_DROPPED;
            }
        } else {
            if (!checkBaseTableIdentity(viewDefinition, viewState, walWriter, baseTableToken, false)) {
                // The view's refresh position belongs to another table than the one under the base's name now.
                return RANGE_DROPPED;
            }
            // The view has completed a refresh, so the scan has a position to start from: null means only that it
            // could not read the base table's WAL and cleared the cache.
            isCacheCleared = updateRefreshIntervals0(lastBaseTxn, baseTableToken, viewDefinition, viewState, walWriter, false) == null;
        }
        // Every scan that changes the cache moves its base txn.
        final boolean isScanned = viewState.getRefreshIntervalsBaseTxn() != scannedFromTxn;

        // The WAL apply job records a TRUNCATE before it commits, so a truncate that the scan above could see is
        // recorded by now. One applied after the operation removed the rows of the range.
        final long lastTruncateTxn = stateStore.getLastBaseTableTruncateTxn(baseTableToken);
        if (refreshTask.baseTableTxn < lastTruncateTxn) {
            LOG.info().$("dropping base table range, base table was truncated after the operation [view=").$(viewToken)
                    .$(", baseTable=").$(baseTableToken)
                    .$(", operationTxn=").$(refreshTask.baseTableTxn)
                    .$(", truncateTxn=").$(lastTruncateTxn)
                    .$(", from=").$ts(driver, refreshTask.rangeFrom)
                    .$(", to=").$ts(driver, refreshTask.rangeTo)
                    .I$();
            if (isScanned) {
                persistRefreshIntervals(walWriter, viewState, isBacklog);
            }
            return RANGE_DROPPED;
        }

        intervals.clear();
        intervals.add(refreshTask.rangeFrom, refreshTask.rangeTo);
        mergeIntoCachedIntervals(baseTableToken, viewState, intervals);
        // The cache covers the base's WAL up to the refresh position at least, which is where the next scan starts.
        if (viewState.getRefreshIntervalsBaseTxn() < viewState.getLastRefreshBaseTxn()) {
            viewState.setRefreshIntervalsBaseTxn(viewState.getLastRefreshBaseTxn());
        }
        return isCacheCleared ? RANGE_MERGED_INTO_CLEARED_CACHE : RANGE_MERGED;
    }

    private boolean checkIfBaseTableDropped(MatViewRefreshTask refreshTask) {
        final TableToken baseTableToken = refreshTask.baseTableToken;
        final TableToken viewToken = refreshTask.matViewToken;
        if (viewToken == null) {
            assert baseTableToken != null;
            try {
                engine.verifyTableToken(baseTableToken);
            } catch (CairoException | TableReferenceOutOfDateException ignore) {
                invalidateDependentViews(baseTableToken, "base table is dropped or renamed");
                return true;
            }
        }
        return false;
    }

    private void clearBlockedFullRefresh(
            TableToken viewToken,
            MatViewState viewState,
            Object fullRefreshOwner
    ) {
        if (fullRefreshOwner == null || !viewState.tryLock()) {
            return;
        }
        try {
            viewState.clearPendingFullRefresh(fullRefreshOwner);
        } finally {
            finalizeAndUnlock(viewToken, viewState, false);
        }
    }

    private static void addClippedPartitionRange(
            SampleByIntervalIterator bucketIterator,
            long iteratorMinTs,
            long maxTs,
            long partitionLo,
            long partitionHi,
            LongList target
    ) {
        if (partitionLo > maxTs || partitionHi <= iteratorMinTs) {
            return;
        }
        // An edge outside the iterator's range, where bucketCeil() does not apply, lies past the range the
        // working intervals can reach.
        final long clippedLo = partitionLo <= iteratorMinTs ? Long.MIN_VALUE : bucketIterator.bucketCeil(partitionLo - 1);
        final long clippedHi;
        if (partitionHi > maxTs) {
            clippedHi = Long.MAX_VALUE;
        } else if (bucketIterator.isBucketCeilExact(partitionHi - 1)) {
            clippedHi = bucketIterator.bucketCeil(partitionHi - 1) - 1;
        } else {
            // The iterator merges the bucket that holds the partition's last timestamp with the next one, which
            // starts in the partition after, around a clock shift. The range ends before the merged pair, so
            // that the refresh recomputes both; for read-only partitions, the apply skips the row of the first.
            clippedHi = bucketIterator.bucketFloor(partitionHi) - 1;
        }
        if (clippedLo > clippedHi || clippedLo > maxTs) {
            // no bucket of the range starts in the partition
            return;
        }
        // The ranges come out sorted, and those of contiguous partitions touch without overlapping, which
        // the subtraction below accepts.
        target.add(clippedLo, clippedHi);
    }

    /**
     * Removes from the refresh's working intervals the base table ranges whose buckets sit in missing logical
     * partitions past an external retention policy's drop boundary (see
     * {@link CairoEngine#getMatViewDroppedPartitionCutoff}). Without this, a late base row would recreate a
     * dropped view partition with a single bucket, causing coarser views over this view to overwrite a whole
     * bucket of their own. Explicit user RANGE refreshes and FULL refreshes do not call this method so they can
     * still repair dropped partitions while the base table retains the rows.
     */
    private boolean clipDroppedPartitions(
            @NotNull MatViewDefinition viewDefinition,
            int viewTimestampType,
            @NotNull TimestampDriver driver,
            @NotNull LongList workingIntervals,
            long minTs,
            long maxTs
    ) {
        final TableToken viewToken = viewDefinition.getMatViewToken();
        final TimestampDriver viewDriver = ColumnType.getTimestampDriver(viewTimestampType);
        final long cutoffUpperBoundView = engine.getMatViewDroppedPartitionCutoffUpperBound(viewToken, viewDriver);
        if (cutoffUpperBoundView == Long.MIN_VALUE) {
            return false;
        }
        final SampleByIntervalIterator bucketIterator = intervalIterator(
                driver,
                viewDefinition.getTimestampSampler(),
                viewDefinition.getTzRules(),
                viewDefinition.getFixedOffset(),
                viewDefinition.getSamplingIntervalUnit(),
                null,
                minTs,
                maxTs,
                1,
                refreshContext.stepPerInterval
        );
        final long iteratorMinTs = bucketIterator.getMinTimestamp();
        final long iteratorMinTsView = driver.getTimestampType() == ColumnType.TIMESTAMP_NANO
                && viewTimestampType == ColumnType.TIMESTAMP_MICRO
                ? Math.floorDiv(iteratorMinTs, Micros.MICRO_NANOS)
                : viewDriver.from(iteratorMinTs, driver.getTimestampType());
        if (cutoffUpperBoundView != Long.MAX_VALUE && iteratorMinTsView >= cutoffUpperBoundView) {
            return false;
        }
        sealedIntervals.clear();
        try (TableReader viewReader = engine.getReader(viewToken)) {
            final TxReader txFile = viewReader.getTxFile();
            final int n = txFile.getPartitionCount();
            if (n == 0) {
                return false;
            }
            final long cutoffViewUnits = engine.getMatViewDroppedPartitionCutoff(viewToken, txFile, viewDriver);
            if (cutoffViewUnits == Long.MIN_VALUE || iteratorMinTsView >= cutoffViewUnits) {
                return false;
            }
            final long cutoffBaseUnits = driver.from(cutoffViewUnits, viewTimestampType);
            final TimestampDriver.TimestampCeilMethod viewPartitionCeilMethod = viewDriver.getPartitionCeilMethod(viewReader.getPartitionedBy());
            // A view is a WAL table, which is always partitioned by time.
            assert viewPartitionCeilMethod != null;
            final int firstIndex = Math.max(0, viewReader.getPartitionIndexByTimestamp(iteratorMinTsView));
            long gapLoView = Long.MIN_VALUE;
            for (int i = firstIndex; i < n; i++) {
                // Treat a read-only partition below the drop cutoff as non-existent too: if a policy DROP PARTITION
                // is queued in the view's WAL, incremental refresh must not write a single bucket behind it.
                if (txFile.isPartitionReadOnly(i)) {
                    continue;
                }
                final long logicalLo = txFile.getPartitionFloor(txFile.getPartitionTimestampByIndex(i));
                if (logicalLo >= cutoffViewUnits) {
                    break;
                }
                final long logicalHi = viewPartitionCeilMethod.ceil(logicalLo);
                if (logicalHi <= iteratorMinTsView) {
                    gapLoView = logicalHi;
                    continue;
                }
                if (logicalLo > gapLoView) {
                    final long gapLoBase = gapLoView == Long.MIN_VALUE ? Long.MIN_VALUE : driver.from(gapLoView, viewTimestampType);
                    final long gapHiBase = driver.from(logicalLo, viewTimestampType);
                    addClippedPartitionRange(bucketIterator, iteratorMinTs, maxTs, gapLoBase, gapHiBase, sealedIntervals);
                }
                if (logicalHi > gapLoView) {
                    gapLoView = logicalHi;
                }
            }
            if (gapLoView < cutoffViewUnits) {
                final long gapLoBase = gapLoView == Long.MIN_VALUE ? Long.MIN_VALUE : driver.from(gapLoView, viewTimestampType);
                addClippedPartitionRange(bucketIterator, iteratorMinTs, maxTs, gapLoBase, cutoffBaseUnits, sealedIntervals);
            }
        } catch (EntryUnavailableException e) {
            LOG.info().$("materialized view reader is busy, refresh does not leave out policy-dropped partitions [view=").$(viewToken)
                    .$(", reason=").$safe(e.getReason())
                    .I$();
            return false;
        }
        final int clippedSize = sealedIntervals.size();
        if (clippedSize == 0) {
            return false;
        }

        LOG.info().$("materialized view refresh skips policy-dropped partitions [view=").$(viewToken)
                .$(", ranges=").$(clippedSize / 2)
                .$(", from=").$ts(driver, Math.max(sealedIntervals.getQuick(0), minTs))
                .$(", to=").$ts(driver, Math.min(sealedIntervals.getQuick(clippedSize - 1), maxTs))
                .I$();
        final int dividerIndex = workingIntervals.size();
        workingIntervals.addAll(sealedIntervals);
        IntervalUtils.subtract(workingIntervals, dividerIndex);
        return true;
    }

    /**
     * Removes from the refresh's working intervals the base table ranges whose buckets sit in the view's read-only
     * partitions, the sealed zone. A storage policy seals view partitions that are final: the WAL apply skips the
     * rows of a replace commit that fall into them, so recomputing their buckets would only cost the query, the WAL
     * rows and their replication.
     * <p>
     * A view row sits in the partition of its bucket's start. So the range of a read-only partition
     * {@code [lo, hi)} runs from the first bucket boundary at or after {@code lo} to the first one at or after
     * {@code hi}. With time zone or offset buckets, the bucket that starts just before the partition reaches into
     * it, but its row sits in the partition before, so it stays in the working intervals; its replace range reaches
     * into the read-only partition, which holds no row there, and the apply skips that part. A read-only partition
     * that no bucket starts in removes nothing. Around a clock shift, where a time zone iterator merges two buckets
     * into one step-group, the range never takes a merged pair whose second bucket starts after the partition.
     * <p>
     * The read-only flags come from the view's applied {@code _txn}. A seal that the view's WAL holds but has not
     * applied yet is not visible there; the apply skips the rows the refresh writes into its partition. The apply is
     * also what a refresh relies on in two cases, where it recomputes the whole range, as a refresh of a view without
     * read-only partitions does:
     * <ul>
     * <li>The view's WAL holds an unapplied SQL transaction, which can be the DROP PARTITION of a read-only partition.
     * The drop applies before the refresh's commits, so leaving the partition out would lose its rows.</li>
     * <li>The view's reader pool is exhausted. The refresh neither waits for a reader nor fails.</li>
     * </ul>
     * <p>
     * Most views never have a read-only partition. So a refresh that finds none records it in the view's
     * {@link SeqTxnTracker}, and the later ones open the view's reader only once
     * {@link SeqTxnTracker#isReadOnlyPartitionPossible()} says that a partition can be read-only again.
     * <p>
     * A storage policy seals a view's oldest partitions first, so nearly every refresh starts past the read-only ones.
     * When a refresh finds some, it records where the newest one ends, see
     * {@link MatViewState#recordSealedZone(long, long)}. The later refreshes whose first bucket starts there or after
     * open no reader until the view's WAL applies another event that can make a partition read-only.
     *
     * @param workingIntervals the refresh's working intervals, sorted, disjoint, inclusive and within
     *                         {@code [minTs, maxTs]}, or null when the refresh recomputes the whole range
     * @return the working intervals without the sealed zone, {@code clusteredIntervals} for a refresh that had
     * none, or null when no read-only partition holds a bucket in {@code [minTs, maxTs]} or the refresh leaves the
     * read-only partitions to the apply
     */
    private @Nullable LongList clipSealedPartitions(
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            int viewTimestampType,
            @NotNull TimestampDriver driver,
            @Nullable LongList workingIntervals,
            long minTs,
            long maxTs
    ) {
        final TableToken viewToken = viewDefinition.getMatViewToken();
        final SeqTxnTracker viewSeqTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
        if (!viewSeqTracker.isReadOnlyPartitionPossible()) {
            return null;
        }
        // Rounds timestamps to the view's buckets as the refresh's interval iterator does. The refresh sets the
        // iterator up again for its own iteration.
        final SampleByIntervalIterator bucketIterator = intervalIterator(
                driver,
                viewDefinition.getTimestampSampler(),
                viewDefinition.getTzRules(),
                viewDefinition.getFixedOffset(),
                viewDefinition.getSamplingIntervalUnit(),
                null,
                minTs,
                maxTs,
                1,
                refreshContext.stepPerInterval
        );
        final long iteratorMinTs = bucketIterator.getMinTimestamp();
        // The loop below passes over a read-only partition that ends at or before the start of the first bucket. When
        // the newest one that an earlier refresh found does, and no event since can have made another, it would pass
        // over all of them.
        if (viewSeqTracker.getDownstreamEventSeqTxn() <= viewState.getSealedZoneSeqTxn()
                && driver.from(viewState.getSealedZoneHi(), viewTimestampType) <= iteratorMinTs) {
            return null;
        }
        sealedIntervals.clear();
        try (TableReader viewReader = engine.getReader(viewToken)) {
            final TxReader txFile = viewReader.getTxFile();
            final int n = txFile.getPartitionCount();
            int newestReadOnlyIndex = n - 1;
            while (newestReadOnlyIndex > -1 && !txFile.isPartitionReadOnly(newestReadOnlyIndex)) {
                newestReadOnlyIndex--;
            }
            if (newestReadOnlyIndex < 0) {
                viewSeqTracker.recordNoReadOnlyPartition(viewReader.getSeqTxn());
                return null;
            }
            final TimestampDriver viewDriver = ColumnType.getTimestampDriver(viewTimestampType);
            final TimestampDriver.TimestampCeilMethod viewPartitionCeilMethod = viewDriver.getPartitionCeilMethod(viewReader.getPartitionedBy());
            // A view is a WAL table, which is always partitioned by time.
            assert viewPartitionCeilMethod != null;
            viewState.recordSealedZone(
                    viewPartitionCeilMethod.ceil(txFile.getPartitionTimestampByIndex(newestReadOnlyIndex)),
                    viewReader.getSeqTxn()
            );
            // The last partition, or part of a split partition, that starts at or before the start of the first bucket, or
            // the view's first one. Those before it end by then, so no bucket the refresh recomputes starts in them.
            final int firstIndex = Math.max(0, viewReader.getPartitionIndexByTimestamp(viewDriver.from(iteratorMinTs, driver.getTimestampType())));
            for (int i = firstIndex; i <= newestReadOnlyIndex; i++) {
                if (!txFile.isPartitionReadOnly(i)) {
                    continue;
                }
                // The partition, or the part of a split partition, in base table units. A view created before CREATE
                // refused a base whose designated timestamp type differs from the view's can have other units.
                final long viewPartitionTs = txFile.getPartitionTimestampByIndex(i);
                long viewPartitionHi = viewPartitionCeilMethod.ceil(viewPartitionTs);
                if (i + 1 < n) {
                    viewPartitionHi = Math.min(viewPartitionHi, txFile.getPartitionTimestampByIndex(i + 1));
                }
                final long partitionLo = driver.from(viewPartitionTs, viewTimestampType);
                final long partitionHi = driver.from(viewPartitionHi, viewTimestampType);
                if (partitionLo > maxTs) {
                    break;
                }
                addClippedPartitionRange(bucketIterator, iteratorMinTs, maxTs, partitionLo, partitionHi, sealedIntervals);
            }
            if (sealedIntervals.size() > 0 && isPartitionDropPossible(viewToken, viewReader.getSeqTxn())) {
                return null;
            }
        } catch (EntryUnavailableException e) {
            LOG.info().$("materialized view reader is busy, refresh does not leave out read-only partitions [view=").$(viewToken)
                    .$(", reason=").$safe(e.getReason())
                    .I$();
            return null;
        }
        final int sealedSize = sealedIntervals.size();
        if (sealedSize == 0) {
            return null;
        }

        LOG.info().$("materialized view refresh skips read-only partitions [view=").$(viewToken)
                .$(", partitions=").$(sealedSize / 2)
                .$(", from=").$ts(driver, Math.max(sealedIntervals.getQuick(0), minTs))
                .$(", to=").$ts(driver, Math.min(sealedIntervals.getQuick(sealedSize - 1), maxTs))
                .I$();
        LongList intervals = workingIntervals;
        if (intervals == null) {
            // clusteredIntervals is free, since only the branch that leaves the working intervals non-null fills it.
            clusteredIntervals.clear();
            clusteredIntervals.add(minTs, maxTs);
            intervals = clusteredIntervals;
        }
        final int dividerIndex = intervals.size();
        intervals.addAll(sealedIntervals);
        IntervalUtils.subtract(intervals, dividerIndex);
        return intervals;
    }

    /**
     * Intersects {@code workingIntervals} (sorted, disjoint, inclusive [lo, hi] pairs that lie within
     * {@code [minTs, maxTs]}) with the union of the base reader's partition ranges, in place. A partition
     * covers the half-open range {@code [partitionTs, partitionCeil)}, so its inclusive range is
     * {@code [partitionTs, partitionCeil - 1]}. The reader lists partitions in ascending timestamp order,
     * so the ranges come out sorted: the parts of a split partition, and contiguous partitions, merge into
     * one range, and a missing partition leaves a gap between ranges. A gap that a replace range can cross
     * without deleting view rows joins the ranges around it, see
     * {@link #mergeGapsWithoutViewRows(SampleByIntervalIterator, TableToken, long, LongList)}; a null
     * {@code bucketIterator} keeps every gap. On return, {@code workingIntervals} holds only the parts that
     * overlap an existing base partition or such a gap, and is empty when none does.
     */
    private void clipToPartitionRanges(
            @NotNull TableReader baseTableReader,
            @NotNull TimestampDriver.TimestampCeilMethod partitionCeilMethod,
            @NotNull LongList workingIntervals,
            long minTs,
            long maxTs,
            @Nullable SampleByIntervalIterator bucketIterator,
            @NotNull TableToken viewToken,
            long viewSeqTxn
    ) {
        partitionIntervals.clear();
        final int partitionCount = baseTableReader.getPartitionCount();
        // The partitions before the one that holds minTs end before minTs, and those that start after maxTs
        // begin after it, so neither can overlap the working intervals and the scan skips them. An incremental
        // refresh then reads one or two partitions, however many the base has.
        for (int i = Math.max(0, baseTableReader.getPartitionIndexByTimestamp(minTs)); i < partitionCount; i++) {
            final long partitionTs = baseTableReader.getPartitionTimestampByIndex(i);
            if (partitionTs > maxTs) {
                break;
            }
            final long partitionHi = partitionCeilMethod.ceil(partitionTs) - 1;
            final int size = partitionIntervals.size();
            // Merge a partition that overlaps the previous range (the next part of a split partition) or
            // starts right after it (the next partition, with no gap), so that a dense base yields one
            // range. The previous range ends at a partition ceiling minus one, so the + 1 cannot overflow.
            if (size > 0 && partitionTs <= partitionIntervals.getQuick(size - 1) + 1) {
                if (partitionHi > partitionIntervals.getQuick(size - 1)) {
                    partitionIntervals.setQuick(size - 1, partitionHi);
                }
            } else {
                partitionIntervals.add(partitionTs, partitionHi);
            }
        }
        if (bucketIterator != null && partitionIntervals.size() > 2) {
            mergeGapsWithoutViewRows(bucketIterator, viewToken, viewSeqTxn, workingIntervals);
        }
        // Without a partition in range, partitionIntervals is empty and the intersection empties
        // workingIntervals, so nothing is left to refresh.
        final int dividerIndex = workingIntervals.size();
        workingIntervals.addAll(partitionIntervals);
        IntervalUtils.intersectInPlace(workingIntervals, dividerIndex);
    }

    private void commitMatView(
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            @NotNull RefreshContext refreshContext,
            @NotNull RecordCursorFactory factory,
            @NotNull RecordToRowCopier copier,
            long expiryPolicyVersion,
            long refreshTriggerTimestampUs,
            long replacementTimestampLo,
            long replacementTimestampHi
    ) {
        final long recordRowCopierMetadataVersion = walWriter.getMetadata().getMetadataVersion();
        final long refreshFinishTimestampUs = microsecondClock.getTicks();
        final long commitPeriodHi = refreshContext.periodHi != Numbers.LONG_NULL ? refreshContext.periodHi : viewState.getLastPeriodHi();
        if (refreshContext.toBaseTxn == -1) {
            // It's a range refresh.
            // It comes in two flavors:
            //   1. Range refresh run by the user via REFRESH SQL
            //   2. Period range refresh triggered by period timer

            // First, do a range replace commit.
            fencedCommitWithParams(
                    walWriter,
                    replacementTimestampLo,
                    replacementTimestampHi,
                    WAL_DEDUP_MODE_REPLACE_RANGE
            );
            // Second, if it's a period range refresh, we need to persist state
            // with the new lastPeriodHi, but the same base txn and cached txn intervals.
            // If we did a mat view data commit, we'd unintentionally reset the cached intervals.
            if (refreshContext.periodHi != Numbers.LONG_NULL) {
                fencedResetRangeRefreshState(walWriter, viewState, refreshFinishTimestampUs, commitPeriodHi);
            }
            viewState.rangeRefreshSuccess(
                    factory,
                    copier,
                    recordRowCopierMetadataVersion,
                    expiryPolicyVersion,
                    refreshFinishTimestampUs,
                    refreshTriggerTimestampUs,
                    commitPeriodHi
            );
        } else {
            // It's an incremental/full refresh.
            // Easy job: first commit data along with the mat view state and then update the in-memory state.
            // The mat view data commit will reset cached txn intervals since we want to evict them.
            fencedCommitMatView(
                    walWriter,
                    refreshContext.toBaseTxn,
                    refreshFinishTimestampUs,
                    commitPeriodHi,
                    replacementTimestampLo,
                    replacementTimestampHi
            );
            viewState.refreshSuccess(
                    factory,
                    copier,
                    recordRowCopierMetadataVersion,
                    expiryPolicyVersion,
                    refreshFinishTimestampUs,
                    refreshTriggerTimestampUs,
                    refreshContext.toBaseTxn,
                    commitPeriodHi
            );
        }
        // Publish the staged frozen-zone boundary floor only after the
        // REPLACE_RANGE commit and view-state success update have landed. The
        // backfill validator's min(own, published) invariant relies on the
        // published floor corresponding to actual committed coverage; an orphan
        // floor from a refresh that aborted pre-commit would clamp the validator
        // to a region no REPLACE_RANGE covers.
        if (refreshContext.pendingFrozenBoundaryFloor != Numbers.LONG_NULL) {
            viewState.setLastRefreshFrozenBoundaryFloor(
                    refreshContext.pendingFrozenBoundaryFloor,
                    refreshContext.pendingFrozenBoundaryLimitHoursOrMonths
            );
        }
    }

    // The automatic refresh job runs on a worker pool an in-place primary-to-replica demote never halts:
    // it acquires the view WalWriter while PRIMARY, runs a long SELECT pump, then externalizes a replicated
    // seqTxn with no read-only re-check, and the demote drain rendezvouses only with the refresh task queue,
    // never with the in-flight worker. Two replicated-WAL mint families ride the held writer: the row-data
    // commit (commitWithParams / commitMatView) and the view-state mint (truncateSoft on a full refresh,
    // resetMatViewState for every refresh-state persist / invalidate). Either one that lands after the demote
    // flips the read-only flag mints a local-only seqTxn on the replicated view table the closing uploader
    // never ships, so the new primary never sees it. Route both families through this fence: hold the
    // role-switch READ lock across an authoritative in-lock isReadOnlyMode() re-check and the mint, so the
    // mint is atomic against the role flip: either the flip ran first (refuse -- the refresh is abandoned,
    // and a materialized view is derived state so the new primary recomputes forward) or the mint lands fully
    // as PRIMARY while the flip's WRITE acquire waits for this read hold and replicates. This fences the WAL
    // externalization only -- the MatViewState.closed flag, the refresh latch and the state-store redirect
    // that defend the native cursor are untouched. The fence is a strict no-op for non-replicating
    // deployments: the read lock is uncontended and the read-only flag is static.
    private Lock acquireMatViewCommitFence() {
        return MatViewCommitFence.acquire(engine);
    }

    private void fencedCommitMatView(
            WalWriter walWriter,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            long lastPeriodHi,
            long lastReplaceRangeLowTs,
            long lastReplaceRangeHiTs
    ) {
        final Lock lock = acquireMatViewCommitFence();
        try {
            walWriter.commitMatView(
                    lastRefreshBaseTxn,
                    lastRefreshTimestamp,
                    lastPeriodHi,
                    lastReplaceRangeLowTs,
                    lastReplaceRangeHiTs
            );
        } finally {
            lock.unlock();
        }
    }

    private void fencedCommitWithParams(
            WalWriter walWriter,
            long replaceRangeLowTs,
            long replaceRangeHiTs,
            byte dedupMode
    ) {
        final Lock lock = acquireMatViewCommitFence();
        try {
            walWriter.commitWithParams(replaceRangeLowTs, replaceRangeHiTs, dedupMode);
        } finally {
            lock.unlock();
        }
    }

    // Writes a view state event. baseTableId is the id of the base table that the refresh position and the cached
    // intervals belong to, and backlogLostReason the cause of a lost backlog of an invalid view, see MatViewBacklog.
    // Every state event carries both, so that a restart keeps them.
    private void fencedResetMatViewState(
            WalWriter walWriter,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            boolean isInvalid,
            @Nullable CharSequence invalidationReason,
            long lastPeriodHi,
            @Nullable LongList refreshIntervals,
            long refreshIntervalsBaseTxn,
            int baseTableId,
            @Nullable CharSequence backlogLostReason,
            boolean hasTruncateKeptIntervals
    ) {
        MatViewCommitFence.resetMatViewState(
                engine,
                walWriter,
                lastRefreshBaseTxn,
                lastRefreshTimestamp,
                isInvalid,
                invalidationReason,
                lastPeriodHi,
                refreshIntervals,
                refreshIntervalsBaseTxn,
                baseTableId,
                backlogLostReason,
                hasTruncateKeptIntervals
        );
    }

    // Writes the view state event of a range refresh that reached the period that ends at periodHi. A range refresh
    // leaves the refresh position and the cached intervals to the incremental refreshes, so the event carries both as
    // they are.
    private void fencedResetRangeRefreshState(
            WalWriter walWriter,
            MatViewState viewState,
            long refreshFinishTimestampUs,
            long periodHi
    ) {
        fencedResetMatViewState(
                walWriter,
                viewState.getLastRefreshBaseTxn(),
                refreshFinishTimestampUs,
                false,
                null,
                periodHi,
                viewState.getRefreshIntervals(),
                viewState.getRefreshIntervalsBaseTxn(),
                viewState.getBaseTableId(),
                viewState.getBacklogLostReason(),
                viewState.hasTruncateKeptIntervals()
        );
    }

    private void fencedTruncateSoft(WalWriter walWriter) {
        final Lock lock = acquireMatViewCommitFence();
        try {
            walWriter.truncateSoft();
        } finally {
            lock.unlock();
        }
    }

    private void enqueueAddRefreshRange(TableToken viewToken, MatViewRefreshTask refreshTask) {
        stateStore.enqueueAddRefreshRange(
                viewToken,
                refreshTask.baseTableToken,
                refreshTask.rangeFrom,
                refreshTask.rangeTo,
                refreshTask.baseTableTxn
        );
    }

    private void finalizeAndUnlock(TableToken viewToken, MatViewState viewState, boolean shouldIncrementRefreshSeq) {
        finalizeAndUnlock(engine, stateStore, viewToken, viewState, shouldIncrementRefreshSeq);
    }

    private RefreshContext findRefreshIntervals(
            @NotNull TableReader baseTableReader,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            long lastRefreshTxn
    ) throws SqlException {
        return findRefreshIntervals(
                baseTableReader,
                viewDefinition,
                viewState,
                walWriter,
                lastRefreshTxn,
                Numbers.LONG_NULL,
                Numbers.LONG_NULL
        );
    }

    /**
     * Builds the {@link RefreshContext} (interval iterator + commit txn) for an
     * upcoming refresh of {@code viewState}.
     * <p>
     * Precondition: the caller must hold {@code viewState}'s refresh latch
     * (acquired via {@link MatViewState#tryLock()}). The method reads and
     * mutates view-state fields (cached intervals, EMA accessors via
     * {@link MatViewState#getCommitGapThresholdTsUnits()}) that are protected
     * by that latch.
     * <p>
     * An incremental or period refresh that planned under a definition without
     * REFRESH LIMIT reads the view's definition again, and plans once more under
     * a limit that an ALTER added meanwhile. That definition then drives the
     * plan only: the caller's definition, read under the latch, still drives
     * the refresh's SQL.
     */
    private RefreshContext findRefreshIntervals(
            @NotNull TableReader baseTableReader,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            long lastRefreshTxn,
            long rangeFrom,
            long rangeTo
    ) throws SqlException {
        assert viewState.isLocked();
        refreshContext.clear();
        // Set once the REFRESH LIMIT block below publishes the running refresh floor.
        boolean isRunningRefreshFloorPublished = false;

        final long lastTxn = baseTableReader.getSeqTxn();
        final TableToken baseTableToken = baseTableReader.getTableToken();
        final TableToken viewToken = viewDefinition.getMatViewToken();
        final TimestampDriver driver = viewDefinition.getBaseTableTimestampDriver();

        final long now = driver.getTicks();
        final boolean rangeRefresh = rangeTo != Numbers.LONG_NULL;
        final boolean incrementalRefresh = lastRefreshTxn != Numbers.LONG_NULL;
        final boolean isFirstBuild = incrementalRefresh && lastRefreshTxn == -1;

        // The partition clip below keeps a separate REPLACE_RANGE commit for a base partition gap only where a
        // replace range across the gap would delete view rows, which it reads from the view's applied data and from
        // the WAL events of the view transactions the data lacks. Together they must cover every view transaction
        // that this refresh's commits follow. Take the view's last sequenced txn before the refresh writes into the
        // view's WAL: the cached intervals update below may commit a view state event, which holds no rows. A view with REFRESH LIMIT keeps every gap: a user backfill into its frozen zone
        // can commit between the check and the refresh's commits, where the check cannot see it. So does a view
        // whose designated timestamp type differs from the base's, since the gaps are in base table units. CREATE
        // no longer accepts such a view, but older ones keep refreshing.
        long viewSeqTxn = Numbers.LONG_NULL;
        if (
                (incrementalRefresh || rangeRefresh)
                        && !isFirstBuild
                        && viewDefinition.getRefreshLimitHoursOrMonths() == 0
                        && walWriter.getMetadata().getTimestampType() == driver.getTimestampType()
        ) {
            viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        }

        LongList refreshIntervals = null;
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;
        if (incrementalRefresh) {
            // Incremental refresh. This means that there may be a data transaction in the base table
            // or someone has run REFRESH INCREMENTAL SQL.
            // Let's find min/max timestamps in the new WAL transactions.
            if (lastRefreshTxn > -1) {
                // It's a subsequent incremental refresh, so WalPurgeJob must be aware of us.
                final LongList cachedIntervals = updateRefreshIntervals0(lastTxn, baseTableToken, viewDefinition, viewState, walWriter, true);
                if (cachedIntervals != null) {
                    if (cachedIntervals.size() > 0) {
                        // Merge cached intervals into cost-aware clusters so a single far-back
                        // O3 write does not drag a wide envelope of unchanged buckets into the
                        // refresh. The iterator preserves the gap-skip between clusters; within
                        // a cluster the existing single-cursor-per-step-group behaviour stays.
                        // Threshold and intervals are both in the base table's timestamp unit
                        // (us for TIMESTAMP, ns for TIMESTAMP_NS) -- the comparison is
                        // unit-consistent so the clustering decision is correct on both.
                        // Output goes into a job-owned scratch list so the cached union of
                        // unprocessed WAL ranges stays pristine -- downstream period and
                        // refresh-limit adjustments operate on the scratch, not the cache.
                        final long gapThresholdTsUnits = viewState.getCommitGapThresholdTsUnits();
                        final LongList barriers;
                        if (baseTableToken.isMatView() && viewState.hasTruncateKeptIntervals() && cachedIntervals.size() > 2) {
                            collectBaseViewClusterBarriers(baseTableReader.getTxFile(), cachedIntervals, clusterBarriers);
                            barriers = clusterBarriers;
                        } else {
                            barriers = null;
                        }
                        clusterIntervals(cachedIntervals, clusteredIntervals, gapThresholdTsUnits, configuration.getMatViewRefreshMaxClusters(), barriers);
                        refreshIntervals = clusteredIntervals;
                        // BAU incremental refresh.
                        minTs = refreshIntervals.getQuick(0);
                        maxTs = refreshIntervals.getQuick(refreshIntervals.size() - 1);
                    } // else - no data transactions, nothing to refresh
                } else {
                    // Looks like we need a full refresh.
                    // We must have failed to read WAL transactions.
                    minTs = baseTableReader.getMinTimestamp();
                    maxTs = baseTableReader.getMaxTimestamp();
                }
            } else {
                // It's the first incremental refresh. WAL segments may be already purged,
                // so let's take min/max timestamps from the reader.
                minTs = baseTableReader.getMinTimestamp();
                maxTs = baseTableReader.getMaxTimestamp();
            }
            refreshContext.toBaseTxn = lastTxn;
        } else if (rangeRefresh) {
            // Range refresh. This means that the timer is triggered on a period mat view
            // or someone has run REFRESH RANGE SQL.
            // In both cases we have the range to be refreshed.
            if (rangeFrom == Numbers.LONG_NULL) {
                // Period timer has triggered.
                long periodLo = viewState.getLastPeriodHi();
                if (periodLo == Numbers.LONG_NULL) {
                    periodLo = baseTableReader.getMinTimestamp();
                }
                // Check the last refresh txn: -1 means that there was no initial refresh, and we can
                // ignore this range refresh. If we don't ignore it and later on the base table/view
                // gets any range replace txns, the subsequent initial refresh may leave some dangling
                // rows in the view since it only considers min/max timestamps from the table reader.
                if (periodLo < rangeTo && viewState.getLastRefreshBaseTxn() != -1) {
                    minTs = periodLo;
                    maxTs = rangeTo;
                    // Bump lastPeriodHi once we're done. Its value is exclusive.
                    refreshContext.periodHi = rangeTo + 1;
                    // The period refresh computes each period whole and skips the REFRESH LIMIT block below, so it
                    // takes part in the frozen-zone protocol on its own. The backfill check keeps accepted rows at or
                    // below lastPeriodHi, so on the main path neither fold moves minTs. They keep the rows where
                    // the refresh starts lower: lastPeriodHi unset after ALTER ... SET REFRESH ... PERIOD (the base
                    // table's first row), moved back by an ALTER of the period or a clock step back, or rows accepted
                    // under a definition without a period timer. The folds take the backfills' bucket ends, not the
                    // frontier anchors, since lastPeriodHi is a position, and an anchor converts back to one only
                    // under the LIMIT that recorded it. As in the REFRESH LIMIT block, the refresh publishes its
                    // floor before it reads the accepted backfills, and the check records an accepted backfill before
                    // it reads the floor again: either this refresh starts above the row, or the check refuses a row
                    // above this floor. The period refresh stages no committed floor.
                    if (viewDefinition.getRefreshLimitHoursOrMonths() != 0 && !configuration.isMatViewRefreshLimitWallClockEnabled()) {
                        minTs = Math.max(minTs, viewState.getBackfillBucketEnd());
                        if (minTs <= maxTs) {
                            final TimestampSampler publishSampler = viewState.getRefreshBucketSampler(viewDefinition);
                            // MatViewDefinition refuses the sampler params that createBucketSampler() cannot read
                            assert publishSampler != null;
                            runBeforeRunningRefreshFloorPublishSeamForTesting();
                            viewState.setRunningRefreshFrozenBoundaryFloor(publishSampler.round(minTs));
                            isRunningRefreshFloorPublished = true;
                            runRunningRefreshFloorPublishedSeamForTesting();
                        }
                        minTs = Math.max(minTs, viewState.getAcceptedBackfillBucketEnd());
                    }
                }
            } else {
                // User-defined range refresh, e.g.
                // `REFRESH MATERIALIZED VIEW my_view RANGE FROM '2025-05-05T01:00' TO '2025-05-05T02:00';`
                // Consider actual min/max timestamps in the table data to avoid redundant query executions.
                minTs = Math.max(rangeFrom, baseTableReader.getMinTimestamp());
                maxTs = Math.min(rangeTo, baseTableReader.getMaxTimestamp());
            }
        } else {
            // Full refresh, i.e. someone has run REFRESH FULL SQL.
            // When the table is empty, min/max timestamps are set to Long.MAX_VALUE / LONG.MIN_VALUE,
            // so we end up skipping the refresh.
            minTs = baseTableReader.getMinTimestamp();
            maxTs = baseTableReader.getMaxTimestamp();
            refreshContext.toBaseTxn = lastTxn;
        }

        // In case of incremental or full refresh we may need to do the following:
        //   * remove incomplete periods from the refresh interval
        //   * include complete periods into the refresh interval if we never refreshed them (lastPeriodHi)
        //   * remove intervals older than the refresh limit
        if (!rangeRefresh) {
            // Check if we're doing incremental/full refresh on a period mat view.
            // If so, we may need to remove incomplete periods from the final refresh interval.
            if (viewDefinition.getPeriodLength() > 0) {
                final long periodHi = getCompletePeriodHi(viewDefinition, now);

                // Remove incomplete periods from both txn intervals and refresh interval.
                intersectIntervals(refreshIntervals, Long.MIN_VALUE, periodHi);
                maxTs = Math.min(maxTs, periodHi);

                if (incrementalRefresh) {
                    // Incremental refresh on a period mat view works in a special way.
                    // We need to refresh whatever is in the txn intervals and all periods
                    // that became complete since the last refresh.
                    long periodLo = viewState.getLastPeriodHi();
                    if (periodLo == Numbers.LONG_NULL) {
                        periodLo = baseTableReader.getMinTimestamp();
                    }
                    // [periodLo, periodHi] includes both ends, so it holds a row even when the base table's first
                    // row lies on periodHi itself.
                    if (periodLo <= periodHi) {
                        if (refreshIntervals != null) {
                            unionIntervals(refreshIntervals, periodLo, periodHi);
                            minTs = refreshIntervals.getQuick(0);
                            maxTs = refreshIntervals.getQuick(refreshIntervals.size() - 1);
                        } else {
                            // When updateRefreshIntervals0() cannot read the WAL transactions, minTs holds the
                            // base table's first row. Keep it, so that the refresh also covers the rows that
                            // those transactions wrote before lastPeriodHi.
                            minTs = Math.min(minTs, periodLo);
                            maxTs = periodHi;
                        }
                        // Bump lastPeriodHi once we're done.
                        // lastPeriodHi is exclusive, but the local periodHi value is inclusive.
                        refreshContext.periodHi = periodHi + 1;
                    } else {
                        // No complete period that the view has not refreshed holds a base row. Record periodHi
                        // anyway: the refresh that runs once a period completes starts at lastPeriodHi, or at the
                        // base table's first row when there is none.
                        // - Starting at the first row would skip a bucket that crosses periodHi when a range
                        //   replace deletes the bucket's rows in the incomplete period: that moves the first row
                        //   past them.
                        // - An ALTER that moves the period end earlier, such as a new TIME ZONE or LENGTH, or a
                        //   clock step back leaves lastPeriodHi past periodHi. Starting there would skip the rows
                        //   that this refresh trims between periodHi and lastPeriodHi, so rewind it.
                        refreshContext.periodHi = periodHi + 1;
                    }
                } else {
                    // It's a full refresh, so we'll need to bump lastPeriodHi once we're done.
                    refreshContext.periodHi = periodHi + 1;
                }
            }

            // Check if refresh limit should be applied.
            final int refreshLimitHoursOrMonths = viewDefinition.getRefreshLimitHoursOrMonths();
            if (refreshLimitHoursOrMonths != 0) {
                // Cap only the data frontier by `now`: stale ingestion and future-dated
                // base/view rows must not push the boundary past the present. Do not apply
                // that cap to backfillFrontier or the accepted-backfill frontier. They record
                // the anchor that protects an accepted backfill, and a backward wall-clock
                // step must not retreat the boundary over that row. The wall-clock escape
                // hatch restores the original wall-clock-only boundary.
                long rawBoundary;
                final boolean isWallClockBoundary = configuration.isMatViewRefreshLimitWallClockEnabled();
                if (isWallClockBoundary) {
                    rawBoundary = MatViewBackfillValidator.boundaryFromAnchor(driver, now, refreshLimitHoursOrMonths);
                } else {
                    long dataFrontier = baseTableReader.getMaxTimestamp();
                    try (TableReader viewReader = engine.getReader(viewToken)) {
                        final long viewMaxTs = viewReader.getMaxTimestamp();
                        if (viewMaxTs != Long.MIN_VALUE && (dataFrontier == Long.MIN_VALUE || viewMaxTs > dataFrontier)) {
                            dataFrontier = viewMaxTs;
                        }
                    }
                    // Empty base AND empty view both report Long.MIN_VALUE; fall back to now to avoid underflow.
                    final long dataAnchor = dataFrontier == Long.MIN_VALUE ? now : Math.min(dataFrontier, now);
                    rawBoundary = MatViewBackfillValidator.boundaryFromAnchor(driver, dataAnchor, refreshLimitHoursOrMonths);

                    final long backfillFrontier = viewState.getBackfillFrontier();
                    if (backfillFrontier != Long.MIN_VALUE) {
                        // Apply the current LIMIT to the recorded anchor. This keeps the
                        // accepted bucket frozen across clock retreat while still allowing an
                        // ALTER that extends LIMIT to move the boundary down intentionally.
                        rawBoundary = Math.max(
                                rawBoundary,
                                MatViewBackfillValidator.boundaryFromAnchor(driver, backfillFrontier, refreshLimitHoursOrMonths)
                        );
                    }

                    // Preserve the committed refresh floor across clock retreat only while
                    // the LIMIT that produced it is still active. ALTER may intentionally
                    // move the boundary in either direction, so a floor from another LIMIT
                    // must not constrain the first refresh under the new definition.
                    if (viewState.getLastRefreshFrozenBoundaryLimitHoursOrMonths() == refreshLimitHoursOrMonths) {
                        final long lastRefreshFloor = viewState.getLastRefreshFrozenBoundaryFloor();
                        if (lastRefreshFloor != Numbers.LONG_NULL) {
                            rawBoundary = Math.max(rawBoundary, lastRefreshFloor);
                        }
                    }
                }
                // Stage the snapped boundary floor on the refresh context. commitMatView publishes
                // it as the committed floor only after the REPLACE_RANGE commit lands, so a refresh
                // that aborts pre-commit never leaves an orphan floor that does not correspond to
                // actual REPLACE_RANGE coverage. The backfill validator and
                // materialized_views().backfill_max_ts clamp their accepted floor to it, so user
                // backfill sits at or below it and survives later REPLACE_RANGE commits even when
                // ALTER SET REFRESH LIMIT changes the current LIMIT in between. Stage it before the
                // accepted-backfill frontier's fold below: that frontier can hold a commit that
                // passed the check and then failed, and must not reach the persisted floor.
                // Stage the floor on the SAME tz-aware grid the validator and REPLACE_RANGE use
                // (createBucketSampler mirrors intervalIterator), so the validator's clamp is
                // consistent for ALIGN TO CALENDAR TIME ZONE views.
                final TimestampSampler publishSampler = viewState.getRefreshBucketSampler(viewDefinition);
                // MatViewDefinition refuses the sampler params that createBucketSampler() cannot read; the check below
                // stays as a fail-safe for builds without assertions
                assert publishSampler != null;
                if (publishSampler != null) {
                    refreshContext.pendingFrozenBoundaryFloor = MatViewBackfillValidator.safeRoundBoundary(publishSampler, rawBoundary);
                    refreshContext.pendingFrozenBoundaryLimitHoursOrMonths = refreshLimitHoursOrMonths;
                    // A refresh that can replace a bucket publishes the staged floor as the running
                    // refresh floor, which the backfill validator caps at until the unlock, and only
                    // then reads the accepted-backfill frontier below. The validator records an
                    // accepted backfill in that frontier and then reads the running floor again, so
                    // either this refresh folds the backfill, or the validator refuses a row above this
                    // floor, which is at or below every bucket this refresh replaces.
                    if (!isWallClockBoundary && Math.max(minTs, rawBoundary) <= maxTs) {
                        runBeforeRunningRefreshFloorPublishSeamForTesting();
                        viewState.setRunningRefreshFrozenBoundaryFloor(refreshContext.pendingFrozenBoundaryFloor);
                        isRunningRefreshFloorPublished = true;
                        runRunningRefreshFloorPublishedSeamForTesting();
                    }
                }
                if (!isWallClockBoundary) {
                    // The accepted-backfill frontier covers backfills the view's WAL has not applied,
                    // which backfillFrontier misses, so an anchor that moved back since the check cannot
                    // pull the boundary over them. Fold it under the LIMIT this refresh runs with and,
                    // when the definition read after the frontier has another non-zero LIMIT, under that
                    // one too: an ALTER that shrank the LIMIT after this refresh read its definition lets
                    // the validator accept rows that the longer LIMIT would replace.
                    final long acceptedBackfillFrontier = viewState.getAcceptedBackfillFrontier();
                    if (acceptedBackfillFrontier != Long.MIN_VALUE) {
                        rawBoundary = Math.max(
                                rawBoundary,
                                MatViewBackfillValidator.boundaryFromAnchor(driver, acceptedBackfillFrontier, refreshLimitHoursOrMonths)
                        );
                        final int currentLimitHoursOrMonths = syncViewDefinition(viewToken, viewState).getRefreshLimitHoursOrMonths();
                        if (currentLimitHoursOrMonths != 0 && currentLimitHoursOrMonths != refreshLimitHoursOrMonths) {
                            rawBoundary = Math.max(
                                    rawBoundary,
                                    MatViewBackfillValidator.boundaryFromAnchor(driver, acceptedBackfillFrontier, currentLimitHoursOrMonths)
                            );
                        }
                    }
                }
                // The interval iterators snap minTs down to the containing bucket floor
                // (FixedOffsetIntervalIterator.ofCommon and TimeZoneIntervalIterator.of),
                // so refresh always processes whole buckets even when the boundary lands
                // mid-bucket. The backfill validator (separate layer) replicates the same
                // snap so the managed/frozen split is bucket-aligned on both sides.
                // boundaryFromAnchor saturates to Long.MIN_VALUE on overflow (absurd limit)
                // instead of using a wrapped boundary -- see MatViewBackfillValidator.
                minTs = Math.max(minTs, rawBoundary);
                intersectIntervals(refreshIntervals, minTs, Long.MAX_VALUE);
            }
        }

        // Partition clip. Every non-FULL refresh except the view's first build (incremental, the
        // min..max recompute after missing WAL files, period timer, user RANGE) recomputes only the
        // buckets that overlap an existing base partition, so its REPLACE_RANGE commits never delete
        // view rows in a range the base no longer holds, such as partitions that TTL dropped. The clip
        // intersects the working intervals with the base reader's partition ranges; the gaps between
        // partitions become gaps in the working intervals, and the interval iterator commits a
        // separate replace range on each side of a gap. It changes only the job-owned scratch list,
        // never the cached intervals in MatViewState.getRefreshIntervals(). A gap that a replace range can
        // cross without deleting view rows stays in the working intervals, so it costs no commit. FULL
        // rebuilds every row, and the first build, which runs while the refresh position is -1, has no rows
        // to keep, so both skip the clip and recompute the base's whole [minTs, maxTs] in one contiguous
        // range.
        if ((incrementalRefresh || rangeRefresh) && !isFirstBuild && minTs <= maxTs) {
            final TimestampDriver.TimestampCeilMethod partitionCeilMethod =
                    driver.getPartitionCeilMethod(baseTableReader.getPartitionedBy());
            // Refresh runs only on WAL bases, and a WAL table is always partitioned by time.
            assert partitionCeilMethod != null;
            if (refreshIntervals == null) {
                // No working intervals (min..max recompute, period timer, user RANGE): the clip starts
                // from [minTs, maxTs]. clusteredIntervals is free, since only the branch that leaves
                // refreshIntervals non-null fills it.
                clusteredIntervals.clear();
                clusteredIntervals.add(minTs, maxTs);
                refreshIntervals = clusteredIntervals;
            }
            // Rounds timestamps down to their view buckets as the refresh's interval iterator does, which
            // the gap check needs. The refresh sets the iterator up again for its own iteration below.
            final SampleByIntervalIterator bucketIterator = viewSeqTxn != Numbers.LONG_NULL
                    ? intervalIterator(
                    driver,
                    viewDefinition.getTimestampSampler(),
                    viewDefinition.getTzRules(),
                    viewDefinition.getFixedOffset(),
                    viewDefinition.getSamplingIntervalUnit(),
                    null,
                    minTs,
                    maxTs,
                    1,
                    refreshContext.stepPerInterval
            )
                    : null;
            clipToPartitionRanges(baseTableReader, partitionCeilMethod, refreshIntervals, minTs, maxTs, bucketIterator, viewToken, viewSeqTxn);
            if (refreshIntervals.size() > 0) {
                minTs = refreshIntervals.getQuick(0);
                maxTs = refreshIntervals.getQuick(refreshIntervals.size() - 1);
            } else {
                // No base partition overlaps the working intervals. Nothing is left to recompute, and
                // refreshNoIntervals() still commits the base txn and the period the refresh reached.
                minTs = Long.MAX_VALUE;
                maxTs = Long.MIN_VALUE;
            }
        }

        // Sealed zone clip. Every refresh, FULL and the first build included, leaves out the buckets that sit in the
        // view's read-only partitions, see clipSealedPartitions(). Like the partition clip, it changes only the
        // job-owned scratch list, and the interval iterator commits a separate replace range on each side of the
        // range it removes. When nothing is left, refreshNoIntervals() commits the base txn and the period the
        // refresh reached, so the view stays valid and its refresh position moves on.
        if (minTs <= maxTs) {
            final LongList clippedIntervals = clipSealedPartitions(
                    viewDefinition,
                    viewState,
                    walWriter.getMetadata().getTimestampType(),
                    driver,
                    refreshIntervals,
                    minTs,
                    maxTs
            );
            if (clippedIntervals != null) {
                refreshIntervals = clippedIntervals;
                if (refreshIntervals.size() > 0) {
                    minTs = refreshIntervals.getQuick(0);
                    maxTs = refreshIntervals.getQuick(refreshIntervals.size() - 1);
                } else {
                    if (rangeRefresh && rangeFrom != Numbers.LONG_NULL) {
                        LOG.advisory().$("materialized view range refresh has nothing to refresh, the range lies in read-only partitions [view=")
                                .$(viewToken)
                                .$(", from=").$ts(driver, rangeFrom)
                                .$(", to=").$ts(driver, rangeTo)
                                .I$();
                    }
                    minTs = Long.MAX_VALUE;
                    maxTs = Long.MIN_VALUE;
                }
            }
        }

        // Policy-dropped partition clip. Incremental and period refreshes leave out buckets that start in
        // missing partitions past an external retention policy's drop boundary, so a late base row does not
        // recreate a dropped partition with a partial set of buckets. Explicit user RANGE and FULL refreshes
        // skip this clip so they can still rebuild dropped partitions while the base table retains the rows.
        if ((incrementalRefresh || (rangeRefresh && rangeFrom == Numbers.LONG_NULL)) && !isFirstBuild && minTs <= maxTs) {
            assert refreshIntervals != null;
            if (clipDroppedPartitions(
                    viewDefinition,
                    walWriter.getMetadata().getTimestampType(),
                    driver,
                    refreshIntervals,
                    minTs,
                    maxTs
            )) {
                if (refreshIntervals.size() > 0) {
                    minTs = refreshIntervals.getQuick(0);
                    maxTs = refreshIntervals.getQuick(refreshIntervals.size() - 1);
                } else {
                    minTs = Long.MAX_VALUE;
                    maxTs = Long.MIN_VALUE;
                }
            }
        }

        // The iterator over the refresh's range, which may yield no interval, or null for an empty range.
        SampleByIntervalIterator intervalIterator = null;
        if (minTs <= maxTs) {
            final TimestampSampler timestampSampler = viewDefinition.getTimestampSampler();
            final long approxBucketSize = timestampSampler.getApproxBucketSize();
            final long rowsPerQuery = configuration.getMatViewRowsPerQueryEstimate();

            long step = estimateBucketsForRows(rowsPerQuery, driver, baseTableReader, approxBucketSize);
            final long maxStepDuration = driver.fromMicros(configuration.getMatViewMaxRefreshStepUs());
            while (step > 1 && approxStepDuration(step, approxBucketSize) > maxStepDuration) {
                // the step is too large, check the duration of a 2x smaller step;
                // that's to avoid overflows in the interval iterator
                step = Math.max(1, step / 2);
            }
            // Compute one step per cluster so a narrow cluster does not pin
            // the step on wider clusters (and vice versa). The iterator's
            // gap-skip then excises gaps between clusters cheaply, and each
            // step-group's cursor filter is tight to one cluster.
            //
            // Note: refreshIntervals may have been mutated since clustering by
            // the period-mat-view branch (unionIntervals/intersectIntervals
            // above) and by the partition clip. We compute per-cluster steps
            // from the current list, since that is what the iterator is about
            // to receive.
            refreshContext.approxBucketSize = approxBucketSize;
            refreshContext.refreshIntervals = refreshIntervals;
            refreshContext.naturalStep = step;
            computePerClusterSteps(refreshIntervals, approxBucketSize, step, refreshContext.stepPerInterval);

            // there are no concurrent accesses to the sampler at this point as we've locked the state
            intervalIterator = intervalIterator(
                    driver,
                    timestampSampler,
                    viewDefinition.getTzRules(),
                    viewDefinition.getFixedOffset(),
                    viewDefinition.getSamplingIntervalUnit(),
                    refreshIntervals,
                    minTs,
                    maxTs,
                    step,
                    refreshContext.stepPerInterval
            );

            // The iterator may yield no intervals even for a non-empty range: it skips buckets that no txn
            // interval intersects, and the period and refresh limit may trim all txn intervals away. Leave
            // the iterator null in that case, so that insertAsSelect() commits the watermark without running
            // the query; otherwise, the view would stay 'refreshing' forever (#7772). Calling next() here
            // is safe since insertAsSelect() rewinds the iterator before using it.
            if (intervalIterator.next()) {
                refreshContext.intervalIterator = intervalIterator;
            }
        }

        if (isRefreshWithoutLimit(viewDefinition)) {
            // A refresh that planned without REFRESH LIMIT takes no part in the frozen-zone protocol (and, for
            // non-FULL refreshes, merges empty base partition gaps), while the backfill check reads the current
            // definition: an ALTER that adds a limit lets the check accept rows that this refresh replaces,
            // including rows in merged gaps. The refresh publishes the floor of its lowest bucket, where its first
            // REPLACE_RANGE starts at the earliest, which caps the check, and reads the definition again. An
            // incremental, period or user RANGE refresh writes nothing before insertAsSelect(), so it plans again
            // under a limit that appeared (for incremental and period, through the protocol, which folds backfills
            // accepted before this publication; for user RANGE, with every base partition gap kept unmerged). A FULL
            // has truncated by now and rebuilds the view whole, see readFullRefreshDefinition(). A user RANGE that
            // already read a REFRESH LIMIT keeps every gap unmerged and overwrites base-partition buckets in its
            // range whatever the limit, so it does not enter this block.
            runBeforeRunningRefreshFloorPublishSeamForTesting();
            viewState.setRunningRefreshFrozenBoundaryFloor(
                    refreshContext.intervalIterator != null ? refreshContext.intervalIterator.getMinTimestamp() : Numbers.LONG_NULL
            );
            if (incrementalRefresh || rangeRefresh) {
                runLowestBucketRunningRefreshFloorPublishedSeamForTesting();
                final MatViewDefinition latestDefinition = syncViewDefinition(viewToken, viewState);
                if (!isRefreshWithoutLimit(latestDefinition)) {
                    viewState.setRunningRefreshFrozenBoundaryFloor(Numbers.LONG_NULL);
                    return findRefreshIntervals(baseTableReader, latestDefinition, viewState, walWriter, lastRefreshTxn, rangeFrom, rangeTo);
                }
            }
        }

        if (refreshContext.intervalIterator != null) {
            LOG.info().$("refreshing materialized view [view=").$(viewToken)
                    .$(", baseTable=").$(baseTableToken)
                    .$(", fromTxn=").$(lastRefreshTxn)
                    .$(", toTxn=").$(refreshContext.toBaseTxn)
                    .$(", periodHi=").$ts(driver, refreshContext.periodHi)
                    .$(", iteratorMinTs=").$ts(driver, intervalIterator.getMinTimestamp())
                    .$(", iteratorMaxTs=").$ts(driver, intervalIterator.getMaxTimestamp())
                    .$("), iteratorStep=").$(refreshContext.naturalStep)
                    .I$();
        } else if (intervalIterator != null) {
            LOG.info().$("no intervals to refresh in materialized view [view=").$(viewToken)
                    .$(", baseTable=").$(baseTableToken)
                    .$(", fromTxn=").$(lastRefreshTxn)
                    .$(", toTxn=").$(refreshContext.toBaseTxn)
                    .$(", periodHi=").$ts(driver, refreshContext.periodHi)
                    .$(", iteratorMinTs=").$ts(driver, intervalIterator.getMinTimestamp())
                    .$(", iteratorMaxTs=").$ts(driver, intervalIterator.getMaxTimestamp())
                    .I$();
        } else {
            LOG.info().$("no intervals to refresh in materialized view [view=").$(viewToken)
                    .$(", baseTable=").$(baseTableToken)
                    .$(", fromTxn=").$(lastRefreshTxn)
                    .$(", toTxn=").$(refreshContext.toBaseTxn)
                    .$(", periodHi=").$ts(driver, refreshContext.periodHi)
                    .I$();
        }

        if (isRunningRefreshFloorPublished && refreshContext.intervalIterator == null) {
            // The accepted-backfill frontier, the period, the partition clip or the sealed zone
            // clip left nothing to replace: the refresh commits no REPLACE_RANGE, so it caps no
            // backfill.
            viewState.setRunningRefreshFrozenBoundaryFloor(Numbers.LONG_NULL);
        }
        return refreshContext;
    }

    private boolean fullRefresh(MatViewRefreshTask refreshTask) {
        final TableToken viewToken = refreshTask.matViewToken;
        assert viewToken != null;
        final long refreshTriggerTimestamp = refreshTask.refreshTriggerTimestamp;

        final MatViewState viewState = stateStore.getViewState(viewToken);
        if (viewState == null || viewState.isDropped()) {
            return false;
        }

        if (isRefreshBlocked(viewToken)) {
            clearBlockedFullRefresh(viewToken, viewState, refreshTask.fullRefreshOwner);
            LOG.info().$("skipping materialized view full refresh, view is in the refresh block list [view=").$(viewToken).I$();
            return false;
        }

        // A fresh queue task publishes a distinct full-refresh owner. A handoff task carries the owner
        // that already lost the latch; if terminal cleanup consumed it, the stale delivery is a no-op.
        // The owner mint precedes the suspended gate: a suspended exit must leave the request parked
        // on the marker so RESUME WAL's reenqueuePendingOnResume can redeliver it. Consuming the
        // ownerless task before the mint silently lost a REFRESH FULL issued while suspended.
        final Object fullRefreshOwner;
        if (refreshTask.fullRefreshOwner == null) {
            fullRefreshOwner = viewState.markAsPendingFullRefreshAndGetOwner();
        } else {
            fullRefreshOwner = refreshTask.fullRefreshOwner;
            if (!viewState.isPendingFullRefreshOwner(fullRefreshOwner)) {
                return false;
            }
        }
        refreshTask.fullRefreshOwner = fullRefreshOwner;

        if (isViewWriteSuspended(viewToken)) {
            // The owner stays parked on the marker; the resume path redelivers it.
            LOG.debug().$("skipping full refresh, materialized view is suspended [view=").$(viewToken).I$();
            return false;
        }

        if (viewState.isDefinitionPending()) {
            // An ALTER MATERIALIZED VIEW ... AS waits in the view's WAL, and one rebuild under one reading of the
            // view's SQL cannot tell the base rows committed before the statement from those after it. The owner
            // stays parked on the marker, as for a suspended view, and the WAL apply job redelivers it as it applies
            // or skips the definition event (reenqueuePendingOnResume). The FULL takes no latch, writer or reader, so
            // a lock holder's release that redelivers it before then finds it parked again at no cost.
            logDefinitionWait(viewToken, viewState, "full");
            return false;
        }

        if (deferOrReconcilePendingRefreshWal(viewToken, viewState, refreshTask, "full", false)) {
            return false;
        }

        if (!tryLockForFullRefresh(viewState)) {
            LOG.debug().$("could not lock materialized view for full refresh, the lock holder enqueues it on release [view=")
                    .$(viewToken).I$();
            return false;
        }
        viewState.claimPendingFullRefreshHandoff();

        // Capture the marker identity BEFORE the base reader snapshot is fixed. A marker observed
        // here describes base commits that predate its publication, so the rebuild below covers
        // them by construction. Captured any later (after getReader), a publication in between
        // could describe a commit the fixed snapshot does not contain, and the identity clear at
        // the success site would wrongly consume it.
        final Object preSnapshotMarker = viewState.getPendingInvalidationMarker();

        // Read again after each check below that waits for the view's WAL; the catch blocks and the kickstart of an
        // IMMEDIATE view use the definition read last.
        MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
        boolean isFullRefreshDeferred = false;
        // Set once the auth-refusal catch below defers this invocation's own refused owner, or once
        // the rename branch below re-enqueues this invocation's owner under the updated token; the
        // finally hands it to finalizeAndUnlock0, which suppresses only that owner's wake.
        Object suppressedFullRefreshOwner = null;
        // Set when this invocation parks its owner until the view's own WAL is applied, see below.
        boolean isParkedOnViewWal = false;
        // Set when this invocation parks its owner until a pending definition is applied or skipped, see below.
        boolean isParkedOnDefinition = false;
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            // FULL on an invalid view rebuilds it under the latest definition, so it waits while the view's own WAL
            // has unapplied transactions. It parks its owner on the view's marker, as for a suspended view, and the
            // WAL apply job redelivers it once it has applied the view's WAL (reenqueuePendingOnResume). The check
            // runs under the latch, which a base change also holds while it writes. The park suppresses this
            // owner's own wake on unlock, or the release would redeliver it at once and the job would spin, and
            // re-checks the view's WAL after the unlock, see redeliverParkedFullRefresh().
            if (viewState.isInvalid() && hasUnappliedViewWal(viewToken)) {
                LOG.info().$("materialized view WAL is not applied, full refresh waits for it [view=").$(viewToken).I$();
                isFullRefreshDeferred = true;
                suppressedFullRefreshOwner = fullRefreshOwner;
                isParkedOnViewWal = true;
                return false;
            }
            // A base change marks the view invalid under the latch before it writes its definition event, and only
            // RESUME, which waits for the view's whole WAL, makes the view valid again. So once the check above passed,
            // the view's WAL holds no base change that has not applied, and none comes while this FULL holds the
            // latch: the base table name read now is the one the rebuild reads, also after an apply that landed
            // between the read above and the check.
            viewDefinition = syncViewDefinition(viewToken, viewState);

            final TableToken baseTableToken = verifyBaseTableToken(viewDefinition, viewState, walWriter);
            if (baseTableToken == null) {
                runFullRefreshTerminalFailureSeamForTesting();
                return false;
            }

            if (!baseTableToken.isWal()) {
                refreshFailState(viewDefinition, viewState, walWriter, "base table is not a WAL table");
                return false;
            }
            // The statement refused a base the view cannot refresh from, and the refresh job checks again before it
            // truncates: such a base fails the refresh with the view's rows in place.
            final CharSequence baseTableKindRefusal = getBaseTableKindRefusal(viewToken, baseTableToken);
            if (baseTableKindRefusal != null) {
                refreshFailState(viewDefinition, viewState, walWriter, baseTableKindRefusal);
                return false;
            }
            // Two concurrent base changes of ALTER MATERIALIZED VIEW ... WITH BASE can leave the view on a dependency
            // loop after the statement checked it, and no refresh can follow a loop.
            if (engine.getDependentViewGraph().isOnDependencyLoop(viewDefinition)) {
                refreshFailState(viewDefinition, viewState, walWriter, getDependencyLoopRefusal(viewToken, viewDefinition.getBaseTableName()));
                return false;
            }

            // Steps:
            // - truncate view (only when no REFRESH LIMIT is set; the WAL apply keeps read-only partitions)
            // - compile view and insert as select on all base table partitions
            // - write the result set to WAL (or directly to table writer O3 area)
            // - apply resulting commit
            // - update applied to txn in MatViewStateStore
            runFullRefreshDefinitionReadSeamForTesting();
            try (TableReader baseTableReader = engine.getReader(baseTableToken)) {
                // The designated timestamp type check, on the reader the rebuild reads.
                final CharSequence baseTableTimestampRefusal = getBaseTableTimestampRefusal(
                        viewToken,
                        baseTableToken,
                        walWriter.getMetadata().getTimestampType(),
                        baseTableReader.getMetadata().getTimestampType()
                );
                if (baseTableTimestampRefusal != null) {
                    refreshFailState(viewDefinition, viewState, walWriter, baseTableTimestampRefusal);
                    return false;
                }
                // The reader can hold base rows committed after an ALTER MATERIALIZED VIEW ... AS returned whose
                // definition event still waits in the view's WAL: the statement and the rows after it can land after
                // the check before the latch. The FULL parks as on the view's WAL above, before it writes anything, and
                // checks again after the unlock, see redeliverParkedFullRefresh(). Otherwise it rebuilds with the
                // definition read now, which differs from the one above in its SQL text alone.
                if (viewState.isDefinitionPending()) {
                    logDefinitionWait(viewToken, viewState, "full");
                    isFullRefreshDeferred = true;
                    suppressedFullRefreshOwner = fullRefreshOwner;
                    isParkedOnDefinition = true;
                    return false;
                }
                viewDefinition = readFullRefreshDefinition(viewToken, viewState);
                // Operate SQL on a fixed reader that has known max transaction visible. The reader
                // is used to initialize base table readers returned from the refreshExecutionContext.getReader()
                // call, so that all of them are at the same txn.
                engine.detachReader(baseTableReader);
                refreshSqlExecutionContext.of(baseTableReader, viewToken, viewDefinition.isPassthrough());
                try {
                    final int preflight = preflightMaterialization(
                            viewDefinition,
                            viewState,
                            walWriter,
                            refreshTask,
                            true,
                            FAILURE_MODE_INVALIDATE
                    );
                    if (preflight != PREFLIGHT_READY) {
                        if (preflight == PREFLIGHT_DEFERRED) {
                            isFullRefreshDeferred = true;
                            suppressedFullRefreshOwner = fullRefreshOwner;
                        }
                        return false;
                    }
                    // Preflight avoids predictable destructive failures, but does not
                    // make the rebuild atomic. Later cursor opens can still reject a
                    // changed source after this truncate; failure does not restore rows.
                    runBaseReaderSnapshotSeamForTesting();
                    // With REFRESH LIMIT set, FULL preserves the frozen zone: the
                    // per-interval REPLACE_RANGE commits inside insertAsSelect rewrite
                    // managed-zone buckets atomically while rows below the boundary stay
                    // put. Without REFRESH LIMIT there is no frozen zone, so the legacy
                    // wipe-then-reinsert is safe and avoids leaving orphan managed-zone
                    // buckets when base data has gone missing. The escape-hatch config
                    // also forces the legacy truncate so the whole frozen-zone feature
                    // reverts together. Users who want to discard the frozen-zone backfill
                    // on a view with REFRESH LIMIT set should DROP and recreate the view.
                    //
                    // A view's truncate removes only the writable partitions and keeps every logical partition that has
                    // a read-only part, see TableWriter.removeWritablePartitions(). So views with or able to get
                    // read-only partitions still truncate here before rebuilding, which also clears pending rows in
                    // the view's WAL and open-period rows of a PERIOD view. While this refresh holds the latch (and
                    // after resetInvalidState sets lastRefreshBaseTxn to -1), hasRunningRefreshBelow() reports a
                    // running refresh across every timestamp, so Enterprise's seal gate holds new seals until the
                    // rebuild finishes.
                    //
                    // A limit that an ALTER adds once readFullRefreshDefinition() read none
                    // meets the floor below every row that it published, so the backfill
                    // check accepts no row that this truncate deletes.
                    if (viewDefinition.getRefreshLimitHoursOrMonths() == 0
                            || configuration.isMatViewRefreshLimitWallClockEnabled()) {
                        fencedTruncateSoft(walWriter);
                    }

                    resetInvalidState(viewState, walWriter, baseTableToken);

                    // Seam fires after resetInvalidState, modelling an INVALIDATE that arrives during the
                    // pump while the lock and a fixed base snapshot are held.
                    runHoldingLockSeamForTesting();

                    final RefreshContext refreshContext = findRefreshIntervals(baseTableReader, viewDefinition, viewState, walWriter, Numbers.LONG_NULL);
                    // FULL rebuilds every row under one reading of the view's SQL, so it does not stop on an
                    // invalidation that the bare-name guard published during the rebuild: the invalidation
                    // stays pending, and the release wakes it unless the rebuild's snapshot covered it.
                    final boolean refreshed = insertAsSelect(
                            viewDefinition,
                            viewState,
                            walWriter,
                            refreshContext,
                            refreshTriggerTimestamp,
                            refreshTask,
                            false,
                            FAILURE_MODE_INVALIDATE
                    );
                    if (refreshContext.requestDeferred) {
                        refreshFailState(
                                viewDefinition,
                                viewState,
                                walWriter,
                                "base table is under heavy DDL changes during full refresh"
                        );
                        isFullRefreshDeferred = true;
                        suppressedFullRefreshOwner = fullRefreshOwner;
                        return false;
                    }
                    // A null interval iterator cannot leave refreshed false here: the pump reset the
                    // watermark to -1 (resetInvalidState), findRefreshIntervals stamps toBaseTxn with the
                    // reader's seqTxn (>= 0 for a WAL table), so insertAsSelect's no-interval branch always
                    // advances the watermark and returns true. The assert pins that invariant.
                    assert refreshed || refreshContext.intervalIterator != null;
                    if (refreshed) {
                        viewState.recordFullRefreshSuccess(baseTableToken, refreshContext.toBaseTxn);
                        if (!viewState.clearPendingInvalidationIfCoveredByLastFullRefresh()
                                && viewState.getPendingInvalidationReason(preSnapshotMarker) != null) {
                            // Provenance-free markers (2-arg enqueueInvalidate publications) can never
                            // pass the coverage check, but this rebuild covers the captured marker by
                            // construction: it was published before the fixed base reader existed.
                            // Clear exactly that identity; a newer publication minted a new object, so
                            // the CAS fails and the post-release handoff wakes it conservatively.
                            viewState.clearPendingInvalidation(preSnapshotMarker);
                        }
                        publishBareNameSwitchAboveRefreshPosition(baseTableToken, viewDefinition, viewState);
                    }
                } finally {
                    refreshSqlExecutionContext.clearReader();
                    engine.attachReader(baseTableReader);
                }
            } catch (Throwable th) {
                // A demote that flips the read-only flag mid-refresh makes the commit fence refuse from
                // inside the pump; re-throw so the outer catch defers (retry-later) instead of invalidating.
                rethrowReadOnlyRefusal(th);
                LOG.error()
                        .$("could not perform full refresh [view=").$(viewToken)
                        .$(", baseTable=").$(baseTableToken)
                        .$(", ex=").$(th)
                        .I$();
                refreshFailState(viewDefinition, viewState, walWriter, th);
                return false;
            }
        } catch (Throwable th) {
            if (isTableSuspendedError(th)) {
                isFullRefreshDeferred = true;
                LOG.info().$("skipping full refresh, materialized view is suspended [view=").$(viewToken).I$();
                return false;
            }
            if (th instanceof CairoException ex && ex.isAuthorizationError()) {
                // A read-only refusal from the role gate (a demote racing this refresh; the writer
                // acquire or the commit fence inside the pump refuses). This is a transient role
                // condition, NOT a refresh failure: defer -- keep the owner facet pending on the
                // marker and do NOT re-enqueue. The refusal can outlive this pass while the engine
                // still reports writable (the demote TOCTOU, sticky in the enterprise chokepoint
                // tests), so both retry channels would feed the same refused acquire forever: a
                // handleErrorRetryRefresh re-enqueue AND the finally's owner wake each redeliver the
                // owner-carrying task the same drain loop just refused. Mirror invalidateView's
                // self-deferral instead: hand the finally the owner this attempt carried;
                // finalizeAndUnlock0 suppresses exactly that identity and still wakes a newer FULL
                // publication. The retained owner waits for out-of-band redelivery (a later
                // lock-holder's finalize, RESUME WAL, a fresh REFRESH FULL, or promote-time rebuild).
                // The refresh gates key on hasPendingInvalidationReason(), so an owner-only marker
                // does not freeze the view: the next ordinary refresh holder IS the redelivery.
                isFullRefreshDeferred = true;
                suppressedFullRefreshOwner = fullRefreshOwner;
                LOG.debug().$("materialized view full refresh deferred, node is read-only [view=").$(viewToken).I$();
                return false;
            }
            // Retain the exact full owner before attempting retry publication. enqueue may allocate and
            // throw; clearing ownership in finally would otherwise lose both marker and task.
            isFullRefreshDeferred = true;
            if (handleErrorRetryRefresh(th, viewToken, stateStore, refreshTask)) {
                // Full refresh is re-scheduled. The only handleErrorRetryRefresh branch reachable from
                // here is the rename branch (the catch above intercepts authorization errors first),
                // and it re-enqueued this task's owner for the updated token. That re-enqueue is the
                // single authoritative redelivery: hand the owner to the finally so finalizeAndUnlock0
                // does not queue a duplicate wake for the stale token. A newer FULL publication minted
                // a different owner and still wakes normally.
                suppressedFullRefreshOwner = fullRefreshOwner;
                return false;
            }
            isFullRefreshDeferred = false;
            // If we're here, we either couldn't obtain the WAL writer or the writer couldn't write
            // invalid state transaction. Update the in-memory state and call it a day.
            LOG.error()
                    .$("could not perform full refresh, unexpected error [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
            refreshFailState(viewDefinition, viewState, null, th);
            return false;
        } finally {
            try {
                if (!isFullRefreshDeferred) {
                    viewState.clearPendingFullRefresh(fullRefreshOwner);
                }
            } finally {
                // A base invalidation newer than the full snapshot, from another base token/epoch, or without
                // txn provenance remains pending; the post-release handoff wakes it. A successful full pump
                // consumed only a known marker covered by its fixed reader. finalizeAndUnlock0 additionally
                // suppresses the wake for this invocation's own handed-off owner (suppressedFullRefreshOwner):
                // the auth-refusal branch retains it for out-of-band redelivery, and the rename branch already
                // re-enqueued it for the updated token, so re-queueing either would double-feed. A newer FULL
                // publication minted a different owner and wakes normally. The nested finally keeps the unlock
                // unconditional: clearPendingFullRefresh allocates a replacement marker when a reason shares it,
                // and a clear that throws must not leave the latch held (the surviving owner facet is then
                // redelivered by the handoff and re-runs once, which is bounded and safe). Same pattern as
                // clearBlockedFullRefresh.
                finalizeAndUnlock0(engine, stateStore, viewToken, viewState, true, null, suppressedFullRefreshOwner);
                if (isParkedOnViewWal || isParkedOnDefinition) {
                    redeliverParkedFullRefresh(viewToken, viewState, fullRefreshOwner, isParkedOnDefinition);
                }
            }
        }

        if (viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
            // Kickstart incremental refresh.
            stateStore.enqueueIncrementalRefresh(viewToken);
        }
        return true;
    }

    private SqlExecutionContextImpl getBareNameParseContext() {
        if (bareNameParseContext == null) {
            bareNameParseContext = new SqlExecutionContextImpl(engine, 1).with(
                    configuration.getFactoryProvider().getSecurityContextFactory().getRootContext()
            );
        }
        return bareNameParseContext;
    }

    // Builds the copier from the query's columns to the view's: by position when the view's SQL relies on generated
    // column names, by name otherwise, see MatViewColumnMapping. The view's state keeps what the mapping leaves out,
    // for materialized_views(); a non-transient mapping failure leaves it unknown at the current (definition, structure)
    // version without wiping a concurrent newer DDL.
    private RecordToRowCopier getRecordToRowCopier(
            MatViewState viewState,
            TableToken viewToken,
            WalWriter walWriter,
            RecordCursorFactory factory,
            BytecodeAssembler asm,
            boolean isPositional,
            boolean hasTopLevelProjectionWildcard,
            long definitionSeqTxn
    ) {
        final long structureVersion = walWriter.getMetadata().getMetadataVersion();
        try {
            if (isPositional) {
                validateViewSchema(viewToken, factory.getMetadata(), walWriter.getMetadata(), hasTopLevelProjectionWildcard);
            }
            final RecordToRowCopier copier = MatViewColumnMapping.newRecordToRowCopier(
                    asm,
                    factory.getMetadata(),
                    walWriter.getMetadata(),
                    isPositional,
                    configuration
            );
            viewState.updateColumnMappingSummary(
                    MatViewColumnMapping.summarize(factory.getMetadata(), walWriter.getMetadata(), isPositional),
                    definitionSeqTxn,
                    structureVersion
            );
            return copier;
        } catch (Throwable th) {
            if (!isTransientColumnMappingError(th)) {
                viewState.updateColumnMappingSummary(null, definitionSeqTxn, structureVersion);
            }
            throw th;
        }
    }

    private boolean isTransientColumnMappingError(Throwable th) {
        return th instanceof OutOfMemoryError
                || isRetriableRefreshError(th)
                || th instanceof CairoException e && (e.isAuthorizationError() || (e.isInterruption() && engine.isClosing()));
    }

    // Parks a user's REFRESH ... RANGE that a pending invalidation stopped while it held the view lock, see
    // parkRangeRefresh(). A period refresh, which has no lower bound, parks nothing: it leaves the period the view
    // reached as it was, so the view's next refresh re-includes the period.
    private void parkRangeRefreshStoppedUnderLock(TableToken viewToken, MatViewState viewState, long rangeFrom, long rangeTo) {
        if (rangeFrom != Numbers.LONG_NULL && isStoppedByPendingInvalidation(viewState)) {
            parkRangeRefresh(stateStore, viewToken, viewState, rangeFrom, rangeTo, true);
        }
    }

    private int preflightMaterialization(
            MatViewDefinition viewDefinition,
            MatViewState viewState,
            WalWriter walWriter,
            MatViewRefreshTask refreshTask,
            boolean forceFreshFactory,
            int failureMode
    ) throws SqlException {
        final TableToken viewToken = viewDefinition.getMatViewToken();
        final long initialExpiryPolicyVersion = engine.getMetadataCache().getExpiryPolicyVersion();

        RecordCursorFactory factory = null;
        RecordToRowCopier copier = viewState.getRecordToRowCopier();
        // A reused factory keeps the metadata version its copier was built for, so that insertAsSelect() still
        // rebuilds a copier that a view schema change made stale.
        long copierMetadataVersion = viewState.getRecordRowCopierMetadataVersion();
        final long previousRefreshStartTimestamp = viewState.getLastRefreshStartTimestampUs();
        boolean refreshStartStamped = false;
        boolean returned = false;
        try {
            final long cachedPolicyVersion = viewState.getRecordFactoryExpiryPolicyVersion();
            factory = viewState.acquireRecordFactory(viewDefinition.getMatViewSql());
            if (forceFreshFactory || (factory != null && cachedPolicyVersion != initialExpiryPolicyVersion)) {
                factory = Misc.free(factory);
            }
            if (factory != null
                    && viewState.getColumnMappingSummary() == null
                    && walWriter.getMetadata().getMetadataVersion() != copierMetadataVersion) {
                factory = Misc.free(factory);
            }

            if (factory == null) {
                final String viewSql = viewDefinition.getMatViewSql();
                viewState.setLastRefreshStartTimestampUs(microsecondClock.getTicks());
                refreshStartStamped = true;
                final MemoryTracker memoryTracker = engine.getMemoryTrackerProvider().acquire(
                        refreshSqlExecutionContext.getSecurityContext(),
                        viewToken.getTableId(),
                        MemoryTrackerWorkload.MAT_VIEW_REFRESH
                );
                refreshSqlExecutionContext.setMemoryTracker(memoryTracker);
                try {
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        refreshSqlExecutionContext.resetTopLevelProjectionWildcard();
                        refreshSqlExecutionContext.setViewSqlGeneratedColumnNames(true);
                        final CompiledQuery compiledQuery;
                        try {
                            compiledQuery = compiler.compile(viewSql, refreshSqlExecutionContext);
                        } catch (CairoException e) {
                            if (!isTransientColumnMappingError(e)) {
                                viewState.updateColumnMappingSummary(
                                        null,
                                        viewDefinition.getSqlDefinitionSeqTxn(),
                                        walWriter.getMetadata().getMetadataVersion()
                                );
                            }
                            throw e;
                        }
                        assert compiledQuery.getType() == CompiledQuery.SELECT;
                        factory = compiledQuery.getRecordCursorFactory();
                        final boolean isPositional = refreshSqlExecutionContext.hasViewSqlGeneratedColumnNames();
                        // A new factory can expose different result types even when the view schema is unchanged.
                        copier = getRecordToRowCopier(
                                viewState,
                                viewToken,
                                walWriter,
                                factory,
                                compiler.getAsm(),
                                isPositional,
                                refreshSqlExecutionContext.hasTopLevelProjectionWildcard(),
                                viewDefinition.getSqlDefinitionSeqTxn()
                        );
                        viewState.setRecordCopyPositional(isPositional);
                        copierMetadataVersion = walWriter.getMetadata().getMetadataVersion();
                        // A query timestamp of another type than the view's fails every refresh, so it fails the
                        // refresh here, before a FULL refresh truncates the view.
                        findQueryTimestampIndex(factory.getMetadata(), walWriter, viewToken);
                    }
                } finally {
                    refreshSqlExecutionContext.setMemoryTracker(null);
                    memoryTracker.close();
                }
            } else if (viewState.getColumnMappingSummary() == null) {
                viewState.updateColumnMappingSummary(
                        MatViewColumnMapping.summarize(
                                factory.getMetadata(),
                                walWriter.getMetadata(),
                                viewState.isRecordCopyPositional()
                        ),
                        viewDefinition.getSqlDefinitionSeqTxn(),
                        copierMetadataVersion
                );
            }

            final long finalExpiryPolicyVersion = engine.getMetadataCache().getExpiryPolicyVersion();
            if (initialExpiryPolicyVersion != finalExpiryPolicyVersion) {
                factory = Misc.free(factory);
                if (refreshStartStamped) {
                    viewState.setLastRefreshStartTimestampUs(previousRefreshStartTimestamp);
                }
                deferRefreshSameKind(viewToken, refreshTask);
                return PREFLIGHT_DEFERRED;
            }
            viewState.returnRecordFactory(
                    factory,
                    copier,
                    copierMetadataVersion,
                    finalExpiryPolicyVersion
            );
            if (refreshStartStamped) {
                viewState.setLastRefreshStartTimestampUs(previousRefreshStartTimestamp);
            }
            returned = true;
            return PREFLIGHT_READY;
        } catch (TableReferenceOutOfDateException e) {
            if (e instanceof ExpiryPolicyVersionChangedException) {
                if (refreshStartStamped) {
                    viewState.setLastRefreshStartTimestampUs(previousRefreshStartTimestamp);
                }
                deferRefreshSameKind(viewToken, refreshTask);
                return PREFLIGHT_DEFERRED;
            }
            if (initialExpiryPolicyVersion != engine.getMetadataCache().getExpiryPolicyVersion()) {
                if (refreshStartStamped) {
                    viewState.setLastRefreshStartTimestampUs(previousRefreshStartTimestamp);
                }
                deferRefreshSameKind(viewToken, refreshTask);
                return PREFLIGHT_DEFERRED;
            }
            throw e;
        } catch (SqlException e) {
            if (e.isTableBusy()) {
                // Reader pool exhaustion while compiling the view SQL is transient. The caller treats it
                // like the same error from insertAsSelect: incremental, dependent and period refreshes
                // schedule a retry, a full refresh invalidates the view, and a user's range refresh ends
                // with its error and leaves the view valid.
                if (refreshStartStamped) {
                    viewState.setLastRefreshStartTimestampUs(previousRefreshStartTimestamp);
                }
                throw e;
            }
            if (e.isMaterializationExpiryConflict()
                    && initialExpiryPolicyVersion != engine.getMetadataCache().getExpiryPolicyVersion()) {
                if (refreshStartStamped) {
                    viewState.setLastRefreshStartTimestampUs(previousRefreshStartTimestamp);
                }
                deferRefreshSameKind(viewToken, refreshTask);
                return PREFLIGHT_DEFERRED;
            }
            viewState.updateColumnMappingSummary(
                    null,
                    viewDefinition.getSqlDefinitionSeqTxn(),
                    walWriter.getMetadata().getMetadataVersion()
            );
            if (e.isMaterializationExpiryConflict()) {
                failRefresh(failureMode, viewDefinition, viewState, walWriter, previousRefreshStartTimestamp, e.getFlyweightMessage());
                return PREFLIGHT_CONFLICT;
            }
            LOG.error().$("could not compile materialized view [view=").$(viewToken)
                    .$(", sql=").$(viewDefinition.getMatViewSql())
                    .$(", errorPos=").$(e.getPosition())
                    .$(", error=").$safe(e.getFlyweightMessage())
                    .I$();
            failRefresh(failureMode, viewDefinition, viewState, walWriter, previousRefreshStartTimestamp, e);
            return PREFLIGHT_CONFLICT;
        } finally {
            if (!returned) {
                Misc.free(factory);
            }
        }
    }

    private boolean deferOrReconcilePendingRefreshWal(
            TableToken viewToken,
            MatViewState viewState,
            @Nullable MatViewRefreshTask refreshTask,
            String kind,
            boolean requestDeferredRefresh
    ) {
        final long pendingSeqTxn = viewState.getPendingRefreshWalSeqTxn();
        if (pendingSeqTxn < 0) {
            return false;
        }
        if (isRefreshWalBarrierReached(viewToken, viewState, pendingSeqTxn)) {
            if (reconcilePendingRefreshWal(viewToken, viewState, pendingSeqTxn)) {
                return false;
            }
            scheduleReconcileRetry(viewToken, viewState, refreshTask);
            return true;
        }
        if (requestDeferredRefresh) {
            if (!viewState.requestDeferredRefreshWal(pendingSeqTxn)) {
                if (reconcilePendingRefreshWal(viewToken, viewState, pendingSeqTxn)) {
                    return false;
                }
                scheduleReconcileRetry(viewToken, viewState, refreshTask);
                return true;
            }
            if (isRefreshWalBarrierReached(viewToken, viewState, pendingSeqTxn)) {
                viewState.clearDeferredRefreshWal();
                if (reconcilePendingRefreshWal(viewToken, viewState, pendingSeqTxn)) {
                    return false;
                }
                scheduleReconcileRetry(viewToken, viewState, refreshTask);
                return true;
            }
        }
        if (viewState.claimRefreshWalWaitLog(pendingSeqTxn)) {
            LOG.info().$("materialized view WAL is not applied yet, refresh waits for it [view=").$(viewToken)
                    .$(", pendingSeqTxn=").$(pendingSeqTxn)
                    .$(", refresh=").$(kind)
                    .I$();
        }
        return true;
    }

    private void deferRefreshSameKind(TableToken viewToken, MatViewRefreshTask refreshTask) {
        refreshQueueDeferred = true;
        if (refreshTask == null || refreshTask.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
            stateStore.enqueueIncrementalRefresh(viewToken);
        } else if (refreshTask.operation == MatViewRefreshTask.RANGE_REFRESH) {
            stateStore.enqueueRangeRefresh(viewToken, refreshTask.rangeFrom, refreshTask.rangeTo);
        } else if (refreshTask.operation == MatViewRefreshTask.FULL_REFRESH) {
            stateStore.enqueueFullRefresh(viewToken, refreshTask.fullRefreshOwner);
        } else if (refreshTask.operation == MatViewRefreshTask.UPDATE_REFRESH_INTERVALS) {
            stateStore.enqueueUpdateRefreshIntervals(viewToken);
        } else {
            // Only the handlers of these five operations defer their task; the INVALIDATE handler passes none.
            assert refreshTask.operation == MatViewRefreshTask.ADD_REFRESH_RANGE : "cannot defer materialized view refresh task [operation=" + refreshTask.operation + ']';
            enqueueAddRefreshRange(viewToken, refreshTask);
        }
    }

    /**
     * Returns true if the throwable is a transient, retriable refresh error: a "table busy" error
     * (the reader pool of a table the view SQL reads, or the view's WAL writer pool, exhausted), or
     * an out-of-memory error that survived the in-call interval step reduction. Such errors are
     * non-critical and should be deferred and retried later instead of invalidating the
     * materialized view.
     * <p>
     * A "table busy" error normally arrives as an {@link EntryUnavailableException}. When the SQL
     * optimiser hits reader pool exhaustion while compiling the view SQL, it wraps the pool error in
     * a checked {@link SqlException} whose {@link SqlException#isTableBusy()} returns true.
     */
    private static boolean isRetriableRefreshError(Throwable th) {
        return th instanceof EntryUnavailableException
                || th instanceof SqlException e && e.isTableBusy()
                || CairoException.isCairoOomError(th);
    }

    private static CharSequence retriableReason(Throwable th) {
        if (th instanceof EntryUnavailableException e) {
            return e.getReason();
        }
        if (th instanceof SqlException e) {
            return e.getFlyweightMessage();
        }
        return th instanceof CairoException ? ((CairoException) th).getFlyweightMessage() : th.getMessage();
    }

    /**
     * Schedules a deferred incremental refresh retry for a view that hit a transient, retriable error
     * (see {@link #isRetriableRefreshError(Throwable)}), instead of invalidating it.
     * {@link MatViewTimerJob} re-drives the refresh once the backoff elapses. Each consecutive
     * deferral bumps a per-view counter; once it exceeds the configured limit this method returns
     * false so the caller invalidates the view, which releases base-table WAL retention. A successful
     * refresh resets the counter (see {@link MatViewState#resetRefreshRetry()}).
     *
     * @return true if a retry was scheduled; false if the error is not retriable or the retry limit
     * was exceeded - in both cases the caller invalidates the view
     */
    private boolean tryScheduleRetry(MatViewState viewState, TableToken viewToken, Throwable th) {
        if (!isRetriableRefreshError(th)) {
            return false;
        }
        final int attempt = viewState.incrementRefreshRetryCount();
        if (attempt > maxRefreshRetryAttempts) {
            LOG.error().$("materialized view refresh retry limit exceeded, invalidating [view=").$(viewToken)
                    .$(", attempts=").$(attempt - 1)
                    .$(", limit=").$(maxRefreshRetryAttempts)
                    .$(", reason=").$safe(retriableReason(th))
                    .I$();
            // The caller invalidates next; clear the retry state so an invalid view carries no stale
            // backoff deadline.
            viewState.resetRefreshRetry();
            return false;
        }
        final long retryAfterMicros = microsecondClock.getTicks() + busyRetryTimeoutUs;
        viewState.scheduleRefreshRetry(retryAfterMicros);
        // Wake up the timer job at the retry deadline so it re-drives this view without
        // scanning the full view fleet on every tick.
        stateStore.notifyRefreshRetry(viewToken, retryAfterMicros);
        LOG.info().$("materialized view refresh deferred [view=").$(viewToken)
                .$(", reason=").$safe(retriableReason(th))
                .$(", attempt=").$(attempt)
                .$(", limit=").$(maxRefreshRetryAttempts)
                .$(", retryInMs=").$(busyRetryTimeoutUs / 1000)
                .I$();
        return true;
    }

    private boolean handleErrorRetryRefresh(
            Throwable th,
            TableToken viewToken,
            @Nullable MatViewStateStore stateStore,
            @Nullable MatViewRefreshTask refreshTask
    ) {
        if (th instanceof CairoException ex) {
            if (ex.isAuthorizationError()) {
                // A read-only refusal from the role gate (the node is, or just became, a replica):
                // the refresh job acquires its WalWriter via the read-only chokepoint, which throws
                // an authorization error on a replica. This is a transient role condition, NOT a
                // refresh failure -- so do NOT invalidate the view or its dependents (return true).
                // Re-enqueue the task so it retries after a re-promote, but ONLY when the node is not
                // already read-only: during a demote the lifecycle thread drains this same queue to
                // empty, and a re-enqueue here would self-feed that drain forever (the queue never
                // empties). A node that is read-only discards its refresh queue at the demote's NoOp
                // swap and rebuilds it from disk on the next promote, so re-enqueuing during the
                // read-only window is pure wasted work that only traps the quiesce drain. The refresh
                // job runs under the internal all-access context, so an authorization error here can
                // only be the read-only gate; a genuine ACL denial cannot reach this path.
                if (stateStore != null && !engine.isReadOnlyMode()) {
                    if (refreshTask == null || refreshTask.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
                        stateStore.enqueueIncrementalRefresh(viewToken);
                    } else if (refreshTask.operation == MatViewRefreshTask.FULL_REFRESH) {
                        // Unreachable from fullRefresh, whose catch intercepts authorization errors and
                        // defers without re-enqueueing (its owner facet stays pending on the marker; a
                        // re-enqueue here would pair with the finalize owner wake and double-feed a
                        // sticky refusal). Kept for safety should another caller ever route a FULL task
                        // here: a single re-enqueue is the pre-owner-machinery behavior.
                        stateStore.enqueueFullRefresh(viewToken, refreshTask.fullRefreshOwner);
                    } else if (refreshTask.operation == MatViewRefreshTask.RANGE_REFRESH) {
                        stateStore.enqueueRangeRefresh(viewToken, refreshTask.rangeFrom, refreshTask.rangeTo);
                    } else if (refreshTask.operation == MatViewRefreshTask.UPDATE_REFRESH_INTERVALS) {
                        stateStore.enqueueUpdateRefreshIntervals(viewToken);
                    } else {
                        // Only the handlers of these five operations pass their task; the INVALIDATE handler
                        // passes none.
                        assert refreshTask.operation == MatViewRefreshTask.ADD_REFRESH_RANGE : "cannot retry materialized view refresh task [operation=" + refreshTask.operation + ']';
                        enqueueAddRefreshRange(viewToken, refreshTask);
                    }
                }
                // Fires on EVERY read-only refusal, requeued or not: the contract is retry-later, never
                // invalidate, so always return true. When the node is already read-only the requeue above
                // is skipped (the work is rebuilt from disk on the next promote), but the refusal is still
                // a deferral, not a failure.
                LOG.debug().$("materialized view refresh deferred, node is read-only [view=").$(viewToken).I$();
                return true;
            }
            if (ex.isTableDoesNotExist()) {
                // Can be that the mat view underlying table is in the middle of being renamed at this moment,
                // do not invalidate the view in this case.
                TableToken updatedToken = engine.getUpdatedTableToken(viewToken);
                if (updatedToken != null && updatedToken != viewToken) {
                    // The table was renamed, so we need to update the state
                    if (stateStore != null) {
                        if (refreshTask == null || refreshTask.operation == MatViewRefreshTask.INCREMENTAL_REFRESH) {
                            stateStore.enqueueIncrementalRefresh(updatedToken);
                        } else if (refreshTask.operation == MatViewRefreshTask.FULL_REFRESH) {
                            // fullRefresh suppresses its finalize owner wake when this branch fires (the
                            // re-enqueue below is the single authoritative redelivery of the owner under
                            // the updated token).
                            stateStore.enqueueFullRefresh(updatedToken, refreshTask.fullRefreshOwner);
                        } else if (refreshTask.operation == MatViewRefreshTask.RANGE_REFRESH) {
                            stateStore.enqueueRangeRefresh(updatedToken, refreshTask.rangeFrom, refreshTask.rangeTo);
                        } else if (refreshTask.operation == MatViewRefreshTask.UPDATE_REFRESH_INTERVALS) {
                            stateStore.enqueueUpdateRefreshIntervals(updatedToken);
                        } else {
                            // Only the handlers of these five operations pass their task; the INVALIDATE
                            // handler passes none.
                            assert refreshTask.operation == MatViewRefreshTask.ADD_REFRESH_RANGE : "cannot retry materialized view refresh task [operation=" + refreshTask.operation + ']';
                            enqueueAddRefreshRange(updatedToken, refreshTask);
                        }
                    }
                    return true;
                }
            }
        }
        return false;
    }

    // Ends a refresh that failed as its failure mode says, see FAILURE_MODE_INVALIDATE. prevRefreshStartTimestamp is
    // the view's refresh start time before the refresh began, which a failed user RANGE restores.
    private void failRefresh(
            int failureMode,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @Nullable WalWriter walWriter,
            long prevRefreshStartTimestamp,
            @NotNull Throwable th
    ) {
        if (failureMode == FAILURE_MODE_USER_RANGE) {
            rangeRefreshFailState(viewState, prevRefreshStartTimestamp, th);
        } else {
            refreshFailState(viewDefinition, viewState, walWriter, th);
        }
    }

    private void failRefresh(
            int failureMode,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @Nullable WalWriter walWriter,
            long prevRefreshStartTimestamp,
            @NotNull CharSequence errorMessage
    ) {
        if (failureMode == FAILURE_MODE_USER_RANGE) {
            rangeRefreshFailState(viewState, prevRefreshStartTimestamp, errorMessage);
        } else {
            refreshFailState(viewDefinition, viewState, walWriter, errorMessage);
        }
    }

    private boolean incrementalRefresh(MatViewRefreshTask refreshTask) {
        final TableToken baseTableToken = refreshTask.baseTableToken;
        final TableToken viewToken = refreshTask.matViewToken;
        final long refreshTriggerTimestamp = refreshTask.refreshTriggerTimestamp;
        if (viewToken == null) {
            return refreshDependentViewsIncremental(baseTableToken, graph, stateStore, refreshTriggerTimestamp, refreshTask);
        } else {
            return refreshIncremental(viewToken, stateStore, refreshTriggerTimestamp, refreshTask);
        }
    }

    private boolean insertAsSelect(
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            @NotNull RefreshContext refreshContext,
            long refreshTriggerTimestamp,
            MatViewRefreshTask refreshTask,
            boolean isStoppingOnPendingInvalidation,
            int failureMode
    ) throws SqlException {
        assert viewState.isLocked();

        final int maxRetries = configuration.getMatViewMaxRefreshRetries();
        final long batchSize = configuration.getMatViewInsertAsSelectBatchSize();

        RecordCursorFactory factory = null;
        RecordToRowCopier copier;
        long expiryPolicyVersion = -1;
        final long prevRefreshStartTimestamp = viewState.getLastRefreshStartTimestampUs();
        final long refreshStartTimestamp = microsecondClock.getTicks();
        viewState.setLastRefreshStartTimestampUs(refreshStartTimestamp);
        final TableToken viewTableToken = viewDefinition.getMatViewToken();
        final SampleByIntervalIterator intervalIterator = refreshContext.intervalIterator;

        // If we don't have intervals to query, we may still need to bump base table txn or last period hi.
        if (intervalIterator == null) {
            refreshSucceeded(viewState, failureMode);
            return refreshNoIntervals(viewState, walWriter, refreshContext, prevRefreshStartTimestamp, refreshTriggerTimestamp);
        }
        viewState.setRunningRefreshLo(intervalIterator.getMinTimestamp());

        boolean hasIntervals = true;
        try {
            expiryPolicyVersion = viewState.getRecordFactoryExpiryPolicyVersion();
            factory = viewState.acquireRecordFactory(viewDefinition.getMatViewSql());
            copier = viewState.getRecordToRowCopier();
            boolean isPositional = viewState.isRecordCopyPositional();
            if (walWriter.getMetadata().getMetadataVersion() != viewState.getRecordRowCopierMetadataVersion()) {
                factory = Misc.free(factory);
            }
            // The view metadata version the copier was built for.
            long copierMetadataVersion = walWriter.getMetadata().getMetadataVersion();
            if (factory != null && viewState.getColumnMappingSummary() == null) {
                viewState.updateColumnMappingSummary(
                        MatViewColumnMapping.summarize(factory.getMetadata(), walWriter.getMetadata(), isPositional),
                        viewDefinition.getSqlDefinitionSeqTxn(),
                        copierMetadataVersion
                );
            }

            OUTER:
            for (int i = 0; i <= maxRetries; i++) {
                // One tracker per refresh attempt; the finally releases it before each retry.
                final MemoryTracker memoryTracker = engine.getMemoryTrackerProvider().acquire(
                        refreshSqlExecutionContext.getSecurityContext(),
                        viewTableToken.getTableId(),
                        MemoryTrackerWorkload.MAT_VIEW_REFRESH
                );
                refreshSqlExecutionContext.setMemoryTracker(memoryTracker);
                try {
                    if (factory == null) {
                        runBeforeCompileSeamForTesting();
                        // The bare-name guard publishes the view's invalidation before the base column change it
                        // guards against applies. Once the invalidation is pending, no compile of this refresh may
                        // read the view's SQL, which the change can switch to another reading of a bare name.
                        if (isStoppingOnPendingInvalidation && isInvalidationPublished(viewState, true)) {
                            viewState.setLastRefreshStartTimestampUs(prevRefreshStartTimestamp);
                            return false;
                        }
                        final String viewSql = viewDefinition.getMatViewSql();
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            LOG.info().$("compiling materialized view [view=").$(viewTableToken).$(", attempt=").$(i).I$();
                            refreshSqlExecutionContext.resetTopLevelProjectionWildcard();
                            refreshSqlExecutionContext.setViewSqlGeneratedColumnNames(true);
                            final CompiledQuery compiledQuery;
                            try {
                                compiledQuery = compiler.compile(viewSql, refreshSqlExecutionContext);
                            } catch (CairoException e) {
                                if (!isTransientColumnMappingError(e)) {
                                    viewState.updateColumnMappingSummary(
                                            null,
                                            viewDefinition.getSqlDefinitionSeqTxn(),
                                            walWriter.getMetadata().getMetadataVersion()
                                    );
                                }
                                throw e;
                            }
                            assert compiledQuery.getType() == CompiledQuery.SELECT;
                            factory = compiledQuery.getRecordCursorFactory();
                            expiryPolicyVersion = engine.getMetadataCache().getExpiryPolicyVersion();
                            // The view's schema and its SQL can drift apart: the SQL is recompiled on every
                            // cache miss. A SQL that names its columns maps them to the view's columns by
                            // name. One that relies on generated names copies by position, where a query
                            // whose columns moved would copy values into the wrong columns and leave the view
                            // full of garbage while reporting itself valid, so validateViewSchema() refuses
                            // a changed column count, under a top-level wildcard a moved column, and on a view
                            // that dropped a column any column out of its place.
                            isPositional = refreshSqlExecutionContext.hasViewSqlGeneratedColumnNames();
                            // A new factory can expose different result types even when the view schema is unchanged.
                            copier = getRecordToRowCopier(
                                    viewState,
                                    viewTableToken,
                                    walWriter,
                                    factory,
                                    compiler.getAsm(),
                                    isPositional,
                                    refreshSqlExecutionContext.hasTopLevelProjectionWildcard(),
                                    viewDefinition.getSqlDefinitionSeqTxn()
                            );
                            viewState.setRecordCopyPositional(isPositional);
                            copierMetadataVersion = walWriter.getMetadata().getMetadataVersion();
                        } catch (SqlException e) {
                            factory = Misc.free(factory);
                            if (e.isTableBusy()) {
                                // Let the interval loop roll back before the caller schedules a retry.
                                throw e;
                            }
                            viewState.updateColumnMappingSummary(
                                    null,
                                    viewDefinition.getSqlDefinitionSeqTxn(),
                                    walWriter.getMetadata().getMetadataVersion()
                            );
                            LOG.error().$("could not compile materialized view [view=").$(viewTableToken)
                                    .$(", sql=").$(viewSql)
                                    .$(", errorPos=").$(e.getPosition())
                                    .$(", attempt=").$(i)
                                    .$(", error=").$safe(e.getFlyweightMessage())
                                    .I$();
                            failRefresh(failureMode, viewDefinition, viewState, walWriter, prevRefreshStartTimestamp, e);
                            return false;
                        }
                    }

                    assert factory != null;
                    assert copier != null;
                    final int cursorTimestampIndex = findQueryTimestampIndex(factory.getMetadata(), walWriter, viewTableToken);
                    final int timestampType = factory.getMetadata().getColumnType(cursorTimestampIndex);

                    long commitTarget = batchSize;
                    long rowCount = 0;
                    // Pending scan metrics accumulate across iterations and fold
                    // into the EMA only after a successful REPLACE_RANGE commit.
                    // Deferring keeps rolled-back work (retries on oversized
                    // batches, OOM, commit failure) out of the cost model: the
                    // EMA must reflect committed work, not wasted scans that
                    // get discarded with walWriter.rollback().
                    long pendingScanSampleNanos = 0L;
                    long pendingScanRangeTsUnits = 0L;

                    if (refreshContext.stepPerInterval.size() > 0) {
                        intervalIterator.toTop(refreshContext.stepPerInterval);
                    } else {
                        intervalIterator.toTop(refreshContext.naturalStep);
                    }
                    long replacementTimestampLo = Long.MIN_VALUE;
                    long replacementTimestampHi = Long.MIN_VALUE;
                    // Set once commitMatView() commits the watermark and hands the factory to the view state.
                    boolean hasCommittedMatView = false;

                    while (intervalIterator.next()) {
                        refreshSqlExecutionContext.setRange(
                                intervalIterator.getTimestampLo(),
                                intervalIterator.getTimestampHi(),
                                viewDefinition.getBaseTableTimestampDriver().getTimestampType()
                        );
                        if (replacementTimestampHi != intervalIterator.getTimestampLo()) {
                            if (replacementTimestampHi > replacementTimestampLo) {
                                // Gap in the refresh intervals, commit the previous batch
                                // so that the replacement interval does not span across the gap.
                                final long commitStart = System.nanoTime();
                                final long lo = replacementTimestampLo;
                                final long hi = replacementTimestampHi;
                                fencedCommitWithParams(
                                        walWriter,
                                        lo,
                                        hi,
                                        WAL_DEDUP_MODE_REPLACE_RANGE
                                );
                                viewState.recordCommitNanos(System.nanoTime() - commitStart);
                                runBatchCommittedSeamForTesting();
                                if (walWriter.getMetadata().getMetadataVersion() != copierMetadataVersion) {
                                    copier = rebuildRecordToRowCopier(
                                            viewState,
                                            viewTableToken,
                                            walWriter,
                                            factory,
                                            isPositional,
                                            viewDefinition.getSqlDefinitionSeqTxn()
                                    );
                                    copierMetadataVersion = walWriter.getMetadata().getMetadataVersion();
                                }
                                if (pendingScanRangeTsUnits > 0) {
                                    viewState.recordScanMetrics(pendingScanSampleNanos, pendingScanRangeTsUnits);
                                    pendingScanSampleNanos = 0L;
                                    pendingScanRangeTsUnits = 0L;
                                }
                                commitTarget = rowCount + batchSize;
                            }
                            replacementTimestampLo = intervalIterator.getTimestampLo();
                        }

                        // Interval high and replace range high are both exclusive
                        replacementTimestampHi = intervalIterator.getTimestampHi();

                        final long scanStart = System.nanoTime();
                        try (RecordCursor cursor = factory.getCursor(refreshSqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                            long insertedRows = 0;
                            while (cursor.hasNext()) {
                                final long timestamp = record.getTimestamp(cursorTimestampIndex);
                                if (timestamp < replacementTimestampLo || timestamp >= replacementTimestampHi) {
                                    throw CairoException.nonCritical()
                                            .put("timestamp out of replace range [expected=").ts(driver, replacementTimestampLo)
                                            .put(", ").ts(driver, replacementTimestampHi)
                                            .put(", actual=").ts(driver, timestamp)
                                            .put(']');
                                }
                                final TableWriter.Row row = walWriter.newRow(timestamp);
                                try {
                                    copier.copy(refreshSqlExecutionContext, record, row);
                                } catch (ImplicitCastException e) {
                                    appendCastErrorColumns(viewTableToken, copier, factory.getMetadata(), walWriter.getMetadata(), record, e);
                                    throw e;
                                }
                                row.append();
                                insertedRows++;
                            }
                            final long scanNanos = System.nanoTime() - scanStart;
                            final long scanRangeTsUnits = intervalIterator.getTimestampHi() - intervalIterator.getTimestampLo();

                            // Check if we've inserted a lot of rows in a single iteration.
                            if (insertedRows > batchSize && i < maxRetries && refreshContext.naturalStep > 1) {
                                // Yes, the transaction is large, thus try once again with a proportionally smaller step.
                                final double transactionRatio = (double) batchSize / insertedRows;
                                refreshContext.naturalStep = Math.max((long) (transactionRatio * refreshContext.naturalStep) - 1, 1);
                                computePerClusterSteps(
                                        refreshContext.refreshIntervals,
                                        refreshContext.approxBucketSize,
                                        refreshContext.naturalStep,
                                        refreshContext.stepPerInterval
                                );
                                walWriter.rollback();
                                LOG.info().$("inserted too many rows in a single iteration, retrying with a reduced step [view=").$(viewTableToken)
                                        .$(", insertedRows=").$(insertedRows)
                                        .$(", batchSize=").$(batchSize)
                                        .$(", intervalStep=").$(refreshContext.naturalStep)
                                        .I$();
                                continue OUTER;
                            }

                            // Iteration is past the retry gate -- accumulate its
                            // scan metrics. They fold into the EMA only when the
                            // next commit succeeds; any subsequent rollback (OOM,
                            // commit failure) discards them via the for-loop
                            // restart, which re-declares these locals at zero.
                            pendingScanSampleNanos += scanNanos;
                            pendingScanRangeTsUnits += scanRangeTsUnits;

                            rowCount += insertedRows;
                            if (rowCount >= commitTarget) {
                                final long commitStart = System.nanoTime();
                                if (intervalIterator.isLast()) {
                                    commitMatView(
                                            viewState,
                                            walWriter,
                                            refreshContext,
                                            factory,
                                            copier,
                                            expiryPolicyVersion,
                                            refreshTriggerTimestamp,
                                            replacementTimestampLo,
                                            replacementTimestampHi
                                    );
                                    hasCommittedMatView = true;
                                } else {
                                    final long lo = replacementTimestampLo;
                                    final long hi = replacementTimestampHi;
                                    fencedCommitWithParams(
                                            walWriter,
                                            lo,
                                            hi,
                                            WAL_DEDUP_MODE_REPLACE_RANGE
                                    );
                                    runBatchCommittedSeamForTesting();
                                    if (walWriter.getMetadata().getMetadataVersion() != copierMetadataVersion) {
                                        copier = rebuildRecordToRowCopier(
                                                viewState,
                                                viewTableToken,
                                                walWriter,
                                                factory,
                                                isPositional,
                                                viewDefinition.getSqlDefinitionSeqTxn()
                                        );
                                        copierMetadataVersion = walWriter.getMetadata().getMetadataVersion();
                                    }
                                }
                                viewState.recordCommitNanos(System.nanoTime() - commitStart);
                                viewState.recordScanMetrics(pendingScanSampleNanos, pendingScanRangeTsUnits);
                                pendingScanSampleNanos = 0L;
                                pendingScanRangeTsUnits = 0L;

                                replacementTimestampLo = replacementTimestampHi;
                                commitTarget = rowCount + batchSize;
                            }
                        }
                    }

                    if (replacementTimestampHi > replacementTimestampLo) {
                        final long commitStart = System.nanoTime();
                        commitMatView(
                                viewState,
                                walWriter,
                                refreshContext,
                                factory,
                                copier,
                                expiryPolicyVersion,
                                refreshTriggerTimestamp,
                                replacementTimestampLo,
                                replacementTimestampHi
                        );
                        viewState.recordCommitNanos(System.nanoTime() - commitStart);
                        if (pendingScanRangeTsUnits > 0) {
                            viewState.recordScanMetrics(pendingScanSampleNanos, pendingScanRangeTsUnits);
                            pendingScanSampleNanos = 0L;
                            pendingScanRangeTsUnits = 0L;
                        }
                    } else if (!hasCommittedMatView) {
                        // No commitMatView() call returned the factory to the view state or committed the
                        // watermark. Either the last step group ended in a batch commit, which is not the
                        // iterator's last step group when the period cuts off the newest txn interval, or
                        // the iterator yielded no intervals, which findRefreshIntervals() never hands out.
                        // Free the factory and commit the watermark as in the no-intervals case.
                        assert replacementTimestampHi == replacementTimestampLo;
                        hasIntervals = false;
                    }
                    break;
                } catch (TableReferenceOutOfDateException e) {
                    factory = Misc.free(factory);
                    walWriter.rollback();
                    if (i == maxRetries) {
                        if (failureMode == FAILURE_MODE_USER_RANGE) {
                            // A user RANGE is not retried: it ends with its error, and the user reruns it.
                            LOG.info().$("base table is under heavy DDL changes, range refresh failed [view=").$(viewTableToken)
                                    .$(", totalAttempts=").$(maxRetries)
                                    .$(", msg=").$safe(e.getFlyweightMessage())
                                    .I$();
                            failRefresh(
                                    failureMode,
                                    viewDefinition,
                                    viewState,
                                    walWriter,
                                    prevRefreshStartTimestamp,
                                    "base table is under heavy DDL changes during range refresh"
                            );
                            return false;
                        }
                        LOG.info().$("base table is under heavy DDL changes, will retry refresh later [view=").$(viewTableToken)
                                .$(", totalAttempts=").$(maxRetries)
                                .$(", msg=").$safe(e.getFlyweightMessage())
                                .I$();
                        deferRefreshSameKind(viewTableToken, refreshTask);
                        refreshContext.requestDeferred = true;
                        return false;
                    }
                } catch (Throwable th) {
                    factory = Misc.free(factory);
                    walWriter.rollback();
                    if (th instanceof CairoException ce && CairoException.isCairoOomError(ce) && i < maxRetries && refreshContext.naturalStep > 1) {
                        refreshContext.naturalStep /= 2;
                        computePerClusterSteps(
                                refreshContext.refreshIntervals,
                                refreshContext.approxBucketSize,
                                refreshContext.naturalStep,
                                refreshContext.stepPerInterval
                        );
                        LOG.info().$("query failed with out-of-memory, retrying with a reduced step [view=").$(viewTableToken)
                                .$(", intervalStep=").$(refreshContext.naturalStep)
                                .$(", error=").$safe(ce.getFlyweightMessage())
                                .I$();
                        // Step reduction is the actual OOM mitigation; retry immediately without
                        // sleeping the refresh worker (which drains the whole queue on one thread).
                        // Once the step can no longer shrink, the throw below propagates and the
                        // incremental caller defers the retry to the timer.
                        continue;
                    }
                    throw th;
                } finally {
                    refreshSqlExecutionContext.setMemoryTracker(null);
                    memoryTracker.close();
                }
            }
        } catch (Throwable th) {
            Misc.free(factory);
            if (isRetriableRefreshError(th)) {
                // Transient: a table reader pool exhausted, or an out-of-memory error that survived
                // the in-call interval step reduction. The interval loop already rolled the WAL writer
                // back before rethrowing, so propagate to the caller: incremental and period refresh
                // schedule a deferred retry (up to the configured limit) instead of invalidating, a
                // user's range refresh ends with its error and leaves the view valid, while full refresh
                // invalidates as before (it truncates the view up front).
                if (th instanceof SqlException e) {
                    // While compiling the view SQL, binding wraps reader pool exhaustion in a
                    // checked SqlException with isTableBusy() set. Other retriable errors are unchecked.
                    throw e;
                }
                throw (RuntimeException) th;
            }
            // A demote that flips the read-only flag after this refresh acquired its WalWriter makes the
            // commit fence refuse the mint from inside the pump; re-throw so the caller's outer catch defers
            // (retry-later) instead of invalidating the view (which would leave it sticky-invalid while the
            // on-disk state stays valid -- monitoring cannot see it).
            rethrowReadOnlyRefusal(th);
            int errno = Integer.MIN_VALUE;
            if (th instanceof CairoException e) {
                if (e.isInterruption() && engine.isClosing()) {
                    // The query was cancelled, because a questdb shutdown.
                    LOG.info().$("materialized view refresh cancelled on shutdown [view=").$(viewTableToken)
                            .$(", msg=").$safe(e.getFlyweightMessage())
                            .I$();
                    return false;
                } else {
                    errno = e.getErrno();
                }
            }

            LogRecord log = LOG.error()
                    .$("could not refresh materialized view [view=").$(viewTableToken)
                    .$(", ex=").$(th);

            if (errno != Integer.MIN_VALUE) {
                log.$(", errno=").$(errno);
            }
            log.I$();

            failRefresh(failureMode, viewDefinition, viewState, walWriter, prevRefreshStartTimestamp, th);
            return false;
        }

        refreshSucceeded(viewState, failureMode);
        if (!hasIntervals) {
            Misc.free(factory);
            return refreshNoIntervals(viewState, walWriter, refreshContext, prevRefreshStartTimestamp, refreshTriggerTimestamp);
        }
        return true;
    }

    private SampleByIntervalIterator intervalIterator(
            @NotNull TimestampDriver driver,
            @NotNull TimestampSampler sampler,
            @Nullable TimeZoneRules tzRules,
            long fixedOffset,
            char samplingIntervalUnit,
            @Nullable LongList refreshIntervals,
            long minTs,
            long maxTs,
            long naturalStep,
            @NotNull LongList stepPerInterval
    ) {
        // Per-cluster mode requires a non-null intervals list and a populated
        // step list. When either is absent, fall back to the natural step --
        // the iterator then walks a single envelope at one step.
        final boolean perCluster = refreshIntervals != null && stepPerInterval.size() > 0;
        if (tzRules == null || tzRules.hasFixedOffset()) {
            long fixedTzOffset = tzRules != null ? tzRules.getOffset(0) : 0;
            if (perCluster) {
                return fixedOffsetIterator.of(
                        sampler,
                        fixedOffset,
                        fixedTzOffset,
                        refreshIntervals,
                        minTs,
                        maxTs,
                        stepPerInterval
                );
            }
            return fixedOffsetIterator.of(
                    sampler,
                    fixedOffset,
                    fixedTzOffset,
                    refreshIntervals,
                    minTs,
                    maxTs,
                    naturalStep
            );
        }

        // For sub-day intervals, timestamp_floor_utc uses the standard (non-DST)
        // offset for UTC↔local conversion and bakes the user offset into the floor
        // anchor. Bucket key K covers raw data in [K, K + stride). The iterator
        // boundaries must include the user offset so they align with bucket keys.
        if (CommonUtils.isSubDayUnit(samplingIntervalUnit)) {
            long stdOff = tzRules.getStandardOffset();
            if (perCluster) {
                return fixedOffsetIterator.of(
                        sampler,
                        fixedOffset,
                        stdOff,
                        refreshIntervals,
                        minTs,
                        maxTs,
                        stepPerInterval
                );
            }
            return fixedOffsetIterator.of(
                    sampler,
                    fixedOffset,
                    stdOff,
                    refreshIntervals,
                    minTs,
                    maxTs,
                    naturalStep
            );
        }

        if (perCluster) {
            return timeZoneIterator.of(
                    driver,
                    sampler,
                    tzRules,
                    fixedOffset,
                    refreshIntervals,
                    minTs,
                    maxTs,
                    stepPerInterval
            );
        }
        return timeZoneIterator.of(
                driver,
                sampler,
                tzRules,
                fixedOffset,
                refreshIntervals,
                minTs,
                maxTs,
                naturalStep
        );
    }

    private void invalidate(MatViewRefreshTask refreshTask) {
        final String invalidationReason = refreshTask.invalidationReason;
        if (refreshTask.isBaseTableTask()) {
            invalidateDependentViews(
                    refreshTask.baseTableToken,
                    invalidationReason,
                    refreshTask.invalidationBaseTableToken,
                    refreshTask.invalidationBaseTxn
            );
        } else {
            invalidateView(
                    refreshTask.matViewToken,
                    invalidationReason,
                    refreshTask.invalidationBaseTableToken,
                    refreshTask.invalidationBaseTxn,
                    refreshTask.isInvalidationForced
            );
        }
    }

    private void invalidateDependentViews(TableToken baseTableToken, String invalidationReason) {
        invalidateDependentViews(baseTableToken, invalidationReason, null, Numbers.LONG_NULL);
    }

    private void invalidateDependentViews(
            TableToken baseTableToken,
            String invalidationReason,
            TableToken invalidationBaseTableToken,
            long invalidationBaseTxn
    ) {
        childViewSink.clear();
        graph.getDependentViews(baseTableToken, childViewSink);
        for (int v = 0, n = childViewSink.size(); v < n; v++) {
            final TableToken viewToken = childViewSink.get(v);
            invalidateView(
                    viewToken,
                    invalidationReason,
                    invalidationBaseTableToken,
                    invalidationBaseTxn,
                    false
            );
        }
        stateStore.notifyBaseInvalidated(baseTableToken);
    }

    /**
     * Returns true if the materialized view is in the configured refresh block list
     * ({@code cairo.mat.view.refresh.block.list}). Blocked views are skipped by every refresh path -
     * incremental, full, and range. They may still be invalidated by a base-table invalidation or
     * an explicit INVALIDATE; this is safe because invalidation runs no view SQL (so it can't trigger
     * the crash the block list guards against) and it releases the base table's WAL retention. This
     * is an operator escape hatch for a view whose refresh keeps crashing the database: blocking it
     * lets the database start and stay up. The tradeoff is that a blocked view that is never
     * invalidated never advances its last refreshed base txn, so it can pin the base table's WAL
     * retention until it is dropped or removed from the block list.
     */
    private boolean isRefreshBlocked(TableToken viewToken) {
        return configuration.isMatViewRefreshBlocked(viewToken.getTableName());
    }

    // Whether a refresh under the definition takes no part in the frozen-zone protocol, though the backfill check takes
    // rows once an ALTER adds a limit while the refresh runs: the definition has no REFRESH LIMIT, and the wall-clock
    // escape hatch, under which the check refuses every user row whatever the limit, is off.
    private boolean isRefreshWithoutLimit(MatViewDefinition viewDefinition) {
        return viewDefinition.getRefreshLimitHoursOrMonths() == 0 && !configuration.isMatViewRefreshLimitWallClockEnabled();
    }

    private void invalidateView(
            TableToken viewToken,
            String invalidationReason,
            TableToken invalidationBaseTableToken,
            long invalidationBaseTxn,
            boolean isForced
    ) {
        final MatViewState viewState = stateStore.getViewState(viewToken);
        // Read the full flag before invalid. If FULL already cleared its flag, that volatile read also
        // observes its earlier markAsValid write and this task takes the ordinary valid-view path. If FULL
        // is still recovering an invalid view, a newer base invalidation must publish ownership now: FULL
        // can otherwise reset the old invalid flag after a fixed snapshot that does not contain this change.
        final boolean isFullRefreshPending = viewState != null && viewState.isPendingFullRefresh();
        // RESUME recovers an invalid view too, and the same ordering holds: it makes the view valid before it
        // clears its resuming flag, so a read that misses the flag observes the view valid.
        final boolean isResuming = viewState != null && viewState.isResuming();
        final boolean isInvalid = viewState != null && viewState.isInvalid();
        final boolean isInvalidViewRecovery = isInvalid && (isFullRefreshPending || isResuming);
        if (viewState != null && !viewState.isDropped() && (!isInvalid || isInvalidViewRecovery)) {
            assert invalidationReason != null : DEFERRED_INVALIDATION_NEEDS_REASON;

            // Publish intent before attempting the latch. This ordering forms a two-sided handoff with
            // finalizeAndUnlock's post-release marker read: either this attempt acquires the free latch, or
            // the holder that kept it observes the marker after release and wakes one retry. Contending
            // invalidators only replace the marker; they do not each amplify the shared queue (at most
            // one bounded duplicate wake can slip through when a holder unlocks between a publisher's
            // marker CAS and its lock attempt; the identity checks make the duplicate a no-op).
            final Object requestedMarker = viewState.markAsPendingInvalidationAndGetMarker(
                    invalidationReason,
                    invalidationBaseTableToken,
                    invalidationBaseTxn,
                    isForced
            );
            runInvalidationPublishedSeamForTesting();
            if (engine.isReadOnlyMode()) {
                // The node is, or just became, a replica: marking the view invalid acquires a WalWriter
                // through the read-only chokepoint, which throws an authorization error that would escape
                // the refresh worker's run(). Retain the marker for promote-time recovery.
                return;
            }
            if (isViewWriteSuspended(viewToken)) {
                // The resume path re-drives this retained marker once writes open.
                LOG.debug().$("skipping materialized view invalidation, view is suspended [view=").$(viewToken).I$();
                return;
            }
            if (!viewState.tryLock()) {
                LOG.debug().$("skipping materialized view invalidation, locked by another refresh run [view=").$(viewToken).I$();
                return;
            }

            // Set once the auth-refusal catch below defers this invocation's own refused marker; the
            // finally hands it to finalizeAndUnlock0, which suppresses only that marker's wake.
            Object authRefusedMarker = null;
            try {
                // A publisher can acquire this latch only after FULL consumed its covered marker, and a
                // delayed task can arrive after FULL completed. Resolve either case before snapshotting the
                // reason: a covered or already-consumed marker is a successful no-op. CAS retries
                // re-evaluate a concurrent publication; unknown, mismatched, or newer provenance can never
                // be consumed.
                if (viewState.clearPendingInvalidationIfCoveredByLastFullRefresh()) {
                    return;
                }
                final Object pendingMarker = viewState.getPendingInvalidationMarker();
                final String pendingInvalidationReason = viewState.getPendingInvalidationReason(pendingMarker);
                final boolean isPendingInvalidationForced = viewState.isPendingInvalidationForced(pendingMarker);
                assert pendingInvalidationReason != null : DEFERRED_INVALIDATION_NEEDS_REASON;

                // Seam: a concurrent INVALIDATE deferring while THIS invalidateView holds the lock (see the
                // method-top comment); the finally must finalize it.
                runHoldingLockSeamForTesting();

                // Mark the view invalid only if the operation is forced or the view has been incrementally
                // refreshed before; a non-forced invalidate declines a never-refreshed view and leaves it valid.
                if (isPendingInvalidationForced || isInvalidViewRecovery || viewState.getLastRefreshBaseTxn() != -1) {
                    final long prevRefreshStartTimestampUs = viewState.getLastRefreshStartTimestampUs();
                    while (true) {
                        // Just in case the view is being concurrently renamed.
                        viewToken = engine.getUpdatedTableToken(viewToken);
                        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                            final long invalidationTimestamp = microsecondClock.getTicks();
                            LOG.error().$("marking materialized view as invalid [view=").$(viewToken)
                                    .$(", reason=").$safe(pendingInvalidationReason)
                                    .$(", ts=").$ts(invalidationTimestamp)
                                    .I$();

                            setInvalidState(viewState, walWriter, pendingInvalidationReason, invalidationTimestamp);
                            // A durable invalid state covers every concurrent invalidation publication,
                            // including one that replaced pendingMarker while the WAL mint ran.
                            viewState.clearPendingInvalidationReason();
                            break;
                        } catch (CairoException ex) {
                            if (isTableSuspendedError(ex)) {
                                // The view was suspended between the isViewWriteSuspended gate and the
                                // getWalWriter acquire. Retain the marker so RESUME WAL can re-drive it.
                                LOG.info().$("skipping materialized view invalidation, view is suspended [view=").$(viewToken).I$();
                                return;
                            }
                            if (ex.isAuthorizationError()) {
                                // The role flipped read-only after the top-of-method guard (a demote racing
                                // this in-flight invalidate). The refusal can come from the writer acquire
                                // (nothing mutated yet) or from the commit fence inside setInvalidState,
                                // which already flipped the in-memory invalid flag before the fence refused
                                // and persisted nothing -- leaving the view invalid in memory but valid on
                                // disk. Roll that flag back to valid before deferring so the in-memory state
                                // matches disk and the deferred invalidation is a clean pending retry, not a
                                // half-applied one. Retain the pending marker instead of looping on the refused
                                // acquire forever. The finally unlocks. setInvalidState also
                                // bumped the in-memory start timestamp before the fence refused; restore it
                                // so the catalogue does not report this valid view as "refreshing" forever
                                // (its in-memory start would otherwise sit ahead of the persisted finish).
                                viewState.markAsValid();
                                viewState.setLastRefreshStartTimestampUs(prevRefreshStartTimestampUs);
                                // The refusal can outlive this pass while the engine still reports writable
                                // (the demote TOCTOU, sticky in the enterprise chokepoint tests), so the
                                // finally must not wake this very invalidation back into the queue: the same
                                // run loop drains it, refuses again, and self-feeds forever. Hand the finally
                                // the marker this attempt consumed; finalizeAndUnlock0 suppresses exactly
                                // that identity and still wakes anything newer.
                                authRefusedMarker = pendingMarker;
                                return;
                            }
                            if (!handleErrorRetryRefresh(ex, viewToken, null, null)) {
                                throw ex;
                            }
                        }
                    }
                } else {
                    // This base-scoped invalidate deliberately declines a never-refreshed view. Clear only
                    // the marker this invocation observed; a newer forceful publication must survive.
                    viewState.clearPendingInvalidation(requestedMarker);
                }
            } finally {
                // finalizeAndUnlock0 retains the marker and suppresses its wake-up while the engine remains
                // read-only, and additionally suppresses the wake for this invocation's own auth-refused
                // marker (authRefusedMarker): re-queueing that one self-feeds against a sticky refusal.
                // The full-refresh owner facet is never suppressed here -- an owner riding the refused
                // marker published before the refusal and still relies on this wake.
                // If promotion completed concurrently, the post-release handoff queues newer work now.
                finalizeAndUnlock0(engine, stateStore, viewToken, viewState, false, authRefusedMarker, null);
            }
            // No cascade to the views built on this one: they stay valid, consistent with this view's rows, and
            // follow its commits once it is valid again.
        }
    }

    // Whether the view's WAL past the given applied seqTxn holds an SQL transaction, which can drop a partition that the
    // view's _txn still lists, or cannot be read. The refresh's own events in it are not SQL.
    private boolean isPartitionDropPossible(TableToken viewToken, long appliedSeqTxn) {
        final long viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        if (appliedSeqTxn >= viewSeqTxn) {
            return false;
        }
        boolean isDropPossible;
        try {
            isDropPossible = txnRangeLoader.hasSql(engine, Path.PATH.get(), viewToken, appliedSeqTxn, viewSeqTxn);
        } catch (CairoException e) {
            LOG.info().$("could not read materialized view WAL events [view=").$(viewToken)
                    .$(", msg=").$safe(e.getFlyweightMessage())
                    .$(", errno=").$(e.getErrno())
                    .I$();
            isDropPossible = true;
        }
        if (isDropPossible) {
            LOG.info().$("materialized view WAL can hold an unapplied partition drop, refresh does not leave out read-only partitions [view=").$(viewToken)
                    .$(", appliedSeqTxn=").$(appliedSeqTxn)
                    .$(", viewSeqTxn=").$(viewSeqTxn)
                    .I$();
        }
        return isDropPossible;
    }

    // A refresh reads the view's state before it takes the view lock, and a holder that released the lock
    // in between may have invalidated the view, published a pending invalidation, armed a retry backoff or
    // dropped it. So the refresh reads that state again once it holds the lock, and stops if the view no
    // longer qualifies: that second read keeps its commit from marking an invalidated view valid again
    // over stale rows. isRefreshDueRequired matches the refresh's own pre-lock checks, which consult the
    // retry backoff only for incremental and period refreshes.
    private boolean isStillRefreshable(MatViewState viewState, boolean isRefreshDueRequired) {
        return !viewState.hasPendingInvalidationReason()
                && !viewState.isInvalid()
                && !viewState.isDropped()
                && (!isRefreshDueRequired || viewState.isRefreshDue(microsecondClock.getTicks()));
    }

    // True while the view's own WAL has transactions the WAL apply job has not applied yet.
    private boolean hasUnappliedViewWal(TableToken viewToken) {
        final SeqTxnTracker viewSeqTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
        return viewSeqTracker.getWriterTxn() < viewSeqTracker.getSeqTxn();
    }

    // Whether the view's reader holds a row with a timestamp in [lo, hi], which is empty when hi < lo. A read-only
    // Parquet partition that the range reaches counts as holding one, since its file may be remote.
    private boolean hasViewRows(@NotNull TableReader viewReader, long lo, long hi) {
        if (hi < lo) {
            return false;
        }
        final int timestampIndex = viewReader.getMetadata().getTimestampIndex();
        final int partitionCount = viewReader.getPartitionCount();
        // The partition that holds lo, or the first one when lo lies before it, then each partition, or part of a
        // split partition, that starts at or before hi.
        for (
                int i = Math.max(0, viewReader.getPartitionIndexByTimestamp(lo));
                i < partitionCount && viewReader.getPartitionTimestampByIndex(i) <= hi;
                i++
        ) {
            final boolean isParquet = viewReader.getPartitionFormatFromMetadata(i) == PartitionFormat.PARQUET;
            if (isParquet && viewReader.getTxFile().isPartitionReadOnly(i)) {
                return true;
            }
            final long rowCount = viewReader.openPartition(i);
            if (rowCount > 0) {
                final TimestampFinder finder;
                if (isParquet) {
                    finder = parquetTimestampFinder.of(viewReader, i, timestampIndex, rowCount);
                } else if (viewReader.getTxFile().isPartitionComposite(i)) {
                    finder = compositeTimestampFinder.of(viewReader, i, timestampIndex, rowCount);
                } else {
                    finder = nativeTimestampFinder.of(viewReader, i, timestampIndex, rowCount);
                }
                finder.prepare();
                // the rows at or before hi outnumber those before lo only when a row lies in [lo, hi]
                if (finder.countThrough(hi) > finder.countBefore(lo)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isViewWriteSuspended(TableToken viewToken) {
        return configuration.isWalApplySuspendedWriteDenied() && engine.isWalApplySuspended(viewToken);
    }

    private boolean launchRefreshOnFiber(
            FiberRefreshTask task,
            MatViewRefreshTask notification,
            Fiber fiber,
            long reservationEpoch
    ) {
        final FiberRuntime runtime = fiberRuntime;
        if (runtime == null) {
            throw new IllegalStateException("materialized view refresh fiber runtime is not configured");
        }
        if (!task.prepare(notification)) {
            return false;
        }
        final LaunchResult result = runtime.launchReserved(
                fiber,
                reservationEpoch,
                task,
                task.getIncarnation()
        );
        if (result == LaunchResult.LAUNCHED) {
            return true;
        }
        task.releaseAfterLaunchFailure();
        return false;
    }

    /**
     * Takes the view lock for an incremental refresh and returns true when the refresh may run. It returns
     * false when the lock holder runs the refresh on release ({@link #tryLockForIncrementalRefresh}), or when
     * the view no longer qualifies once the lock is held ({@link #isStillRefreshable}), in which case it
     * releases the lock again and, as a finished refresh task, increments the view's refresh sequence.
     * <p>
     * Once it holds the lock, it claims the requests that lost the lock and left their run on the view. A
     * refresh that goes ahead reads the base table after the claim, so it covers every one of them: a base
     * commit's request comes from a notification that ApplyWal2TableJob sends only after it applies the
     * commit, so the commit is readable, and a view-scoped request asks for a refresh that starts after it
     * was made. When the view no longer qualifies, the requests have nothing left to run, unless a pending
     * invalidation stops the refresh: the invalidation can leave the view valid, so the refresh leaves one request
     * that stands for them all ({@link #requestRefreshAfterInvalidation}).
     */
    private boolean lockForIncrementalRefresh(TableToken viewToken, MatViewState viewState) {
        runBeforeRefreshLockSeamForTesting();
        if (!tryLockForIncrementalRefresh(viewState)) {
            LOG.debug().$("could not lock materialized view for incremental refresh, the lock holder runs it on release [view=")
                    .$(viewToken).I$();
            return false;
        }
        viewState.claimPendingIncrementalRefresh();
        if (!isStillRefreshable(viewState, true)) {
            if (isStoppedByPendingInvalidation(viewState)) {
                // the request stands for the claimed ones too
                requestRefreshAfterInvalidation(engine, stateStore, viewToken, viewState, true);
            }
            releaseLockLoggingFailure(viewToken, viewState, true);
            return false;
        }
        return true;
    }

    // Runs under the view latch, when the view's WAL, suspended with writes denied, refused the task that adds the range
    // of a base table UPDATE or ATTACH PARTITION to the view's cache, and the range did not reach the cache. Only that
    // task carries the range, since the base table's WAL scan skips UPDATE and ATTACH, so the view's next refresh would
    // move past the operation without recomputing the range.
    // - An invalid view loses its backlog, and keeps its invalidation reason. The latch has kept the backlog tracked
    //   since the task's re-check: nothing in the task loses it and then throws.
    // - A valid view that has completed a refresh loses its backlog too, in memory, and gets a pending invalidation
    //   unless one is pending already. The invalidation waits on the view, as any invalidation of a write-denied
    //   view does, until RESUME WAL redelivers it, and it then persists the lost backlog: RESUME refuses with the cause
    //   until SKIP BACKLOG is given, and REFRESH ... RANGE or FULL recomputes the range. A FULL refresh whose base
    //   snapshot includes the operation consumes the invalidation and clears the marker. A restart before RESUME WAL
    //   loses both, as it loses any pending invalidation.
    // - A valid view that never completed a refresh drops the range: its first build recomputes the whole base.
    private void loseRangeOfSuspendedView(MatViewState viewState, MatViewRefreshTask refreshTask, boolean isBacklog) {
        if (isBacklog) {
            assert viewState.hasTrackedBacklog();
            MatViewBacklog.markLost(engine, null, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
            return;
        }
        if (viewState.getLastRefreshBaseTxn() == -1) {
            return;
        }
        MatViewBacklog.markLost(engine, null, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
        if (!viewState.hasPendingInvalidationReason()) {
            // The view's release of the latch wakes the invalidation, and the invalidation keeps it pending while the
            // view's WAL takes no write.
            viewState.markAsPendingInvalidationAndGetMarker(
                    RANGE_LOST_WHILE_SUSPENDED_REASON,
                    refreshTask.baseTableToken,
                    refreshTask.baseTableTxn,
                    false
            );
        }
    }

    // Appends the query column and the view column whose value the copier could not convert to the error, as
    // [from=<query column>, to=<view column>], the way the inconvertible types error names them. The error becomes
    // the refresh error and the invalidation reason. The generated copiers do not know which column they convert,
    // so MatViewColumnMapping.findFailingColumn() replays the failing row through the looping copier into a row
    // that discards the values, and names the first column that fails there, when the copier's own conversion
    // failed with the error's message. A conversion the writer row performs itself, such as text to UUID, keeps the
    // error as it is. The replay only names the column: when it fails in any other way, the error stays as it is.
    private void appendCastErrorColumns(
            TableToken viewToken,
            RecordToRowCopier copier,
            RecordMetadata queryMetadata,
            RecordMetadata viewMetadata,
            Record record,
            ImplicitCastException e
    ) {
        final int position;
        try {
            runCastErrorReplaySeamForTesting();
            position = MatViewColumnMapping.findFailingColumn(
                    refreshSqlExecutionContext,
                    copier,
                    queryMetadata,
                    viewMetadata,
                    record,
                    e.getFlyweightMessage()
            );
        } catch (Throwable th) {
            LOG.error().$("could not find the column of a materialized view refresh cast error [view=").$(viewToken)
                    .$(", error=").$safe(e.getFlyweightMessage())
                    .$(", replayError=").$(th)
                    .I$();
            return;
        }
        if (position > -1) {
            e.put(" [from=").put(queryMetadata.getColumnName(MatViewColumnMapping.getQueryColumnIndex(copier, position)))
                    .put(", to=").put(viewMetadata.getColumnName(MatViewColumnMapping.getViewColumnIndex(copier, position)))
                    .put(']');
        }
    }

    /**
     * Joins two consecutive base partition ranges of {@link #partitionIntervals} across the gap between them when
     * one of {@code workingIntervals} spans the gap and reaches past it on both sides, and a replace range across
     * the gap deletes no view row that the split around the gap keeps.
     * <p>
     * The partition clip splits a working interval at every base partition gap, so that its REPLACE_RANGE commits
     * keep the view rows there, one view WAL transaction per gap. The interval iterator rounds the piece before the
     * gap up to the end of the bucket that holds {@code gapLo - 1}, and the piece after it down to the start of the
     * bucket that holds {@code gapHi + 1}, so the split already replaces those two buckets. A replace range across
     * the gap reaches further only into {@code [gapLo, bucketFloor(gapHi + 1))}. When the view holds no row there,
     * the refresh commits across the gap as it would without the clip: the gaps of a sparse base whose rows never
     * existed cost no commits, while the gaps where the view keeps rows the base removed keep their own. The range
     * is empty when the two buckets meet inside the gap, and the split then writes no extra commit either. Gaps
     * between separate working intervals stay, since the intersection with the working intervals keeps them out.
     * <p>
     * The check reads the view's applied data, which lacks the rows of the view transactions up to {@code viewSeqTxn},
     * the view's last txn before the refresh wrote into the view's WAL, that the view's reader has not applied, such
     * as an earlier refresh's commit the WAL apply has not reached. A replace range across their gap would delete
     * them once applied after them. So the check also reads the timestamp range of the rows that each of these
     * transactions writes from its WAL event, and keeps the commit of a gap that such a range overlaps. A commit
     * whose rows span gaps, such as a wide refresh's, keeps all of them, while the narrow commits that a refresh
     * splits at gaps keep none. When a transaction's rows cannot be told, or the view or its WAL events cannot be
     * read, every gap keeps its commit.
     *
     * @param bucketIterator the refresh's interval iterator, set up over the clip's range, which gives the bucket
     *                       floors
     */
    private void mergeGapsWithoutViewRows(
            @NotNull SampleByIntervalIterator bucketIterator,
            @NotNull TableToken viewToken,
            long viewSeqTxn,
            @NotNull LongList workingIntervals
    ) {
        final int partitionSize = partitionIntervals.size();
        final int workingSize = workingIntervals.size();
        TableReader viewReader = null;
        boolean isMergeAllowed = true;
        unappliedViewRowIntervals.clear();
        try {
            int w = 0;
            // the first unapplied row interval that may reach the gap, see below
            int u = 0;
            // partitionIntervals holds the ranges merged so far in [0, out), compacted in place
            int out = 2;
            for (int p = 2; p < partitionSize; p += 2) {
                // The previous range and this one end and start at partition boundaries, so neither bound overflows.
                final long gapLo = partitionIntervals.getQuick(out - 1) + 1;
                final long gapHi = partitionIntervals.getQuick(p) - 1;
                // the first working interval that reaches the partition after the gap
                while (w < workingSize && workingIntervals.getQuick(w + 1) <= gapHi) {
                    w += 2;
                }
                boolean isMerged = false;
                if (w < workingSize && workingIntervals.getQuick(w) < gapLo) {
                    // The partition after the gap starts at or before maxTs, which the iterator's setup covers.
                    final long checkHi = bucketIterator.bucketFloor(gapHi + 1) - 1;
                    if (checkHi < gapLo) {
                        // The buckets before and after the gap meet inside the gap, so the split around
                        // the gap already replaces every timestamp in it; merge without opening the view.
                        isMerged = true;
                    } else if (isMergeAllowed) {
                        try {
                            if (viewReader == null) {
                                viewReader = engine.getReader(viewToken);
                                viewTimestampColumnIndex.clear();
                                viewTimestampColumnIndex.add(viewReader.getMetadata().getTimestampIndex());
                                viewReader.setActiveColumns(viewTimestampColumnIndex);
                                final long appliedSeqTxn = viewReader.getSeqTxn();
                                if (appliedSeqTxn < viewSeqTxn) {
                                    // the rows of the view transactions the reader lacks, sorted and disjoint
                                    isMergeAllowed = txnRangeLoader.loadRowIntervals(
                                            engine,
                                            Path.PATH.get(),
                                            viewToken,
                                            unappliedViewRowIntervals,
                                            appliedSeqTxn,
                                            viewSeqTxn
                                    );
                                    if (!isMergeAllowed) {
                                        LOG.info().$("materialized view WAL holds an unapplied transaction of a type this refresh cannot read rows of, refresh commits each base partition gap separately [view=").$(viewToken)
                                                .$(", appliedSeqTxn=").$(appliedSeqTxn)
                                                .$(", viewSeqTxn=").$(viewSeqTxn)
                                                .I$();
                                    }
                                }
                            }
                            if (isMergeAllowed) {
                                // The gaps come in ascending order, so an unapplied row interval that ends before this
                                // gap ends before every later one too.
                                while (u < unappliedViewRowIntervals.size() && unappliedViewRowIntervals.getQuick(u + 1) < gapLo) {
                                    u += 2;
                                }
                                final boolean hasUnappliedRows = u < unappliedViewRowIntervals.size()
                                        && unappliedViewRowIntervals.getQuick(u) <= checkHi;
                                isMerged = !hasUnappliedRows && !hasViewRows(viewReader, gapLo, checkHi);
                            }
                        } catch (CairoException e) {
                            LOG.info().$("could not read materialized view rows or WAL events, refresh commits each base partition gap separately [view=").$(viewToken)
                                    .$(", msg=").$safe(e.getFlyweightMessage())
                                    .$(", errno=").$(e.getErrno())
                                    .I$();
                            isMergeAllowed = false;
                        }
                    }
                }
                if (isMerged) {
                    partitionIntervals.setQuick(out - 1, partitionIntervals.getQuick(p + 1));
                } else {
                    partitionIntervals.setQuick(out, partitionIntervals.getQuick(p));
                    partitionIntervals.setQuick(out + 1, partitionIntervals.getQuick(p + 1));
                    out += 2;
                }
            }
            partitionIntervals.setPos(out);
        } finally {
            nativeTimestampFinder.clear();
            compositeTimestampFinder.clear();
            // both hold native memory, and the decoder points into the reader's files
            Misc.free(parquetTimestampFinder);
            Misc.free(parquetDecoder);
            Misc.free(viewReader);
        }
    }

    // Unions the intervals, sorted and disjoint, with the view's cached refresh intervals into the cache. Past
    // cairo.mat.view.max.refresh.intervals intervals, the newest ones merge into one.
    private void mergeIntoCachedIntervals(TableToken baseTableToken, MatViewState viewState, LongList intervals) {
        MatViewBacklog.mergeIntoCachedIntervals(configuration, baseTableToken, viewState, intervals, clusterBarriers);
    }

    // Persists the view's cached refresh intervals with a view state event. An invalid view's event, the one of a view
    // whose cache holds its backlog, keeps its invalid flag and reason.
    private void persistRefreshIntervals(@NotNull WalWriter walWriter, @NotNull MatViewState viewState, boolean isBacklog) {
        fencedResetMatViewState(
                walWriter,
                viewState.getLastRefreshBaseTxn(),
                viewState.getLastRefreshFinishTimestampUs(),
                isBacklog,
                isBacklog ? viewState.getInvalidationReason() : null,
                viewState.getLastPeriodHi(),
                viewState.getRefreshIntervals(),
                viewState.getRefreshIntervalsBaseTxn(),
                viewState.getBaseTableId(),
                viewState.getBacklogLostReason(),
                viewState.hasTruncateKeptIntervals()
        );
    }

    private boolean processNotifications() {
        boolean refreshed = false;
        refreshQueueDeferred = false;
        final FiberRuntime runtime = fiberRuntime;
        final FiberRefreshTask fiberTask = this.fiberTask;
        if (engine.isMatViewRefreshSuspended()) {
            // A role promote has hydrated the real store but not yet opened writes. Do not dequeue or
            // execute any task while the engine is still read-only -- executing here would refuse the
            // view WalWriter and drop or mis-handle the hydrate-enqueued catch-up work. The tasks stay
            // queued and run after the gate clears (writes open).
            return false;
        }
        stateStore.reenqueueFailedPendingTasks();
        // Yield after a bounded batch instead of draining the queue dry. ServerMain.setupMatViewJobs
        // assigns MatViewTimerJob to the same workers as this job, and Worker runs a worker's jobs in
        // order, one pass at a time, so the timer job ticks only once this call returns. A base table
        // that commits faster than its views refresh keeps the refresh queue permanently non-empty, and
        // an unbounded drain then never returns: every timer and period view stays unregistered for as
        // long as ingestion outpaces refresh -- no scheduled refresh, no refresh intervals caching, and
        // no recovery across a restart, since the backlog re-establishes itself as soon as refresh work
        // resumes. Immediate views stay current throughout, which is what makes the pool look healthy.
        //
        // Both bounds are needed. The task count caps a flood of cheap tasks; the elapsed-time budget
        // caps a handful of slow ones, which the count bound alone would let run for MAX_TASKS_PER_RUN
        // refreshes -- half an hour, at the ~60s per refresh the report in #7576 measured. Neither
        // bound preempts a task already running, so the timer job's worst-case wait is this budget plus
        // one refresh.
        //
        // The budget is real elapsed time, not the configured clock: it is a scheduling-latency bound,
        // and tests that jump the configured clock by hours would otherwise yield after every task.
        final long deadlineNanos = System.nanoTime() + maxRunDurationNanos;
        int startedTasks = 0;
        boolean hasYielded = false;
        while (!refreshQueueDeferred && (fiberTask == null || fiberTask.isAvailable())) {
            // onDone publishes the outcome before making the task available. Consume it once,
            // even when the fiber completed after the dispatch pass that launched it returned.
            if (fiberTask != null && fiberTask.consumeRefreshDeferred()) {
                break;
            }
            // Test the bounds before a task starts rather than after it finishes. A bound that tripped
            // on the queue's last task would report leftover work that does not exist, and run()'s
            // return value would then depend on how long the final refresh happened to take -- a
            // cancelled refresh that ran past the budget would claim the pass did work. Always start
            // one task per pass: a budget already spent on entry must not turn a pass into one that
            // makes no progress.
            //
            // Test the bounds before the dequeue, too, and yield without touching the queue. A yield
            // that dequeued the next task and appended it back to the tail would have to grow the
            // queue whenever the tail segment is full -- the batch's dequeues free slots in the head
            // segment, not in the frozen tail -- and a failed growth allocation would lose the task.
            // For a base table notification that loss is permanent: its positive deduplication
            // marker stays set, so later commits enqueue nothing, no pending-task recovery covers a
            // base-scoped task, and no timer schedules an immediate, non-period view. The peek
            // allocates nothing, and the queue keeps the task. Its answer is moment-in-time, like a
            // failed dequeue: a task that arrives right after an empty reading waits for the next
            // pass, exactly as it would have after a failed dequeue.
            if (startedTasks > 0 && (startedTasks == MAX_TASKS_PER_RUN || System.nanoTime() - deadlineNanos >= 0)) {
                hasYielded = !stateStore.isRefreshQueueEmpty();
                break;
            }
            Fiber reservedFiber = null;
            long reservedFiberEpoch = 0;
            try {
                if (!stateStore.tryDequeueRefreshTask(refreshTask)) {
                    break;
                }
                runRefreshTaskDequeuedSeamForTesting();
                // Re-read the suspend gate AFTER the dequeue. A promote can set the gate, swap in the real
                // store, and enqueue the hydrate kickstart between this pass's top-of-method gate read and
                // this dequeue. The dequeue synchronizes-with that enqueue, which the promoter ordered
                // after the gate-set, so this read is guaranteed to observe the set gate -- a re-check
                // before the dequeue would NOT. Put the task back and stop: executing it now would refuse
                // the view WalWriter on the still-read-only engine and drop it. It runs after the gate
                // clears (writes open).
                if (engine.isMatViewRefreshSuspended()) {
                    stateStore.reenqueueRefreshTask(refreshTask);
                    break;
                }
                // Count the task before the dropped-base shortcut below: a queue full of tasks for a
                // dropped base table must exhaust the batch bound like any other, otherwise it drains
                // unbounded again.
                startedTasks++;
                if (checkIfBaseTableDropped(refreshTask)) {
                    continue;
                }

                final int operation = refreshTask.operation;
                switch (operation) {
                    case MatViewRefreshTask.FULL_REFRESH:
                    case MatViewRefreshTask.INCREMENTAL_REFRESH:
                    case MatViewRefreshTask.RANGE_REFRESH:
                        if (fiberTask != null) {
                            if (runtime == null || (reservedFiber = runtime.tryReserveFiber()) == null) {
                                stateStore.reenqueueRefreshTask(refreshTask);
                                return refreshed;
                            }
                            reservedFiberEpoch = reservedFiber.getReservationEpoch();
                            if (!launchRefreshOnFiber(
                                    fiberTask,
                                    refreshTask,
                                    reservedFiber,
                                    reservedFiberEpoch
                            )) {
                                stateStore.reenqueueRefreshTask(refreshTask);
                                return refreshed;
                            }
                            refreshed = true;
                        } else {
                            refreshed |= switch (operation) {
                                case MatViewRefreshTask.FULL_REFRESH -> fullRefresh(refreshTask);
                                case MatViewRefreshTask.INCREMENTAL_REFRESH -> incrementalRefresh(refreshTask);
                                default -> rangeRefresh(refreshTask);
                            };
                        }
                        break;
                    case MatViewRefreshTask.INVALIDATE:
                        invalidate(refreshTask);
                        break;
                    case MatViewRefreshTask.UPDATE_REFRESH_INTERVALS:
                        updateRefreshIntervals(refreshTask);
                        break;
                    case MatViewRefreshTask.ADD_REFRESH_RANGE:
                        addRefreshRange(refreshTask);
                        break;
                    default:
                        throw new RuntimeException("unexpected operation: " + operation);
                }
            } finally {
                releaseReservedFiber(runtime, reservedFiber, reservedFiberEpoch);
            }
        }
        // A yield leaves the queue non-empty, so report that this pass has work left even when the
        // batch refreshed nothing: the return value is what stops the worker napping, and what
        // drainMatViewQueue() loops on.
        return refreshed || hasYielded;
    }

    private static void releaseReservedFiber(
            @Nullable FiberRuntime runtime,
            @Nullable Fiber fiber,
            long reservationEpoch
    ) {
        if (fiber != null) {
            if (runtime == null) {
                throw new IllegalStateException("materialized view refresh fiber runtime is not configured");
            }
            runtime.releaseReservedFiber(fiber, reservationEpoch);
        }
    }

    // The bare-name guard records a switch of a bare name of the view's SQL before the base column change applies, and
    // publishes the view's invalidation, see MatViewBareNameGuard. A consumer can settle that invalidation before the
    // change is visible: the INVALIDATE handler declines a view that never completed a refresh or marks the view
    // invalid, a FULL refresh clears a marker that predates its base reader, a RESUME that refuses drops it, and the
    // guard leaves an invalid view its own reason. A refresh that then commits a refresh position from a base snapshot
    // without the change leaves the view valid below the switch, and the refreshes after the change would read the name
    // the other way next to its rows. So each commit of a refresh position checks the switches the guard recorded and
    // publishes the guard's invalidation again. The view has a refresh position by then, so the INVALIDATE handler
    // marks it invalid instead of declining it, and the release of the latch delivers the marker. The caller holds the
    // latch and has just committed the refresh position.
    private void publishBareNameSwitchAboveRefreshPosition(
            @NotNull TableToken baseTableToken,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState
    ) {
        assert viewState.isLocked();
        final ObjList<MatViewState.BareNameSwitch> bareNameSwitches = viewState.getBareNameSwitches();
        if (bareNameSwitches.size() == 0) {
            return;
        }
        final long refreshBaseTxn = viewState.getLastRefreshBaseTxn();
        assert refreshBaseTxn >= 0 : "a committed refresh position must not be negative";
        for (int i = 0, n = bareNameSwitches.size(); i < n; i++) {
            final MatViewState.BareNameSwitch bareNameSwitch = bareNameSwitches.getQuick(i);
            // A switch of another table, such as a base that the view's base table name no longer resolves to, is not
            // the view's; one at or below the refresh position is in the rows the refresh read.
            if (bareNameSwitch.baseTableId != baseTableToken.getTableId() || bareNameSwitch.baseTableTxn <= refreshBaseTxn) {
                continue;
            }
            // Null when the SQL does not parse now, so that the reading of the name is unknown: the safe side keeps the
            // name as the guard recorded it. The definition keeps a parsed set until its SQL changes.
            final LowerCaseCharSequenceHashSet bareSelectNames = viewDefinition.getBareSelectNames(engine, getBareNameParseContext());
            final CharSequence bareName;
            if (bareSelectNames == null) {
                bareName = bareNameSwitch.name;
            } else {
                final int keyIndex = bareSelectNames.keyIndex(bareNameSwitch.name);
                if (keyIndex > -1) {
                    // ALTER ... AS changed the SQL, which no longer reads the name bare
                    continue;
                }
                // the name as the view's SQL writes it
                bareName = bareSelectNames.keyAt(keyIndex);
            }
            LOG.info().$("materialized view refresh position is below a base column change that switches a bare name, invalidating it [view=")
                    .$(viewDefinition.getMatViewToken())
                    .$(", baseTable=").$(baseTableToken)
                    .$(", refreshBaseTxn=").$(refreshBaseTxn)
                    .$(", switchTxn=").$(bareNameSwitch.baseTableTxn)
                    .$(", name=").$safe(bareName)
                    .I$();
            // The guard's base table and txn, so that a FULL refresh whose snapshot includes the change consumes it.
            viewState.markAsPendingInvalidationAndGetMarker(
                    MatViewBareNameGuard.invalidationReason(bareName),
                    baseTableToken,
                    bareNameSwitch.baseTableTxn,
                    false
            );
            return;
        }
    }

    // Whether the base table's reader lacks transactions that the view already holds, but the base table's WAL has them.
    // An instance that takes over the WAL of its tables from another one, as a recovered database or a promoted replica
    // does, applies the view's WAL and the base table's independently, so the view can be ahead for a while. The refresh
    // then leaves the view as it is, and the base table's WAL apply notifies the view as it goes on. A view ahead of the
    // base table's WAL cannot be synchronized.
    private boolean isBaseTableCatchingUp(TableReader baseTableReader, MatViewState viewState) {
        final long lastRefreshBaseTxn = viewState.getLastRefreshBaseTxn();
        return lastRefreshBaseTxn > baseTableReader.getSeqTxn()
                && lastRefreshBaseTxn <= engine.getTableSequencerAPI().lastTxn(baseTableReader.getTableToken());
    }

    private boolean isDefinitionPendingForRange(TableToken viewToken, MatViewState viewState) {
        if (viewState.isDefinitionPending()) {
            return true;
        }
        final long pendingPromoteSeqTxn = viewState.getPendingPromoteDefinitionSeqTxn();
        if (pendingPromoteSeqTxn < 0) {
            return false;
        }
        if (engine.isMatViewWalApplied(viewToken, viewState, pendingPromoteSeqTxn)) {
            syncViewDefinition(viewToken, viewState);
            viewState.clearPendingPromoteDefinitionSeqTxn(pendingPromoteSeqTxn);
            return false;
        }
        return true;
    }

    private boolean isRefreshWalBarrierReached(TableToken viewToken, MatViewState viewState, long pendingSeqTxn) {
        return engine.isMatViewWalApplied(viewToken, viewState, pendingSeqTxn);
    }

    private boolean reconcilePendingRefreshWal(TableToken viewToken, MatViewState viewState, long pendingSeqTxn) {
        syncViewDefinition(viewToken, viewState);
        final Path path = Path.PATH.get();
        path.of(configuration.getDbRoot()).concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
        if (configuration.getFilesFacade().exists(path.$())) {
            try (BlockFileReader blockReader = new BlockFileReader(configuration)) {
                if (blockReader.ofCommitted(path.$())) {
                    final MatViewStateReader stateReader = new MatViewStateReader();
                    stateReader.ofFrozenZoneOverlay(blockReader);
                    viewState.advanceBackfillFrontier(stateReader.getBackfillFrontier());
                    viewState.advanceBackfillBucketEnd(stateReader.getBackfillBucketEnd());
                }
            } catch (CairoException e) {
                LOG.error().$("could not read materialized view state to reconcile pending WAL barrier, will retry [view=").$(viewToken)
                        .$(", pendingSeqTxn=").$(pendingSeqTxn)
                        .$(", msg=").$safe(e.getFlyweightMessage())
                        .$(", errno=").$(e.getErrno())
                        .I$();
                return false;
            }
        }
        viewState.clearPendingRefreshWalSeqTxn(pendingSeqTxn);
        final long pendingPromoteDef = viewState.getPendingPromoteDefinitionSeqTxn();
        if (pendingPromoteDef >= 0 && pendingSeqTxn >= pendingPromoteDef) {
            viewState.clearPendingPromoteDefinitionSeqTxn(pendingPromoteDef);
        }
        return true;
    }

    private void scheduleReconcileRetry(TableToken viewToken, MatViewState viewState, @Nullable MatViewRefreshTask refreshTask) {
        try {
            deferRefreshSameKind(viewToken, refreshTask);
        } catch (OutOfMemoryError oom) {
            if (refreshTask != null && refreshTask.operation == MatViewRefreshTask.FULL_REFRESH) {
                stateStore.requestPendingFullRefreshReenqueue(viewState);
            } else {
                stateStore.requestPendingIncrementalRefreshReenqueue(viewState);
            }
            LOG.error().$("could not re-enqueue materialized view refresh after WAL barrier reconcile failure, retry scan delivers it [view=")
                    .$(viewToken)
                    .$(", ex=").$(oom)
                    .I$();
        }
    }

    private boolean rangeRefresh(MatViewRefreshTask refreshTask) {
        final TableToken viewToken = refreshTask.matViewToken;
        assert viewToken != null;
        final long refreshTriggerTimestamp = refreshTask.refreshTriggerTimestamp;
        final long rangeFrom = refreshTask.rangeFrom;
        final long rangeTo = refreshTask.rangeTo;
        // A period-timer-driven refresh leaves rangeFrom unset (the timer only knows the period's hi
        // boundary). A transient error on this path can be deferred and re-driven safely, because the
        // re-drive runs an incremental refresh that recomputes and re-includes every complete period.
        // Any other error invalidates the view, as for an incremental refresh.
        // A user-initiated REFRESH ... RANGE FROM .. TO .. sets rangeFrom and targets an arbitrary
        // window the incremental re-drive would NOT cover. Its errors, transient ones included, end the
        // RANGE and leave the view valid with the error in materialized_views().last_refresh_error, and
        // the user reruns the RANGE. Only a missing, replaced or non-WAL base invalidates the view.
        final boolean periodRefresh = rangeFrom == Numbers.LONG_NULL;
        final int failureMode = periodRefresh ? FAILURE_MODE_INVALIDATE : FAILURE_MODE_USER_RANGE;

        final MatViewState viewState = stateStore.getViewState(viewToken);
        // A pending invalidation stops a range refresh before the view lock. A user's REFRESH ... RANGE parks its range
        // for the release of the lock that settles the invalidation, see parkRangeRefresh().
        if (viewState != null && !periodRefresh && isStoppedByPendingInvalidation(viewState)) {
            parkRangeRefresh(stateStore, viewToken, viewState, rangeFrom, rangeTo, false);
            return false;
        }
        if (viewState == null || viewState.hasPendingInvalidationReason() || viewState.isInvalid() || viewState.isDropped()) {
            return false;
        }

        if (isRefreshBlocked(viewToken)) {
            LOG.info().$("skipping materialized view range refresh, view is in the refresh block list [view=").$(viewToken).I$();
            return false;
        }

        if (isViewWriteSuspended(viewToken)) {
            LOG.debug().$("skipping range refresh, materialized view is suspended [view=").$(viewToken).I$();
            return false;
        }

        if (periodRefresh && !viewState.isRefreshDue(microsecondClock.getTicks())) {
            // Period view is in a transient-refresh backoff window (e.g. the base table was busy or
            // the refresh hit out-of-memory). Skip this pass; MatViewTimerJob re-drives an incremental
            // refresh once the backoff elapses, which re-includes every complete-but-unrefreshed
            // period, so the deferred range is not lost.
            return false;
        }

        if (periodRefresh && viewState.requestDeferredDefinitionRefresh()) {
            // An ALTER MATERIALIZED VIEW ... AS waits in the view's WAL: the period refresh defers before the view
            // lock, and the incremental refresh that the WAL apply job enqueues as it applies or skips the definition
            // event re-includes every complete-but-unrefreshed period, as the re-drive after a backoff does.
            logDefinitionWait(viewToken, viewState, "period");
            return false;
        }

        if (periodRefresh && deferOrReconcilePendingRefreshWal(viewToken, viewState, refreshTask, "period", true)) {
            return false;
        }

        // Read again once the base reader is open, see below.
        MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
        final TimestampDriver driver = viewDefinition.getBaseTableTimestampDriver();

        runBeforeRefreshLockSeamForTesting();
        if (!viewState.tryLock()) {
            // A range refresh does not leave its run to the lock holder the way an incremental refresh does.
            // The holder's release enqueues one incremental refresh for all the refreshes that lost the lock,
            // while a user's REFRESH ... RANGE carries bounds of its own, and a period
            // refresh does less than an incremental one: on a view that was never built it does nothing,
            // while an incremental refresh would build the view outside its schedule. So the task goes back
            // on the queue as a deferral. The deferral ends this dispatch pass, so a serial worker does not
            // take the task straight back, and a pass that did no other work reports none. On a fiber host
            // the pass that relaunches the task reports work, so there the task is retried without a nap for
            // as long as the lock is held.
            LOG.debug().$("could not lock materialized view for range refresh, will retry [view=").$(viewToken)
                    .$(", from=").$ts(driver, rangeFrom)
                    .$(", to=").$ts(driver, rangeTo)
                    .I$();
            deferRefreshSameKind(viewToken, refreshTask);
            return false;
        }
        if (!isStillRefreshable(viewState, periodRefresh)) {
            parkRangeRefreshStoppedUnderLock(viewToken, viewState, rangeFrom, rangeTo);
            finalizeAndUnlock(viewToken, viewState, false);
            return false;
        }
        // The definition read before the latch can name the old base table of a view that ALTER ... WITH BASE moved and
        // RESUME made valid on its new base meanwhile: the identity check would take the new base for a replaced one.
        // Under the latch, the base table of a valid view's definition stays put: a base change takes the latch and
        // makes the view invalid before its definition event applies, and RESUME waits for that event before it makes
        // the view valid again. The range is refreshed from the base table the view follows now.
        viewDefinition = syncViewDefinition(viewToken, viewState);

        final long prevRefreshStartTimestamp = viewState.getLastRefreshStartTimestampUs();
        if (!periodRefresh && isDefinitionPendingForRange(viewToken, viewState)) {
            rangeRefreshFailState(viewState, prevRefreshStartTimestamp, PENDING_DEFINITION_RANGE_ERROR);
            finalizeAndUnlock(viewToken, viewState, false);
            return false;
        }
        viewDefinition = syncViewDefinition(viewToken, viewState);
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            runHoldingLockSeamForTesting();

            final TableToken baseTableToken;
            final String baseTableName = viewDefinition.getBaseTableName();
            try {
                baseTableToken = engine.verifyTableName(viewDefinition.getBaseTableName());
            } catch (CairoException e) {
                LOG.error().$("could not perform range refresh, could not verify base table [view=").$(viewToken)
                        .$(", from=").$ts(driver, rangeFrom)
                        .$(", to=").$ts(driver, rangeTo)
                        .$(", baseTableName=").$(baseTableName)
                        .$(", errno=").$(e.getErrno())
                        .$(", errorMsg=").$safe(e.getFlyweightMessage())
                        .I$();
                refreshFailState(viewDefinition, viewState, walWriter, e);
                return false;
            }

            if (!baseTableToken.isWal()) {
                refreshFailState(viewDefinition, viewState, walWriter, "base table is not a WAL table");
                return false;
            }

            if (!checkBaseTableIdentity(viewDefinition, viewState, walWriter, baseTableToken, false)) {
                return false;
            }

            try (TableReader baseTableReader = engine.getReader(baseTableToken)) {
                if (isInvalidationPublished(viewState, false)) {
                    parkRangeRefreshStoppedUnderLock(viewToken, viewState, rangeFrom, rangeTo);
                    return false;
                }
                // As in refreshIncremental0(): the reader can hold base rows committed after an ALTER MATERIALIZED
                // VIEW ... AS returned whose definition event still waits in the view's WAL. A period refresh defers,
                // as above. A user's REFRESH ... RANGE carries bounds that no wake can deliver again, so it ends with an
                // error that asks for a rerun, which waits for the event at the statement, and the view stays valid.
                // Otherwise the refresh reads the view's definition now, which differs from the one above in its SQL
                // text alone.
                if (periodRefresh) {
                    if (viewState.requestDeferredDefinitionRefresh()) {
                        logDefinitionWait(viewToken, viewState, "period");
                        return false;
                    }
                } else if (isDefinitionPendingForRange(viewToken, viewState)) {
                    rangeRefreshFailState(viewState, prevRefreshStartTimestamp, PENDING_DEFINITION_RANGE_ERROR);
                    return false;
                }
                if (isBaseTableCatchingUp(baseTableReader, viewState)) {
                    // The refresh would replace the view's rows with those of a base table that lacks transactions the
                    // view has, and no incremental refresh would read these transactions again. A period refresh leaves
                    // the period to the next one, or to the next incremental refresh, which includes every complete
                    // period since the last refreshed one.
                    logBaseTableCatchingUp(viewToken, viewState, baseTableReader, periodRefresh ? "period" : "range");
                    if (!periodRefresh) {
                        rangeRefreshFailState(viewState, prevRefreshStartTimestamp, BASE_TABLE_CATCHING_UP_RANGE_ERROR);
                    }
                    return false;
                }
                viewDefinition = syncViewDefinition(viewToken, viewState);
                // Operate SQL on a fixed reader that has known max transaction visible. The reader
                // is used to initialize base table readers returned from the refreshExecutionContext.getReader()
                // call, so that all of them are at the same txn.
                engine.detachReader(baseTableReader);
                refreshSqlExecutionContext.of(baseTableReader, viewToken, viewDefinition.isPassthrough());
                try {
                    if (preflightMaterialization(viewDefinition, viewState, walWriter, refreshTask, false, failureMode) != PREFLIGHT_READY) {
                        return false;
                    }
                    final RefreshContext refreshContext = findRefreshIntervals(
                            baseTableReader,
                            viewDefinition,
                            viewState,
                            walWriter,
                            Numbers.LONG_NULL,
                            rangeFrom,
                            rangeTo
                    );
                    final boolean isRefreshed = insertAsSelect(viewDefinition, viewState, walWriter, refreshContext, refreshTriggerTimestamp, refreshTask, true, failureMode);
                    if (!isRefreshed) {
                        // the compile may have stopped on the invalidation
                        parkRangeRefreshStoppedUnderLock(viewToken, viewState, rangeFrom, rangeTo);
                    }
                    // Refresh completed without a retriable failure; clear any accumulated retry
                    // backoff and counter so a future transient error starts from a fresh budget.
                    viewState.resetRefreshRetry();
                } finally {
                    refreshSqlExecutionContext.clearReader();
                    engine.attachReader(baseTableReader);
                }
            } catch (Throwable th) {
                // A demote that flips the read-only flag mid-refresh makes the commit fence refuse from
                // inside the pump; re-throw so the outer catch defers (retry-later) instead of invalidating.
                rethrowReadOnlyRefusal(th);
                // The !viewState.isInvalid() guard mirrors the outer catch: a prior refreshFailState
                // inside insertAsSelect may have marked the view invalid in-memory and then had its
                // WAL write (resetMatViewState) throw a retriable error that propagates here. Never
                // arm a retry on an already-invalid view.
                if (periodRefresh && !viewState.isInvalid() && tryScheduleRetry(viewState, viewToken, th)) {
                    // Transient error (table reader pool exhausted or out-of-memory) on a
                    // period refresh: defer instead of invalidating. MatViewTimerJob re-drives an
                    // incremental refresh once the backoff elapses; that incremental refresh
                    // recomputes and re-includes every complete-but-unrefreshed period, so the
                    // deferred period range is not lost.
                    return false;
                }
                LOG.error()
                        .$("could not perform range refresh [view=").$(viewToken)
                        .$(", baseTable=").$(baseTableToken)
                        .$(", ex=").$(th)
                        .I$();
                failRefresh(failureMode, viewDefinition, viewState, walWriter, prevRefreshStartTimestamp, th);
                return false;
            }
        } catch (Throwable th) {
            if (isTableSuspendedError(th)) {
                LOG.info().$("skipping range refresh, materialized view is suspended [view=").$(viewToken).I$();
                return false;
            }
            if (handleErrorRetryRefresh(th, viewToken, stateStore, refreshTask)) {
                // Range refresh is re-scheduled.
                return false;
            }
            // Don't arm a retry on a view that a prior refreshFailState already marked invalid
            // in-memory (e.g. its WAL write threw a retriable error after refreshFail ran): the
            // retry would be scheduled on an already-invalid view and only dropped later by the
            // timer job's isInvalid() guard, after needlessly bumping the retry counter.
            if (periodRefresh && !viewState.isInvalid() && tryScheduleRetry(viewState, viewToken, th)) {
                // The view's WAL writer pool was exhausted; retry later instead of invalidating.
                return false;
            }
            // If we're here, we either couldn't obtain the WAL writer or the writer couldn't write
            // invalid state transaction. Update the in-memory state and call it a day.
            LOG.error()
                    .$("could not perform range refresh, unexpected error [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
            // A user RANGE that could not get the view's WAL writer leaves the view valid. One whose missing,
            // replaced or non-WAL base invalidated the view in memory before the WAL write of the invalidation
            // failed leaves it invalid in memory, with that reason.
            failRefresh(failureMode, viewDefinition, viewState, null, prevRefreshStartTimestamp, th);
            return false;
        } finally {
            // Same tradeoff as fullRefresh's finally: a deferral landing mid-hold is finalized here even if
            // this range refresh just recomputed the affected rows, so the view can end invalid right after a
            // correct recompute. Conservatively safe (invalid is visible; REFRESH ... FULL recovers) --
            // finalize is reason-blind here too; see fullRefresh's finally for the full rationale.
            finalizeAndUnlock(viewToken, viewState, false);
        }

        return true;
    }

    // Reads the definition that a FULL rebuilds the view under. A FULL that reads one without REFRESH LIMIT truncates
    // the view, and the backfill check reads the current definition, so an ALTER that adds a limit after this read
    // would let the check accept rows that the truncate deletes. The FULL publishes a running floor below every row
    // first, then reads the definition again, which decides its truncate: under a limit that appeared in between it
    // truncates nothing and runs through the frozen-zone protocol, so it clears the floor. Otherwise
    // findRefreshIntervals() replaces the floor with the one of its lowest bucket once the truncate is sequenced.
    private MatViewDefinition readFullRefreshDefinition(TableToken viewToken, MatViewState viewState) {
        final MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
        if (!isRefreshWithoutLimit(viewDefinition)) {
            return viewDefinition;
        }
        viewState.setRunningRefreshFrozenBoundaryFloor(MatViewState.RUNNING_REFRESH_FLOOR_ALL_ROWS);
        runAllRowsRunningRefreshFloorPublishedSeamForTesting();
        final MatViewDefinition latestDefinition = syncViewDefinition(viewToken, viewState);
        if (!isRefreshWithoutLimit(latestDefinition)) {
            viewState.setRunningRefreshFrozenBoundaryFloor(Numbers.LONG_NULL);
        }
        return latestDefinition;
    }

    // A batch commit applies the view schema changes that other writers sequenced since this writer's previous
    // commit, such as a view column added or dropped, and moves the writer's metadata version. The copier writes
    // view columns by index, and a dropped column's buffer is gone, so the rows after the commit need a copier
    // built for the new schema. The factory, and so the query's columns, stay as they are.
    private RecordToRowCopier rebuildRecordToRowCopier(
            MatViewState viewState,
            TableToken viewToken,
            WalWriter walWriter,
            RecordCursorFactory factory,
            boolean isPositional,
            long definitionSeqTxn
    ) {
        LOG.info().$("view schema changed during refresh, rebuilding record copier [view=").$(viewToken)
                .$(", metadataVersion=").$(walWriter.getMetadata().getMetadataVersion())
                .I$();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            // The compile checked a top-level wildcard's column names against the view's; a view column never
            // moves, so only the column count of a positional copy needs the check again, and on a view that
            // dropped a column the names, which validateViewSchema() compares there whatever the wildcard.
            return getRecordToRowCopier(viewState, viewToken, walWriter, factory, compiler.getAsm(), isPositional, false, definitionSeqTxn);
        }
    }

    private boolean refreshDependentViewsIncremental(
            TableToken baseTableToken,
            DependentViewGraph graph,
            MatViewStateStore stateStore,
            long refreshTriggerTimestamp,
            MatViewRefreshTask refreshTask
    ) {
        assert baseTableToken.isWal();

        boolean refreshed = false;
        final SeqTxnTracker baseSeqTracker = engine.getTableSequencerAPI().getTxnTracker(baseTableToken);
        // Safe floor: every view opens its reader after this sample, so each examines at least this txn.
        final long minRefreshToTxn = baseSeqTracker.getWriterTxn();
        // The minimum base txn examined across the refreshed views. Acknowledging this instead of the
        // pre-loop floor lets the clean/dirty handshake converge when the readable base txn advances
        // between the floor sample and a view opening its reader, while never claiming the base is
        // refreshed past what any view actually examined.
        long minExaminedToTxn = Numbers.LONG_NULL;

        childViewSink.clear();
        graph.getDependentViews(baseTableToken, childViewSink);
        for (int v = 0, n = childViewSink.size(); v < n; v++) {
            final TableToken viewToken = childViewSink.get(v);
            final MatViewState viewState = stateStore.getViewState(viewToken);
            if (viewState != null && viewState.isInvalid() && viewState.hasTrackedBacklog() && !viewState.isDropped()) {
                // An invalid view keeps recording its base's changes, its backlog: move the sequence, so that the
                // refresh intervals update timer enqueues a cache update. Without it the cache position freezes,
                // and the view holds back the base's WAL for as long as it stays invalid.
                viewState.incrementRefreshIntervalsSeq();
                continue;
            }
            if (viewState != null && !viewState.hasPendingInvalidationReason() && !viewState.isInvalid() && !viewState.isDropped()) {
                if (isRefreshBlocked(viewToken)) {
                    // View is in the configured refresh block list (e.g. its refresh keeps crashing);
                    // skip it without invalidating. The base table WAL retention can stay pinned at
                    // this view's un-advanced last refreshed txn until it is dropped or unblocked.
                    LOG.debug().$("skipping materialized view refresh, view is in the refresh block list [view=").$(viewToken).I$();
                    continue;
                }
                if (isViewWriteSuspended(viewToken)) {
                    // The view is hard-suspended and writes are denied. Skip it instead of failing into
                    // invalidation. Leaving the view's lastRefreshBaseTxn untouched keeps the base WAL it still
                    // needs from being purged; the refresh resumes on the next base-table commit after RESUME WAL.
                    LOG.debug().$("skipping incremental refresh, materialized view is suspended [view=").$(viewToken).I$();
                    continue;
                }
                final boolean hasPendingWal = viewState.getPendingRefreshWalSeqTxn() >= 0;
                MatViewDefinition viewDefinition = hasPendingWal
                        ? viewState.getViewDefinition()
                        : syncViewDefinition(viewToken, viewState);
                if (viewDefinition.getRefreshType() != MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                    // When a WAL barrier is pending, a Window P2 MANUAL -> IMMEDIATE transition has not
                    // synced yet: sync so the view enters deferOrReconcilePendingRefreshWal() and refreshes.
                    if (!hasPendingWal
                            || syncViewDefinition(viewToken, viewState).getRefreshType() != MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                        // The refresh is not immediate, i.e. it's either manual or timer.
                        // Increment the sequence, so that mat view timer job knows it should enqueue a caching task
                        // when the timer is triggered.
                        viewState.incrementRefreshIntervalsSeq();
                        continue;
                    }
                }

                if (!viewState.isRefreshDue(microsecondClock.getTicks())) {
                    // View is in a transient-refresh backoff window (e.g. base table was busy);
                    // skip it this pass. MatViewTimerJob re-drives it once the backoff elapses.
                    continue;
                }

                if (viewState.requestDeferredDefinitionRefresh()) {
                    // An ALTER MATERIALIZED VIEW ... AS waits in the view's WAL: the refresh defers before the view
                    // lock, skipped like a view in backoff, and the WAL apply job enqueues one incremental refresh of
                    // the view as it applies or skips the definition event.
                    logDefinitionWait(viewToken, viewState, "immediate");
                    continue;
                }

                if (deferOrReconcilePendingRefreshWal(viewToken, viewState, null, "immediate", true)) {
                    continue;
                }
                viewDefinition = syncViewDefinition(viewToken, viewState);
                if (viewDefinition.getRefreshType() != MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                    viewState.incrementRefreshIntervalsSeq();
                    continue;
                }

                if (!lockForIncrementalRefresh(viewToken, viewState)) {
                    continue;
                }
                // The list of views and the definition read above predate the latch. ALTER MATERIALIZED VIEW ... WITH
                // BASE, the apply of its events and RESUME can move the view to another base table and make it valid
                // there meanwhile. The view then no longer depends on the table that committed, and the identity check
                // below would take its new base for a replaced one, so the refresh skips the view. Under the latch, the
                // base table of a valid view's definition stays put: a base change takes the latch and makes the view
                // invalid before its definition event applies, and RESUME waits for that event before it makes the view
                // valid again.
                viewDefinition = syncViewDefinition(viewToken, viewState);
                final String lockedBaseTableName = viewDefinition.getBaseTableName();
                if (!Chars.equalsIgnoreCase(lockedBaseTableName, baseTableToken.getTableName())) {
                    LOG.info().$("skipping incremental refresh, materialized view follows another base table now [view=").$(viewToken)
                            .$(", baseTable=").$(baseTableToken)
                            .$(", viewBaseTable=").$safe(lockedBaseTableName)
                            .I$();
                    releaseLockLoggingFailure(viewToken, viewState, true);
                    continue;
                }

                try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                    try {
                        // The base table token comes from the commit notification, so the check compares the view's
                        // base table id with the table that committed.
                        if (!checkBaseTableIdentity(viewDefinition, viewState, walWriter, baseTableToken, true)) {
                            continue;
                        }
                        final long result = refreshIncremental0(baseTableToken, viewToken, viewState, walWriter, refreshTriggerTimestamp, refreshTask);
                        refreshed |= (result & 1L) != 0;
                        final long examinedBaseTxn = result >> 1;
                        minExaminedToTxn = minExaminedToTxn != Numbers.LONG_NULL
                                ? Math.min(minExaminedToTxn, examinedBaseTxn)
                                : examinedBaseTxn;
                    } catch (Throwable th) {
                        // A demote that flips the read-only flag mid-refresh makes the commit fence refuse
                        // from inside the pump; re-throw so the outer catch defers (retry-later) instead of
                        // invalidating.
                        rethrowReadOnlyRefusal(th);
                        // Never arm a retry on an already-invalid view: a prior refreshFailState
                        // (e.g. inside insertAsSelect) may have marked it invalid in-memory and then
                        // had its WAL write (resetMatViewState) throw a retriable error that
                        // propagates here. The isInvalid() short-circuit mirrors the outer catch's
                        // !isInvalid() guard, so such a retriable error fails the state instead of
                        // arming a retry on an invalid view.
                        if (viewState.isInvalid() || !tryScheduleRetry(viewState, viewToken, th)) {
                            refreshFailState(viewDefinition, viewState, walWriter, th);
                        }
                    }
                } catch (Throwable th) {
                    if (isTableSuspendedError(th)) {
                        // The view was suspended between the isViewWriteSuspended gate and the getWalWriter
                        // acquire. Skip without invalidating; resume re-triggers the refresh.
                        LOG.info().$("skipping incremental refresh, materialized view is suspended [view=").$(viewToken).I$();
                        continue;
                    }
                    if (handleErrorRetryRefresh(th, viewToken, stateStore, null)) {
                        // Incremental refresh is re-scheduled.
                        continue;
                    }
                    // Don't arm a retry on a view that a prior refreshFailState already marked invalid
                    // in-memory (e.g. its WAL write threw a retriable error after refreshFail ran): the
                    // retry would be scheduled on an already-invalid view and only dropped later by the
                    // timer job's isInvalid() guard, after needlessly bumping the retry counter.
                    if (!viewState.isInvalid() && tryScheduleRetry(viewState, viewToken, th)) {
                        // The view's WAL writer pool was exhausted; retry later instead of invalidating.
                        continue;
                    }
                    // If we're here, we either couldn't obtain the WAL writer or the writer couldn't write
                    // invalid state transaction. Update the in-memory state and call it a day.
                    LOG.error()
                            .$("could not perform incremental refresh, unexpected error [view=").$(viewToken)
                            .$(", ex=").$(th)
                            .I$();
                    refreshFailState(viewDefinition, viewState, null, th);
                } finally {
                    releaseLockLoggingFailure(viewToken, viewState, true);
                }
            } else if (viewState != null && !viewState.isInvalid() && !viewState.isDropped()
                    && syncViewDefinition(viewToken, viewState).getRefreshType() == MatViewDefinition.REFRESH_TYPE_IMMEDIATE) {
                // An invalidation is pending, as read above: another read could miss it once settled, see
                // requestRefreshAfterInvalidation(). Only an immediate view refreshes on a base commit, and the woken
                // view-scoped refresh does what this one would have done.
                requestRefreshAfterInvalidation(engine, stateStore, viewToken, viewState, false);
            }
        }
        refreshTask.clear();
        refreshTask.baseTableToken = baseTableToken;
        refreshTask.operation = MatViewRefreshTask.INCREMENTAL_REFRESH;
        // Fall back to the pre-loop floor when no view was refreshed (e.g. all skipped or timer-only).
        final long refreshedToTxn = minExaminedToTxn != Numbers.LONG_NULL ? minExaminedToTxn : minRefreshToTxn;
        stateStore.notifyBaseRefreshed(refreshTask, refreshedToTxn);

        if (refreshed) {
            LOG.info().$("refreshed materialized views dependent on [baseTable=").$(baseTableToken)
                    .$(", lastSeqTxn=").$(refreshedToTxn).I$();
        }
        return refreshed;
    }

    private void refreshFailState(
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @Nullable WalWriter walWriter,
            CharSequence errorMessage
    ) {
        viewState.refreshFail(microsecondClock.getTicks(), errorMessage);
        // Skip the WAL state reset when the node is already read-only: a demote that landed mid-refresh
        // refuses the data commit and routes here, and minting the invalid-state reset on a held pre-flip
        // writer would externalize a local-only seqTxn the closing uploader never ships -- the peer would
        // never see the invalidation, so the demoting node's view state would silently diverge. The
        // in-memory fail state above is enough to stop the refresh on this node; a materialized view is
        // derived state, so the new primary recomputes it forward.
        if (walWriter != null && !engine.isReadOnlyMode()) {
            try {
                fencedResetMatViewState(
                        walWriter,
                        viewState.getLastRefreshBaseTxn(),
                        viewState.getLastRefreshFinishTimestampUs(),
                        true,
                        errorMessage,
                        viewState.getLastPeriodHi(),
                        viewState.getRefreshIntervals(),
                        viewState.getRefreshIntervalsBaseTxn(),
                        viewState.getBaseTableId(),
                        viewState.getBacklogLostReason(),
                        viewState.hasTruncateKeptIntervals()
                );
            } catch (CairoException refused) {
                // A demote landed between the eager check above and the fence's in-lock re-check, so the
                // fence refused the mint. This is the abandon-on-demote outcome -- swallow it here (this is
                // already the failure path) so the refresh ends cleanly on the now-read-only node.
                if (!refused.isAuthorizationError()) {
                    throw refused;
                }
            }
        }
        // No cascade to the views built on this one: they keep refreshing from its rows, which the failed refresh
        // left as they were.
    }

    // A user REFRESH ... RANGE that fails leaves the view valid, with its rows and refresh position: RANGE never moves
    // the position, and the batches it committed are complete replace ranges, so buckets it did not reach keep their
    // old rows. It writes no view state, so the view keeps the refresh start time it had before the RANGE, and the
    // error goes to the log and to materialized_views().last_refresh_error.
    private void rangeRefreshFailState(MatViewState viewState, long prevRefreshStartTimestamp, @NotNull Throwable th) {
        // Do not turn a fatal flush failure into a recorded range error either.
        engine.handleDataSyncFailure(th);
        errorMsgSink.clear();
        if (th instanceof Sinkable sinkable) {
            sinkable.toSink(errorMsgSink);
        } else {
            errorMsgSink.put(th.getMessage());
        }
        rangeRefreshFailState(viewState, prevRefreshStartTimestamp, errorMsgSink);
    }

    private void rangeRefreshFailState(MatViewState viewState, long prevRefreshStartTimestamp, @NotNull CharSequence errorMessage) {
        viewState.setLastRefreshStartTimestampUs(prevRefreshStartTimestamp);
        viewState.rangeRefreshFail(errorMessage);
        LOG.info().$("materialized view range refresh failed, the view stays valid [view=")
                .$(viewState.getViewDefinition().getMatViewToken())
                .$(", error=").$safe(errorMessage)
                .I$();
    }

    private void refreshFailState(
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @Nullable WalWriter walWriter,
            @NotNull Throwable th
    ) {
        // Do not turn a fatal flush failure into a view invalidation and a later fence refusal.
        engine.handleDataSyncFailure(th);
        errorMsgSink.clear();
        if (th instanceof Sinkable sinkable) {
            sinkable.toSink(errorMsgSink);
        } else {
            errorMsgSink.put(th.getMessage());
        }
        refreshFailState(viewDefinition, viewState, walWriter, errorMsgSink);
    }

    private boolean refreshIncremental(
            @NotNull TableToken viewToken,
            MatViewStateStore stateStore,
            long refreshTriggerTimestamp,
            MatViewRefreshTask refreshTask
    ) {
        final MatViewState viewState = stateStore.getViewState(viewToken);
        if (viewState == null) {
            return false;
        }
        if (viewState.hasPendingInvalidationReason() || viewState.isInvalid() || viewState.isDropped()) {
            if (!viewState.isInvalid() && !viewState.isDropped()) {
                // An invalidation is pending, as read above: another read could miss it once settled, see
                // requestRefreshAfterInvalidation().
                requestRefreshAfterInvalidation(engine, stateStore, viewToken, viewState, false);
            }
            return skipIncrementalRefresh(viewState);
        }

        if (isRefreshBlocked(viewToken)) {
            LOG.info().$("skipping materialized view incremental refresh, view is in the refresh block list [view=").$(viewToken).I$();
            return skipIncrementalRefresh(viewState);
        }

        if (isViewWriteSuspended(viewToken)) {
            // The view is hard-suspended and writes are denied. Skip rather than fail into invalidation;
            // the refresh resumes on the next base-table commit after RESUME WAL.
            LOG.debug().$("skipping incremental refresh, materialized view is suspended [view=").$(viewToken).I$();
            return skipIncrementalRefresh(viewState);
        }

        if (!viewState.isRefreshDue(microsecondClock.getTicks())) {
            // View is in a transient-refresh backoff window; skip. MatViewTimerJob will re-drive it.
            return skipIncrementalRefresh(viewState);
        }

        if (viewState.requestDeferredDefinitionRefresh()) {
            // An ALTER MATERIALIZED VIEW ... AS waits in the view's WAL: the refresh defers before the view lock, as a
            // finished task, and the WAL apply job enqueues one incremental refresh of the view as it applies or skips
            // the definition event.
            logDefinitionWait(viewToken, viewState, "incremental");
            return skipIncrementalRefresh(viewState);
        }

        if (deferOrReconcilePendingRefreshWal(viewToken, viewState, refreshTask, "incremental", true)) {
            return skipIncrementalRefresh(viewState);
        }

        if (!lockForIncrementalRefresh(viewToken, viewState)) {
            // Either the lock holder's release enqueues this view's next incremental refresh, which increments
            // the refresh sequence when it finishes, or the helper released the lock after its re-check and
            // incremented it.
            return false;
        }

        final MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            final TableToken baseTableToken = verifyBaseTableToken(viewDefinition, viewState, walWriter);
            if (baseTableToken == null) {
                return false;
            }

            if (!baseTableToken.isWal()) {
                refreshFailState(viewDefinition, viewState, walWriter, "base table is not a WAL table");
                return false;
            }

            try {
                if (!checkBaseTableIdentity(viewDefinition, viewState, walWriter, baseTableToken, true)) {
                    return false;
                }
                // The examined base txn is only needed when refreshing dependent views; here we just
                // return the "refreshed" flag from bit 0.
                final long result = refreshIncremental0(baseTableToken, viewToken, viewState, walWriter, refreshTriggerTimestamp, refreshTask);
                return (result & 1L) != 0;
            } catch (Throwable th) {
                // A demote that flips the read-only flag mid-refresh makes the commit fence refuse from
                // inside the pump; re-throw so the outer catch defers (retry-later) instead of invalidating.
                rethrowReadOnlyRefusal(th);
                // Never arm a retry on an already-invalid view (see refreshDependentViewsIncremental):
                // a prior refreshFailState inside insertAsSelect may have marked it invalid in-memory
                // and then had its WAL write (resetMatViewState) throw a retriable error that
                // propagates here. The !isInvalid() guard mirrors the outer catch.
                if (!viewState.isInvalid() && tryScheduleRetry(viewState, viewToken, th)) {
                    return false;
                }
                LOG.error()
                        .$("could not perform incremental refresh [view=").$(viewToken)
                        .$(", baseTableToken=").$(baseTableToken)
                        .$(", ex=").$(th)
                        .I$();
                refreshFailState(viewDefinition, viewState, walWriter, th);
                return false;
            }
        } catch (Throwable th) {
            if (isTableSuspendedError(th)) {
                // The view was suspended between the isViewWriteSuspended gate and the getWalWriter acquire.
                // Skip without invalidating; resume re-triggers the refresh.
                LOG.info().$("skipping incremental refresh, materialized view is suspended [view=").$(viewToken).I$();
                return false;
            }
            if (handleErrorRetryRefresh(th, viewToken, stateStore, null)) {
                // Incremental refresh is re-scheduled.
                return false;
            }
            // Don't arm a retry on a view that a prior refreshFailState already marked invalid
            // in-memory (e.g. its WAL write threw a retriable error after refreshFail ran): the retry
            // would be scheduled on an already-invalid view and only dropped later by the timer job's
            // isInvalid() guard, after needlessly bumping the retry counter.
            if (!viewState.isInvalid() && tryScheduleRetry(viewState, viewToken, th)) {
                // The view's WAL writer pool was exhausted; retry later instead of invalidating.
                return false;
            }

            // If we're here, we either couldn't obtain the WAL writer or the writer couldn't write
            // invalid state transaction. Update the in-memory state and call it a day.
            LOG.error()
                    .$("could not perform incremental refresh, unexpected error [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
            refreshFailState(viewDefinition, viewState, null, th);
            return false;
        } finally {
            finalizeAndUnlock(viewToken, viewState, true);
        }
    }

    // Returns a packed long: the examined base table txn (the reader's seqTxn) in bits 63..1 and the
    // "refreshed" flag in bit 0. The examined txn lets refreshDependentViewsIncremental() acknowledge
    // only the base txn that was actually examined. Every non-throwing return opens the reader first,
    // so the examined txn is always valid; the txn-sanity throw below is handled by the caller without
    // reading the result.
    private long refreshIncremental0(
            @NotNull TableToken baseTableToken,
            @NotNull TableToken viewToken,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            long refreshTriggerTimestamp,
            MatViewRefreshTask refreshTask
    ) throws SqlException {
        assert viewState.isLocked();
        runHoldingLockSeamForTesting();

        // Steps:
        // - compile view and execute with timestamp ranges from the unprocessed commits
        // - write the result set to WAL (or directly to table writer O3 area)
        // - apply resulting commit
        // - update applied to txn in MatViewStateStore

        try (TableReader baseTableReader = engine.getReader(baseTableToken)) {
            final long fromBaseTxn = viewState.getLastRefreshBaseTxn();
            final long toBaseTxn = baseTableReader.getSeqTxn();
            if (isInvalidationPublished(viewState, false)) {
                requestRefreshAfterInvalidation(engine, stateStore, viewToken, viewState, true);
                return toBaseTxn << 1;
            }
            // The reader can hold base rows committed after an ALTER MATERIALIZED VIEW ... AS returned whose definition
            // event still waits in the view's WAL: the statement and the rows after it can land after the check before
            // the lock. The refresh then defers without writing, and the WAL apply job enqueues one incremental refresh
            // of the view as it applies or skips the event. Otherwise the view's WAL has applied or skipped every
            // definition this node sequenced before the reader opened, and the refresh reads the view's definition now.
            // It differs from the one the caller checked the base table with in its SQL text alone: a base change marks
            // the view invalid under the lock, which the refresh holds on a valid view.
            if (viewState.requestDeferredDefinitionRefresh()) {
                logDefinitionWait(viewToken, viewState, "incremental");
                return toBaseTxn << 1;
            }
            final MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
            if (isBaseTableCatchingUp(baseTableReader, viewState)) {
                logBaseTableCatchingUp(viewToken, viewState, baseTableReader, "incremental");
                return toBaseTxn << 1;
            }
            if (fromBaseTxn > toBaseTxn) {
                throw CairoException.nonCritical().put("unexpected txn numbers, base table may have been renamed [view=").put(viewToken.getTableName())
                        .put(", fromBaseTxn=").put(fromBaseTxn)
                        .put(", toBaseTxn=").put(toBaseTxn)
                        .put(']');
            }
            // Operate SQL on a fixed reader that has known max transaction visible. The reader
            // is used to initialize base table readers returned from the refreshExecutionContext.getReader()
            // call, so that all of them are at the same txn.
            engine.detachReader(baseTableReader);
            refreshSqlExecutionContext.of(baseTableReader, viewDefinition.getMatViewToken(), viewDefinition.isPassthrough());
            try {
                if (preflightMaterialization(viewDefinition, viewState, walWriter, refreshTask, false, FAILURE_MODE_INVALIDATE) != PREFLIGHT_READY) {
                    return toBaseTxn << 1;
                }
                if (viewDefinition.getPeriodLength() == 0 && fromBaseTxn > -1 && fromBaseTxn == toBaseTxn
                        && viewState.getRefreshIntervals().size() == 0) {
                    // Non-period mat view which is already up-to-date, after policy preflight. A view whose
                    // refresh-interval cache holds ranges is not: an ATTACH PARTITION or an UPDATE queues its
                    // range there without a base data commit, and the range must not wait for one.
                    viewState.resetRefreshRetry();
                    return toBaseTxn << 1;
                }
                final RefreshContext refreshContext = findRefreshIntervals(baseTableReader, viewDefinition, viewState, walWriter, fromBaseTxn);
                final boolean refreshed = insertAsSelect(viewDefinition, viewState, walWriter, refreshContext, refreshTriggerTimestamp, refreshTask, true, FAILURE_MODE_INVALIDATE);
                if (refreshed) {
                    publishBareNameSwitchAboveRefreshPosition(baseTableToken, viewDefinition, viewState);
                } else if (isStoppedByPendingInvalidation(viewState)) {
                    // the compile stopped on the invalidation
                    requestRefreshAfterInvalidation(engine, stateStore, viewToken, viewState, true);
                }
                // Reached only when the refresh completed without a retriable failure; clear any
                // accumulated retry backoff and counter so a future transient error starts fresh.
                viewState.resetRefreshRetry();
                return (toBaseTxn << 1) | (refreshed ? 1L : 0L);
            } finally {
                refreshSqlExecutionContext.clearReader();
                engine.attachReader(baseTableReader);
            }
        }
    }

    // Completes a refresh that has no intervals to query. It may still need to bump the base table txn
    // or the last period hi.
    private boolean refreshNoIntervals(
            MatViewState viewState,
            WalWriter walWriter,
            RefreshContext refreshContext,
            long prevRefreshStartTimestamp,
            long refreshTriggerTimestamp
    ) {
        final long commitBaseTxn = refreshContext.toBaseTxn != -1 ? refreshContext.toBaseTxn : viewState.getLastRefreshBaseTxn();
        final long commitPeriodHi = refreshContext.periodHi != Numbers.LONG_NULL ? refreshContext.periodHi : viewState.getLastPeriodHi();
        // An incremental refresh that finds nothing left to recompute in a non-empty refresh-interval cache, since
        // REFRESH LIMIT, period completeness, the partition clip or the sealed zone clip removed every cached range,
        // clears and persists the cache. Otherwise a range that an ATTACH PARTITION or an UPDATE queued would stay
        // cached until the next base data commit, and the partition clip would let it through once a later write
        // recreated a removed partition. A range refresh (toBaseTxn of -1) leaves the cache to the incremental
        // refreshes.
        final boolean hasCachedIntervals = refreshContext.toBaseTxn != -1 && viewState.getRefreshIntervals().size() > 0;
        // Otherwise, only commit when the watermark actually advances. Committing an unchanged watermark
        // writes a no-op replace-range WAL transaction; when the base table apply lags, the
        // self-re-enqueueing refresh loop can emit millions of these, flooding the view's WAL
        // and stalling replicas that apply them.
        if (commitBaseTxn > viewState.getLastRefreshBaseTxn() || commitPeriodHi > viewState.getLastPeriodHi() || hasCachedIntervals) {
            final long refreshFinishTimestampUs = microsecondClock.getTicks();
            if (refreshContext.toBaseTxn == -1) {
                // A range refresh gets here only as a period refresh whose period the partition clip, the sealed
                // zone clip or the fold of the accepted backfills emptied; after the fold, every bucket of the period
                // lies below an accepted backfill, in the frozen zone. It commits the period it reached and leaves the
                // refresh position and the cached intervals, which hold base changes such as the range of an UPDATE or
                // an ATTACH PARTITION, to the incremental refreshes, as commitMatView() does for a range refresh that
                // wrote rows.
                fencedResetRangeRefreshState(walWriter, viewState, refreshFinishTimestampUs, commitPeriodHi);
                viewState.rangeRefreshSuccessNoRows(refreshFinishTimestampUs, refreshTriggerTimestamp, commitPeriodHi);
            } else {
                refreshSuccessNoRows(
                        viewState,
                        walWriter,
                        refreshFinishTimestampUs,
                        refreshTriggerTimestamp,
                        commitBaseTxn,
                        commitPeriodHi
                );
            }
            return true;
        }
        // The watermark did not advance, so we skip the no-op WAL commit, leaving the persisted
        // refresh finish timestamp behind the in-memory start timestamp that insertAsSelect() bumped.
        // Since materialized_views reads the start from memory and the finish from the persisted state
        // file, the view would report the "refreshing" status forever. Restore the start timestamp.
        viewState.setLastRefreshStartTimestampUs(prevRefreshStartTimestamp);
        return false;
    }

    private void refreshSuccessNoRows(
            MatViewState viewState,
            @Nullable WalWriter walWriter,
            long refreshFinishedTimestamp,
            long refreshTriggeredTimestamp,
            long baseTableTxn,
            long periodHi
    ) {
        if (walWriter != null) {
            fencedResetMatViewState(
                    walWriter,
                    baseTableTxn,
                    refreshFinishedTimestamp,
                    false,
                    null,
                    periodHi,
                    null,
                    -1,
                    viewState.getBaseTableId(),
                    viewState.getBacklogLostReason(),
                    false
            );
        }
        viewState.refreshSuccessNoRows(
                refreshFinishedTimestamp,
                refreshTriggeredTimestamp,
                baseTableTxn,
                periodHi
        );
    }

    // A release that fails on queue growth (OutOfMemoryError) has already recorded a retry for the wake it
    // could not deliver, so this caller logs the failure and carries on. The dependent-view loop releases
    // each view it locked inside the loop, and a throw there would skip the remaining views and
    // notifyBaseRefreshed, which leaves the base table marked as notified so that its later commits enqueue
    // nothing. Any other throwable is a defect, so this caller lets it propagate despite that cost.
    // A FULL refresh that parked its owner until the view's own WAL applies, or until a pending definition is applied or
    // skipped, suppressed the owner's wake on its unlock. The WAL apply job redelivers the owner once it has applied
    // the view's WAL, or applied or skipped the definition event, but a redelivery that it published while this FULL
    // still held the latch may have found the latch held and left the owner to the holder's wake, which the
    // suppression dropped. So the FULL checks again after the unlock what it parked on, and redelivers the owner itself
    // when that no longer holds.
    private void redeliverParkedFullRefresh(
            TableToken viewToken,
            MatViewState viewState,
            Object fullRefreshOwner,
            boolean isParkedOnDefinition
    ) {
        final boolean isStillParked = isParkedOnDefinition ? viewState.isDefinitionPending() : hasUnappliedViewWal(viewToken);
        if (isStillParked || !viewState.isPendingFullRefreshOwner(fullRefreshOwner)) {
            return;
        }
        LOG.info().$("materialized view WAL is applied, redelivering parked full refresh [view=").$(viewToken).I$();
        try {
            stateStore.enqueueFullRefresh(viewToken, fullRefreshOwner);
        } catch (Throwable th) {
            engine.getMatViewStateStore().requestPendingFullRefreshReenqueue(viewState);
            LOG.error().$("could not redeliver parked full refresh, the retry scan delivers it [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
        }
    }

    private void releaseLockLoggingFailure(TableToken viewToken, MatViewState viewState, boolean shouldIncrementRefreshSeq) {
        try {
            finalizeAndUnlock(viewToken, viewState, shouldIncrementRefreshSeq);
        } catch (OutOfMemoryError e) {
            LOG.error().$("could not deliver deferred materialized view work after releasing the view lock, the retry scan delivers it [view=")
                    .$(viewToken)
                    .$(", ex=").$(e)
                    .I$();
        }
    }

    // FULL rebuilds the view from the table now under the base table's name, so the state event it writes after its
    // truncate carries that table's id, and the view's refresh position belongs to it from then on.
    private void resetInvalidState(MatViewState viewState, WalWriter walWriter, TableToken baseTableToken) {
        final boolean invalid = viewState.isInvalid();
        final String invalidationReason = viewState.getInvalidationReason();
        if (!invalid) {
            viewState.markAsValid();
        }
        viewState.setBaseTableId(baseTableToken.getTableId());
        // FULL rebuilds the view, so it has no backlog to keep.
        viewState.clearBacklogLost();
        viewState.setLastRefreshBaseTableTxn(-1);
        viewState.setRefreshIntervalsBaseTxn(-1);
        viewState.clearRefreshIntervals();
        viewState.setLastRefreshTimestampUs(Numbers.LONG_NULL);
        viewState.setLastPeriodHi(Numbers.LONG_NULL);
        fencedResetMatViewState(
                walWriter,
                viewState.getLastRefreshBaseTxn(),
                viewState.getLastRefreshFinishTimestampUs(),
                invalid,
                invalidationReason,
                viewState.getLastPeriodHi(),
                null,
                -1,
                viewState.getBaseTableId(),
                viewState.getBacklogLostReason(),
                false
        );
    }

    // Re-throws a read-only authorization refusal so the surrounding outer catch routes it through
    // handleErrorRetryRefresh (re-enqueue the same operation, never invalidate). A demote can flip the
    // read-only flag after the refresh acquired its WalWriter but before it commits, so the role-switch
    // commit fence refuses the mint from inside the refresh pump -- caught here by an inner catch rather
    // than by the outer getWalWriter acquire path. Treating that refusal as a refresh failure (invalidate)
    // leaves the view sticky-invalid while its on-disk state stays valid, which monitoring cannot see; the
    // correct reaction is retry-later, identical to the acquire-path refusal. A materialized view is derived
    // state, so the new primary recomputes it forward. Scoped to read-only authorization errors only: any
    // other failure falls through to the caller's refreshFailState (still invalidates). The refresh job runs
    // under the internal all-access context, so an authorization error here can only be the read-only gate.
    private static void rethrowReadOnlyRefusal(Throwable th) {
        if (th instanceof CairoException ce && ce.isAuthorizationError()) {
            throw ce;
        }
    }

    private void runAllRowsRunningRefreshFloorPublishedSeamForTesting() {
        final Runnable seam = onAllRowsRunningRefreshFloorPublishedForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runBaseReaderSnapshotSeamForTesting() {
        final Runnable seam = onBaseReaderSnapshotForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runBatchCommittedSeamForTesting() {
        final Runnable seam = onBatchCommittedForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runBeforeCompileSeamForTesting() {
        final Runnable seam = onBeforeCompileForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runBeforeRefreshLockSeamForTesting() {
        final Runnable seam = onBeforeRefreshLockForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runBeforeRunningRefreshFloorPublishSeamForTesting() {
        final Runnable seam = onBeforeRunningRefreshFloorPublishForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runCastErrorReplaySeamForTesting() {
        final Runnable seam = onCastErrorReplayForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runFullRefreshDefinitionReadSeamForTesting() {
        final Runnable seam = onFullRefreshDefinitionReadForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runFullRefreshTerminalFailureSeamForTesting() {
        final Runnable seam = onFullRefreshTerminalFailureForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    // Runs the onHoldingLockForTesting seam, if armed. Callers invoke it while holding the view
    // lock, inside the try whose finally unlocks, so even a throwing seam cannot leak the latch.
    private void runHoldingLockSeamForTesting() {
        final Runnable seam = onHoldingLockForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runInvalidationPublishedSeamForTesting() {
        final Runnable seam = onInvalidationPublishedForTesting;
        if (seam != null) {
            onInvalidationPublishedForTesting = null;
            seam.run();
        }
    }

    private void runLowestBucketRunningRefreshFloorPublishedSeamForTesting() {
        final Runnable seam = onLowestBucketRunningRefreshFloorPublishedForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runRefreshTaskDequeuedSeamForTesting() {
        final Runnable seam = onRefreshTaskDequeuedForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void runRunningRefreshFloorPublishedSeamForTesting() {
        final Runnable seam = onRunningRefreshFloorPublishedForTesting;
        if (seam != null) {
            seam.run();
        }
    }

    private void setInvalidState(MatViewState viewState, WalWriter walWriter, CharSequence invalidationReason, long invalidationTimestamp) {
        viewState.markAsInvalid(invalidationReason);
        viewState.setLastRefreshTimestampUs(invalidationTimestamp);
        viewState.setLastRefreshStartTimestampUs(invalidationTimestamp);
        fencedResetMatViewState(
                walWriter,
                viewState.getLastRefreshBaseTxn(),
                viewState.getLastRefreshFinishTimestampUs(),
                true,
                invalidationReason,
                viewState.getLastPeriodHi(),
                viewState.getRefreshIntervals(),
                viewState.getRefreshIntervalsBaseTxn(),
                viewState.getBaseTableId(),
                viewState.getBacklogLostReason(),
                viewState.hasTruncateKeptIntervals()
        );
    }

    private @NotNull MatViewDefinition syncViewDefinition(TableToken viewToken, MatViewState viewState) {
        return engine.syncMatViewDefinition(viewToken, viewState, stateStore);
    }

    private void updateRefreshIntervals(@NotNull MatViewRefreshTask refreshTask) {
        assert refreshTask.matViewToken != null;

        final TableToken viewToken = refreshTask.matViewToken;
        final MatViewState viewState = stateStore.getViewState(viewToken);
        if (viewState != null && viewState.isInvalid() && !viewState.isDropped()) {
            updateBacklog(refreshTask, viewToken, viewState);
            return;
        }
        if (viewState != null && !viewState.hasPendingInvalidationReason() && !viewState.isInvalid() && !viewState.isDropped()) {
            if (isViewWriteSuspended(viewToken)) {
                // The view is hard-suspended and writes are denied. Skip the cached-interval update (which
                // persists via a WAL state mint) rather than fail into invalidation; the intervals refresh
                // on the next base-table commit after RESUME WAL.
                LOG.debug().$("skipping refresh intervals update, materialized view is suspended [view=").$(viewToken).I$();
                return;
            }
            runBeforeRefreshLockSeamForTesting();
            if (!viewState.tryLock()) {
                // The task goes back on the queue as a deferral. The deferral ends this dispatch pass, so
                // the worker does not take the task straight back while the lock holder works.
                LOG.debug().$("skipping refresh intervals update, locked by a refresh run [view=").$(viewToken).I$();
                deferRefreshSameKind(viewToken, refreshTask);
                return;
            }
            if (!isStillRefreshable(viewState, false)) {
                finalizeAndUnlock(viewToken, viewState, false);
                return;
            }

            final MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
            try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                runHoldingLockSeamForTesting();

                final TableToken baseTableToken = verifyBaseTableToken(viewDefinition, viewState, walWriter);
                if (baseTableToken == null) {
                    return;
                }
                if (!checkBaseTableIdentity(viewDefinition, viewState, walWriter, baseTableToken, false)) {
                    return;
                }

                final SeqTxnTracker baseSeqTracker = engine.getTableSequencerAPI().getTxnTracker(baseTableToken);
                final long lastTxn = baseSeqTracker.getWriterTxn();
                updateRefreshIntervals0(lastTxn, baseTableToken, viewDefinition, viewState, walWriter, true);
            } catch (Throwable th) {
                if (isTableSuspendedError(th)) {
                    // The view was suspended between the isViewWriteSuspended gate and the getWalWriter
                    // acquire. Skip without invalidating; resume re-triggers the interval update.
                    LOG.info().$("skipping refresh intervals update, materialized view is suspended [view=").$(viewToken).I$();
                    return;
                }
                if (handleErrorRetryRefresh(th, viewToken, stateStore, refreshTask)) {
                    // A read-only refusal (a demote racing this interval update; the writer acquire or
                    // the interval-state commit fence refuses) or an in-progress base-table rename is a
                    // transient condition, not a refresh failure. handleErrorRetryRefresh re-enqueues
                    // the task when still writable and returns true. Mirror the incremental path: do NOT
                    // invalidate. Without this the refusal routes to refreshFailState below, freezing the
                    // view invalid-in-memory / valid-on-disk.
                    return;
                }
                // If we're here, we couldn't obtain the WAL writer or commit the interval state for a
                // non-transient reason. Update the in-memory state and call it a day.
                LOG.error()
                        .$("could not update refresh intervals, unexpected error [view=").$(viewToken)
                        .$(", ex=").$(th)
                        .I$();
                refreshFailState(viewDefinition, viewState, null, th);
            } finally {
                finalizeAndUnlock(viewToken, viewState, false);
            }
        }
    }

    /**
     * Brings the backlog of an invalid view up to its base table's applied transaction, see {@link MatViewBacklog}.
     * The {@code UPDATE_REFRESH_INTERVALS} timer enqueues the task once a base table commit has moved the view's
     * refresh intervals sequence. A failure loses the backlog instead of invalidating the view again, so the view
     * keeps its invalidation reason, and it never clears the cache, which would make the view's next refresh
     * recompute the base table's whole min..max range.
     */
    private void updateBacklog(MatViewRefreshTask refreshTask, TableToken viewToken, MatViewState viewState) {
        if (!viewState.hasTrackedBacklog()) {
            return;
        }
        if (MatViewBacklog.isViewWalSuspended(engine, viewToken)) {
            // A suspended view cannot persist its cache, and WalPurgeJob releases its floor meanwhile. After RESUME WAL
            // the next cache update finds the base table's WAL from the cache position in place and goes on, or finds
            // it purged and loses the backlog.
            LOG.debug().$("skipping materialized view backlog update, view WAL is suspended [view=").$(viewToken).I$();
            return;
        }
        runBeforeRefreshLockSeamForTesting();
        if (!viewState.tryLock()) {
            // The task goes back on the queue as a deferral, see updateRefreshIntervals().
            LOG.debug().$("skipping materialized view backlog update, locked by another holder [view=").$(viewToken).I$();
            deferRefreshSameKind(viewToken, refreshTask);
            return;
        }
        if (viewState.isDropped() || !viewState.isInvalid() || !viewState.hasTrackedBacklog()) {
            // RESUME, FULL or a lost backlog got there first.
            finalizeAndUnlock(viewToken, viewState, false);
            return;
        }

        final MatViewDefinition viewDefinition = syncViewDefinition(viewToken, viewState);
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            try {
                runHoldingLockSeamForTesting();
                // The table under the base table's name now; the backlog update checks that it is the view's base.
                final TableToken baseTableToken = engine.getTableTokenIfExists(viewDefinition.getBaseTableName());
                long scanToTxn = -1;
                long appliedTxn = -1;
                if (baseTableToken != null && !MatViewBacklog.isUnusableBase(baseTableToken)) {
                    // The tracker's writer txn may trail the transaction a reader sees, so it bounds the scan, and the
                    // sequencer's last transaction bounds the cache position: a view refreshed from a reader is never
                    // ahead of that.
                    scanToTxn = engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getWriterTxn();
                    appliedTxn = engine.getTableSequencerAPI().lastTxn(baseTableToken);
                }
                MatViewBacklog.update(engine, txnRangeLoader, intervals, viewState, walWriter, baseTableToken, scanToTxn, appliedTxn, true, true);
            } catch (Throwable th) {
                if (isTableSuspendedError(th)) {
                    throw th;
                }
                // A read-only refusal is a role switch, not a failure: the outer catch re-schedules the task.
                rethrowReadOnlyRefusal(th);
                LOG.error().$("could not update materialized view backlog [view=").$(viewToken)
                        .$(", ex=").$(th)
                        .I$();
                MatViewBacklog.markLost(engine, walWriter, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
            }
        } catch (Throwable th) {
            if (isTableSuspendedError(th)) {
                // The view was suspended between the gate above and the getWalWriter acquire.
                LOG.info().$("skipping materialized view backlog update, view WAL is suspended [view=").$(viewToken).I$();
                return;
            }
            if (handleErrorRetryRefresh(th, viewToken, stateStore, refreshTask)) {
                // A read-only refusal or a view rename in progress: the task is re-scheduled.
                return;
            }
            // The view's WAL writer could not be acquired.
            LOG.error().$("could not update materialized view backlog, unexpected error [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
            MatViewBacklog.markLost(engine, null, viewState, MatViewBacklog.LOST_UPDATE_FAILED);
        } finally {
            finalizeAndUnlock(viewToken, viewState, false);
        }
    }

    // Brings the view's cached refresh intervals up to the base table transaction lastBaseTxn and, when isPersisted,
    // persists them with a view state event. A caller that persists the view's state right after passes false, and
    // handles the failure of its own write. Returns the cache, or null when the view has no cache position to scan
    // from or the base table's WAL transactions cannot be read, which clears the cache: a refresh then recomputes the
    // base table's whole range.
    private LongList updateRefreshIntervals0(
            long lastBaseTxn,
            @NotNull TableToken baseTableToken,
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            boolean isPersisted
    ) {
        assert viewState.isLocked();

        final TableToken viewToken = viewDefinition.getMatViewToken();
        final long lastRefreshTxn = Math.max(viewState.getLastRefreshBaseTxn(), viewState.getRefreshIntervalsBaseTxn());

        if (lastRefreshTxn > -1) {
            // lastBaseTxn may originate from a SeqTxnTracker in which case it may be behind
            // the readable base txn and the last refresh txn. If so or if the txn hasn't changed
            // since the last refresh, we don't need to update the intervals.
            if (lastRefreshTxn >= lastBaseTxn) {
                return viewState.getRefreshIntervals();
            }

            try {
                intervals.clear();
                txnRangeLoader.load(engine, Path.PATH.get(), baseTableToken, intervals, lastRefreshTxn, lastBaseTxn);
                if (txnRangeLoader.hasTruncate()) {
                    // The TRUNCATE cut. The scan met a base TRUNCATE and kept pre-truncate intervals only where
                    // they overlap logical partitions the truncate kept (none for a regular table or a view with
                    // no read-only partition). Apply the same cut to the cached intervals, which all predate the
                    // truncate: recomputing removed ranges against a base that no longer holds their rows would
                    // delete the view's rows there.
                    LOG.info().$("base table was truncated, trimming refresh intervals queued before the truncate [view=").$(viewToken)
                            .$(", baseTable=").$(baseTableToken)
                            .$(", fromTxn=").$(lastRefreshTxn)
                            .$(", toTxn=").$(lastBaseTxn)
                            .I$();
                    txnRangeLoader.unionCachedIntervals(intervals, viewState.getRefreshIntervals());
                    MatViewBacklog.capIntervals(
                            configuration,
                            intervals,
                            txnRangeLoader.hasTruncateKeptChanges() ? txnRangeLoader.getTruncateBarriers() : null
                    );
                    viewState.setRefreshIntervals(intervals);
                    viewState.setHasTruncateKeptIntervals(txnRangeLoader.hasTruncateKeptChanges());
                } else if (intervals.size() > 0) {
                    mergeIntoCachedIntervals(baseTableToken, viewState, intervals);
                }
                viewState.setRefreshIntervalsBaseTxn(lastBaseTxn);
                if (isPersisted) {
                    persistRefreshIntervals(walWriter, viewState, false);
                }
                return viewState.getRefreshIntervals();
            } catch (CairoException ex) {
                if (ex.isAuthorizationError()) {
                    // A read-only refusal from the commit fence of the interval-state mint above is a
                    // transient role condition, not a missing-WAL read failure. Re-throw so the refresh's
                    // outer read-only handler defers (retry-later) rather than clearing the cached intervals
                    // and forcing a full refresh.
                    throw ex;
                }
                if (configuration.isMatViewRefreshMissingWalFilesFatal()) {
                    LOG.critical().$("could not read WAL transactions, falling back to full refresh [view=").$(viewToken)
                            .$(", ex=").$safe(ex.getFlyweightMessage())
                            .$(", errno=").$(ex.getErrno())
                            .I$();
                    throw ex;
                }
                LOG.error().$("could not read WAL transactions, falling back to full refresh [view=").$(viewToken)
                        .$(", ex=").$safe(ex.getFlyweightMessage())
                        .$(", errno=").$(ex.getErrno())
                        .I$();
                viewState.clearRefreshIntervals();
                viewState.setRefreshIntervalsBaseTxn(-1);
            }
        }

        return null;
    }

    /**
     * The base identity check of every refresh except FULL, and of the tasks that update a view's cached refresh
     * intervals, under the view latch once the caller resolved the base table. A view's refresh position and cached
     * intervals are transaction numbers of one table. When the view's state knows that table's id and the table now
     * under the base table's name has another one, because the base was dropped and re-created, renamed while a new
     * table took its name, or rebased, the check invalidates the view with {@link #BASE_TABLE_CHANGED_REASON} and
     * returns false, so the caller writes nothing.
     * <p>
     * When the id is unknown, as in the state of a new view before its first refresh or of a view last written by a
     * previous version, an incremental refresh ({@code isSettingUnknownId}) sets it and persists it at once, with a
     * view state event that carries the rest of the view state unchanged, before it reads the base table or compiles
     * the view's SQL. A failed write throws, and the refresh fails before it writes any data. The other callers leave
     * an unknown id as it is.
     */
    private boolean checkBaseTableIdentity(
            @NotNull MatViewDefinition viewDefinition,
            @NotNull MatViewState viewState,
            @NotNull WalWriter walWriter,
            @NotNull TableToken baseTableToken,
            boolean isSettingUnknownId
    ) {
        assert viewState.isLocked();
        final int baseTableId = viewState.getBaseTableId();
        if (baseTableId == MatViewState.BASE_TABLE_ID_UNKNOWN) {
            if (isSettingUnknownId) {
                fencedResetMatViewState(
                        walWriter,
                        viewState.getLastRefreshBaseTxn(),
                        viewState.getLastRefreshFinishTimestampUs(),
                        false,
                        null,
                        viewState.getLastPeriodHi(),
                        viewState.getRefreshIntervals(),
                        viewState.getRefreshIntervalsBaseTxn(),
                        baseTableToken.getTableId(),
                        viewState.getBacklogLostReason(),
                        viewState.hasTruncateKeptIntervals()
                );
                viewState.setBaseTableId(baseTableToken.getTableId());
                LOG.info().$("persisted base table id of materialized view [view=").$(viewDefinition.getMatViewToken())
                        .$(", baseTable=").$(baseTableToken)
                        .$(", baseTableId=").$(baseTableToken.getTableId())
                        .I$();
            }
            return true;
        }
        if (baseTableId != baseTableToken.getTableId()) {
            LOG.error().$("base table of materialized view was replaced, invalidating the view [view=").$(viewDefinition.getMatViewToken())
                    .$(", baseTable=").$(baseTableToken)
                    .$(", baseTableId=").$(baseTableToken.getTableId())
                    .$(", viewBaseTableId=").$(baseTableId)
                    .I$();
            // The refresh position and the cached intervals belong to the replaced table, so the backlog the view
            // starts as it goes invalid is lost from the start.
            viewState.markBacklogLost(MatViewBacklog.LOST_BASE_TABLE_REPLACED);
            refreshFailState(viewDefinition, viewState, walWriter, BASE_TABLE_CHANGED_REASON);
            return false;
        }
        return true;
    }

    private @Nullable TableToken verifyBaseTableToken(@NotNull MatViewDefinition viewDefinition, @NotNull MatViewState viewState, @NotNull WalWriter walWriter) {
        final String baseTableName = viewDefinition.getBaseTableName();
        final TableToken baseTableToken;
        try {
            baseTableToken = engine.verifyTableName(baseTableName);
        } catch (CairoException e) {
            LOG.error()
                    .$("could not verify base table [view=").$(viewDefinition.getMatViewToken())
                    .$(", baseTableName=").$(baseTableName)
                    .$(", errno=").$(e.getErrno())
                    .$(", errorMsg=").$safe(e.getFlyweightMessage())
                    .I$();
            refreshFailState(viewDefinition, viewState, walWriter, e);
            return null;
        }
        return baseTableToken;
    }

    /**
     * Returns the inclusive high boundary of the complete periods of a period view at {@code now}, in the base table's
     * timestamp units: the end of the last period that its delay has passed, minus one. The caller holds the view
     * latch, which guards the view definition's period sampler.
     */
    static long getCompletePeriodHi(@NotNull MatViewDefinition viewDefinition, long now) throws SqlException {
        TimestampSampler periodSampler = viewDefinition.getPeriodSampler();
        if (periodSampler == null) {
            periodSampler = createPeriodSampler(viewDefinition);
            viewDefinition.setPeriodSampler(periodSampler);
        }
        return getCompletePeriodHi(viewDefinition, periodSampler, now);
    }

    /**
     * Builds a sampler of the period grid of a period view, in microseconds, for
     * {@link #getCompletePeriodHi(MatViewDefinition, TimestampSampler, long)}. The statement that set the period
     * built the same sampler, so it fails only on a definition that no statement wrote.
     */
    static TimestampSampler createPeriodSampler(@NotNull MatViewDefinition viewDefinition) throws SqlException {
        return TimestampSamplerFactory.getInstance(
                MicrosTimestampDriver.INSTANCE,
                viewDefinition.getPeriodLength(),
                viewDefinition.getPeriodLengthUnit(),
                -1
        );
    }

    /**
     * Same as {@link #getCompletePeriodHi(MatViewDefinition, long)}, on a period sampler that the caller owns, built
     * with {@link #createPeriodSampler(MatViewDefinition)} for the definition's period LENGTH, so that a thread
     * that does not hold the view latch, such as the backfill check, can find the period ends.
     */
    static long getCompletePeriodHi(@NotNull MatViewDefinition viewDefinition, @NotNull TimestampSampler periodSampler, long now) {
        final TimestampDriver driver = viewDefinition.getBaseTableTimestampDriver();
        periodSampler.setStart(viewDefinition.getTimerStartUs());

        // A period is complete once its delay has passed since its end, as the period timer has it, so the
        // last complete period ends where the period that holds now - delay starts. Period hi is exclusive,
        // but maxTs is inclusive, so we align them.
        final long delayUs = MicrosTimestampDriver.INSTANCE.from(viewDefinition.getPeriodDelay(), viewDefinition.getPeriodDelayUnit());
        return driver.fromMicros(
                MatViewPeriods.periodStart(periodSampler, viewDefinition.getTimerTzRulesUs(), driver.toMicros(now) - delayUs)
        ) - 1;
    }

    static void addClusterBarrier(LongList barriers, long timestamp) {
        final int size = barriers.size();
        assert size == 0 || barriers.getQuick(size - 1) <= timestamp;
        if (size == 0 || barriers.getQuick(size - 1) < timestamp) {
            barriers.add(timestamp);
        }
    }

    // Collects sorted exclusive partition boundary timestamps of a parent materialized view that clusterIntervals()
    // and capIntervals() must not merge across: both edges of every logical partition with a read-only part, and the
    // outer edges of every contiguous run of existing logical partitions (which bracket missing/dropped partitions).
    // When a parent view's FULL refresh keeps a sealed partition and rebuilds a coarser writable partition starting
    // after days dropped from the base table, merging the sealed partition's pre-truncate interval with the
    // post-truncate rebuild would pull those dropped days into the child's refresh and delete the child's rows there.
    public static void collectBaseViewClusterBarriers(
            @NotNull TxReader txFile,
            @NotNull LongList cachedIntervals,
            @NotNull LongList barriers
    ) {
        barriers.clear();
        assert cachedIntervals.size() > 0;
        final int partitionCount = txFile.getPartitionCount();
        if (partitionCount == 0) {
            return;
        }
        final long firstLo = cachedIntervals.getQuick(0);
        final long lastHi = cachedIntervals.getQuick(cachedIntervals.size() - 1);
        final long scanStartLo = txFile.getLogicalPartitionTimestamp(firstLo);
        final int lookup = txFile.findAttachedPartitionIndexByLoTimestamp(scanStartLo);
        int i = Math.max(0, lookup < 0 ? -lookup - 2 : lookup);
        long prevLogicalHi = Long.MIN_VALUE;
        while (i < partitionCount) {
            final long partTs = txFile.getPartitionTimestampByIndex(i);
            final long logicalLo = txFile.getLogicalPartitionTimestamp(partTs);
            if (logicalLo > lastHi) {
                break;
            }
            final long logicalHi = txFile.getNextLogicalPartitionTimestamp(logicalLo);
            boolean isReadOnly = false;
            while (i < partitionCount && txFile.getLogicalPartitionTimestamp(txFile.getPartitionTimestampByIndex(i)) == logicalLo) {
                isReadOnly |= txFile.isPartitionReadOnly(i);
                i++;
            }
            if (prevLogicalHi == Long.MIN_VALUE) {
                addClusterBarrier(barriers, logicalLo);
            } else if (prevLogicalHi < logicalLo) {
                addClusterBarrier(barriers, prevLogicalHi);
                addClusterBarrier(barriers, logicalLo);
            }
            if (isReadOnly) {
                addClusterBarrier(barriers, logicalLo);
                addClusterBarrier(barriers, logicalHi);
            }
            prevLogicalHi = logicalHi;
        }
        if (prevLogicalHi != Long.MIN_VALUE) {
            addClusterBarrier(barriers, prevLogicalHi);
        }
    }

    /**
     * Loads the view's applied {@code _txn} from its file into the given reader, which takes how the view is partitioned
     * from the view's {@code _meta} file. For the callers that cannot go on without the flags of the view's partitions
     * when queries hold every pooled reader of the view. The backfill check of {@link MatViewBackfillValidator} refuses
     * the rows on a failure here, and a scan of {@link WalTxnRangeLoader} fails as it does when it cannot read the
     * view's WAL.
     */
    static void loadViewTxn(
            @NotNull CairoConfiguration configuration,
            @NotNull TxReader viewTxReader,
            @NotNull TableToken viewToken
    ) {
        try (TableReaderMetadata viewMetadata = new TableReaderMetadata(configuration, viewToken)) {
            viewMetadata.loadMetadata();
            final Path path = Path.PATH2.get().of(configuration.getDbRoot()).concat(viewToken).concat(TableUtils.TXN_FILE_NAME);
            viewTxReader.ofRO(path.$(), viewMetadata.getTimestampType(), viewMetadata.getPartitionBy());
        }
        TableUtils.safeReadTxn(viewTxReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
    }

    private static class FiberRefreshTask extends FiberTask implements QuietCloseable {
        private final MatViewRefreshJob executor;
        private volatile boolean isAvailable = true;
        private boolean isRefreshDeferred;
        private final MatViewRefreshTask notification = new MatViewRefreshTask();

        private FiberRefreshTask(
                CairoEngine engine,
                int sharedQueryWorkerCount,
                MatViewStateStore stateStore,
                FiberRuntime fiberRuntime
        ) {
            this.executor = new MatViewRefreshJob(engine, sharedQueryWorkerCount, stateStore, fiberRuntime, true);
        }

        @Override
        public void close() {
            executor.close();
        }

        @Override
        protected void onAbandoned() {
            executor.stateStore.reenqueueRefreshTask(notification);
        }

        @Override
        protected void onDone() {
            notification.clear();
            isRefreshDeferred = executor.refreshQueueDeferred;
            isAvailable = true;
        }

        @Override
        protected void onError(Throwable th) {
            LOG.critical().$("materialized view refresh failed on fiber [view=").$(notification.matViewToken)
                    .$(", ex=").$(th)
                    .I$();
            executor.engine.getMetrics().healthMetrics().incrementUnhandledErrors();
        }

        @Override
        protected boolean runStep() {
            switch (notification.operation) {
                case MatViewRefreshTask.INCREMENTAL_REFRESH -> executor.incrementalRefresh(notification);
                case MatViewRefreshTask.RANGE_REFRESH -> executor.rangeRefresh(notification);
                case MatViewRefreshTask.FULL_REFRESH -> executor.fullRefresh(notification);
                default -> throw new IllegalStateException(
                        "unexpected materialized view refresh operation [operation=" + notification.operation + ']'
                );
            }
            return true;
        }

        private boolean consumeRefreshDeferred() {
            final boolean isDeferred = isRefreshDeferred;
            isRefreshDeferred = false;
            return isDeferred;
        }

        private boolean isAvailable() {
            return isAvailable;
        }

        private boolean prepare(MatViewRefreshTask source) {
            if (!isAvailable) {
                return false;
            }
            if (isDone() && !tryReopen()) {
                return false;
            }
            isAvailable = false;
            executor.refreshQueueDeferred = false;
            boolean isPrepared = false;
            try {
                source.copyTo(notification);
                isPrepared = true;
                return true;
            } finally {
                if (!isPrepared) {
                    isAvailable = true;
                }
            }
        }

        private void releaseAfterLaunchFailure() {
            if (isIdle(getIncarnation())) {
                notification.clear();
                isAvailable = true;
            }
        }
    }

    private static class RefreshContext implements Mutable {
        public final LongList stepPerInterval = new LongList();
        public long approxBucketSize;
        public SampleByIntervalIterator intervalIterator;
        public long naturalStep;
        // Snapped REPLACE_RANGE.lo computed by findRefreshIntervals, staged for
        // publish via MatViewState.setLastRefreshFrozenBoundaryFloor only after
        // the REPLACE_RANGE commit actually lands. Publishing it as the committed
        // floor pre-commit would leave the validator clamped to a floor that no
        // REPLACE_RANGE covers if the refresh aborts mid-flight; the running
        // refresh floor carries it only while the refresh holds the latch.
        public long pendingFrozenBoundaryFloor = Numbers.LONG_NULL;
        public int pendingFrozenBoundaryLimitHoursOrMonths;
        public long periodHi = Numbers.LONG_NULL;
        public boolean requestDeferred;
        // Reference to the live refresh intervals list owned by the iterator.
        // Held here so the retry path can recompute stepPerInterval after
        // shrinking naturalStep, without needing to walk the iterator's
        // internals.
        public LongList refreshIntervals;
        public long toBaseTxn = -1;

        @Override
        public void clear() {
            approxBucketSize = 0;
            intervalIterator = null;
            naturalStep = 0;
            pendingFrozenBoundaryFloor = Numbers.LONG_NULL;
            pendingFrozenBoundaryLimitHoursOrMonths = 0;
            periodHi = Numbers.LONG_NULL;
            requestDeferred = false;
            refreshIntervals = null;
            stepPerInterval.clear();
            toBaseTxn = -1;
        }
    }
}
