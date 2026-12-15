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

package io.questdb.cairo.wal;

import io.questdb.Metrics;
import io.questdb.Telemetry;
import io.questdb.TelemetryEvent;
import io.questdb.cairo.AlterTableContextException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DdlListener;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.pool.RecentWriteTracker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.NullMemory;
import io.questdb.cairo.wal.seq.MetadataServiceStub;
import io.questdb.cairo.wal.seq.TableMetadataChange;
import io.questdb.cairo.wal.seq.TableMetadataChangeLog;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.SymbolMapWriterLite;
import io.questdb.griffin.engine.ops.AbstractOperation;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.std.AtomicIntList;
import io.questdb.std.BinarySequence;
import io.questdb.std.BoolList;
import io.questdb.std.Chars;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Utf8StringIntHashMap;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.SingleCharCharSequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.TelemetryWalTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.TableUtils.*;
import static io.questdb.cairo.wal.WalUtils.*;
import static io.questdb.cairo.wal.seq.TableSequencer.FENCE_REJECTED;
import static io.questdb.cairo.wal.seq.TableSequencer.NO_TXN;

public class WalWriter extends WalWriterBase implements TableWriterAPI {
    // A transaction that depends on no particular table structure, see getSequencerTxn()
    private static final long ANY_STRUCTURE_VERSION = -1L;
    private static final long COLUMN_DELETED_NULL_FLAG = Long.MAX_VALUE;
    private static final Log LOG = LogFactory.getLog(WalWriter.class);
    private static final int MEM_TAG = MemoryTag.MMAP_TABLE_WAL_WRITER;
    private static final Runnable NOOP = () -> {
    };
    // Number of empty seed transactions ALTER TABLE ... REBASE WAL commits on the new table. Coupled to
    // the replication uploader's rebase_new path, which skips seqTxn 1 and starts at seqTxn 2: keep this
    // >= 2 so an idle rebased table still has a seqTxn 2 to settle on instead of busy-spinning the
    // uploader. See commitRebaseSeed().
    private static final int REBASE_SEED_TXN_COUNT = 2;

    private final AlterOperation alterOp = new AlterOperation();
    private final ObjList<MemoryMA> columns;
    private final int columnsMadviseMode;
    private final DdlListener ddlListener;
    private final AtomicIntList initialSymbolCounts;
    // Whether to run the advisory writeback drain before the commit's barriers: the operator switch, and not on
    // ZFS, where sync_file_range buys nothing. Resolved once, because neither changes for the writer's lifetime
    // and the file system check allocates and calls statfs, which the commit path must not. It checks the
    // writer's own directory, so a table in a volume is judged by the volume's file system.
    private final boolean isWritebackDrainEnabled;
    private final IntList localSymbolIds;
    private final MetadataValidatorService metaValidatorSvc = new MetadataValidatorService();
    private final MetadataService metaWriterSvc = new MetadataWriterService();
    private final WalWriterMetadata metadata;
    // The per-table SeqTxnTracker, cached once (stable per table).
    private final io.questdb.cairo.wal.seq.SeqTxnTracker seqTxnTracker;
    private final Metrics metrics;
    private final ObjList<Runnable> nullSetters;
    private final RecentWriteTracker recentWriteTracker;
    private final RowImpl row = new RowImpl();
    private final LongList rowValueIsNotNull = new LongList();
    private final BoolList symbolMapNullFlags = new BoolList();
    private final BoolList symbolMapNullFlagsChanged = new BoolList();
    private final ObjList<SymbolMapReader> symbolMapReaders = new ObjList<>();
    private final ObjList<DirectCharSequenceIntHashMap> symbolMaps = new ObjList<>();
    private final Telemetry<TelemetryWalTask> telemetryWal;
    private final TimestampDriver timestampDriver;
    private final int timestampIndex;
    private final ObjList<Utf8StringIntHashMap> utf8SymbolMaps = new ObjList<>();
    private final Uuid uuid = new Uuid();
    private final boolean walTelemetryEnabled;
    private long avgRecordSize;
    private SegmentColumnRollSink columnConversionSink;
    private int columnCount;
    private ColumnVersionReader columnVersionReader;
    private WalColumnarRowAppender columnarAppender;
    private ConversionSymbolMapWriter conversionSymbolMap;
    private ConversionSymbolTable conversionSymbolTable;
    private long currentTxnStartRowNum = -1;
    // The highest seqTxn this writer sequenced under a group window whose batched device flush has not run yet;
    // -1 when nothing is pending. Guarded by the writer monitor, as are the two fields below: the committing
    // thread sets it, and both the committing thread and the background flusher read and clear it.
    private long pendingDurableSeqTxn = -1L;
    // Wall-clock micros of the oldest pending commit. The flush fires once now - pendingSinceMicros >= W.
    private long pendingSinceMicros = -1L;
    // The uncommitted row count the prepared record covers, see prepareCommit().
    private long preparedRowCount;
    // prepareCommit() appended a DATA record for the uncommitted rows and flushed this writer's private files,
    // and nothing has sequenced the record yet. commit() sequences it; rollback() and close abandon it.
    private boolean isCommitPrepared;
    private boolean isCommittingData;
    // A group flush fell due while a prepared commit sequenced; flushDueGroupCommit() runs it.
    private boolean isGroupFlushDue;
    private boolean hasRemoteWritesInTxn;
    private boolean isRemoteColumnarDirty;
    private byte lastDedupMode = WAL_DEDUP_MODE_DEFAULT;
    private long lastMatViewPeriodHi = WAL_DEFAULT_LAST_PERIOD_HI;
    private long lastMatViewRefreshBaseTxn = WAL_DEFAULT_BASE_TABLE_TXN;
    private long lastMatViewRefreshTimestamp = WAL_DEFAULT_LAST_REFRESH_TIMESTAMP;
    private long lastReplaceRangeHiTs = 0;
    private long lastReplaceRangeLowTs = 0;
    private long lastTxnMaxTimestamp = -1;
    private byte lastTxnType = WalTxnType.DATA;
    // The backlog-lost marker that the next view state event carries, see resetMatViewState().
    private CharSequence matViewBacklogLostReason;
    // The base table id that the next view state event carries, see resetMatViewState().
    private int matViewBaseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
    private @Nullable WalPreCommitValidator preCommitValidator;
    // What rollbackToSavepoint() restores: the transaction's bounds and its row count
    // at markSavepoint(). The row count is relative to currentTxnStartRowNum, which a
    // segment roll moves.
    private long savepointMaxTimestamp = -1;
    private long savepointMinTimestamp = Long.MAX_VALUE;
    private boolean savepointOutOfOrder = false;
    private long savepointRows;
    private long segmentRowCount = -1;
    private long totalSegmentsRowCount;
    private long totalSegmentsSize;
    private TxReader txReader;
    private long txnMaxTimestamp = -1;
    private long txnMinTimestamp = Long.MAX_VALUE;
    private boolean txnOutOfOrder = false;

    public WalWriter(
            CairoConfiguration configuration,
            TableToken tableToken,
            TableSequencerAPI tableSequencerAPI,
            DdlListener ddlListener,
            WalDirectoryPolicy walDirectoryPolicy,
            WalLocker walLocker,
            RecentWriteTracker recentWriteTracker,
            Telemetry<TelemetryWalTask> telemetryWal
    ) {
        super(configuration, tableToken, tableSequencerAPI, walDirectoryPolicy, walLocker);

        LOG.info().$("open [table=").$(tableToken).I$();
        this.columnsMadviseMode = configuration.getWalWriterMadviseMode();
        this.ddlListener = ddlListener;
        this.recentWriteTracker = recentWriteTracker;
        this.telemetryWal = telemetryWal;
        this.metrics = configuration.getMetrics();
        this.walTelemetryEnabled = !configuration.getTelemetryConfiguration().getDisableCompletely();

        try {
            lockWal();
            mkWalDir();
            isWritebackDrainEnabled = configuration.isWalCommitWritebackDrainEnabled() && ff.isSyncFileRangeEffective(path);

            metadata = new WalWriterMetadata(ff);
            sequencer.getTableMetadata(tableToken, metadata);
            timestampDriver = ColumnType.getTimestampDriver(metadata.getTimestampType());
            this.tableToken = metadata.getTableToken();
            this.seqTxnTracker = sequencer.getTxnTracker(this.tableToken);

            columnCount = metadata.getColumnCount();
            timestampIndex = metadata.getTimestampIndex();
            columns = new ObjList<>(columnCount * 2);
            nullSetters = new ObjList<>(columnCount);
            initialSymbolCounts = new AtomicIntList(columnCount);
            localSymbolIds = new IntList(columnCount);

            events.of(symbolMaps, initialSymbolCounts, symbolMapNullFlags, symbolMapNullFlagsChanged);

            configureColumns();
            openNewSegment();
            configureSymbolTable();
        } catch (Throwable e) {
            CairoError fatal = null;
            if (sequencer.isDataSyncFailureFatal(e)) {
                distressed = true;
                dropPendingDurable();
                // Poison now, throw after doClose(): fail-stop must not strand the WAL lock, fds and memory.
                fatal = sequencer.poisonOnDataSyncFailure(e);
            }
            doClose(false);
            if (fatal != null) {
                throw fatal;
            }
            throw e;
        }
    }

    @Override
    public void addColumn(@NotNull CharSequence columnName, int columnType, SecurityContext securityContext) {
        addColumn(
                columnName,
                columnType,
                configuration.getDefaultSymbolCapacity(),
                configuration.getDefaultSymbolCacheFlag(),
                IndexType.NONE,
                configuration.getIndexValueBlockSize(),
                false,
                securityContext
        );
    }

    @Override
    public void addColumn(
            CharSequence columnName,
            int columnType,
            int symbolCapacity,
            boolean symbolCacheFlag,
            byte indexType,
            int indexValueBlockCapacity,
            boolean isDedupKey,
            SecurityContext securityContext
    ) {
        throwIfCommitPrepared("add a column");
        alterOp.clear();
        alterOp.ofAddColumn(
                getMetadata().getTableId(),
                tableToken,
                0,
                columnName,
                0,
                columnType,
                symbolCapacity,
                symbolCacheFlag,
                indexType,
                indexValueBlockCapacity,
                isDedupKey
        );
        alterOp.withSecurityContext(securityContext);
        apply(alterOp, true);
    }

    public long appendCustomEvent(byte txnType, WalEventPayloadWriter payload) {
        throwIfCommitPrepared("append a custom event");
        if (!WalTxnType.isDownstreamType(txnType)) {
            throw new IllegalArgumentException(
                    "custom event types must be in reserved range 64..127, got: " + txnType
            );
        }
        try {
            // A custom event is an ordering barrier. Publish any rows appended before it as a
            // DATA transaction first; otherwise the custom event would receive the earlier
            // seqTxn and a later commit would make those rows overtake their call-site order.
            commit();
            lastSegmentTxn = events.appendCustomEvent(txnType, payload);
            // Same adaptive protocol as a DATA commit: make this txn's private event files durable
            // before the shared sequencer records it, then join the pending batch (W>0) so the
            // sequencer's pin is released by this writer's flush, or publish the durable txn (W=0).
            final int syncedMode = syncAdaptiveEventsBeforeSequencing();
            final long seqTxn = getSequencerTxn();
            if (syncedMode == CommitMode.ADAPTIVE) {
                if (isDeviceFlushDeferred()) {
                    recordPendingDurable(seqTxn);
                } else {
                    checkDistressed();
                    seqTxnTracker.setLocalDurableSeqTxn(seqTxn);
                }
            }
            return seqTxn;
        } catch (Throwable th) {
            distressed = true;
            if (sequencer.isDataSyncFailureFatal(th)) {
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            throw th;
        }
    }

    @Override
    public long apply(AlterOperation alterOp, boolean contextAllowsAnyStructureChanges) throws AlterTableContextException {
        throwIfCommitPrepared("apply ALTER");
        alterOp.authorize();
        // A compiled operation that runs again, such as a pg-wire prepared statement, asks for a fresh compile
        // when the view state its compile-time checks read has changed since.
        alterOp.verifyCompiledState(getColumnStructureVersion());
        if (alterOp.getCommand() == AlterOperation.ADD_INDEX || alterOp.isIndexedColumnAdded()) {
            validateIndexCreation(alterOp);
        }
        // Flush the pending batch first. A structural change's endMetadataChangeEntry() syncs the sequencer log
        // with MS_SYNC, which would put this record on the device ahead of earlier data commits whose files are
        // still only in the page cache.
        flushPendingDurable();

        if (alterOp.isStructural()) {
            return applyStructural(alterOp);
        }
        if (alterOp.getCommand() == AlterOperation.EXTENSION) {
            if (alterOp.getTableId() != metadata.getTableId()) {
                throw TableReferenceOutOfDateException.of(tableToken, metadata.getTableId(), alterOp.getTableId(), getColumnStructureVersion(), alterOp.getTableVersion());
            }
            return alterOp.appendExtensionEvent(this);
        }
        final MatViewState refreshLimitViewState = alterOp.getRefreshLimitViewState();
        if (refreshLimitViewState == null) {
            return applyNonStructural(alterOp, false);
        }
        // The limit takes effect only when the view's WAL applies the ALTER, and until then a refusal of backfill for
        // want of a limit can pass a later write. The view's state counts the statement before the ALTER can be
        // sequenced and records its seqTxn before the statement returns, see MatViewState.isBackfillOpening().
        refreshLimitViewState.beginRefreshLimitSequencing();
        long seqTxn = -1;
        try {
            seqTxn = applyNonStructural(alterOp, false);
            return seqTxn;
        } finally {
            refreshLimitViewState.endRefreshLimitSequencing(seqTxn);
        }
    }

    // Returns table transaction number
    @Override
    public long apply(UpdateOperation operation) {
        throwIfCommitPrepared("apply UPDATE");
        operation.authorize();
        if (inTransaction()) {
            throw CairoException.critical(0).put("cannot update table with uncommitted inserts [table=")
                    .put(tableToken.getTableName()).put(']');
        }
        // Flush the pending batch before sequencing this update, as in apply(AlterOperation).
        flushPendingDurable();

        // it is guaranteed that there is no join in UPDATE statement
        // because SqlCompiler rejects the UPDATE if it contains join
        return applyNonStructural(operation, true);

        // when join is allowed in UPDATE we have 2 options
        // 1. we could write the updated partitions into WAL.
        //   since we cannot really rely on row ids we should probably create
        //   a PARTITION_REWRITE event and use it here to replace the updated
        //   partitions entirely with new ones.
        // 2. we could still pass the SQL statement if we made sure that all
        //   tables involved in the join are guaranteed to be on the same
        //   version (exact same txn number) on each node when the update
        //   statement is run.
        //   so we would need to read current txn number for each table and
        //   put it into the SQL event as a requirement for running the SQL.
        //   when the WAL event is processed we would need to query the exact
        //   versions of each table involved in the join when running the SQL.
    }

    @Override
    public void close() {
        if (isOpen()) {
            try {
                cleanupBeforeClose();
            } finally {
                doClose(walDirectoryPolicy.truncateFilesOnClose());
            }
        }
    }

    @Override
    public void commit() {
        if (isCommitPrepared) {
            commitPrepared();
            return;
        }
        // plain old commit
        commit0(
                WalTxnType.DATA,
                WAL_DEFAULT_BASE_TABLE_TXN,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                0,
                0,
                WAL_DEDUP_MODE_DEFAULT
        );
    }

    /**
     * Commit the materialized view to update the last refresh timestamp.
     * Called as the last transaction of a materialized view refresh.
     *
     * @param lastRefreshBaseTxn    the base table seqTxn the mat view is refreshed at
     * @param lastRefreshTimestamp  the wall clock timestamp when the refresh is done
     * @param lastPeriodHi          the period high boundary timestamp the mat view is refreshed at
     * @param lastReplaceRangeLowTs the low timestamp of the range to be replaced, inclusive
     * @param lastReplaceRangeHiTs  the high timestamp of the range to be replaced, exclusive
     */
    public void commitMatView(long lastRefreshBaseTxn, long lastRefreshTimestamp, long lastPeriodHi, long lastReplaceRangeLowTs, long lastReplaceRangeHiTs) {
        throwIfCommitPrepared("commit a materialized view");
        assert lastReplaceRangeLowTs < lastReplaceRangeHiTs;
        assert txnMinTimestamp >= lastReplaceRangeLowTs;
        assert txnMaxTimestamp <= lastReplaceRangeHiTs;
        commit0(
                WalTxnType.MAT_VIEW_DATA,
                lastRefreshBaseTxn,
                lastRefreshTimestamp,
                lastPeriodHi,
                lastReplaceRangeLowTs,
                lastReplaceRangeHiTs,
                WAL_DEDUP_MODE_REPLACE_RANGE
        );
    }

    /**
     * Commits the live view's WAL block with the highest base sequencer txn whose
     * rows the block reflects. {@code ApplyWal2TableJob} uses this value to advance
     * {@code lvConsumedSeqTxn} only when the block has been applied to the live view's
     * own table, satisfying the "applied to the LV's own on-disk tier" rule for
     * base-WAL retention.
     * <p>
     * For a view whose table carries dedup keys the caller commits
     * {@link #commitLiveViewWithoutDedup(long)} instead.
     */
    public void commitLiveView(long maxBaseSeqTxnInBlock) {
        throwIfCommitPrepared("commit a live view");
        commit0(
                WalTxnType.LIVE_VIEW_DATA,
                maxBaseSeqTxnInBlock,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                0,
                0,
                WAL_DEDUP_MODE_DEFAULT
        );
    }

    /**
     * {@link #commitLiveView(long)} for a view whose own table carries dedup keys. It stamps
     * {@code WAL_DEDUP_MODE_NO_DEDUP} so the apply keeps rows sharing a {@code (timestamp, key)}
     * pair, which a view may legitimately emit. The caller knows which tables carry the keys: they
     * live in the table's {@code _meta}, which the sequencer metadata this writer reads does not
     * carry.
     */
    public void commitLiveViewWithoutDedup(long maxBaseSeqTxnInBlock) {
        commit0(
                WalTxnType.LIVE_VIEW_DATA,
                maxBaseSeqTxnInBlock,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                0,
                0,
                WAL_DEDUP_MODE_NO_DEDUP
        );
    }

    /**
     * Commits a live view's WAL block that upserts its rows onto the view's applied output on
     * the view table's dedup keys - the designated timestamp and the projected partition key.
     * It is a repair's sparse alternative to
     * {@link #commitLiveViewWithReplaceRange(long, long, long)} and cannot remove a stored row.
     * The caller must ensure that the view's output is insert-only over the range, that no two
     * rows of the block share a dedup-key pair ({@code LiveViewCheckpointOutputUniqueness}), and
     * that the view's table carries the dedup keys, which this writer cannot check.
     *
     * @param maxBaseSeqTxnInBlock highest base sequencer txn whose rows this block
     *                             reflects; same rule as {@link #commitLiveView(long)}
     */
    public void commitLiveViewWithUpsert(long maxBaseSeqTxnInBlock) {
        commit0(
                WalTxnType.LIVE_VIEW_DATA,
                maxBaseSeqTxnInBlock,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                0,
                0,
                WAL_DEDUP_MODE_UPSERT_NEW
        );
    }

    /**
     * Commits a live view's WAL block that replaces the live view's previously
     * applied output rows in the {@code [lowTs, hiTs)} timestamp range with the
     * rows just emitted into this transaction. Used by the refresh worker's
     * O3-replay path: after restoring window state (head-hit) or resetting it
     * (head-miss), the worker re-feeds base rows in ts order and emits replay
     * output as a single REPLACE_RANGE commit, so {@code TableWriter}'s apply
     * step rewrites the affected partitions transactionally.
     *
     * @param maxBaseSeqTxnInBlock highest base sequencer txn whose rows this
     *                             block reflects; advances {@code lvConsumedSeqTxn}
     *                             only after the block is applied (same rule as
     *                             {@link #commitLiveView(long)}).
     * @param lowTs                inclusive low boundary of the replaced range
     * @param hiTs                 exclusive high boundary of the replaced range;
     *                             must be strictly greater than {@code lowTs} and
     *                             cover every {@code (ts, ...)} row written in
     *                             the current transaction.
     */
    public void commitLiveViewWithReplaceRange(long maxBaseSeqTxnInBlock, long lowTs, long hiTs) {
        throwIfCommitPrepared("commit a live view");
        assert lowTs < hiTs;
        assert txnMinTimestamp >= lowTs;
        assert txnMaxTimestamp <= hiTs;
        commit0(
                WalTxnType.LIVE_VIEW_DATA,
                maxBaseSeqTxnInBlock,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                lowTs,
                hiTs,
                WAL_DEDUP_MODE_REPLACE_RANGE
        );
    }

    public void commitWithParams(long replaceRangeLowTs, long replaceRangeHiTs, byte dedupMode) {
        throwIfCommitPrepared("commit with parameters");
        commit0(
                WalTxnType.DATA,
                WAL_DEFAULT_BASE_TABLE_TXN,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                replaceRangeLowTs,
                replaceRangeHiTs,
                dedupMode
        );
    }

    public long commitRemoteData(long sourceEpoch, long sourceTxn, long sourceCommitTs) {
        return commitRemoteData(sourceEpoch, sourceTxn, sourceCommitTs, 0, 0, WAL_DEDUP_MODE_DEFAULT);
    }

    public long commitRemoteData(
            long sourceEpoch,
            long sourceTxn,
            long sourceCommitTs,
            long replaceRangeLowTs,
            long replaceRangeHiTs,
            byte dedupMode
    ) {
        throwIfCommitPrepared("commit remote data");
        if (!inTransaction() && dedupMode != WAL_DEDUP_MODE_REPLACE_RANGE) {
            return NO_TXN;
        }
        commit0(
                WalTxnType.REMOTE_DATA,
                sourceTxn,
                sourceEpoch,
                sourceCommitTs,
                replaceRangeLowTs,
                replaceRangeHiTs,
                dedupMode
        );
        if (rollSegmentOnNextRow) {
            rollSegment();
            rollSegmentOnNextRow = false;
        }
        return lastSeqTxn;
    }

    public void finishRemoteColumnarWrite(long rowCount, long minTimestamp, long maxTimestamp, boolean outOfOrder) {
        checkDistressed();
        throwIfCommitPrepared("finish remote columnar write");
        throwIfInColumnarWrite("finish remote columnar write");
        if (rowCount < 0 || rowCount > (Long.MAX_VALUE >>> 5) - segmentRowCount) {
            throw new IllegalArgumentException("rowCount out of range: " + rowCount);
        }
        if (rowCount == 0) {
            return;
        }
        final long newSegmentRowCount = segmentRowCount + rowCount;
        final long lastExpectedRow = newSegmentRowCount - 1;

        // Pass 1: validate every active column before mutating any column buffer or writer state.
        for (int i = 0; i < columnCount; i++) {
            final int colType = metadata.getColumnType(i);
            if (colType <= 0) {
                continue;
            }
            final long prevExpectedOffset;
            final long expectedOffset;
            final long actualOffset;
            if (ColumnType.isVarSize(colType)) {
                final ColumnTypeDriver driver = ColumnType.getDriver(colType);
                prevExpectedOffset = driver.getAuxVectorSize(segmentRowCount);
                expectedOffset = driver.getAuxVectorSize(newSegmentRowCount);
                actualOffset = getAuxColumn(i).getAppendOffset();
            } else {
                final int shl = ColumnType.getWalDataColumnShl(colType, i == timestampIndex);
                prevExpectedOffset = segmentRowCount << shl;
                expectedOffset = newSegmentRowCount << shl;
                actualOffset = getDataColumn(i).getAppendOffset();
            }
            if (actualOffset == expectedOffset) {
                continue;
            }
            if (actualOffset == prevExpectedOffset && rowValueIsNotNull.getQuick(i) < segmentRowCount) {
                if (i == timestampIndex) {
                    throw CairoException.nonCritical()
                            .put("columnar write did not write designated timestamp column [table=")
                            .put(tableToken.getTableName())
                            .put(", column=").put(metadata.getColumnName(timestampIndex))
                            .put(']');
                }
                if (ColumnType.isVarSize(colType)) {
                    final MemoryMA auxMem = getAuxColumn(i);
                    final MemoryMA dataMem = getDataColumn(i);
                    final long prevExpectedDataOffset = segmentRowCount == 0
                            ? 0L
                            : ColumnType.getDriver(colType).setAppendAuxMemAppendPosition(auxMem, dataMem, colType, segmentRowCount);
                    final long actualDataOffset = dataMem.getAppendOffset();
                    if (actualDataOffset != prevExpectedDataOffset) {
                        throw CairoException.nonCritical()
                                .put("columnar write data size mismatch [table=")
                                .put(tableToken.getTableName())
                                .put(", column=").put(metadata.getColumnName(i))
                                .put(", expectedOffset=").put(prevExpectedDataOffset)
                                .put(", actualOffset=").put(actualDataOffset)
                                .put(']');
                    }
                }
                continue;
            }
            throw CairoException.nonCritical()
                    .put("columnar write size mismatch [table=")
                    .put(tableToken.getTableName())
                    .put(", column=").put(metadata.getColumnName(i))
                    .put(", expectedOffset=").put(expectedOffset)
                    .put(", actualOffset=").put(actualOffset)
                    .put(']');
        }

        // Pass 2: mark columns that were written directly; finishColumnarWrite() backfills the rest
        // and updates transaction timestamps and segmentRowCount.
        for (int i = 0; i < columnCount; i++) {
            final int colType = metadata.getColumnType(i);
            if (colType <= 0) {
                continue;
            }
            final boolean writtenDirectly = ColumnType.isVarSize(colType)
                    ? getAuxColumn(i).getAppendOffset() == ColumnType.getDriver(colType).getAuxVectorSize(newSegmentRowCount)
                    : getDataColumn(i).getAppendOffset() == (newSegmentRowCount << ColumnType.getWalDataColumnShl(colType, i == timestampIndex));
            if (writtenDirectly) {
                rowValueIsNotNull.setQuick(i, lastExpectedRow);
            }
        }
        finishColumnarWrite(rowCount, minTimestamp, maxTimestamp, outOfOrder);
        isRemoteColumnarDirty = false;
    }

    public MemoryMA getColumnPrimaryMemory(int columnIndex) {
        rollSegmentIfNeeded();
        final MemoryMA mem = getDataColumn(columnIndex);
        isRemoteColumnarDirty = true;
        hasRemoteWritesInTxn = true;
        return mem;
    }

    public MemoryMA getColumnSecondaryMemory(int columnIndex) {
        rollSegmentIfNeeded();
        final MemoryMA mem = getAuxColumn(columnIndex);
        isRemoteColumnarDirty = true;
        hasRemoteWritesInTxn = true;
        return mem;
    }

    public int resolveSymbolForRemote(int columnIndex, CharSequence symbol) {
        rollSegmentIfNeeded();
        isRemoteColumnarDirty = true;
        hasRemoteWritesInTxn = true;
        return resolveSymbol(columnIndex, symbol, symbolMapReaders.getQuick(columnIndex));
    }

    /**
     * Commits a cleanup range replacement only when {@code expectedSeqTxn} is still the table's latest
     * sequencer transaction. The WAL event and row data are prepared and synced before the sequencer makes
     * the atomic check-and-allocation decision, so the sequencer lock never covers filesystem I/O. A rejected
     * event remains unsequenced and this writer discards it before moving to a fresh WAL segment.
     *
     * @return true when the sequencer accepted the transaction, false when the fence rejected it
     */
    public boolean commitWithParamsIfSeqTxn(long expectedSeqTxn, long replaceRangeLowTs, long replaceRangeHiTs, byte dedupMode) {
        throwIfCommitPrepared("commit with parameters");
        return commit0(
                WalTxnType.DATA,
                WAL_DEFAULT_BASE_TABLE_TXN,
                WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                WAL_DEFAULT_LAST_PERIOD_HI,
                replaceRangeLowTs,
                replaceRangeHiTs,
                dedupMode,
                expectedSeqTxn
        );
    }

    /**
     * Runs the group flush that fell due while {@link #commit()} sequenced a prepared commit, see
     * {@link #prepareCommit()}. Does nothing when no flush is due, and skips a writer distressed since: its
     * close flushes the sequenced batch. A failed flush distresses the writer and is rethrown.
     */
    public void flushDueGroupCommit() {
        // Only inside the check: flushPendingDurable() has no window check of its own, so an unconditional call
        // would fdatasync the sequencer log on every commit and defeat the group commit.
        if (isGroupFlushDue) {
            isGroupFlushDue = false;
            if (distressed) {
                return;
            }
            try {
                flushPendingDurable();
            } catch (Throwable th) {
                distressed = true;
                throw th;
            }
        }
    }

    /**
     * Returns a columnar row appender for bulk column-oriented writes.
     * <p>
     * The columnar appender provides an alternative to the row-by-row API,
     * allowing entire columns to be written at once for better performance
     * when ingesting columnar data (like QWP v1).
     *
     * @return the columnar row appender for this writer
     */
    public ColumnarRowAppender getColumnarRowAppender() {
        if (columnarAppender == null) {
            columnarAppender = new WalColumnarRowAppender(this);
        }
        return columnarAppender;
    }

    /**
     * Returns the data memory for a column. Used by columnar appender.
     */
    MemoryMA getDataColumn(int column) {
        assert column < columnCount : "Column index is out of bounds: " + column + " >= " + columnCount;
        return columns.getQuick(getDataColumnOffset(column));
    }

    @Override
    public TableRecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    public long getMetadataVersion() {
        return metadata.getMetadataVersion();
    }

    /**
     * Returns the current row count in this segment.
     */
    public long getSegmentRowCount() {
        return segmentRowCount;
    }

    @Override
    public int getSymbolCountWatermark(int columnIndex) {
        // It could be the case that ILP I/O thread has newer metadata version than
        // the writer, so it may be requesting a watermark for a recently added column.
        if (columnIndex > initialSymbolCounts.size() - 1) {
            return 0;
        }
        return initialSymbolCounts.get(columnIndex);
    }

    public SymbolMapReader getSymbolMapReader(int columnIndex) {
        return symbolMapReaders.getQuick(columnIndex);
    }

    @Override
    public long getUncommittedRowCount() {
        return segmentRowCount - currentTxnStartRowNum;
    }

    public void goActive() {
        goActive(Long.MAX_VALUE);
    }

    public void goActive(long maxStructureVersion) {
        // An unguarded goActive() could roll the prepared record to a new segment and report the old
        // segment's closure with the record still counted. A prepared commit's own NO_TXN replay does not
        // come through here: getSequencerTxn() calls applyMetadataChangeLog() directly.
        throwIfCommitPrepared("apply structure changes");
        try {
            applyMetadataChangeLog(maxStructureVersion);
        } catch (CairoException e) {
            distressed = true;
            if (e.isTableDropped()) {
                // Throw table dropped exception as is
                throw e;
            }
            LOG.critical().$("could not apply structure changes, WAL will be closed [table=").$(tableToken)
                    .$(", walId=").$(walId)
                    .$(", ex=").$((Throwable) e)
                    .$(", errno=").$(e.getErrno())
                    .I$();
            throw e;
        }
    }

    @Override
    public void ic() {
        commit();
    }

    @Override
    public void ic(long o3MaxLag) {
        commit();
    }

    /**
     * True between a successful {@link #prepareCommit()} and the {@link #commit()}, {@link #rollback()} or close
     * that ends it.
     */
    public boolean isCommitPrepared() {
        return isCommitPrepared;
    }

    /**
     * Whether a commit of this writer waits for its WAL file syncs, under the SYNC and ADAPTIVE commit modes: the
     * commit that {@link #prepareCommit()} splits, so that sequencing does none of this writer's file IO. Every WAL
     * writer answers the same, see {@link #walCommitMode()}.
     */
    public boolean isCommitSyncing() {
        final int commitMode = walCommitMode();
        return commitMode == CommitMode.SYNC || commitMode == CommitMode.ADAPTIVE;
    }

    /**
     * True between {@code beginColumnarWrite} and its {@code endColumnarWrite} or
     * {@code cancelColumnarWrite}; also true after a cancel that failed to rewind.
     */
    public boolean isInColumnarWrite() {
        return columnarAppender != null && columnarAppender.isInColumnarWrite();
    }

    /**
     * Marks the point of the uncommitted transaction that {@link #rollbackToSavepoint()}
     * goes back to: its row count and its timestamp bounds. A later mark replaces this
     * one. The savepoint belongs to the transaction it is marked in, and a commit or a
     * rollback ends it. A structure change between the mark and the rollback keeps the
     * row count right but leaves its metadata in place, so callers must not make one.
     * Performs no I/O, and does not refuse a distressed writer: the next append and the
     * rollback do.
     */
    public void markSavepoint() {
        assert !isInColumnarWrite() : "markSavepoint called during columnar write";
        throwIfCommitPrepared("mark a savepoint");
        savepointRows = segmentRowCount - currentTxnStartRowNum;
        savepointMinTimestamp = txnMinTimestamp;
        savepointMaxTimestamp = txnMaxTimestamp;
        savepointOutOfOrder = txnOutOfOrder;
    }

    @Override
    public TableWriter.Row newRow() {
        return newRow(0L);
    }

    @Override
    public TableWriter.Row newRow(long timestamp) {
        checkDistressed();
        if (isInColumnarWrite()) {
            throw CairoException.nonCritical().put("cannot use row-oriented newRow() during columnar write");
        }
        timestampDriver.validateBounds(timestamp);
        try {
            if (rollSegmentOnNextRow) {
                rollSegment();
                rollSegmentOnNextRow = false;
            }
            if (timestampIndex != -1) {
                row.setTimestamp(timestamp);
            }
            return row;
        } catch (Throwable e) {
            distressed = true;
            throw e;
        }
    }

    /**
     * The part of {@link #commit()} that precedes sequencing, for a plain commit of the uncommitted rows:
     * appends the transaction's DATA event record and flushes this writer's private files, the column, event
     * and segment metadata files, at the commit mode's grade, including what sequencing would flush first. The
     * {@link #commit()} that follows only sequences the record. A QWP commit batch prepares its tables before
     * it takes the role-switch read lock, and sequences them under it.
     * <p>
     * After a successful prepare the only exits are {@link #commit()}, then {@link #flushDueGroupCommit()}, or
     * discarding the writer through {@link #rollback()} or a close. The caller appends no row in between; a
     * commit that finds the row count changed fails and distresses the writer. Discarding never withdraws the
     * record: it distresses the writer and stops counting the record, so the segment's closure reports only
     * what was sequenced. The record stays in the closed segment, as after a commit that fails before it
     * sequences, and apply never reads it. Every other operation that writes an event or changes the segment
     * refuses a prepared writer, which stays prepared.
     * <p>
     * Refuses a writer that is distressed, mid columnar write, already prepared or holds no uncommitted row. A
     * failure once the record is being appended distresses the writer, which a close then discards.
     */
    public void prepareCommit() {
        throwIfCommitPrepared("prepare a commit");
        checkDistressed();
        throwIfInColumnarWrite("prepare a commit");
        if (!inTransaction()) {
            throw CairoException.critical(0).put("cannot prepare a WAL commit without rows [table=").put(tableToken.getTableName())
                    .put(", wal=").put(walId)
                    .put(']');
        }
        // The prepared record is sequenced as is: a mat view's validator must see it here, as commit0() does.
        validatePreCommit(WalTxnType.DATA, WAL_DEDUP_MODE_DEFAULT);
        // A record that the failure below leaves in the event file is never sequenced: stop counting it.
        final int lastSegmentTxnBeforeAppend = lastSegmentTxn;
        try {
            final int commitMode = walCommitMode();
            final long txnRowCount = appendAndFlushCommit(
                    WalTxnType.DATA,
                    WAL_DEFAULT_BASE_TABLE_TXN,
                    WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                    WAL_DEFAULT_LAST_PERIOD_HI,
                    0,
                    0,
                    WAL_DEDUP_MODE_DEFAULT,
                    commitMode
            );
            syncBeforeSequencingPreparedCommit(commitMode);
            preparedRowCount = txnRowCount;
            // isCommittingData stays set: the NO_TXN replay of a concurrent structure change while the prepared
            // record sequences rolls or rewrites the record on it.
            isCommitPrepared = true;
        } catch (Throwable th) {
            // The record may be half-written: never rewind it with rollback0().
            distressed = true;
            isCommittingData = false;
            lastSegmentTxn = lastSegmentTxnBeforeAppend;
            throw th;
        }
    }

    public long renameTable(@NotNull CharSequence oldName, String newTableName, SecurityContext securityContext) {
        if (!Chars.equalsIgnoreCaseNc(oldName, tableToken.getTableName())) {
            throw CairoException.tableDoesNotExist(oldName);
        }
        alterOp.clear();
        alterOp.ofRenameTable(tableToken, newTableName);
        alterOp.withSecurityContext(securityContext);
        long txn = apply(alterOp, true);
        assert Chars.equals(newTableName, tableToken.getTableName());
        return txn;
    }

    /**
     * Writes the event of {@code ALTER MATERIALIZED VIEW ... AS}, which replaces the view's base table name and SQL
     * text when it applies, see {@link WalTxnType#MAT_VIEW_DEFINITION}. The caller takes the role-switch commit fence,
     * see {@code MatViewCommitFence}.
     *
     * @param baseTableId          the id of the base table that the statement validated the SQL against
     * @param baseStructureVersion the column structure version of that base table that the statement read before it
     *                             validated the SQL
     * @return the sequencer txn of the event
     */
    public long appendMatViewDefinition(
            @NotNull CharSequence baseTableName,
            @NotNull CharSequence matViewSql,
            boolean isBaseTableChange,
            int baseTableId,
            long baseStructureVersion
    ) {
        throwIfCommitPrepared("append a materialized view definition");
        try {
            lastSegmentTxn = events.appendMatViewDefinition(baseTableName, matViewSql, isBaseTableChange, baseTableId, baseStructureVersion);
            final int syncedMode = syncAdaptiveEventsBeforeSequencing();
            final long seqTxn = getSequencerTxn();
            // W>0: the private events are already durable. Record the deferred sequencer flush as pending, so
            // the next commit or the background flusher runs it within W even if commits stop.
            if (syncedMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred()) {
                recordPendingDurable(seqTxn);
            }
            return seqTxn;
        } catch (Throwable th) {
            if (sequencer.isDataSyncFailureFatal(th)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            rollback0();
            throw th;
        }
    }

    // Marks the materialized view as invalid or resets its invalidation status,
    // depending on the input values. baseTableId is the id of the base table that the refresh position
    // and the cached intervals belong to, MatViewState.BASE_TABLE_ID_UNKNOWN when unknown. The event
    // carries no backlog-lost marker.
    public void resetMatViewState(
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            boolean invalid,
            @Nullable CharSequence invalidationReason,
            long lastPeriodHi,
            @Nullable LongList refreshIntervals,
            long refreshIntervalsBaseTxn,
            int baseTableId
    ) {
        resetMatViewState(
                lastRefreshBaseTxn,
                lastRefreshTimestamp,
                invalid,
                invalidationReason,
                lastPeriodHi,
                refreshIntervals,
                refreshIntervalsBaseTxn,
                baseTableId,
                null
        );
    }

    // Marks the materialized view as invalid or resets its invalidation status,
    // depending on the input values. baseTableId is the id of the base table that the refresh position
    // and the cached intervals belong to, MatViewState.BASE_TABLE_ID_UNKNOWN when unknown, and
    // backlogLostReason the cause of a lost backlog of an invalid view, null while its backlog is
    // tracked. The event goes through the overridable form below, which a subclass that intercepts
    // view state events overrides, so that every form reaches it.
    public void resetMatViewState(
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            boolean invalid,
            @Nullable CharSequence invalidationReason,
            long lastPeriodHi,
            @Nullable LongList refreshIntervals,
            long refreshIntervalsBaseTxn,
            int baseTableId,
            @Nullable CharSequence backlogLostReason
    ) {
        matViewBaseTableId = baseTableId;
        matViewBacklogLostReason = backlogLostReason;
        try {
            resetMatViewState(
                    lastRefreshBaseTxn,
                    lastRefreshTimestamp,
                    invalid,
                    invalidationReason,
                    lastPeriodHi,
                    refreshIntervals,
                    refreshIntervalsBaseTxn
            );
        } finally {
            matViewBaseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
            matViewBacklogLostReason = null;
        }
    }

    // Marks the materialized view as invalid or resets its invalidation status,
    // depending on the input values. Called directly, the event carries no base table id and no
    // backlog-lost marker.
    public void resetMatViewState(
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            boolean invalid,
            @Nullable CharSequence invalidationReason,
            long lastPeriodHi,
            @Nullable LongList refreshIntervals,
            long refreshIntervalsBaseTxn
    ) {
        throwIfCommitPrepared("reset the materialized view state");
        try {
            lastSegmentTxn = events.appendMatViewInvalidate(
                    lastRefreshBaseTxn,
                    lastRefreshTimestamp,
                    invalid,
                    invalidationReason,
                    lastPeriodHi,
                    refreshIntervals,
                    refreshIntervalsBaseTxn,
                    matViewBaseTableId,
                    matViewBacklogLostReason
            );
            final int syncedMode = syncAdaptiveEventsBeforeSequencing();
            final long seqTxn = getSequencerTxn();
            // W>0: the private events are already durable. Record the deferred sequencer flush as pending, so
            // the next commit or the background flusher runs it within W even if commits stop.
            if (syncedMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred()) {
                recordPendingDurable(seqTxn);
            }
        } catch (Throwable th) {
            if (sequencer.isDataSyncFailureFatal(th)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            rollback0();
            throw th;
        }
    }

    public void rollSegment() {
        throwIfCommitPrepared("roll the segment");
        try {
            openNewSegment();
        } catch (Throwable e) {
            distressed = true;
            if (sequencer.isDataSyncFailureFatal(e)) {
                dropPendingDurable();
                sequencer.handleDataSyncFailure(e);
            }
            throw e;
        }
    }

    /**
     * Rolls back the uncommitted rows. On a writer with a prepared commit, abandons the commit instead, see
     * {@link #prepareCommit()}: the writer ends distressed, and its close discards it.
     */
    @Override
    public void rollback() {
        if (isCommitPrepared) {
            abandonPreparedCommit();
            return;
        }
        throwIfInColumnarWrite("rollback");
        rollback0();
    }

    /**
     * Drops the rows appended since {@link #markSavepoint()} and restores the transaction's
     * timestamp bounds as they were at the mark; the rows before the mark stay uncommitted.
     * Also drops the values of a row that was started and neither appended nor cancelled,
     * as {@link #rollback()} does. Symbol keys that the dropped rows added stay in the
     * transaction's symbol maps, as they do after a cancelled row. Refuses a writer mid
     * columnar write and a distressed one; a failure distresses the writer.
     */
    public void rollbackToSavepoint() {
        throwIfCommitPrepared("roll back to a savepoint");
        throwIfInColumnarWrite("rollback to savepoint");
        checkDistressed();
        try {
            final long savepointRowNum = currentTxnStartRowNum + savepointRows;
            assert segmentRowCount >= savepointRowNum : "rows before the savepoint were committed or rolled back";
            if (segmentRowCount > savepointRowNum || hasDirtyColumns(savepointRowNum) || isRemoteColumnarDirty) {
                setAppendPosition(savepointRowNum);
                segmentRowCount = savepointRowNum;
                txnMinTimestamp = savepointMinTimestamp;
                txnMaxTimestamp = savepointMaxTimestamp;
                txnOutOfOrder = savepointOutOfOrder;
                isRemoteColumnarDirty = false;
            }
        } catch (Throwable th) {
            // The columns may be at inconsistent positions: the pool must not reuse this writer.
            distressed = true;
            throw th;
        }
    }

    /**
     * Install an optional pre-commit validator that is consulted before every
     * commit on this writer. A {@code null} value clears the validator. Setting
     * a validator a second time replaces the previous one. The validator runs
     * before the txn is sealed, so a rejection (CairoException) leaves the
     * writer in a clean post-rollback state.
     * <p>
     * The WAL pool wires this up once per tenant when the table is a mat view.
     */
    public void setPreCommitValidator(@Nullable WalPreCommitValidator validator) {
        this.preCommitValidator = validator;
    }

    /**
     * {@link #validateUserRows(long, long)} on the designated timestamp bounds of the uncommitted rows.
     */
    public void validateUncommittedUserRows() {
        validateUserRows(txnMinTimestamp, txnMaxTimestamp);
    }

    /**
     * Runs the pre-commit validator's pre-check ({@link WalPreCommitValidator#precheck}) on user rows with the
     * given designated timestamp bounds, which checks them as a commit of them would, without committing or
     * recording them. An ingestion protocol calls it to refuse rows before any table of their request commits.
     * The rows stay where they are: a refusal, a {@link CairoException}, changes nothing on the writer, and any
     * other Throwable is a validator fault, which distresses the writer as it does at commit. Does nothing on a
     * writer without a validator, which is every writer but a materialized view's.
     */
    public void validateUserRows(long minTimestamp, long maxTimestamp) {
        if (preCommitValidator != null) {
            try {
                preCommitValidator.precheck(WalTxnType.DATA, WAL_DEDUP_MODE_DEFAULT, minTimestamp, maxTimestamp);
            } catch (Throwable th) {
                if (!(th instanceof CairoException)) {
                    distressed = true;
                }
                throw th;
            }
        }
    }

    protected final void cleanupBeforeClose() {
        // On every path: a healthy writer must not reach the pool with a due group flush left over by a batch that
        // threw before it ran it. The healthy branch's flushPendingDurable() runs that flush.
        isGroupFlushDue = false;
        if (isCommitPrepared) {
            abandonPreparedCommit();
        }
        // If distressed, no need to rollback, WalWriter will not be used any more.
        if (isDistressed()) {
            // A distressed writer is discarded, but the batch it already sequenced still needs its flush, or
            // nothing moves the frontier past it. Then dropPendingDurable() clears the pending fields and
            // deregisters under the writer monitor before doClose closes any fd, so a background flusher that
            // captured this writer before the deregister cannot fdatasync a closed fd.
            flushDiscardedBatch();
            dropPendingDurable();
            return;
        }
        try {
            if (isInColumnarWrite()) {
                columnarAppender.cancelColumnarWrite();
            }
            // Flush the pending batch, so a clean handoff (pool return or close) leaves the frontier on disk
            // for the next acquirer and any durable-ack consumer. rollback0() rewinds only uncommitted rows, so
            // it is independent of this flush.
            flushPendingDurable();
            rollback0();
        } catch (Throwable th) {
            // Latch so the expel path's second close attempt short-circuits on
            // the distressed check above instead of retrying the failed IO and
            // replacing the original exception. rollback0() already latches
            // its own failures; this extends the same guarantee to the
            // columnar cancel.
            distressed = true;
            // A flush failure here is a durability fault, and distressing alone is not enough: clear the pending
            // fields and deregister under the writer monitor before doClose closes any fd, or a background
            // flusher holding this writer could fdatasync a closed fd.
            dropPendingDurable();
            throw th;
        }
    }

    // Abandons the prepared commit: the record can never be sequenced now, so the segment's closure must not
    // count it. Decrements lastSegmentTxn exactly once, on the transition of isCommitPrepared: rollback() and
    // then a close, and a pool tenant's close, which runs cleanupBeforeClose() twice, all come through here, and
    // only the first finds the flag set. Does no file work; the distressed writer's close discards it.
    private void abandonPreparedCommit() {
        assert isCommitPrepared;
        isCommitPrepared = false;
        isGroupFlushDue = false;
        isCommittingData = false;
        lastSegmentTxn--;
        distressed = true;
    }

    private void rollback0() {
        try {
            if (!isDistressed()) {
                if (inTransaction() || hasDirtyColumns(currentTxnStartRowNum) || isRemoteColumnarDirty) {
                    setAppendPosition(currentTxnStartRowNum);
                    segmentRowCount = currentTxnStartRowNum;
                    txnMinTimestamp = Long.MAX_VALUE;
                    txnMaxTimestamp = -1;
                    txnOutOfOrder = false;
                    // Only raw remote columnar/symbol writes reset symbol maps here; normal row rollbacks
                    // intentionally preserve interned symbol keys in the transaction's symbol maps (see
                    // rollbackToSavepoint() and LiveViewRuntimeRestoreTest).
                    if (isRemoteColumnarDirty || hasRemoteWritesInTxn) {
                        isRemoteColumnarDirty = false;
                        hasRemoteWritesInTxn = false;
                        resetSymbolMaps();
                    }
                } else if (hasDirtySymbolMaps()) {
                    hasRemoteWritesInTxn = false;
                    resetSymbolMaps();
                } else {
                    hasRemoteWritesInTxn = false;
                }
            }
        } catch (Throwable th) {
            // Set to dissatisfied state, otherwise the pool will keep trying to rollback until the stack overflow
            distressed = true;
            throw th;
        }
    }

    /**
     * Writes server-assigned timestamp for all rows (atNow case).
     * The designated timestamp uses 128-bit format: (timestamp, rowId) pairs.
     * All rows in the batch receive the same server timestamp so that the
     * caller's pre-captured min/max stays consistent with the written data.
     */
    public void putServerAssignedTimestampColumnar(int rowCount, long timestamp) {
        checkDistressed();
        assert isInColumnarWrite() : "putServerAssignedTimestampColumnar called outside columnar write";
        if (rowCount <= 0) {
            return;
        }
        MemoryMA dataMem = getDataColumn(timestampIndex);
        long startRowId = getSegmentRowCount();
        for (int row = 0; row < rowCount; row++) {
            dataMem.putLong128(timestamp, startRowId + row);
        }
        setRowValueNotNullColumnar(timestampIndex, startRowId + rowCount - 1);
    }

    @TestOnly
    public void setLegacyMatViewFormat(boolean legacyMatViewFormat) {
        events.setLegacyMatViewFormat(legacyMatViewFormat);
    }

    /**
     * Marks a column as having been written up to the specified row.
     * Used by columnar appender.
     */
    public void setRowValueNotNullColumnar(int columnIndex, long lastWrittenRow) {
        rowValueIsNotNull.setQuick(columnIndex, lastWrittenRow);
    }

    @TestOnly
    public void setSymbolMapReader(int columnIndex, SymbolMapReader symbolMapReader) {
        symbolMapReaders.setQuick(columnIndex, symbolMapReader);
    }

    @Override
    void syncSegmentFilesBeforeSequencing(int commitMode) {
        metadata.syncBeforeSequencing(commitMode);
    }

    /**
     * Validates that a designated timestamp value is within allowed bounds. The columnar
     * appender calls this per row to match the validation in {@link #newRow(long)}.
     * <p>
     * The driver refuses an out-of-range or NULL value with a plain non-critical
     * {@link CairoException}, which the QWP NACK classifier maps to a retriable write error,
     * so a producer replays the same bytes until the poison-frame detector gives up. The
     * refusal is deterministic under byte-identical replay, so this method re-throws it as
     * {@link CairoException#schemaMismatch()}, the marker every other per-value refusal in the
     * columnar appender carries, and keeps the driver's message. The try/catch adds nothing to
     * the accepting path.
     */
    void validateDesignatedTimestampBounds(long timestamp) {
        try {
            timestampDriver.validateBounds(timestamp);
        } catch (CairoException e) {
            throw CairoException.schemaMismatch()
                    .put(e.getFlyweightMessage())
                    .put(" [column=").put(metadata.getColumnName(timestampIndex))
                    .put(", value=").put(timestamp)
                    .put(']');
        }
    }

    @Override
    public boolean supportsMultipleWriters() {
        return true;
    }

    @Override
    public String toString() {
        return "WalWriter{" +
                "name=" + walName +
                ", table=" + tableToken.getTableName() +
                '}';
    }

    /**
     * Commits two empty (0-row) DATA transactions as the first transactions (seqTxn 1 and seqTxn 2) of a
     * table created by ALTER TABLE ... REBASE WAL, so real data starts at seqTxn 3. The replication
     * uploader skips seqTxn 1 and records seqTxn 2 as the table's first available txn (first_txn=2) in
     * the replication index, leaving the replica unable to apply onto the empty table until a physical
     * copy arrives.
     * <p>
     * Two seeds, not one: the uploader's rebase_new path starts at seqTxn 2, so the sequencer's max_txn
     * must be at least 2 the instant the rebase completes - otherwise a rebased table left idle (no data
     * written afterwards) would have max_txn=1 with nothing at seqTxn 2 to advance onto. The uploader
     * would then never record the table in the index and would busy-spin re-reading an empty txn range on
     * every poll (100% CPU, log/JNI flood) until data finally reaches seqTxn 2. The second empty seed
     * gives the uploader a no-op transaction to settle on (records first_txn=2, last_txn=2), so an idle
     * rebased table parks instead of spinning.
     */
    public void commitRebaseSeed() {
        throwIfCommitPrepared("commit the rebase seed");
        try {
            // Each appendData + getSequencerTxn pair is one sequencer transaction (segment_txn 0 and 1 ->
            // seqTxn 1 and 2). Both seeds are identical 0-row commits, so no per-txn state needs resetting
            // in between (currentTxnStartRowNum and segmentRowCount both stay 0). Their min and max timestamps
            // stay 0: the apply ignores the timestamps of a transaction with no rows, while a min of
            // Long.MAX_VALUE would read as a forced full commit and send the seeds one by one through
            // TableWriter.processWalCommit, which opens a partition at that timestamp on an empty table.
            for (int i = 0; i < REBASE_SEED_TXN_COUNT; i++) {
                lastSegmentTxn = events.appendData(
                        WalTxnType.DATA,
                        0,
                        0,
                        0,
                        0,
                        false,
                        WAL_DEFAULT_BASE_TABLE_TXN,
                        WAL_DEFAULT_LAST_REFRESH_TIMESTAMP,
                        WAL_DEFAULT_LAST_PERIOD_HI,
                        0,
                        0,
                        WAL_DEDUP_MODE_DEFAULT
                );
                final int syncedMode = syncAdaptiveEventsBeforeSequencing();
                final long seqTxn = getSequencerTxn();
                // W>0: carry the remaining shared-sequencer barrier in the batched flush, which
                // cleanupBeforeClose runs when this writer closes after the seeds.
                if (syncedMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred()) {
                    recordPendingDurable(seqTxn);
                }
            }
        } catch (Throwable th) {
            if (sequencer.isDataSyncFailureFatal(th)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            rollback0();
            throw th;
        }
    }

    @Override
    public void truncate() {
        throw new UnsupportedOperationException("cannot truncate symbol tables on WAL table");
    }

    @Override
    public void truncateSoft() {
        throwIfCommitPrepared("truncate");
        try {
            lastSegmentTxn = events.truncate();
            final int syncedMode = syncAdaptiveEventsBeforeSequencing();
            final long seqTxn = getSequencerTxn();
            // W>0: private events are durable; record the remaining shared-sequencer barrier pending.
            if (syncedMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred()) {
                recordPendingDurable(seqTxn);
            }
        } catch (Throwable th) {
            if (sequencer.isDataSyncFailureFatal(th)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            rollback0();
            throw th;
        }
    }

    private static void configureNullSetters(
            ObjList<Runnable> nullers,
            int type,
            MemoryMA dataMem,
            MemoryMA auxMem,
            int columnIndex,
            BoolList symbolMapNullFlagsChanged,
            BoolList symbolMapNullFlags
    ) {
        int columnTag = ColumnType.tagOf(type);
        if (ColumnType.isVarSize(columnTag)) {
            final ColumnTypeDriver typeDriver = ColumnType.getDriver(columnTag);
            nullers.add(() -> typeDriver.appendNull(auxMem, dataMem));
        } else {
            switch (columnTag) {
                case ColumnType.BOOLEAN:
                case ColumnType.BYTE:
                    nullers.add(() -> dataMem.putByte((byte) 0));
                    break;
                case ColumnType.DOUBLE:
                    nullers.add(() -> dataMem.putDouble(Double.NaN));
                    break;
                case ColumnType.FLOAT:
                    nullers.add(() -> dataMem.putFloat(Float.NaN));
                    break;
                case ColumnType.INT:
                    nullers.add(() -> dataMem.putInt(Numbers.INT_NULL));
                    break;
                case ColumnType.IPv4:
                    nullers.add(() -> dataMem.putInt(Numbers.IPv4_NULL));
                    break;
                case ColumnType.LONG:
                case ColumnType.DATE:
                case ColumnType.TIMESTAMP:
                    nullers.add(() -> dataMem.putLong(Numbers.LONG_NULL));
                    break;
                case ColumnType.LONG256:
                    nullers.add(() -> dataMem.putLong256(Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL));
                    break;
                case ColumnType.SHORT:
                    nullers.add(() -> dataMem.putShort((short) 0));
                    break;
                case ColumnType.CHAR:
                    nullers.add(() -> dataMem.putChar((char) 0));
                    break;
                case ColumnType.SYMBOL:
                    nullers.add(() ->
                            {
                                dataMem.putInt(SymbolTable.VALUE_IS_NULL);
                                if (!symbolMapNullFlags.get(columnIndex)) {
                                    symbolMapNullFlags.setQuick(columnIndex, true);
                                    symbolMapNullFlagsChanged.setQuick(columnIndex, true);
                                }
                            }
                    );
                    break;
                case ColumnType.GEOBYTE:
                    nullers.add(() -> dataMem.putByte(GeoHashes.BYTE_NULL));
                    break;
                case ColumnType.GEOSHORT:
                    nullers.add(() -> dataMem.putShort(GeoHashes.SHORT_NULL));
                    break;
                case ColumnType.GEOINT:
                    nullers.add(() -> dataMem.putInt(GeoHashes.INT_NULL));
                    break;
                case ColumnType.GEOLONG:
                    nullers.add(() -> dataMem.putLong(GeoHashes.NULL));
                    break;
                case ColumnType.LONG128:
                    // fall through
                case ColumnType.UUID:
                    nullers.add(() -> dataMem.putLong128(Numbers.LONG_NULL, Numbers.LONG_NULL));
                    break;
                case ColumnType.DECIMAL8:
                    nullers.add(() -> dataMem.putByte(Decimals.DECIMAL8_NULL));
                    break;
                case ColumnType.DECIMAL16:
                    nullers.add(() -> dataMem.putShort(Decimals.DECIMAL16_NULL));
                    break;
                case ColumnType.DECIMAL32:
                    nullers.add(() -> dataMem.putInt(Decimals.DECIMAL32_NULL));
                    break;
                case ColumnType.DECIMAL64:
                    nullers.add(() -> dataMem.putLong(Decimals.DECIMAL64_NULL));
                    break;
                case ColumnType.DECIMAL128:
                    nullers.add(() -> dataMem.putDecimal128(Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL));
                    break;
                case ColumnType.DECIMAL256:
                    nullers.add(() -> dataMem.putDecimal256(Decimals.DECIMAL256_HH_NULL, Decimals.DECIMAL256_HL_NULL, Decimals.DECIMAL256_LH_NULL, Decimals.DECIMAL256_LL_NULL));
                    break;
                default:
                    throw new UnsupportedOperationException("unsupported column type: " + ColumnType.nameOf(type));
            }
        }
    }

    private static void freeNullSetter(ObjList<Runnable> nullSetters, int columnIndex) {
        nullSetters.setQuick(columnIndex, NOOP);
    }

    private static int getAuxColumnOffset(int index) {
        return getDataColumnOffset(index) + 1;
    }

    private static int getDataColumnOffset(int columnIndex) {
        return columnIndex * 2;
    }

    /**
     * Paces a wait for {@code _txn} to name the {@code _cv} version, which a commit in flight publishes first, and
     * tells when the wait is over: at the deadline {@code TableReader} keeps for the same wait. Past it, the commit
     * stopped between the two and nothing rolled {@code _cv} back, as when the process died there. {@code _cv} then
     * stays ahead until a table writer opens the table and rolls it back, which the caller does not wait for.
     */
    private static boolean isColumnVersionWaitOver(MillisecondClock clock, long deadline) {
        if (clock.getTicks() > deadline) {
            return true;
        }
        Os.pause();
        return false;
    }

    private void applyMetadataChangeLog(long structureVersionHi) {
        try (TableMetadataChangeLog log = sequencer.getMetadataChangeLog(tableToken, getColumnStructureVersion())) {
            long structVer = getColumnStructureVersion();
            while (log.hasNext() && structVer < structureVersionHi) {
                TableMetadataChange chg = log.next();
                try {
                    chg.apply(metaWriterSvc, true);
                } catch (CairoException e) {
                    distressed = true;
                    throw e;
                }

                if (++structVer != getColumnStructureVersion()) {
                    distressed = true;
                    throw CairoException.critical(0)
                            .put("could not apply table definition changes to the current transaction, version unchanged");
                }
            }
        }
    }

    /**
     * Syncs this txn's private event files ahead of sequencing, and returns the mode it acted on so the
     * caller takes the matching pending-durable-frontier decision from the same read.
     */
    private int syncAdaptiveEventsBeforeSequencing() {
        final int commitMode = walCommitMode();
        if (commitMode == CommitMode.ADAPTIVE) {
            events.sync(commitMode);
            if (isDeviceFlushDeferred()) {
                // Under W>0 sync() writes nothing back. The private event and index files still have to be on the
                // device before any writer can flush the shared sequencer.
                events.barrierFsync();
            }
        }
        return commitMode;
    }

    private long applyNonStructural(AbstractOperation op, boolean verifyStructureVersion) {
        if (op.getSqlExecutionContext() == null) {
            throw CairoException.critical(0).put("failed to commit ALTER SQL to WAL, sql context is empty [table=").put(tableToken.getTableName()).put(']');
        }
        if (
                (verifyStructureVersion && op.getTableVersion() != getColumnStructureVersion())
                        || op.getTableId() != metadata.getTableId()) {
            throw TableReferenceOutOfDateException.of(tableToken, metadata.getTableId(), op.getTableId(), getColumnStructureVersion(), op.getTableVersion());
        }

        try {
            lastSegmentTxn = events.appendSql(op.getCmdType(), op.getSqlText(), op.getSqlExecutionContext());
            // Make this txn's private event and index files durable before the shared sequencer records it, at every
            // window: another writer may fdatasync the sequencer while this writer's batch is pending, and the
            // sequencer must not name an _event.i entry that a crash can lose.
            final int syncedMode = syncAdaptiveEventsBeforeSequencing();
            // The check above passes against this writer's own structure version. Another WAL writer can commit a
            // structural change after it, which this writer takes while sequencing, so an operation compiled
            // against the structure has to be checked again there.
            final long seqTxn = getSequencerTxn(Long.MAX_VALUE, verifyStructureVersion ? op.getTableVersion() : ANY_STRUCTURE_VERSION);
            if (seqTxn != NO_TXN) {
                // W>0: start a pending batch for this txn, as commit0 does. The callers, apply(AlterOperation) and
                // apply(UpdateOperation), have already flushed earlier pending data commits. Without the batch, the
                // frontier of a table that goes idle after a SQL txn would never pass it.
                if (syncedMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred()) {
                    recordPendingDurable(seqTxn);
                }
                return seqTxn;
            }
            // The structure changed under the operation. Sequenced after the change, the record would name
            // columns the table no longer has, and its apply would fail and suspend the table. Drop the record
            // unsequenced. The event file takes no record after a rollback, so the writer moves to a new segment,
            // as after a rejected conditional commit.
            events.rollback();
            lastSegmentTxn--;
            openNewSegment();
        } catch (Throwable th) {
            // perhaps half record was written to WAL-e, better to not use this WAL writer instance
            distressed = true;
            if (sequencer.isDataSyncFailureFatal(th)) {
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            throw th;
        }
        // The caller compiles the statement again against the structure this writer now has.
        throw TableReferenceOutOfDateException.of(tableToken, metadata.getTableId(), op.getTableId(), getColumnStructureVersion(), op.getTableVersion());
    }

    private long applyStructural(AlterOperation alterOp) {
        long txn;
        do {
            boolean retry = true;
            try {
                metaValidatorSvc.startAlterValidation();
                alterOp.apply(metaValidatorSvc, true);
                if (metaValidatorSvc.structureVersion != getColumnStructureVersion() + 1) {
                    retry = false;
                    throw CairoException.nonCritical()
                            .put("statement is either no-op,")
                            .put(" or contains multiple transactions, such as 'alter table add column col1, col2',")
                            .put(" and currently not supported for WAL tables [table=").put(tableToken.getTableName())
                            .put(", oldStructureVersion=").put(getColumnStructureVersion())
                            .put(", newStructureVersion=").put(metaValidatorSvc.structureVersion).put(']');
                }
            } catch (CairoException e) {
                if (retry) {
                    // Table schema (metadata) changed and this Alter is not valid anymore.
                    // Try to update WAL metadata to latest and repeat one more time.
                    goActive();
                    alterOp.apply(metaValidatorSvc, true);
                } else {
                    throw e;
                }
            }

            try {
                txn = sequencer.nextStructureTxn(tableToken, getColumnStructureVersion(), alterOp);
                if (txn == NO_TXN) {
                    applyMetadataChangeLog(Long.MAX_VALUE);
                }
            } catch (CairoException e) {
                distressed = true;
                if (sequencer.isDataSyncFailureFatal(e)) {
                    dropPendingDurable();
                    sequencer.handleDataSyncFailure(e);
                }
                throw e;
            }
        } while (txn == NO_TXN);

        // Apply to itself.
        try {
            // The sequencer has taken the change, which applies to the table even when this writer fails to apply it to
            // itself below, and the writer's metadata is still the one the change applies to.
            alterOp.publishMatViewColumnMapping(metadata);
            alterOp.apply(metaWriterSvc, true);
            LOG.info().$("committed structural metadata change [wal=").$(path).$(Files.SEPARATOR).$(segmentId)
                    .$(", segmentTxn=").$(lastSegmentTxn)
                    .$(", seqTxn=").$(txn)
                    .I$();
        } catch (Throwable th) {
            LOG.critical().$("Exception during alter [ex=").$(th).I$();
            distressed = true;
            if (sequencer.isDataSyncFailureFatal(th)) {
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            throw th;
        }
        if (alterOp.getRemoteSourceTxn() >= 0 && rollSegmentOnNextRow) {
            rollSegment();
            rollSegmentOnNextRow = false;
        }
        return lastSeqTxn = txn;
    }

    private void rollSegmentIfNeeded() {
        checkDistressed();
        throwIfCommitPrepared("write remote data");
        throwIfInColumnarWrite("write remote data");
        if (rollSegmentOnNextRow) {
            rollSegment();
            rollSegmentOnNextRow = false;
        }
    }

    private boolean breachedRolloverSizeThreshold() {
        final long threshold = configuration.getWalSegmentRolloverSize();
        if (threshold == 0) {
            return false;
        }

        if (avgRecordSize != 0) {
            return (segmentRowCount * avgRecordSize) > threshold;
        }

        long tally = 0;
        for (int colIndex = 0, colCount = columns.size(); colIndex < colCount; ++colIndex) {
            final MemoryMA column = columns.getQuick(colIndex);
            if ((column != null) && !(column instanceof NullMemory)) {
                final long columnSize = column.getAppendOffset();
                tally += columnSize;
            }
        }

        // The events file will also contain the symbols.
        tally += events.size();

        // If we have many columns it can be a bit expensive, we can optimise the check
        // by calculating the average record size.
        if ((totalSegmentsRowCount + segmentRowCount) > 1000) {
            avgRecordSize = (totalSegmentsSize + tally) / (totalSegmentsRowCount + segmentRowCount);
        }

        return tally > threshold;
    }

    void checkDistressed() {
        if (sequencer.isDurabilityFailed()) {
            distressed = true;
            throw new CairoError("engine is poisoned by a failed durability barrier");
        }
        if (!distressed) {
            return;
        }
        throw CairoException.critical(0)
                .put("WAL writer is distressed and cannot be used any more [table=").put(tableToken.getTableName())
                .put(", wal=").put(walId).put(']');
    }

    private void closeSegmentSwitchFiles(SegmentColumnRollSink newColumnFiles) {
        final int commitMode = walCommitMode();
        // Every file is closed even when a flush fails; the first failure is rethrown after the last close.
        Throwable flushFailure = null;
        for (int columnIndex = 0, n = newColumnFiles.count(); columnIndex < n; columnIndex++) {
            flushFailure = fsyncAndCloseSegmentSwitchFile(commitMode, newColumnFiles.getDestPrimaryFd(columnIndex), flushFailure);
            flushFailure = fsyncAndCloseSegmentSwitchFile(commitMode, newColumnFiles.getDestAuxFd(columnIndex), flushFailure);
        }
        if (flushFailure instanceof Error e) {
            throw e;
        }
        if (flushFailure != null) {
            throw (RuntimeException) flushFailure;
        }
    }

    /**
     * Test hook, called inside {@link #commit0} and the sequencing of a prepared commit after the txn is
     * sequenced, so a test can interpose between the assignment and what the commit does next.
     */
    @TestOnly
    public interface DeferredCommitInterceptor {
        /**
         * Under a group window, before the writer records the txn as pending, so a test can interpose a peer
         * writer's flush to drive that race.
         */
        void onSequencedBeforePin(int walId, long seqTxn);

        /**
         * Under ADAPTIVE with no group window, before the writer re-checks the process fence and publishes the
         * txn as locally durable, so a test can poison the engine there.
         */
        default void onSequencedBeforeDurablePublish(int walId, long seqTxn) {
        }
    }

    @TestOnly
    public static volatile DeferredCommitInterceptor deferredCommitInterceptor;

    private void commit0(
            byte txnType,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            long lastPeriodHi,
            long replaceRangeLowTs,
            long replaceRangeHiTs,
            byte dedupMode
    ) {
        commit0(
                txnType,
                lastRefreshBaseTxn,
                lastRefreshTimestamp,
                lastPeriodHi,
                replaceRangeLowTs,
                replaceRangeHiTs,
                dedupMode,
                Long.MAX_VALUE
        );
    }

    private boolean commit0(
            byte txnType,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            long lastPeriodHi,
            long replaceRangeLowTs,
            long replaceRangeHiTs,
            byte dedupMode,
            long expectedSeqTxn
    ) {
        assert !isCommitPrepared : "a prepared commit reached commit0";
        checkDistressed();
        throwIfInColumnarWrite("commit");
        validatePreCommit(txnType, dedupMode);
        try {
            if (inTransaction() || dedupMode == WAL_DEDUP_MODE_REPLACE_RANGE) {
                // Flush before asking the sequencer. A conditional cleanup commit does not hold the sequencer lock
                // across append and fsync, so a fence rejection rolls back this unsequenced event. Under ADAPTIVE,
                // syncIfRequired puts the column and event files on the medium ahead of the sequencer record, and
                // getSequencerTxn does the same for a changed segment _meta before it asks. With no window,
                // getSequencerTxn also fdatasyncs the sequencer log; with a window, flushPendingDurable does the
                // batch's device flush.
                final int commitMode = walCommitMode();
                // Read the test hook once per commit: it is a static volatile on the hot path.
                final DeferredCommitInterceptor commitInterceptor = deferredCommitInterceptor;
                final long txnRowCount = appendAndFlushCommit(
                        txnType,
                        lastRefreshBaseTxn,
                        lastRefreshTimestamp,
                        lastPeriodHi,
                        replaceRangeLowTs,
                        replaceRangeHiTs,
                        dedupMode,
                        commitMode
                );
                return sequenceCommit(txnRowCount, expectedSeqTxn, commitMode, commitInterceptor, false);
            }
            return true;
        } catch (CairoException | TableReferenceOutOfDateException ex) {
            distressed = true;
            if (sequencer.isDataSyncFailureFatal(ex)) {
                dropPendingDurable();
                sequencer.handleDataSyncFailure(ex);
            }
            throw ex;
        } catch (Throwable th) {
            // If distressed, no need to rollback, WalWriter will not be used anymore
            if (!isDistressed()) {
                rollback0();
            }
            throw th;
        } finally {
            isCommittingData = false;
        }
    }

    // The part of a commit that precedes sequencing: appends the transaction's event record and flushes the
    // writer's column and event files at the commit mode's grade. Returns the transaction's row count.
    private long appendAndFlushCommit(
            byte txnType,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            long lastPeriodHi,
            long replaceRangeLowTs,
            long replaceRangeHiTs,
            byte dedupMode,
            int commitMode
    ) {
        final long txnRowCount = getUncommittedRowCount();

        this.isCommittingData = true;
        this.lastTxnType = txnType;
        this.lastReplaceRangeLowTs = replaceRangeLowTs;
        this.lastReplaceRangeHiTs = replaceRangeHiTs;
        this.lastDedupMode = dedupMode;
        this.lastMatViewRefreshBaseTxn = lastRefreshBaseTxn;
        this.lastMatViewRefreshTimestamp = lastRefreshTimestamp;
        this.lastMatViewPeriodHi = lastPeriodHi;
        if (txnRowCount == 0) {
            // Sometimes symbols are added but rows are cancelled, or raw remote mutators dirtied
            // column buffers before an empty replace-range commit. Rewind dirty offsets and drop
            // uncommitted symbols because empty transactions write no row data or symbol diffs.
            if (isRemoteColumnarDirty) {
                setAppendPosition(currentTxnStartRowNum);
                isRemoteColumnarDirty = false;
            }
            hasRemoteWritesInTxn = false;
            resetSymbolMaps();
        }

        lastSegmentTxn = events.appendData(
                txnType,
                currentTxnStartRowNum,
                segmentRowCount,
                txnMinTimestamp,
                txnMaxTimestamp,
                txnOutOfOrder,
                lastRefreshBaseTxn,
                lastRefreshTimestamp,
                lastPeriodHi,
                replaceRangeLowTs,
                replaceRangeHiTs,
                dedupMode
        );
        syncIfRequired(commitMode);
        return txnRowCount;
    }

    /**
     * Sequences the prepared record, see {@link #prepareCommit()}. The sequencer does no file IO of this
     * writer's own: the prepare flushed everything {@code nextSeqTxn} would. A concurrent structure change
     * still replays through {@link #applyMetadataChangeLog} on a NO_TXN answer, which can roll or rewrite the
     * prepared record. Any failure once the sequencer is asked distresses the writer: the caller cannot tell
     * whether the sequencer assigned the txn.
     */
    private void commitPrepared() {
        checkDistressed();
        final long txnRowCount = getUncommittedRowCount();
        if (txnRowCount != preparedRowCount) {
            // The prepared record covers preparedRowCount rows: sequencing it would drop the rows appended since,
            // or name rows that are gone. isCommitPrepared stays set, so the rollback or close that discards this
            // writer stops counting the record.
            distressed = true;
            throw CairoException.critical(0).put("rows changed under a prepared WAL commit [table=").put(tableToken.getTableName())
                    .put(", wal=").put(walId)
                    .put(", preparedRows=").put(preparedRowCount)
                    .put(", rows=").put(txnRowCount)
                    .put(']');
        }
        assert isCommittingData : "a prepared commit is not committing data";
        final int commitMode = walCommitMode();
        // Read the test hook once per commit: it is a static volatile on the hot path.
        final DeferredCommitInterceptor commitInterceptor = deferredCommitInterceptor;
        // From here on nothing abandons the record: the sequencer may assign it a txn.
        isCommitPrepared = false;
        try {
            sequenceCommit(txnRowCount, Long.MAX_VALUE, commitMode, commitInterceptor, true);
        } catch (Throwable th) {
            distressed = true;
            if (sequencer.isDataSyncFailureFatal(th)) {
                dropPendingDurable();
                sequencer.handleDataSyncFailure(th);
            }
            throw th;
        } finally {
            isCommittingData = false;
        }
    }

    // Sequences the transaction whose event record appendAndFlushCommit() appended, and finishes the commit.
    // Returns false when the sequencer fence rejected it. isGroupFlushDeferred leaves a due group flush to
    // flushDueGroupCommit() instead of running it here.
    private boolean sequenceCommit(
            long txnRowCount,
            long expectedSeqTxn,
            int commitMode,
            DeferredCommitInterceptor commitInterceptor,
            boolean isGroupFlushDeferred
    ) {
        final long seqTxn = getSequencerTxn(expectedSeqTxn);
        // A rejected txn leaves before the ADAPTIVE block, so it is never recorded as pending or durable.
        if (seqTxn == FENCE_REJECTED) {
            assert expectedSeqTxn != Long.MAX_VALUE : "an unconditional commit was fence-rejected";
            events.rollback();
            lastSegmentTxn--;
            rollback0();
            openNewSegment();
            return false;
        }
        if (commitMode == CommitMode.ADAPTIVE) {
            if (isDeviceFlushDeferred()) {
                // Test hook: the txn is sequenced and the sequencer pinned it with the assignment, so a peer's
                // markWriterDurable here cannot advance the frontier over it.
                if (commitInterceptor != null) {
                    commitInterceptor.onSequencedBeforePin(walId, seqTxn);
                }
                // The commit is sequenced and in the page cache, but not on the device. Record it as pending and leave
                // localDurableSeqTxn alone until the batch flush lands. recordPendingDurable flushes the backlog at once
                // if its oldest commit is W old; the background flusher covers commits that stop before then.
                recordPendingDurable(seqTxn, isGroupFlushDeferred);
            } else {
                if (commitInterceptor != null) {
                    commitInterceptor.onSequencedBeforeDurablePublish(walId, seqTxn);
                }
                // W=0: data, events and sequencer are already on the device. Re-check the process fence before
                // publishing.
                checkDistressed();
                seqTxnTracker.setLocalDurableSeqTxn(seqTxn);
            }
        }
        if (walTelemetryEnabled) {
            final long minTs = txnRowCount > 0 ? txnMinTimestamp : Numbers.LONG_NULL;
            final long maxTs = txnRowCount > 0 ? txnMaxTimestamp : Numbers.LONG_NULL;
            TelemetryWalTask.store(
                    telemetryWal,
                    TelemetryEvent.WAL_TXN_COMMITTED,
                    tableToken.getTableId(),
                    walId,
                    seqTxn,
                    txnRowCount,
                    txnRowCount,
                    0L,
                    minTs,
                    maxTs
            );
        }
        final boolean hasReplaceRange = lastReplaceRangeHiTs > lastReplaceRangeLowTs;
        // Reduce logging when telemetry is enabled; all the information is saved in sys.telemetry_wal
        LogRecord logLine = hasReplaceRange || !walTelemetryEnabled ? LOG.info() : LOG.debug();
        try {
            logLine.$("commit [wal=").$substr(pathRootSize, path).$(Files.SEPARATOR).$(segmentId)
                    .$(", segTxn=").$(lastSegmentTxn)
                    .$(", seqTxn=").$(seqTxn)
                    .$(", rowLo=").$(currentTxnStartRowNum).$(", rowHi=").$(segmentRowCount)
                    .$(", minTs=").$ts(timestampDriver, txnMinTimestamp).$(", maxTs=").$ts(timestampDriver, txnMaxTimestamp);
            if (hasReplaceRange) {
                logLine.$(", replaceRangeLo=").$ts(timestampDriver, lastReplaceRangeLowTs).$(", replaceRangeHi=").$ts(timestampDriver, lastReplaceRangeHiTs);
            }
        } finally {
            logLine.I$();
        }
        resetDataTxnProperties();
        mayRollSegmentOnNextRow();
        metrics.walMetrics().addRowsWritten(txnRowCount);
        // Track WAL commit for tables() function
        if (recentWriteTracker != null) {
            recentWriteTracker.recordWalWrite(
                    tableToken,
                    seqTxn,
                    lastTxnMaxTimestamp == -1 ? Numbers.LONG_NULL : lastTxnMaxTimestamp,
                    txnRowCount
            );
        }
        return true;
    }

    // What nextSeqTxn() flushes before it asks the sequencer, run by prepareCommit() so that sequencing the
    // prepared record does no file IO of this writer's own. Both calls do nothing for a file that has not
    // changed since its last flush, so nextSeqTxn() finds nothing left to flush.
    private void syncBeforeSequencingPreparedCommit(int commitMode) {
        try {
            events.syncBeforeSequencing(commitMode);
            syncSegmentFilesBeforeSequencing(commitMode);
        } catch (Throwable failure) {
            if (sequencer.isDataSyncFailureFatal(failure)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(failure);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    private void configureColumn(int columnIndex, int columnType) {
        final int dataColumnOffset = getDataColumnOffset(columnIndex);
        if (columnType > 0) {
            final MemoryMA dataMem = Vm.getPMARInstance(configuration);
            final MemoryMA auxMem = createAuxColumnMem(columnType);
            columns.extendAndSet(dataColumnOffset, dataMem);
            columns.extendAndSet(dataColumnOffset + 1, auxMem);
            configureNullSetters(nullSetters, columnType, dataMem, auxMem, columnIndex, symbolMapNullFlagsChanged, symbolMapNullFlags);
            rowValueIsNotNull.add(-1);
        } else {
            columns.extendAndSet(dataColumnOffset, NullMemory.INSTANCE);
            columns.extendAndSet(dataColumnOffset + 1, NullMemory.INSTANCE);
            nullSetters.add(NOOP);
            rowValueIsNotNull.add(COLUMN_DELETED_NULL_FLAG);
        }
    }

    private void configureColumns() {
        for (int i = 0; i < columnCount; i++) {
            configureColumn(i, metadata.getColumnType(i));
        }
    }

    private void configureEmptySymbol(int columnWriterIndex) {
        symbolMapReaders.extendAndSet(columnWriterIndex, EmptySymbolMapReader.INSTANCE);
        initialSymbolCounts.extendAndSet(columnWriterIndex, 0);
        localSymbolIds.extendAndSet(columnWriterIndex, 0);
        symbolMapNullFlags.extendAndSet(columnWriterIndex, false);
        symbolMapNullFlagsChanged.extendAndSet(columnWriterIndex, false);
        symbolMaps.extendAndSet(columnWriterIndex, new DirectCharSequenceIntHashMap(8, 0.5, SymbolTable.VALUE_NOT_FOUND));
        utf8SymbolMaps.extendAndSet(columnWriterIndex, new Utf8StringIntHashMap(8, 0.5, SymbolTable.VALUE_NOT_FOUND));
    }

    private void configureSymbolMapWriter(
            int columnWriterIndex,
            CharSequence columnName,
            int symbolCount,
            long columnNameTxn
    ) {
        if (symbolCount == 0) {
            configureEmptySymbol(columnWriterIndex);
            return;
        }

        // Copy or hard link symbol map files.
        FilesFacade ff = configuration.getFilesFacade();
        Path tempPath = Path.PATH.get();
        tempPath.of(configuration.getDbRoot()).concat(tableToken);
        int tempPathTripLen = tempPath.size();

        path.trimTo(pathSize);
        TableUtils.offsetFileName(tempPath, columnName, columnNameTxn);
        TableUtils.offsetFileName(path, columnName, COLUMN_NAME_TXN_NONE);
        if (-1 == ff.hardLink(tempPath.$(), path.$())) {
            // This is fine, Table Writer can rename or drop the column.
            LOG.info().$("failed to link offset file [from=").$(tempPath)
                    .$(", to=").$(path)
                    .$(", errno=").$(ff.errno())
                    .I$();
            configureEmptySymbol(columnWriterIndex);
            return;
        }

        tempPath.trimTo(tempPathTripLen);
        path.trimTo(pathSize);
        TableUtils.charFileName(tempPath, columnName, columnNameTxn);
        TableUtils.charFileName(path, columnName, COLUMN_NAME_TXN_NONE);
        if (-1 == ff.hardLink(tempPath.$(), path.$())) {
            // This is fine, Table Writer can rename or drop the column.
            LOG.info().$("failed to link char file [from=").$(tempPath)
                    .$(", to=").$(path)
                    .$(", errno=").$(ff.errno())
                    .I$();
            removeSymbolFiles(path, pathSize, columnName);
            configureEmptySymbol(columnWriterIndex);
            return;
        }

        tempPath.trimTo(tempPathTripLen);
        path.trimTo(pathSize);
        // Symbol map files always use SYMBOL format (.k/.v)
        IndexFactory.keyFileName(IndexType.BITMAP, tempPath, columnName, columnNameTxn);
        IndexFactory.keyFileName(IndexType.BITMAP, path, columnName, COLUMN_NAME_TXN_NONE);
        if (-1 == ff.hardLink(tempPath.$(), path.$())) {
            // This is fine, Table Writer can rename or drop the column.
            LOG.info().$("failed to link key file [from=").$(tempPath)
                    .$(", to=").$(path)
                    .$(", errno=").$(ff.errno())
                    .I$();
            removeSymbolFiles(path, pathSize, columnName);
            configureEmptySymbol(columnWriterIndex);
            return;
        }

        tempPath.trimTo(tempPathTripLen);
        path.trimTo(pathSize);
        // Symbol map files always use SYMBOL format (.k/.v); sealTxn is BITMAP-ignored.
        IndexFactory.valueFileName(IndexType.BITMAP, tempPath, columnName, columnNameTxn, -1L);
        IndexFactory.valueFileName(IndexType.BITMAP, path, columnName, COLUMN_NAME_TXN_NONE, -1L);
        if (-1 == ff.hardLink(tempPath.$(), path.$())) {
            // This is fine, Table Writer can rename or drop the column.
            LOG.info().$("failed to link value file [from=").$(tempPath)
                    .$(", to=").$(path)
                    .$(", errno=").$(ff.errno())
                    .I$();
            removeSymbolFiles(path, pathSize, columnName);
            configureEmptySymbol(columnWriterIndex);
            return;
        }

        path.trimTo(pathSize);
        SymbolMapReader symbolMapReader = new SymbolMapReaderImpl(
                configuration,
                path,
                columnName,
                COLUMN_NAME_TXN_NONE,
                symbolCount
        );

        symbolMapReaders.extendAndSet(columnWriterIndex, symbolMapReader);
        symbolMaps.extendAndSet(columnWriterIndex, new DirectCharSequenceIntHashMap(8, 0.5, SymbolTable.VALUE_NOT_FOUND));
        utf8SymbolMaps.extendAndSet(columnWriterIndex, new Utf8StringIntHashMap(8, 0.5, SymbolTable.VALUE_NOT_FOUND));
        initialSymbolCounts.extendAndSet(columnWriterIndex, symbolCount);
        localSymbolIds.extendAndSet(columnWriterIndex, 0);
        symbolMapNullFlags.extendAndSet(columnWriterIndex, symbolMapReader.containsNullValue());
        symbolMapNullFlagsChanged.extendAndSet(columnWriterIndex, false);
    }

    private void configureSymbolTable() {
        boolean initialized = false;
        boolean isTableSymbolTableUnreadable = false;
        int denseSymbolIndex = 0;

        for (int i = 0; i < columnCount; i++) {
            int columnType = metadata.getColumnType(i);
            if (!ColumnType.isSymbol(columnType)) {
                // Maintain sparse list of symbol writers
                // Note: we don't need to set initialSymbolCounts and symbolMapNullFlags values
                // here since we already filled it with -1 and false initially
                symbolMapReaders.extendAndSet(i, null);
                symbolMaps.extendAndSet(i, null);
                utf8SymbolMaps.extendAndSet(i, null);
            } else {
                if (txReader == null) {
                    txReader = new TxReader(ff);
                    columnVersionReader = new ColumnVersionReader();
                }

                if (!initialized && !isTableSymbolTableUnreadable) {
                    MillisecondClock milliClock = configuration.getMillisecondClock();
                    long spinLockTimeout = configuration.getSpinLockTimeout();

                    // todo: use own path
                    Path path = Path.PATH2.get();
                    path.of(configuration.getDbRoot()).concat(tableToken).concat(TXN_FILE_NAME);

                    // Does not matter which PartitionBy, as long as it is partitioned
                    // WAL tables must be partitioned
                    txReader.ofRO(path.$(), metadata.getTimestampType(), PartitionBy.DAY);
                    path.of(configuration.getDbRoot()).concat(tableToken).concat(COLUMN_VERSION_FILE_NAME);
                    columnVersionReader.ofRO(ff, path.$());

                    initialized = true;
                    long structureVersion = getMetadataVersion();
                    final long deadline = milliClock.getTicks() + spinLockTimeout;

                    try {
                        while (true) {
                            TableUtils.safeReadTxn(txReader, milliClock, spinLockTimeout);
                            if (txReader.getColumnStructureVersion() != structureVersion) {
                                initialized = false;
                                break;
                            }
                            // Names a _cv stuck behind _txn instead of looping on it; see ColumnVersionReader.readSafe.
                            columnVersionReader.readSafe(milliClock, spinLockTimeout, txReader.getColumnVersion());
                            throwIfTxnLiveAreaTorn();
                            if (txReader.getColumnVersion() == columnVersionReader.getVersion()) {
                                break;
                            }
                            if (isColumnVersionWaitOver(milliClock, deadline)) {
                                // As for unreadable symbol tables below.
                                LOG.error().$("_cv stays ahead of _txn, writing symbols in full [table=").$(tableToken)
                                        .$(", txnColumnVersion=").$(txReader.getColumnVersion())
                                        .$(", timeout=").$(spinLockTimeout).$("ms")
                                        .I$();
                                initialized = false;
                                isTableSymbolTableUnreadable = true;
                                break;
                            }
                        }
                    } catch (CairoException e) {
                        if (!e.isCvTorn() && !e.isTxnLiveAreaTorn()) {
                            throw e;
                        }
                        // The table's symbol tables only let this writer skip symbols the table already knows.
                        // Write every symbol value into the segment instead, and leave _txn and _cv to the table
                        // writer, which repairs them or suspends the table once WAL apply opens it.
                        LOG.error().$("could not read the table's symbol tables, writing symbols in full [table=").$(tableToken)
                                .$(", error=").$safe(e.getFlyweightMessage())
                                .I$();
                        initialized = false;
                        isTableSymbolTableUnreadable = true;
                    }
                }

                if (initialized) {
                    int symbolValueCount = txReader.getSymbolValueCount(denseSymbolIndex);
                    long symbolTableNameTxn = columnVersionReader.getSymbolTableNameTxn(i);
                    configureSymbolMapWriter(i, metadata.getColumnName(i), symbolValueCount, symbolTableNameTxn);
                } else {
                    // table on disk structure version does not match the structure version of the WalWriter
                    // it is not possible to re-use table symbol table because the column name may not match.
                    // The symbol counts stored as dense in _txn file and removal of symbols
                    // shifts the counts that's why it's not possible to find out the symbol count if metadata versions
                    // don't match.
                    configureSymbolMapWriter(i, metadata.getColumnName(i), 0, COLUMN_NAME_TXN_NONE);
                }
            }

            if (columnType == ColumnType.SYMBOL) {
                denseSymbolIndex++;
            }
        }
    }

    private MemoryMA createAuxColumnMem(int columnType) {
        return ColumnType.isVarSize(columnType) ? Vm.getPMARInstance(configuration) : null;
    }

    private SegmentColumnRollSink createSegmentColumnRollSink() {
        if (columnConversionSink == null) {
            columnConversionSink = new SegmentColumnRollSink();
        } else {
            columnConversionSink.clear();
        }
        return columnConversionSink;
    }

    private void doClose(boolean truncate) {
        if (open) {
            open = false;
            // Release every native resource even if one step throws: run every step, keep the first failure,
            // and rethrow it once everything is released.
            Throwable closeError = null;
            // dropPendingDurable() is synchronized, so the pending fields are cleared and the writer deregistered
            // before the fd-close steps below, which are not.
            try {
                dropPendingDurable();
            } catch (Throwable th) {
                closeError = th;
            }
            if (metadata != null) {
                try {
                    metadata.close(truncate, Vm.TRUNCATE_TO_POINTER);
                } catch (Throwable th) {
                    closeError = closeError != null ? closeError : th;
                }
            }
            if (events != null) {
                try {
                    events.close(truncate, Vm.TRUNCATE_TO_POINTER);
                } catch (Throwable th) {
                    closeError = closeError != null ? closeError : th;
                }
            }
            if (columnarAppender != null) {
                try {
                    columnarAppender.close();
                } catch (Throwable th) {
                    closeError = closeError != null ? closeError : th;
                }
                columnarAppender = null;
            }
            try {
                freeSymbolMapReaders();
            } catch (Throwable th) {
                closeError = closeError != null ? closeError : th;
            }
            try {
                freeColumns(truncate);
            } catch (Throwable th) {
                closeError = closeError != null ? closeError : th;
            }

            if (minSegmentLocked > -1) {
                try {
                    notifySegmentClosure(lastSegmentTxn, minSegmentLocked);
                } catch (Throwable th) {
                    closeError = closeError != null ? closeError : th;
                }
                minSegmentLocked = -1;
            }

            try {
                releaseWalLock();
            } finally {
                Misc.free(path);
                LOG.info().$("closed [table=").$(tableToken).I$();
            }
            // must happen after the WAL lock is released
            try {
                notifyWalClosure();
            } catch (Throwable th) {
                closeError = closeError != null ? closeError : th;
            }
            columnVersionReader = Misc.free(columnVersionReader);
            txReader = Misc.free(txReader);

            // All native resources are now released; surface the first close-time fault (if any) to the caller.
            sequencer.handleDataSyncFailure(closeError);
            CairoException.rethrowCleanupFailure(closeError);
        }
    }

    private void freeAndRemoveColumnPair(ObjList<MemoryMA> columns, int pi, int si) {
        final MemoryMA primaryColumn = columns.getAndSetQuick(pi, null);
        final MemoryMA secondaryColumn = columns.getAndSetQuick(si, null);
        // Both slots are detached from `columns` before either close, so a close that throws would leave the
        // other half unreachable. Under adaptive commit these closes sync (MemoryPMARImpl.close calls msync), so
        // they can fail: close both, then rethrow the first failure, as freeColumns does.
        Throwable closeError = null;
        try {
            primaryColumn.close(isTruncateFilesOnClose(), Vm.TRUNCATE_TO_POINTER);
        } catch (Throwable th) {
            closeError = th;
        }
        if (secondaryColumn != null) {
            try {
                secondaryColumn.close(isTruncateFilesOnClose(), Vm.TRUNCATE_TO_POINTER);
            } catch (Throwable th) {
                if (closeError == null) {
                    closeError = th;
                }
            }
        }
        CairoException.rethrowCleanupFailure(closeError);
    }

    private void freeColumns(boolean truncate) {
        // null check is because this method could be called from the constructor
        if (columns != null) {
            Throwable closeError = null;
            for (int i = 0, n = columns.size(); i < n; i++) {
                final MemoryMA m = columns.getQuick(i);
                if (m != null) {
                    try {
                        m.close(truncate, Vm.TRUNCATE_TO_POINTER);
                    } catch (Throwable th) {
                        // A close-time sync failure on one column must not leave the rest mapped. MemoryCMARWImpl.close
                        // unmaps before its fd sync, so the failed column is already released; doClose has cleared `open`, so
                        // no retry would reach the others. Rethrow the first failure afterwards.
                        if (closeError == null) {
                            closeError = th;
                        }
                    }
                }
            }
            CairoException.rethrowCleanupFailure(closeError);
        }
    }

    private void freeSymbolMapReaders() {
        Misc.freeObjListIfCloseable(symbolMapReaders);
        Misc.freeObjListIfCloseable(symbolMaps);
    }

    private Throwable fsyncAndCloseSegmentSwitchFile(int commitMode, long fd, Throwable flushFailure) {
        // A fixed-size column, the designated timestamp included, has no aux file, and a dropped or not-rolled
        // column can leave a -1 dest fd in the sink. fsyncAndClose(-1) throws, so the -1 sentinel goes to plain
        // close, a no-op on -1, as in the NOSYNC branch.
        if (commitMode == CommitMode.NOSYNC || fd == -1) {
            ff.close(fd);
            return flushFailure;
        }
        try {
            // fsyncAndClose closes the fd even when the flush fails
            ff.fsyncAndClose(fd);
        } catch (Throwable th) {
            if (flushFailure == null) {
                return th;
            }
        }
        return flushFailure;
    }

    private long getColumnStructureVersion() {
        // Sequencer metadata version is the same as column structure version of the table.
        return metadata.getMetadataVersion();
    }

    private SymbolTable getConversionSymbolMapReader(int columnIndex) {
        if (conversionSymbolTable == null) {
            conversionSymbolTable = new ConversionSymbolTable();
        }
        conversionSymbolTable.of(this, columnIndex);
        return conversionSymbolTable;
    }

    private SymbolMapWriterLite getConversionSymbolMapWriter(int columnIndex) {
        if (conversionSymbolMap == null) {
            conversionSymbolMap = new ConversionSymbolMapWriter();
        }
        conversionSymbolMap.of(this, columnIndex);
        return conversionSymbolMap;
    }

    private long getDataAppendPageSize() {
        return tableToken.isSystem() ? configuration.getSystemWalDataAppendPageSize() : configuration.getWalDataAppendPageSize();
    }

    private long getSequencerTxn() {
        return getSequencerTxn(Long.MAX_VALUE, ANY_STRUCTURE_VERSION);
    }

    private long getSequencerTxn(long expectedSeqTxn) {
        return getSequencerTxn(expectedSeqTxn, ANY_STRUCTURE_VERSION);
    }

    /**
     * Sequences the pending transaction. {@code Long.MAX_VALUE} sequences it unconditionally; any other
     * {@code expectedSeqTxn} sequences it only while that is still the table's latest txn, and returns
     * {@code FENCE_REJECTED} otherwise.
     * <p>
     * When the table's structure is ahead of this writer's, the writer applies the structural changes and tries
     * again. A {@code requiredStructureVersion} other than {@link #ANY_STRUCTURE_VERSION} names the structure the
     * transaction depends on: once the writer has moved past it, the transaction stays unsequenced and the method
     * returns {@code NO_TXN}.
     */
    private long getSequencerTxn(long expectedSeqTxn, long requiredStructureVersion) {
        try {
            long seqTxn;
            do {
                final long txnRowCount = segmentRowCount - currentTxnStartRowNum;
                seqTxn = expectedSeqTxn == Long.MAX_VALUE
                        ? nextSeqTxn(getColumnStructureVersion(), txnMinTimestamp, txnMaxTimestamp, txnRowCount)
                        : nextSeqTxnIfLastTxn(expectedSeqTxn, getColumnStructureVersion(), txnMinTimestamp, txnMaxTimestamp, txnRowCount);
                if (seqTxn == NO_TXN) {
                    applyMetadataChangeLog(Long.MAX_VALUE);
                    if (requiredStructureVersion != ANY_STRUCTURE_VERSION) {
                        // The sequencer refuses a txn only for a structure version behind its own. The caller
                        // checked the required version against this writer's before the record, so the
                        // writer has moved past it now.
                        assert getColumnStructureVersion() != requiredStructureVersion;
                        return NO_TXN;
                    }
                }
            } while (seqTxn == NO_TXN);
            return seqTxn == FENCE_REJECTED ? seqTxn : (lastSeqTxn = seqTxn);
        } catch (Throwable failure) {
            if (sequencer.isDataSyncFailureFatal(failure)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(failure);
            }
            CairoException.rethrowCleanupFailure(failure);
            return NO_TXN;
        }
    }

    private boolean hasDirtyColumns(long currentTxnStartRowNum) {
        for (int i = 0; i < columnCount; i++) {
            long writtenCount = rowValueIsNotNull.getQuick(i);
            if (writtenCount >= currentTxnStartRowNum && writtenCount != COLUMN_DELETED_NULL_FLAG) {
                return true;
            }
        }
        return false;
    }

    private boolean hasDirtySymbolMaps() {
        for (int i = 0, n = symbolMaps.size(); i < n; i++) {
            final DirectCharSequenceIntHashMap symbolMap = symbolMaps.getQuick(i);
            if (symbolMap != null && symbolMap.size() > 0) {
                return true;
            }
            final Utf8StringIntHashMap dbcsSymbolMap = utf8SymbolMaps.getQuick(i);
            if (dbcsSymbolMap != null && dbcsSymbolMap.size() > 0) {
                return true;
            }
            if (symbolMapReaders.getQuick(i) != null && symbolMapNullFlagsChanged.get(i)) {
                return true;
            }
        }
        return false;
    }

    private boolean inTransaction() {
        return segmentRowCount > currentTxnStartRowNum;
    }

    private boolean isTruncateFilesOnClose() {
        return walDirectoryPolicy.truncateFilesOnClose();
    }

    private void markColumnRemoved(int columnIndex, int columnType) {
        if (ColumnType.isSymbol(columnType)) {
            removeSymbolMapReader(columnIndex);
        }
        final int pi = getDataColumnOffset(columnIndex);
        final int si = getAuxColumnOffset(columnIndex);
        freeNullSetter(nullSetters, columnIndex);
        freeAndRemoveColumnPair(columns, pi, si);
        rowValueIsNotNull.setQuick(columnIndex, COLUMN_DELETED_NULL_FLAG);
    }

    private void mayRollSegmentOnNextRow() {
        if (rollSegmentOnNextRow) {
            return;
        }
        rollSegmentOnNextRow = (segmentRowCount >= configuration.getWalSegmentRolloverRowCount())
                || breachedRolloverSizeThreshold()
                || (lastSegmentTxn > Integer.MAX_VALUE - 2);
    }

    private void openColumnFiles(CharSequence columnName, int columnType, int columnIndex, int pathTrimToLen) {
        try {
            final MemoryMA dataMem = getDataColumn(columnIndex);
            totalSegmentsSize += dataMem.getAppendOffset();
            dataMem.close(isTruncateFilesOnClose(), Vm.TRUNCATE_TO_POINTER);
            dataMem.of(
                    ff,
                    dFile(path.trimTo(pathTrimToLen), columnName),
                    getDataAppendPageSize(),
                    -1,
                    MemoryTag.MMAP_TABLE_WAL_WRITER,
                    configuration.getWriterFileOpenOpts(),
                    columnsMadviseMode
            );
            // A WAL data column is append-only (put* appends; the cursor moves only by jumpTo or truncate), so
            // under ADAPTIVE the MS_SYNC msync can be narrowed to the written range. Other modes keep
            // appendOnly=false and sync the full extent. Set after every of(), because WAL reuses the memory
            // across segments.
            final boolean columnAppendOnly = walCommitMode() == CommitMode.ADAPTIVE;
            dataMem.setAppendOnly(columnAppendOnly);

            final MemoryMA auxMem = getAuxColumn(columnIndex);
            if (auxMem != null) {
                totalSegmentsSize += auxMem.getAppendOffset();
                auxMem.close(isTruncateFilesOnClose(), Vm.TRUNCATE_TO_POINTER);
                ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
                columnTypeDriver.configureAuxMemMA(
                        ff,
                        auxMem,
                        iFile(path.trimTo(pathTrimToLen), columnName),
                        getDataAppendPageSize(),
                        MemoryTag.MMAP_TABLE_WAL_WRITER,
                        configuration.getWriterFileOpenOpts(),
                        columnsMadviseMode
                );
                // The aux column is append-only too; configureAuxMemMA reopens it with of(), so set the flag afterwards.
                auxMem.setAppendOnly(columnAppendOnly);
            }
        } finally {
            path.trimTo(pathTrimToLen);
        }
    }

    private void openNewSegment() {
        // Flush the pending batch before the segment roll, under the writer monitor, so a flusher that takes
        // it afterwards finds nothing pending. A no-op when nothing is pending.
        flushPendingDurable();
        boolean refreshed = refreshSymbolWatermarks();
        final int newSegmentId = segmentId + 1;
        final long oldLastSegmentTxn = lastSegmentTxn;
        // Declared out here (not inside the try) so the finally can release it: under non-NOSYNC the
        // segment-dir fd is opened below for a durability fsync, and a column/event file open between
        // that open and the success fsyncAndClose can fault - which would otherwise leak the fd.
        long dirFd = -1;
        try {
            totalSegmentsRowCount += Math.max(0, segmentRowCount);
            currentTxnStartRowNum = 0;
            rowValueIsNotNull.fill(0, columnCount, -1);
            final int segmentPathLen = createSegmentDir(newSegmentId);
            segmentId = newSegmentId;
            final int commitMode = walCommitMode();
            if (Os.isWindows() || commitMode == CommitMode.NOSYNC) {
                dirFd = -1;
            } else {
                dirFd = TableUtils.openRONoCache(ff, path.$(), LOG);
            }

            for (int i = 0; i < columnCount; i++) {
                int columnType = metadata.getColumnType(i);
                if (columnType > 0) {
                    final CharSequence columnName = metadata.getColumnName(i);
                    openColumnFiles(columnName, columnType, i, segmentPathLen);

                    if (columnType == ColumnType.SYMBOL && symbolMapReaders.size() > 0) {
                        final SymbolMapReader reader = symbolMapReaders.getQuick(i);
                        if (!refreshed) {
                            // fallback: use stale reader counts, possibly stale
                            initialSymbolCounts.set(i, reader.getSymbolCount());
                            symbolMapNullFlags.set(i, reader.containsNullValue());
                        }
                        localSymbolIds.set(i, 0);
                        symbolMapNullFlagsChanged.set(i, false);
                        symbolMaps.getQuick(i).clear();
                        utf8SymbolMaps.getQuick(i).clear();
                    }
                } else {
                    rowValueIsNotNull.setQuick(i, COLUMN_DELETED_NULL_FLAG);
                }
            }

            segmentRowCount = 0;
            isRemoteColumnarDirty = false;
            hasRemoteWritesInTxn = false;
            metadata.switchTo(path, segmentPathLen, isTruncateFilesOnClose());
            totalSegmentsSize += events.size();
            events.openEventFile(path, segmentPathLen, isTruncateFilesOnClose(), tableToken.isSystem());
            if (commitMode != CommitMode.NOSYNC) {
                events.sync(commitMode);
            }

            if (dirFd != -1) {
                final long fd = dirFd;
                dirFd = -1; // fsyncAndClose closes the fd even when the flush fails.
                ff.fsyncAndClose(fd);
                fsyncSegmentDirEntries(commitMode, newSegmentId);
            }
            lastSegmentTxn = -1;
            path.trimTo(pathSize).slash().put(newSegmentId);
            LOG.debug().$("opened WAL segment [path=").$substr(pathRootSize, path).I$();
        } finally {
            if (dirFd != -1) {
                // A column/event file open above faulted before the success fsyncAndClose; release the
                // segment-dir fd. No fsync: the segment is being abandoned.
                ff.close(dirFd);
            }
            int oldMinSegmentLocked = minSegmentLocked;
            if (moveMinSegmentLock(newSegmentId)) {
                notifySegmentClosure(oldLastSegmentTxn, oldMinSegmentLocked);
            }
            path.trimTo(pathSize);
        }
    }

    /**
     * Refreshes symbol watermarks from _txn/_cv files on segment rollover.
     * Returns true if refresh succeeded, false if skipped (version mismatch or first open).
     */
    private boolean refreshSymbolWatermarks() {
        // Skip on first open - configureSymbolTable() hasn't run yet
        if (segmentId < 0) {
            return false;
        }

        // Count actual symbol columns
        int symbolColumnCount = 0;
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                symbolColumnCount++;
            }
        }
        if (symbolColumnCount == 0) {
            return true; // No symbols, nothing to refresh
        }

        // Lazy init readers if needed
        if (txReader == null) {
            txReader = new TxReader(ff);
        }
        if (columnVersionReader == null) {
            columnVersionReader = new ColumnVersionReader();
        }

        // Read _txn and _cv files
        MillisecondClock milliClock = configuration.getMillisecondClock();
        long spinLockTimeout = configuration.getSpinLockTimeout();

        Path txPath = Path.PATH2.get();
        txPath.of(configuration.getDbRoot()).concat(tableToken).concat(TXN_FILE_NAME);
        txReader.ofRO(txPath.$(), metadata.getTimestampType(), PartitionBy.DAY);

        txPath.of(configuration.getDbRoot()).concat(tableToken).concat(COLUMN_VERSION_FILE_NAME);
        columnVersionReader.ofRO(ff, txPath.$());

        long structureVersion = getMetadataVersion();
        final long deadline = milliClock.getTicks() + spinLockTimeout;
        try {
            while (true) {
                TableUtils.safeReadTxn(txReader, milliClock, spinLockTimeout);
                if (txReader.getColumnStructureVersion() != structureVersion) {
                    return false; // Version mismatch - caller should use fallback
                }
                // Names a _cv stuck behind _txn instead of looping on it; see ColumnVersionReader.readSafe.
                columnVersionReader.readSafe(milliClock, spinLockTimeout, txReader.getColumnVersion());
                throwIfTxnLiveAreaTorn();
                if (txReader.getColumnVersion() == columnVersionReader.getVersion()) {
                    break;
                }
                if (isColumnVersionWaitOver(milliClock, deadline)) {
                    // Keep the counts this writer already has, as on a version mismatch.
                    LOG.error().$("_cv stays ahead of _txn, keeping symbol watermarks [table=").$(tableToken)
                            .$(", txnColumnVersion=").$(txReader.getColumnVersion())
                            .$(", timeout=").$(spinLockTimeout).$("ms")
                            .I$();
                    return false;
                }
            }
        } catch (CairoException e) {
            if (!e.isCvTorn() && !e.isTxnLiveAreaTorn()) {
                throw e;
            }
            // Keep the counts this writer already has, as on a version mismatch; see configureSymbolTable().
            LOG.error().$("could not refresh symbol watermarks from the table [table=").$(tableToken)
                    .$(", error=").$safe(e.getFlyweightMessage())
                    .I$();
            return false;
        }

        // Update each symbol column
        int denseSymbolIndex = 0;
        for (int i = 0; i < columnCount; i++) {
            int columnType = metadata.getColumnType(i);
            if (!ColumnType.isSymbol(columnType)) {
                continue;
            }

            int symbolValueCount = txReader.getSymbolValueCount(denseSymbolIndex);
            long symbolTableNameTxn = columnVersionReader.getSymbolTableNameTxn(i);
            SymbolMapReader reader = symbolMapReaders.getQuick(i);

            if (reader == EmptySymbolMapReader.INSTANCE) {
                if (symbolValueCount > 0) {
                    // Upgrade empty reader to real reader (re-hardlinks files).
                    // Null out list entries after freeing so that doClose() does not
                    // double-close if configureSymbolMapWriter() throws below.
                    Misc.free(symbolMaps.getQuick(i));
                    symbolMaps.setQuick(i, null);
                    configureSymbolMapWriter(i, metadata.getColumnName(i), symbolValueCount, symbolTableNameTxn);
                } else {
                    // Still empty - ensure watermarks are reset (not stale from previous segments)
                    initialSymbolCounts.set(i, 0);
                    symbolMapNullFlags.set(i, false);
                }
            } else {
                SymbolMapReaderImpl readerImpl = (SymbolMapReaderImpl) reader;
                if (readerImpl.needsReopen(symbolTableNameTxn)) {
                    // Capacity rebuild - re-hardlink and reopen via configureSymbolMapWriter.
                    // Null out list entries after freeing so that doClose() does not
                    // double-close if configureSymbolMapWriter() throws below.
                    Misc.free(readerImpl);
                    symbolMapReaders.setQuick(i, null);
                    Misc.free(symbolMaps.getQuick(i));
                    symbolMaps.setQuick(i, null);
                    // Remove old symbol files before re-hardlinking (files exist from previous segment)
                    removeSymbolFiles(path, pathSize, metadata.getColumnName(i));
                    configureSymbolMapWriter(i, metadata.getColumnName(i), symbolValueCount, symbolTableNameTxn);
                } else {
                    // Just update count (extends memory mappings)
                    readerImpl.updateSymbolCount(symbolValueCount);
                    initialSymbolCounts.set(i, symbolValueCount);
                    symbolMapNullFlags.set(i, readerImpl.containsNullValue());
                }
            }

            denseSymbolIndex++;
        }
        return true;
    }

    private void removeSymbolFiles(Path path, int rootLen, CharSequence columnName) {
        // Symbol files in WAL directory are hard links to symbol files in the table.
        // Removing them does not affect the allocated disk space, and it is just
        // making directory tidy. On Windows OS, removing hard link can trigger
        // ACCESS_DENIED error, caused by the fact hard link destination file is open.
        // For those reasons we do not put maximum effort into removing the files here.

        // Symbol map files always use SYMBOL format (.k/.v); sealTxn is BITMAP-ignored.
        path.trimTo(rootLen);
        IndexFactory.valueFileName(IndexType.BITMAP, path, columnName, COLUMN_NAME_TXN_NONE, -1L);
        ff.removeQuiet(path.$());

        path.trimTo(rootLen);
        IndexFactory.keyFileName(IndexType.BITMAP, path, columnName, COLUMN_NAME_TXN_NONE);
        ff.removeQuiet(path.$());

        path.trimTo(rootLen);
        TableUtils.charFileName(path, columnName, COLUMN_NAME_TXN_NONE);
        ff.removeQuiet(path.$());

        path.trimTo(rootLen);
        TableUtils.offsetFileName(path, columnName, COLUMN_NAME_TXN_NONE);
        ff.removeQuiet(path.$());
    }

    private void removeSymbolMapReader(int index) {
        Misc.freeIfCloseable(symbolMapReaders.getAndSetQuick(index, null));
        Misc.free(symbolMaps.getAndSetQuick(index, null));
        utf8SymbolMaps.setQuick(index, null);
        initialSymbolCounts.set(index, -1);
        localSymbolIds.set(index, 0);
        symbolMapNullFlags.set(index, false);
        symbolMapNullFlagsChanged.set(index, false);
        removeSymbolFiles(path, pathSize, metadata.getColumnName(index));
    }

    private void renameColumnFiles(int columnType, CharSequence columnName, CharSequence newName) {
        path.trimTo(pathSize).slash().put(segmentId);
        final Path tempPath = Path.PATH.get().of(path);

        if (ColumnType.isVarSize(columnType)) {
            final int trimTo = path.size();
            iFile(path, columnName);
            iFile(tempPath, newName);
            if (ff.rename(path.$(), tempPath.$()) != Files.FILES_RENAME_OK) {
                throw CairoException.critical(ff.errno())
                        .put("could not rename WAL column file [from=").put(path)
                        .put(", to=").put(tempPath)
                        .put(']');
            }
            path.trimTo(trimTo);
            tempPath.trimTo(trimTo);
        }

        dFile(path, columnName);
        dFile(tempPath, newName);
        if (ff.rename(path.$(), tempPath.$()) != Files.FILES_RENAME_OK) {
            throw CairoException.critical(ff.errno()).put("could not rename WAL column file [from=").put(path).put(", to=").put(tempPath).put(']');
        }
    }

    private void resetDataTxnProperties() {
        currentTxnStartRowNum = segmentRowCount;
        txnMinTimestamp = Long.MAX_VALUE;
        // Store the max timestamp before resetting for tracking purposes
        lastTxnMaxTimestamp = txnMaxTimestamp;
        txnMaxTimestamp = -1;
        txnOutOfOrder = false;
        isRemoteColumnarDirty = false;
        hasRemoteWritesInTxn = false;
        resetSymbolMaps();
    }

    void throwIfCommitPrepared(CharSequence operation) {
        if (isCommitPrepared) {
            throw CairoException.critical(0).put("cannot ").put(operation).put(" while a WAL commit is prepared [table=")
                    .put(tableToken.getTableName())
                    .put(", wal=").put(walId)
                    .put(']');
        }
    }

    private void throwIfInColumnarWrite(CharSequence operation) {
        if (isInColumnarWrite()) {
            throw CairoException.nonCritical().put("cannot ").put(operation).put(" during columnar write");
        }
    }

    private void resetSymbolMaps() {
        final int numOfColumns = symbolMaps.size();
        for (int i = 0; i < numOfColumns; i++) {
            final var symbolMap = symbolMaps.getQuick(i);
            if (symbolMap != null && symbolMap.size() > 0) {
                symbolMap.clear();
            }

            final Utf8StringIntHashMap dbcsSymbolMap = utf8SymbolMaps.getQuick(i);
            if (dbcsSymbolMap != null && dbcsSymbolMap.size() > 0) {
                dbcsSymbolMap.clear();
            }

            final SymbolMapReader reader = symbolMapReaders.getQuick(i);
            if (reader != null) {
                initialSymbolCounts.set(i, reader.getSymbolCount());
                localSymbolIds.set(i, 0);
                symbolMapNullFlags.set(i, reader.containsNullValue());
                symbolMapNullFlagsChanged.set(i, false);
            }
        }
    }

    private void rollLastWalEventRecord(int newSegmentId, long uncommittedRows) {
        if (isCommittingData) {
            // Sometimes we only want to add a column without committing the data in the current wal segments in ILP.
            // When this happens the data stays in the WAL column files but is not committed
            // and the events file don't have a record about the column add transaction.
            // In this case we DO NOT roll back the last record in the events file.
            events.rollback();
        }
        path.trimTo(pathSize).slash().put(newSegmentId);
        events.openEventFile(path, path.size(), isTruncateFilesOnClose(), tableToken.isSystem());
        lastSegmentTxn = -1;
        if (isCommittingData) {
            // When current transaction is not a data transaction but a column add transaction
            // there is no need to add a record about it to the new segment event file.
            lastSegmentTxn = events.appendData(
                    lastTxnType,
                    0,
                    uncommittedRows,
                    txnMinTimestamp,
                    txnMaxTimestamp,
                    txnOutOfOrder,
                    lastMatViewRefreshBaseTxn,
                    lastMatViewRefreshTimestamp,
                    lastMatViewPeriodHi,
                    lastReplaceRangeLowTs,
                    lastReplaceRangeHiTs,
                    lastDedupMode
            );
        }
        final int commitMode = walCommitMode();
        events.sync(commitMode);
        if (isCommittingData && commitMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred()) {
            // The commit's own pre-sequencing barrier (syncIfRequired) ran on the old segment before the sequencer
            // answered NO_TXN, and the commit sequences this copy as soon as the change log is applied. Under W>0
            // sync() above writes nothing back: without this barrier the batched sequencer flush would acknowledge
            // the txn durable while its record is still only in the page cache.
            events.barrierFsync();
        }
    }

    private void rollUncommittedToNewSegment(int convertColumnIndex, int convertToColumnType) {
        // As in openNewSegment(), flush the pending batch and deregister before the current segment's column
        // files are closed or replaced, so the background flusher cannot race the fd close. The structural
        // callers come through apply(), which has already flushed, so this is a no-op for them.
        flushPendingDurable();
        final long uncommittedRows = getUncommittedRowCount();
        final long oldLastSegmentTxn = lastSegmentTxn;
        long rowsRemainInCurrentSegment = currentTxnStartRowNum;

        if (uncommittedRows > 0) {
            final int oldSegmentId = segmentId;
            final int newSegmentId = segmentId + 1;
            if (newSegmentId > WalUtils.SEG_MAX_ID) {
                throw CairoException.critical(0)
                        .put("cannot roll over to new segment due to SEG_MAX_ID overflow [table=").put(tableToken)
                        .put(", walId=").put(walId)
                        .put(", segmentId=").put(newSegmentId).put(']');
            }
            try {
                createSegmentDir(newSegmentId);
                path.trimTo(pathSize);
                SegmentColumnRollSink columnRollSink = createSegmentColumnRollSink();
                rowValueIsNotNull.fill(0, columnCount, -1);

                int columnsToRoll = convertColumnIndex == -1 ? columnCount : columnCount - 1;
                try {
                    final int timestampIndex = metadata.getTimestampIndex();

                    if (convertColumnIndex < 0) {
                        LOG.info().$("rolling uncommitted rows to new segment [wal=")
                                .$(path).$(Files.SEPARATOR).$(oldSegmentId)
                                .$(", lastSegmentTxn=").$(lastSegmentTxn)
                                .$(", newSegmentId=").$(newSegmentId)
                                .$(", skipRows=").$(rowsRemainInCurrentSegment)
                                .$(", rowCount=").$(uncommittedRows)
                                .I$();
                    } else {
                        int existingType = metadata.getColumnType(convertColumnIndex);
                        LOG.info().$("rolling uncommitted rows to new segment with type conversion [wal=")
                                .$(path).$(Files.SEPARATOR).$(oldSegmentId)
                                .$(", lastSegmentTxn=").$(lastSegmentTxn)
                                .$(", newSegmentId=").$(newSegmentId)
                                .$(", skipRows=").$(rowsRemainInCurrentSegment)
                                .$(", rowCount=").$(uncommittedRows)
                                .$(", existingType=").$(ColumnType.nameOf(existingType))
                                .$(", newType=").$(ColumnType.nameOf(convertToColumnType))
                                .I$();
                    }

                    final int commitMode = walCommitMode();
                    for (int columnIndex = 0; columnIndex < columnsToRoll; columnIndex++) {
                        // Allocate space for new column in columnRollSink and move to next record
                        // Do it for deleted columns too, it will be skipped in exactly same way in switchColumnsToNewSegment
                        columnRollSink.nextColumn();
                        final int columnType = metadata.getColumnType(columnIndex);
                        if (columnType > 0) {
                            final MemoryMA primaryColumn = getDataColumn(columnIndex);
                            final MemoryMA secondaryColumn = getAuxColumn(columnIndex);
                            final String columnName = metadata.getColumnName(columnIndex);

                            SymbolMapWriterLite symbolMapWriter = null;
                            SymbolTable symbolTable = null;
                            if (columnIndex == convertColumnIndex) {
                                if (ColumnType.isSymbol(convertToColumnType)) {
                                    // New column destination is the column with last index
                                    symbolMapWriter = getConversionSymbolMapWriter(columnCount - 1);
                                }
                                if (ColumnType.isSymbol(columnType)) {
                                    symbolTable = getConversionSymbolMapReader(columnIndex);
                                }
                            }

                            int colType = columnIndex == timestampIndex ? -columnType : columnType;
                            int newColumnType = columnIndex == convertColumnIndex ? convertToColumnType : colType;
                            // Saves existing segment file offsets and new file sizes in columnRollSink.
                            CopyWalSegmentUtils.rollColumnToSegment(
                                    ff,
                                    configuration.getWriterFileOpenOpts(),
                                    primaryColumn,
                                    secondaryColumn,
                                    path,
                                    newSegmentId,
                                    columnName,
                                    colType,
                                    currentTxnStartRowNum,
                                    uncommittedRows,
                                    columnRollSink,
                                    commitMode,
                                    newColumnType,
                                    symbolTable,
                                    symbolMapWriter
                            );
                        } else {
                            // Deleted column
                            rowValueIsNotNull.setQuick(columnIndex, COLUMN_DELETED_NULL_FLAG);
                        }
                    }
                } catch (Throwable e) {
                    closeSegmentSwitchFiles(columnRollSink);
                    throw e;
                }
                switchColumnsToNewSegment(columnRollSink, columnsToRoll, convertColumnIndex);
                rollLastWalEventRecord(newSegmentId, uncommittedRows);
                if (CommitMode.isPowerLossDurable(walCommitMode())) {
                    // Make the new segment's names durable, as openNewSegment does for the segments it
                    // opens: the rolled column and event files in the segment directory, then the segment
                    // directory in the WAL directory. A commit can sequence the rolled rows right after this
                    // returns. fsyncDirDurable skips a restricted (Windows) file system, which cannot open a
                    // directory for fsync.
                    TableUtils.fsyncDirDurable(ff, path.trimTo(pathSize).slash().put(newSegmentId).$());
                    TableUtils.fsyncDirDurable(ff, path.trimTo(pathSize).$());
                }
                segmentId = newSegmentId;
                segmentRowCount = uncommittedRows;
                currentTxnStartRowNum = 0;
            } finally {
                int oldMinSegmentLocked = minSegmentLocked;
                if (moveMinSegmentLock(newSegmentId)) {
                    notifySegmentClosure(oldLastSegmentTxn, oldMinSegmentLocked);
                }
            }
        } else if (segmentRowCount > 0 && uncommittedRows == 0) {
            rollSegmentOnNextRow = true;
        }
    }

    private void rowAppend(ObjList<Runnable> activeNullSetters, long rowTimestamp) {
        for (int i = 0; i < columnCount; i++) {
            if (rowValueIsNotNull.getQuick(i) < segmentRowCount) {
                activeNullSetters.getQuick(i).run();
            }
        }

        if (rowTimestamp > txnMaxTimestamp) {
            txnMaxTimestamp = rowTimestamp;
        } else {
            txnOutOfOrder |= (txnMaxTimestamp != rowTimestamp);
        }
        if (rowTimestamp < txnMinTimestamp) {
            txnMinTimestamp = rowTimestamp;
        }

        segmentRowCount++;
    }

    private void setAppendPosition(final long segmentRowCount) {
        for (int i = 0; i < columnCount; i++) {
            int type = metadata.getColumnType(i);
            if (type > 0) {
                setAppendPosition0(i, segmentRowCount);
                rowValueIsNotNull.setQuick(i, segmentRowCount - 1);
            }
        }
    }

    private void setAppendPosition0(int columnIndex, long segmentRowCount) {
        MemoryMA dataMem = getDataColumn(columnIndex);
        MemoryMA auxMem = getAuxColumn(columnIndex);
        int columnType = metadata.getColumnType(columnIndex);
        if (columnType > 0) { // Not deleted
            final long rowCount = Math.max(0, segmentRowCount);
            final long dataMemOffset;
            if (ColumnType.isVarSize(columnType)) {
                assert auxMem != null;
                dataMemOffset = ColumnType.getDriver(columnType).setAppendAuxMemAppendPosition(auxMem, dataMem, columnType, rowCount);
            } else {
                dataMemOffset = rowCount << ColumnType.getWalDataColumnShl(columnType, columnIndex == metadata.getTimestampIndex());
            }
            dataMem.jumpTo(dataMemOffset);
        }
    }

    /**
     * Whether the structural null backfill msyncs with MS_ASYNC: under ASYNC, and under ADAPTIVE with a group
     * window, where the msync flushes nothing and the barrierFsync that follows writes the pages back and orders
     * them.
     */
    private boolean isAdaptiveMsyncAsync(int commitMode) {
        return commitMode == CommitMode.ASYNC
                || (commitMode == CommitMode.ADAPTIVE && isDeviceFlushDeferred());
    }

    private void setColumnNull(int columnType, int columnIndex, long rowCount, int commitMode) {
        if (ColumnType.isVarSize(columnType)) {
            final ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
            setVarColumnDataFileNull(columnTypeDriver, columnIndex, rowCount, commitMode);
            setVarColumnAuxFileNull(columnTypeDriver, columnIndex, rowCount, commitMode);
        } else {
            setFixColumnNulls(columnType, columnIndex, rowCount);
        }
    }

    private void setFixColumnNulls(int type, int columnIndex, long rowCount) {
        MemoryMA fixedSizeColumn = getDataColumn(columnIndex);
        long columnFileSize = rowCount * ColumnType.sizeOf(type);
        fixedSizeColumn.jumpTo(columnFileSize);
        if (columnFileSize > 0) {
            long address = TableUtils.mapRW(ff, fixedSizeColumn.getFd(), columnFileSize, MEM_TAG);
            try {
                TableUtils.setNull(type, address, rowCount);
            } finally {
                ff.munmap(address, columnFileSize, MEM_TAG);
            }
            ff.fsync(fixedSizeColumn.getFd());
        }
    }

    private void setRowValueNotNull(int columnIndex) {
        assert rowValueIsNotNull.getQuick(columnIndex) != segmentRowCount;
        rowValueIsNotNull.setQuick(columnIndex, segmentRowCount);
    }

    private void setVarColumnAuxFileNull(
            ColumnTypeDriver columnTypeDriver,
            int columnIndex,
            long rowCount,
            int commitMode
    ) {
        MemoryMA auxMem = getAuxColumn(columnIndex);
        final long auxMemSize = columnTypeDriver.getAuxVectorSize(rowCount);
        auxMem.jumpTo(auxMemSize);
        if (rowCount > 0) {
            final long auxMemAddr = TableUtils.mapRW(ff, auxMem.getFd(), auxMemSize, MEM_TAG);
            try {
                columnTypeDriver.setFullAuxVectorNull(auxMemAddr, rowCount);
                if (commitMode != CommitMode.NOSYNC) {
                    ff.msync(auxMemAddr, auxMemSize, isAdaptiveMsyncAsync(commitMode));
                }
            } finally {
                ff.munmap(auxMemAddr, auxMemSize, MEM_TAG);
            }
            // As in syncAdaptiveEventsBeforeSequencing, barrierFsync writes the bytes back and orders them ahead
            // of the sequencer record; msync(MS_SYNC) alone would depend on the kernel treating it as a
            // range fsync. This structural path never runs syncIfRequired0's per-column loop, so the backfill
            // takes its own barrier.
            if (commitMode == CommitMode.ADAPTIVE) {
                ff.barrierFsync(auxMem.getFd());
            }
        }
    }

    private void setVarColumnDataFileNull(ColumnTypeDriver columnTypeDriver, int columnIndex, long rowCount, int commitMode) {
        MemoryMA dataMem = getDataColumn(columnIndex);
        final long varColSize = rowCount * columnTypeDriver.getDataVectorMinEntrySize();
        dataMem.jumpTo(varColSize);
        if (rowCount > 0 && varColSize > 0) {
            final long dataMemAddr = TableUtils.mapRW(ff, dataMem.getFd(), varColSize, MEM_TAG);
            try {
                columnTypeDriver.setDataVectorEntriesToNull(dataMemAddr, rowCount);
                if (commitMode != CommitMode.NOSYNC) {
                    ff.msync(dataMemAddr, varColSize, isAdaptiveMsyncAsync(commitMode));
                }
            } finally {
                ff.munmap(dataMemAddr, varColSize, MEM_TAG);
            }
            // The same barrier as in setVarColumnAuxFileNull.
            if (commitMode == CommitMode.ADAPTIVE) {
                ff.barrierFsync(dataMem.getFd());
            }
        }
    }

    private void switchColumnsToNewSegment(SegmentColumnRollSink rollSink, int columnsToRoll, int convertColumnIndex) {
        int i = 0;
        try {
            for (; i < columnsToRoll; i++) {
                final int columnType = metadata.getColumnType(i);
                if (columnType > 0) {
                    if (i != convertColumnIndex) {
                        switchColumnsToNewSegmentRollColumn(rollSink, i, i);
                    } else {
                        // Column is converted, the destination column objects are for the last added column
                        switchColumnsToNewSegmentRollColumn(rollSink, i, columnCount - 1);
                    }
                }
            }
        } catch (Throwable th) {
            // The columns after the failed one have not handed their destination files to a column memory yet.
            for (int j = i + 1, n = rollSink.count(); j < n; j++) {
                ff.close(rollSink.getDestPrimaryFd(j));
                ff.close(rollSink.getDestAuxFd(j));
            }
            throw th;
        }
    }

    private void switchColumnsToNewSegmentRollColumn(SegmentColumnRollSink rollSink, int srcColumnIndex, int destColumnIndex) {
        try {
            long currentOffset = rollSink.getSrcPrimaryOffset(srcColumnIndex);
            MemoryMA primaryColumnFile = getDataColumn(srcColumnIndex);
            primaryColumnFile.jumpTo(currentOffset);
            primaryColumnFile.close(isTruncateFilesOnClose());

            MemoryMA auxColumn = getAuxColumn(srcColumnIndex);
            if (auxColumn != null) {
                long auxOffset = rollSink.getSrcAuxOffset(srcColumnIndex);
                auxColumn.jumpTo(auxOffset);
                auxColumn.close(isTruncateFilesOnClose());
            }
        } catch (Throwable th) {
            // Closing a source column flushes its last page and can fail: the destination files are not handed over.
            ff.close(rollSink.getDestPrimaryFd(srcColumnIndex));
            ff.close(rollSink.getDestAuxFd(srcColumnIndex));
            throw th;
        }

        long newSize = rollSink.getDestPrimarySize(srcColumnIndex);
        long newPrimaryFd = rollSink.getDestPrimaryFd(srcColumnIndex);
        MemoryMA destPrimeCol = getDataColumn(destColumnIndex);
        destPrimeCol.switchTo(ff, newPrimaryFd, getDataAppendPageSize(), newSize, isTruncateFilesOnClose(), Vm.TRUNCATE_TO_POINTER);

        long newSecondaryFd = rollSink.getDestAuxFd(srcColumnIndex);
        if (newSecondaryFd > -1) {
            long secondarySize = rollSink.getDestAuxSize(srcColumnIndex);
            MemoryMA destAuxColumn = getAuxColumn(destColumnIndex);
            destAuxColumn.switchTo(ff, newSecondaryFd, getDataAppendPageSize(), secondarySize, isTruncateFilesOnClose(), Vm.TRUNCATE_TO_POINTER);
        }
    }

    // Waiting for _cv to agree with _txn helps only while the loaded _txn record is the live one. When the live area
    // is torn, every load falls back to the previous record, which never catches up with _cv. Names it instead.
    private void throwIfTxnLiveAreaTorn() {
        if (txReader.getColumnVersion() != columnVersionReader.getVersion()
                && txReader.getVersion() != txReader.unsafeReadVersion()
                && txReader.unsafeIsLiveAreaTorn()) {
            throw CairoException.txnLiveAreaTorn()
                    .put("_txn live area is torn, WAL writer cannot read past the previous transaction [table=")
                    .put(tableToken).put(", txn=").put(txReader.getTxn()).put(']');
        }
    }

    /**
     * The commit mode governing WAL durability. Instance-wide and fixed for the life of the process:
     * {@code cairo.commit.mode} is a final field read once at construction, so every WAL writer of every
     * table answers the same grade and no commit can straddle a change. A replica's local commits keep
     * the configured grade on purpose: the object store does not hold these files.
     */
    private int walCommitMode() {
        return configuration.getCommitMode();
    }

    private void syncIfRequired(int commitMode) {
        try {
            syncIfRequired0(commitMode);
        } catch (Throwable failure) {
            if (sequencer.isDataSyncFailureFatal(failure)) {
                distressed = true;
                dropPendingDurable();
                sequencer.handleDataSyncFailure(failure);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    private void syncIfRequired0(int commitMode) {
        if (commitMode != CommitMode.NOSYNC) {
            // ADAPTIVE flushes these writer-private files before sequencing, at every window, with flushFile()
            // below. Only the shared sequencer flush is batched, so one writer's flush of the sequencer cannot
            // publish another writer's files that are not yet durable. ASYNC and SYNC keep their own grade.
            final boolean adaptive = commitMode == CommitMode.ADAPTIVE;
            if (!adaptive) {
                final boolean async = commitMode == CommitMode.ASYNC;
                for (int i = 0, n = columns.size(); i < n; i++) {
                    MemoryMA column = columns.getQuick(i);
                    if (column != null) {
                        column.sync(async);
                    }
                }
            }
            // Advisory writeback drain. Each fdatasync below writes back and forces the journal, serially; starting
            // every file's writeback first (sync_file_range WRITE) and only then waiting on each lets the device
            // write them back at once, which leaves the fdatasyncs little more than the journal force. It journals
            // no metadata, so it never replaces a barrier, and on ext4 one file's fdatasync does not journal
            // another's inode: every file still gets its own fdatasync below, which journals the extent conversions
            // of this segment's preallocated mmap appends. Being advisory, it is safe to skip where it does nothing,
            // such as on ZFS. The waits stay before every barrier, so the data, events, sequencer order is unchanged.
            if (adaptive && isWritebackDrainEnabled) {
                for (int i = 0, n = columns.size(); i < n; i++) {
                    final MemoryMA column = columns.getQuick(i);
                    if (column != null) {
                        column.syncFlushKick();
                    }
                }
                events.syncFlushKick();
                for (int i = 0, n = columns.size(); i < n; i++) {
                    final MemoryMA column = columns.getQuick(i);
                    if (column != null) {
                        column.syncFlushDrain();
                    }
                }
                events.syncFlushDrain();
            }
            // Every writer makes its private WAL files durable before sequencing, so a peer's later fdatasync of
            // the shared sequencer never publishes a record whose data or _event is still volatile; W>0 batches only
            // the sequencer flush. One syncfs per window cannot replace these barriers: it flushes the whole file
            // system, so on the commit path it would also force out the lazily applied table state that ADAPTIVE
            // leaves to the epoch, at the window's cadence instead of the epoch's. Batching these barriers across
            // commits needs a coordinated cross-writer flush, not a wider one.
            if (adaptive) {
                for (int i = 0, n = columns.size(); i < n; i++) {
                    MemoryMA column = columns.getQuick(i);
                    if (column != null && !(column instanceof NullMemory) && column.getFd() != -1) {
                        // Ordering only: these must reach the medium before the sequencer record, and the commit
                        // point's full device flush makes them durable. See Files.barrierFsync.
                        column.flushFile(true);
                    }
                }
                events.barrierFsync();
            } else {
                events.sync(commitMode);
            }
        }
    }

    private void validateIndexCreation(AlterOperation alterOp) {
        // This soft check reads only this instance's applied state. It cannot guarantee
        // successful apply after a switch or on replicas. TableWriter.addColumn and
        // checkIndexCreation record the accepted trade-offs. A new column needs no index
        // build, so remotely served partitions block only ADD INDEX.
        final boolean isAddIndex = alterOp.getCommand() == AlterOperation.ADD_INDEX;
        final MillisecondClock milliClock = configuration.getMillisecondClock();
        final long spinLockTimeout = configuration.getSpinLockTimeout();
        final Path txPath = Path.PATH2.get();
        txPath.of(configuration.getDbRoot()).concat(tableToken).concat(TXN_FILE_NAME);
        try (TxReader tableTxReader = new TxReader(ff)) {
            // The partition unit does not affect a full attached-partition scan.
            tableTxReader.ofRO(txPath.$(), metadata.getTimestampType(), PartitionBy.DAY);
            TableUtils.safeReadTxn(tableTxReader, milliClock, spinLockTimeout);
            for (int i = 0, n = tableTxReader.getPartitionCount(); i < n; i++) {
                if (tableTxReader.isPartitionDeltaActive(i) || (isAddIndex && tableTxReader.isPartitionRemotelyServed(i))) {
                    throw CairoException.critical(CairoException.METADATA_VALIDATION_RECOVERABLE)
                            .position(alterOp.getTableNamePosition())
                            .put(isAddIndex
                                    ? "cannot create index, table has a delta-active or remotely served partition [table="
                                    : "cannot create index, table has a delta-active partition [table=")
                            .put(tableToken.getTableName())
                            .put(']');
                }
            }
        }
    }

    // Runs the pre-commit validator before the txn is sealed, so a CairoException rejection lands the writer in the
    // same state it would be in after a user-initiated rollback. Mat-view writers carry one to enforce the
    // bucket-whole rule on user backfill; everyone else has preCommitValidator == null and pays no cost.
    //
    // A CairoException is the sanctioned reject channel: we log the rows it discards, roll the txn back and rethrow,
    // leaving the writer healthy and reusable. Any other Throwable is treated as an internal validator fault -- the writer is marked
    // distressed first, so the pool expels this tenant and the next acquisition starts clean; rollback0() then
    // short-circuits (it no-ops once distressed) since a distressed writer's segment is truncated on close anyway.
    // When the rollback itself throws, the writer logs the fault at CRITICAL with its stack trace, because some callers
    // log only the refusal's message, and keeps the fault as suppressed on the refusal it rethrows.
    private void validatePreCommit(byte txnType, byte dedupMode) {
        if (preCommitValidator != null) {
            try {
                preCommitValidator.validate(txnType, dedupMode, txnMinTimestamp, txnMaxTimestamp);
            } catch (Throwable ex) {
                if (ex instanceof CairoException e) {
                    // The rollback below discards every row of the transaction, the valid ones included. An
                    // ILP/TCP sender hears nothing of it, so this line tells its user which rows to send again.
                    LOG.error().$("pre-commit check refused the transaction, discarding its rows [table=").$(tableToken)
                            .$(", rows=").$(getUncommittedRowCount())
                            .$(", minTs=").$ts(timestampDriver, txnMinTimestamp)
                            .$(", maxTs=").$ts(timestampDriver, txnMaxTimestamp)
                            .$(", reason=").$safe(e.getFlyweightMessage())
                            .I$();
                } else {
                    distressed = true;
                }
                try {
                    rollback0();
                } catch (Throwable rollbackEx) {
                    LOG.critical().$("could not roll back the refused transaction, WAL writer will be closed [table=").$(tableToken)
                            .$(", walId=").$(walId)
                            .$(", ex=").$(rollbackEx)
                            .I$();
                    ex.addSuppressed(rollbackEx);
                }
                throw ex;
            }
        }
    }

    /**
     * True when a group window above zero is configured. Private columns and events are still fdatasync'd
     * before sequencing; only the shared sequencer flush is deferred to {@link #flushPendingDurable()}.
     * Callers invoke it only on adaptive paths.
     */
    private boolean isDeviceFlushDeferred() {
        return configuration.getAdaptiveCommitGroupWindowUs() > 0;
    }

    /**
     * Records {@code seqTxn} as pending: its private files are durable, the shared sequencer is not flushed
     * yet. If the oldest pending commit is already W old, flushes the whole backlog at once, so the commit
     * path bounds the flush delay to W. Registers the writer with the background flush queue, which flushes
     * an idle tail within W.
     * <p>
     * Synchronized on the writer monitor, so the pending fields and the flush decision agree with
     * {@link #forceDurableIfPending(long)} and {@link #flushPendingDurable()}.
     */
    private void recordPendingDurable(long seqTxn) {
        recordPendingDurable(seqTxn, false);
    }

    /**
     * {@link #recordPendingDurable(long)}, except that with {@code isFlushDeferred} a flush that falls due is left
     * to {@link #flushDueGroupCommit()}, which the caller runs once it holds no lock.
     */
    private synchronized void recordPendingDurable(long seqTxn, boolean isFlushDeferred) {
        if (pendingDurableSeqTxn < 0) {
            // First commit of a new batch: start the batch's age clock.
            pendingSinceMicros = configuration.getMicrosecondClock().getTicks();
            // The sequencer already pinned this txn under its write lock (TableSequencerImpl.nextTxn), so this
            // is normally a no-op. It matters when this writer's own flush was in progress at the time: the
            // txn was sequenced after that flush's fdatasync and reused the previous batch's pin, which the
            // flush then dropped. This batch needs a pin of its own.
            seqTxnTracker.registerWriterPending(walId, seqTxn);
        }
        pendingDurableSeqTxn = seqTxn;
        // Register before the trigger, so the background flusher can pick up the idle tail if the trigger does not
        // flush. A flush leaves the writer registered, so a later batch finds it in the queue and allocates nothing.
        sequencer.getWalGroupCommitFlushQueue().register(this, pendingSinceMicros);
        final long windowUs = configuration.getAdaptiveCommitGroupWindowUs();
        final long nowMicros = configuration.getMicrosecondClock().getTicks();
        final long elapsedMicros = nowMicros - pendingSinceMicros;
        // MicrosecondClock is wall time. If NTP/admin adjustment moves it backwards, flush immediately:
        // waiting for wall time to catch up would violate the configured RPO bound.
        if (elapsedMicros < 0 || elapsedMicros >= windowUs) {
            if (isFlushDeferred) {
                isGroupFlushDue = true;
            } else {
                flushPendingDurable();
            }
        }
    }

    /**
     * Flushes the sequencer log for the batch of a writer that is being discarded. The batch's private files
     * were flushed before it sequenced, so the log flush makes it durable and moves the frontier past it. Not
     * after a failed barrier, which no later flush can prove. A failed flush poisons the engine, as on the
     * commit path, but does not throw: the writer is being torn down.
     */
    private synchronized void flushDiscardedBatch() {
        if (pendingDurableSeqTxn < 0 || sequencer.isDurabilityFailed() || seqTxnTracker.isDurableFrontierFenced()) {
            return;
        }
        try {
            final long orphanSweepMark = seqTxnTracker.snapshotOrphanSweepMark();
            final long coveredSeqTxn = sequencer.fdatasyncTxnLog(tableToken);
            seqTxnTracker.markWriterDurable(walId, orphanSweepMark, coveredSeqTxn);
        } catch (Throwable th) {
            LOG.error().$("could not flush the sequencer log for a discarded WAL writer [table=").$(tableToken)
                    .$(", walId=").$(walId)
                    .$(", error=").$(th)
                    .I$();
            if (sequencer.isDataSyncFailureFatal(th)) {
                sequencer.poisonOnDataSyncFailure(th);
            }
        }
    }

    /**
     * Runs the batched sequencer flush of the adaptive group commit, then advances {@code localDurableSeqTxn}
     * and clears the pending state.
     * <p>
     * Synchronized on the writer monitor: the background flusher ({@link #forceDurableIfPending}) and the
     * committing thread both route through here, so at most one flush of a backlog runs. A no-op when nothing
     * is pending.
     */
    private synchronized void flushPendingDurable() {
        final long flushTo = pendingDurableSeqTxn;
        if (flushTo < 0) {
            return; // nothing pending (already flushed by a peer, or never deferred)
        }
        checkDistressed();
        try {
            // Take the orphan-sweep mark before the flush: only pins registered by now are covered by the
            // fdatasync below, so only those may be reaped. See SeqTxnTracker.snapshotOrphanSweepMark.
            final long orphanSweepMark = seqTxnTracker.snapshotOrphanSweepMark();
            final long coveredSeqTxn = sequencer.fdatasyncTxnLog(tableToken);
            // The batch is on disk. The frontier advances to the contiguous durable prefix across all writers,
            // bounded by coveredSeqTxn: not to flushTo, which could pass a peer's lower seqTxn that is not flushed
            // yet, and not to the live seqTxn, since this writer's next commit may already be sequenced
            // (getSequencerTxn runs outside the writer monitor). Re-check the process poison before publishing. A
            // failed peer poisons only after releasing the sequencer lock, so markWriterDurable also refuses a
            // tracker that the peer fenced: this fdatasync may have returned 0 on an error already reported.
            checkDistressed();
            seqTxnTracker.markWriterDurable(walId, orphanSweepMark, coveredSeqTxn);
            pendingDurableSeqTxn = -1L;
            pendingSinceMicros = -1L;
        } catch (CairoException e) {
            if (sequencer.isDataSyncFailureFatal(e)) {
                distressed = true;
                // The flush failed, so the batch is not proven durable and its floor must stand. Orphan the pin
                // rather than remove it: this writer is distressed and never flushes again, so only a later
                // successful peer flush of the sequencer log may reap it.
                pendingDurableSeqTxn = -1L;
                pendingSinceMicros = -1L;
                seqTxnTracker.orphanWriterPending(walId);
                sequencer.getWalGroupCommitFlushQueue().unregister(this);
                sequencer.handleDataSyncFailure(e);
            }
            throw e;
        }
    }

    /**
     * Background flusher entry point: if this writer's oldest pending commit is at least {@code windowUs} old,
     * runs the batched flush, so the commit becomes durable within W after commits stop. Synchronized on the
     * writer monitor, as is {@link #flushPendingDurable()}, so it never flushes twice.
     *
     * @return {@link WalGroupCommitFlushQueue#BATCH_FLUSHED} if a flush was performed,
     * {@link WalGroupCommitFlushQueue#NO_PENDING_BATCH} if nothing was pending, otherwise the start of the batch
     * left pending, which the queue keeps in its bounds
     */
    synchronized long forceDurableIfPending(long windowUs) {
        if (pendingDurableSeqTxn < 0) {
            return WalGroupCommitFlushQueue.NO_PENDING_BATCH;
        }
        // Read under the monitor, which orders the read after recordPendingDurable's batch start, so a negative
        // age means the clock stepped back. A read taken by the caller before the sweep could predate the batch.
        final long nowMicros = configuration.getMicrosecondClock().getTicks();
        final long elapsedMicros = nowMicros - pendingSinceMicros;
        if (elapsedMicros >= 0 && elapsedMicros < windowUs) {
            return pendingSinceMicros; // still within the window: leave it for a later sweep or the next commit
        }
        // A backwards wall-clock step is not evidence that the batch became younger. Flush immediately
        // rather than extending the idle-tail RPO until the clock catches up.
        flushPendingDurable();
        return WalGroupCommitFlushQueue.BATCH_FLUSHED;
    }

    /**
     * Clears the pending group-commit fields and deregisters from the background flush queue under the writer
     * monitor, so the pending state is cleared before any fd closes: a flusher sweep that captured this writer
     * before the deregister (the queue's iterator is weakly consistent) enters the monitor, finds nothing
     * pending and touches no fd.
     * <p>
     * Every teardown path calls it before closing any column or event fd: the distressed branch and the
     * flush-failure catch of {@code cleanupBeforeClose}, and {@code doClose}, which is not synchronized and so
     * must not call {@code unregister} directly.
     */
    private synchronized void dropPendingDurable() {
        pendingDurableSeqTxn = -1L;
        pendingSinceMicros = -1L;
        // Orphan this writer's pin rather than remove it. This teardown did not flush the batch, so its
        // sequencer records may be only in the page cache, and removing the pin would let the frontier pass
        // them. Nothing calls markWriterDurable(walId) for a torn-down writer, so a pin left as it is would
        // freeze the frontier for the life of the process; an orphan is reaped by the next peer flush of the
        // sequencer log, which makes this writer's sequenced txns durable too. See
        // SeqTxnTracker.orphanWriterPending.
        //
        // The tracker is null on a partially constructed writer, whose constructor calls this method before
        // doClose(false); such a writer never committed and holds no pin. An NPE here would replace the real
        // exception.
        if (seqTxnTracker != null) {
            seqTxnTracker.orphanWriterPending(walId);
        }
        sequencer.getWalGroupCommitFlushQueue().unregister(this);
    }

    /**
     * For tests: models a power loss before the batch flush. Distresses this writer and drops its pending
     * group-commit state without a flush, so a later {@link #close()} takes the distressed path and the
     * unflushed tail is neither made durable nor counted in {@code localDurableSeqTxn}.
     */
    @TestOnly
    public synchronized void simulatePowerLossDropPending() {
        distressed = true;
        pendingDurableSeqTxn = -1L;
        pendingSinceMicros = -1L;
        // Orphan the pin, as dropPendingDurable does: the batch is not flushed, so the frontier must stay
        // behind it until a writer's fdatasync of the sequencer log covers it.
        seqTxnTracker.orphanWriterPending(walId);
        sequencer.getWalGroupCommitFlushQueue().unregister(this);
    }

    /**
     * Cancels a columnar write operation. Package-private for columnar appender.
     */
    void cancelColumnarWrite(long startRowId) {
        try {
            setAppendPosition(startRowId);
        } catch (Throwable th) {
            // The columns are at unknown positions, as after a failed rollbackToSavepoint():
            // mark the writer distressed so that it is never reused.
            distressed = true;
            throw th;
        }
    }

    /**
     * Finishes a columnar write operation. Package-private for columnar appender.
     */
    void finishColumnarWrite(long rowCount, long minTimestamp, long maxTimestamp, boolean outOfOrder) {
        if (rowCount == 0) {
            return;
        }
        // Fill in nulls for any columns that weren't written
        final long lastExpectedRow = segmentRowCount + rowCount - 1;
        for (int i = 0; i < columnCount; i++) {
            final long lastWrittenRow = rowValueIsNotNull.getQuick(i);
            if (lastWrittenRow < lastExpectedRow) {
                if (i == timestampIndex) {
                    throw CairoException.nonCritical()
                            .put("columnar write did not write designated timestamp column [table=")
                            .put(tableToken.getTableName())
                            .put(", column=").put(metadata.getColumnName(timestampIndex))
                            .put(']');
                }
                // Calculate how many nulls are needed
                final long nullsNeeded = lastExpectedRow - Math.max(lastWrittenRow, segmentRowCount - 1);
                final Runnable nullSetter = nullSetters.getQuick(i);
                for (long r = 0; r < nullsNeeded; r++) {
                    nullSetter.run();
                }
                rowValueIsNotNull.setQuick(i, lastExpectedRow);
            }
        }

        if (!inTransaction()) {
            txnMinTimestamp = minTimestamp;
            txnMaxTimestamp = maxTimestamp;
            txnOutOfOrder = outOfOrder;
        } else {
            if (minTimestamp < txnMaxTimestamp) {
                txnOutOfOrder = true;
            }
            if (minTimestamp < txnMinTimestamp) {
                txnMinTimestamp = minTimestamp;
            }
            if (maxTimestamp > txnMaxTimestamp) {
                txnMaxTimestamp = maxTimestamp;
            }
            txnOutOfOrder |= outOfOrder;
        }

        // Update row count
        segmentRowCount += rowCount;
    }

    /**
     * Returns the aux memory for a column. Used by columnar appender.
     */
    MemoryMA getAuxColumn(int column) {
        assert column < columnCount : "Column index is out of bounds: " + column + " >= " + columnCount;
        return columns.getQuick(getAuxColumnOffset(column));
    }

    /**
     * Marks a symbol column as containing a NULL value. Package-private for
     * columnar appender so the WAL event includes the null flag change.
     */
    void markSymbolMapNull(int columnIndex) {
        if (!symbolMapNullFlags.get(columnIndex)) {
            symbolMapNullFlags.set(columnIndex, true);
            symbolMapNullFlagsChanged.set(columnIndex, true);
        }
    }

    /**
     * Resolves a symbol value to its key. Package-private for columnar appender.
     *
     * @param columnIndex     the column index
     * @param symbolValue     the symbol value to resolve
     * @param symbolMapReader the symbol map reader
     * @return the symbol key
     */
    int resolveSymbol(int columnIndex, CharSequence symbolValue, SymbolMapReader symbolMapReader) {
        if (symbolValue == null) {
            markSymbolMapNull(columnIndex);
            return SymbolTable.VALUE_IS_NULL;
        }

        final var utf16Map = symbolMaps.getQuick(columnIndex);
        final int hashCode = Chars.hashCode(symbolValue);
        final int index = utf16Map.keyIndex(symbolValue, hashCode);
        if (index > -1) {
            int key = symbolMapReader.keyOf(symbolValue);
            if (key == SymbolTable.VALUE_NOT_FOUND) {
                // Add it to in-memory symbol map
                final int initialSymCount = initialSymbolCounts.get(columnIndex);
                key = initialSymCount + localSymbolIds.get(columnIndex);
                utf16Map.putAt(index, symbolValue, key, hashCode);
                localSymbolIds.increment(columnIndex);
            } else {
                utf16Map.putAt(index, symbolValue, key, hashCode);
            }
            return key;
        } else {
            return utf16Map.valueAt(index);
        }
    }

    protected void updateTableToken(TableToken tableToken) {
        this.tableToken = tableToken;
    }

    private static class ConversionSymbolMapWriter implements SymbolMapWriterLite {
        private int columnIndex;
        private IntList localSymbolIds;
        private DirectCharSequenceIntHashMap symbolHashMap;
        private SymbolMapReader symbolMapReader;

        @Override
        public int resolveSymbol(CharSequence value) {
            return putSym0(columnIndex, value, symbolMapReader);
        }

        private int putSym0(int columnIndex, CharSequence utf16Value, SymbolMapReader symbolMapReader) {
            int key;
            if (utf16Value != null) {
                final var utf16Map = symbolHashMap;
                final int hashCode = Chars.hashCode(utf16Value);
                final int index = utf16Map.keyIndex(utf16Value, hashCode);
                if (index > -1) {
                    key = symbolMapReader.keyOf(utf16Value);
                    if (key == SymbolTable.VALUE_NOT_FOUND) {
                        // Add it to in-memory symbol map
                        // Locally added symbols must have a continuous range of keys
                        key = localSymbolIds.get(columnIndex);
                        utf16Map.putAt(index, utf16Value, key, hashCode);
                        localSymbolIds.increment(columnIndex);
                    } else {
                        utf16Map.putAt(index, utf16Value, key, hashCode);
                    }
                } else {
                    key = utf16Map.valueAt(index);
                }
            } else {
                key = SymbolTable.VALUE_IS_NULL;
            }
            return key;
        }

        void of(WalWriter writer, int columnIndex) {
            this.columnIndex = columnIndex;
            this.symbolMapReader = writer.getSymbolMapReader(columnIndex);
            this.symbolHashMap = writer.symbolMaps.getQuick(columnIndex);
            this.localSymbolIds = writer.localSymbolIds;
        }
    }


    private static class ConversionSymbolTable implements SymbolTable {
        private final IntList symbols = new IntList();
        private int symbolCountWatermark;
        private DirectCharSequenceIntHashMap symbolHashMap;
        private SymbolMapReader symbolMapReader;

        @Override
        public CharSequence valueBOf(int key) {
            return valueOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            if (key == SymbolTable.VALUE_IS_NULL) {
                return null;
            }
            if (key < symbolCountWatermark) {
                return symbolMapReader.valueOf(key);
            } else {
                int keyOffset = symbols.get(key - symbolCountWatermark);
                return symbolHashMap.getKey(keyOffset);
            }
        }

        void of(WalWriter writer, int columnIndex) {
            this.symbolMapReader = writer.getSymbolMapReader(columnIndex);
            this.symbolCountWatermark = writer.getSymbolCountWatermark(columnIndex);

            symbols.clear();
            symbolHashMap = writer.symbolMaps.getQuick(columnIndex);

            int remapSize = writer.localSymbolIds.get(columnIndex);
            if (remapSize > 0) {
                symbols.setPos(remapSize);
                for (int offset = symbolHashMap.nextOffset(); offset >= 0; offset = symbolHashMap.nextOffset(offset)) {
                    int index = symbolHashMap.get(offset);
                    if (index >= symbolCountWatermark) {
                        symbols.extendAndSet(index - symbolCountWatermark, offset);
                    }
                }
            }
        }
    }

    private class MetadataValidatorService implements MetadataServiceStub {
        public long structureVersion;

        @Override
        public void addIndex(@NotNull CharSequence columnName, int indexValueBlockSize, byte indexType) {
            if (metadata.getColumnIndexQuiet(columnName) < 0) {
                throw CairoException.nonCritical().put("column does not exist [name=").put(columnName).put(']');
            }
            structureVersion++;
        }

        @Override
        public void addIndex(@NotNull CharSequence columnName, int indexValueBlockSize, byte indexType, @Nullable ObjList<CharSequence> coveringColumnNames) {
            // Validation only checks the indexed column exists. INCLUDE
            // column validity (existence, no self-reference, no duplicates)
            // is enforced at SQL compile time in
            // SqlCompilerImpl.validateAndAddCoveringColumns.
            addIndex(columnName, indexValueBlockSize, indexType);
        }

        @Override
        public void addColumn(
                CharSequence columnName,
                int columnType,
                int symbolCapacity,
                boolean symbolCacheFlag,
                byte indexType,
                int indexValueBlockCapacity,
                boolean isSequential,
                boolean isDedupKey,
                SecurityContext securityContext
        ) {
            validateNewColumnName(columnName);
            validateNewColumnType(columnType);
            structureVersion++;
        }

        @Override
        public void changeColumnType(CharSequence columnName, int newType, int symbolCapacity, boolean symbolCacheFlag, byte indexType, int indexValueBlockCapacity, boolean isSequential, SecurityContext securityContext) {
            int columnIndex = validateExistingColumnName(columnName, "cannot change type");
            validateNewColumnType(newType);
            int existingType = metadata.getColumnType(columnIndex);
            if (existingType == newType) {
                throw CairoException.nonCritical().put("column '").put(columnName)
                        .put("' type is already '").put(ColumnType.nameOf(newType)).put('\'');
            }
            structureVersion++;
        }

        @Override
        public void disableDeduplication() {
            structureVersion++;
        }

        @Override
        public boolean enableDeduplication(LongList columnsIndexes, int dedupMode) {
            boolean isSubsetOfOldKeys = true;
            for (int i = 0, n = columnsIndexes.size(); i < n; i++) {
                int columnIndex = (int) columnsIndexes.get(i);
                int columnType = metadata.getColumnType(columnIndex);
                if (columnType < 0) {
                    throw CairoException.nonCritical().put("cannot use dropped column for deduplication [column=").put(metadata.getColumnName(columnIndex)).put(']');
                }
                isSubsetOfOldKeys &= metadata.isDedupKey(columnIndex);
            }
            structureVersion++;
            return isSubsetOfOldKeys;
        }

        @Override
        public TableRecordMetadata getMetadata() {
            return metadata;
        }

        @Override
        public TableToken getTableToken() {
            return tableToken;
        }

        @Override
        public int getTimestampType() {
            return metadata.getTimestampType();
        }

        @Override
        public void removeColumn(@NotNull CharSequence columnName, SecurityContext securityContext) {
            validateExistingColumnName(columnName, "cannot remove");
            structureVersion++;
        }

        @Override
        public void renameColumn(@NotNull CharSequence columnName, @NotNull CharSequence newName, SecurityContext securityContext) {
            validateExistingColumnName(columnName, "cannot rename");
            int columnIndexNew = metadata.getColumnIndexQuiet(newName);
            if (columnIndexNew > -1) {
                throw CairoException.nonCritical().put("cannot rename, column with the name already exists [table=").put(tableToken.getTableName())
                        .put(", newName=").put(newName).put(']');
            }
            if (!TableUtils.isValidColumnName(newName, newName.length())) {
                throw CairoException.nonCritical().put("invalid column name: ").put(newName);
            }
            structureVersion++;
        }

        @Override
        public void renameTable(@NotNull CharSequence fromNameTable, @NotNull CharSequence toTableName) {
            // this check deal with concurrency
            if (!Chars.equalsIgnoreCaseNc(fromNameTable, metadata.getTableToken().getTableName())) {
                throw CairoException.tableDoesNotExist(fromNameTable);
            }
            structureVersion++;
        }

        public void startAlterValidation() {
            structureVersion = getColumnStructureVersion();
        }

        private int validateExistingColumnName(CharSequence columnName, String errorPrefix) {
            int columnIndex = metadata.getColumnIndexQuiet(columnName);
            if (columnIndex < 0) {
                throw CairoException.nonCritical().put(errorPrefix).put(", column does not exist [table=").put(tableToken.getTableName())
                        .put(", column=").put(columnName).put(']');
            }
            if (columnIndex == metadata.getTimestampIndex()) {
                throw CairoException.nonCritical().put(errorPrefix).put(" designated timestamp column [table=").put(tableToken.getTableName())
                        .put(", column=").put(columnName).put(']');
            }
            return columnIndex;
        }

        private void validateNewColumnName(CharSequence columnName) {
            if (!TableUtils.isValidColumnName(columnName, columnName.length())) {
                throw CairoException.nonCritical().put("invalid column name: ").put(columnName);
            }
            if (metadata.getColumnIndexQuiet(columnName) > -1) {
                throw CairoException.duplicateColumn(columnName);
            }
        }

        private void validateNewColumnType(int columnType) {
            if (columnType <= 0) {
                throw CairoException.nonCritical().put("invalid column type: ").put(columnType);
            }
        }
    }

    private class MetadataWriterService implements MetadataServiceStub {

        @Override
        public void addIndex(@NotNull CharSequence columnName, int indexValueBlockSize, byte indexType) {
            // WAL writer accepts add-index without local changes — the sequencer
            // metadata is updated when the WAL transaction is applied.
        }

        @Override
        public void addIndex(@NotNull CharSequence columnName, int indexValueBlockSize, byte indexType, @Nullable ObjList<CharSequence> coveringColumnNames) {
            // ADD INDEX (with or without INCLUDE) is non-structural for the
            // WAL writer's local metadata — see comment on the 3-arg
            // override. Sequencer metadata captures the INCLUDE list via
            // SequencerMetadataService.addIndex's 4-arg override.
            addIndex(columnName, indexValueBlockSize, indexType);
        }

        @Override
        public void addColumn(
                CharSequence columnName,
                int columnType,
                int symbolCapacity,
                boolean symbolCacheFlag,
                byte indexType,
                int indexValueBlockCapacity,
                boolean isSequential,
                boolean isDedupKey,
                SecurityContext securityContext
        ) {
            int columnIndex = metadata.getColumnIndexQuiet(columnName);

            if (columnIndex < 0 || metadata.getColumnType(columnIndex) < 0) {
                long uncommittedRows = getUncommittedRowCount();
                if (currentTxnStartRowNum > 0) {
                    // Roll last transaction to new segment
                    rollUncommittedToNewSegment(-1, -1);
                }

                if (currentTxnStartRowNum == 0 || segmentRowCount == currentTxnStartRowNum) {
                    long segmentRowCount = getUncommittedRowCount();
                    metadata.addColumn(
                            columnName,
                            columnType,
                            isDedupKey,
                            symbolCacheFlag,
                            symbolCapacity
                    );
                    columnCount = metadata.getColumnCount();
                    columnIndex = columnCount - 1;
                    // create column file
                    configureColumn(columnIndex, columnType);
                    if (ColumnType.isSymbol(columnType)) {
                        configureSymbolMapWriter(columnIndex, columnName, 0, -1);
                    }

                    if (!rollSegmentOnNextRow) {
                        // this means we have rolled uncommitted rows to a new segment already
                        // we should switch metadata to this new segment
                        path.trimTo(pathSize).slash().put(segmentId);
                        // this will close old _meta file and create the new one
                        // Create the column files before publishing the segment _meta that declares the column. Apply
                        // requires the file to exist for the committed row range, and the kernel can write _meta back at any
                        // time, so a power loss between the two would leave a segment that can never be applied. Create the
                        // files, fsync the segment directory so their names are durable (openNewSegment does the same for the
                        // files it creates), and only then publish the metadata; nextSeqTxn flushes it before the segment's
                        // next record is sequenced.
                        final int segPathLen = path.size();
                        openColumnFiles(columnName, columnType, columnIndex, segPathLen);
                        if (CommitMode.isPowerLossDurable(walCommitMode())) {
                            // fsyncDirDurable, not openRONoCache: a restricted (Windows) file system cannot open a
                            // directory for fsync, and fsyncDirDurable skips the barrier there.
                            TableUtils.fsyncDirDurable(ff, path.trimTo(segPathLen).$());
                        }
                        metadata.switchTo(path.trimTo(segPathLen), segPathLen, isTruncateFilesOnClose());
                        path.trimTo(pathSize);
                    }

                    // if we did not have to roll uncommitted rows to a new segment
                    // it will add the column file and switch metadata file on next row write
                    // as part of rolling to a new segment
                    if (uncommittedRows > 0) {
                        setColumnNull(columnType, columnIndex, segmentRowCount, walCommitMode());
                        if (ColumnType.isSymbol(columnType)) {
                            symbolMapNullFlagsChanged.set(columnIndex, true);
                            symbolMapNullFlags.set(columnIndex, true);
                            // Rewrite the WAL event if it was already written without the null flag. That
                            // is only the case on a commit's NO_TXN path, where the last record is the
                            // commit's own and not sequenced yet. A writer adding the column itself has no
                            // record for its pending rows: they get one, flag included, when committed,
                            // and the last record is some already sequenced txn that must stay as it is.
                            if (isCommittingData && lastSegmentTxn >= 0) {
                                lastSegmentTxn = events.rewriteLastDataRecord(
                                        lastTxnType,
                                        0,
                                        WalWriter.this.segmentRowCount,
                                        txnMinTimestamp,
                                        txnMaxTimestamp,
                                        txnOutOfOrder,
                                        lastMatViewRefreshBaseTxn,
                                        lastMatViewRefreshTimestamp,
                                        lastMatViewPeriodHi,
                                        lastReplaceRangeLowTs,
                                        lastReplaceRangeHiTs,
                                        lastDedupMode
                                );
                            }
                        }
                    }

                    if (securityContext != null) {
                        ddlListener.onColumnAdded(securityContext, metadata.getTableToken(), columnName);
                    }
                    LOG.info().$("added column to WAL [path=").$substr(pathRootSize, path)
                            .$(", columnName=").$safe(columnName)
                            .$(", type=").$(ColumnType.nameOf(columnType))
                            .I$();
                } else {
                    throw CairoException.critical(0).put("column '").put(columnName)
                            .put("' was added, cannot apply commit because of concurrent table definition change");
                }
            } else {
                if (metadata.getColumnType(columnIndex) == columnType) {
                    LOG.info().$("column has already been added by another WAL [path=").$substr(pathRootSize, path)
                            .$(", columnName=").$safe(columnName)
                            .I$();
                } else {
                    throw CairoException.nonCritical().put("column '").put(columnName).put("' already exists");
                }
            }
        }

        @Override
        public void changeColumnType(
                CharSequence columnNameSeq,
                int newType,
                int symbolCapacity,
                boolean symbolCacheFlag,
                byte indexType,
                int indexValueBlockCapacity,
                boolean isSequential,
                SecurityContext securityContext
        ) {
            final int existingColumnIndex = metadata.getColumnIndexQuiet(columnNameSeq);
            if (existingColumnIndex > -1) {
                String columnName = metadata.getColumnName(existingColumnIndex);
                int existingColumnType = metadata.getColumnType(existingColumnIndex);
                if (existingColumnType > 0) {
                    if (existingColumnType != newType) {
                        // Configure new column, it will be used if the uncommitted data is rolled to a new segment
                        int newColumnIndex = columnCount;
                        configureColumn(newColumnIndex, newType);
                        if (ColumnType.isSymbol(newType)) {
                            configureSymbolMapWriter(newColumnIndex, columnName, 0, -1);
                        }
                        columnCount++;

                        long rowsRemainInCurrentSegment = currentTxnStartRowNum;
                        // Roll last transaction to new segment
                        rollUncommittedToNewSegment(existingColumnIndex, newType);

                        if (currentTxnStartRowNum == 0 || segmentRowCount == currentTxnStartRowNum) {
                            metadata.changeColumnType(
                                    columnName,
                                    newType,
                                    symbolCapacity,
                                    symbolCacheFlag,
                                    indexType,
                                    indexValueBlockCapacity
                            );
                            path.trimTo(pathSize).slash().put(segmentId);

                            markColumnRemoved(existingColumnIndex, existingColumnType);
                            if (!rollSegmentOnNextRow) {
                                // this means we have rolled uncommitted rows to a new segment already
                                // we should switch metadata to this new segment
                                path.trimTo(pathSize).slash().put(segmentId);
                                // Create the files before publishing, as addColumn and renameColumn do. The segment _meta
                                // written by switchTo describes the column with its new type, and apply sizes the files from
                                // that type: a var-size type needs an aux (.i) vector that only openColumnFiles creates. The
                                // kernel can write _meta back at any time, so a power loss between publish and create would
                                // leave a segment that can never be applied. Create the files, fsync the segment directory so
                                // their names are durable, and only then publish the metadata.
                                final int segPathLen = path.size();
                                if (segmentRowCount == 0) {
                                    openColumnFiles(columnName, newType, newColumnIndex, segPathLen);
                                }
                                if (CommitMode.isPowerLossDurable(walCommitMode())) {
                                    // fsyncDirDurable: skips the barrier on a restricted (Windows) file
                                    // system, which cannot open a directory for fsync.
                                    TableUtils.fsyncDirDurable(ff, path.trimTo(segPathLen).$());
                                }
                                // this will close old _meta file and create the new one
                                metadata.switchTo(path.trimTo(segPathLen), segPathLen, isTruncateFilesOnClose());
                            }

                            if (rowsRemainInCurrentSegment == 0) {
                                // if we did not have to roll uncommitted rows to a new segment
                                // remove .i files when converting var type to fixed
                                if (ColumnType.isVarSize(existingColumnType) && !ColumnType.isVarSize(newType)) {
                                    path.trimTo(pathSize).slash().put(segmentId);
                                    LPSZ lpsz = iFile(path, columnName);
                                    if (ff.exists(lpsz)) {
                                        ff.remove(lpsz);
                                    }
                                }
                            }
                            path.trimTo(pathSize);
                        } else {
                            throw CairoException.critical(0).put("column '").put(columnName)
                                    .put("' was removed, cannot apply commit because of concurrent table definition change");
                        }
                    } else {
                        throw CairoException.nonCritical().put("column '").put(columnName)
                                .put("' type is already '").put(ColumnType.nameOf(newType)).put('\'');
                    }
                }
            } else {
                throw CairoException.nonCritical().put("column '").put(columnNameSeq).put("' does not exist");
            }
        }

        @Override
        public void disableDeduplication() {
            metadata.disableDeduplicate();
        }

        @Override
        public boolean enableDeduplication(LongList columnsIndexes, int dedupMode) {
            return metadata.enableDeduplication();
        }

        @Override
        public TableRecordMetadata getMetadata() {
            return metadata;
        }

        @Override
        public TableToken getTableToken() {
            return tableToken;
        }

        @Override
        public int getTimestampType() {
            return metadata.getTimestampType();
        }

        @Override
        public void removeColumn(@NotNull CharSequence columnNameSeq, SecurityContext securityContext) {
            final int columnIndex = metadata.getColumnIndexQuiet(columnNameSeq);
            if (columnIndex > -1) {
                String columnName = metadata.getColumnName(columnIndex);
                int type = metadata.getColumnType(columnIndex);
                if (type > 0) {
                    if (currentTxnStartRowNum > 0) {
                        // Roll last transaction to new segment
                        rollUncommittedToNewSegment(-1, -1);
                    }

                    if (currentTxnStartRowNum == 0 || segmentRowCount == currentTxnStartRowNum) {
                        int index = metadata.getColumnIndex(columnName);
                        metadata.removeColumn(columnName);
                        columnCount = metadata.getColumnCount();

                        if (!rollSegmentOnNextRow) {
                            // this means we have rolled uncommitted rows to a new segment already
                            // we should switch metadata to this new segment
                            path.trimTo(pathSize).slash().put(segmentId);
                            // this will close old _meta file and create the new one
                            metadata.switchTo(path, path.size(), isTruncateFilesOnClose());
                        }
                        // if we did not have to roll uncommitted rows to a new segment
                        // it will switch metadata file on next row write
                        // as part of rolling to a new segment

                        markColumnRemoved(index, type);

                        try {
                            ddlListener.onColumnDropped(metadata.getTableToken(), columnName);
                        } finally {
                            path.trimTo(pathSize);
                        }
                        LOG.info().$("removed column from WAL [path=").$substr(pathRootSize, path).$(Files.SEPARATOR).$(segmentId)
                                .$(", columnName=").$safe(columnName).I$();
                    } else {
                        throw CairoException.critical(0)
                                .put("column was removed, cannot apply commit because of concurrent table definition change")
                                .put(" [column=").put(columnName).put(']');
                    }
                }
            } else {
                throw CairoException.nonCritical().put("column does not exist [column=").put(columnNameSeq).put(']');
            }
        }

        @Override
        public void renameColumn(
                @NotNull CharSequence columnNameSeq,
                @NotNull CharSequence newColumnName,
                SecurityContext securityContext
        ) {
            final int columnIndex = metadata.getColumnIndexQuiet(columnNameSeq);
            if (columnIndex > -1) {
                String columnName = metadata.getColumnName(columnIndex);
                int columnType = metadata.getColumnType(columnIndex);
                if (columnType > 0) {
                    if (currentTxnStartRowNum > 0) {
                        // Roll last transaction to new segment
                        rollUncommittedToNewSegment(-1, -1);
                    }

                    if (currentTxnStartRowNum == 0 || segmentRowCount == currentTxnStartRowNum) {
                        metadata.renameColumn(columnName, newColumnName);
                        // We are not going to do any special for symbol readers which point
                        // to the files in the root of the table.
                        // We keep the symbol readers open against files with old name.
                        // Inconsistency between column name and symbol file names in the root
                        // does not matter, these files are for re-lookup only for the WAL writer
                        // and should not be serialised to the WAL segment.

                        if (!rollSegmentOnNextRow) {
                            // this means we have rolled uncommitted rows to a new segment already
                            // we should switch metadata to this new segment
                            path.trimTo(pathSize).slash().put(segmentId);
                            // Rename before publishing. The segment _meta written by switchTo names the column by its new
                            // name, and apply resolves that name to a file. The kernel can write _meta back at any time, so a
                            // power loss between publish and rename would leave a segment that can never be applied. Move the
                            // files into place, fsync the segment directory so the renames are durable (a rename changes an
                            // entry in the parent, which needs its own barrier), and only then publish the metadata.
                            final int segPathLen = path.size();
                            renameColumnFiles(columnType, columnName, newColumnName);
                            if (CommitMode.isPowerLossDurable(walCommitMode())) {
                                // fsyncDirDurable: skips the barrier on a restricted (Windows) file system,
                                // which cannot open a directory for fsync.
                                TableUtils.fsyncDirDurable(ff, path.trimTo(segPathLen).$());
                            }
                            metadata.switchTo(path.trimTo(segPathLen), segPathLen, isTruncateFilesOnClose());
                        }
                        // if we did not have to roll uncommitted rows to a new segment
                        // it will switch metadata file on next row write
                        // as part of rolling to a new segment

                        try {
                            ddlListener.onColumnRenamed(metadata.getTableToken(), columnName, newColumnName);
                        } finally {
                            path.trimTo(pathSize);
                        }
                        LOG.info().$("renamed column in WAL [path=")
                                .$substr(pathRootSize, path).$(Files.SEPARATOR).$(segmentId)
                                .$(", columnName=").$safe(columnName)
                                .$(", newColumnName=").$safe(newColumnName)
                                .I$();
                    } else {
                        throw CairoException.critical(0)
                                .put("column was removed, cannot apply commit because of concurrent table definition change")
                                .put(" [column=").put(columnName).put(']');
                    }
                }
            } else {
                throw CairoException.nonCritical().put("column does not exist [column=")
                        .put(columnNameSeq).put(']');
            }
        }

        @Override
        public void renameTable(@NotNull CharSequence fromNameTable, @NotNull CharSequence toTableName) {
            tableToken = metadata.getTableToken().renamed(Chars.toString(toTableName));
            metadata.renameTable(tableToken);
        }
    }

    private class RowImpl implements TableWriter.Row {
        private final Decimal256 decimal256Sink = new Decimal256();
        private final StringSink tempSink = new StringSink();
        private final Utf8StringSink tempUtf8Sink = new Utf8StringSink();
        private long timestamp;

        @Override
        public void append() {
            rowAppend(nullSetters, timestamp);
        }

        @Override
        public void cancel() {
            setAppendPosition(segmentRowCount);
        }

        @Override
        public void putArray(int columnIndex, @NotNull ArrayView arrayView) {
            ArrayTypeDriver.appendValue(
                    getSecondaryColumn(columnIndex),
                    getPrimaryColumn(columnIndex),
                    arrayView
            );
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putBin(int columnIndex, long address, long len) {
            getSecondaryColumn(columnIndex).putLong(getPrimaryColumn(columnIndex).putBin(address, len));
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putBin(int columnIndex, BinarySequence sequence) {
            getSecondaryColumn(columnIndex).putLong(getPrimaryColumn(columnIndex).putBin(sequence));
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putBool(int columnIndex, boolean value) {
            getPrimaryColumn(columnIndex).putBool(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putByte(int columnIndex, byte value) {
            getPrimaryColumn(columnIndex).putByte(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putChar(int columnIndex, char value) {
            getPrimaryColumn(columnIndex).putChar(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putDate(int columnIndex, long value) {
            putLong(columnIndex, value);
        }

        @Override
        public void putDecimal(int columnIndex, Decimal256 value) {
            int type = metadata.getColumnType(columnIndex);
            WriterRowUtils.putDecimal(columnIndex, value, type, this);
        }

        @Override
        public void putDecimal128(int columnIndex, long high, long low) {
            getPrimaryColumn(columnIndex).putDecimal128(high, low);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putDecimal256(int columnIndex, long hh, long hl, long lh, long ll) {
            getPrimaryColumn(columnIndex).putDecimal256(hh, hl, lh, ll);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putDecimalChar(int columnIndex, char decimalValue) {
            int columnType = metadata.getColumnType(columnIndex);
            WriterRowUtils.putDecimalChar(columnIndex, decimal256Sink, decimalValue, columnType, this);
        }

        @Override
        public void putDecimalStr(int columnIndex, CharSequence decimalValue) {
            int columnType = metadata.getColumnType(columnIndex);
            WriterRowUtils.putDecimalStr(columnIndex, decimal256Sink, decimalValue, columnType, this);
        }

        @Override
        public void putDecimalVarchar(int columnIndex, Utf8Sequence decimalValue) {
            int columnType = metadata.getColumnType(columnIndex);
            WriterRowUtils.putDecimalVarchar(columnIndex, decimal256Sink, decimalValue, columnType, this);
        }

        @Override
        public void putDouble(int columnIndex, double value) {
            getPrimaryColumn(columnIndex).putDouble(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putFloat(int columnIndex, float value) {
            getPrimaryColumn(columnIndex).putFloat(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putGeoHash(int columnIndex, long value) {
            int type = metadata.getColumnType(columnIndex);
            WriterRowUtils.putGeoHash(columnIndex, value, type, this);
        }

        @Override
        public void putGeoHashDeg(int columnIndex, double lat, double lon) {
            final int type = metadata.getColumnType(columnIndex);
            WriterRowUtils.putGeoHash(columnIndex, GeoHashes.fromCoordinatesDegUnsafe(lat, lon, ColumnType.getGeoHashBits(type)), type, this);
        }

        @Override
        public void putGeoStr(int columnIndex, CharSequence hash) {
            final int type = metadata.getColumnType(columnIndex);
            WriterRowUtils.putGeoStr(columnIndex, hash, type, this);
        }

        @Override
        public void putGeoVarchar(int columnIndex, Utf8Sequence hash) {
            final int type = metadata.getColumnType(columnIndex);
            WriterRowUtils.putGeoVarchar(columnIndex, hash, type, this);
        }

        @Override
        public void putIPv4(int columnIndex, int value) {
            putInt(columnIndex, value);
        }

        @Override
        public void putInt(int columnIndex, int value) {
            getPrimaryColumn(columnIndex).putInt(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong(int columnIndex, long value) {
            getPrimaryColumn(columnIndex).putLong(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong128(int columnIndex, long lo, long hi) {
            MemoryMA primaryColumn = getPrimaryColumn(columnIndex);
            primaryColumn.putLong(lo);
            primaryColumn.putLong(hi);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong256(int columnIndex, long l0, long l1, long l2, long l3) {
            getPrimaryColumn(columnIndex).putLong256(l0, l1, l2, l3);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong256(int columnIndex, Long256 value) {
            getPrimaryColumn(columnIndex).putLong256(value.getLong0(), value.getLong1(), value.getLong2(), value.getLong3());
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong256(int columnIndex, CharSequence hexString) {
            getPrimaryColumn(columnIndex).putLong256(hexString);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong256(int columnIndex, @NotNull CharSequence hexString, int start, int end) {
            getPrimaryColumn(columnIndex).putLong256(hexString, start, end);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong256Utf8(int columnIndex, DirectUtf8Sequence hexString) {
            getPrimaryColumn(columnIndex).putLong256Utf8(hexString);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putLong256Utf8(int columnIndex, Utf8Sequence hexString) {
            if (hexString == null) {
                putLong256(columnIndex, (CharSequence) null);
                return;
            }
            if (hexString instanceof DirectUtf8Sequence) {
                putLong256Utf8(columnIndex, (DirectUtf8Sequence) hexString);
                return;
            }
            // Long256 hex strings are always ASCII
            putLong256(columnIndex, hexString.asAsciiCharSequence());
        }

        @Override
        public void putShort(int columnIndex, short value) {
            getPrimaryColumn(columnIndex).putShort(value);
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putStr(int columnIndex, CharSequence value) {
            getSecondaryColumn(columnIndex).putLong(getPrimaryColumn(columnIndex).putStr(value));
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putStr(int columnIndex, char value) {
            getSecondaryColumn(columnIndex).putLong(getPrimaryColumn(columnIndex).putStr(value));
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putStr(int columnIndex, CharSequence value, int pos, int len) {
            getSecondaryColumn(columnIndex).putLong(getPrimaryColumn(columnIndex).putStr(value, pos, len));
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putStrUtf8(int columnIndex, DirectUtf8Sequence value) {
            getSecondaryColumn(columnIndex).putLong(getPrimaryColumn(columnIndex).putStrUtf8(value));
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putStrUtf8(int columnIndex, Utf8Sequence value) {
            if (value instanceof DirectUtf8Sequence directValue) {
                putStrUtf8(columnIndex, directValue);
                return;
            }
            putStr(columnIndex, value != null ? Utf8s.utf8ToUtf16OrThrow(value, tempSink) : null);
        }

        @Override
        public void putSym(int columnIndex, CharSequence value) {
            final SymbolMapReader symbolMapReader = symbolMapReaders.getQuick(columnIndex);
            if (symbolMapReader != null) {
                putSym0(columnIndex, value, symbolMapReader);
            } else {
                throw new UnsupportedOperationException();
            }
        }

        @Override
        public void putSym(int columnIndex, char value) {
            CharSequence str = SingleCharCharSequence.get(value);
            putSym(columnIndex, str);
        }

        @Override
        public void putSymIndex(int columnIndex, int key) {
            putInt(columnIndex, key);
        }

        @Override
        public void putSymUtf8(int columnIndex, DirectUtf8Sequence value) {
            // this method will write column name to the buffer if it has to be UTF-8 decoded
            // otherwise it will write nothing.
            final SymbolMapReader symbolMapReader = symbolMapReaders.getQuick(columnIndex);
            if (symbolMapReader != null) {
                Utf8StringIntHashMap utf8Map = utf8SymbolMaps.getQuick(columnIndex);
                int index = utf8Map.keyIndex(value);
                if (index < 0) {
                    getPrimaryColumn(columnIndex).putInt(utf8Map.valueAt(index));
                    setRowValueNotNull(columnIndex);
                } else {
                    // slow path, symbol is not in utf8 cache
                    utf8Map.putAt(
                            index,
                            Utf8String.newInstance(value),
                            putSymUtf8Slow(columnIndex, value, symbolMapReader)
                    );
                }
            } else {
                throw new UnsupportedOperationException();
            }
        }

        @Override
        public void putTimestamp(int columnIndex, long value) {
            if (columnIndex == timestampIndex) {
                setTimestamp(value);
            } else {
                putLong(columnIndex, value);
            }
        }

        @Override
        public void putUuid(int columnIndex, CharSequence uuidStr) {
            SqlUtil.implicitCastStrAsUuid(uuidStr, uuid);
            putLong128(columnIndex, uuid.getLo(), uuid.getHi());
        }

        @Override
        public void putUuidUtf8(int columnIndex, Utf8Sequence uuidStr) {
            SqlUtil.implicitCastStrAsUuid(uuidStr, uuid);
            putLong128(columnIndex, uuid.getLo(), uuid.getHi());
        }

        @Override
        public void putVarchar(int columnIndex, char value) {
            tempUtf8Sink.clear();
            tempUtf8Sink.put(value);
            VarcharTypeDriver.appendValue(
                    getSecondaryColumn(columnIndex), getPrimaryColumn(columnIndex),
                    tempUtf8Sink
            );
            setRowValueNotNull(columnIndex);
        }

        @Override
        public void putVarchar(int columnIndex, Utf8Sequence value) {
            VarcharTypeDriver.appendValue(
                    getSecondaryColumn(columnIndex), getPrimaryColumn(columnIndex),
                    value
            );
            setRowValueNotNull(columnIndex);
        }

        private MemoryMA getPrimaryColumn(int columnIndex) {
            return columns.getQuick(getDataColumnOffset(columnIndex));
        }

        private MemoryMA getSecondaryColumn(int columnIndex) {
            return columns.getQuick(getAuxColumnOffset(columnIndex));
        }

        private int putSym0(int columnIndex, CharSequence utf16Value, SymbolMapReader symbolMapReader) {
            int key;
            if (utf16Value != null) {
                final var utf16Map = symbolMaps.getQuick(columnIndex);
                final int hashCode = Chars.hashCode(utf16Value);
                final int index = utf16Map.keyIndex(utf16Value, hashCode);
                if (index > -1) {
                    key = symbolMapReader.keyOf(utf16Value);
                    if (key == SymbolTable.VALUE_NOT_FOUND) {
                        // Add it to in-memory symbol map
                        // Locally added symbols must have a continuous range of keys
                        final int initialSymCount = initialSymbolCounts.get(columnIndex);
                        key = initialSymCount + localSymbolIds.get(columnIndex);
                        utf16Map.putAt(index, utf16Value, key, hashCode);
                        localSymbolIds.increment(columnIndex);
                    } else {
                        utf16Map.putAt(index, utf16Value, key, hashCode);
                    }
                } else {
                    key = utf16Map.valueAt(index);
                }
            } else {
                key = SymbolTable.VALUE_IS_NULL;
                if (!symbolMapNullFlags.get(columnIndex)) {
                    symbolMapNullFlags.set(columnIndex, true);
                    symbolMapNullFlagsChanged.set(columnIndex, true);
                }
            }

            getPrimaryColumn(columnIndex).putInt(key);
            setRowValueNotNull(columnIndex);
            return key;
        }

        private int putSymUtf8Slow(
                int columnIndex,
                DirectUtf8Sequence utf8Value,
                SymbolMapReader symbolMapReader
        ) {
            return putSym0(
                    columnIndex,
                    Utf8s.directUtf8ToUtf16(utf8Value, tempSink),
                    symbolMapReader
            );
        }

        private void setTimestamp(long value) {
            getPrimaryColumn(timestampIndex).putLong128(value, segmentRowCount);
            setRowValueNotNull(timestampIndex);
            this.timestamp = value;
        }
    }
}
