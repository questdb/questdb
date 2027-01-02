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

package io.questdb.griffin.batch;

import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.griffin.batch.scan.AbstractTableScan;
import io.questdb.griffin.batch.scan.IoParquetScan;
import io.questdb.griffin.batch.scan.MorselReader;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.MorselSource;
import io.questdb.griffin.batch.scan.ParquetStatsRequest;
import io.questdb.griffin.batch.scan.ScanPrefilter;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.lv.LiveViewPageFrameCursor;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * A group of drivers that put out rows in parallel, morsel by morsel, see {@link SegmentRows}, delivering through the
 * delivery each execution chooses for their consumer, see
 * {@link SegmentDelivery}: an ordered gather, a ready gather, which also takes the batches of a single driver, or
 * local sinks whose owner merges them. It is the source of the segment that consumes it, whose thread runs drivers
 * itself when nothing is ready, so the query completes without any worker as well. Over a dispatcher whose runtime has
 * no workers it runs one driver and launches nothing.
 * A dispatcher that refuses a launch because it quiesces cancels the query, unless the consumer is a
 * fiber of the dispatcher's own runtime. A driver that finds the query interrupted records the interruption for the
 * consumer. A consumer with a task wait returns with saved state while its drivers run; a driver that is ready but
 * has no fiber wakes it, so it runs the driver itself. The consumer prepares the phases of the rows that need it, the
 * first before the drivers start and the others once it took every row before them. A consumer that reads the rows of
 * the scan in order reaches the scan through {@link ScanAccess}.
 */
public final class DriverSegment extends QueryTaskGroup implements BatchSource, ScanAccess {
    // Maximum raw input rows driver 0 scans alone during sink-requested admission lead before releasing peers.
    static final long ADMISSION_LEAD_INPUT_ROWS = 262_144L;
    // Maximum active CPU time driver 0 spends alone during non-costly admission lead before releasing peers.
    private static final long ADMISSION_LEAD_NANOS = 500_000L;
    // Read-wait budget during sink-requested admission lead so multi-phase explicit-IO / Parquet opens do not
    // prematurely disable admission capping before ADMISSION_LEAD_INPUT_ROWS or Rust ADMISSION_SCAN_ROWS.
    private static final int ADMISSION_LEAD_READ_WAITS = 64;
    // Cardinality-aware solo lead bounds for cheap native fixed-key high-cardinality GROUP BY.
    private static final long GROUP_CARD_SOLO_MAX_ROWS = 1_500_000L;
    private static final int GROUP_CARD_LEAD_MORSEL_ROWS = SegmentInput.MIN_MORSEL_ROWS;
    private static final long GROUP_CARD_LEAD_PROBE_ROWS = 2L * SegmentInput.MIN_MORSEL_ROWS;
    private static final long GROUP_CARD_LEAD_MAX_NANOS = 5_000_000L;
    private static final long GROUP_CARD_MAX_NANOS_PER_ROW = 150L;
    private static final int GROUP_CARD_LEAD_NONE = 0;
    private static final int GROUP_CARD_LEAD_PROBING = 1;
    private static final int GROUP_CARD_LEAD_SOLO = 2;
    private static final int GROUP_CARD_LEAD_FANOUT = 3;
    // the rows of the first batches of a driver whose operators write values of a width they cannot tell
    static final int FIRST_BATCH_ROWS = 32;
    private static final VarHandle PEER_LAUNCH_DEFERRED;

    static {
        try {
            PEER_LAUNCH_DEFERRED = MethodHandles.lookup().findVarHandle(DriverSegment.class, "isPeerLaunchDeferred", boolean.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // about what it takes to open, wake and release a driver
    private static final long DRIVER_NANOS = 12_500L;
    // how long the first driver runs alone for a consumer that reads few rows, about what a few others take to start, and the
    // waits it meets meanwhile: non-read waits, and explicit-read waits (open, metadata, filter, payload)
    private static final long LEAD_NANOS = 4 * DRIVER_NANOS;
    private static final int LEAD_READ_WAITS = 4;
    // the rows that a driver reads in about that time where a row costs little
    private static final long LEAD_ROWS = 64L * BatchRuntime.BATCH_ROW_COUNT;
    private static final int LEAD_WAITS = 2;
    // initial parallel driver count for progressive slow-start on ordered small-LIMIT queries
    private static final int SMALL_LIMIT_INITIAL_DRIVERS = 2;
    private static final int GROW_AFTER = 2;
    // cap morsel size when a consumer needs at most one batch so parallel workers do not claim large ahead morsels
    private static final int SMALL_LIMIT_MORSEL_ROWS = SegmentInput.MIN_MORSEL_ROWS;
    // Minimum concurrent driver launches before switching from linear wake-ups to a 2-way binary wake tree.
    private static final int CHAINED_WAKE_THRESHOLD = 8;
    private static final int HANDOFF_ARMED = 1;
    private static final int HANDOFF_CANCELLED = 3;
    private static final int HANDOFF_LAUNCHED = 2;
    private static final int HANDOFF_NONE = 0;
    private final boolean canReadAhead;
    private final boolean canReadTail;
    private final MillisecondClock clock;
    private final NanosecondClock nanoClock;
    private final int columnCount;
    private final ObjList<SymbolTable> consumerSymbolTables = new ObjList<>(0);
    // the first defect that a driver met in the open execution, see #isDefect, whether or not the consumer meets it
    private final AsyncQueryErrorState defect = new AsyncQueryErrorState();
    private final AsyncQueryErrorState driverError = new AsyncQueryErrorState();
    private final ObjList<BatchDriver> drivers;
    // the delivery of an execution that runs one driver, or null where the drivers keep the consumer's state
    private @Nullable ReadyGather single;
    private final Host host = new Host();
    // the preparation of a phase beside the drivers that still read the one before
    private final SideWork phaseAhead = new SideWork() {
        @Override
        void run() {
            openPhases();
        }

        @Override
        void signal() {
            DriverSegment.this.signal();
        }
    };
    // the input, where the drivers of another segment run the stages of these over its rows, or null
    private final @Nullable HandedOutInput handedInput;
    private final Runnable handoffCallback = this::onUpstreamHandoffComplete;
    private final Object handoffLock = new Object();
    private final Object rampLock = new Object();
    private final boolean hasPhases;
    private final InPlaceSink inPlaceSink = new InPlaceSink();
    // the steps of an open, which each execution takes
    private final BatchOpen.Step openConsumerSymbolTables = this::openConsumerSymbolTables;
    private final BatchOpen.Step openDrivers = this::openDrivers;
    private final boolean isFrameColumnSelection;
    private final boolean isFrameProjection;
    // whether a stage of the drivers looks up frames of a table, see BatchOperator#looksUpFrames
    private final boolean hasFrameLookups;
    // the delivery of drivers that keep the consumer's state, see deliverLocally, or null when the operators keep none
    private final @Nullable LocalSinks local;
    // whether a second read of the scan's rows reads them again, through operators that select and evaluate nothing a
    // consumer can observe, see #countRows
    private final boolean isCountable;
    private final RecordMetadata metadata;
    // how the plan delivers the output to the consumer
    private final BatchDelivery plannedDelivery;
    private final LoneMorselScheduler loneScheduler = new LoneMorselScheduler();
    private final SegmentRows rows;
    private final FiberCancellationSignal stopSignal = new FiberCancellationSignal();
    // the scan the input reads, for the consumers that read it in order, or null for a fan-out
    private final @Nullable MorselScan scan;
    // active coordinator: loneScheduler when running lock-free on the owner, sharedScheduler otherwise
    private MorselCoordinator scheduler;
    // lazily allocated padded synchronized coordinator for multi-driver or task-backed executions
    private @Nullable MorselScheduler sharedScheduler;
    private final IntList symbolColumns = new IntList(0);
    private final ObjList<BatchDriver> wakeups = new ObjList<>(0);
    // the registration of this execution's drivers as writers of batches for a consumer in the query's budget
    private final QueryBudget.Handle batchWriters = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS);
    // whether the execution has too few rows to share between drivers, see SegmentRows#isSmall()
    private boolean isSmall;
    private int deliveredOrdinal;
    // the unsliced morsel row limit of this execution before any small-LIMIT cap, see SegmentRows#sizeMorsels
    private int baseMorselRowLimit;
    // the most rows of a morsel of this execution, see SegmentRows#sizeMorsels
    private volatile int morselRowLimit;
    // the delivery of this execution
    private SegmentDelivery delivery;
    // the gathers of executions of several drivers, kept for the next execution: ordered for a consumer that reads the
    // serial order, and ready for one that reads none
    private @Nullable OrderedGather gather;
    private @Nullable ReadyGather readyGather;
    private int activeDriverCount;
    // the rows a count read so far, which a count that a task wait suspended goes on from
    private long countedRows;
    private long stopGeneration;
    private boolean isOpen;
    // whether driver 0 may bind a single mapped native frame directly via MorselSource#tryBindSingleFrame
    private boolean canReadSingleFrame;
    // whether this execution bound a single mapped native frame directly in driver 0
    private boolean isSingleFrame;
    // the consumer has work beside the segment, which it may give to a driver that waits for the others
    private volatile boolean hasConsumerOtherWork;
    // whether resumeAfterErrors() has been enabled for this execution, to apply to late-opened drivers too
    private boolean isResumingAfterErrors;
    private boolean isStarted;
    // whether the consumer has its own cloned symbol tables (skipped when task state is deferred with no concurrent drivers)
    private boolean hasConsumerSymbolTables;
    // whether rows.seedFirstObservations() has already run in this execution
    private boolean hasSeededFirstObservations;
    // whether openDrivers() deferred full task/pool/delivery setup for a single-driver owner execution
    private boolean isTaskStateDeferred;
    // whether this execution overrides a local-sink segment to stream directly on one driver through next()
    private boolean isDirectStreamOverride;
    // active execution mode of the segment; see transitionMode(Mode) for legal transitions
    private Mode mode = Mode.PARALLEL;
    // whether the owner deferred launching driver 0 so it can drive it directly first
    private boolean isDriver0LaunchDeferred;
    // whether peer drivers 1..activeDriverCount-1 stay parked until driver 0 finishes sink-requested admission lead
    private volatile boolean isPeerLaunchDeferred;
    // async RunEnd.WAIT count observed by driver 0 while peer launch is deferred
    private int deferredPeerWaits;
    // whether driver 0 is waiting for a lead-requesting sink to decide so its prefilter can be pushed to the scan
    private volatile boolean isWaitingForSinkLead;
    // whether the delivery was opened for this execution
    private boolean isDeliveryOpen;
    // whether a consumer retains output buffers across next() calls (default true until BatchPipeline says otherwise)
    private boolean isOutputRetained = true;
    // the reader of the pipelines keeps their batches, see #retainPipelineOutputs
    private boolean isPipelineOutputRetained;
    // see #serveLongBatches
    private boolean hasLongBatches;
    // whether the local sink reads only row counts and no column values
    private boolean isCountOnly;
    private @Nullable NativeRun.GroupPushTarget tailGroupTarget;
    // whether the shared BufferPool was opened for this execution
    private boolean isPoolOpen;
    // whether this execution ever opened the shared BufferPool (retained after release for evidence)
    private boolean hasUsedPool;
    // whether waitAlone() can skip entering TaskWait.scope() (synchronous mapped scan with no async waits)
    private boolean canSkipWaitScope;
    // how long a leading driver ran before the current call of the consumer, when that began, and the waits it met
    private long leadNanos;
    private int leadReadWaits;
    // the rows of an input that the leading driver may read to its end before others help, or -1 when it leads for a consumer
    // that may need few of the rows
    private long leadRows;
    private long leadStart;
    private int leadWaits;
    // state of cardinality-aware solo lead for bounded native GROUP BY (GROUP_CARD_LEAD_*)
    private int groupCardLeadState;
    // the drivers of the execution that are open
    private int openDriverCount;
    // the open of the drivers that open late, or null before the first of them
    private @Nullable BatchOpen lateOpen;
    // the buffers the drivers' batches are written to, shared so a buffer a batch of one driver no longer reads serves
    // any driver's next batch, or null before an execution whose drivers publish batches
    private @Nullable BufferPool pool;
    // the drivers the last execution opened (retained after release for evidence and inspection)
    private int lastOpenDriverCount;
    // the rows that the scan serves at most, see #limitRows
    private long rowLimit;
    // whether the consumer left the lone driver with saved state, which goes on with the next call
    private boolean hasLeftAlone;
    private int handoffLaunchCount;
    private @Nullable SegmentPreparation handoffPrep;
    private volatile int handoffState;
    private @Nullable DriverSegment handoffUpstream;
    // whether the current execution uses progressive concurrency slow-start for ordered small LIMIT
    private volatile boolean isSmallLimitRamp;
    // number of drivers launched so far in Mode.PARALLEL (equals activeDriverCount unless slow-start is active)
    private volatile int launchedDriverCount;
    // next delivery.consumed() ordinal at which progressive slow-start doubles launchedDriverCount
    private volatile int rampAtOrdinal = Integer.MAX_VALUE;
    // the drivers that have a task in this execution: those that started
    private volatile int taskCount;
    private SqlExecutionContext context;
    private volatile boolean isDeliveryPaused;
    // the rows that are enough for the consumer, see BatchSource#demand, which the drivers read
    private volatile long enoughRows = Long.MAX_VALUE;
    private volatile boolean isStopped;
    private volatile long startTime = Long.MAX_VALUE;

    /**
     * A segment whose drivers put out {@code rows}, rows of {@code metadata}. {@code delivery}: how they reach the
     * consumer; with {@code isLocal}, the drivers' operators keep the consumer's state, and its local sink takes their
     * rows, see {@link #deliverLocally}. Takes {@code rows}.
     */
    public DriverSegment(CairoConfiguration configuration, SegmentRows rows, RecordMetadata metadata, BatchDelivery delivery, boolean isLocal) {
        final SegmentSpec spec = rows.getSpec();
        final ChainTraits traits = rows.getTraits();
        this.plannedDelivery = delivery;
        this.scheduler = loneScheduler;
        this.single = isLocal ? null : new ReadyGather(loneScheduler, delivery.mode() == BatchDelivery.Mode.UNORDERED, 1);
        this.local = isLocal ? new LocalSinks(loneScheduler) : null;
        this.delivery = isLocal ? local : single;
        this.rows = rows;
        this.scan = rows.getInput().getScan();
        this.clock = configuration.getMillisecondClock();
        this.nanoClock = configuration.getNanosecondClock();
        this.metadata = metadata;
        this.columnCount = metadata.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                symbolColumns.add(i);
            }
        }
        // the rows nothing matched follow those of the scan, so a consumer reads no part of the output from the scan
        final boolean isScanOutput = scan != null && spec.getLateRows().size() == 0;
        this.isCountable = isScanOutput && scan.supportsFilteredRewind() && traits.isRowSelection();
        this.canReadAhead = isScanOutput && traits.canReadAhead();
        this.canReadTail = isScanOutput && traits.canReadTail();
        // a consumer that reads the frames of the scan passes no gate
        this.isFrameProjection = isScanOutput && !scan.isIndexed() && traits.isProjection() && spec.getGates().size() == 0;
        this.isFrameColumnSelection = isFrameProjection && traits.isColumnSelection();
        this.hasPhases = rows.getPhaseCount() > 1;
        this.handedInput = rows.getHandedInput();
        final int driverCount = rows.getDriverCount();
        this.drivers = new ObjList<>(driverCount);
        drivers.setPos(driverCount);
        // the drivers that hand out rows know those of the segment by their numbers, whether they open or not
        for (int i = 0, n = handedInput != null ? driverCount : 1; i < n; i++) {
            getDriver(i);
        }
        this.hasFrameLookups = drivers.getQuick(0).getPipeline().looksUpFrames();
        // a local sink takes the only batch while it stays as it is
        this.canReadSingleFrame = isLocal && hasSingleFrameStages();
        if (handedInput != null) {
            handedInput.attach(this);
        }
    }

    /**
     * A segment of one driver that runs {@code operators} over the batches of {@code source}, rows of {@code metadata},
     * delivering them directly. A test hook: no plan places an operator in a driver that the segment rejects, see
     * {@link BatchTraits#hasEarlyEnd()}, so only a segment built directly shows the rejection. The segment takes
     * {@code source} and {@code operators}; when it rejects them, they stay the caller's.
     */
    @TestOnly
    public static DriverSegment ofBatches(CairoConfiguration configuration, BatchSource source, RecordMetadata metadata,
                                          ObjList<BatchOperator> operators) throws SqlException {
        final ObjList<ObjList<BatchOperator>> drivers = new ObjList<>(1);
        drivers.add(operators);
        return new DriverSegment(configuration, new SegmentRows(new FanOutInput(source, metadata, null), drivers,
                ChainTraits.ofOperators(operators, operators.size()), new SegmentSpec(), null), metadata, BatchDelivery.RESULT, false);
    }

    /**
     * The rows of a batch whose rows take {@code rowBytes} each, within {@code byteLimit}: at least one row, at most the
     * plan's batch row count.
     */
    public static int batchRows(long byteLimit, long rowBytes) {
        return rowBytes == 0 ? BatchRuntime.BATCH_ROW_COUNT : (int) Math.max(1, Math.min(BatchRuntime.BATCH_ROW_COUNT, byteLimit / rowBytes));
    }

    /**
     * Whether {@code failure} tells of a defect of the engine and of no row. What the failed call left half changed may
     * hold up the drivers of other morsels, so the execution ends at once, and no other one goes on with its objects.
     */
    public static boolean isDefect(Throwable failure) {
        return failure instanceof Error || failure instanceof CairoException e && e.isKernelDefect();
    }

    /**
     * As {@link #batchRows}, for the first batch: a few rows, which tell their width, where that is -1.
     */
    static int firstBatchRows(long byteLimit, long rowBytes) {
        return rowBytes >= 0 ? batchRows(byteLimit, rowBytes) : FIRST_BATCH_ROWS;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, drivers);
        drivers.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rows));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        if (hasConsumerSymbolTables) {
            return consumerSymbolTables.getQuiet(columnIndex);
        }
        return isOpen && openDriverCount > 0 ? drivers.getQuick(0).getPipeline().getSymbolTable(columnIndex) : null;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return drivers.getQuick(0).getPipeline().newSymbolTable(columnIndex);
    }

    void collectStageUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        rows.collectStageUnbuiltProducedFilters(out);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        rows.collectUnbuiltProducedFilters(out);
    }

    boolean hasStageUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return rows.hasStageUnreadyRuntimeFilter(candidates);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return rows.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public int getScanDirection() {
        return plannedDelivery.mode() != BatchDelivery.Mode.UNORDERED && rows.getTraits().isStream()
                ? rows.getInput().getScanDirection()
                : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return rows.preDynamicFilterReportedSize();
    }

    @Override
    public @Nullable BatchView next() {
        if (isStarted && isAlone() && !hasLeftAlone) {
            final BatchView batch = nextAlone();
            if (isAlone()) {
                return batch;
            }
        }
        if (hasLeftAlone) {
            // the lone driver waited, maybe for long; check boolean first so stateful check counts stay read-timing independent
            hasLeftAlone = false;
            final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
            if (breaker.checkIfTrippedNoThrottle()) {
                breaker.statefulThrowExceptionIfTrippedNoThrottle();
            }
        }
        resume();
        if (isStopped) {
            return null;
        }
        hasConsumerOtherWork = SideWork.isBesideOther();
        if (!isStarted) {
            tryArmDirectHandoff();
            final boolean hasRows = openPhases();
            isStarted = true;
            throwIfFailed();
            if (!hasRows && !hasHandedRows()) {
                if (usesLocalDelivery()) {
                    local.completeAlone(activeDriverCount, context.getCircuitBreaker());
                    scheduler.throwIfFailed();
                }
                CairoException.rethrowCleanupFailure(stopDrivers(null));
                return null;
            }
            if (handoffState != HANDOFF_LAUNCHED) {
                startDrivers(true);
            }
        }
        if (isAlone()) {
            final BatchView batch = nextAlone();
            if (isAlone()) {
                return batch;
            }
        }
        while (true) {
            observe();
            throwIfFailed();
            yieldIfDue();
            // read first: the batches a delivery holds once no morsel is in flight are those before the phase
            final boolean isPreparationDue = scheduler.isPreparationDue(canPrepareAhead() && rows.canPrepareAhead(scheduler.getPhase()));
            final BatchLease lease;
            boolean ended = false;
            boolean isTakeSucceeded = false;
            try {
                lease = delivery.take(wakeups);
                ended = lease == null && delivery.isEnded();
                isTakeSucceeded = true;
            } finally {
                final int consumed = delivery.consumed();
                if (isTakeSucceeded && !ended && isSmallLimitRamp && consumed >= rampAtOrdinal && !isStopped) {
                    maybeRampUpSmallLimitDrivers(consumed);
                }
                scheduler.resumeClaims(consumed, wakeups);
                wakeDrivers();
            }
            if (lease != null) {
                launchDeferredDriver0();
                return deliveredView(lease);
            }
            if (ended) {
                isDriver0LaunchDeferred = false;
                scheduler.throwIfFailed();
                rows.finishRead();
                return null;
            }
            if (isPreparationDue && !phaseAhead.isWaiting()) {
                launchDeferredDriver0();
                phaseAhead.proceed(scheduler.hasMorselInFlight());
                continue;
            }
            final boolean isDriver0Deferred = isDriver0LaunchDeferred;
            isDriver0LaunchDeferred = false;
            final boolean hasHelped = help();
            if (!hasHelped && isDriver0Deferred) {
                drivers.getQuick(0).dispatchIfReady();
            }
            if (hasHelped && !isSmall && hasConsumerOtherWork) {
                yieldToSink();
            } else if (!hasHelped) {
                awaitProgress(isEventBound());
            }
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        resetOpenState(open);
        rows.beginOpen(open);
        open.then(openDrivers);
    }

    /**
     * Opens the segment when its {@link SegmentRows} have already started opening in {@code open},
     * avoiding a duplicate upstream open for adaptive consumers such as {@code AdaptiveWindowInput}.
     */
    public void beginOpenWithOpenRows(BatchOpen open) throws SqlException {
        resetOpenState(open);
        open.then(openDrivers);
    }

    /**
     * Opens the segment in single-driver streaming mode when its {@link SegmentRows} have already started opening in
     * {@code open}, delivering rows through {@link #next()} instead of {@link LocalSinks} even when constructed with
     * {@code isLocal = true}. Used by {@code AdaptiveFillInput} to stream small tables through {@code BatchFill}.
     */
    public void beginOpenDirectStreamWithOpenRows(BatchOpen open) throws SqlException {
        resetOpenState(open);
        isDirectStreamOverride = true;
        open.then(openDrivers);
    }

    private void resetOpenState(BatchOpen open) {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.context = executionContext;
        isOpen = true;
        isCountOnly = false;
        tailGroupTarget = null;
        isPoolOpen = false;
        hasUsedPool = false;
        isDeliveryOpen = false;
        hasConsumerSymbolTables = false;
        hasSeededFirstObservations = false;
        isTaskStateDeferred = false;
        isDirectStreamOverride = false;
        mode = Mode.PARALLEL;
        isSingleFrame = false;
        canSkipWaitScope = false;
        isStarted = false;
        defect.clear();
        isStopped = false;
        isDeliveryPaused = false;
        activeDriverCount = openDriverCount = lastOpenDriverCount = taskCount = 0;
        hasLeftAlone = isResumingAfterErrors = isDriver0LaunchDeferred = false;
        isPeerLaunchDeferred = false;
        deferredPeerWaits = 0;
        isWaitingForSinkLead = false;
        groupCardLeadState = GROUP_CARD_LEAD_NONE;
        isSmallLimitRamp = false;
        launchedDriverCount = 0;
        rampAtOrdinal = Integer.MAX_VALUE;
        handoffState = HANDOFF_NONE;
        handoffUpstream = null;
        handoffPrep = null;
        handoffLaunchCount = 0;
        rowLimit = Long.MAX_VALUE;
        countedRows = 0;
        phaseAhead.reset();
    }

    public SegmentRows getRows() {
        return rows;
    }

    /**
     * Whether this segment has multiple drivers and the runtime dispatcher currently has active worker threads.
     */
    public boolean hasActiveWorkers(SqlExecutionContext executionContext) {
        return BatchRuntime.hasActiveWorkers(executionContext, drivers.size());
    }

    private BatchView deliveredView(BatchLease lease) {
        return deliveredView(lease.getView(), lease.getOrdinal());
    }

    private BatchView deliveredView(BatchView view, int ordinal) {
        deliveredOrdinal = ordinal;
        if (hasConsumerSymbolTables) {
            for (int i = 0, n = symbolColumns.size(); i < n; i++) {
                final int columnIndex = symbolColumns.getQuick(i);
                view.getColumn(columnIndex).setSymbolTable(consumerSymbolTables.getQuick(columnIndex));
            }
        }
        return view;
    }

    private void openDrivers(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        final BatchTestHooks hooks = executionContext.getCairoEngine().getBatchTestHooks();
        final boolean isSmallDataShared = hooks.isSmallDataShared();
        final QueryParallelFiberDispatcher dispatcher = executionContext.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        final boolean hasContextWorkers = dispatcher != null && dispatcher.hasWorkers() && BatchRuntime.executionDriverCount(executionContext) > 1;
        isSingleFrame = !isDirectStreamOverride && canReadSingleFrame && !isSmallDataShared && (tracker == null || !tracker.hasLimit())
                && PlanAnalysis.of(executionContext) == null
                && (dispatcher == null || !dispatcher.isQuiescing())
                && drivers.getQuick(0).getSource() instanceof MorselSource singleSource
                && singleSource.tryBindSingleFrame((TableScan) scan);
        int driverCount = 1;
        final boolean isDeferringTaskState;
        if (isDirectStreamOverride) {
            isSmall = true;
            isDeferringTaskState = canRunWithoutTask() && (dispatcher == null || !dispatcher.isQuiescing());
            if (!isDeferringTaskState) {
                bind(executionContext);
                reopenStop();
                runOnOwner();
            }
            drivers.getQuick(0).getPipeline().serveNormalBatches();
        } else if (isSingleFrame) {
            isSmall = true;
            isDeferringTaskState = true;
        } else {
            final DriverSegment producer = handedInput != null ? handedInput.getProducer() : null;
            isSmall = producer != null ? producer.isSmall : rows.isSmall() && !isSmallDataShared;
            if (producer != null) {
                // each driver of the producer runs the stages of one here
                driverCount = producer.activeDriverCount;
            } else if (hasContextWorkers && !isSmall) {
                driverCount = Math.min(drivers.size(), dispatcher.getDriverLimit() + 1);
                if (!isSmallDataShared) {
                    morselRowLimit = rows.sizeMorsels(hooks.getMorselRows(), driverCount);
                    driverCount = Math.min(driverCount, rows.getDriverLimit());
                    if (driverCount > 1 && scan != null && !scan.hasMappedPages() && tracker != null && tracker.hasLimit()) {
                        final long limit = tracker.getEffectiveLimit();
                        final long driverWindowBytes = drivers.getQuick(0).readWindowBytes(0);
                        if (limit > 0 && driverWindowBytes > 0) {
                            driverCount = (int) Math.min(driverCount, Math.max(1L, (limit >>> 1) / driverWindowBytes));
                        }
                    }
                }
            }
            final boolean isAsyncIoPoll = scan != null && !scan.hasMappedPages() && hasContextWorkers
                    && hasAsyncWaitSink();
            final boolean isOwnerSingleDriver = !isAsyncIoPoll && (isSmall
                    || (driverCount == 1 && !isSmallDataShared
                    && (!hasContextWorkers || (rows.hasSmallSecondInputs() && (scan == null || scan.hasMappedPages())))));
            isDeferringTaskState = producer == null && isOwnerSingleDriver && driverCount == 1 && !isSmallDataShared && canRunWithoutTask()
                    && (dispatcher == null || !dispatcher.isQuiescing());
            if (!isDeferringTaskState) {
                bind(executionContext);
                reopenStop();
                if (isOwnerSingleDriver) {
                    runOnOwner();
                }
            }
        }
        isTaskStateDeferred = isDeferringTaskState;
        transitionMode(isDeferringTaskState ? (usesLocalDelivery() || isDirectStreamOverride ? Mode.ALONE : Mode.DIRECT) : Mode.PARALLEL);
        activeDriverCount = driverCount;
        if (isTaskStateDeferred) {
            bindAlone(executionContext);
        }
        rows.setDriverCount(driverCount);
        baseMorselRowLimit = isSingleFrame ? BatchRuntime.BATCH_ROW_COUNT : rows.sizeMorsels(hooks.getMorselRows(), driverCount);
        morselRowLimit = baseMorselRowLimit;
        if (mode != Mode.DIRECT && !usesLocalDelivery()) {
            openPool(executionContext);
        }
        canSkipWaitScope = isTaskStateDeferred && (isSingleFrame || (scan != null && scan.hasMappedPages() && !rows.hasSecondInput()))
                && executionContext.getCairoEngine().getBatchTestHooks().getPendingInjection() == null
                && !drivers.getQuick(0).getPipeline().hasWaitingOperator();
        openDelivery();
        open.register(this);
        if (isTaskStateDeferred) {
            startTime = Long.MAX_VALUE;
        } else {
            initStartTime(executionContext);
        }
        // the first driver may have all rows that the consumer or the sink needs, or read them all by itself, see
        // startDrivers(), and a small LIMIT or the preparation may leave a single driver, see Host#useOwner(), so the others
        // open as they get their tasks
        final boolean isOpenedByNeed = isSingleFrame || (!isSmallDataShared && canRunWithoutTask() && rows.canOpenLate());
        openDrivers(open, isOpenedByNeed ? 1 : driverCount);
        if (symbolColumns.size() > 0 && !isSingleFrame && (!isTaskStateDeferred || (hasContextWorkers && scan != null && !scan.hasMappedPages()))) {
            open.then(openConsumerSymbolTables);
        }
    }

    private void openDrivers(BatchOpen open, int end) throws SqlException {
        final int first = openDriverCount;
        for (int i = first; i < end; i++) {
            final BatchDriver driver = getDriver(i);
            openDriverCount = i + 1;
            driver.beginOpen(open);
        }
    }

    private void openPool(SqlExecutionContext executionContext) {
        if (pool == null) {
            pool = new BufferPool();
        }
        isPoolOpen = true;
        hasUsedPool = true;
        pool.open(executionContext, PlanAnalysis.metricsOf(executionContext));
    }

    /**
     * Opens the drivers that did not open with the segment, which wait for nothing as they open.
     */
    private void openOtherDrivers() {
        if (openDriverCount == activeDriverCount) {
            return;
        }
        final int first = openDriverCount;
        if (lateOpen == null) {
            lateOpen = new BatchOpen();
        }
        try (BatchOpen open = lateOpen.reset(context, null)) {
            openDrivers(open, activeDriverCount);
            open.finish();
        } catch (SqlException e) {
            throw CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
        }
        if (isResumingAfterErrors) {
            for (int i = first; i < openDriverCount; i++) {
                drivers.getQuick(i).getPipeline().resumeAfterErrors();
            }
        }
        final PlanAnalysis metrics = PlanAnalysis.metricsOf(context);
        if (metrics != null && openDriverCount > 0) {
            metrics.maxMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS, openDriverCount);
        }
    }

    /**
     * Whether the consumer can run a driver without a task: no analysis measures the step that its task works for, and none
     * of its stages needs the task to admit the frames it looks up under a memory limit.
     */
    private boolean canRunWithoutTask() {
        if (PlanAnalysis.of(context) != null || (hasFrameLookups && hasMemoryLimit())) {
            return false;
        }
        if (scan != null && !scan.hasMappedPages() && hasAsyncWaitSink()) {
            final QueryParallelFiberDispatcher dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
            if (dispatcher != null && dispatcher.hasWorkers() && !dispatcher.isQuiescing() && BatchRuntime.executionDriverCount(context) > 1) {
                return false;
            }
        }
        return true;
    }

    static boolean isInPlaceSink(@Nullable TaskWait.Sink sink) {
        return sink instanceof InPlaceSink || sink instanceof SideWork work && work.isInPlace();
    }

    private static boolean hasAsyncWaitSink() {
        final TaskWait.Sink current = TaskWait.current();
        return (current != null && !isInPlaceSink(current)) || TaskWait.currentTaskSink() != null;
    }

    private void openConsumerSymbolTables(@Nullable BatchOpen open) {
        hasConsumerSymbolTables = true;
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int columnIndex = symbolColumns.getQuick(i);
            consumerSymbolTables.extendAndSet(columnIndex, newSymbolTable(columnIndex));
        }
    }

    /**
     * The next batch of the only driver, which the consumer runs, or null at the end of the rows.
     */
    private @Nullable BatchView nextAlone() {
        final BatchDriver driver = drivers.getQuick(0);
        while (!isStopped && !driver.hasFinishedInput()) {
            final BatchView view = waitAlone(driver);
            if (view != null) {
                return deliveredView(view, driver.getOrdinal());
            }
            if (!driver.hasFinishedInput()) {
                if (mode == Mode.LEADING && isLeadOver()) {
                    endLead();
                    return null;
                }
                openPhases();
                continue;
            }
            if (usesLocalDelivery()) {
                local.completeAlone(1, context.getCircuitBreaker());
            }
            rows.finishRead();
        }
        return null;
    }

    /**
     * Whether the consumer runs a driver itself, without a task, see {@link BatchDriver#nextAlone()}.
     */
    boolean isAlone() {
        return mode != Mode.PARALLEL;
    }

    boolean isAloneOpen() {
        return isTaskStateDeferred;
    }

    boolean isDirectAlone() {
        return mode == Mode.DIRECT;
    }

    boolean isDirectStreamOverride() {
        return isDirectStreamOverride;
    }

    private boolean usesLocalDelivery() {
        return local != null && !isDirectStreamOverride;
    }

    boolean isLeading() {
        return mode == Mode.LEADING;
    }

    @Override
    public void setOutputRetained(boolean retained) {
        isOutputRetained = retained;
    }

    /**
     * Whether the driver leads others and they join it: it took long enough, or at its pace the rest of its input takes
     * longer than all of them take to start.
     */
    boolean isLeadOver() {
        if (mode != Mode.LEADING) {
            return false;
        }
        if (usesLocalDelivery() && local.wantsLead()) {
            if (local.isLeadComplete()) {
                return true;
            }
            final long claimedRows = scheduler.getClaimedRows();
            final boolean isMapped = scan == null || scan.hasMappedPages();
            final int maxReadWaits = isMapped ? LEAD_READ_WAITS : ADMISSION_LEAD_READ_WAITS;
            if (claimedRows >= ADMISSION_LEAD_INPUT_ROWS
                    || leadWaits > LEAD_WAITS
                    || leadReadWaits > maxReadWaits) {
                return true;
            }
            if (rows.hasCostlyRows() || (isMapped && claimedRows > 0)) {
                final long nanos = leadNanos + nanoClock.getTicks() - leadStart;
                final boolean isPaceOver = leadRows < 0 || claimedRows == 0
                        ? nanos >= LEAD_NANOS
                        : nanos * (leadRows - claimedRows) > activeDriverCount * DRIVER_NANOS * claimedRows;
                if (isPaceOver && (rows.hasCostlyRows() || nanos >= ADMISSION_LEAD_NANOS)) {
                    return true;
                }
            }
            return false;
        }
        if (groupCardLeadState != GROUP_CARD_LEAD_NONE) {
            if (groupCardLeadState == GROUP_CARD_LEAD_FANOUT
                    || leadWaits > LEAD_WAITS
                    || leadReadWaits > LEAD_READ_WAITS) {
                return true;
            }
            if (groupCardLeadState == GROUP_CARD_LEAD_SOLO) {
                return false;
            }
            final long nanos = leadNanos + nanoClock.getTicks() - leadStart;
            return nanos >= GROUP_CARD_LEAD_MAX_NANOS;
        }
        if (leadWaits > LEAD_WAITS || leadReadWaits > LEAD_READ_WAITS) {
            return true;
        }
        final long nanos = leadNanos + nanoClock.getTicks() - leadStart;
        final long claimedRows = scheduler.getClaimedRows();
        // before the first claim nothing tells the pace
        return leadRows < 0 || claimedRows == 0
                ? nanos >= LEAD_NANOS
                : nanos * (leadRows - claimedRows) > activeDriverCount * DRIVER_NANOS * claimedRows;
    }

    /**
     * Whether the open input has so few rows (or is a mapped scan with an unknown row bound) that one driver may
     * lead for at most {@link #LEAD_NANOS} before waking the rest.
     */
    private boolean isInputBrief() {
        final long bound = rows.workBound();
        return scan != null
                ? scan.hasMappedPages() && bound <= LEAD_ROWS
                : bound >= 0 && bound <= LEAD_ROWS;
    }

    /**
     * Moves the delivery past the morsels that the leading driver completed, whose batches it gave to the consumer itself.
     */
    void passMorsels() {
        if (mode == Mode.LEADING) {
            final BatchLease lease = delivery.take(wakeups);
            assert lease == null : "a leading driver delivers a batch";
            scheduler.resumeClaims(delivery.consumed(), wakeups);
            if (groupCardLeadState == GROUP_CARD_LEAD_PROBING) {
                final long claimedRows = scheduler.getClaimedRows();
                if (claimedRows >= GROUP_CARD_LEAD_PROBE_ROWS) {
                    morselRowLimit = baseMorselRowLimit;
                    final long nanos = leadNanos + nanoClock.getTicks() - leadStart;
                    final boolean isCheapPerRow = nanos <= claimedRows * GROUP_CARD_MAX_NANOS_PER_ROW;
                    final long groupingHandle = tailGroupTarget != null ? tailGroupTarget.getGroupingHandle() : 0L;
                    if (isCheapPerRow && groupingHandle != 0L && NativeGroups.bypassedRows(groupingHandle) > 0L) {
                        groupCardLeadState = GROUP_CARD_LEAD_SOLO;
                    } else {
                        groupCardLeadState = GROUP_CARD_LEAD_FANOUT;
                    }
                }
            }
        }
    }

    /**
     * Has the other drivers join the first one, which goes on from where it is, now with a task as they do.
     */
    private void endLead() {
        groupCardLeadState = GROUP_CARD_LEAD_NONE;
        if (!isSmallLimitRamp) {
            morselRowLimit = baseMorselRowLimit;
        }
        if (usesLocalDelivery() && local.wantsLead() && !local.isLeadComplete()) {
            local.endLead();
        }
        onSinkLeadDecided();
        transitionMode(Mode.PARALLEL);
        rows.setLeading(false);
        drivers.getQuick(0).limitBatchRows(BatchRuntime.BATCH_ROW_COUNT);
        promoteSchedulerToShared();
        startTasks(true);
    }

    private @Nullable BatchView runAlone(BatchDriver driver) {
        if (mode != Mode.LEADING) {
            return driver.nextAlone(mode == Mode.DIRECT);
        }
        leadStart = nanoClock.getTicks();
        try {
            return driver.nextAlone(false);
        } catch (QueryPendingException e) {
            if (e == QueryPendingException.FOR_READ) {
                leadReadWaits++;
            } else {
                leadWaits++;
            }
            throw e;
        } finally {
            // isLeadOver() adds the time from here on
            final long now = nanoClock.getTicks();
            leadNanos += now - leadStart;
            leadStart = now;
        }
    }

    /**
     * Runs the driver to its next batch: its steps register what they wait for, so a consumer that has no task-wait sink
     * waits in place between them.
     */
    private @Nullable BatchView waitAlone(BatchDriver driver) {
        if (canSkipWaitScope && !hasConsumerOtherWork && TaskWait.current() == null && !isOwnerParkable()) {
            return runAlone(driver);
        }
        final TaskWait.Scope waits = TaskWait.scope();
        final TaskWait.Sink outer = waits.enter(inPlaceSink);
        if (outer != null) {
            waits.enter(outer);
            hasLeftAlone = true;
            final BatchView view = runAlone(driver);
            hasLeftAlone = false;
            return view;
        }
        try {
            while (true) {
                try {
                    return runAlone(driver);
                } catch (QueryPendingException e) {
                    if (!inPlaceSink.hasWait()) {
                        throw e;
                    }
                }
                waits.enter(null);
                inPlaceSink.await(context);
                final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
                if (breaker.checkIfTrippedNoThrottle()) {
                    breaker.statefulThrowExceptionIfTrippedNoThrottle();
                }
                waits.enter(inPlaceSink);
            }
        } finally {
            inPlaceSink.closeWait();
            waits.enter(null);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        isCountOnly = false;
        isDirectStreamOverride = false;
        tailGroupTarget = null;
        hasSeededFirstObservations = false;
        isResumingAfterErrors = false;
        isDriver0LaunchDeferred = false;
        isPeerLaunchDeferred = false;
        deferredPeerWaits = 0;
        isWaitingForSinkLead = false;
        groupCardLeadState = GROUP_CARD_LEAD_NONE;
        isSmallLimitRamp = false;
        launchedDriverCount = 0;
        rampAtOrdinal = Integer.MAX_VALUE;
        final boolean isSingleFrameBeforeRelease = isSingleFrame;
        isSingleFrame = false;
        enoughRows = Long.MAX_VALUE;
        failure = stopDrivers(failure);
        failure = taskCount > 0 ? stopTasks(failure) : closeProgress(failure);
        failure = phaseAhead.closeWait(failure);
        final PlanAnalysis metrics = context != null ? PlanAnalysis.metricsOf(context) : null;
        if (metrics != null && openDriverCount > 0) {
            metrics.maxMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS, openDriverCount);
        }
        context = null;
        failure = rows.releasePreparations(releaseDelivery(failure));
        driverError.clear();
        for (int i = 0; i < openDriverCount; i++) {
            failure = drivers.getQuick(i).release(failure);
        }
        if (isSingleFrameBeforeRelease && openDriverCount == 0) {
            failure = drivers.getQuick(0).getSource().release(failure);
        }
        lastOpenDriverCount = openDriverCount;
        openDriverCount = 0;
        if (isPoolOpen) {
            isPoolOpen = false;
            failure = pool.release(failure);
        }
        if (hasConsumerSymbolTables) {
            hasConsumerSymbolTables = false;
            failure = Misc.freeObjListIfCloseableBestEffort(failure, consumerSymbolTables);
            consumerSymbolTables.clear();
        }
        unbind();
        // a branch that runs the pipelines of this segment without opening it must not find the stop of the last execution
        isStopped = false;
        return rows.release(failure);
    }

    /**
     * The rows when the snapshots of the segment's input tell them without counting, or -1.
     */
    @Override
    public long calculateSize() {
        return rows.calculateSize(false);
    }

    @Override
    public long calculateSizeForCount() {
        return rows.calculateSize(true);
    }

    @Override
    public long reportedSize() {
        return rows.reportedSize();
    }

    @Override
    public long rowBound() {
        if (hasAlwaysEmptyInputStage()) {
            return 0;
        }
        return rows.rowBound();
    }

    @Override
    public void stop() {
        if (isOpen) {
            CairoException.rethrowCleanupFailure(stopDrivers(null));
        }
    }

    /**
     * The access to the scan of the segment, see {@link ScanAccess}, or null for the lanes of a fan-out and for the single
     * frame of a small table, all of whose rows are the first batch.
     */
    @Override
    public @Nullable ScanAccess scanAccess() {
        return (scan != null && !isSingleFrame) || rows.getInput().canLimitRows() ? this : null;
    }

    @Override
    public boolean canCount() {
        return isCountable;
    }

    /**
     * Counts the rows the segment delivers by reading its delivery to its end, then starts the execution over, see
     * {@link #rewind()}.
     */
    @Override
    public long countRows() {
        assert isCountable;
        BatchView batch;
        while ((batch = next()) != null) {
            countedRows += batch.getRowCount();
        }
        final long rows = countedRows;
        countedRows = 0;
        rewind();
        return rows;
    }

    @Override
    public int deliveredOrdinal() {
        return deliveredOrdinal;
    }

    /**
     * Ends the input as a driver found that the consumer needs no more rows: no driver claims a morsel from then on, and
     * those that run or wait in one leave it. The consumer still reads the batches that the drivers hand over.
     */
    public void endInput() {
        scheduler.endInput();
        wakeWaitingDrivers();
    }

    /**
     * Ends the input before morsel {@code ordinal} as a driver found that the consumer needs no rows of it and of the later
     * ones: no driver claims one of them from then on, and those that run or wait in one leave it.
     */
    public void endInput(int ordinal) {
        scheduler.endInput(ordinal);
        wakeWaitingDrivers();
    }

    long getEnoughRows() {
        return enoughRows;
    }

    @Override
    public void resumeAfterErrors() {
        assert !isStarted;
        if (canReadTail) {
            isResumingAfterErrors = true;
            for (int i = 0; i < openDriverCount; i++) {
                drivers.getQuick(i).getPipeline().resumeAfterErrors();
            }
        }
    }

    @Override
    public boolean canLimitRows() {
        return scan != null ? scan.canLimitRows() : rows.getInput().canLimitRows();
    }

    @Override
    public boolean isExactRowLimit() {
        return scan != null || rows.getInput().isExactRowLimit();
    }

    /**
     * Serves rows {@code [lo, hi)} of the scan until the next {@link #beginOpen}. Call it before the first {@link #next()}.
     */
    @Override
    public void limitRows(long lo, long hi) {
        assert !isStarted;
        assert canLimitRows();
        if (scan != null) {
            scan.limitRows(lo, hi);
        } else {
            rows.getInput().limitRows(lo, hi);
        }
        rowLimit = hi >= lo ? hi - lo : 0;
        if (BatchRuntime.isSmall(rowLimit) && !usesLocalDelivery() && rows.getTraits().isProjection()) {
            if (activeDriverCount > 1 && !hasPhases && !rows.hasCostlyRows()
                    && !context.getCairoEngine().getBatchTestHooks().isSmallDataShared()
                    && context.getCairoEngine().getBatchTestHooks().getPendingInjection() == null
                    && canRunWithoutTask()) {
                final QueryParallelFiberDispatcher dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
                if (dispatcher == null || !dispatcher.isQuiescing()) {
                    routeSmallLimitToAlone();
                }
            }
            if (activeDriverCount == 1 && openDriverCount > 0) {
                drivers.getQuick(0).limitBatchRows((int) Math.max(1, rowLimit));
            }
        }
        baseMorselRowLimit = rows.sizeMorsels(context.getCairoEngine().getBatchTestHooks().getMorselRows(), activeDriverCount);
        morselRowLimit = baseMorselRowLimit;
    }

    private void routeSmallLimitToAlone() {
        Throwable failure = null;
        for (int i = 1; i < openDriverCount; i++) {
            failure = drivers.getQuick(i).release(failure);
        }
        openDriverCount = Math.min(openDriverCount, 1);
        activeDriverCount = 1;
        rows.setDriverCount(1);
        failure = releaseDelivery(failure);
        bindAlone(context);
        isTaskStateDeferred = true;
        transitionMode(Mode.DIRECT);
        canSkipWaitScope = scan != null && scan.hasMappedPages() && !rows.hasSecondInput()
                && !drivers.getQuick(0).getPipeline().hasWaitingOperator();
        morselRowLimit = baseMorselRowLimit;
        openDelivery();
        if (openDriverCount > 0) {
            drivers.getQuick(0).updateWindowByteLimit(delivery.decodeWindowBytes());
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean openTail(SqlExecutionContext context) throws SqlException {
        return !isStarted && canReadTail && scan != null && scan.openTail(context);
    }

    /**
     * Starts the execution over once a count read its rows: stops the drivers, rewinds the scan and opens the delivery
     * again, and the next {@link #next()} starts the drivers, as the preparations completed.
     */
    @Override
    public void rewind() {
        final Throwable stopFailure = taskCount > 0 ? stopTasks(stopDrivers(null)) : stopDrivers(null);
        CairoException.rethrowCleanupFailure(releaseDelivery(stopFailure));
        if (defect.hasError()) {
            defect.throwError();
        }
        scan.rewind();
        if (mode == Mode.LEADING) {
            transitionMode(Mode.PARALLEL);
            rows.setLeading(false);
        } else if (mode == Mode.ALONE && !isTaskStateDeferred) {
            transitionMode(Mode.PARALLEL);
        }
        morselRowLimit = baseMorselRowLimit;
        openDelivery();
        // what the stopped drivers raised belongs to the count, which has delivered its rows
        if (isTaskStateDeferred) {
            isStopped = false;
        } else {
            reopenStop();
        }
        for (int i = 0; i < openDriverCount; i++) {
            drivers.getQuick(i).rewind();
        }
        isStarted = false;
        hasSeededFirstObservations = false;
        isDriver0LaunchDeferred = false;
        isPeerLaunchDeferred = false;
        deferredPeerWaits = 0;
        isWaitingForSinkLead = false;
        groupCardLeadState = GROUP_CARD_LEAD_NONE;
        isSmallLimitRamp = false;
        launchedDriverCount = 0;
        rampAtOrdinal = Integer.MAX_VALUE;
        handoffState = HANDOFF_NONE;
        handoffUpstream = null;
        handoffPrep = null;
        taskCount = 0;
    }

    @Override
    public void stopAfter(int ordinal) {
        endInput(ordinal + 1);
    }

    void enterStopSignal(SuspensionScope.CarrierScope scope) {
        SuspensionScope.enterSupplementalCancellationSignal(scope, stopSignal, stopGeneration);
    }

    long getTicks() {
        return nanoClock.getTicks();
    }

    /**
     * Whether the consumer has work beside the segment.
     */
    boolean hasConsumerOtherWork() {
        return hasConsumerOtherWork;
    }

    boolean isYieldDue(long runStart, boolean isOwner) {
        return nanoClock.getTicks() - runStart >= ownerSlice();
    }

    /**
     * The most rows of a morsel that a driver of this execution claims.
     */
    int getMorselRowLimit() {
        return morselRowLimit;
    }

    int getLaunchedDriverCount() {
        return launchedDriverCount;
    }

    @TestOnly
    public int getBuiltDriverCountForTesting() {
        int count = 0;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            if (drivers.getQuick(i) != null) {
                count++;
            }
        }
        return count;
    }

    @TestOnly
    public BatchDriver getDriverForTesting(int index) {
        return getDriver(index);
    }

    @TestOnly
    public long getStartTimeForTesting() {
        return startTime;
    }

    @TestOnly
    public Mode getModeForTesting() {
        return mode;
    }

    @TestOnly
    public void failMorselForTesting(int ordinal, Throwable failure) {
        scheduler.fail(ordinal, failure);
    }

    @TestOnly
    public int getHandoffLaunchCountForTesting() {
        return handoffLaunchCount;
    }

    @TestOnly
    public boolean hasHandedInputForTesting() {
        return handedInput != null;
    }

    @TestOnly
    public boolean hasMorselInFlightForTesting() {
        return scheduler.hasMorselInFlight();
    }

    @TestOnly
    public boolean isAloneOpenForTesting() {
        return isTaskStateDeferred;
    }

    @TestOnly
    public boolean isDirectAloneForTesting() {
        return mode == Mode.DIRECT;
    }

    @TestOnly
    public boolean isUsingLoneSchedulerForTesting() {
        return scheduler == loneScheduler;
    }

    public boolean hasHandedInput() {
        return handedInput != null;
    }

    boolean hasDeferredPeers() {
        return isPeerLaunchDeferred;
    }

    boolean onDeferredPeerWaitOver() {
        return ++deferredPeerWaits > ADMISSION_LEAD_READ_WAITS;
    }

    boolean isWaitingForSinkLead() {
        return isWaitingForSinkLead;
    }

    void checkSinkLeadDecided() {
        if (isWaitingForSinkLead && local != null && local.isLeadComplete()) {
            onSinkLeadDecided();
        }
    }

    private boolean canPushScanPrefilter() {
        return scan != null
                && scan.supportsScanPrefilter()
                && handedInput == null
                && openDriverCount > 0
                && drivers.getQuick(0).getPipeline().hasNoStages()
                && columnCount > 1;
    }

    private void onSinkLeadDecided() {
        if (!isWaitingForSinkLead) {
            return;
        }
        isWaitingForSinkLead = false;
        if (scan != null) {
            final ScanPrefilter prefilter = local != null && canPushScanPrefilter() ? local.getScanPrefilter() : null;
            if (prefilter != null) {
                scan.setScanPrefilter(prefilter);
            }
            scan.setSinkAdmitting(false);
        }
    }

    void launchDeferredPeers() {
        if (PEER_LAUNCH_DEFERRED.compareAndSet(this, true, false)) {
            onSinkLeadDecided();
            if (!isStopped) {
                launchedDriverCount = activeDriverCount;
                launchChainedTasks(1, activeDriverCount);
            }
        }
    }

    void endLeadAndLaunchDeferredPeers() {
        if (PEER_LAUNCH_DEFERRED.compareAndSet(this, true, false)) {
            if (local != null) {
                local.endLead();
            }
            onSinkLeadDecided();
            if (!isStopped) {
                launchedDriverCount = activeDriverCount;
                launchChainedTasks(1, activeDriverCount);
            }
        }
    }

    boolean isPoolOpen() {
        return isPoolOpen;
    }

    boolean isSingleFrame() {
        return isSingleFrame;
    }

    /**
     * Whether this segment is eligible to run inline on a network thread when open-time bounds prove it tiny:
     * requires a bounded mapped {@link TableScan} (with an inline-safe LIMIT or explicit timestamp intervals)
     * or {@link SeriesInput} with no joins, no preparations, no runtime filters, and only inline-safe driver stages.
     */
    boolean isInlineEligible(boolean hasOuterInlineLimit) {
        if (handedInput != null || local != null || !canReadAhead || rows.needsPreparation(0) || rows.hasRuntimeFilters() || rows.hasSecondInput()) {
            return false;
        }
        final boolean isTableScan = scan instanceof TableScan table && table.canReadSingleFrame();
        final boolean isSeries = rows.getInput() instanceof SeriesInput;
        if (!isTableScan && !isSeries) {
            return false;
        }
        boolean hasInlineLimit = hasOuterInlineLimit;
        final ObjList<BatchOperator> stages = drivers.getQuick(0).getPipeline().operators;
        for (int i = 0, n = stages.size(); i < n; i++) {
            final BatchOperator stage = stages.getQuick(i);
            if (!stage.isInlineSafe()) {
                return false;
            }
            if (stage.isLimit()) {
                hasInlineLimit = true;
            }
        }
        return !isTableScan || hasInlineLimit || ((TableScan) scan).hasIntervals();
    }

    /**
     * Whether the open segment runs purely on the caller's thread in direct mode with no Parquet/catalog/delta
     * partitions, and keeps filtered inputs bounded so a selective LIMIT never scans a large table on a network thread.
     */
    boolean isInlineReady() {
        if (!isTaskStateDeferred || activeDriverCount > 1) {
            return false;
        }
        if (scan instanceof TableScan table && table.hasNonInlinePartitions()) {
            return false;
        }
        final ObjList<BatchOperator> stages = drivers.getQuick(0).getPipeline().operators;
        for (int i = 0, n = stages.size(); i < n; i++) {
            final BatchOperator stage = stages.getQuick(i);
            if (!stage.isInlineReady(BatchPipeline.INLINE_MAX_ROWS)) {
                return false;
            }
            if (stage.isInlineFilter()) {
                final long inputRows = rows.rowBound();
                if (inputRows < 0 || inputRows > BatchPipeline.INLINE_FILTER_MAX_INPUT_ROWS) {
                    return false;
                }
            }
        }
        return true;
    }

    @TestOnly
    public void setDeliveryPausedForTesting(boolean paused, boolean renewTimeout) {
        setDeliveryPaused(paused, renewTimeout);
    }

    @TestOnly
    void markStoppedForTesting() {
        isStopped = true;
        isDriver0LaunchDeferred = false;
    }

    @TestOnly
    void openPhasesForTesting() {
        openPhases();
    }

    @TestOnly
    void startDriversForTesting() {
        openPhases();
        isStarted = true;
        startDrivers(false);
    }

    @TestOnly
    SegmentRows getSegmentRowsForTesting() {
        return rows;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Lets driver 0 bind a single mapped native frame directly via {@link MorselSource#tryBindSingleFrame(TableScan)}
     * when the table fits one frame and one batch and the stages only filter and project its rows. {@code consumers}:
     * the stages over the segment, none of which may keep a batch across reads.
     */
    void allowSingleFrame(ObjList<BatchOperator> consumers) {
        for (int i = 0, n = consumers.size(); i < n; i++) {
            if (consumers.getQuick(i).retainsInput()) {
                return;
            }
        }
        canReadSingleFrame = hasSingleFrameStages();
    }

    /**
     * Whether the drivers only filter and project the rows of a table, which can have a single frame.
     */
    private boolean hasSingleFrameStages() {
        if (!(scan instanceof TableScan table) || !table.canReadSingleFrame() || !canReadAhead || rows.needsPreparation(0) || rows.hasRuntimeFilters()) {
            return false;
        }
        final ObjList<BatchOperator> stages = drivers.getQuick(0).getPipeline().operators;
        for (int i = 0, n = stages.size(); i < n; i++) {
            if (!stages.getQuick(i).isSingleFrameStage()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Adds {@code preparation}, which the drivers wait for behind join step {@code step}, before the segment opens.
     */
    void addPreparation(SegmentPreparation preparation, int step) {
        rows.getSpec().getScheduler().add(preparation, step);
        if (handedInput != null) {
            handedInput.ensureStagePreparation();
        }
    }

    /**
     * Whether the drivers of the open execution may end their input before its last row: a stage does, or their sink.
     */
    boolean canEndInput() {
        return delivery.canEndInput() || rows.canEndInput();
    }

    /**
     * Whether drivers do all the work that the stages wait for, see {@link SegmentPreparation#canOverlap()}.
     */
    boolean canOverlapPreparations() {
        return rows.getSpec().getScheduler().canOverlap();
    }

    int getColumnCount() {
        return columnCount;
    }

    /**
     * Has the pipeline of each driver keep its output batches, for a reader that runs the pipelines itself, see
     * {@link DriverPipeline#retainOutput()}. Call it before the segment opens.
     */
    public void retainPipelineOutputs() {
        isPipelineOutputRetained = true;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            if (driver != null) {
                driver.getPipeline().retainOutput();
            }
        }
    }

    /**
     * The driver of number {@code index}, on the consumer's thread. The segment builds a driver for the first execution
     * that opens it: one is enough for few rows, however many the plan prepared.
     */
    public BatchDriver getDriver(int index) {
        BatchDriver driver = drivers.getQuick(index);
        if (driver == null) {
            final DriverPipeline pipeline = rows.newPipeline(index, local != null);
            if (local != null && pipeline.hasNoStages()) {
                pipeline.getSource().setDirectLocal();
            }
            if (isPipelineOutputRetained) {
                pipeline.retainOutput();
            }
            if (hasLongBatches) {
                pipeline.serveLongBatches();
            }
            if (isCountOnly) {
                pipeline.setCountOnly();
            }
            if (tailGroupTarget != null) {
                pipeline.setTailGroupTarget(tailGroupTarget, index);
            }
            driver = new BatchDriver(this, index, pipeline, local);
            drivers.setQuick(index, driver);
        }
        return driver;
    }

    /**
     * Whether the stages wait for anything before the drivers run them.
     */
    boolean hasPreparations() {
        return !rows.getSpec().getScheduler().isEmpty();
    }

    /**
     * Whether a stage of the drivers joins their rows to those of another input.
     */
    boolean hasSecondInput() {
        return rows.hasSecondInput();
    }

    /**
     * Whether a stage of the drivers keeps batches past the call that hands them to it, or decoded frames of a table that it
     * looks up, see {@link BatchOperator#retainsInput()} and {@link BatchOperator#looksUpFrames()}.
     */
    boolean keepsBatches() {
        return hasFrameLookups || drivers.getQuick(0).getPipeline().retainsBatches();
    }

    /**
     * Whether the consumer reads a row of the open execution.
     */
    boolean needsInput() {
        return !usesLocalDelivery() || local.needsInput();
    }

    /**
     * Completes what the stages wait for, and returns whether a row can pass them. The driver of another segment runs them
     * then, see {@link HandedOutInput}. It may return with saved state after registering a task wait, and the next call goes
     * on.
     */
    boolean prepareStages() {
        return rows.prepareStages(host);
    }

    /**
     * Stops active stage preparations without re-entering this segment's own {@link HandedOutInput}.
     */
    void stopPreparations() {
        rows.getSpec().getScheduler().stop();
    }

    /**
     * Stops the drivers, and waits until none runs. The consumer has stopped.
     */
    @Nullable Throwable stopAndWait(@Nullable Throwable failure) {
        return isOpen ? stopTasks(stopDrivers(failure)) : failure;
    }

    /**
     * Raises the failure of a driver that ends the execution, if any.
     */
    void throwIfFailed() {
        if (driverError.hasError()) {
            driverError.throwError();
        }
    }

    BufferPool getPool() {
        return pool;
    }

    /**
     * The bytes that a stage of a driver may write at once, 0 when the query has no memory limit: the share of a batch that
     * waits for a consumer, or, where the drivers keep their rows, an equal part for each driver of what a single writer may
     * take.
     */
    long getBatchByteLimit() {
        final QueryBudget budget = batchWriters.getBudget();
        if (budget != null) {
            return budget.getBatchByteLimit();
        }
        final MemoryTracker tracker = usesLocalDelivery() ? context.getMemoryTracker() : null;
        return tracker != null && tracker.hasLimit() ? Math.max(1, tracker.getBudget().getBatchShare() / activeDriverCount) : 0;
    }

    /**
     * The drivers that the execution may run, or that the last one might.
     */
    public int getActiveDriverCount() {
        return activeDriverCount;
    }

    /**
     * The morsel ordinal whose failure the consumer meets, or -1.
     */
    public int getFailedMorsel() {
        return scheduler.getFailedMorsel();
    }

    /**
     * Whether no background worker task can still push batches into a local sink: true when no worker tasks started
     * (single-frame or owner-alone execution) or when local delivery completed cleanly without a {@code driverError}.
     */
    public boolean isDeliveryQuiescent() {
        return taskCount == 0 || (!driverError.hasError() && delivery != null && delivery.isEnded());
    }

    /**
     * The drivers the plan prepared, which bound the drivers an execution runs and the lanes of a local sink.
     */
    public int getDriverCount() {
        return drivers.size();
    }

    /**
     * The drivers that work for the rows of the open execution now, those of what the rows wait for included. One that
     * waits for others of its segment does not.
     */
    public int getBusyDriverCount() {
        if (!isStarted) {
            return rows.getBusyDriverCount();
        }
        int count = phaseAhead.isWaiting() ? rows.getInput().getBusyDriverCount() : 0;
        for (int i = 0; i < taskCount; i++) {
            if (getTask(i).isBusy()) {
                count++;
            }
        }
        return count;
    }

    /**
     * Called in a driver that waits for the others of the segment, to the end of the input or of a round.
     */
    void onDriverIdle() {
        if (hasConsumerOtherWork) {
            signal();
        }
    }

    /**
     * Whether nothing else of the execution waits for the rows, see {@link SegmentPreparation#isSelfContained()}.
     */
    public boolean isSelfContained() {
        return rows.isSelfContained();
    }

    /**
     * The delivery of the open execution.
     */
    SegmentDelivery getDelivery() {
        return delivery;
    }

    MorselCoordinator coordinator() {
        return scheduler;
    }

    MorselScheduler scheduler() {
        return getOrCreateSharedScheduler();
    }

    /**
     * Delivers this execution's rows to {@code sink}, the local sink of the consumer's lanes, which the execution opened
     * with. Call it once the segment opened, before its first {@link #next()}.
     */
    public void deliverLocally(PipelineSink sink) {
        assert local != null && !isStarted;
        local.setSink(sink, PlanAnalysis.of(context));
        if (sink.readsNoColumns()) {
            setCountOnly();
        }
        final NativeRun.GroupPushTarget groupTarget = sink.asGroupPushTarget();
        if (groupTarget != null) {
            setTailGroupTarget(groupTarget);
        }
        if (isSingleFrame) {
            return;
        }
        if (sink.readsLongBatches()) {
            serveLongBatches();
        }
        if (sink.wantsLead()) {
            if (handedInput != null && activeDriverCount > 1) {
                sink.endLead();
            } else if (canPushScanPrefilter()) {
                isWaitingForSinkLead = true;
                scan.setSinkAdmitting(true);
            }
        }
    }

    private void setCountOnly() {
        isCountOnly = true;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            if (driver != null) {
                driver.getPipeline().setCountOnly();
            }
        }
    }

    private void setTailGroupTarget(NativeRun.GroupPushTarget target) {
        tailGroupTarget = target;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            if (driver != null) {
                driver.getPipeline().setTailGroupTarget(target, i);
            }
        }
    }

    /**
     * Opens the delivery of the execution, see {@link SegmentDelivery}: local sinks for drivers that keep the
     * consumer's state; otherwise a ready gather of the one driver's batches, an ordered gather that restores serial
     * order for a consumer that reads it, or a ready gather that hands batches over in arrival order.
     */
    private void openDelivery() {
        final MemoryTracker tracker = context.getMemoryTracker();
        final boolean isLone = isTaskStateDeferred && handedInput == null;
        scheduler = isLone ? loneScheduler : getOrCreateSharedScheduler();
        if (usesLocalDelivery()) {
            local.setScheduler(scheduler);
            local.open(tracker, activeDriverCount);
            delivery = local;
            isDeliveryOpen = true;
        } else if (activeDriverCount == 1) {
            // one producer queues its batches in order, so a consumer that reads serial order needs no gather
            if (single == null) {
                single = new ReadyGather(scheduler, plannedDelivery.mode() == BatchDelivery.Mode.UNORDERED, 1);
            } else {
                single.setScheduler(scheduler);
            }
            delivery = single;
            if (isTaskStateDeferred) {
                single.openAlone(tracker);
            } else {
                single.open(tracker, 1, context.getCairoEngine().getBatchTestHooks().getGatherWaitObserver());
                isDeliveryOpen = true;
            }
        } else if (plannedDelivery.mode() == BatchDelivery.Mode.UNORDERED) {
            if (readyGather == null) {
                readyGather = new ReadyGather(scheduler, true, drivers.size());
            } else {
                readyGather.setScheduler(scheduler);
            }
            readyGather.open(tracker, activeDriverCount, context.getCairoEngine().getBatchTestHooks().getGatherWaitObserver());
            delivery = readyGather;
            isDeliveryOpen = true;
        } else {
            if (gather == null || gather.driverCount() != activeDriverCount) {
                gather = new OrderedGather(scheduler, rows.getInput().isScanned(), activeDriverCount, Math.max(0, rows.ownedRowBytes()));
            } else {
                gather.setScheduler(scheduler);
            }
            gather.reset(tracker, context.getCairoEngine().getBatchTestHooks().getGatherWaitObserver(), PlanAnalysis.metricsOf(context));
            delivery = gather;
            isDeliveryOpen = true;
        }
        final int writers = mode == Mode.DIRECT ? 1 : delivery.getBatchWriterCount();
        if (writers > 0 && tracker != null && tracker.hasLimit()) {
            tracker.getBudget().register(batchWriters.withWriters(writers));
        }
        scheduler.reset(delivery, rows, PlanAnalysis.metricsOf(context));
    }

    private Throwable releaseDelivery(Throwable failure) {
        final QueryBudget budget = batchWriters.getBudget();
        if (budget != null) {
            budget.unregister(batchWriters);
        }
        if (!isDeliveryOpen) {
            if (delivery == single) {
                single.clearTracker();
            }
            return failure;
        }
        isDeliveryOpen = false;
        return delivery.release(failure);
    }

    @Override
    public int getFrameColumnIndex(int columnIndex) {
        return drivers.getQuick(0).getPipeline().getFrameColumnIndex(columnIndex);
    }

    @Override
    public @Nullable TableScan frameScan() {
        return isFrameColumnSelection ? scan.getFrameScan() : null;
    }

    @Override
    public boolean tryReadParquetColumnStats(
            ParquetStatsRequest request,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        if (!isFrameProjection || !canReadAhead) {
            return false;
        }
        for (int i = 0, n = request.getColumnCount(); i < n; i++) {
            final int mapped = getFrameColumnIndex(request.getMappedColumn(i));
            if (mapped < 0) {
                return false;
            }
            request.setMappedColumn(i, mapped);
        }
        return scan.tryReadParquetColumnStats(request, circuitBreaker, tracker);
    }

    @Override
    public boolean tryReadTimestampEndpoints(
            long[] out,
            TableScan.ParquetSliceScratch sliceScratch,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        return isFrameColumnSelection && scan.tryReadTimestampEndpoints(out, sliceScratch, circuitBreaker, tracker);
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        return isFrameProjection ? scan.getFrameScan() : null;
    }

    @TestOnly
    boolean hasOpenLiveViewFrames() {
        return scan != null && scan.getFrameScan() instanceof TableScan frames && frames.getPageFrameCursor() instanceof LiveViewPageFrameCursor;
    }

    /**
     * Whether the rows of the segment carry their frame row ids, see {@link TableScan.RowIds#FRAME}, while its scan is
     * open.
     */
    /**
     * Whether a driver met a {@link #isDefect defect} in the last execution.
     */
    boolean hasDefect() {
        return defect.hasError();
    }

    public boolean hasFrameRowIds() {
        return rows.getTraits().isStream() && scan != null && scan.getFrameScan() instanceof TableScan frames && frames.rowIds() == TableScan.RowIds.FRAME;
    }

    /**
     * Whether the rows of the segment carry table row ids, see {@link TableScan.RowIds#TABLE}, whose partition and row
     * parts both ascend from oldest to newest.
     */
    public boolean hasTableRowIds() {
        return rows.getTraits().isStream() && scan != null && scan.isExplicitIo();
    }

    /**
     * See {@link TableScan#latestKeyCount()}.
     */
    public long latestKeyCount() {
        final TableScan frames = scan != null ? scan.getFrameScan() : null;
        return frames != null ? frames.latestKeyCount() : -1;
    }

    /**
     * See {@link IndexScan#trackListedKeys}.
     */
    public @Nullable IntList trackListedKeys() {
        final TableScan frames = scan != null ? scan.getFrameScan() : null;
        return frames != null ? frames.trackListedKeys() : null;
    }

    /**
     * See {@link MorselScan#fallingRowIdBits()}.
     */
    public long fallingRowIdBits() {
        return scan != null ? scan.fallingRowIdBits() : 0L;
    }

    /**
     * Whether the scan of the segment reads the rows of the table through its index in this execution.
     */
    public boolean isUsingIndex() {
        return scan != null && scan.isUsingIndex();
    }

    /**
     * Maps output column {@code outputColumn} to the underlying {@link TableScan} column index when the segment reads
     * a non-indexed {@link TableScan} through stream stages that can evaluate ahead (no row errors or side effects) and
     * preserve the column's exact bit value and order, or returns -1 otherwise.
     */
    public int mapTopKPruneScanColumn(int outputColumn) {
        if (!(scan instanceof AbstractTableScan) || scan.isIndexed() || !canReadAhead || !rows.getTraits().isStream()
                || rows.hasSecondInput() || hasPhases || handedInput != null) {
            return -1;
        }
        return drivers.getQuick(0).getPipeline().mapIdentityOrderScanColumn(outputColumn);
    }

    public int getTopKPruneScanColumnType(int scanColumn) {
        return ((AbstractTableScan) scan).getColumnType(scanColumn);
    }

    public void setTopKPruner(long orderBy, int scanColumn, int scanColumnType) {
        if (scan instanceof AbstractTableScan tableScan) {
            tableScan.setTopKPruner(orderBy, scanColumn, scanColumnType);
        }
    }

    public void clearTopKPruner() {
        if (scan instanceof AbstractTableScan tableScan) {
            tableScan.clearTopKPruner();
        }
    }

    /**
     * Keeps the rows of the segment's input as {@link #retainScanRows} does for every output column, with output columns
     * {@code earlyColumns} read first and published column indices {@code toldColumns} whose values the consumer decodes
     * from its sort entries rather than storing or locating.
     */
    public @Nullable RetainedRows retainRows(IntHashSet earlyColumns, RowRetention.Publishing publishing, @Nullable IntHashSet toldColumns) {
        return scan == null || !scan.isIndexed() ? retainRows(null, earlyColumns, publishing, toldColumns, true) : null;
    }

    /**
     * Keeps the rows of the segment's scan, which no index selects, for a consumer of the segment's output that names
     * them by locator and publishes the output columns {@code columns} of them later, null for every output column, see
     * {@link RowRetention#retainRows}. The scan reads first the columns the drivers read to choose their rows and the
     * output columns {@code earlyColumns}, or every column when that is null. Null where the scan retains no rows, see
     * {@link MorselScan#rowRetention()}, or the drivers do not deliver its rows with those columns unchanged, see
     * {@link StageChain#mapScanColumns}.
     */
    public @Nullable RetainedRows retainScanRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, RowRetention.Publishing publishing) {
        return scan != null && !scan.isIndexed() ? retainRows(columns, earlyColumns, publishing) : null;
    }

    /**
     * Keeps the rows of the segment's scan as {@link #retainScanRows} does for every output column, with output columns
     * {@code earlyColumns} read first, for a consumer that publishes each row once, over the rows an index read selects
     * too: the scan row ids of the rows name rows of the frames the scan records for a retainer of its rows, whose values
     * the rows carry. Null as well where an index read delivers the rows key by key, as their ids do not tell the order of
     * these.
     */
    public @Nullable RetainedRows retainSelectedRows(@Nullable IntHashSet earlyColumns) {
        final TableScan frames = scan != null ? scan.getFrameScan() : null;
        return frames == null || !frames.isKeyByKey() ? retainRows(null, earlyColumns, RowRetention.Publishing.ANY_ORDER) : null;
    }

    /**
     * The memory the drivers of this execution hold at most as they read the rows of the scan into windows of their
     * own, while no consumer keeps a batch past a driver's step, as the lanes of a local hash build, which copy the rows
     * they keep; 0 for a segment whose drivers read mapped pages or the batches of another input, and -1 when a driver
     * cannot bound it, see {@link MorselReader#readWindowBytes}.
     */
    public long readWindowBytes() {
        if (openDriverCount == 0) {
            return 0;
        }
        // the drivers that open as they start read as the first one does
        final long driverBytes = drivers.getQuick(0).readWindowBytes(delivery.decodeWindowBytes());
        return driverBytes < 0 ? -1 : driverBytes * activeDriverCount;
    }

    @Override
    public boolean retainsNativePages() {
        return rows.retainsNativePages();
    }

    boolean isStopped() {
        return isStopped;
    }

    private void initStartTime(SqlExecutionContext executionContext) {
        startTime = executionContext.getCircuitBreaker().isTimerSet() ? clock.getTicks() : Long.MAX_VALUE;
    }

    long getStartTime() {
        return startTime;
    }

    boolean isDeliveryPaused() {
        return isDeliveryPaused;
    }

    void setDeliveryPaused(boolean paused, boolean renewTimeout) {
        if (isStopped || isDeliveryPaused == paused) {
            return;
        }
        if (!paused && renewTimeout && startTime != Long.MAX_VALUE) {
            startTime = clock.getTicks();
        }
        isDeliveryPaused = paused;
        if (!paused) {
            for (int i = 0; i < taskCount; i++) {
                drivers.getQuick(i).dispatchIfReady();
            }
        }
    }

    /**
     * Records the failure of morsel {@code ordinal} of execution {@code generation}. A consumer that reads the rows in
     * order raises it once it reaches that morsel, after the rows before it, so a row behind the last one a LIMIT reads
     * fails no execution. Any other delivery ends the execution at once with the first failure to arrive, unless the
     * consumer needs no more of the morsel, see {@link SegmentDelivery#isArrivalFailure} and {@link #failDriver}, and so
     * does a {@link #isDefect defect} in any delivery. Returns whether the failure ends the driver at once: otherwise it
     * finds no morsel left and ends as the others do.
     */
    boolean failMorsel(int ordinal, long generation, Throwable failure) {
        delivery.fail(ordinal, failure);
        final boolean isNeeded = scheduler.fail(ordinal, failure);
        if (isDefect(failure)) {
            failDriver(generation, failure);
            return true;
        }
        if (delivery.isArrivalFailure() && scheduler.getFailedMorsel() >= 0) {
            // the failure of another morsel ends the execution when this one is not needed
            if (isNeeded) {
                failDriver(generation, failure);
            }
            return true;
        }
        // those that wait in a later morsel leave it
        wakeWaitingDrivers();
        signal();
        return false;
    }

    /**
     * Records a failure of a driver of execution {@code generation} for the consumer. A failure that arrives after
     * that execution has stopped, from a launch refused or a run ended late, ends no execution: the stop already has.
     */
    void failDriver(long generation, Throwable failure) {
        synchronized (driverError) {
            if (generation == stopGeneration) {
                if (isDefect(failure)) {
                    defect.setError(failure);
                }
                if (!isStopped) {
                    driverError.setError(failure);
                }
            }
        }
        signal();
    }

    long getGeneration() {
        return stopGeneration;
    }

    @Override
    Task getTask(int index) {
        return drivers.getQuick(index).getTask();
    }

    /**
     * The drivers of the open execution that started with a task.
     */
    @Override
    int getTaskCount() {
        return taskCount;
    }

    /**
     * Whether a waker may launch a driver and a runner run it: not once the drivers stopped or while the delivery is
     * paused.
     */
    @Override
    boolean isLaunching() {
        return !isStopped && !isDeliveryPaused;
    }

    @Override
    void onBeforeOwnerYield() {
        launchDeferredDriver0();
    }

    /**
     * Whether the execution allows its consumer to prepare a phase of the rows before the drivers completed the one before:
     * it reads every row whatever the first ones hold, EXPLAIN ANALYZE does not measure one step after the other, and no
     * memory limit can fail it for what two phases hold at once.
     */
    private boolean canPrepareAhead() {
        return hasPhases && activeDriverCount > 1 && enoughRows == Long.MAX_VALUE && !canEndInput() && PlanAnalysis.of(context) == null
                && !hasMemoryLimit();
    }

    /**
     * Whether several drivers of another segment pushed rows into the local sink, which as many here complete.
     */
    private boolean hasHandedRows() {
        return handedInput != null && handedInput.getProducer().activeDriverCount > 1 && local != null && local.hasSink();
    }

    private boolean hasMemoryLimit() {
        final MemoryTracker tracker = context.getMemoryTracker();
        return tracker != null && tracker.hasLimit();
    }

    /**
     * Whether no driver runs and one waits for an event, or the preparation of the next phase does, whose wake signals the
     * consumer's progress, so the consumer may park rather than spin, see {@link #awaitProgress}.
     */
    private boolean isEventBound() {
        boolean isWaiting = phaseAhead.isWaiting();
        for (int i = 0; i < openDriverCount; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            if (driver.isRunning()) {
                return false;
            }
            isWaiting |= driver.isWaiting();
        }
        return isWaiting;
    }

    private void launchDeferredDriver0() {
        if (isDriver0LaunchDeferred) {
            isDriver0LaunchDeferred = false;
            drivers.getQuick(0).dispatchIfReady();
        }
    }

    /**
     * Begins an execution, or the delivery after a count: failures of the drivers of the previous one can no longer be
     * recorded.
     */
    private void reopenStop() {
        synchronized (driverError) {
            driverError.clear();
            isStopped = false;
            stopGeneration = stopSignal.reopen();
        }
    }

    private boolean hasAlwaysEmptyInputStage() {
        return scan != null && handedInput == null && openDriverCount > 0
                && drivers.getQuick(0).getPipeline().hasAlwaysEmptyInputStage();
    }

    /**
     * Prepares the phase of the rows that the drivers read next, and opens it with those after it that need no
     * preparation; false when no phase is left. It may return with saved state after registering a task wait, and the
     * next call goes on.
     */
    private boolean openPhases() {
        if (hasAlwaysEmptyInputStage()) {
            return false;
        }
        final int phaseCount = rows.getPhaseCount();
        int phase = scheduler.getPhase();
        while (phase < phaseCount) {
            final int reached = rows.prepare(phase, host);
            if (reached == phase) {
                break;
            }
            scheduler.skipTo(reached);
            phase = reached;
        }
        if (handoffState != HANDOFF_NONE) {
            synchronized (handoffLock) {
                if (handoffState == HANDOFF_LAUNCHED) {
                    return phase < phaseCount;
                }
                disarmDirectHandoffLocked();
            }
        }
        int end = Math.min(phase + 1, phaseCount);
        while (end < phaseCount && !rows.needsPreparation(end)) {
            end++;
        }
        if (scheduler == loneScheduler) {
            scheduler.openPhases(end, null);
        } else {
            scheduler.openPhases(end, wakeups);
            wakeDrivers();
        }
        return phase < phaseCount;
    }

    private @Nullable RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, RowRetention.Publishing publishing) {
        return retainRows(columns, earlyColumns, publishing, null, false);
    }

    private @Nullable RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, RowRetention.Publishing publishing,
                                              @Nullable IntHashSet toldColumns, boolean allowsComputed) {
        final RowRetention retention = rows.getInput().rowRetention();
        if (retention == null) {
            return null;
        }
        final IntList mapping = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            mapping.add(i);
        }
        final IntHashSet early = new IntHashSet();
        final IntHashSet decidedEarly = earlyColumns != null ? new IntHashSet() : null;
        if (!drivers.getQuick(0).getPipeline().mapScanColumns(mapping, early, decidedEarly)) {
            return null;
        }
        final IntList scanColumns;
        if (columns != null) {
            scanColumns = new IntList(columns.size());
            for (int i = 0, n = columns.size(); i < n; i++) {
                scanColumns.add(mapping.getQuick(columns.getQuick(i)));
            }
        } else {
            scanColumns = mapping;
        }
        if (scanColumns.contains(BatchTraits.COMPUTED)) {
            if (!allowsComputed || !retention.supportsComputedColumns()) {
                return null;
            }
            boolean hasLateScanColumn = false;
            for (int i = 0, n = scanColumns.size(); i < n; i++) {
                if (scanColumns.getQuick(i) >= 0
                        && (toldColumns == null || !toldColumns.contains(i))
                        && (earlyColumns == null || !earlyColumns.contains(i))) {
                    hasLateScanColumn = true;
                    break;
                }
            }
            if (!hasLateScanColumn) {
                return null;
            }
        }
        if (earlyColumns == null) {
            return retention.retainRows(scanColumns, null, publishing, toldColumns);
        }
        for (int i = 0, n = earlyColumns.size(); i < n; i++) {
            final int column = mapping.getQuick(earlyColumns.get(i));
            if (column >= 0) {
                early.add(column);
                decidedEarly.add(column);
            }
        }
        final @Nullable IntHashSet effectiveDecidedEarly = decidedEarly.size() < early.size() ? decidedEarly : null;
        return retention.retainRows(scanColumns, early, effectiveDecidedEarly, publishing, toldColumns);
    }

    /**
     * Starts the drivers, once the first phase of the rows is open. A driver that the consumer runs itself has nothing to
     * start, see {@link #nextAlone()}: the only one, or the first one where the others did not open with the segment and the
     * consumer reads a batch of rows at most, as a LIMIT does, or the drivers find the latest rows of keys, which are most
     * often among the newest rows of the table, or the input has few rows, see {@link #isLeadOver()}.
     */
    private void startDrivers(boolean isOwnerDrivingFirst) {
        if (activeDriverCount > 1) {
            seedFirstObservationsOnce();
        }
        if (scan instanceof TableScan tableScan && hasBriefSinkOrLatestDemand()) {
            tableScan.setBriefDemand(true);
        }
        final Mode target;
        if (activeDriverCount == 1) {
            // while the runtime shuts down it refuses the task, which ends the query as QueryTaskGroup says
            if (isOwnerOnly() && canRunWithoutTask() && scheduler.getFailedMorsel() < 0) {
                target = mode == Mode.DIRECT ? Mode.DIRECT : Mode.ALONE;
            } else {
                target = Mode.PARALLEL;
            }
        } else {
            final long rowCount = Math.min(enoughRows, rowLimit);
            final boolean hasFewRows = !usesLocalDelivery() && BatchRuntime.isSmall(rowCount);
            // Honor BatchTestHooks#setSmallDataShared(true), which asks tests to run every driver immediately.
            final boolean isSmallDataShared = context.getCairoEngine().getBatchTestHooks().isSmallDataShared();
            if (hasFewRows && gather != null && delivery == gather) {
                isSmallLimitRamp = !isSmallDataShared && handedInput == null && activeDriverCount > 1;
                morselRowLimit = isSmallLimitRamp ? Math.min(baseMorselRowLimit, SMALL_LIMIT_MORSEL_ROWS) : baseMorselRowLimit;
                final int initialWindow = isSmallLimitRamp ? Math.min(SMALL_LIMIT_INITIAL_DRIVERS, activeDriverCount) : activeDriverCount;
                gather.setClaimWindow(initialWindow);
                scheduler.refreshClaimWindow();
            } else {
                morselRowLimit = baseMorselRowLimit;
                isSmallLimitRamp = false;
            }
            final boolean canEndEarly = hasFewRows || hasBriefSinkOrLatestDemand();
            final boolean wantsSinkLead = !isSmallDataShared && usesLocalDelivery() && local.wantsLead() && handedInput == null;
            final long workBound = rows.workBound();
            final boolean isGroupCardLead = !isSmallDataShared
                    && !wantsSinkLead
                    && usesLocalDelivery()
                    && tailGroupTarget != null
                    && tailGroupTarget.isGroupKeyed()
                    && handedInput == null
                    && openDriverCount < activeDriverCount
                    && canRunWithoutTask()
                    && !rows.hasCostlyRows()
                    && !rows.hasSecondInput()
                    && scan instanceof TableScan tableScan
                    && !tableScan.hasNonInlinePartitions()
                    && workBound > LEAD_ROWS
                    && workBound <= GROUP_CARD_SOLO_MAX_ROWS;
            final boolean isLeading = scheduler.getFailedMorsel() < 0
                    && ((wantsSinkLead && canRunWithoutTask())
                    || isGroupCardLead
                    || (openDriverCount < activeDriverCount && !rows.hasCostlyRows() && (canEndEarly || isInputBrief())));
            leadNanos = 0;
            leadReadWaits = 0;
            leadRows = canEndEarly ? -1 : workBound;
            leadWaits = 0;
            groupCardLeadState = GROUP_CARD_LEAD_NONE;
            if (isLeading) {
                target = Mode.LEADING;
                rows.setLeading(true);
                if (isGroupCardLead) {
                    groupCardLeadState = GROUP_CARD_LEAD_PROBING;
                    morselRowLimit = Math.min(baseMorselRowLimit, GROUP_CARD_LEAD_MORSEL_ROWS);
                } else if (hasFewRows && rows.getTraits().isProjection()) {
                    // the driver reads no more rows than the consumer
                    drivers.getQuick(0).limitBatchRows((int) Math.max(1, rowCount));
                }
            } else {
                target = Mode.PARALLEL;
            }
        }
        final Mode previousMode = mode;
        final boolean wasTaskStateDeferred = isTaskStateDeferred;
        if (target == Mode.PARALLEL && wasTaskStateDeferred) {
            isTaskStateDeferred = false;
        }
        transitionMode(target);
        if (mode == Mode.PARALLEL && wasTaskStateDeferred) {
            // Execution moved to task mode between openDrivers() and startDrivers() (e.g. runtime entered
            // quiescing or caller entered an async TaskWait.Sink); materialize deferred task state.
            final MemoryTracker tracker = context.getMemoryTracker();
            bind(context);
            reopenStop();
            initStartTime(context);
            drivers.getQuick(0).initCircuitBreaker(context);
            if (previousMode == Mode.DIRECT) {
                if (!isPoolOpen) {
                    openPool(context);
                }
                drivers.getQuick(0).openTaskOutputs(context, tracker);
            }
            if (symbolColumns.size() > 0 && !hasConsumerSymbolTables) {
                openConsumerSymbolTables(null);
            }
            if (!isDeliveryOpen) {
                single.open(tracker, 1, context.getCairoEngine().getBatchTestHooks().getGatherWaitObserver());
                isDeliveryOpen = true;
            }
            promoteSchedulerToShared();
            drivers.getQuick(0).updateWindowByteLimit(delivery.decodeWindowBytes());
            if (tracker != null && tracker.hasLimit()) {
                final QueryBudget existing = batchWriters.getBudget();
                if (existing != null) {
                    existing.unregister(batchWriters);
                }
                final int writers = delivery.getBatchWriterCount();
                if (writers > 0) {
                    tracker.getBudget().register(batchWriters.withWriters(writers));
                }
            }
        } else if (mode == Mode.DIRECT) {
            // the only batch of a single frame is there until the execution ends
            drivers.getQuick(0).openOwnedOutputs(context, isOutputRetained && !isSingleFrame);
        } else if (mode != Mode.PARALLEL && handedInput == null && scheduler != loneScheduler) {
            // Pre-start owner execution (ALONE after Host#useOwner, or LEADING) uses the lock-free
            // coordinator until tasks actually launch in endLead(). HandedOutInput shares the coordinator
            // with concurrent hand-out readers and stays on the synchronized MorselScheduler.
            useLoneSchedulerFromShared();
        }
        if (mode != Mode.PARALLEL && openDriverCount > 0) {
            drivers.getQuick(0).markAloneIdle();
        }
        final QueryBudget budget = batchWriters.getBudget();
        if (budget != null) {
            budget.startWriting(batchWriters);
        }
        final PlanAnalysis metrics = PlanAnalysis.metricsOf(context);
        if (metrics != null && openDriverCount > 0) {
            metrics.maxMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS, openDriverCount);
        }
        if (mode == Mode.PARALLEL) {
            startTasks(isOwnerDrivingFirst);
        }
    }

    /**
     * Gives each driver of the execution a task, and starts them. When {@code isOwnerDrivingFirst} is true,
     * marks driver 0 ready without launching a worker fiber so the owner thread drives it directly on entry
     * and launches it only when the owner leaves driver 0.
     */
    private void startTasks(boolean isOwnerDrivingFirst) {
        openOtherDrivers();
        if (isPoolOpen) {
            pool.setWriterCount(activeDriverCount);
        }
        bindStep();
        // each driver has its task before any of them runs, as a run looks at the tasks of all of them
        for (int i = 0; i < activeDriverCount; i++) {
            drivers.getQuick(i).renewTask();
        }
        taskCount = activeDriverCount;
        final boolean isSmallDataShared = context.getCairoEngine().getBatchTestHooks().isSmallDataShared();
        final boolean hasActiveSinkLead = usesLocalDelivery()
                && local.wantsLead()
                && !local.isLeadComplete()
                && handedInput == null
                && activeDriverCount > 1;
        if (isSmallDataShared && hasActiveSinkLead) {
            // Tests asking for all drivers immediately bypass single-driver Phase-1 lead; end admission
            // before launching parallel tasks so concurrent workers never enter STATE_ADMITTING.
            local.endLead();
            onSinkLeadDecided();
        }
        final boolean isDeferringPeers = !isSmallDataShared && hasActiveSinkLead;
        final boolean isDeferringDriver0 = isOwnerDrivingFirst
                && activeDriverCount > 1
                && hasWorkers()
                && isLaunching()
                && !isDispatcherQuiescing();
        isDriver0LaunchDeferred = isDeferringDriver0;
        isPeerLaunchDeferred = isDeferringPeers;
        final int initialDrivers = isSmallLimitRamp && !isDeferringPeers
                ? Math.min(activeDriverCount, SMALL_LIMIT_INITIAL_DRIVERS)
                : activeDriverCount;
        launchedDriverCount = isDeferringPeers ? 1 : initialDrivers;
        final int consumed = delivery.consumed();
        rampAtOrdinal = isSmallLimitRamp && !isDeferringPeers && consumed <= Integer.MAX_VALUE - initialDrivers
                ? consumed + initialDrivers
                : Integer.MAX_VALUE;
        if (isDeferringPeers) {
            if (isDeferringDriver0) {
                drivers.getQuick(0).makeReadyWithoutLaunch();
            } else {
                drivers.getQuick(0).wakeIfParked();
            }
            return;
        }
        final int firstLaunched;
        if (isDeferringDriver0) {
            drivers.getQuick(0).makeReadyWithoutLaunch();
            firstLaunched = 1;
        } else {
            firstLaunched = 0;
        }
        launchChainedTasks(firstLaunched, initialDrivers);
    }

    /**
     * Doubles parallel concurrency and {@link OrderedGather} lookahead for an ordered small-LIMIT execution
     * once earlier morsels have been consumed or retired empty without satisfying the consumer's limit.
     * Safe to invoke from either the consumer thread or a worker thread finishing an empty head morsel;
     * callers wake eligible scheduler waiters right after this call returns.
     */
    void maybeRampUpSmallLimitDrivers(int consumed) {
        if (!isSmallLimitRamp || consumed < rampAtOrdinal || isStopped) {
            return;
        }
        final int prev;
        final int next;
        synchronized (rampLock) {
            if (!isSmallLimitRamp || consumed < rampAtOrdinal || isStopped
                    || gather == null || delivery != gather || taskCount == 0 || scheduler.isInputEnded(-1)) {
                return;
            }
            prev = launchedDriverCount;
            if (prev <= 0) {
                return;
            }
            final long growStep = (long) GROW_AFTER * activeDriverCount;
            final int nextGrow = consumed <= Integer.MAX_VALUE - growStep ? (int) (consumed + growStep) : Integer.MAX_VALUE;
            int target = prev;
            int threshold = rampAtOrdinal;
            while (target < activeDriverCount && consumed >= threshold) {
                target = Math.min(activeDriverCount, target << 1);
                threshold = target < activeDriverCount
                        ? (threshold <= Integer.MAX_VALUE - target ? threshold + target : Integer.MAX_VALUE)
                        : nextGrow;
            }
            if (prev == activeDriverCount) {
                // every driver runs and the limit is not filled: the morsels grow with the rows the drivers have read
                gather.setClaimWindow(Integer.MAX_VALUE);
                scheduler.refreshClaimWindow();
                morselRowLimit = (int) Math.min(baseMorselRowLimit, (long) morselRowLimit << 1);
                rampAtOrdinal = morselRowLimit < baseMorselRowLimit ? nextGrow : Integer.MAX_VALUE;
                return;
            }
            if (target <= prev) {
                return;
            }
            next = target;
            gather.setClaimWindow(next);
            scheduler.refreshClaimWindow();
            launchedDriverCount = next;
            rampAtOrdinal = threshold;
        }
        if (!isStopped) {
            launchChainedTasks(prev, next);
        }
    }

    /**
     * Launches drivers {@code [firstLaunched, endDriver)} using a 2-way binary tree of chained wake-ups
     * when running with active workers and more than 2 drivers to launch, cutting owner launch overhead from
     * O(drivers) to O(1) with O(log drivers) total wake depth.
     */
    private void launchChainedTasks(int firstLaunched, int endDriver) {
        final int launchCount = endDriver - firstLaunched;
        if (launchCount <= 0) {
            return;
        }
        if (launchCount > CHAINED_WAKE_THRESHOLD && hasWorkers() && isLaunching() && !isDispatcherQuiescing()) {
            // 2-root binary tree over r in [0, launchCount): roots are r=0 and r=1,
            // and node r wakes children 2*r+2 and 2*r+3, covering every node >= 2 exactly once.
            for (int r = 0; r < launchCount; r++) {
                final int c1 = 2 * r + 2;
                if (c1 >= launchCount) {
                    break;
                }
                final int c2 = c1 + 1 < launchCount ? firstLaunched + c1 + 1 : -1;
                drivers.getQuick(firstLaunched + r).setLaunchChildren(firstLaunched + c1, c2);
            }
            drivers.getQuick(firstLaunched).wakeIfParked();
            drivers.getQuick(firstLaunched + 1).wakeIfParked();
            return;
        }
        for (int i = firstLaunched; i < endDriver; i++) {
            drivers.getQuick(i).wakeIfParked();
        }
    }

    void wakeLaunchChildren(int child1, int child2) {
        if (!isStopped) {
            drivers.getQuick(child1).wakeIfParked();
            if (child2 >= 0 && !isStopped) {
                drivers.getQuick(child2).wakeIfParked();
            }
        }
    }

    private boolean isHandoffSourceEligible() {
        return usesLocalDelivery()
                && activeDriverCount > 1
                && hasWorkers()
                && !isStopped
                && !isTaskStateDeferred
                && !isStarted;
    }

    /**
     * Pre-stages this segment's drivers and arms a direct last-driver completion handoff on the single upstream
     * blocking segment when safe, eliminating the owner-fiber wakeup bounce between chained parallel pipelines.
     */
    private void tryArmDirectHandoff() {
        if (handoffState != HANDOFF_NONE
                || activeDriverCount <= 1
                || !hasWorkers()
                || hasPhases
                || isOwnerOnly()
                || isDispatcherQuiescing()
                || isTaskStateDeferred
                || handedInput != null
                || hasConsumerOtherWork
                || rows.hasRuntimeFilters()
                || PlanAnalysis.of(context) != null
                || !rows.getSpec().getScheduler().isSingle()
                || rows.getInput().reportedSize() == 0
                || hasAlwaysEmptyInputStage()) {
            return;
        }
        final long rowCount = Math.min(enoughRows, rowLimit);
        final boolean hasFewRows = !usesLocalDelivery() && BatchRuntime.isSmall(rowCount);
        final boolean canEndEarly = hasFewRows || latestKeyCount() >= 0 || usesLocalDelivery() && (local.canEndInput() || local.wantsLead());
        if (canEndEarly || isInputBrief()) {
            return;
        }
        final SegmentPreparation prep = rows.getSpec().getScheduler().getSinglePreparation();
        if (prep == null) {
            return;
        }
        final DriverSegment upstream = prep.getHandoffSegment();
        if (upstream == null || !upstream.isHandoffSourceEligible()) {
            return;
        }
        seedFirstObservationsOnce();
        openOtherDrivers();
        if (isPoolOpen) {
            pool.setWriterCount(activeDriverCount);
        }
        bindStep();
        for (int i = 0; i < activeDriverCount; i++) {
            drivers.getQuick(i).renewTask();
        }
        synchronized (handoffLock) {
            if (isStopped) {
                return;
            }
            handoffUpstream = upstream;
            handoffPrep = prep;
            handoffState = HANDOFF_ARMED;
        }
        upstream.local.setCompletionHandoff(handoffCallback);
    }

    private void disarmDirectHandoffLocked() {
        final DriverSegment upstream = handoffUpstream;
        handoffUpstream = null;
        handoffPrep = null;
        if (handoffState == HANDOFF_ARMED) {
            handoffState = HANDOFF_NONE;
        }
        if (upstream != null && upstream.local != null) {
            upstream.local.clearCompletionHandoff();
        }
    }

    private void onUpstreamHandoffComplete() {
        synchronized (handoffLock) {
            if (handoffState != HANDOFF_ARMED || isStopped) {
                if (handoffState == HANDOFF_ARMED) {
                    handoffState = HANDOFF_NONE;
                }
                return;
            }
            final DriverSegment upstream = handoffUpstream;
            final SegmentPreparation prep = handoffPrep;
            if (upstream == null || prep == null || upstream.isStopped() || upstream.driverError.hasError()) {
                handoffState = HANDOFF_NONE;
                return;
            }
            final boolean isReady;
            try {
                isReady = prep.finishForDirectHandoff();
            } catch (Throwable th) {
                handoffState = HANDOFF_NONE;
                failDriver(stopGeneration, th);
                return;
            }
            if (!isReady) {
                handoffState = HANDOFF_NONE;
                return;
            }
            scheduler.openPhases(1, null);
            final QueryBudget budget = batchWriters.getBudget();
            if (budget != null) {
                budget.startWriting(batchWriters);
            }
            taskCount = activeDriverCount;
            launchedDriverCount = activeDriverCount;
            handoffState = HANDOFF_LAUNCHED;
            handoffLaunchCount++;
            launchChainedTasks(0, activeDriverCount);
        }
    }

    private void seedFirstObservationsOnce() {
        if (!hasSeededFirstObservations) {
            hasSeededFirstObservations = true;
            rows.seedFirstObservations();
        }
    }

    private boolean hasBriefSinkOrLatestDemand() {
        return latestKeyCount() >= 0 || usesLocalDelivery() && local.canEndInput();
    }

    @Override
    public void demand(long rows, long enoughRows) {
        if (enoughRows != this.enoughRows) {
            this.enoughRows = enoughRows;
            if (scan instanceof TableScan tableScan) {
                tableScan.setBriefDemand(enoughRows <= TableScan.MORSEL_ROW_LIMIT || hasBriefSinkOrLatestDemand());
            }
        }
    }

    @Override
    public void serveLongBatches() {
        hasLongBatches = true;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            if (driver != null) {
                driver.getPipeline().serveLongBatches();
            }
        }
    }

    @Override
    public void startScanAhead() {
        if (!isStarted && !isStopped && activeDriverCount > 1 && isFrameProjection && canReadAhead
                && !rows.needsPreparation(0) && scan.supportsFilteredRewind()) {
            openPhases();
            isStarted = true;
            startDrivers(false);
        }
    }

    /**
     * Stops the drivers without waiting for a running one: its run observes the stop at its next checkpoint, and a
     * wait it holds on a stack ends through the stop signal it armed. Runs every step, as the next stop of the execution
     * runs none, and returns {@code failure} with what they raised.
     */
    private @Nullable Throwable stopDrivers(@Nullable Throwable failure) {
        if (isStopped) {
            return failure;
        }
        synchronized (handoffLock) {
            isStopped = true;
            final DriverSegment upstream = handoffUpstream;
            handoffUpstream = null;
            handoffPrep = null;
            handoffState = HANDOFF_CANCELLED;
            if (upstream != null && upstream.local != null) {
                upstream.local.clearCompletionHandoff();
            }
        }
        isDriver0LaunchDeferred = false;
        isPeerLaunchDeferred = false;
        if (taskCount > 0) {
            failure = stopIdleTasks(failure);
        } else if (handedInput == null && openDriverCount > 0) {
            // Only driver 0 runs nextAlone(); avoid iterating drivers 1..openDriverCount concurrently with openOtherDrivers().
            failure = drivers.getQuick(0).stopAlone(failure);
        }
        failure = phaseAhead.closeWait(failure);
        if (!isTaskStateDeferred) {
            try {
                stopSignal.cancel();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        scheduler.stop();
        if (isDeliveryOpen) {
            try {
                delivery.stop();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        try {
            rows.stop();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    private MorselScheduler getOrCreateSharedScheduler() {
        if (sharedScheduler == null) {
            sharedScheduler = new MorselScheduler();
        }
        return sharedScheduler;
    }

    private void promoteSchedulerToShared() {
        if (scheduler == loneScheduler) {
            final MorselScheduler shared = getOrCreateSharedScheduler();
            shared.adoptFrom(loneScheduler);
            scheduler = shared;
            delivery.setScheduler(shared);
        }
    }

    private void useLoneSchedulerFromShared() {
        assert scheduler instanceof MorselScheduler && taskCount == 0 && handedInput == null;
        loneScheduler.adoptFrom((MorselScheduler) scheduler);
        scheduler = loneScheduler;
        delivery.setScheduler(loneScheduler);
    }

    private void transitionMode(Mode next) {
        assert isValidModeTransition(mode, next) : "illegal DriverSegment mode transition: " + mode + " -> " + next;
        mode = next;
        assert !isTaskStateDeferred || mode == Mode.DIRECT || mode == Mode.ALONE
                : "deferred task state is only valid in DIRECT or ALONE mode [mode=" + mode + ']';
    }

    private static boolean isValidModeTransition(Mode from, Mode to) {
        if (from == to) {
            return true;
        }
        return switch (from) {
            case PARALLEL -> to == Mode.DIRECT || to == Mode.ALONE || to == Mode.LEADING;
            case DIRECT, ALONE, LEADING -> to == Mode.PARALLEL;
        };
    }

    /**
     * Execution mode of a {@link DriverSegment}:
     * <ul>
     *     <li>{@link #DIRECT}: single-driver owner execution writing directly through owned pipeline outputs without
     *     {@link BufferPool} or {@link BatchLease}.</li>
     *     <li>{@link #ALONE}: single-driver owner execution without worker tasks (local sinks or reduced single driver).</li>
     *     <li>{@link #LEADING}: multi-driver execution running driver 0 alone on the owner until lead ends.</li>
     *     <li>{@link #PARALLEL}: task-backed multi-driver (or task-backed single-driver) execution.</li>
     * </ul>
     */
    public enum Mode {
        DIRECT,
        ALONE,
        LEADING,
        PARALLEL
    }

    private void wakeDrivers() {
        try {
            for (int i = 0, n = wakeups.size(); i < n; i++) {
                wakeups.getQuick(i).wakeIfParked();
            }
        } finally {
            wakeups.clear();
        }
    }

    /**
     * Wakes the drivers that wait in a morsel, on any thread, so that they look at the end of the input again.
     */
    private void wakeWaitingDrivers() {
        for (int i = 0; i < taskCount; i++) {
            drivers.getQuick(i).wakeIfWaiting();
        }
    }

    /**
     * The segment as the preparations of its rows reach it before the drivers start, see {@link SegmentRows#prepare}.
     */
    private final class Host implements SegmentPreparation.Host {
        @Override
        public boolean canPrepareAhead() {
            return DriverSegment.this.canPrepareAhead();
        }

        @Override
        public int getActiveDriverCount() {
            return activeDriverCount;
        }

        @Override
        public long getDriverMaxTimestamp() {
            return rows.getInput().getMaxTimestamp();
        }

        @Override
        public @Nullable MorselScan getDriverScan() {
            return scan;
        }

        /**
         * The drivers read one morsel after another, so the consumer runs the only one itself.
         */
        @Override
        public void useOneDriver() {
            useOwner();
        }

        @Override
        public void useOwner() {
            assert !isStarted;
            if (hasPhases) {
                // Keep parallel drivers available for later phases (such as RIGHT/FULL join LateRows).
                return;
            }
            runOnOwner();
            Throwable failure = null;
            for (int i = 1; i < openDriverCount; i++) {
                failure = drivers.getQuick(i).release(failure);
            }
            openDriverCount = Math.min(openDriverCount, 1);
            if (activeDriverCount > 1) {
                activeDriverCount = 1;
                rows.setDriverCount(1);
                if (isPoolOpen) {
                    pool.setWriterCount(1);
                }
                failure = releaseDelivery(failure);
                morselRowLimit = baseMorselRowLimit;
                openDelivery();
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * The task-wait sink of a thread that has none and runs steps that wait with saved state: a step registers its
     * wait and leaves, and the thread waits for it in place before running the step again.
     */
    private static final class InPlaceSink implements TaskWait.Sink {
        private @Nullable TaskWait wait;

        @Override
        public void accept(TaskWait wait) {
            assert this.wait == null : "a step waits for one thing at a time";
            this.wait = wait;
        }

        void await(SqlExecutionContext context) {
            final TaskWait pending = wait;
            assert pending != null;
            wait = null;
            final int reason;
            try {
                reason = PlanAnalysis.awaitInPlace(pending, context);
            } finally {
                Misc.free(pending);
            }
            if (reason == FiberWaitCoordinator.REASON_CANCEL || reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                throw CairoException.queryCancelled();
            }
        }

        void closeWait() {
            final TaskWait pending = wait;
            if (pending != null) {
                wait = null;
                Misc.free(pending);
            }
        }

        boolean hasWait() {
            return wait != null;
        }
    }
}
