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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.lv.LiveViewPageFrameCursor;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * A group of drivers that run in parallel over the morsels of its input, a table scan or the lanes of a fan-out, see
 * {@link SegmentInput}, delivering through the delivery each execution chooses for their consumer, see
 * {@link SegmentDelivery}: an ordered gather, a ready gather, which also takes the batches of a single driver, or
 * local sinks whose owner merges them. It is the source of the segment that consumes it, whose thread runs drivers
 * itself when nothing is ready, so the query completes without any worker as well. Over a dispatcher whose runtime has
 * no workers it runs one driver and launches nothing.
 * A dispatcher that refuses a launch because it quiesces cancels the query, unless the consumer is a
 * fiber of the dispatcher's own runtime. A driver that finds the query interrupted records the interruption for the
 * consumer. A consumer with a task wait returns with saved state while its drivers run; a driver that is ready but
 * has no fiber wakes it, so it runs the driver itself. The start of an execution first runs the preparations of the
 * segment's {@link SegmentSpec}, in order, and a consumer that reads the rows of the scan in order reaches the scan
 * through {@link ScanAccess}.
 */
public final class DriverSegment extends QueryTaskGroup implements BatchSource, ScanAccess {
    // the rows of the first batches of a driver whose operators write values of a width they cannot tell
    static final int FIRST_BATCH_ROWS = 32;
    private static final long CHECK_INTERVAL_NANOS = 10_000_000L;
    private final boolean canReadTail;
    private final MillisecondClock clock;
    private final NanosecondClock nanoClock;
    private final int columnCount;
    private final ObjList<SymbolTable> consumerSymbolTables = new ObjList<>();
    private final AsyncQueryErrorState driverError = new AsyncQueryErrorState();
    private final ObjList<BatchDriver> drivers;
    // the delivery of an execution that runs one driver
    private final ReadyGather single;
    private final SegmentInput input;
    private final boolean isFrameProjection;
    private final boolean isRowPreserving;
    // the delivery of drivers that keep the consumer's state, which an execution may choose, see deliverLocally, or
    // null when the operators keep none
    private final @Nullable LocalSinks local;
    // whether a second read of the scan's rows reads them again, through operators that select and evaluate nothing a
    // consumer can observe, see #countRows
    private final boolean isCountable;
    private final RecordMetadata metadata;
    // how the plan delivers the output to the consumer
    private final BatchDelivery plannedDelivery;
    // the buffers the drivers' batches are written to, shared so a buffer a batch of one driver no longer reads serves
    // any driver's next batch
    private final BufferPool pool = new BufferPool();
    // the bytes the operators declare they write for each row they read, 0 when one of them cannot tell
    private final long ownedRowBytes;
    private final boolean retainsNativePages;
    private final FiberCancellationSignal stopSignal = new FiberCancellationSignal();
    // the scan the input reads, for the consumers that read it in order, or null for a fan-out
    private final @Nullable MorselScan scan;
    private final MorselScheduler scheduler;
    // what the segment does besides running its drivers, which it owns
    private final SegmentSpec spec;
    private final IntList symbolColumns = new IntList();
    // the bytes the operators declare they write for each row they read, -1 when one of them cannot tell
    private final long declaredRowBytes;
    private final ObjList<BatchDriver> wakeups = new ObjList<>();
    // the registration of this execution's drivers as writers of batches for a consumer in the query's budget
    private final QueryBudget.Handle batchWriters = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS);
    private boolean isSmallJoinInput;
    private boolean preferOwnerForSmallJoinScan;
    private int deliveredOrdinal;
    // the delivery of this execution
    private SegmentDelivery delivery;
    // the gathers of executions of several drivers, kept for the next execution: ordered for a consumer that reads the
    // serial order, and ready for one that reads none
    private @Nullable OrderedGather gather;
    private @Nullable ReadyGather readyGather;
    // whether this execution delivers to the local sinks
    private boolean isDeliveredLocally;
    private int activeDriverCount;
    // the rows a count read so far, which a count that a task wait suspended goes on from
    private long countedRows;
    private long stopGeneration;
    private boolean isOpen;
    private @Nullable SingleFrame singleFrame;
    private boolean readingSingleFrame;
    private boolean isStarted;
    private SqlExecutionContext context;
    private volatile boolean isDeliveryPaused;
    private volatile boolean isStopped;
    // the preparations of the spec this execution completed
    private int prepared;
    private long startTime;

    /**
     * {@code traits}: what the stages of each driver, {@code operatorCopies}, declare together, see {@link ChainTraits}.
     * {@code predicates}: the candidate predicate of a latest read for each driver, which its scan's reader owns, or null.
     * {@code delivery}: how the output reaches the consumer; with {@code isLocal}, the drivers' operators keep the
     * consumer's state, and its local sink takes their rows, unless an execution chooses the delivery instead, see
     * {@link #deliverLocally}. {@code spec}: what the segment does besides running its drivers, which it takes.
     */
    DriverSegment(CairoConfiguration configuration, MorselScan scan, RecordMetadata metadata, ObjList<ObjList<BatchOperator>> operatorCopies,
                  ChainTraits traits, @Nullable ObjList<BatchLatestPredicate> predicates, int batchRowCount, BatchDelivery delivery, boolean isLocal,
                  SegmentSpec spec) {
        this(configuration, new ScanInput(configuration, scan, predicates, batchRowCount), scan, metadata, operatorCopies, traits, delivery, isLocal,
                spec);
    }

    /**
     * A segment whose drivers are the lanes of {@code input}, see {@link FanOutInput}.
     */
    DriverSegment(CairoConfiguration configuration, FanOutInput input, RecordMetadata metadata, ObjList<ObjList<BatchOperator>> operatorCopies,
                  ChainTraits traits, BatchDelivery delivery, boolean isLocal, SegmentSpec spec) {
        this(configuration, input, null, metadata, operatorCopies, traits, delivery, isLocal, spec);
    }

    /**
     * Rejects an operator that may end its output early, see {@link BatchTraits#hasEarlyEnd()}, before the segment
     * takes anything: a driver runs its stages over each morsel to its end, so such an operator would end every later
     * morsel of its driver at once.
     */
    private DriverSegment(CairoConfiguration configuration, SegmentInput input, @Nullable MorselScan scan, RecordMetadata metadata,
                          ObjList<ObjList<BatchOperator>> operatorCopies, ChainTraits traits, BatchDelivery delivery, boolean isLocal,
                          SegmentSpec spec) {
        final ObjList<BatchOperator> operators = operatorCopies.getQuick(0);
        if (traits.getEarlyEndStage() >= 0) {
            throw new IllegalArgumentException("a driver cannot run an operator that ends its output early [operator="
                    + operators.getQuick(traits.getEarlyEndStage()).getClass().getSimpleName() + ']');
        }
        this.plannedDelivery = delivery;
        this.scheduler = new MorselScheduler();
        final boolean isSingleArrivalFailure = delivery.isArrivalFailure() && delivery.mode() == BatchDelivery.Mode.UNORDERED;
        this.single = new ReadyGather(scheduler, isSingleArrivalFailure, 1);
        this.local = isLocal ? new LocalSinks(scheduler, delivery.isArrivalFailure(), spec.isYieldingEachStep()) : null;
        this.delivery = isLocal ? local : single;
        this.input = input;
        this.spec = spec;
        this.scan = scan;
        this.clock = configuration.getMillisecondClock();
        this.nanoClock = configuration.getNanosecondClock();
        this.metadata = metadata;
        this.columnCount = metadata.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                symbolColumns.add(i);
            }
        }
        this.isCountable = scan != null && scan.supportsFilteredRewind() && traits.isRowSelection();
        this.canReadTail = scan != null && traits.canReadAhead();
        this.isFrameProjection = scan != null && !scan.isIndexed() && traits.isProjection();
        this.retainsNativePages = scan != null && scan.hasMappedPages() && traits.isStream();
        this.isRowPreserving = (scan == null || !scan.isIndexed()) && traits.isRowPreserving();
        final int driverCount = operatorCopies.size();
        final int ownedCount = spec.getBorrowedFrom() >= 0 ? spec.getBorrowedFrom() : operators.size();
        this.drivers = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            drivers.add(new BatchDriver(this, i, input.newDriverSource(i), operatorCopies.getQuick(i), ownedCount, local));
        }
        this.declaredRowBytes = traits.ownedRowBytes();
        this.ownedRowBytes = Math.max(0, declaredRowBytes);
        spec.bind(new Start());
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
        return new DriverSegment(configuration, new FanOutInput(source, metadata, null), metadata, drivers,
                ChainTraits.ofOperators(operators, operators.size()), BatchDelivery.RESULT, false, new SegmentSpec());
    }

    /**
     * The rows of a batch whose rows take {@code rowBytes} each, within {@code byteLimit}: at least one row, at most the
     * plan's batch row count.
     */
    static int batchRows(long byteLimit, long rowBytes) {
        return rowBytes == 0 ? BatchRuntime.BATCH_ROW_COUNT : (int) Math.max(1, Math.min(BatchRuntime.BATCH_ROW_COUNT, byteLimit / rowBytes));
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, singleFrame);
        failure = Misc.freeObjListBestEffort(failure, drivers);
        failure = Misc.freeBestEffort(failure, spec);
        drivers.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, input));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return consumerSymbolTables.getQuiet(columnIndex);
    }

    SymbolTable getStageSymbolTable(int stageIndex, int columnIndex) {
        return drivers.getQuick(0).getPipeline().getStageSymbolTable(stageIndex, columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return drivers.getQuick(0).getPipeline().newSymbolTable(columnIndex);
    }

    SymbolTable newStageSymbolTable(int stageIndex, int columnIndex) {
        return drivers.getQuick(0).getPipeline().newStageSymbolTable(stageIndex, columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        if (readingSingleFrame) {
            if (isStopped) {
                return null;
            }
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
            return singleFrame.next();
        }
        resume();
        if (isStopped) {
            return null;
        }
        if (!isStarted) {
            final ObjList<SegmentSpec.Preparation> preparations = spec.getPreparations();
            for (int n = preparations.size(); prepared < n; prepared++) {
                if (!preparations.getQuick(prepared).prepare()) {
                    isStarted = true;
                    stopDrivers();
                    return null;
                }
            }
            isStarted = true;
            startDrivers();
        }
        while (true) {
            observe();
            if (driverError.hasError()) {
                driverError.throwError();
            }
            final BatchLease lease;
            final boolean ended;
            try {
                lease = delivery.take(wakeups);
                ended = lease == null && delivery.isEnded();
            } finally {
                scheduler.resumeClaims(delivery.consumed(), wakeups);
                wakeDrivers();
            }
            if (lease != null) {
                return deliveredView(lease);
            }
            if (ended) {
                scheduler.throwIfFailed();
                return null;
            }
            final boolean hasHelped = help();
            if (hasHelped && !isSmallJoinInput && delivery.isYieldingEachStep() && TaskWait.current() != null) {
                yieldToSink();
            } else if (!hasHelped) {
                awaitProgress(isEventBound());
            }
        }
    }

    @Override
    public @Nullable BatchView nextBuffered() {
        if (isStarted && !isStopped && !driverError.hasError() && delivery instanceof OrderedGather gather) {
            final BatchLease lease;
            try {
                lease = gather.takeBuffered(wakeups, deliveredOrdinal);
            } finally {
                scheduler.resumeClaims(delivery.consumed(), wakeups);
                wakeDrivers();
            }
            if (lease != null) {
                return deliveredView(lease);
            }
        }
        return null;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.context = executionContext;
        isOpen = true;
        pool.open(executionContext.getMemoryTracker());
        isStarted = false;
        reopenStop();
        isDeliveryPaused = false;
        activeDriverCount = 0;
        countedRows = 0;
        prepared = 0;
        input.beginOpen(open);
        open.then(this::openDrivers);
    }

    private BatchView deliveredView(BatchLease lease) {
        deliveredOrdinal = lease.getOrdinal();
        final BatchView view = lease.getView();
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int columnIndex = symbolColumns.getQuick(i);
            view.getColumn(columnIndex).setSymbolTable(consumerSymbolTables.getQuick(columnIndex));
        }
        return view;
    }

    private void openDrivers(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final ObjList<SegmentSpec.Preparation> preparations = spec.getPreparations();
        for (int i = 0, n = preparations.size(); i < n; i++) {
            preparations.getQuick(i).open(executionContext);
        }
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        if (singleFrame != null && (tracker == null || !tracker.hasLimit())) {
            final QueryParallelFiberDispatcher dispatcher = executionContext.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
            if ((dispatcher == null || !dispatcher.isQuiescing()) && singleFrame.bind()) {
                readingSingleFrame = true;
                singleFrame.open(open);
                return;
            }
        }
        bind(executionContext);
        // Decide from this execution's snapshot. A single small batch does not need a worker hand-off.
        final long rows = preferOwnerForSmallJoinScan ? scan.reportedSize()
                : input instanceof FanOutInput fanOut ? fanOut.smallJoinProbeSize() : -1;
        isSmallJoinInput = rows >= 0 && rows <= BatchRuntime.BATCH_ROW_COUNT && (tracker == null || !tracker.hasLimit());
        if (isSmallJoinInput) {
            runOnOwner();
        }
        activeDriverCount = hasWorkers() ? Math.min(drivers.size(), getDriverLimit()) : 1;
        // a consumer on the runtime's only carrier cannot run beside its one driver: it runs the driver itself rather
        // than dispatch it after each batch it takes
        if (activeDriverCount == 1 && hasWorkers() && isOwnerOnRuntime() && getDriverLimit() == 1) {
            runOnOwner();
        }
        isDeliveredLocally = local != null;
        openDelivery();
        open.register(this);
        startTime = clock.getTicks();
        for (int i = 0; i < activeDriverCount; i++) {
            drivers.getQuick(i).beginOpen(open);
        }
        open.then(this::openConsumerSymbolTables);
    }

    private void openConsumerSymbolTables(BatchOpen open) {
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int columnIndex = symbolColumns.getQuick(i);
            consumerSymbolTables.extendAndSet(columnIndex, newSymbolTable(columnIndex));
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        if (readingSingleFrame) {
            readingSingleFrame = false;
            context = null;
            failure = singleFrame.release(failure);
            failure = pool.release(failure);
            return input.release(failure);
        }
        try {
            stopDrivers();
            stopTasks();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        context = null;
        failure = releaseDelivery(failure);
        final ObjList<SegmentSpec.Preparation> preparations = spec.getPreparations();
        for (int i = 0, n = preparations.size(); i < n; i++) {
            failure = preparations.getQuick(i).release(failure);
        }
        driverError.clear();
        for (int i = 0; i < activeDriverCount; i++) {
            failure = drivers.getQuick(i).release(failure);
        }
        failure = pool.release(failure);
        failure = Misc.freeObjListIfCloseableBestEffort(failure, consumerSymbolTables);
        consumerSymbolTables.clear();
        unbind();
        return input.release(failure);
    }

    /**
     * The rows of the scan when its snapshot tells them without counting and every one reaches the consumer, or -1.
     */
    @Override
    public long calculateSize() {
        final SegmentSpec.SizeCalculator calculator = spec.getSizeCalculator();
        if (calculator != null) {
            return calculator.calculateSize(false);
        }
        return isRowPreserving ? input.calculateSize() : -1;
    }

    @Override
    public long calculateSizeForCount() {
        final SegmentSpec.SizeCalculator calculator = spec.getSizeCalculator();
        return calculator != null ? calculator.calculateSize(true) : calculateSize();
    }

    @Override
    public long reportedSize() {
        return isRowPreserving ? input.reportedSize() : -1;
    }

    @Override
    public void stop() {
        if (isOpen) {
            stopDrivers();
        }
    }

    /**
     * The access to the scan of the segment, see {@link ScanAccess}, or null for the lanes of a fan-out.
     */
    @Override
    public @Nullable ScanAccess scanAccess() {
        return scan != null ? this : null;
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
     * Serves rows {@code [lo, hi)} of the scan until the next {@link #beginOpen}. Call it before the first {@link #next()}.
     */
    @Override
    public void limitRows(long lo, long hi) {
        assert !isStarted;
        scan.limitRows(lo, hi);
    }

    @Override
    public boolean openTail(SqlExecutionContext context) throws SqlException {
        return !isStarted && canReadTail && scan.openTail(context);
    }

    /**
     * Starts the execution over once a count read its rows: stops the drivers, rewinds the scan and opens the delivery
     * again, and the next {@link #next()} starts the drivers, as the preparations completed.
     */
    @Override
    public void rewind() {
        stopDrivers();
        stopTasks();
        CairoException.rethrowCleanupFailure(releaseDelivery(null));
        scan.rewind();
        openDelivery();
        // what the stopped drivers raised belongs to the count, which has delivered its rows
        reopenStop();
        for (int i = 0; i < activeDriverCount; i++) {
            drivers.getQuick(i).rewind();
        }
        isStarted = false;
    }

    @Override
    public void stopAfter(int ordinal) {
        scheduler.stopAfter(ordinal);
    }

    void enterStopSignal() {
        SuspensionScope.enterSupplementalCancellationSignal(stopSignal, stopGeneration);
    }

    long getTicks() {
        return nanoClock.getTicks();
    }

    boolean isYieldDue(long runStart) {
        return nanoClock.getTicks() - runStart >= CHECK_INTERVAL_NANOS;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    boolean isReadingSingleFrame() {
        return readingSingleFrame;
    }

    boolean isSmallJoinInput() {
        return isSmallJoinInput;
    }

    /**
     * Only the result filter and a direct input to the final aggregate can borrow the frame here. Neither
     * retains the batch across reads or uses the gather's ordinals, scan controls or row ids.
     */
    void allowSingleFrame(ObjList<BatchOperator> consumers) {
        if (!(scan instanceof TableScan table) || !table.canReadSingleFrame() || local != null || !canReadTail
                || spec.getPreparations().size() != 0 || symbolColumns.size() != 0) {
            return;
        }
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isVarSize(metadata.getColumnType(i))) {
                return;
            }
        }
        final ObjList<BatchOperator> stages = drivers.getQuick(0).getPipeline().operators;
        if (stages.size() == 0 && consumers.size() > 0 && consumers.getQuick(0) instanceof BatchSlotAggregate aggregate
                && aggregate.canSumInDirectory()) {
            singleFrame = new SingleFrame(table, null);
        } else if (consumers.size() == 0 && stages.size() == 1 && stages.getQuick(0) instanceof BatchFilter filter
                && filter.traits().canReadAhead() && !filter.waitsAtOpen()) {
            singleFrame = new SingleFrame(table, filter);
        }
    }

    void preferOwnerForSmallJoinScan() {
        preferOwnerForSmallJoinScan = scan != null && canReadTail;
    }

    int getColumnCount() {
        return columnCount;
    }

    BufferPool getPool() {
        return pool;
    }

    /**
     * The drivers the plan prepared, which bound the drivers an execution runs and the lanes of a local sink.
     */
    int getDriverCount() {
        return drivers.size();
    }

    /**
     * The delivery of the open execution.
     */
    SegmentDelivery getDelivery() {
        return delivery;
    }

    MorselScheduler scheduler() {
        return scheduler;
    }

    /**
     * The rows of the first batches the drivers of this execution read: those of a whole batch when they consume their
     * own output or the query has no memory limit, otherwise as many as the share of a batch holds at the bytes the
     * operators declare for a row, or a few when an operator writes values of a width it cannot tell.
     */
    int firstBatchRows() {
        final QueryBudget budget = batchWriters.getBudget();
        if (budget == null) {
            return BatchRuntime.BATCH_ROW_COUNT;
        }
        final long byteLimit = budget.getBatchByteLimit();
        if (byteLimit == 0) {
            return BatchRuntime.BATCH_ROW_COUNT;
        }
        return declaredRowBytes >= 0 ? batchRows(byteLimit, declaredRowBytes) : FIRST_BATCH_ROWS;
    }

    /**
     * Adds what the delivery of the open execution observed, what the scans of its drivers decoded, what their
     * operators keep, where the batch buffers they wrote are, and how the preparation of the segment ran, to
     * {@code sink}.
     */
    void readSegmentEvidence(ExchangeEvidence sink) {
        delivery.readEvidence(sink);
        for (int i = 0; i < activeDriverCount; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            driver.readDecodeEvidence(sink);
            driver.getPipeline().readEvidence(sink);
        }
        pool.readEvidence(sink);
        final ObjList<SegmentSpec.Preparation> preparations = spec.getPreparations();
        for (int i = 0, n = preparations.size(); i < n; i++) {
            preparations.getQuick(i).readEvidence(sink);
        }
    }

    /**
     * Delivers this execution's rows to {@code sink}, the local sink of the consumer's lanes, which the execution opened
     * with, and otherwise, when it is null, as the plan's delivery says, for a segment built with local sinks whose
     * consumer chooses at open: the scan of a join input that the execution builds or probes. Call it once the segment
     * opened, before its first {@link #next()}.
     */
    void deliverLocally(@Nullable LocalSinks.Sink sink) {
        assert local != null && isDeliveredLocally && !isStarted;
        if (sink != null) {
            local.setSink(sink);
        } else {
            isDeliveredLocally = false;
            openDelivery();
            for (int i = 0; i < activeDriverCount; i++) {
                drivers.getQuick(i).sizeReads();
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
        if (isDeliveredLocally) {
            local.open(tracker, activeDriverCount);
            delivery = local;
        } else if (activeDriverCount == 1) {
            // one producer queues its batches in order, so a consumer that reads serial order needs no gather
            single.open(tracker, 1);
            delivery = single;
        } else if (plannedDelivery.mode() == BatchDelivery.Mode.UNORDERED) {
            if (readyGather == null) {
                readyGather = new ReadyGather(scheduler, plannedDelivery.isArrivalFailure(), drivers.size());
            }
            readyGather.open(tracker, activeDriverCount);
            delivery = readyGather;
        } else {
            if (gather == null || gather.driverCount() != activeDriverCount) {
                gather = new OrderedGather(scheduler, scan != null, activeDriverCount, ownedRowBytes, nanoClock);
            }
            gather.reset(tracker, context.getCairoEngine().getBatchTestHooks().getGatherWaitObserver());
            delivery = gather;
        }
        final int writers = delivery.getBatchWriterCount();
        if (writers > 0 && tracker != null && tracker.hasLimit()) {
            tracker.getBudget().register(batchWriters.withWriters(writers));
        }
        scheduler.reset(delivery.claimWindow());
    }

    private Throwable releaseDelivery(Throwable failure) {
        final QueryBudget budget = batchWriters.getBudget();
        if (budget != null) {
            budget.unregister(batchWriters);
        }
        return delivery.release(failure);
    }

    @Override
    public int getFrameColumnIndex(int columnIndex) {
        return drivers.getQuick(0).getPipeline().getFrameColumnIndex(columnIndex);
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
     * Whether the scan of the segment reads the rows of the table through its index in this execution.
     */
    boolean isUsingIndex() {
        return scan != null && scan.isUsingIndex();
    }

    /**
     * Keeps the rows of the segment's scan, which no index selects, for a consumer of the segment's output that names
     * them by locator and publishes the output columns {@code columns} of them later, null for every output column, see
     * {@link RowRetention#retainRows}. The scan reads first the columns the drivers read to choose their rows and the
     * output columns {@code earlyColumns}, or every column when that is null. {@code isScanOrder}: the consumer
     * publishes the rows in scan order. Null where the scan retains no rows, see {@link MorselScan#rowRetention()}, or
     * the drivers do not deliver its rows with those columns unchanged, see {@link StageChain#mapScanColumns}.
     */
    @Nullable RetainedRows retainScanRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, boolean isScanOrder) {
        return scan != null && !scan.isIndexed() ? retainRows(columns, earlyColumns, isScanOrder) : null;
    }

    /**
     * Keeps the rows of the segment's scan as {@link #retainScanRows} does for every output column, with output columns
     * {@code earlyColumns} read first, for a consumer that publishes each row once, over the rows an index read selects
     * too: the scan row ids of the rows name rows of the frames the scan records for a retainer of its rows, whose values
     * the rows carry.
     */
    @Nullable RetainedRows retainSelectedRows(@Nullable IntHashSet earlyColumns) {
        return retainRows(null, earlyColumns, false);
    }

    /**
     * The rows of the scan, kept by locator: a consumer that publishes a row for each of its matches, which a scan of
     * explicit reads reads back each time, pins the rows of such a scan up to its share of the query's limit and keeps
     * only the rest by locator, see {@link BatchPageRows.Policy#PIN_THEN_LOCATE}.
     */
    @Override
    public @Nullable RetainedRows retainScanRows(@Nullable IntList columns) {
        // the consumer takes the rows it keeps as they arrive, pinned or copied, so the scan reads every column first
        return retainScanRows(columns, null, false);
    }

    /**
     * The memory the drivers of this execution hold at most as they read the rows of the scan into windows of their
     * own, while no consumer keeps a batch past a driver's step, as the lanes of a local hash build, which copy the rows
     * they keep; 0 for a segment whose drivers read mapped pages or the batches of another input, and -1 when a driver
     * cannot bound it, see {@link MorselReader#readWindowBytes}.
     */
    long readWindowBytes() {
        final long windowBytes = delivery.decodeWindowBytes();
        long bytes = 0;
        for (int i = 0; i < activeDriverCount; i++) {
            final long driverBytes = drivers.getQuick(i).readWindowBytes(windowBytes);
            if (driverBytes < 0) {
                return -1;
            }
            bytes += driverBytes;
        }
        return bytes;
    }

    /**
     * The rows the table scan of the segment delivers at most, counted without reading them, or -1 when it cannot tell
     * them.
     */
    long scanReportedSize() {
        assert scan != null;
        return scan.reportedSize();
    }

    @Override
    public boolean retainsNativePages() {
        return retainsNativePages;
    }

    /**
     * What the segment does besides running its drivers, see {@link SegmentSpec}.
     */
    SegmentSpec getSpec() {
        return spec;
    }

    boolean isStopped() {
        return isStopped;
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
        if (!paused && renewTimeout) {
            startTime = clock.getTicks();
        }
        isDeliveryPaused = paused;
        if (!paused) {
            for (int i = 0; i < activeDriverCount; i++) {
                drivers.getQuick(i).dispatchIfReady();
            }
        }
    }

    /**
     * Records the failure of morsel {@code ordinal} of execution {@code generation} by the error contract of the
     * delivery, see {@link SegmentDelivery#isArrivalFailure}. The consumer raises the error of the earliest failing
     * morsel, as a serial execution does: an ordered gather once it reaches that morsel, after the rows before it,
     * local sinks and a ready gather once no earlier morsel can fail as well. A delivery whose contract takes the
     * first failure to arrive ends the execution at once, see {@link #failDriver}.
     */
    void failMorsel(int ordinal, long generation, Throwable failure) {
        delivery.fail(ordinal, failure);
        scheduler.fail(ordinal, failure);
        if (delivery.isArrivalFailure()) {
            failDriver(generation, failure);
        } else {
            signal();
        }
    }

    /**
     * Records a failure of a driver of execution {@code generation} for the consumer. A failure that arrives after
     * that execution has stopped, from a launch refused or a run ended late, ends no execution: the stop already has.
     */
    void failDriver(long generation, Throwable failure) {
        synchronized (driverError) {
            if (generation == stopGeneration && !isStopped) {
                driverError.setError(failure);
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
     * The drivers of the open execution.
     */
    @Override
    int getTaskCount() {
        return activeDriverCount;
    }

    /**
     * Whether a waker may launch a driver and a runner run it: not once the drivers stopped or while the delivery is
     * paused.
     */
    @Override
    boolean isLaunching() {
        return !isStopped && !isDeliveryPaused;
    }

    /**
     * Whether no driver runs and one waits for an event, whose wake signals the consumer's progress, so the consumer may
     * park rather than spin, see {@link #awaitProgress}.
     */
    private boolean isEventBound() {
        boolean isWaiting = false;
        for (int i = 0; i < activeDriverCount; i++) {
            final BatchDriver driver = drivers.getQuick(i);
            if (driver.isRunning()) {
                return false;
            }
            isWaiting |= driver.isWaiting();
        }
        return isWaiting;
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

    private @Nullable RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, boolean isScanOrder) {
        final RowRetention retention = scan != null ? scan.rowRetention() : null;
        if (retention == null) {
            return null;
        }
        final IntList mapping = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            mapping.add(i);
        }
        final IntHashSet early = new IntHashSet();
        if (!drivers.getQuick(0).getPipeline().mapScanColumns(mapping, early)) {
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
        if (earlyColumns == null) {
            return retention.retainRows(scanColumns, null, isScanOrder);
        }
        for (int i = 0, n = earlyColumns.size(); i < n; i++) {
            early.add(mapping.getQuick(earlyColumns.get(i)));
        }
        return retention.retainRows(scanColumns, early, isScanOrder);
    }

    private void startDrivers() {
        final QueryBudget budget = batchWriters.getBudget();
        if (budget != null) {
            budget.startWriting(batchWriters);
        }
        for (int i = 0; i < activeDriverCount; i++) {
            drivers.getQuick(i).wake();
        }
    }

    @Override
    public void startScanAhead() {
        if (!isStarted && !isStopped && activeDriverCount > 1 && (spec.isSetScanAhead() || isFrameProjection && canReadTail)
                && spec.getPreparations().size() == 0 && scan.supportsFilteredRewind()) {
            isStarted = true;
            startDrivers();
        }
    }

    /**
     * Stops the drivers without waiting for a running one: its run observes the stop at its next checkpoint, and a
     * wait it holds on a stack ends through the stop signal it armed.
     */
    private void stopDrivers() {
        if (isStopped) {
            return;
        }
        isStopped = true;
        for (int i = 0; i < activeDriverCount; i++) {
            drivers.getQuick(i).stop();
        }
        if (readingSingleFrame) {
            input.stop();
            return;
        }
        stopSignal.cancel();
        scheduler.stop();
        delivery.stop();
        input.stop();
    }

    private void wakeDrivers() {
        try {
            for (int i = 0, n = wakeups.size(); i < n; i++) {
                wakeups.getQuick(i).wake();
            }
        } finally {
            wakeups.clear();
        }
    }

    /**
     * The segment as the preparations of its spec reach it before the drivers start, see {@link SegmentSpec#bind}.
     */
    private final class Start implements SegmentSpec.Start {
        @Override
        public int getActiveDriverCount() {
            return activeDriverCount;
        }

        @Override
        public boolean openFirstMorsel() {
            assert !isStarted;
            if (drivers.getQuick(0).openFirstScanMorsel()) {
                return true;
            }
            scheduler.throwIfFailed();
            return false;
        }

        @Override
        public void useOwner() {
            assert !isStarted;
            runOnOwner();
            Throwable failure = null;
            for (int i = 1; i < activeDriverCount; i++) {
                failure = drivers.getQuick(i).release(failure);
            }
            if (activeDriverCount > 1) {
                activeDriverCount = 1;
                failure = releaseDelivery(failure);
                openDelivery();
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * A scan whose entire snapshot fits one mapped frame. The cursor pins the columns until release. The first
     * driver's filter, when present, is borrowed only while the drivers are idle and owns no frame memory.
     */
    private static final class SingleFrame implements QuietCloseable {
        private final @Nullable BatchFilter filter;
        private final BatchView input;
        private final @Nullable BatchView output;
        private final TableScan table;
        private boolean consumed;

        SingleFrame(TableScan table, @Nullable BatchFilter filter) {
            this.table = table;
            this.filter = filter;
            this.input = new BatchView(table.getColumnCount());
            this.output = filter == null ? null : new BatchView(table.getColumnCount());
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeBestEffort(null, input);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, output));
        }

        boolean bind() {
            final PageFrame frame = table.trySingleFrame();
            if (frame == null) {
                return false;
            }
            for (int i = 0, n = input.getColumnCount(); i < n; i++) {
                final ColumnView column = input.getColumn(i);
                column.of(ColumnView.LAYOUT_FIXED, frame.getPageAddress(i), frame.getPageSize(i), 0, 0, null);
                column.isNativePage = true;
                column.mapIdentity(0);
            }
            input.setRowCount((int) (frame.getPartitionHi() - frame.getPartitionLo()));
            return true;
        }

        @Nullable BatchView next() {
            if (consumed) {
                return null;
            }
            if (filter == null) {
                consumed = true;
                return input;
            }
            // A deferred predicate error is delivered on the pull after its successful prefix.
            consumed = filter.execute(input, output) == BatchOperator.Progress.NEED_INPUT;
            return output.getRowCount() == 0 ? null : output;
        }

        void open(BatchOpen open) throws SqlException {
            consumed = false;
            if (filter != null) {
                output.open(open.getExecutionContext().getMemoryTracker());
                filter.beginOpen(table.getPageFrameCursor(), input.getRowCount(), open);
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            return filter == null ? failure : output.release(filter.release(failure));
        }
    }
}
