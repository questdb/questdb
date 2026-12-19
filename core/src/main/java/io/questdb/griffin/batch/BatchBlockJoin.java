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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

final class BatchBlockJoin implements BatchOperator {
    // the pairs of one range of the copy, half a batch, that a batch references in place rather than copies, see
    // execute()
    private static final int REFERENCED_RANGE_PAIRS = BatchRuntime.BATCH_ROW_COUNT / 2;
    // the output's index list that maps its rows onto the buffer rows of the copy's columns once its pairs span ranges
    // of the copy, see gather(); the mappings of its driving columns follow
    private static final int SLOTS = 2;
    private final int drivingColumns;
    private final int drivingOffset;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final LongList mappings = new LongList();
    // the output's pairs whose columns of the copy the publish gathers, as (pair, row of the copy) entries that sort by
    // the row, see gather()
    private final DirectLongList ordered = new DirectLongList(2L * BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final Reader other;
    private final @Nullable BatchJoinPredicate predicate;
    private final boolean preserve;
    // the physical first row of each range whose pairs of the output wait for the publish, see leaveRange()
    private final LongList rangeLos = new LongList();
    // the first match of the residual's last block that the output had no room for, which the next output takes, or -1
    private int carriedMatch = -1;
    // the first row of the range of the copy the carried matches lie in
    private long carriedRange;
    // the buffer rows the output's buffers hold of the copy's columns, once its pairs span ranges
    private int copiedRows;
    private SymbolTableSource input;
    // the output's pairs span ranges of the copy: its buffers take their columns of the copy, see execute()
    private boolean isCopying;
    // whether the execution has a memory limit, under which a batch copies the pairs of no more than one range of the
    // copy, see execute()
    private boolean isLimited;
    // the output holds the pairs of an earlier call: one that a wait of the residual suspended, or one that ran out of
    // work before the output filled
    private boolean isResuming;
    private boolean matched;
    // the NULL-extended rows of the output so far
    private int nullRows;
    private long otherRow;
    // the copies of rows of one range, and the rows, that the execution's outputs made into their buffers, see
    // readEvidence()
    private long rangeCopies;
    // the pairs of the output, from rangeStart on, that read the range of the copy positioned last
    private int rangePairs;
    private int rangeStart;
    private int row;
    private long totalCopiedRows;

    BatchBlockJoin(int drivingColumns, Table table, @Nullable BatchExpression predicate, boolean preserve, boolean mirrored) {
        this.drivingColumns = drivingColumns;
        this.drivingOffset = mirrored ? table.metadata.getColumnCount() : 0;
        this.predicate = predicate == null ? null : new BatchJoinPredicate(predicate, drivingColumns + table.metadata.getColumnCount());
        this.preserve = preserve;
        this.other = new Reader(table, mirrored ? 0 : drivingColumns);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, ordered);
        failure = Misc.freeBestEffort(failure, other);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, predicate));
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        final BatchMapping drivingRows = output.getIntList(0);
        final BatchMapping rightRows = output.getIntList(1);
        if (!isResuming) {
            drivingRows.clear();
            rightRows.clear();
            nullRows = 0;
            isCopying = false;
            copiedRows = 0;
            rangeStart = 0;
            rangePairs = 0;
            if (carriedMatch >= 0) {
                // the publish may have read other ranges of the copy
                other.position(carriedRange);
                carriedMatch = addMatches(drivingRows, rightRows, carriedMatch);
            }
        }
        final long count = other.table.count;
        int work = 0;
        // the output goes out before the next pair, which lies in another range of the copy
        boolean isRangeEnd = false;
        try {
            probeLoop:
            while (row < batch.getRowCount() && drivingRows.size() < BatchRuntime.BATCH_ROW_COUNT && work < BatchRuntime.BATCH_ROW_COUNT) {
                otherRow = other.table.nextVisible(otherRow);
                while (otherRow < count && work < BatchRuntime.BATCH_ROW_COUNT && drivingRows.size() < BatchRuntime.BATCH_ROW_COUNT) {
                    if (rangePairs > 0 && !other.contains(otherRow)) {
                        // without a memory limit the output fills across the ranges of the copy, its buffers taking
                        // the copy's columns of its pairs, unless they are many of one range that batches can
                        // reference, which go out in place; under a limit a batch copies no more than a range's pairs
                        if (isLimited || !isCopying && other.canReference && rangePairs >= REFERENCED_RANGE_PAIRS) {
                            isRangeEnd = true;
                            break probeLoop;
                        }
                        leaveRange(output, rightRows);
                    }
                    other.position(otherRow);
                    if (predicate == null) {
                        addMatch(drivingRows, rightRows, otherRow);
                        otherRow = other.table.nextVisible(otherRow + 1);
                        work++;
                    } else {
                        work += matchBlock(batch, drivingRows, rightRows, BatchRuntime.BATCH_ROW_COUNT - work);
                    }
                }
                // a driving row ends after the output took all of its matches
                if (otherRow == count && carriedMatch < 0) {
                    other.table.rows.checkEnd();
                    if (!matched && preserve) {
                        rightRows.add(BatchPageRows.NULL_ROW);
                        nullRows++;
                        drivingRows.add(row);
                    }
                    matched = false;
                    otherRow = 0;
                    row++;
                    if (count == 0) {
                        work++;
                    }
                }
            }
        } catch (QueryPendingException pending) {
            isResuming = true;
            throw pending;
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, drivingRows.size(), e);
        }
        if (!isRangeEnd && !error.hasError() && row < batch.getRowCount() && drivingRows.size() < BatchRuntime.BATCH_ROW_COUNT) {
            // the call ran out of work with room in the output: the next call adds its pairs to the same output, so a
            // batch goes out full, at the end of its input batch or of a range, however few pairs match
            isResuming = true;
            output.setRowCount(0);
            return Progress.HAVE_MORE_OUTPUT;
        }
        isResuming = false;
        mappings.clear();
        for (int i = 0; i < drivingColumns; i++) {
            final ColumnView source = batch.getColumn(i);
            final ColumnView target = output.getColumn(drivingOffset + i);
            target.copyFrom(source);
            target.selectMapping(drivingRows, output, mappings, SLOTS + 1);
        }
        if (isCopying) {
            leaveRange(output, rightRows);
            gather(output, rightRows);
            totalCopiedRows += copiedRows;
        } else {
            final int copied = other.publish(output, rightRows, nullRows);
            if (copied > 0) {
                rangeCopies++;
                totalCopiedRows += copied;
            }
        }
        output.setRowCount((int) drivingRows.size());
        if (error.hasError() || row < batch.getRowCount()) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        row = 0;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return drivingColumns + other.table.metadata.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int i) {
        return i >= drivingOffset && i < drivingOffset + drivingColumns ? input.getSymbolTable(i - drivingOffset) : other.getSymbolTable(i - other.offset);
    }

    @Override
    public SymbolTable newSymbolTable(int i) {
        return i >= drivingOffset && i < drivingOffset + drivingColumns ? input.newSymbolTable(i - drivingOffset) : other.newSymbolTable(i - other.offset);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        row = 0;
        otherRow = 0;
        matched = false;
        isResuming = false;
        carriedMatch = -1;
        error.clear();
        final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
        isLimited = tracker != null && tracker.hasLimit();
        rangeCopies = 0;
        totalCopiedRows = 0;
        ordered.setMemoryTracker(tracker);
        other.beginOpen(open);
        if (predicate != null) {
            // the residual reads the symbol tables of the copy's reader, which it takes once the copy opened
            open.then(this::openPredicate);
        }
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        sink.addBlockJoinCopies(rangeCopies, totalCopiedRows);
    }

    private void addMatch(DirectIntList drivingRows, DirectIntList rightRows, long buildRow) {
        rightRows.add(other.physicalRow(buildRow));
        rangePairs++;
        drivingRows.add(row);
        if (other.table.full) {
            other.table.flags.mark(buildRow);
        }
        matched = true;
    }

    /**
     * Adds the matches of the residual's last block from match {@code from} on to the output while it has room, and
     * returns the first it had no room for, or -1 once it took them all.
     */
    private int addMatches(DirectIntList drivingRows, DirectIntList rightRows, int from) {
        final DirectIntList candidates = predicate.candidates();
        final DirectIntList selected = predicate.matches();
        for (int i = from, n = (int) selected.size(); i < n; i++) {
            if (drivingRows.size() == BatchRuntime.BATCH_ROW_COUNT) {
                return i;
            }
            addMatch(drivingRows, rightRows, other.lo + candidates.get(selected.get(i)));
        }
        return -1;
    }

    /**
     * Publishes the copy's columns of the output's pairs, which span ranges of the copy, from its buffers: the pairs of
     * ranges that batches cannot reference are in them already, see {@link #leaveRange}; the gather copies the others
     * range by range, positioning each range once and copying each of its rows once however many pairs read it, maps
     * the NULL-extended ones onto one NULL row, and maps the output rows onto the buffer rows. {@code rightRows}, which
     * the output's columns no longer read, holds the physical rows of the range it copies.
     */
    private void gather(BatchView output, BatchMapping rightRows) {
        final BatchMapping slots = output.getIntList(SLOTS);
        final int count = (int) slots.size();
        ordered.reopen();
        ordered.clear();
        ordered.ensureCapacity(2L * count);
        int deferred = 0;
        int nullSlot = -1;
        boolean sorted = true;
        long previous = -1;
        for (int i = 0; i < count; i++) {
            final int slot = slots.get(i);
            if (slot >= 0) {
                continue;
            }
            final int physicalRow = rightRows.get(i);
            if (physicalRow == BatchPageRows.NULL_ROW) {
                if (nullSlot < 0) {
                    nullSlot = copiedRows++;
                    other.appendNull(output);
                }
                slots.set(i, nullSlot);
                continue;
            }
            final long row = rangeLos.getQuick(-1 - slot) + physicalRow;
            sorted &= row >= previous;
            previous = row;
            ordered.add(i);
            ordered.add(row);
            deferred++;
        }
        if (!sorted) {
            Vect.sort128BitAscInPlace(ordered.getAddress(), deferred);
        }
        for (int k = 0; k < deferred; ) {
            other.position(ordered.get(2L * k + 1));
            rightRows.clear();
            long last = -1;
            for (; k < deferred; k++) {
                final long row = ordered.get(2L * k + 1);
                if (!other.contains(row)) {
                    break;
                }
                if (row != last) {
                    rightRows.add(other.physicalRow(row));
                    last = row;
                }
                slots.set((int) ordered.get(2L * k), copiedRows + (int) rightRows.size() - 1);
            }
            copiedRows += other.appendRows(output, rightRows);
            rangeCopies++;
        }
        // the buffer rows of the pairs in order when the buffers hold the pairs of no range that batches can reference
        other.publishBuffers(output, deferred == 0 && nullSlot < 0 ? null : slots);
    }

    /**
     * Ends the output's pairs of the range of the copy positioned last, from {@code rangeStart} on: the buffers copy the
     * columns of those of a range that batches cannot reference, which the reader shows only until it shows another;
     * those of a range they can reference wait for the publish, which gathers each range once, see {@link #gather}.
     * The output's slots take the buffer row of each pair in the buffers, and, for each pair that waits, the range it
     * lies in, as {@code -1 - i} for the range of {@code rangeLos.get(i)}.
     */
    private void leaveRange(BatchView output, BatchMapping rightRows) {
        final BatchMapping slots = output.getIntList(SLOTS);
        if (!isCopying) {
            isCopying = true;
            slots.clear();
            rangeLos.clear();
            other.clearBuffers(output);
        }
        final int size = (int) rightRows.size();
        if (other.canReference) {
            final int range = -1 - rangeLos.size();
            rangeLos.add(other.physicalLo);
            for (int i = rangeStart; i < size; i++) {
                slots.add(range);
            }
        } else if (size > rangeStart) {
            other.append(output, rightRows, rangeStart, size);
            for (int i = rangeStart; i < size; i++) {
                slots.add(copiedRows++);
            }
            rangeCopies++;
        }
        rangeStart = size;
        rangePairs = 0;
    }

    /**
     * Evaluates the residual over the next candidates of the driving row, at most {@code remaining}, and returns their
     * count; the matches the output has no room for wait for the next output, see {@link #addMatches}. A wait leaves
     * the join at the first of them.
     */
    private int matchBlock(BatchView batch, DirectIntList drivingRows, DirectIntList rightRows, int remaining) {
        final DirectIntList candidates = predicate.candidates();
        candidates.clear();
        long next = otherRow;
        do {
            candidates.add((int) (next - other.lo));
            next = other.table.nextVisible(next + 1);
        } while (candidates.size() < remaining && other.contains(next));
        try {
            predicate.select(batch, row, other.view, drivingOffset != 0);
        } finally {
            carriedMatch = addMatches(drivingRows, rightRows, 0);
            carriedRange = other.lo;
        }
        otherRow = next;
        return (int) candidates.size();
    }

    private void openPredicate(BatchOpen open) throws SqlException {
        predicate.open(this, open.getExecutionContext());
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        error.clear();
        ordered.close();
        if (predicate != null) {
            failure = predicate.release(failure);
        }
        return other.release(failure);
    }

    /**
     * The copy of the input a block join step does not drive by, which the drivers of the step and of its unmatched
     * rows share: its rows, see {@link RowAccess.Rows}, which the segment's preparation reads in full, see
     * {@link #prepare()}, and the flags of the rows a FULL step matched. Each reader of the drivers holds the copy open
     * in an execution, see {@link SharedOpen}. The segment of the step owns the copy, which it frees after its readers,
     * see {@link JoinSegmentDescriptor}.
     */
    static final class Table implements QuietCloseable, MatchedRows {
        private final MatchFlags flags = new MatchFlags();
        private final boolean full;
        private final RecordMetadata metadata;
        private final SharedOpen<SqlExecutionContext> opens = new SharedOpen<>(this::open, this::release);
        private final RowAccess.Rows rows;
        private SqlExecutionCircuitBreaker breaker;
        private long count;
        // the rows a filter of the copied input selects, or null when it has none
        private @Nullable ScanFrameRows.VisibleRows visible;

        /**
         * The copy of {@code rows}, rows of {@code metadata}, which keeps the flags of the rows a FULL step matched with
         * {@code full}. Takes {@code rows}.
         */
        Table(RowAccess.Rows rows, RecordMetadata metadata, boolean full) {
            this.rows = rows;
            this.metadata = metadata;
            this.full = full;
            rows.hold();
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(rows.unhold(Misc.freeBestEffort(null, flags)));
        }

        /**
         * The rows the scan for the rows nothing matched reads, once the segment's preparation copied them: the copy's
         * rows, then, for a copy whose input failed after them, a row past them, which raises the failure once the scan
         * emitted the rows before it.
         */
        @Override
        public long getUnmatchedScanRows() {
            return rows.hasFailedEnd() ? count + 1 : count;
        }

        @Override
        public MatchedRows.Reader newUnmatchedReader(CairoConfiguration configuration, int columnCount) {
            // the rows of a FULL step, whose copy's columns follow the driving columns
            return new BatchBlockJoin.Reader(this, columnCount - metadata.getColumnCount());
        }

        /**
         * Reads the rows of the copy before the segment starts, and returns whether one reader at a time can read them,
         * which then runs the segment and those of its unmatched rows on one driver, see {@link RowAccess.Rows#isOneReader()}.
         */
        boolean prepare() {
            while (rows.extend()) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            count = rows.getRowCount();
            visible = rows.getVisibleRows();
            if (full && count > 0) {
                flags.reset(count);
            }
            return rows.isOneReader();
        }

        long calculateSize() {
            return rows.calculateSize();
        }

        long reportedSize() {
            return rows.reportedSize();
        }

        private long nextVisible(long row) {
            return visible == null ? row : visible.next(row);
        }

        private void open(SqlExecutionContext context) {
            breaker = context.getCircuitBreaker();
            flags.open(context.getMemoryTracker(), breaker);
            count = 0;
            visible = null;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            breaker = null;
            count = 0;
            visible = null;
            return Misc.freeBestEffort(failure, flags);
        }
    }

    /**
     * One driver's reader of the copy, through an access of its own, see {@link RowAccess}: the range it positioned
     * last holds the rows of the copy one publish of the join takes.
     */
    private static final class Reader implements MatchedRows.Reader {
        private final ColumnView absent = new ColumnView();
        private final RowAccess access;
        private final SharedOpen.Hold<SqlExecutionContext> hold;
        private final int offset;
        private final Table table;
        private boolean canReference;
        private boolean hasNullRow;
        private long hi;
        private long lo;
        private long physicalLo;
        private BatchView view;

        Reader(Table table, int offset) {
            this.offset = offset;
            this.table = table;
            this.access = table.rows.access();
            this.hold = table.opens.newHold();
        }

        @Override
        public void close() {
            final Throwable failure = release(null);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, access));
        }

        @Override
        public int getColumnCount() {
            return table.metadata.getColumnCount();
        }

        @Override
        public int getColumnOffset() {
            return offset;
        }

        @Override
        public SymbolTable getSymbolTable(int i) {
            return access.getSymbolTable(i);
        }

        @Override
        public SymbolTable newSymbolTable(int i) {
            return access.newSymbolTable(i);
        }

        /**
         * Opens the reader of the rows nothing matched, whose copy the readers of the step's join hold open.
         */
        @Override
        public void open(SqlExecutionContext context) throws SqlException {
            final BatchOpen open = new BatchOpen(context);
            beginOpen(open);
            open.finish();
        }

        @Override
        public void publish(BatchMapping rows, BatchView output) {
            publish(output, rows, 0);
        }

        @Override
        public Throwable release(Throwable failure) {
            view = null;
            if (hold.isAttached()) {
                failure = access.release(failure);
            }
            return hold.detach(failure);
        }

        /**
         * Adds the visible rows of the copy that no driving row matched, within the rows one publish takes, see
         * {@link #position}; the row past the copy's rows raises the failure of its input, once the rows before it
         * are published.
         */
        @Override
        public long selectUnmatched(long row, long hi, BatchMapping rows) {
            for (row = table.nextVisible(row); row < hi && rows.size() < BatchRuntime.BATCH_ROW_COUNT; row = table.nextVisible(row + 1)) {
                table.breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                if (row == table.count) {
                    if (rows.size() == 0) {
                        table.rows.checkEnd();
                    }
                    break;
                }
                if (!table.flags.isMatched(row)) {
                    if (rows.size() > 0 && !contains(row)) {
                        break;
                    }
                    position(row);
                    rows.add(physicalRow(row));
                }
            }
            return row;
        }

        void beginOpen(BatchOpen open) throws SqlException {
            hold.attach(open.getExecutionContext());
            lo = hi = 0;
            access.beginOpen(open);
        }

        boolean contains(long row) {
            return row >= lo && row < hi;
        }

        int physicalRow(long row) {
            return (int) (row - physicalLo);
        }

        void position(long row) {
            if (!contains(row)) {
                view = access.position(row);
                lo = access.getRangeLo();
                hi = access.getRangeHi();
                physicalLo = access.getPhysicalLo();
                canReference = access.canReference();
                hasNullRow = access.hasNullRow();
            }
        }

        /**
         * Appends the copy's columns of the rows {@code [lo, hi)} of {@code selection}, physical rows of the range
         * positioned last or {@link BatchPageRows#NULL_ROW}, NULL in every column, to the output's buffers of those
         * columns.
         */
        void append(BatchView output, BatchMapping selection, int lo, int hi) {
            final int n = table.metadata.getColumnCount();
            while (lo < hi) {
                final int first = selection.get(lo);
                final boolean missing = first == BatchPageRows.NULL_ROW;
                // a run of rows of the range in order copies as a block
                boolean contiguous = !missing;
                int runHi = lo + 1;
                while (runHi < hi && (selection.get(runHi) == BatchPageRows.NULL_ROW) == missing) {
                    contiguous &= selection.get(runHi) == first + runHi - lo;
                    runHi++;
                }
                for (int i = 0; i < n; i++) {
                    final ColumnBuffer buffer = output.getBuffer(offset + i, table.metadata.getColumnType(i));
                    if (missing) {
                        buffer.appendColumn(absent, lo, runHi);
                        continue;
                    }
                    final ColumnView column = output.getColumn(offset + i);
                    column.copyFrom(view.getColumn(i));
                    if (contiguous) {
                        column.mapIdentity(first);
                        buffer.appendColumn(column, 0, runHi - lo);
                    } else {
                        column.mapIndexed(selection);
                        buffer.appendColumn(column, lo, runHi);
                    }
                }
                lo = runHi;
            }
        }

        /** Appends a row NULL in every column of the copy to the output's buffers of those columns. */
        void appendNull(BatchView output) {
            for (int i = 0, n = table.metadata.getColumnCount(); i < n; i++) {
                output.getBuffer(offset + i, table.metadata.getColumnType(i)).appendColumn(absent, 0, 1);
            }
        }

        /**
         * Appends the copy's columns of {@code rows}, physical rows of the range positioned last in ascending order, to
         * the output's buffers of those columns, and returns their count.
         */
        int appendRows(BatchView output, BatchMapping rows) {
            final int count = (int) rows.size();
            final int first = rows.get(0);
            final boolean contiguous = rows.get(count - 1) - first == count - 1;
            for (int i = 0, n = table.metadata.getColumnCount(); i < n; i++) {
                final ColumnView column = output.getColumn(offset + i);
                column.copyFrom(view.getColumn(i));
                if (contiguous) {
                    column.mapIdentity(first);
                } else {
                    column.mapIndexed(rows);
                }
                output.getBuffer(offset + i, table.metadata.getColumnType(i)).appendColumn(column, 0, count);
            }
            return count;
        }

        void clearBuffers(BatchView output) {
            for (int i = 0, n = table.metadata.getColumnCount(); i < n; i++) {
                output.getBuffer(offset + i, table.metadata.getColumnType(i)).clear();
            }
        }

        /**
         * Publishes the copy's columns of the rows of {@code selection}, physical rows of the range positioned last or
         * {@link BatchPageRows#NULL_ROW}, NULL in every column, of which {@code nulls} are, and returns the rows it
         * copied. Rows of a range that batches can reference map onto its columns, the NULL rows onto its NULL row when
         * it has one; the other rows are copied, NULL rows as NULL runs.
         */
        int publish(BatchView output, BatchMapping selection, int nulls) {
            final int count = (int) selection.size();
            final int n = table.metadata.getColumnCount();
            if (nulls == count) {
                for (int i = 0; i < n; i++) {
                    final ColumnView column = output.getColumn(offset + i);
                    column.ofAbsent();
                    column.mapIdentity(0);
                }
                return 0;
            }
            if (nulls > 0 && hasNullRow) {
                for (int i = 0; i < count; i++) {
                    if (selection.get(i) == BatchPageRows.NULL_ROW) {
                        selection.set(i, 0);
                    }
                }
                nulls = 0;
            }
            if (canReference && nulls == 0) {
                final int first = selection.get(0);
                boolean contiguous = selection.get(count - 1) - first == count - 1;
                for (int i = 1; contiguous && i < count - 1; i++) {
                    contiguous = selection.get(i) == first + i;
                }
                for (int i = 0; i < n; i++) {
                    final ColumnView column = output.getColumn(offset + i);
                    column.copyFrom(view.getColumn(i));
                    if (contiguous) {
                        column.mapIdentity(first);
                    } else {
                        column.mapIndexed(selection);
                    }
                }
                return 0;
            }
            clearBuffers(output);
            append(output, selection, 0, count);
            publishBuffers(output, null);
            return count;
        }

        /**
         * Publishes the output's buffers of the copy's columns, whose rows the output's rows map onto through
         * {@code slots}, or which hold the output's rows in order when it is null.
         */
        void publishBuffers(BatchView output, @Nullable BatchMapping slots) {
            for (int i = 0, n = table.metadata.getColumnCount(); i < n; i++) {
                final ColumnView column = output.getColumn(offset + i);
                output.getBuffer(offset + i, table.metadata.getColumnType(i)).publish(column, getSymbolTable(i));
                if (slots != null) {
                    column.mapIndexed(slots);
                }
            }
        }
    }
}
