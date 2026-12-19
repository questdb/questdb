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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * A window function over {@code ROWS BETWEEN p PRECEDING AND f FOLLOWING}, a frame that ends at a bounded FOLLOWING
 * offset, for every function whose factory builds the frames that end at the current row. The frame of a row is the
 * frame of {@code ROWS BETWEEN p + f PRECEDING AND CURRENT ROW} at the row {@code f} rows later in its partition, so
 * the factory's function for that frame, built without PARTITION BY, runs over the rows of one partition at a time,
 * in window order, and writes each result {@code f} rows back. The frame of the last {@code f} rows of a partition
 * ends at the partition's last row: when it starts at the partition's first row, it is the frame of the whole
 * partition and the rows take its result; otherwise the function evaluates each of them anew from the row its frame
 * starts at, which costs the rows of the frame.
 * <p>
 * Pass 1 links the rows of each partition; {@link #preparePass2()} evaluates the partitions through the
 * {@link WindowSPI} pass 1 received. The function thus reads the arguments of other rows than the current one, and
 * those of a row once for each frame it evaluates anew, so a window with such a frame cannot resume a suspended
 * argument read.
 */
public final class FollowingRowsFrame implements WindowFunction, Reopenable {
    private static final long END = -1;
    // head row, tail row, row count
    private static final int PARTITION_LONGS = 3;
    // record offset, next row of the partition
    private static final int ROW_LONGS = 2;
    // the arguments of the call for the plan, which the function owns
    private final ObjList<Function> args;
    private final long following;
    private final WindowFunction function;
    private final boolean isTwoPass;
    private final @Nullable Map partitionIndexes;
    private final @Nullable VirtualRecord partitionBy;
    private final @Nullable RecordSink partitionSink;
    private final DirectLongList partitions = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // Long.MAX_VALUE for UNBOUNDED PRECEDING
    private final long preceding;
    private final DirectLongList rows = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int valueSize;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int columnIndex;
    private WindowSPI spi;

    private FollowingRowsFrame(
            WindowFunction function,
            ObjList<Function> args,
            @Nullable VirtualRecord partitionBy,
            @Nullable RecordSink partitionSink,
            @Nullable Map partitionIndexes,
            long preceding,
            long following
    ) {
        assert ColumnType.sizeOf(function.getType()) > 0;
        this.function = function;
        this.isTwoPass = function.getPassCount() == TWO_PASS;
        this.args = args;
        this.partitionBy = partitionBy;
        this.partitionSink = partitionSink;
        this.partitionIndexes = partitionIndexes;
        this.preceding = preceding;
        this.following = following;
        this.valueSize = ColumnType.sizeOf(function.getType());
    }

    /**
     * True for {@code ROWS BETWEEN p PRECEDING AND f FOLLOWING} with a bounded {@code f} and no exclusion, the frames
     * {@link #newInstance} evaluates.
     */
    public static boolean isFollowingRows(int framingMode, long rowsLo, long rowsHi, int exclusionKind) {
        return framingMode == WindowExpression.FRAMING_ROWS && rowsLo <= 0 && rowsHi > 0 && rowsHi != Long.MAX_VALUE
                && exclusionKind == WindowExpression.EXCLUDE_NO_OTHERS;
    }

    /**
     * True when {@link FollowingRowsFrame} evaluates {@code window} for a
     * {@link AbstractWindowFunctionFactory.RowsFrames} factory.
     */
    public static boolean isFollowingRows(WindowContext window) {
        return !window.isEmpty() && !window.isLiveView()
                && isFollowingRows(window.getFramingMode(), window.getRowsLo(), window.getRowsHi(), window.getExclusionKind());
    }

    /**
     * Builds the call under the window context configured for it: through the factory, unless the frame ends at a
     * bounded FOLLOWING offset, which the factory of a {@link AbstractWindowFunctionFactory.RowsFrames} function
     * evaluates through a frame that ends at the current row. Every other window keeps the factory's own answer,
     * including the error for a frame it does not support. Takes the arguments as the factory does.
     */
    public static Function newInstance(
            FunctionFactory factory,
            int position,
            @Transient @Nullable ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final WindowContext window = executionContext.getWindowContext();
        if (!isFollowingRows(window)) {
            return factory.newInstance(position, args, argPositions, configuration, executionContext);
        }
        final long rowsHi = window.getRowsHi();
        final long preceding = window.getRowsLo() == Long.MIN_VALUE ? Long.MAX_VALUE : -window.getRowsLo();
        final long rowsLo = shiftedRowsLo(preceding, rowsHi);
        final VirtualRecord partitionBy = window.getPartitionByRecord();
        final Map partitionIndexes = partitionBy == null ? null
                : MapFactory.createUnorderedMap(configuration, window.getPartitionByKeyTypes(),
                new SingleColumnType(ColumnType.LONG), false, false);
        final Function function;
        window.shiftFrame(rowsLo);
        try {
            function = factory.newInstance(position, args, argPositions, configuration, executionContext);
        } catch (Throwable th) {
            Misc.free(partitionIndexes, th);
            throw th;
        } finally {
            window.restoreFrame();
        }
        return new FollowingRowsFrame((WindowFunction) function, args == null ? new ObjList<>() : new ObjList<>(args),
                partitionBy, window.getPartitionBySink(),
                partitionIndexes, preceding, rowsHi);
    }

    /**
     * Computes the shifted lower bound of a frame ending at {@code CURRENT ROW} that has the same width as the
     * bounded-FOLLOWING frame in {@code window}.
     */
    public static long shiftedRowsLo(WindowContext window) {
        final long preceding = window.getRowsLo() == Long.MIN_VALUE ? Long.MAX_VALUE : -window.getRowsLo();
        return shiftedRowsLo(preceding, window.getRowsHi());
    }

    private static long shiftedRowsLo(long preceding, long rowsHi) {
        // a frame of more rows than the largest frame, so than a partition holds, starts at the partition's first row
        return preceding > WindowContext.MAX_ROWS_FRAME_BOUND - rowsHi ? Long.MIN_VALUE : -(preceding + rowsHi);
    }

    @Override
    public void close() {
        Misc.free(function);
        Misc.free(partitionIndexes);
        rows.close();
        partitions.close();
        if (partitionBy != null) {
            Misc.freeObjList(partitionBy.getFunctions());
        }
    }

    @Override
    public void cursorClosed() {
        function.cursorClosed();
        if (partitionBy != null) {
            Function.cursorClosed(partitionBy.getFunctions());
        }
    }

    @Override
    public String getName() {
        return function.getName();
    }

    @Override
    public int getPassCount() {
        return TWO_PASS;
    }

    @Override
    public int getType() {
        return function.getType();
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        function.init(symbolTableSource, executionContext);
        if (partitionBy != null) {
            Function.init(partitionBy.getFunctions(), symbolTableSource, executionContext, null);
        }
        circuitBreaker = executionContext.getCircuitBreaker();
    }

    @Override
    public boolean isIgnoreNulls() {
        return function.isIgnoreNulls();
    }

    @Override
    public boolean isNonDeterministic() {
        return function.isNonDeterministic();
    }

    @Override
    public boolean isRandom() {
        return function.isRandom();
    }

    @Override
    public void pass1(Record record, long recordOffset, WindowSPI spi) {
        this.spi = spi;
        final long row = rows.size() / ROW_LONGS;
        long partition = 0;
        boolean isNew = partitions.size() == 0;
        if (partitionIndexes != null) {
            partitionBy.of(record);
            final MapKey key = partitionIndexes.withKey();
            key.put(partitionBy, partitionSink);
            final MapValue value = key.createValue();
            isNew = value.isNew();
            if (isNew) {
                value.putLong(0, partitions.size() / PARTITION_LONGS);
            }
            partition = value.getLong(0) * PARTITION_LONGS;
        }
        rows.ensureCapacity(ROW_LONGS);
        rows.add(recordOffset);
        rows.add(END);
        if (isNew) {
            partitions.ensureCapacity(PARTITION_LONGS);
            partitions.add(row);
            partitions.add(row);
            partitions.add(1);
        } else {
            rows.set(partitions.get(partition + 1) * ROW_LONGS + 1, row);
            partitions.set(partition + 1, row);
            partitions.set(partition + 2, partitions.get(partition + 2) + 1);
        }
    }

    @Override
    public boolean pass2NeedsBaseRecord() {
        return false;
    }

    @Override
    public void preparePass2() {
        for (long i = 0, n = partitions.size(); i < n; i += PARTITION_LONGS) {
            evaluate(partitions.get(i), partitions.get(i + 2));
        }
    }

    @Override
    public void reopen() {
        if (function instanceof Reopenable reopenable) {
            reopenable.reopen();
        }
        if (partitionIndexes != null) {
            partitionIndexes.reopen();
        }
    }

    @Override
    public void reset() {
        function.reset();
        Misc.free(partitionIndexes);
        rows.close();
        partitions.close();
        spi = null;
    }

    @Override
    public void setCircuitBreaker(SqlExecutionCircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
        function.setCircuitBreaker(circuitBreaker);
    }

    @Override
    public void setColumnIndex(int columnIndex) {
        this.columnIndex = columnIndex;
        function.setColumnIndex(columnIndex);
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        function.setMemoryTracker(tracker);
        rows.setMemoryTracker(tracker);
        partitions.setMemoryTracker(tracker);
        if (partitionIndexes != null) {
            partitionIndexes.setMemoryTracker(tracker);
        }
    }

    @Override
    public boolean supportsParallelism() {
        return function.supportsParallelism();
    }

    @Override
    public boolean supportsRandomAccess() {
        return function.supportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(getName()).val('(');
        if (args.size() == 0) {
            sink.val('*');
        }
        for (int i = 0, n = args.size(); i < n; i++) {
            if (i > 0) {
                sink.val(',');
            }
            sink.val(args.getQuick(i));
        }
        sink.val(')');
        if (isIgnoreNulls()) {
            sink.val(" ignore nulls");
        }
        sink.val(" over (");
        if (partitionBy != null) {
            sink.val("partition by ").val(partitionBy.getFunctions()).val(' ');
        }
        sink.val("rows between ");
        if (preceding == Long.MAX_VALUE) {
            sink.val("unbounded preceding");
        } else if (preceding == 0) {
            sink.val("current row");
        } else {
            sink.val(preceding).val(" preceding");
        }
        sink.val(" and ").val(following).val(" following)");
    }

    @Override
    public void toTop() {
        function.toTop();
        rows.clear();
        partitions.clear();
        if (partitionIndexes != null) {
            partitionIndexes.clear();
        }
    }

    /**
     * Writes the results of a partition's {@code count} rows, linked from {@code head}.
     */
    private void evaluate(long head, long count) {
        function.toTop();
        long last = slide(head, count, false);
        if (isTwoPass) {
            function.preparePass2();
            last = slide(head, count, true);
        }
        // from position max(0, count - f) on, frames end at the partition's last row; one that starts at the
        // partition's first row is the frame the last row evaluated, and the last row's result is the row's
        final long whole = spi.getAddress(last, columnIndex);
        long position = Math.max(0, count - following);
        long row = head;
        for (long i = position; i > 0; i--) {
            row = nextOf(row);
        }
        long start = head;
        for (long i = position - preceding; i > 0; i--) {
            start = nextOf(start);
        }
        for (; row != END; row = nextOf(row), position++) {
            final long offset = offsetOf(row);
            if (position > preceding) {
                function.toTop();
                long frameRow = start;
                long frameEnd;
                do {
                    frameEnd = frameRow;
                    function.pass1(spi.getRecordAt(offsetOf(frameRow)), offset, spi);
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    frameRow = nextOf(frameRow);
                } while (frameRow != END);
                if (isTwoPass) {
                    function.preparePass2();
                    function.pass2(spi.getRecordAt(offsetOf(frameEnd)), offset, spi);
                }
            } else if (offset != last) {
                Vect.memcpy(spi.getAddress(offset, columnIndex), whole, valueSize);
            }
            if (position >= preceding) {
                start = nextOf(start);
            }
        }
    }

    private long nextOf(long row) {
        return rows.get(row * ROW_LONGS + 1);
    }

    private long offsetOf(long row) {
        return rows.get(row * ROW_LONGS);
    }

    /**
     * Runs one pass of the function over a partition's rows, each writing the result of the row {@code f} rows
     * before it, and returns the record offset the last row wrote.
     */
    private long slide(long head, long count, boolean isPass2) {
        long ahead = head;
        long behind = head;
        long last = 0;
        for (long i = 0; i < count; i++) {
            final long offset = offsetOf(ahead);
            // a row less than f rows into its partition holds the result until the row f rows later replaces it
            last = i < following ? offset : offsetOf(behind);
            if (isPass2) {
                function.pass2(spi.getRecordAt(offset), last, spi);
            } else {
                function.pass1(spi.getRecordAt(offset), last, spi);
            }
            if (i >= following) {
                behind = nextOf(behind);
            }
            ahead = nextOf(ahead);
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        return last;
    }
}
