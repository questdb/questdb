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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.NativeExpressionState;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

/**
 * The inputs of the calls of a live-view window node, which a batch computes before any kernel updates a window: for
 * each argument a kernel reads, the dense values of the batch's rows in the physical type the kernel reads, and the
 * first row whose value is an error. An argument of a column of that type reads the column; the Rust expression engine
 * computes the others in the type its kernel reads, see {@link NativeValues}. Values that the batch does not hold
 * densely, mapped rows or a constant, are gathered into a buffer of the argument's own.
 * <p>
 * A STRING or a VARCHAR value reaches its kernel as an entry of 16 bytes, as VARCHAR's slice layout lays out a value:
 * an int header, 4 reserved bytes and the address of the value's bytes, which stay valid while the batch does. The
 * header of a VARCHAR is the slice header, its size and flags, see {@link VarcharTypeDriver#getSliceValue}, and the
 * header of a STRING its length in chars, or {@link TableUtils#NULL_LEN} for NULL. An array value is an entry of 32
 * bytes: the value's type, 0 for NULL, 4 reserved bytes, and the addresses of its aux entry and of the data and the
 * end of the data its aux entry points into, see {@link ArrayTypeDriver}.
 */
public final class AggregateArguments implements QuietCloseable {
    private static final int ARRAY_ENTRY_SHIFT = 5;
    private static final int TEXT_ENTRY_SHIFT = 4;
    // the flag of an ASCII value in a slice header, see VarcharTypeDriver.getSliceValue
    private static final int VARCHAR_SLICE_FLAG_ASCII = 2;
    // the arguments of every slot, in call order
    private final ObjList<Argument> arguments = new ObjList<>();
    // the number of arguments of each slot (0 or 1), and the index of the first in arguments
    private final IntList counts = new IntList();
    private final IntList starts = new IntList();

    /**
     * The inputs of the calls of a window node: one input of one argument for each of {@code expressions} whose type in
     * {@code types} a kernel reads, and none for an entry whose type is {@link ColumnType#UNDEFINED}, over rows of
     * {@code input}, which {@code schema} describes; the caller frees them with {@link #close()}. A window reads every
     * argument at every row, see {@link #prepareRows}. With {@code readsByRow} it reads them for one row after another,
     * as what one of its calls evaluates shows in the next.
     */
    public AggregateArguments(ObjList<BoundExpression> expressions, IntList types, boolean readsByRow, OutputSchema schema, RecordMetadata input,
                              FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        try {
            for (int i = 0, n = types.size(); i < n; i++) {
                final int type = types.getQuick(i);
                starts.add(arguments.size());
                counts.add(type == ColumnType.UNDEFINED ? 0 : 1);
                if (type != ColumnType.UNDEFINED) {
                    final BoundExpression expression = expressions.getQuick(i);
                    if (SqlExecutionRequirements.requiresLiveWalProgress(expression)) {
                        final ObjList<MemoizerFunction> memoizers = new ObjList<>();
                        final Function function = instantiator.instantiateBatchExpression(expression, schema, input, context, memoizers);
                        arguments.add(new ByRow(valueType(type, expression), function, memoizers));
                    } else if (!NativeValues.computes(type, expression)) {
                        arguments.add(newStoredArgument(type, expression, schema));
                    } else if (readsByRow) {
                        arguments.add(new ByRow(valueType(type, expression), instantiator.instantiateBatchExpression(expression, schema, input, context, null)));
                    } else {
                        arguments.add(new NativeOwnArgument(valueType(type, expression), NativeValues.of(type, expression, schema, instantiator, context)));
                    }
                }
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    /**
     * Whether the entry at {@code entry}, of a value of the type tagged {@code tag}, a STRING, a VARCHAR or an array,
     * holds NULL.
     */
    public static boolean isNullEntry(int tag, long entry) {
        final int header = Unsafe.getInt(entry);
        return switch (tag) {
            case ColumnType.STRING -> header == TableUtils.NULL_LEN;
            case ColumnType.VARCHAR -> (header & VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL) != 0;
            default -> header == ColumnType.UNDEFINED;
        };
    }

    /**
     * The log2 of the bytes of the value of a row of type {@code type} that a kernel reads: of an entry for a STRING,
     * a VARCHAR or an array, see the class, else of the value.
     */
    public static int shiftOf(int type) {
        return ColumnType.isVarcharOrString(type) ? TEXT_ENTRY_SHIFT : ColumnType.isArray(type) ? ARRAY_ENTRY_SHIFT : ColumnType.pow2SizeOf(type);
    }

    /**
     * The type in which a kernel that reads values of the physical type {@code type} reads the values of {@code arg}:
     * the argument's own type, its scale, precision or width included, when the argument is of that type, else
     * {@code type}, which the argument converts to. A text read as a time has the nanoseconds of its getter.
     */
    public static int valueType(int type, BoundExpression arg) {
        final int argType = arg.getDataType();
        return ColumnType.tagOf(argType) == ColumnType.tagOf(type) ? argType : NativeExpressionLowering.timestampTypeOf(argType, type);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(release(null), arguments);
        arguments.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The first argument slot whose preparation failed at the given row.
     */
    public int firstFailure(int row) {
        for (int i = 0, n = counts.size(); i < n; i++) {
            if (errorRow(i) == row) {
                return i;
            }
        }
        throw new AssertionError("no argument fails at row " + row);
    }

    public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).open(symbols, context);
        }
    }

    /**
     * Computes the inputs of rows {@code [0, rowCount)} of {@code input} for a window node, and
     * returns the first row at which an input fails, which {@link #raise(int)} raises, or {@code rowCount}.
     */
    public int prepareRows(BatchView input, int rowCount) {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).prepare(input, rowCount);
        }
        int stop = rowCount;
        for (int i = 0, n = counts.size(); i < n; i++) {
            stop = Math.min(stop, errorRow(i));
        }
        return stop;
    }

    /**
     * Raises the failure of the first input in order that fails at row {@code row}, see {@link #prepareRows}.
     */
    public void raise(int row) {
        throw failure(firstFailure(row), row);
    }

    public Throwable release(Throwable failure) {
        return release(failure, false);
    }

    public Throwable release(Throwable failure, boolean retainScratch) {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            failure = arguments.getQuick(i).release(failure, retainScratch);
        }
        return failure;
    }

    /**
     * The address of the input of slot {@code call} from row {@code rowLo} of the prepared batch on, or 0 for a slot
     * that reads none.
     */
    public long values(int call, int rowLo) {
        if (counts.getQuick(call) == 0) {
            return 0;
        }
        return arguments.getQuick(starts.getQuick(call)).values(rowLo);
    }

    private int errorRow(int call) {
        int row = Integer.MAX_VALUE;
        for (int i = starts.getQuick(call), n = i + counts.getQuick(call); i < n; i++) {
            row = Math.min(row, arguments.getQuick(i).errorRow);
        }
        return row;
    }

    private RuntimeException failure(int call, int row) {
        for (int i = starts.getQuick(call), n = i + counts.getQuick(call); i < n; i++) {
            final Argument argument = arguments.getQuick(i);
            if (argument.errorRow == row) {
                return argument.failure(row);
            }
        }
        throw new AssertionError("no argument fails at row " + row);
    }

    /**
     * The argument that computes nothing, see {@link NativeValues#computes}: a column in the type the kernel reads, or NULL.
     */
    private static Argument newStoredArgument(int type, BoundExpression value, OutputSchema schema) {
        return value instanceof ColumnExpression column ? new Column(valueType(type, value), schema.getColumnIndexById(column.getColumnId()))
                : new LiteralNull(valueType(type, value));
    }

    private static void putArrayEntry(ColumnView view, int row, int type, long target, @Nullable BorrowedArray array) {
        assert array != null;
        // a value of a type whose dimensions only its rows know carries its own type
        final ArrayView value = view.arrayAt(row, type, array);
        if (value.isNull()) {
            Unsafe.putInt(target, ColumnType.UNDEFINED);
        } else {
            final long data = view.getDataAddress();
            Unsafe.putInt(target, value.getType());
            Unsafe.putLong(target + Long.BYTES, view.getAuxAddress() + ArrayTypeDriver.getAuxVectorOffsetStatic(view.physicalRow(row)));
            Unsafe.putLong(target + 2 * Long.BYTES, data);
            Unsafe.putLong(target + 3 * Long.BYTES, data + view.getDataSize());
        }
    }

    private static void putStringEntry(ColumnView view, int row, long target) {
        final long address = view.variableAddress(row);
        Unsafe.putInt(target, Unsafe.getInt(address));
        Unsafe.putLong(target + Long.BYTES, address + Integer.BYTES);
    }

    private static void putVarcharEntry(ColumnView view, int row, long target, @Nullable Utf8SplitString varchar) {
        assert varchar != null;
        if (view.varchar(row, varchar) == null) {
            Unsafe.putInt(target, VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL);
        } else {
            Unsafe.putInt(target, (varchar.size() << 4) | (varchar.isAscii() ? VARCHAR_SLICE_FLAG_ASCII : 0));
            Unsafe.putLong(target + Long.BYTES, varchar.ptr());
        }
    }

    /**
     * The values of one argument for the rows of a batch, in the type {@code type}, see {@link #values}, and the first
     * row whose value is an error.
     */
    private abstract static class Argument implements QuietCloseable {
        final int shift;
        final int type;
        private final @Nullable BorrowedArray array;
        private final boolean isText;
        private final @Nullable Utf8SplitString varchar;
        int errorRow;
        private long gathered;
        // the rows the gather buffer has room for, the most rows of a batch the argument gathered
        private int gatheredRows;
        private boolean isOpen;
        // the rows the argument computed, past which a failure that is no error of a value stopped it
        private int limit;
        MemoryTracker tracker;
        private long values;
        private ColumnView view;

        Argument(int type) {
            this.type = type;
            this.isText = ColumnType.isVarcharOrString(type);
            this.array = ColumnType.isArray(type) ? new BorrowedArray() : null;
            this.shift = shiftOf(type);
            this.varchar = ColumnType.tagOf(type) == ColumnType.VARCHAR ? new Utf8SplitString() : null;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
        }

        public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            final MemoryTracker nextTracker = context.getMemoryTracker();
            if (tracker != nextTracker && gathered != 0) {
                gathered = Unsafe.free(gathered, (long) gatheredRows << shift, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                gatheredRows = 0;
            }
            tracker = nextTracker;
            isOpen = true;
        }

        public @Nullable Throwable release(@Nullable Throwable failure) {
            return release(failure, false);
        }

        public @Nullable Throwable release(@Nullable Throwable failure, boolean retainScratch) {
            if (gathered != 0 && (!retainScratch || isText || array != null)) {
                gathered = Unsafe.free(gathered, (long) gatheredRows << shift, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                gatheredRows = 0;
            }
            values = 0;
            view = null;
            isOpen = false;
            return failure;
        }

        public long values(int rowLo) {
            return values + ((long) rowLo << shift);
        }

        RuntimeException failure(int row) {
            return NativeExpressions.cellError(view.errorAddress(row));
        }

        boolean isOpen() {
            return isOpen;
        }

        abstract void prepare(BatchView input, int stop);

        void read(ColumnView view, int stop) {
            this.view = view;
            this.limit = stop;
            if (view.getLayout() == ColumnView.LAYOUT_UNREAD) {
                throw ColumnView.unreadColumnError();
            }
            if (view.getLayout() == ColumnView.LAYOUT_ABSENT) {
                values = gatherBuffer(stop);
                fillNull(values, stop);
                errorRow = stop;
                return;
            }
            final long contiguous = isText || array != null ? 0 : view.contiguousAddress(shift);
            if (contiguous != 0) {
                values = contiguous;
                errorRow = stop;
                return;
            }
            values = gatherBuffer(stop);
            errorRow = gather(0);
        }

        private void fillNull(long address, int count) {
            switch (ColumnType.tagOf(type)) {
                case ColumnType.STRING -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putInt(address + ((long) row << TEXT_ENTRY_SHIFT), TableUtils.NULL_LEN);
                    }
                }
                case ColumnType.VARCHAR -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putInt(address + ((long) row << TEXT_ENTRY_SHIFT), VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL);
                    }
                }
                case ColumnType.ARRAY -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putInt(address + ((long) row << ARRAY_ENTRY_SHIFT), ColumnType.UNDEFINED);
                    }
                }
                default -> TableUtils.setNull(type, address, count);
            }
        }

        private int gather(int row) {
            if (isText || array != null) {
                return gatherEntries(row);
            }
            final long data = view.getDataAddress();
            for (; row < limit && !view.hasRowError(row); row++) {
                ColumnBuffer.copyValue(data + (view.mappedRow(row) << shift), values + ((long) row << shift), shift);
            }
            return row;
        }

        private int gatherEntries(int row) {
            switch (ColumnType.tagOf(type)) {
                case ColumnType.STRING -> {
                    for (; row < limit && !view.hasRowError(row); row++) {
                        putStringEntry(view, row, values + ((long) row << shift));
                    }
                }
                case ColumnType.VARCHAR -> {
                    for (; row < limit && !view.hasRowError(row); row++) {
                        putVarcharEntry(view, row, values + ((long) row << shift), varchar);
                    }
                }
                default -> {
                    for (; row < limit && !view.hasRowError(row); row++) {
                        putArrayEntry(view, row, type, values + ((long) row << shift), array);
                    }
                }
            }
            return row;
        }

        private long gatherBuffer(int rows) {
            if (rows > gatheredRows) {
                final long size = (long) rows << shift;
                gathered = gathered == 0 ? Unsafe.malloc(size, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker)
                        : Unsafe.realloc(gathered, (long) gatheredRows << shift, size, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                gatheredRows = rows;
            }
            return gathered;
        }
    }

    /**
     * A column of the input in the kernel's type, read in place.
     */
    private static final class Column extends Argument {
        private final int index;

        Column(int type, int index) {
            super(type);
            this.index = index;
        }

        @Override
        void prepare(BatchView input, int stop) {
            read(input.getColumn(index), stop);
        }
    }

    /**
     * An argument that a batch computes into a buffer of its own.
     */
    private abstract static class Computed extends Argument {
        final ColumnBuffer buffer;
        private final ColumnView view = new ColumnView();

        Computed(int type) {
            super(type);
            this.buffer = new ColumnBuffer(type, null, 0, true);
        }

        @Override
        public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            final MemoryTracker nextTracker = context.getMemoryTracker();
            if (tracker != nextTracker) {
                buffer.close();
            }
            super.open(symbols, context);
            buffer.reopen(nextTracker, BatchRuntime.BATCH_ROW_COUNT);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure, boolean retainScratch) {
            if (retainScratch && (ColumnType.isFixedSize(type) || ColumnType.isSymbol(type) || ColumnType.isGeoHash(type))) {
                buffer.clear();
                return super.release(failure, true);
            }
            return super.release(Misc.freeBestEffort(failure, buffer), false);
        }

        ColumnBuffer buffer() {
            buffer.clear();
            return buffer;
        }

        ColumnView publish() {
            buffer.publish(view, null);
            return view;
        }
    }

    /**
     * A value that the argument's function computes one row after another, read with the getter of the kernel's type: one
     * that waits for WAL progress, or a window's whose calls show in which order they read their arguments.
     */
    private static final class ByRow extends Computed {
        private final Function function;
        private final @Nullable ObjList<MemoizerFunction> memoizers;
        private final BatchRecord record = new BatchRecord();

        ByRow(int type, Function function) {
            this(type, function, null);
        }

        ByRow(int type, Function function, @Nullable ObjList<MemoizerFunction> memoizers) {
            super(type);
            this.function = function;
            this.memoizers = memoizers;
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(release(null), function);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
        }

        @Override
        public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            function.init(symbols, context);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure, boolean retainScratch) {
            if (isOpen()) {
                failure = Function.cursorClosed(failure, function);
            }
            record.of(null);
            if (memoizers != null) {
                clearMemoizers();
            }
            return super.release(failure, retainScratch);
        }

        @Override
        void prepare(BatchView input, int stop) {
            final ColumnBuffer buffer = buffer();
            record.of(input);
            for (int row = 0; row < stop; row++) {
                record.setRow(row);
                buffer.appendValue(function, record, row);
                if (memoizers != null) {
                    clearMemoizers();
                }
            }
            read(publish(), stop);
        }

        private void clearMemoizers() {
            for (int i = 0; i < memoizers.size(); i++) {
                memoizers.getQuick(i).clearMemo();
            }
        }
    }

    /**
     * The value of one argument that the Rust expression engine computes in the type its kernel reads.
     */
    private static final class NativeValues implements QuietCloseable {
        private final AsyncQueryErrorState error = new AsyncQueryErrorState();
        private final NativeExpressionState state;
        private boolean isOpen;
        private int rowCount;

        private NativeValues(NativeExpressionState state) {
            this.state = state;
        }

        static boolean computes(int type, BoundExpression value) {
            return value instanceof ColumnExpression column ? column.isCast() || valueType(type, value) != value.getDataType()
                    : !(value instanceof ConstantExpression && value.getDataType() == ColumnType.NULL);
        }

        static NativeValues of(int type, BoundExpression value, OutputSchema schema, FunctionInstantiator instantiator, SqlExecutionContext context)
                throws SqlException {
            final ObjList<BoundExpression> values = new ObjList<>(1);
            values.add(value);
            final IntList types = new IntList(1);
            types.add(valueType(type, value));
            return new NativeValues(NativeExpression.newState(values, types, schema, instantiator, context, null));
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), state));
        }

        public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            if (!isOpen) {
                state.open(symbols, context);
                isOpen = true;
            }
        }

        public @Nullable Throwable release(@Nullable Throwable failure) {
            return release(failure, false);
        }

        public @Nullable Throwable release(@Nullable Throwable failure, boolean retainScratch) {
            error.clear();
            isOpen = false;
            return state.releaseScratch(failure, retainScratch);
        }

        void evaluate(BatchView input, int count) {
            error.clear();
            rowCount = state.evaluate(input, count, error);
        }
    }

    /**
     * An argument that the Rust expression engine computes with a program of its own, for every row of a batch.
     */
    private static final class NativeOwnArgument extends Argument {
        private final ColumnView column = new ColumnView();
        private final NativeValues values;

        NativeOwnArgument(int type, NativeValues values) {
            super(type);
            this.values = values;
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(release(null), values);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            values.open(symbols, context);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure, boolean retainScratch) {
            return super.release(values.release(failure, retainScratch), retainScratch);
        }

        @Override
        RuntimeException failure(int row) {
            return row == values.rowCount ? values.error.buildException() : super.failure(row);
        }

        @Override
        void prepare(BatchView input, int stop) {
            values.evaluate(input, stop);
            values.state.publish(0, values.rowCount, column);
            read(column, values.rowCount);
        }
    }

    /**
     * The SQL literal NULL in the type of its kernel's getter. An absent input column holds these same NULLs.
     */
    private static final class LiteralNull extends Argument {
        private static final ColumnView ABSENT = new ColumnView();

        LiteralNull(int type) {
            super(type);
        }

        @Override
        void prepare(BatchView input, int stop) {
            read(ABSENT, stop);
        }
    }
}
