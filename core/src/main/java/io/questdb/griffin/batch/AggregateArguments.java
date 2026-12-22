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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

/**
 * The inputs of the aggregate calls of one aggregation, which a batch computes before any kernel updates a group: for
 * each argument a kernel reads, the dense values of the batch's rows in the physical type the kernel reads, and the
 * first row whose value is an error, and, for the kernels that read them, the rows' tokens. An argument of a column of
 * that type reads the column; the Rust expression engine computes the others together, each in the type its kernel reads,
 * see {@link NativeValues}. Values that the batch does not hold densely, mapped rows or a constant, are gathered into a
 * buffer of the argument's own.
 * <p>
 * An argument is computed for every row, also at rows whose value a kernel that reads it at some rows only does not
 * read, see {@link AggregateKernel#isDemanded}: such a value that fails is an error of its cell, which fails nothing
 * unless the kernel reads it, and the argument reads on past it, see {@link #skip}. The first argument of a kernel that
 * has a demand pass, see {@link AggregateKernel#demand}, whose expression cannot be computed ahead, as a value of it
 * can fail, is computed for the rows the pass lists alone, see {@link #computeDemanded}.
 * <p>
 * A STRING or a VARCHAR value reaches its kernel as an entry of 16 bytes, as VARCHAR's slice layout lays out a value:
 * an int header, 4 reserved bytes and the address of the value's bytes, which stay valid while the batch does. The
 * header of a VARCHAR is the slice header, its size and flags, see {@link VarcharTypeDriver#getSliceValue}, and the
 * header of a STRING its length in chars, or {@link TableUtils#NULL_LEN} for NULL; a kernel reads an entry with
 * {@link #stringAt} or {@link #varcharAt}. A SYMBOL value is its key, which {@link #symbols} resolves. An array value
 * is an entry of 32 bytes: the value's type, 0 for NULL, 4 reserved bytes, and the addresses of its aux entry and of
 * the data and the end of the data its aux entry points into, see {@link ArrayTypeDriver}; a kernel reads an entry with
 * {@link #arrayAt}.
 */
final class AggregateArguments implements QuietCloseable {
    private static final int ARRAY_ENTRY_SHIFT = 5;
    private static final int TEXT_ENTRY_SHIFT = 4;
    // the flag of an ASCII value in a slice header, see VarcharTypeDriver.getSliceValue
    private static final int VARCHAR_SLICE_FLAG_ASCII = 2;
    // the arguments of every call, in call order and the arguments of a call in its order
    private final ObjList<Argument> arguments = new ObjList<>();
    // the number of arguments of each call that its kernel reads, and the index of the first in arguments
    private final IntList counts = new IntList();
    // Calls whose first argument is computed for its kernel's selected rows.
    private final IntList demandPasses = new IntList();
    // The input carrying a FILTER predicate for each call with a batch selection, see predicate().
    private final @Nullable IntList predicates;
    // the arguments the Rust expression engine computes, or null where it computes none
    private final @Nullable NativeValues nativeValues;
    private final boolean readsOrder;
    private final IntList starts = new IntList();
    // the byte offset of the input table of each call whose kernel reads one, see AggregateKernel, or -1
    private final IntList tableOffsets = new IntList();
    private final int tableSize;
    // the byte offset in its input table of the tokens of each call whose kernel reads them, or -1
    private final IntList tokenOffsets = new IntList();
    // the tokens are the ids the input's rows carry, see BatchView#getRowId, else their places in the input
    private final boolean useRowIds;
    private boolean selectsFixedColumns;
    private long tables;
    private long tokens;
    private MemoryTracker tracker;

    /**
     * The inputs of {@code calls}, which {@code kernels} evaluate, over rows of {@code input}, which {@code schema}
     * describes; the caller frees them with {@link #close()}. {@code useRowIds}: the tokens are the ids the rows carry.
     * {@code readsBooleans}: each call reads its one BOOLEAN argument at a row with {@link #booleanAt}, which computes it.
     */
    AggregateArguments(ObjList<FunctionExpression> calls, ObjList<AggregateKernel> kernels, @Nullable IntList filterOffsets,
                       boolean useRowIds, boolean readsBooleans, OutputSchema schema, RecordMetadata input,
                       FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        this.useRowIds = useRowIds;
        this.predicates = filterOffsets == null ? null : new IntList(calls.size());
        boolean readsOrder = false;
        int tableSize = 0;
        this.nativeValues = readsBooleans ? null : NativeValues.of(calls, kernels, filterOffsets, schema, instantiator, context);
        int nativeCount = 0;
        try {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final AggregateKernel kernel = kernels.getQuick(i);
                final int count = kernel.argumentCount();
                final boolean selected = filterOffsets != null && filterOffsets.getQuick(i) >= 0;
                if (predicates != null) {
                    predicates.add(selected ? arguments.size() : -1);
                    if (selected) {
                        final FunctionExpression call = calls.getQuick(i);
                        final BoundExpression predicate = call.argumentAt(call.getArgumentCount() - 1);
                        arguments.add(NativeValues.computes(ColumnType.BOOLEAN, predicate)
                                ? new NativeArgument(ColumnType.BOOLEAN, nativeValues, nativeCount++)
                                : newStoredArgument(ColumnType.BOOLEAN, predicate, schema));
                    }
                }
                starts.add(arguments.size());
                counts.add(count);
                for (int j = 0; j < count; j++) {
                    final BoundExpression value = calls.getQuick(i).argumentAt(j);
                    final int type = kernel.argumentType(j);
                    if (readsBooleans) {
                        arguments.add(new OrderedBoolean(instantiator.instantiateBatchExpression(value, schema, input, context, null)));
                    } else if (!NativeValues.computes(type, value)) {
                        arguments.add(newStoredArgument(type, value, schema));
                    } else if (NativeValues.isDemanded(kernel, j, selected)) {
                        arguments.add(newDemandedArgument(type, value, schema, input.getColumnCount(), instantiator, context));
                    } else {
                        arguments.add(new NativeArgument(valueType(type, value), nativeValues, nativeCount++));
                    }
                }
                demandPasses.add(count > 0 && arguments.getQuick(starts.getLast()) instanceof NativeDemandedArgument ? 1 : 0);
                if (count > 1 || kernel.readsOrder()) {
                    tableOffsets.add(tableSize);
                    tableSize += count * Long.BYTES;
                    if (kernel.readsOrder()) {
                        tokenOffsets.add(tableSize);
                        tableSize += Long.BYTES;
                    } else {
                        tokenOffsets.add(-1);
                    }
                } else {
                    tableOffsets.add(-1);
                    tokenOffsets.add(-1);
                }
                readsOrder |= kernel.readsOrder();
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
        this.readsOrder = readsOrder;
        this.tableSize = tableSize;
    }

    /**
     * The inputs of the calls of a window node: one input of one argument for each of {@code expressions} whose type in
     * {@code types} a kernel reads, and none for an entry whose type is {@link ColumnType#UNDEFINED}, over rows of
     * {@code input}, which {@code schema} describes; the caller frees them with {@link #close()}. A window reads every
     * argument at every row, see {@link #prepareRows}. With {@code readsByRow} it reads them for one row after another,
     * as what one of its calls evaluates shows in the next.
     */
    AggregateArguments(ObjList<BoundExpression> expressions, IntList types, boolean readsByRow, OutputSchema schema, RecordMetadata input,
                       FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        this.predicates = null;
        this.nativeValues = null;
        this.useRowIds = false;
        this.readsOrder = false;
        this.tableSize = 0;
        try {
            for (int i = 0, n = types.size(); i < n; i++) {
                final int type = types.getQuick(i);
                starts.add(arguments.size());
                counts.add(type == ColumnType.UNDEFINED ? 0 : 1);
                demandPasses.add(0);
                tableOffsets.add(-1);
                tokenOffsets.add(-1);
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
     * The array value of row {@code row} of the array entries at {@code values}, read with {@code view}.
     */
    static ArrayView arrayAt(long values, int row, BorrowedArray view) {
        final long entry = values + ((long) row << ARRAY_ENTRY_SHIFT);
        final int type = Unsafe.getInt(entry);
        if (type == ColumnType.UNDEFINED) {
            view.ofNull();
            return view;
        }
        final long auxEntry = Unsafe.getLong(entry + Long.BYTES);
        return view.of(type, auxEntry, auxEntry + ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES, Unsafe.getLong(entry + 2 * Long.BYTES),
                Unsafe.getLong(entry + 3 * Long.BYTES), 0);
    }

    /**
     * Whether the entry at {@code entry}, of a value of the type tagged {@code tag}, a STRING, a VARCHAR or an array,
     * holds NULL.
     */
    static boolean isNullEntry(int tag, long entry) {
        final int header = Unsafe.getInt(entry);
        return switch (tag) {
            case ColumnType.STRING -> header == TableUtils.NULL_LEN;
            case ColumnType.VARCHAR -> (header & VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL) != 0;
            default -> header == ColumnType.UNDEFINED;
        };
    }

    /**
     * Writes the entry of row {@code row} of {@code view}, a column of values of {@code type}, a STRING, a VARCHAR or an
     * array, at {@code target}, see the class: {@code varchar} reads a VARCHAR value, {@code array} an array value.
     */
    static void putEntry(ColumnView view, int row, int type, long target, @Nullable Utf8SplitString varchar, @Nullable BorrowedArray array) {
        switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING -> putStringEntry(view, row, target);
            case ColumnType.VARCHAR -> putVarcharEntry(view, row, target, varchar);
            default -> putArrayEntry(view, row, type, target, array);
        }
    }

    /**
     * The log2 of the bytes of the value of a row of type {@code type} that a kernel reads: of an entry for a STRING,
     * a VARCHAR or an array, see the class, else of the value.
     */
    static int shiftOf(int type) {
        return ColumnType.isVarcharOrString(type) ? TEXT_ENTRY_SHIFT : ColumnType.isArray(type) ? ARRAY_ENTRY_SHIFT : ColumnType.pow2SizeOf(type);
    }

    /**
     * The size of the value of row {@code row} of the text entries at {@code values}, of VARCHAR values when
     * {@code isVarchar}, else of STRING values, as legacy's getter of the size reads it: {@link TableUtils#NULL_LEN} for
     * NULL.
     */
    static int sizeAt(long values, int row, boolean isVarchar) {
        final int header = Unsafe.getInt(values + ((long) row << TEXT_ENTRY_SHIFT));
        if (!isVarchar) {
            return header;
        }
        return (header & VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL) != 0 ? TableUtils.NULL_LEN : header >>> 4;
    }

    /**
     * The STRING value of row {@code row} of the text entries at {@code values}, read with {@code view}, or null.
     */
    static @Nullable CharSequence stringAt(long values, int row, DirectString view) {
        final long entry = values + ((long) row << TEXT_ENTRY_SHIFT);
        final int length = Unsafe.getInt(entry);
        return length < 0 ? null : view.of(Unsafe.getLong(entry + Long.BYTES), length);
    }

    /**
     * The VARCHAR value of row {@code row} of the text entries at {@code values}, read with {@code view}, or null.
     */
    static @Nullable Utf8Sequence varcharAt(long values, int row, Utf8SplitString view) {
        return VarcharTypeDriver.getSliceValue(values, row, view);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(release(null), arguments);
        arguments.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, nativeValues));
    }

    /**
     * Computes the first argument of call {@code call}, see {@link #isDemandPass}, for the {@code count} rows of the
     * prepared batch that its kernel's demand pass listed at {@link #demandedRows}, in their order: their values, dense
     * at {@link #demandedValues}, and the first of them whose value fails, which {@link #errorRow} reports. Returns the
     * rows whose values the kernel applies, those before that one.
     */
    int computeDemanded(int call, int count) {
        return ((NativeDemandedArgument) arguments.getQuick(starts.getQuick(call))).computeDemanded(count);
    }

    /**
     * The address of the list the demand pass of call {@code call} lists the rows of the prepared batch at, an int each,
     * room for every row of the batch.
     */
    long demandedRows(int call) {
        return ((NativeDemandedArgument) arguments.getQuick(starts.getQuick(call))).demandedRows();
    }

    /**
     * The values {@link #computeDemanded} computed, dense in the order of the listed rows.
     */
    long demandedValues(int call) {
        return arguments.getQuick(starts.getQuick(call)).values(0);
    }

    /**
     * The first row at which an argument of call {@code call} fails, at or past the rows the kernels updated, or the
     * row count of the batch.
     */
    int errorRow(int call) {
        int row = Integer.MAX_VALUE;
        for (int i = starts.getQuick(call), n = i + counts.getQuick(call); i < n; i++) {
            row = Math.min(row, arguments.getQuick(i).errorRow);
        }
        return row;
    }

    /**
     * The bytes the arguments that compute text or arrays, see {@link #hasComputedVariableSize}, hold for the batch the
     * kernels updated last.
     */
    long getComputedVariableBytes() {
        long bytes = nativeValues != null ? nativeValues.getVariableBytes() : 0;
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final Argument argument = arguments.getQuick(i);
            if (argument.hasComputedVariableSize()) {
                bytes += argument.getComputedBytes();
            }
        }
        return bytes;
    }

    /**
     * Whether an argument computes text or arrays into a buffer of its own, whose values take what only the rows of a
     * batch tell, see {@link #getComputedVariableBytes}.
     */
    boolean hasComputedVariableSize() {
        if (nativeValues != null && nativeValues.isVariableSize) {
            return true;
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            if (arguments.getQuick(i).hasComputedVariableSize()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the failure of call {@code call} at row {@code row}, see {@link #errorRow}, is an error of the value of
     * its first argument alone, which fails nothing unless the call's kernel reads it.
     */
    boolean isUnreadable(int call, int row) {
        if (isDemandPass(call)) {
            // the pass computed the first argument at the rows the kernel reads it
            return false;
        }
        final int start = starts.getQuick(call);
        for (int i = start + 1, n = start + counts.getQuick(call); i < n; i++) {
            if (arguments.getQuick(i).errorRow == row) {
                return false;
            }
        }
        return arguments.getQuick(start).isValueError(row);
    }

    /**
     * Whether the first argument of call {@code call} is computed for the rows its kernel's demand pass lists alone,
     * see {@link #computeDemanded}, rather than for every row of a batch.
     */
    boolean isDemandPass(int call) {
        return demandPasses.getQuick(call) == 1;
    }

    void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        tracker = context.getMemoryTracker();
        // an open that a wait interrupted runs again, keeping what it allocated
        if (tableSize > 0 && tables == 0) {
            tables = Unsafe.malloc(tableSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        if (readsOrder && tokens == 0) {
            tokens = Unsafe.malloc((long) BatchRuntime.BATCH_ROW_COUNT << 3, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        if (nativeValues != null) {
            nativeValues.open(symbols, context);
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).open(symbols, context);
        }
    }

    /** The BOOLEAN argument of call {@code call} at row {@code row}, which the call computes there. */
    boolean booleanAt(int call, int row) {
        return ((OrderedBoolean) arguments.getQuick(call)).get(row);
    }

    /** The dense BOOLEAN values of the infallible FILTER predicate of a call with a batch selection. */
    long predicate(int call) {
        assert predicates != null && predicates.getQuick(call) >= 0;
        return arguments.getQuick(predicates.getQuick(call)).values(0);
    }

    /**
     * Computes the inputs of rows {@code [0, rowCount)} of {@code input}, whose first row is the row
     * {@code rowIdLo} of the input of the aggregation: the values of every argument and the rows' tokens.
     */
    void prepare(BatchView input, long rowIdLo, int rowCount) {
        if (nativeValues != null) {
            nativeValues.evaluate(input, rowCount);
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).prepare(input, rowCount);
        }
        if (readsOrder) {
            if (useRowIds) {
                for (int row = 0; row < rowCount; row++) {
                    Unsafe.putLong(tokens + ((long) row << 3), input.getRowId(row));
                }
            } else {
                for (int row = 0; row < rowCount; row++) {
                    Unsafe.putLong(tokens + ((long) row << 3), rowIdLo + row);
                }
            }
        }
    }

    /** The bytes a partition actually gathers per selected row from its distinct bound fixed-width columns. */
    long selectedColumnBytes() {
        long bytes = 0;
        if (selectsFixedColumns) {
            for (int i = 0, n = arguments.size(); i < n; i++) {
                final Column column = (Column) arguments.getQuick(i);
                if (column.sameInput == null) {
                    bytes += 1L << column.shift;
                }
            }
        }
        return bytes;
    }

    /** Whether every bound column has dense, readable values for indexed selection. */
    boolean canSelect(BatchView input) {
        if (!selectsFixedColumns) {
            return false;
        }
        final int n = arguments.size();
        for (int i = 0; i < n; i++) {
            final Column column = (Column) arguments.getQuick(i);
            if (input.getColumn(column.index).contiguousAddress(column.shift) == 0) {
                return false;
            }
        }
        return true;
    }

    void prepareSelected(BatchView input, long indexes, int delta, int count) {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final Column column = (Column) arguments.getQuick(i);
            column.readSelected(input.getColumn(column.index), indexes, delta, count, column.sameInput);
        }
    }

    /** A single physical DOUBLE argument needs neither evaluation nor conversion. */
    int singleDoubleColumn() {
        return arguments.size() == 1 && arguments.getQuick(0) instanceof Column column && column.type == ColumnType.DOUBLE
                ? column.index : -1;
    }

    /** Binds the direct columns of a partitioned aggregation once, sharing equal input vectors between calls. */
    void bindSelectedColumns() {
        if (readsOrder) {
            return;
        }
        final int n = arguments.size();
        for (int i = 0; i < n; i++) {
            final Argument arg = arguments.getQuick(i);
            if (!(arg instanceof Column) || (arg.shift != 2 && arg.shift != 3)) {
                return;
            }
        }
        final ObjList<Column> byIndex = new ObjList<>(n);
        for (int i = 0; i < n; i++) {
            final Column column = (Column) arguments.getQuick(i);
            final Column prior = byIndex.getQuiet(column.index);
            if (prior != null && prior.type == column.type) {
                column.sameInput = prior;
            } else {
                byIndex.extendAndSet(column.index, column);
            }
        }
        selectsFixedColumns = true;
    }

    /**
     * The failure of call {@code call} at row {@code row}, see {@link #errorRow}: that of its first argument in order
     * that fails there, which a caller raises.
     */
    RuntimeException failure(int call, int row) {
        for (int i = starts.getQuick(call), n = i + counts.getQuick(call); i < n; i++) {
            final Argument argument = arguments.getQuick(i);
            if (argument.errorRow == row) {
                return argument.failure(row);
            }
        }
        throw new AssertionError("no argument fails at row " + row);
    }

    /**
     * Raises the failure of the first input in order that fails at row {@code row}, see {@link #prepareRows}.
     */
    void raise(int row) {
        throw failure(firstFailure(row), row);
    }

    /** The first argument slot whose preparation failed at the given row. */
    int firstFailure(int row) {
        for (int i = 0, n = counts.size(); i < n; i++) {
            if (errorRow(i) == row) {
                return i;
            }
        }
        throw new AssertionError("no argument fails at row " + row);
    }

    /**
     * Computes the inputs of rows {@code [0, rowCount)} of {@code input}, see {@link #prepare}, for a window node, and
     * returns the first row at which an input fails, which {@link #raise(int)} raises, or {@code rowCount}.
     */
    int prepareRows(BatchView input, int rowCount) {
        prepare(input, 0, rowCount);
        int stop = rowCount;
        for (int i = 0, n = counts.size(); i < n; i++) {
            stop = Math.min(stop, errorRow(i));
        }
        return stop;
    }

    /** The getter a retained window can read directly at its physical row. */
    @Nullable ByRow windowDoubleInput(int slot) {
        assert counts.getQuick(slot) == 1;
        final Argument argument = arguments.getQuick(starts.getQuick(slot));
        return argument.type == ColumnType.DOUBLE && argument instanceof ByRow input ? input : null;
    }

    int prepareWaitingDoubles(int slot, BatchView input, int rows) {
        return ((ByRow) arguments.getQuick(starts.getQuick(slot))).prepareWaitingDoubles(input, rows);
    }

    /** Prepares one argument of a window pass and returns its first failing row or the row count. */
    int prepareWindowSlot(int slot, BatchView input, int rowCount) {
        assert counts.getQuick(slot) == 1;
        final Argument argument = arguments.getQuick(starts.getQuick(slot));
        argument.prepare(input, rowCount);
        return argument.errorRow;
    }

    Throwable release(Throwable failure) {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            failure = arguments.getQuick(i).release(failure);
        }
        if (nativeValues != null) {
            failure = nativeValues.release(failure);
        }
        if (tables != 0) {
            tables = Unsafe.free(tables, tableSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        if (tokens != 0) {
            tokens = Unsafe.free(tokens, (long) BatchRuntime.BATCH_ROW_COUNT << 3, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        return failure;
    }

    /**
     * Makes every argument fail again at the first row at which it fails in the prepared batch, for kernels that
     * update the batch's rows again, the groups of another grouping set.
     */
    void rewind() {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final Argument argument = arguments.getQuick(i);
            argument.errorRow = argument.firstErrorRow;
        }
    }

    /**
     * Reads the first argument of call {@code call} on past row {@code row}, whose value, an error, its kernel does not
     * read, see {@link #isUnreadable}.
     */
    void skip(int call, int row) {
        arguments.getQuick(starts.getQuick(call)).skip(row);
    }

    /**
     * The dictionary that resolves the keys of the SYMBOL argument of call {@code call} in an open execution, null for
     * an argument of another type: the input column's symbol table, or the dictionary of a computed symbol.
     */
    @Nullable SymbolTable symbols(int call) {
        if (counts.getQuick(call) == 0) {
            return null;
        }
        final Argument argument = arguments.getQuick(starts.getQuick(call));
        return ColumnType.isSymbol(argument.type) ? argument.symbols() : null;
    }

    /**
     * The address of the inputs of call {@code call} from row {@code rowLo} of the prepared batch on, as its kernel
     * reads them: the values of its only argument, or its input table, 0 for a call that reads none.
     */
    long values(int call, int rowLo) {
        final int count = counts.getQuick(call);
        if (count == 0) {
            return 0;
        }
        final int start = starts.getQuick(call);
        final int tableOffset = tableOffsets.getQuick(call);
        if (tableOffset < 0) {
            return arguments.getQuick(start).values(rowLo);
        }
        final long table = tables + tableOffset;
        for (int i = 0; i < count; i++) {
            Unsafe.putLong(table + ((long) i << 3), arguments.getQuick(start + i).values(rowLo));
        }
        final int tokenOffset = tokenOffsets.getQuick(call);
        if (tokenOffset >= 0) {
            Unsafe.putLong(tables + tokenOffset, tokens + ((long) rowLo << 3));
        }
        return table;
    }

    /**
     * The type in which a kernel that reads values of the physical type {@code type} reads the values of {@code arg}:
     * the argument's own type, its scale, precision or width included, when the argument is of that type, else
     * {@code type}, which the argument converts to.
     */
    static int valueType(int type, BoundExpression arg) {
        return ColumnType.tagOf(arg.getDataType()) == ColumnType.tagOf(type) ? arg.getDataType() : type;
    }

    /**
     * The argument {@code value} of a kernel with a demand pass over rows of {@code columnCount} columns: the pass lists
     * the rows it is computed for, unless no row of it fails or shows that it ran.
     */
    private static Argument newDemandedArgument(int type, BoundExpression value, OutputSchema schema, int columnCount, FunctionInstantiator instantiator,
                                                SqlExecutionContext context) throws SqlException {
        final NativeValues values = NativeValues.of(type, value, schema, instantiator, context);
        return values.state.canReadAhead() ? new NativeOwnArgument(valueType(type, value), values)
                : new NativeDemandedArgument(valueType(type, value), values, columnCount);
    }

    /** The argument that computes nothing, see {@link NativeValues#computes}: a column in the type the kernel reads, or NULL. */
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
     * row at or past the rows the kernels updated whose value is an error.
     */
    private abstract static class Argument implements QuietCloseable {
        final int type;
        private final @Nullable BorrowedArray array;
        private final boolean isText;
        final int shift;
        private final @Nullable Utf8SplitString varchar;
        // the first row whose value is an error at or past the rows the kernels updated, and in the batch
        int errorRow;
        int firstErrorRow;
        private long gathered;
        // the rows the gather buffer has room for, the most rows of a batch the argument gathered
        private int gatheredRows;
        private boolean isOpen;
        // the rows the argument computed, past which a failure that is no error of a value stopped it
        private int limit;
        private MemoryTracker tracker;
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

        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            tracker = context.getMemoryTracker();
            isOpen = true;
        }

        /**
         * Computes the rows {@code [0, stop)} of {@code input}, see {@link #read}.
         */
        abstract void prepare(BatchView input, int stop);

        /**
         * The failure of row {@code row}, of a value of the row, or, past the rows the argument computed, of the
         * computation.
         */
        RuntimeException failure(int row) {
            final RuntimeException failure = view.rowError(row);
            assert failure != null;
            return failure;
        }

        /**
         * Reads the rows {@code [0, stop)} of {@code view}, which the argument computed: points {@link #values} at
         * them, gathered when the view does not hold them densely, up to the first of them whose value is an error,
         * {@link #errorRow}, or {@code stop}.
         */
        void read(ColumnView view, int stop) {
            this.view = view;
            this.limit = stop;
            if (view.getLayout() == ColumnView.LAYOUT_ABSENT) {
                values = gatherBuffer(stop);
                fillNull(values, stop);
                errorRow = firstErrorRow = stop;
                return;
            }
            final long contiguous = isText || array != null ? 0 : view.contiguousAddress(shift);
            if (contiguous != 0) {
                values = contiguous;
                errorRow = firstErrorRow = stop;
                return;
            }
            values = gatherBuffer(stop);
            errorRow = firstErrorRow = gather(0);
        }

        /** Earlier occurrences of the same physical column have already gathered the selected values. */
        void readSelected(ColumnView source, long indexes, int delta, int count, @Nullable Argument sameInput) {
            view = source;
            limit = errorRow = firstErrorRow = count;
            if (sameInput != null) {
                values = sameInput.values;
                return;
            }
            values = gatherBuffer(count);
            final long data = source.contiguousAddress(shift) + ((long) delta << shift);
            if (shift == 3) {
                for (int row = 0; row < count; row++) {
                    final int physical = Unsafe.getInt(indexes + ((long) row << 2));
                    Unsafe.putLong(values + ((long) row << 3), Unsafe.getLong(data + ((long) physical << 3)));
                }
            } else {
                for (int row = 0; row < count; row++) {
                    final int physical = Unsafe.getInt(indexes + ((long) row << 2));
                    Unsafe.putInt(values + ((long) row << 2), Unsafe.getInt(data + ((long) physical << 2)));
                }
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            if (gathered != 0) {
                gathered = Unsafe.free(gathered, (long) gatheredRows << shift, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                gatheredRows = 0;
            }
            values = 0;
            view = null;
            isOpen = false;
            return failure;
        }

        /** The bytes of the text or the arrays the argument computed for the last batch, see {@link #hasComputedVariableSize}. */
        long getComputedBytes() {
            return 0;
        }

        /** Whether the argument alone computes text or arrays, whose values take what only the rows of a batch tell. */
        boolean hasComputedVariableSize() {
            return false;
        }

        boolean isOpen() {
            return isOpen;
        }

        /**
         * Whether the failure at row {@code row} is an error of the row's value, see {@link #raise}.
         */
        boolean isValueError(int row) {
            return row < limit && view.rowError(row) != null;
        }

        /**
         * Reads on past row {@code row}, an error of a value, up to the next row whose value is an error.
         */
        void skip(int row) {
            assert isValueError(row);
            errorRow = gather(row + 1);
        }

        long values(int rowLo) {
            return values + ((long) rowLo << shift);
        }

        /**
         * The dictionary of the keys of a SYMBOL argument in an open execution.
         */
        @Nullable SymbolTable symbols() {
            return null;
        }

        /**
         * Writes the NULL of the argument's type for the rows {@code [0, count)} at {@code address}.
         */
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

        /**
         * Gathers the rows from {@code row} on, of a view that does not hold them densely, or the entries of text or
         * arrays, see {@link AggregateArguments}, up to the first whose value is an error, and returns that row, or the
         * rows the argument computed.
         */
        private int gather(int row) {
            if (isText || array != null) {
                return gatherEntries(row);
            }
            final long data = view.getDataAddress();
            for (; row < limit && view.rowError(row) == null; row++) {
                ColumnBuffer.copyValue(data + (view.mappedRow(row) << shift), values + ((long) row << shift), shift);
            }
            return row;
        }

        /**
         * Gathers the entries of the rows from {@code row} on of a STRING, a VARCHAR or an array view, see
         * {@link AggregateArguments}, as {@link #gather} does.
         */
        private int gatherEntries(int row) {
            // a loop per type, each of one kind of entry
            switch (ColumnType.tagOf(type)) {
                case ColumnType.STRING -> {
                    for (; row < limit && view.rowError(row) == null; row++) {
                        putStringEntry(view, row, values + ((long) row << shift));
                    }
                }
                case ColumnType.VARCHAR -> {
                    for (; row < limit && view.rowError(row) == null; row++) {
                        putVarcharEntry(view, row, values + ((long) row << shift), varchar);
                    }
                }
                default -> {
                    for (; row < limit && view.rowError(row) == null; row++) {
                        putArrayEntry(view, row, type, values + ((long) row << shift), array);
                    }
                }
            }
            return row;
        }

        /**
         * The buffer the argument gathers the values of {@code rows} rows into, which grows to the most rows of a batch
         * it read: the rows of a slice where the kernels update a batch in slices, see
         * {@link AggregateKernelSet#getSliceRows}.
         */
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
        private @Nullable Column sameInput;
        private @Nullable SymbolTable symbols;

        Column(int type, int index) {
            super(type);
            this.index = index;
        }

        @Override
        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            this.symbols = ColumnType.isSymbol(type) ? symbols.getSymbolTable(index) : null;
        }

        @Override
        void prepare(BatchView input, int stop) {
            read(input.getColumn(index), stop);
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            symbols = null;
            return super.release(failure);
        }

        @Override
        @Nullable SymbolTable symbols() {
            return symbols;
        }
    }

    /**
     * An argument that a batch computes into a buffer of its own.
     */
    private abstract static class Computed extends Argument {
        // the argument computes text or arrays, whose values take what only its rows tell
        final boolean isVariableSize;
        final ColumnBuffer buffer;
        private final ColumnView view = new ColumnView();

        Computed(int type) {
            super(type);
            this.isVariableSize = ColumnType.isVarcharOrString(type) || ColumnType.isArray(type);
            // the buffer holds the values of the rows the kernels update at a time, see AggregateKernelSet#getSliceRows
            this.buffer = new ColumnBuffer(type, null, 0, true);
        }

        @Override
        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            buffer.reopen(context.getMemoryTracker(), BatchRuntime.BATCH_ROW_COUNT);
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            return super.release(Misc.freeBestEffort(failure, buffer));
        }

        /**
         * The buffer, cleared for the values of a batch.
         */
        ColumnBuffer buffer() {
            buffer.clear();
            return buffer;
        }

        @Override
        long getComputedBytes() {
            return buffer.getAppendedBytes();
        }

        @Override
        boolean hasComputedVariableSize() {
            return isVariableSize;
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
    static final class ByRow extends Computed {
        private final Function function;
        private final @Nullable ObjList<MemoizerFunction> memoizers;
        private final BatchRecord record = new BatchRecord();
        private int preparedDoubles;

        /**
         * Takes {@code function}.
         */
        ByRow(int type, Function function) {
            this(type, function, null);
        }

        ByRow(int type, Function function, @Nullable ObjList<MemoizerFunction> memoizers) {
            super(type);
            this.function = function;
            this.memoizers = memoizers;
        }

        void bind(BatchView rows) {
            record.of(rows);
        }

        double getDouble(int row) {
            record.setRow(row);
            final double value = function.getDouble(record);
            if (memoizers != null) {
                clearMemoizers();
            }
            return value;
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(release(null), function);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
        }

        @Override
        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            function.init(symbols, context);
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

        /** Gather the current chunk, keeping the completed calls in their original argument buffer through a wait. */
        int prepareWaitingDoubles(BatchView input, int rows) {
            if (preparedDoubles == 0) {
                buffer.clear();
            }
            record.of(input);
            for (; preparedDoubles < rows; preparedDoubles++) {
                buffer.appendLong(Double.doubleToRawLongBits(getDouble(preparedDoubles)));
            }
            preparedDoubles = 0;
            read(publish(), rows);
            return rows;
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            preparedDoubles = 0;
            if (isOpen()) {
                failure = Function.cursorClosed(failure, function);
            }
            record.of(null);
            if (memoizers != null) {
                clearMemoizers();
            }
            return super.release(failure);
        }

        private void clearMemoizers() {
            for (int i = 0; i < memoizers.size(); i++) {
                memoizers.getQuick(i).clearMemo();
            }
        }

        @Override
        @Nullable SymbolTable symbols() {
            // a SYMBOL function resolves the keys it hands out; a NULL constant hands out no key
            return function instanceof SymbolTable symbols ? symbols : null;
        }
    }

    /**
     * The values of arguments that the Rust expression engine computes together: one program computes them for a batch,
     * each in the type its kernel reads, row by row in the order of the calls where that shows, and each
     * {@link NativeArgument} reads its column where the program wrote it.
     */
    private static final class NativeValues implements QuietCloseable {
        // the failure that stopped the evaluation before a row's values, no error of a value
        private final AsyncQueryErrorState error = new AsyncQueryErrorState();
        // a column holds text or arrays, whose values take what only the rows of a batch tell
        private final boolean isVariableSize;
        private final NativeExpressionState state;
        private boolean isOpen;
        // the rows of the batch before that failure
        private int rowCount;

        private NativeValues(NativeExpressionState state, boolean isVariableSize) {
            this.state = state;
            this.isVariableSize = isVariableSize;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), state));
        }

        /**
         * Whether the engine computes {@code value} for a kernel that reads values of {@code type}: all but a column
         * that has them and the literal NULL.
         */
        static boolean computes(int type, BoundExpression value) {
            return value instanceof ColumnExpression column ? column.isCast() || valueType(type, value) != value.getDataType()
                    : !(value instanceof ConstantExpression && value.getDataType() == ColumnType.NULL);
        }

        /**
         * Whether a demand pass of {@code kernel} may list the rows of its argument {@code index}, which then has values
         * of its own. The rows a FILTER clause selects, {@code isSelected}, need no such pass.
         */
        static boolean isDemanded(AggregateKernel kernel, int index, boolean isSelected) {
            return index == 0 && !isSelected && kernel.hasDemandPass();
        }

        /**
         * The value of the one argument {@code value} as a kernel that reads {@code type} reads it.
         */
        static NativeValues of(int type, BoundExpression value, OutputSchema schema, FunctionInstantiator instantiator, SqlExecutionContext context)
                throws SqlException {
            final ObjList<BoundExpression> values = new ObjList<>(1);
            values.add(value);
            final IntList types = new IntList(1);
            types.add(valueType(type, value));
            return of(values, types, schema, instantiator, context);
        }

        /**
         * The values of the arguments of {@code calls} the engine computes together, in the order of the arguments, or
         * null when there is none.
         */
        static @Nullable NativeValues of(ObjList<FunctionExpression> calls, ObjList<AggregateKernel> kernels, @Nullable IntList filterOffsets,
                                         OutputSchema schema, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
            final ObjList<BoundExpression> values = new ObjList<>();
            final IntList types = new IntList();
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final AggregateKernel kernel = kernels.getQuick(i);
                final boolean isSelected = filterOffsets != null && filterOffsets.getQuick(i) >= 0;
                if (isSelected) {
                    final BoundExpression predicate = call.argumentAt(call.getArgumentCount() - 1);
                    if (computes(ColumnType.BOOLEAN, predicate)) {
                        values.add(predicate);
                        types.add(ColumnType.BOOLEAN);
                    }
                }
                for (int j = 0, m = kernel.argumentCount(); j < m; j++) {
                    final BoundExpression value = call.argumentAt(j);
                    final int type = kernel.argumentType(j);
                    if (computes(type, value) && !isDemanded(kernel, j, isSelected)) {
                        values.add(value);
                        types.add(valueType(type, value));
                    }
                }
            }
            return values.size() > 0 ? of(values, types, schema, instantiator, context) : null;
        }

        private static NativeValues of(ObjList<BoundExpression> values, IntList types, OutputSchema schema, FunctionInstantiator instantiator,
                                       SqlExecutionContext context) throws SqlException {
            boolean isVariableSize = false;
            for (int i = 0, n = types.size(); i < n; i++) {
                isVariableSize |= ColumnType.isVarSize(types.getQuick(i));
            }
            return new NativeValues(NativeExpression.newState(values, types, schema, instantiator, context), isVariableSize);
        }

        void evaluate(BatchView input, int count) {
            error.clear();
            rowCount = state.evaluate(input, count, error);
        }

        /** The bytes of the text and the arrays of the last batch. */
        long getVariableBytes() {
            return isVariableSize ? state.getVariableBytes() : 0;
        }

        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            // an open that a wait interrupted runs again
            if (!isOpen) {
                state.open(symbols, context);
                isOpen = true;
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            error.clear();
            isOpen = false;
            return state.release(failure);
        }
    }

    /**
     * An argument that the Rust expression engine computes with the others, see {@link NativeValues}.
     */
    private static class NativeArgument extends Argument {
        final NativeValues values;
        private final ColumnView column = new ColumnView();
        private final int expression;

        NativeArgument(int type, NativeValues values, int expression) {
            super(type);
            this.values = values;
            this.expression = expression;
        }

        @Override
        void prepare(BatchView input, int stop) {
            readValues();
        }

        @Override
        RuntimeException failure(int row) {
            return row == values.rowCount ? values.error.buildException() : super.failure(row);
        }

        final void readValues() {
            values.state.publish(expression, values.rowCount, column);
            // a failure of the evaluation fails its row whatever reads the row, see isValueError
            read(column, values.rowCount);
        }

        @Override
        SymbolTable symbols() {
            return values.state.getSymbolTable(expression);
        }
    }

    /**
     * An argument that the Rust expression engine computes with a program of its own, for every row of a batch.
     */
    private static class NativeOwnArgument extends NativeArgument {

        /**
         * Takes {@code values}.
         */
        NativeOwnArgument(int type, NativeValues values) {
            super(type, values, 0);
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(release(null), values);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        long getComputedBytes() {
            return values.getVariableBytes();
        }

        @Override
        boolean hasComputedVariableSize() {
            return values.isVariableSize;
        }

        @Override
        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            values.open(symbols, context);
        }

        @Override
        void prepare(BatchView input, int stop) {
            values.evaluate(input, stop);
            readValues();
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            return super.release(values.release(failure));
        }
    }

    /**
     * An argument that the Rust expression engine computes for the rows a demand pass lists, see
     * {@link AggregateArguments#computeDemanded}.
     */
    private static final class NativeDemandedArgument extends NativeOwnArgument {
        // the view of the rows the pass lists
        private final BatchView demanded;
        private final LongList mappingKeys = new LongList();
        // the position in the listed rows of the value that fails first, or their count
        private int failedPosition;
        private BatchView input;

        NativeDemandedArgument(int type, NativeValues values, int columnCount) {
            super(type, values);
            this.demanded = new BatchView(columnCount);
        }

        @Override
        public void close() {
            Throwable failure = null;
            try {
                super.close();
            } catch (Throwable th) {
                failure = th;
            }
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, demanded));
        }

        int computeDemanded(int count) {
            errorRow = firstErrorRow = Integer.MAX_VALUE;
            if (count == 0) {
                return 0;
            }
            final BatchMapping rows = demanded.getIntList(0);
            rows.setPos(count);
            BatchView selected = input;
            // the pass lists each row once, in the order of the input
            if (count != input.getRowCount()) {
                BatchFilter.select(input, rows, demanded, mappingKeys);
                selected = demanded;
            }
            values.evaluate(selected, count);
            // a failure of the computation fails its row, as does an error of a value
            readValues();
            failedPosition = errorRow;
            errorRow = firstErrorRow = failedPosition < count ? rows.get(failedPosition) : Integer.MAX_VALUE;
            return failedPosition;
        }

        long demandedRows() {
            final BatchMapping rows = demanded.getIntList(0);
            rows.clear();
            rows.ensureCapacity(BatchRuntime.BATCH_ROW_COUNT);
            return rows.getAddress();
        }

        @Override
        RuntimeException failure(int row) {
            // a value is at its position in the listed rows
            return super.failure(failedPosition);
        }

        @Override
        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            demanded.open(context.getMemoryTracker());
        }

        @Override
        void prepare(BatchView input, int stop) {
            // the pass lists the rows to compute
            this.input = input;
            errorRow = firstErrorRow = Integer.MAX_VALUE;
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            input = null;
            return super.release(demanded.release(failure));
        }
    }

    /** The SQL literal NULL in the type of its aggregate's getter. An absent input column holds these same NULLs. */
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

    /** A boolean whose function runs at a row only when its group's earlier values demand it. */
    private static final class OrderedBoolean extends Argument {
        private final Function function;
        private final BatchRecord record = new BatchRecord();

        /**
         * Takes {@code function}.
         */
        OrderedBoolean(Function function) {
            super(ColumnType.BOOLEAN);
            this.function = function;
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeBestEffort(release(null), function);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
        }

        boolean get(int row) {
            record.setRow(row);
            return function.getBool(record);
        }

        @Override
        void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            super.open(symbols, context);
            function.init(symbols, context);
        }

        @Override
        void prepare(BatchView input, int stop) {
            record.of(input);
            errorRow = firstErrorRow = stop;
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            if (isOpen()) {
                failure = Function.cursorClosed(failure, function);
            }
            record.of(null);
            return super.release(failure);
        }
    }

    /** Whether an aggregate that reads {@code target} parses the text of an argument of type {@code source}. */
    static boolean parsesText(int source, int target) {
        if (ColumnType.isTimestamp(target)) {
            return ColumnType.isVarcharOrString(source) || ColumnType.isSymbol(source);
        }
        return ColumnType.isVarcharOrString(source) && (target == ColumnType.DOUBLE || target == ColumnType.LONG);
    }
}
