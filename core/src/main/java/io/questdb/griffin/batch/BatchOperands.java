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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.bool.InTimestampIntervalFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The fixed-width readers of the operands an expression reads, one per {@link OperandSource}: {@link Column} for a
 * column of the input, {@link Constant} for a row-independent value, {@link FunctionInput} for a value a function
 * computes; a kernel operand is the kernel itself. {@link FunctionInput} is also the function the readers of the other
 * value classes read, see {@link BatchWideInput}, and {@link FunctionResult} writes the values no kernel family holds.
 */
final class BatchOperands {
    private BatchOperands() {
    }

    /**
     * An operand the expression computes, which {@link #forBatch} writes ahead of its consumer into a column of its own
     * for a kernel that reads it for all the rows of a batch, see {@link BatchExpressionCompiler#bulkOperand}.
     */
    static final class BufferedOperand implements FixedWidthKernel, BatchKernel.Bound, BatchKernel.State {
        private final BatchView buffer = new BatchView(1);
        private final Column column;
        private final BatchExpression owner;
        private final FixedWidthKernel source;
        private final int type;
        private int validRows;

        BufferedOperand(BatchExpression owner, FixedWidthKernel source, int type) {
            this.owner = owner;
            this.source = source;
            this.type = type;
            column = new Column(0, type);
        }

        @Override
        public void bind(BatchView input) {
            validRows = 0;
        }

        @Override
        public void close() {
            buffer.close();
        }

        @Override
        public @Nullable ColumnView column(int expectedType) {
            return source.column(expectedType);
        }

        @Override
        public void cursorClosed() {
            cursorClosed(false);
        }

        @Override
        public void cursorClosed(boolean retainScratch) {
            validRows = 0;
            column.release();
            buffer.release(retainScratch);
        }

        @Override
        public void filterSelected(DirectIntList rows, long from) {
            source.filterSelected(rows, from);
        }

        @Override
        public FixedWidthKernel forBatch(int count) {
            if (count <= 0 || !owner.canPrepareOperands()) {
                return source;
            }
            if (count <= validRows) {
                return column;
            }
            final FixedWidthKernel input = source.forBatch(count);
            if (input.isConstant() || input.column(type) != null) {
                return input;
            }
            final ColumnBuffer output = buffer.getBuffer(0, type, count);
            output.clear();
            input.writeFixed(type, count, output.appendFixedRows(count));
            output.publish(buffer.getColumn(0), null);
            column.bind(buffer);
            validRows = count;
            return column;
        }

        @Override
        public long get(int row) {
            return source.get(row);
        }

        @Override
        public boolean isConstant() {
            return source.isConstant();
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            buffer.open(context.getMemoryTracker());
        }

        @Override
        public void select(int count, DirectIntList matches) {
            source.select(count, matches);
        }

        @Override
        public void writeFixed(int type, int count, long output) {
            source.writeFixed(type, count, output);
        }
    }

    /**
     * Reads a fixed-width column of the input, one endpoint of an INTERVAL column, or a field of a RECORD column.
     * {@link #bind} picks, once per batch, how the batch holds the column: flat, which the generated kernels read
     * densely through {@link #flatAddress}; mapped through the view's rows; the rows of a RECORD column's fields; or
     * absent, which reads NULL.
     */
    static final class Column implements FixedWidthKernel, BatchKernel.Bound {
        private static final int ABSENT = 0;
        private static final int FIELDS = 1;
        private static final int FLAT = 2;
        private static final int MAPPED = 3;
        // the reader of the field of a RECORD column, over the batch of the column's fields
        private final @Nullable Column field;
        private final int index;
        private final long nullValue;
        // the endpoint of an INTERVAL column: 0 for its start, Long.BYTES for its end
        private final int offset;
        private final int shift;
        private final int type;
        private int access;
        private long data;
        private long flat;
        private ColumnView view;

        Column(int index, int type) {
            this(index, type, 0, null);
        }

        private Column(int index, int type, int offset, @Nullable Column field) {
            this.index = index;
            this.type = type;
            this.offset = offset;
            this.field = field;
            this.shift = ColumnType.pow2SizeOf(type);
            this.nullValue = type == ColumnType.INTERVAL ? Numbers.LONG_NULL : FixedBits.nullOf(type);
        }

        /** The start, or with {@code end} the end, of each interval of an INTERVAL column. */
        static Column endpoint(int index, boolean end) {
            return new Column(index, ColumnType.INTERVAL, end ? Long.BYTES : 0, null);
        }

        /** The INT field {@code field} of each record of a RECORD column. */
        static Column field(int index, int field) {
            return new Column(index, ColumnType.INT, 0, new Column(field, ColumnType.INT));
        }

        @Override
        public void bind(BatchView input) {
            // no reader of a column binds the rows of a deferred projection, see BatchExpression#bind
            assert input.deferredProjection == null;
            view = input.getColumn(index);
            if (field != null) {
                final BatchView fields = view.getRecordFields();
                if (fields != null) {
                    field.bind(fields);
                }
                access = FIELDS;
            } else {
                assert view.getLayout() == ColumnView.LAYOUT_ABSENT || view.getLayout() == ColumnView.LAYOUT_FIXED;
                data = view.getDataAddress();
                flat = view.contiguousAddress(shift);
                access = flat != 0 ? FLAT : data != 0 ? MAPPED : ABSENT;
            }
        }

        @Override
        public @Nullable ColumnView column(int expectedType) {
            return type == expectedType && offset == 0 && shift <= 3 && (access == FLAT || access == MAPPED) && !view.hasRowErrors() ? view : null;
        }

        @Override
        public long flatAddress(int expectedType) {
            return access == FLAT && type == expectedType && offset == 0 && shift <= 3 ? flat : 0;
        }

        @Override
        public long get(int row) {
            return switch (access) {
                case FLAT -> read(flat + ((long) row << shift));
                case MAPPED -> read(data + (view.physicalRow(row) << shift));
                case FIELDS -> {
                    final int fieldRow = view.recordIndex(row);
                    yield fieldRow < 0 ? field.nullValue : field.get(fieldRow);
                }
                default -> nullValue;
            };
        }

        @Override
        public void release() {
            access = ABSENT;
            data = 0;
            flat = 0;
            view = null;
            if (field != null) {
                field.release();
            }
        }

        private long read(long address) {
            return switch (shift) {
                case 0 -> type == ColumnType.BOOLEAN ? (Unsafe.getByte(address) == 1 ? 1 : 0) : Unsafe.getByte(address);
                case 1 -> type == ColumnType.CHAR ? (int) Unsafe.getChar(address) : Unsafe.getShort(address);
                case 2 -> Unsafe.getInt(address);
                default -> Unsafe.getLong(address + offset);
            };
        }

    }

    /**
     * A row-independent value: a constant the compile reads, or a value that a part reads once when the expression
     * opens, such as a bind variable.
     */
    static class Constant implements FixedWidthKernel {
        protected long value;

        Constant(long value) {
            this.value = value;
        }

        @Override
        public long get(int row) {
            return value;
        }

        @Override
        public boolean isConstant() {
            return true;
        }
    }

    /**
     * Reads, for each row, the function the compiler instantiates for an expression: an operand of source
     * {@link OperandSource#FUNCTION}, the function of an extension's call, see
     * {@link BatchExpressionCompiler#functionValue()}, an argument a part prepares from (see
     * {@link BatchExpressionCompiler#prepare}), and a value no row changes of a class that has no reader of its own.
     */
    static final class FunctionInput implements FixedWidthKernel, BatchKernel.Bound, BatchKernel.State {
        private final boolean isRewound;
        // a function that reads no column reads no record, so a value folded at open, before any batch is bound, evaluates it
        private final boolean isRowIndependent;
        private final BatchExpression owner;
        private final int type;
        BatchExpression child;
        int currentRow;
        // the expression of the function the compiler instantiates at the end of the compile
        BoundExpression expression;
        boolean fold;
        Function function;
        int intervalTimestampType;
        // the function is an extension's own, built over the arguments the expression computes
        boolean isCall;

        FunctionInput(BatchExpression owner, BoundExpression expression, boolean isRowIndependent) {
            this.owner = owner;
            this.expression = expression;
            this.type = expression.getDataType();
            this.isRowIndependent = isRowIndependent;
            this.isRewound = expression instanceof FunctionExpression || expression instanceof CursorExpression;
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            // a NULL reads as the NULL of the column's type
            if (output.getType() != type && type != ColumnType.NULL) {
                FixedWidthKernel.super.append(row, output);
            } else if (child != null && function instanceof BatchFunctionArgument.Typed) {
                child.append(row, output);
            } else {
                output.append(function, record(row));
            }
        }

        @Override
        public void bind(BatchView input) {
            if (child != null) {
                child.bind(input);
            }
        }

        @Override
        public void close() {
            function = Misc.free(function);
        }

        @Override
        public void cursorClosed() {
            function.cursorClosed();
        }

        @Override
        public long get(int row) {
            if (child != null && child.isFixedWidth() && function instanceof BatchFunctionArgument.Typed) {
                return child.get(row);
            }
            return FixedBits.read(function, record(row), type);
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
            if (intervalTimestampType == 0) {
                function.init(input, context);
            } else {
                InTimestampIntervalFunctionFactory.initInterval(function, input, context, intervalTimestampType);
            }
        }

        @Override
        public void toTop() {
            if (isRewound) {
                function.toTop();
            }
        }

        Record record(int row) {
            currentRow = row;
            return isRowIndependent ? null : owner.record(row);
        }
    }

    /**
     * A value of a type no kernel family holds, a text[], a RECORD or a regclass, which a function computes for each row
     * and the column of its type writes from the function.
     */
    static final class FunctionResult implements BatchKernel {
        private final FunctionInput function;

        FunctionResult(FunctionInput function) {
            this.function = function;
        }

        @Override
        public void append(int row, ColumnBuffer output) {
            function.append(row, output);
        }
    }

    /** The value of a bind variable of {@code type}, which the expression reads when it opens. */
    static final class Parameter extends Constant implements RowIndependentValue {
        private final int type;

        Parameter(int type) {
            super(0);
            this.type = type;
        }

        @Override
        public void read(Function value) {
            this.value = FixedBits.read(value, null, type);
        }
    }
}
