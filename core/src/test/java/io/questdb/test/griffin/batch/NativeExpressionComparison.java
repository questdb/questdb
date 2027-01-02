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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.expr.NativeBindings;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.expr.NativeExecutionValues;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.NativeLoweringScope;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.expr.NativeSymbolTable;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

import java.util.Set;
import java.util.TreeSet;

/**
 * Compares the Rust expression engine with the functions of the LEGACY query engine, row by row: the values, the errors
 * of the rows and the error that opening the expression raises. LEGACY runs a projection of a source, and the engine
 * runs the expressions the binder made of it, lowered as a consumer would, over the batches of the source. A comparison
 * records what it saw, so that a test can tell that it compared what it means to.
 */
final class NativeExpressionComparison {
    private final String columns;
    private final SqlExecutionContext context;
    private final Set<String> messages = new TreeSet<>();
    private final Set<String> operations = new TreeSet<>();
    private final String source;
    private final Set<String> uncompiled = new TreeSet<>();
    private long cellCount;
    private int expressionCount;
    private long failureCount;
    // whether a BETWEEN may leave a bound unread that LEGACY fails to read
    private boolean hasLazyBounds;
    private boolean hasPositions = true;
    // whether the engine took the rows of the last batch one after another
    private boolean isByRow;
    // whether a row's value depends on the rows before it, so that the engine evaluates each row once and in order
    private boolean isOrdered;
    private DirectArray lateArray;
    private String rowKey;
    private int ulps;

    /**
     * Compares projections of the columns {@code columns}, a list of names, of {@code source}, a table or a sub-query
     * in parentheses.
     */
    NativeExpressionComparison(SqlExecutionContext context, String columns, String source) {
        this.context = context;
        this.columns = columns;
        this.source = source;
    }

    /**
     * Checks that the comparisons saw each of the errors {@code expected}, texts whose numbers read N.
     */
    void assertMessages(String... expected) {
        for (String message : expected) {
            Assert.assertTrue(message + " in " + messages, messages.contains(message));
        }
    }

    /**
     * Checks that the expressions compared hold each of the operations {@code names}.
     */
    void assertOperations(String... names) {
        for (String name : names) {
            Assert.assertTrue(name + " in " + operations, operations.contains(name));
        }
    }

    /**
     * Checks that {@code expression} has {@code values}, one per row of the source, as {@link #message} and the values of
     * a BOOLEAN or an integer print.
     */
    void assertValues(String expression, String... values) throws Exception {
        final ObjList<ObjList<String>> expected = new ObjList<>();
        expected.add(new ObjList<>(values));
        compare(expression, expected);
    }

    void compare(String projection) throws Exception {
        compare(projection, false);
    }

    /**
     * Compares the expressions in one statement, or, when one of them fails the statement as a whole, each in its own.
     */
    void compare(String... expressions) throws Exception {
        final StringBuilder projection = new StringBuilder();
        for (int i = 0; i < expressions.length; i++) {
            projection.append(i > 0 ? ", " : "").append(expressions[i]).append(" value_").append(i);
        }
        if (!compare(projection.toString(), expressions.length > 1)) {
            for (String expression : expressions) {
                compare(expression, false);
            }
        }
    }

    /**
     * Compares {@code projection} with {@code expected}, one list of values per expression: texts as {@link #message}
     * and the values of a BOOLEAN or an integer print.
     */
    void compare(String projection, ObjList<ObjList<String>> expected) throws Exception {
        try (NativeProjection projected = new NativeProjection()) {
            plan(projection, projected);
            evaluate(projected, projection, expected, null);
        }
    }

    /**
     * Compares a projection that the batch engine rejects as it compiles its kernels, and the lowering with the same
     * {@code message} at {@code position}.
     */
    void compareRejected(String projection, int position, String message) throws Exception {
        try (NativeProjection projected = new NativeProjection()) {
            plan(projection, projected);
            Assert.fail(projection);
        } catch (Exception e) {
            TestUtils.assertContains(message(e), " [" + position + "] " + message);
        }
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.assertContains(readRows("SELECT " + projection + " FROM " + source, false, new ObjList<>()), " [" + position + "] " + message);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Compares {@code projection} with the rows of {@code reference}, a projection of the same source, where LEGACY's
     * functions are at fault for {@code projection} itself. A failure at another position is the same failure.
     */
    void compareWith(String projection, String reference) throws Exception {
        final boolean isPositioned = hasPositions;
        hasPositions = false;
        try (NativeProjection projected = new NativeProjection()) {
            plan(projection, projected);
            final ObjList<ObjList<String>> expected = new ObjList<>();
            final String failure = readRows(reference, projected.isGrouped, false, expected);
            if (failure != null) {
                throw new AssertionError(reference + ", " + failure);
            }
            evaluate(projected, projection, expected, null);
        } finally {
            hasPositions = isPositioned;
        }
    }

    int expressionCount() {
        return expressionCount;
    }

    /**
     * The cells, and the statements, that failed in both engines.
     */
    long failureCount() {
        return failureCount;
    }

    /**
     * Names a column that numbers the rows of the source from 0 on. A row that fails its statement as a whole, rather
     * than its own cells, then compares in a statement of its own, as every other row does.
     */
    NativeExpressionComparison keyed(String column) {
        rowKey = column;
        return this;
    }

    /**
     * See {@link NativeExpressions#isByRow}, of the last batch.
     */
    boolean isByRow() {
        return isByRow;
    }

    NativeExpressionComparison ordered() {
        isOrdered = true;
        return this;
    }

    /**
     * The expressions that failed to compile before the engine saw them.
     */
    Set<String> uncompiled() {
        return uncompiled;
    }

    @Override
    public String toString() {
        return expressionCount + " expressions, " + cellCount + " cells, " + failureCount + " failures; operations " + operations
                + ", not compiled " + uncompiled;
    }

    /**
     * The variable {@code $1} has no value until a statement compiled, which thus does not know its type, and then
     * {@code array}.
     */
    NativeExpressionComparison withLateArray(DirectArray array) {
        lateArray = array;
        return this;
    }

    /**
     * A BETWEEN reads a bound only where the operands before it leave the result open. LEGACY's functions read all of
     * them, and fail where such a bound does.
     */
    NativeExpressionComparison withLazyBounds() {
        hasLazyBounds = true;
        return this;
    }

    /**
     * Values of type DOUBLE may differ by {@code ulps} units in the last place.
     */
    NativeExpressionComparison withUlps(int ulps) {
        this.ulps = ulps;
        return this;
    }

    /**
     * Writes the descriptor of {@code view}, a column of {@code type}, with the mapping of the view.
     */
    static void describe(long desc, ColumnView view, int type) {
        Unsafe.setMemory(desc, NativeExpressions.COLUMN_DESC_SIZE, (byte) 0);
        Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, view.getLayout());
        Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, type);
        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_DATA_OFFSET, view.getDataAddress());
        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, view.getDataSize());
        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_AUX_OFFSET, view.getAuxAddress());
        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET, view.getAuxSize());
        Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, view.getIdentityStart());
        Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, view.getIdentityStep());
    }

    private static ObjList<BoundExpression> expressions(LogicalPlan plan) {
        return plan instanceof GroupingPlan grouping ? grouping.getGroupingExpressions() : ((ProjectPlan) plan).getExpressions();
    }

    /**
     * The topmost projection of the statement, which computes its values, or the grouping below it that computes them as
     * its keys: a statement whose function has the name of an aggregate too groups by the function.
     */
    private static LogicalPlan findProjection(LogicalPlan plan) {
        if (plan instanceof GroupingPlan grouping && !isNaming(grouping.getGroupingExpressions())) {
            return plan;
        }
        if (plan instanceof ProjectPlan) {
            return plan.inputAt(0) instanceof GroupingPlan grouping && !isNaming(grouping.getGroupingExpressions()) ? grouping : plan;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan projection = findProjection(plan.inputAt(i));
            if (projection != null) {
                return projection;
            }
        }
        return null;
    }

    private static boolean hasExpressionSubqueryJoin(LogicalPlan plan) {
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> joinInputs = join.getInputs();
            for (int i = 0, n = joinInputs.size(); i < n; i++) {
                if (joinInputs.getQuick(i).isExpressionSubquery()) {
                    return true;
                }
            }
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            if (hasExpressionSubqueryJoin(plan.inputAt(i))) {
                return true;
            }
        }
        return false;
    }

    private static String hex(long... words) {
        final StringSink sink = new StringSink();
        for (long word : words) {
            for (int i = 60; i >= 0; i -= 4) {
                sink.put(Character.forDigit((int) (word >>> i) & 0xF, 16));
            }
        }
        return sink.toString();
    }

    /**
     * Whether {@code e} is an error of a statement or a cell, and not one of the test.
     */
    private static boolean isFailure(Exception e) {
        return e instanceof FlyweightMessageContainer || e instanceof ArithmeticException;
    }

    private static boolean isNaming(ObjList<BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (!(expressions.getQuick(i) instanceof ColumnExpression)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The text of a cell that fails with {@code e}.
     */
    static String message(Throwable e) {
        final StringSink sink = new StringSink();
        sink.put("error: ").put(e.getClass().getSimpleName()).put(' ');
        if (e instanceof FlyweightMessageContainer container) {
            sink.put('[').put(container.getPosition()).put("] ").put(container.getFlyweightMessage());
        } else {
            sink.put(e.getMessage());
        }
        return sink.toString();
    }

    /**
     * The value of column {@code column} of {@code record}, or the error that reading it raises.
     */
    static String read(Record record, int column, int type) {
        try {
            return switch (ColumnType.tagOf(type)) {
                case ColumnType.NULL -> "null";
                case ColumnType.BOOLEAN -> record.getBool(column) ? "true" : "false";
                case ColumnType.BYTE -> Long.toString(record.getByte(column));
                case ColumnType.SHORT -> Long.toString(record.getShort(column));
                case ColumnType.CHAR -> Long.toString(record.getChar(column));
                case ColumnType.INT -> Long.toString(record.getInt(column));
                case ColumnType.IPv4 -> Long.toString(record.getIPv4(column));
                case ColumnType.LONG -> Long.toString(record.getLong(column));
                case ColumnType.DATE -> Long.toString(record.getDate(column));
                case ColumnType.TIMESTAMP -> Long.toString(record.getTimestamp(column));
                case ColumnType.FLOAT -> Float.toString(record.getFloat(column));
                case ColumnType.DOUBLE -> Double.toString(record.getDouble(column));
                case ColumnType.GEOBYTE -> Long.toString(record.getGeoByte(column));
                case ColumnType.GEOSHORT -> Long.toString(record.getGeoShort(column));
                case ColumnType.GEOINT -> Long.toString(record.getGeoInt(column));
                case ColumnType.GEOLONG -> Long.toString(record.getGeoLong(column));
                case ColumnType.DECIMAL8 -> Long.toString(record.getDecimal8(column));
                case ColumnType.DECIMAL16 -> Long.toString(record.getDecimal16(column));
                case ColumnType.DECIMAL32 -> Long.toString(record.getDecimal32(column));
                case ColumnType.DECIMAL64 -> Long.toString(record.getDecimal64(column));
                case ColumnType.DECIMAL128 -> {
                    final Decimal128 value = new Decimal128();
                    record.getDecimal128(column, value);
                    yield hex(value.getHigh(), value.getLow());
                }
                case ColumnType.DECIMAL256 -> {
                    final Decimal256 value = new Decimal256();
                    record.getDecimal256(column, value);
                    yield hex(value.getHh(), value.getHl(), value.getLh(), value.getLl());
                }
                case ColumnType.UUID, ColumnType.LONG128 ->
                        hex(record.getLong128Lo(column), record.getLong128Hi(column));
                case ColumnType.INTERVAL -> {
                    final Interval value = record.getInterval(column);
                    yield hex(value.getLo(), value.getHi());
                }
                case ColumnType.LONG256 -> {
                    final Long256 value = record.getLong256A(column);
                    yield hex(value.getLong0(), value.getLong1(), value.getLong2(), value.getLong3());
                }
                case ColumnType.STRING -> show(record.getStrA(column));
                case ColumnType.SYMBOL -> show(record.getSymA(column));
                case ColumnType.VARCHAR -> show(record.getVarcharA(column));
                case ColumnType.BINARY -> show(record.getBin(column));
                case ColumnType.ARRAY -> show(record.getArray(column, type));
                default -> throw new AssertionError(ColumnType.nameOf(type));
            };
        } catch (RuntimeException e) {
            if (!isFailure(e)) {
                throw e;
            }
            return message(e);
        }
    }

    /**
     * Row {@code row} of the output at {@code output}, read as {@link ColumnView} reads its layout.
     */
    static String readOutput(long output, int row, int type) {
        final int layout = Unsafe.getInt(output + NativeExpressions.OUTPUT_DESC_LAYOUT_OFFSET);
        final long data = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_DATA_OFFSET);
        final long dataSize = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_DATA_SIZE_OFFSET);
        final long aux = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_AUX_OFFSET);
        final long auxSize = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_AUX_SIZE_OFFSET);
        final long value = data + (long) row * Math.max(ColumnType.sizeOf(type), 0);
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> "null";
            case ColumnType.BOOLEAN -> Unsafe.getByte(value) == 1 ? "true" : "false";
            case ColumnType.BYTE, ColumnType.GEOBYTE, ColumnType.DECIMAL8 -> Long.toString(Unsafe.getByte(value));
            case ColumnType.SHORT, ColumnType.GEOSHORT, ColumnType.DECIMAL16 -> Long.toString(Unsafe.getShort(value));
            case ColumnType.CHAR -> Long.toString(Unsafe.getChar(value));
            case ColumnType.INT, ColumnType.IPv4, ColumnType.GEOINT, ColumnType.DECIMAL32 ->
                    Long.toString(Unsafe.getInt(value));
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.GEOLONG, ColumnType.DECIMAL64 ->
                    Long.toString(Unsafe.getLong(value));
            case ColumnType.FLOAT -> Float.toString(Unsafe.getFloat(value));
            case ColumnType.DOUBLE -> Double.toString(Unsafe.getDouble(value));
            case ColumnType.DECIMAL128, ColumnType.UUID, ColumnType.LONG128, ColumnType.INTERVAL ->
                    hex(Unsafe.getLong(value), Unsafe.getLong(value + 8));
            case ColumnType.DECIMAL256, ColumnType.LONG256 ->
                    hex(Unsafe.getLong(value), Unsafe.getLong(value + 8), Unsafe.getLong(value + 16), Unsafe.getLong(value + 24));
            case ColumnType.SYMBOL ->
                    show(new NativeSymbolTable().of(Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_SYMBOLS_OFFSET))
                            .valueOf(Unsafe.getInt(value)));
            case ColumnType.VARCHAR -> {
                Assert.assertEquals(NativeExpressions.LAYOUT_VARCHAR_SLICE, layout);
                yield show(VarcharTypeDriver.getSliceValue(aux, row, new Utf8SplitString()));
            }
            case ColumnType.STRING -> {
                Assert.assertEquals(NativeExpressions.LAYOUT_STRING, layout);
                final long address = data + Unsafe.getLong(aux + (long) row * Long.BYTES);
                final int length = Unsafe.getInt(address);
                final StringSink sink = new StringSink();
                for (int i = 0; i < length; i++) {
                    sink.put(Unsafe.getChar(address + Integer.BYTES + (long) i * Character.BYTES));
                }
                yield show(length < 0 ? null : sink);
            }
            case ColumnType.BINARY -> {
                Assert.assertEquals(NativeExpressions.LAYOUT_BINARY, layout);
                final long address = data + Unsafe.getLong(aux + (long) row * Long.BYTES);
                final long length = Unsafe.getLong(address);
                yield show(length < 0 ? null : new BinarySequence() {
                    @Override
                    public byte byteAt(long index) {
                        return Unsafe.getByte(address + Long.BYTES + index);
                    }

                    @Override
                    public long length() {
                        return length;
                    }
                });
            }
            case ColumnType.ARRAY -> {
                Assert.assertEquals(NativeExpressions.LAYOUT_ARRAY, layout);
                // the reserved word of an entry holds the type of the value, which may have fewer dimensions
                final int valueType = Unsafe.getInt(aux + (long) row * 16 + 12);
                yield show(new BorrowedArray().of(valueType != 0 ? valueType : type, aux, aux + auxSize, data, data + dataSize, row));
            }
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    private static String show(CharSequence text) {
        if (text == null) {
            return "null";
        }
        // printable, except for a lone surrogate
        final StringSink sink = new StringSink();
        sink.put('\'');
        for (int i = 0, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (c < ' ' || c > '~') {
                sink.put("\\u").put(Integer.toHexString(c));
            } else {
                sink.put(c);
            }
        }
        return sink.put('\'').toString();
    }

    private static String show(Utf8Sequence text) {
        if (text == null) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put('"');
        for (int i = 0, n = text.size(); i < n; i++) {
            final int b = text.byteAt(i) & 0xFF;
            if (b < ' ' || b > '~') {
                sink.put("\\x").put(Integer.toHexString(b));
            } else {
                sink.put((char) b);
            }
        }
        return sink.put('"').toString();
    }

    private static String show(BinarySequence bytes) {
        if (bytes == null) {
            return "null";
        }
        final StringSink sink = new StringSink();
        for (long i = 0, n = bytes.length(); i < n; i++) {
            sink.put(Integer.toHexString(bytes.byteAt(i) & 0xFF)).put(' ');
        }
        return sink.toString();
    }

    private static String show(ArrayView array) {
        if (array == null || array.isNull()) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(ColumnType.nameOf(array.getType()));
        final int dims = array.getDimCount();
        int count = 1;
        for (int i = 0; i < dims; i++) {
            sink.put(i > 0 ? 'x' : ' ').put(array.getDimLen(i));
            count *= array.getDimLen(i);
        }
        for (int i = 0; i < count; i++) {
            // the place of element i in row-major order through the strides
            int flat = 0;
            int rest = i;
            for (int dim = dims - 1; dim >= 0; dim--) {
                flat += rest % array.getDimLen(dim) * array.getStride(dim);
                rest /= array.getDimLen(dim);
            }
            sink.put(' ').put(array.getDouble(flat));
        }
        return sink.toString();
    }

    /**
     * The text of a cell, without the position when it is an error.
     */
    private static String withoutClass(String text) {
        return text.replaceFirst("^error: \\w+ ", "error: ");
    }

    private static String withoutPosition(String text) {
        return text.replaceFirst("^(error: \\w+) \\[-?\\d+] ", "$1 ");
    }

    /**
     * Compares the rows {@code mapped} of the batch that starts at {@code firstRow}. With {@code rowFailure}, the error
     * that opening raises in the batch engine for the value of a variable, the engine fails each row that uses it.
     */
    private void assertRows(NativeProjection projected, String where, int[] mapped, int firstRow, ObjList<ObjList<String>> expected, String rowFailure) {
        final long state = projected.state;
        final IntList types = projected.types;
        final long errors = NativeExpressions.errors(state);
        final ObjList<ObjList<String>> failed = new ObjList<>();
        for (int root = 0, n = types.size(); root < n; root++) {
            failed.add(new ObjList<>());
            failed.getQuick(root).setPos(mapped.length);
        }
        for (int i = 0, n = NativeExpressions.errorCount(state); i < n; i++) {
            final long error = errors + (long) i * NativeExpressions.CELL_ERROR_SIZE;
            final ObjList<String> cells = failed.getQuick(Unsafe.getShort(error + NativeExpressions.CELL_ERROR_ROOT_OFFSET));
            final int row = Unsafe.getInt(error + NativeExpressions.CELL_ERROR_ROW_OFFSET);
            Assert.assertNull(where + ", two failures of a cell", cells.getQuick(row));
            final String message = message(NativeExpressions.cellError(error));
            cells.setQuick(row, message);
            recordFailure(message);
        }
        cellCount += (long) mapped.length * types.size();
        for (int root = 0, n = types.size(); root < n; root++) {
            final int type = types.getQuick(root);
            final long output = NativeExpressions.outputs(state) + (long) root * NativeExpressions.OUTPUT_DESC_SIZE;
            final int outputRows = Unsafe.getInt(output + NativeExpressions.OUTPUT_DESC_ROWS_OFFSET);
            Assert.assertTrue(where, outputRows == mapped.length || outputRows == 1);
            int passed = 0;
            for (int row = 0; row < mapped.length; row++) {
                final String error = failed.getQuick(root).getQuick(row);
                if (rowFailure != null && error == null) {
                    // the row has a NULL beside the variable
                    passed++;
                    continue;
                }
                final String actual = error != null ? error : readOutput(output, outputRows == 1 ? 0 : row, type);
                if (rowFailure != null) {
                    // the class tells an error of opening from that of a row
                    Assert.assertEquals(where, withoutClass(rowFailure), withoutClass(actual));
                    continue;
                }
                final String value = expected.getQuick(root).getQuick(firstRow + mapped[row]);
                if (!isSame(value, actual, type) && !isUnreadBound(value, actual, projected.unreadBounds.getQuick(root))) {
                    Assert.assertEquals(where + ", expression " + root + ", row " + (firstRow + mapped[row]), value, actual);
                }
            }
            Assert.assertTrue(where + ", passed " + passed, outputRows == 1 || mapped.length < 100 || passed * 4 < mapped.length);
        }
    }

    /**
     * Compares the projection; false when its statement fails as a whole and {@code isSplittable}.
     */
    private boolean compare(String projection, boolean isSplittable) throws Exception {
        try (NativeProjection projected = new NativeProjection()) {
            Exception actual = null;
            try {
                plan(projection, projected);
            } catch (Exception e) {
                if (!isFailure(e)) {
                    throw e;
                }
                actual = e;
            }
            if (isSplittable && (actual != null || projected.isGrouped)) {
                return false;
            }
            final Rnd random = new Rnd(4, 17);
            context.setRandom(random);
            final ObjList<ObjList<String>> expected = new ObjList<>();
            final String failure = readRows(projection, projected.isGrouped, isSplittable, expected);
            if (isSplittable && failure != null) {
                return false;
            }
            if (failure != null && actual == null) {
                // the batch engine fails the statement for a value of the execution, which fails the engine as it opens, or
                // each row that uses the value
                final long failures = failureCount;
                try {
                    evaluate(projected, projection, expected, failure);
                } catch (Exception e) {
                    if (!isFailure(e)) {
                        throw e;
                    }
                    if (!withoutClass(message(e)).equals(withoutClass(failure))) {
                        throw new AssertionError(projection + ", expected: " + failure, e);
                    }
                    recordFailure(failure);
                }
                Assert.assertTrue(projection + " fails no row", failureCount > failures);
                return true;
            }
            if (actual == null) {
                final long seed0 = random.getSeed0();
                final long seed1 = random.getSeed1();
                context.setRandom(new Rnd(4, 17));
                try {
                    evaluate(projected, projection, expected, null);
                    if (isOrdered) {
                        Assert.assertEquals(projection, seed0, context.getRandom().getSeed0());
                        Assert.assertEquals(projection, seed1, context.getRandom().getSeed1());
                    }
                } catch (Exception e) {
                    if (!isFailure(e)) {
                        throw e;
                    }
                    actual = e;
                }
            }
            if (actual != null && !message(actual).equals(failure)) {
                throw new AssertionError(projection + ", expected: " + failure, actual);
            }
            if (failure != null) {
                recordFailure(failure);
            }
            return true;
        }
    }

    /**
     * Evaluates the projection, and compares each row with that of {@code expected}, one list per expression.
     */
    private void evaluate(NativeProjection projected, String projection, ObjList<ObjList<String>> expected, String rowFailure) throws Exception {
        Assert.assertNotNull(projection, projected.values);
        expressionCount += projected.types.size();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            // a second execution finds everything the first left
            for (int execution = 0; execution < (isOrdered ? 1 : 2); execution++) {
                try (RecordCursorFactory ownedFactory = projected.sourceFactory == null
                        ? context.getCairoEngine().select("SELECT " + columns + " FROM " + source, context)
                        : null) {
                    final RecordCursorFactory factory = projected.sourceFactory != null ? projected.sourceFactory : ownedFactory;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        projected.values.open(cursor, context);
                        projected.values.openState(projected.state);
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(projection, batch);
                        int row = 0;
                        try (ResultBatch.StagedRows rows = batch.new StagedRows(factory.getMetadata(), context.getMemoryTracker())) {
                            while (batch.ensureRows()) {
                                final int count = batch.remaining();
                                rows.prepare(count);
                                evaluate(projected, batch, rows, count, projection, row, expected, rowFailure);
                                row += count;
                                batch.skip(count);
                                rows.committed();
                            }
                        }
                        if (rowFailure == null && expected.size() > 0) {
                            Assert.assertEquals(projection, expected.getQuick(0).size(), row);
                        }
                    }
                }
                projected.release();
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Evaluates the batch in the mappings of a consumer, and compares each row with that of {@code expected}.
     */
    private void evaluate(NativeProjection projected, ResultBatch batch, ResultBatch.StagedRows staged, int rows, String projection, int firstRow,
                          ObjList<ObjList<String>> expected, String rowFailure) {
        final NativeBindings bindings = projected.bindings;
        final NativeExecutionValues values = projected.values;
        final int inputCount = projected.inputs.size();
        final int columnCount = inputCount + bindings.getFieldCount();
        final long size = (long) NativeExpressions.COLUMN_DESC_SIZE * Math.max(columnCount, 1);
        final long descs = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        final long indexes = Unsafe.malloc((long) columnCount * rows * Integer.BYTES + 1, MemoryTag.NATIVE_DEFAULT);
        try {
            final int[] mapped = new int[rows];
            final Rnd rnd = new Rnd(17, firstRow + 1);
            // the rows in order, backwards, in any order and with repeats, and one row for all: a few of them
            final int singles = Math.min(rows, 12);
            for (int mapping = -3; mapping < (isOrdered ? -2 : singles); mapping++) {
                final int single = mapping < 0 ? -1 : (int) ((long) mapping * rows / singles);
                for (int row = 0; row < rows; row++) {
                    mapped[row] = switch (mapping) {
                        case -3 -> row;
                        case -2 -> rows - 1 - row;
                        case -1 -> rnd.nextInt(rows);
                        default -> single;
                    };
                }
                for (int i = 0; i < columnCount; i++) {
                    final int column = projected.inputs.getQuick(i < inputCount ? i : bindings.getFieldColumn(i - inputCount));
                    final ColumnView dense = staged.denseColumn(column);
                    final ColumnView view = dense != null ? dense : batch.mappedColumn(column);
                    Assert.assertNotNull(source, view);
                    final long desc = descs + (long) i * NativeExpressions.COLUMN_DESC_SIZE;
                    if (i < inputCount) {
                        describe(desc, view, projected.inputTypes.getQuick(i));
                        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET,
                                projected.dictionaries.getQuick(i).describe(view, context.getMemoryTracker()));
                    } else {
                        values.describeField(i - inputCount, view, rows, desc);
                    }
                    final boolean isMapped = i < inputCount && dense == null;
                    if (mapping == -1 || isMapped) {
                        final int start = Unsafe.getInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET);
                        final long index = indexes + (long) i * rows * Integer.BYTES;
                        for (int row = 0; row < rows; row++) {
                            Unsafe.putInt(index + (long) row * Integer.BYTES,
                                    isMapped ? (int) view.physicalRow(mapped[row]) : start + mapped[row]);
                        }
                        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, index);
                    } else {
                        final long start = desc + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET;
                        Unsafe.putInt(start, Unsafe.getInt(start) + mapped[0]);
                        Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, mapping == -3 ? 1 : mapping == -2 ? -1 : 0);
                    }
                }
                values.evaluate(projected.state, descs, columnCount, rows);
                isByRow = NativeExpressions.isByRow(projected.state);
                assertRows(projected, projection + " mapping " + mapping, mapped, firstRow, expected, rowFailure);
            }
        } finally {
            Unsafe.free(indexes, (long) columnCount * rows * Integer.BYTES + 1, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(descs, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private boolean isSame(String expected, String actual, int type) {
        if (expected.equals(actual) || !hasPositions && withoutPosition(expected).equals(withoutPosition(actual))) {
            return true;
        }
        if (ulps == 0 || type != ColumnType.DOUBLE || expected.startsWith("error") || actual.startsWith("error")) {
            return false;
        }
        final double value = Double.parseDouble(expected);
        return Math.abs(value - Double.parseDouble(actual)) <= ulps * Math.ulp(value);
    }

    /**
     * Whether LEGACY failed for a bound that a BETWEEN with the result {@code unread}, or null, did not read.
     */
    private boolean isUnreadBound(String expected, String actual, String unread) {
        return hasLazyBounds && expected.startsWith("error: ") && actual.equals(unread);
    }

    /**
     * Lowers the projection of {@code projection} as a statement compiles.
     */
    private void plan(String projection, NativeProjection projected) throws Exception {
        final String sql = "SELECT " + projection + " FROM " + source;
        prepareCompile();
        context.setRandom(new Rnd(4, 17));
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (Compiler compiler = new Compiler(projected)) {
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // the keys of a grouping are not in the order of the columns
                for (int i = 0, n = projected.isGrouped ? 0 : projected.types.size(); i < n; i++) {
                    Assert.assertEquals(sql, ColumnType.nameOf(factory.getMetadata().getColumnType(i)), ColumnType.nameOf(projected.types.getQuick(i)));
                }
            }
            if (projected.hasUnmappedInputs) {
                try (SourceCompiler sourceCompiler = new SourceCompiler()) {
                    projected.sourceFactory = sourceCompiler.compile(sql, context).getRecordCursorFactory();
                }
            }
        } catch (Exception e) {
            if (isFailure(e) && projected.values != null) {
                // the batch engine rejects a constant that fails the engine as it opens, or each row
                return;
            }
            if (isFailure(e) && !projected.isPlanned) {
                uncompiled.add(projection + ": " + message(e));
            }
            throw e;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private void prepareCompile() {
        if (lateArray != null) {
            context.getBindVariableService().clear();
        }
    }

    /**
     * Reads the rows of {@code projection} into {@code result}, one list per column, and returns null, or the error that
     * the statement raises, which with {@code isSplittable} may be that of a row. With {@code isGrouped}, the statement
     * groups by the projection.
     */
    private String readRows(String projection, boolean isGrouped, boolean isSplittable, ObjList<ObjList<String>> result) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try {
            final String select = "SELECT " + projection + (isGrouped ? ", " + rowKey : "") + " FROM " + source;
            String failure = readRows(isGrouped ? select + " ORDER BY " + rowKey : select, isGrouped, result);
            if (failure == null || isSplittable || rowKey == null || result.size() == 0) {
                return failure;
            }
            // a row failed the statement: each row in its own statement
            final int columnCount = result.size();
            for (int i = 0; i < columnCount; i++) {
                result.getQuick(i).clear();
            }
            final ObjList<ObjList<String>> counted = new ObjList<>();
            Assert.assertNull(readRows("SELECT count() FROM " + source, false, counted));
            final ObjList<ObjList<String>> single = new ObjList<>();
            for (int row = 0, n = Integer.parseInt(counted.getQuick(0).getQuick(0)); row < n; row++) {
                single.clear();
                failure = readRows(select + " WHERE " + rowKey + " = " + row, isGrouped, single);
                for (int i = 0; i < columnCount; i++) {
                    result.getQuick(i).add(failure != null ? failure : single.getQuick(i).getQuick(0));
                }
            }
            return null;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * As above, for the statement {@code sql}, without its last column if it {@code hasKey}: an open one has columns.
     */
    private String readRows(String sql, boolean hasKey, ObjList<ObjList<String>> result) throws Exception {
        prepareCompile();
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            if (lateArray != null) {
                context.getBindVariableService().setArray(0, lateArray);
            }
            try (RecordCursor cursor = factory.getCursor(context)) {
                for (int i = 0, n = factory.getMetadata().getColumnCount() - (hasKey ? 1 : 0); i < n; i++) {
                    result.add(new ObjList<>());
                }
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    for (int i = 0, n = result.size(); i < n; i++) {
                        result.getQuick(i).add(read(record, i, factory.getMetadata().getColumnType(i)));
                    }
                }
            }
        } catch (Exception e) {
            if (!isFailure(e)) {
                throw e;
            }
            return message(e);
        }
        return null;
    }

    private void recordFailure(String message) {
        messages.add(withoutClass(withoutPosition(message)).replaceFirst("^error: ", "").replaceAll("-?[0-9]+", "N"));
        failureCount++;
    }

    /**
     * Hands the projection of a statement to the engine while the plan of the statement is at hand.
     */
    private class Compiler extends SqlCompilerImpl {
        private final NativeProjection target;

        private Compiler(NativeProjection target) {
            super(context.getCairoEngine());
            this.target = target;
        }

        @Override
        protected void beforeGeneration(LogicalPlan root, SqlExecutionContext executionContext) throws SqlException {
            final LogicalPlan plan = findProjection(root);
            if (plan != null && !target.isPlanned) {
                target.isPlanned = true;
                target.isGrouped = plan instanceof GroupingPlan;
                target.of(plan, new ObjList<>(columns.split(", ")), getFunctionInstantiatorForTesting(), executionContext);
            }
        }
    }

    /**
     * Generates the source input plan underneath the lowered projection when the optimiser lifted scalar subqueries
     * into a join whose columns are not a subset of {@link #columns}.
     */
    private class SourceCompiler extends SqlCompilerImpl {
        private SourceCompiler() {
            super(context.getCairoEngine());
        }

        @Override
        protected RecordCursorFactory generateSelectOneShot(
                QueryModel queryModel,
                Subquery subquery,
                SqlExecutionContext executionContext,
                boolean generateProgressLogger
        ) throws SqlException {
            if (subquery == null) {
                final LogicalPlan plan = findProjection(getPlanForTesting());
                if (plan != null) {
                    LogicalPlan input = plan.inputAt(0);
                    while (input instanceof ProjectPlan childProject && childProject.isCse()) {
                        input = childProject.getChild();
                    }
                    return generatePlan(input, executionContext);
                }
            }
            return super.generateSelectOneShot(queryModel, subquery, executionContext, generateProgressLogger);
        }
    }

    /**
     * The program of a projection, one state of it, and what an execution gives the state.
     */
    private class NativeProjection implements QuietCloseable {
        private final NativeBindings bindings = new NativeBindings();
        private final ObjList<NativeDictionary> dictionaries = new ObjList<>();
        private final IntList inputTypes = new IntList();
        // for each column the program reads, its number among the columns of the source
        private final IntList inputs = new IntList();
        private final IntList types = new IntList();
        // for each expression, the result of its BETWEEN, if it has one, that a bound does not change
        private final ObjList<String> unreadBounds = new ObjList<>();
        private boolean hasUnmappedInputs;
        private boolean isGrouped;
        private boolean isPlanned;
        private long program;
        private RecordCursorFactory sourceFactory;
        private long state;
        private NativeExecutionValues values;

        @Override
        public void close() {
            NativeExpressions.destroyState(state);
            NativeExpressions.destroyProgram(program);
            Misc.free(values);
            Misc.free(sourceFactory);
            Misc.freeObjList(dictionaries);
        }

        void of(LogicalPlan plan, ObjList<CharSequence> columns, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
            // Unwind any intermediate CSE projections inserted by the batch optimiser so this
            // single-program harness lowers every expression directly over the source table columns.
            final ObjList<ProjectPlan> childProjects = new ObjList<>();
            LogicalPlan sourceInput = plan.inputAt(0);
            while (sourceInput instanceof ProjectPlan childProject && childProject.isCse()) {
                childProjects.add(childProject);
                sourceInput = childProject.getChild();
            }
            final OutputSchema input = sourceInput.getOutput();
            hasUnmappedInputs = hasExpressionSubqueryJoin(sourceInput);
            for (int i = 0, n = input.getColumnCount(); i < n; i++) {
                final int columnIndex = columns.indexOf(input.getColumnName(i).toString());
                if (columnIndex < 0) {
                    hasUnmappedInputs = true;
                }
                inputs.add(columnIndex);
                inputTypes.add(input.getColumnType(i));
                dictionaries.add(new NativeDictionary());
            }
            if (hasUnmappedInputs) {
                for (int i = 0, n = inputs.size(); i < n; i++) {
                    inputs.setQuick(i, i);
                }
            }
            final PlanNodePools pools = childProjects.size() > 0
                    ? new PlanNodePools(context.getCairoEngine().getConfiguration())
                    : null;
            final BoundExpressionRewriter rewriter = pools != null
                    ? new BoundExpressionRewriter(
                    context.getCairoEngine().getConfiguration(),
                    context.getCairoEngine().getFunctionFactoryCache(),
                    pools,
                    new ObjList<>(),
                    new IntList()
            ) : null;
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT);
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                final NativeLoweringScope scope = new NativeLoweringScope(input, writer, bindings, instantiator, context);
                final ObjList<BoundExpression> expressions = expressions(plan);
                for (int i = 0, n = expressions.size(); i < n; i++) {
                    BoundExpression expression = expressions.getQuick(i);
                    for (int p = 0, m = childProjects.size(); p < m; p++) {
                        expression = substituteCse(expression, childProjects.getQuick(p), pools, rewriter);
                    }
                    types.add(expression.getDataType());
                    unreadBounds.add(null);
                    final int root = i;
                    final boolean isComplemented = expression instanceof FunctionExpression call
                            && call.getOverload().getScalarLowering() == ScalarLowering.Operation.NOT;
                    expression.walk(node -> {
                        if (node instanceof FunctionExpression call && call.getOverload().getScalarLowering() != null) {
                            final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
                            operations.add(operation.name());
                            if (operation == ScalarLowering.Operation.BETWEEN || operation == ScalarLowering.Operation.BETWEEN_DECIMAL) {
                                unreadBounds.setQuick(root, call.getOverload().isNegated() != isComplemented ? "true" : "false");
                            }
                        }
                        return TreeWalk.CONTINUE;
                    });
                    writer.root(NativeExpressionLowering.lower(expression, scope));
                }
                program = NativeExpressions.createProgram(allocator, writer.program(), writer.size());
            }
            state = NativeExpressions.createState(program, allocator);
            values = new NativeExecutionValues(bindings, instantiator, input, context);
        }

        private static BoundExpression substituteCse(
                BoundExpression expression,
                ProjectPlan projection,
                PlanNodePools pools,
                BoundExpressionRewriter rewriter
        ) {
            if (expression instanceof ColumnExpression column) {
                final int index = projection.getOutput().getColumnIndexById(column.getColumnId());
                if (index < 0) {
                    return column;
                }
                final BoundExpression projected = projection.getExpressions().getQuick(index);
                if (projected instanceof ColumnExpression projectedColumn) {
                    final ColumnExpression mapped = pools.columns.next().of(
                            projectedColumn.getColumnId(),
                            column.getDataType(),
                            column.getPosition(),
                            column.isDirectReference() && projectedColumn.isDirectReference(),
                            column.isCast() || projectedColumn.isCast()
                    );
                    mapped.copyFoldedSubqueriesFrom(column);
                    mapped.copyFoldedSubqueriesFrom(projectedColumn);
                    return mapped;
                }
                final FunctionExpression copied = (FunctionExpression) rewriter.copy(projected);
                final FunctionExpression relocated = pools.functions.next().of(copied, column.getPosition());
                relocated.copyFoldedSubqueriesFrom(copied);
                relocated.copyFoldedSubqueriesFrom(column);
                return relocated;
            }
            if (expression instanceof FunctionExpression call) {
                final int n = call.getArgumentCount();
                if (n == 0) {
                    return call;
                }
                final ObjList<BoundExpression> args = new ObjList<>(n);
                boolean changed = false;
                for (int i = 0; i < n; i++) {
                    final BoundExpression orig = call.argumentAt(i);
                    final BoundExpression next = substituteCse(orig, projection, pools, rewriter);
                    args.add(next);
                    changed |= next != orig;
                }
                return changed ? rewriter.overArguments(call, args) : call;
            }
            return expression;
        }

        void release() {
            CairoException.rethrowCleanupFailure(values.release(null));
            for (int i = 0, n = dictionaries.size(); i < n; i++) {
                CairoException.rethrowCleanupFailure(dictionaries.getQuick(i).release(null));
            }
        }
    }
}
