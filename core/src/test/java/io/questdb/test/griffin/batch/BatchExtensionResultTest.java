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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.SingleElementDoubleArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.ArrayKernel;
import io.questdb.griffin.batch.BatchExpressionCompiler;
import io.questdb.griffin.batch.BatchKernel;
import io.questdb.griffin.batch.BatchKernelFactory;
import io.questdb.griffin.batch.BatchSymbolKeys;
import io.questdb.griffin.batch.BinaryResult;
import io.questdb.griffin.batch.DecimalKernel;
import io.questdb.griffin.batch.FixedWidthKernel;
import io.questdb.griffin.batch.IntervalKernel;
import io.questdb.griffin.batch.Long256Kernel;
import io.questdb.griffin.batch.Utf8Result;
import io.questdb.griffin.batch.Value128Kernel;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.UntypedFunction;
import io.questdb.griffin.engine.functions.cast.CastLongToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class BatchExtensionResultTest extends AbstractCairoTest {
    @Test
    public void testBorrowedResultsSurviveSortAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            final var uuidRows = new AtomicInteger();
            final var bytes = new Factory("ext_bytes(L)", ColumnType.BINARY, (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                final class Bytes extends BinaryResult implements BinarySequence {
                    private long x;

                    @Override
                    public BinarySequence binary(int row) {
                        x = value.get(row);
                        return x % 5 == 0 ? null : this;
                    }

                    @Override
                    public byte byteAt(long i) {
                        return (byte) (x + i);
                    }

                    @Override
                    public long length() {
                        return 2;
                    }
                }
                return new Bytes();
            });
            final var text = new Factory("ext_text(L)", ColumnType.VARCHAR, (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                final var a = new Utf8StringSink();
                final var b = new Utf8StringSink();
                return new Utf8Result() {
                    @Override
                    public Utf8Sequence varchar(int row, boolean secondary) {
                        final long x = value.get(row);
                        final var sink = secondary ? b : a;
                        sink.clear();
                        sink.put("é").put(x);
                        return x % 5 == 0 ? null : sink;
                    }
                };
            });
            final var uuid = new Factory("ext_uuid(L)", ColumnType.UUID, (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                // a reader of the value reads its low half first, once for each row
                final class Uuid implements Value128Kernel {
                    @Override
                    public long hi(int row) {
                        final long x = value.get(row);
                        return x % 5 == 0 ? Numbers.LONG_NULL : -x;
                    }

                    @Override
                    public long lo(int row) {
                        uuidRows.incrementAndGet();
                        final long x = value.get(row);
                        return x % 5 == 0 ? Numbers.LONG_NULL : x;
                    }
                }
                return new Uuid();
            });
            final var halves = new Factory("ext_halves(Z)", ColumnType.LONG, (compiler, arg, input) -> {
                final var value = compiler.value128(arg, input);
                return (FixedWidthKernel) row -> value.lo(row) - value.hi(row);
            });
            final var binaryCopy = new Factory("ext_copy_bin(U)", ColumnType.BINARY, (compiler, arg, input) -> compiler.text(arg, input));
            try (var db = withFactories(bytes, text, uuid, halves, binaryCopy); var context = TestUtils.createSqlExecutionCtx(db); var compiler = db.getSqlCompiler()) {
                context.setQueryEngine(QueryEngine.BATCH);
                db.execute("create table typed_args as (select x, ext_uuid(x) id, ext_bytes(x) b from long_sequence(2050))", context);
                uuidRows.set(0);
                final String read = "select x, ext_halves(id), ext_halves(ext_uuid(x)), "
                        + "length(ext_copy_bin(ext_copy_bin(b))) from typed_args where x % 3 = 1";
                try (var factory = CairoEngine.select(compiler, read, context); var cursor = factory.getCursor(context)) {
                    final var row = cursor.getRecord();
                    int count = 0;
                    for (int x = 1; x <= 2050; x += 3) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(x, row.getLong(0));
                        Assert.assertEquals(x % 5 == 0 ? 0 : 2L * x, row.getLong(1));
                        Assert.assertEquals(row.getLong(1), row.getLong(2));
                        Assert.assertEquals(x % 5 == 0 ? -1 : 2, row.getLong(3));
                        count++;
                    }
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(count, uuidRows.get());
                }
                final String sql = "select x, ext_bytes(x), length(ext_bytes(x)), ext_text(x), length(ext_text(x)), "
                        + "ext_uuid(x), case when x % 2=0 then ext_uuid(x) else null end from long_sequence(2050) order by x desc";
                try (var factory = CairoEngine.select(compiler, sql, context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        try (var cursor = factory.getCursor(context)) {
                            final Record row = cursor.getRecord();
                            for (int x = 2050; x > 0; x--) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(x, row.getLong(0));
                                if (x % 5 == 0) {
                                    Assert.assertNull(row.getBin(1));
                                    Assert.assertNull(row.getVarcharA(3));
                                } else {
                                    final var bin = row.getBin(1);
                                    Assert.assertEquals(2, bin.length());
                                    Assert.assertEquals((byte) x, bin.byteAt(0));
                                    Assert.assertEquals((byte) (x + 1), bin.byteAt(1));
                                    Assert.assertEquals("é" + x, row.getVarcharA(3).toString());
                                }
                                Assert.assertEquals(x % 5 == 0 ? -1 : 2, row.getLong(2));
                                Assert.assertEquals(x % 5 == 0 ? -1 : 1 + Integer.toString(x).length(), row.getInt(4));
                                Assert.assertEquals(x % 5 == 0 ? Numbers.LONG_NULL : x, row.getLong128Lo(5));
                                Assert.assertEquals(x % 5 == 0 ? Numbers.LONG_NULL : -x, row.getLong128Hi(5));
                                Assert.assertEquals(x % 5 == 0 || x % 2 != 0 ? Numbers.LONG_NULL : x, row.getLong128Lo(6));
                                Assert.assertEquals(x % 5 == 0 || x % 2 != 0 ? Numbers.LONG_NULL : -x, row.getLong128Hi(6));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testMaterializedWideColumnsOutliveSource() throws Exception {
        assertMemoryLeak(() -> {
            final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            final Compile copy = (compiler, arg, input) -> compiler.argumentValue(arg, input);
            try (
                    var db = withFactories(
                            new Factory("ext_copy_uuid(Z)", ColumnType.UUID, copy),
                            new Factory("ext_copy_long256(H)", ColumnType.LONG256, copy),
                            new Factory("ext_copy_array(D[])", arrayType, copy)
                    );
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                context.setQueryEngine(QueryEngine.BATCH);
                db.execute("create table original as (select x, to_uuid(x,-x) id, to_long256(x,2*x,3*x,-x) h, "
                        + "array[x::double, -x::double] a from long_sequence(2050))", context);
                db.execute("create table copies as (select x, ext_copy_uuid(cast(id as uuid)) id, ext_copy_long256(h) h, "
                        + "ext_copy_array(ext_copy_array(a)) a from original where x % 3 = 2)", context);
                db.execute("drop table original", context);
                try (var factory = CairoEngine.select(compiler, "select * from copies order by x desc", context);
                     var cursor = factory.getCursor(context)) {
                    final Record row = cursor.getRecord();
                    for (int x = 2048; x > 0; x -= 3) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(x, row.getLong(0));
                        Assert.assertEquals(x, row.getLong128Lo(1));
                        Assert.assertEquals(-x, row.getLong128Hi(1));
                        final var words = row.getLong256A(2);
                        Assert.assertEquals(x, words.getLong0());
                        Assert.assertEquals(2L * x, words.getLong1());
                        Assert.assertEquals(3L * x, words.getLong2());
                        Assert.assertEquals(-x, words.getLong3());
                        final var array = row.getArray(3, arrayType);
                        Assert.assertEquals(2, array.getDimLen(0));
                        Assert.assertEquals(x, array.getDouble(0), 0);
                        Assert.assertEquals(-x, array.getDouble(1), 0);
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testOperandWideKernelOperandsReadTheirChildDirectly() throws Exception {
        // a wide operand that a kernel computes is that kernel: a consumer reads its typed value with no legacy function
        // and no record between them, for every wide value protocol
        assertMemoryLeak(() -> {
            final var reads = new AtomicInteger();
            final var hops = new AtomicInteger();
            final Compile uuid = (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                return new Value128Kernel() {
                    @Override
                    public long hi(int row) {
                        final long x = value.get(row);
                        return x % 5 == 0 ? Numbers.LONG_NULL : -x;
                    }

                    @Override
                    public long lo(int row) {
                        observeRead(reads, hops);
                        final long x = value.get(row);
                        return x % 5 == 0 ? Numbers.LONG_NULL : x;
                    }
                };
            };
            final Compile long256 = (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                final var a = new Long256Impl();
                final var b = new Long256Impl();
                return (Long256Kernel) (row, secondary) -> {
                    observeRead(reads, hops);
                    final long x = value.get(row);
                    final var sink = secondary ? b : a;
                    sink.setAll(x, 2 * x, 3 * x, -x);
                    return x % 5 == 0 ? Long256Impl.NULL_LONG256 : sink;
                };
            };
            final Compile decimal = (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                return (DecimalKernel) (row, sink) -> {
                    observeRead(reads, hops);
                    final long x = value.get(row);
                    if (x % 5 == 0) {
                        sink.ofNull();
                    } else {
                        sink.ofLong(x * 100 + 25, 2);
                    }
                };
            };
            final Compile interval = (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                final var result = new Interval();
                return (IntervalKernel) row -> {
                    observeRead(reads, hops);
                    final long x = value.get(row);
                    return result.of(x * 1_000_000, (x + 1) * 1_000_000);
                };
            };
            final Compile array = (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                final var result = new SingleElementDoubleArray(1);
                return new ArrayKernel() {
                    @Override
                    public ArrayView array(int row) {
                        observeRead(reads, hops);
                        result.of(value.get(row));
                        return result;
                    }

                    @Override
                    public int type() {
                        return ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
                    }
                };
            };
            final String[][] queries = {
                    // the reads of each kernel and the same values computed by legacy
                    {"select x, ext_wide_uuid(x) = to_uuid(x, -x) e, ext_wide_uuid(x)::string s, coalesce(ext_wide_uuid(x), to_uuid(0, 0)) c from long_sequence(20)",
                            "select x, (case when x % 5 = 0 then null else to_uuid(x, -x) end) = to_uuid(x, -x) e,"
                                    + " (case when x % 5 = 0 then null else to_uuid(x, -x) end)::string s,"
                                    + " coalesce(case when x % 5 = 0 then null else to_uuid(x, -x) end, to_uuid(0, 0)) c from long_sequence(20)"},
                    {"select x, ext_wide_long256(x) = to_long256(x, 2 * x, 3 * x, -x) e, ext_wide_long256(x)::double d from long_sequence(20)",
                            "select x, (case when x % 5 = 0 then null else to_long256(x, 2 * x, 3 * x, -x) end) = to_long256(x, 2 * x, 3 * x, -x) e,"
                                    + " (case when x % 5 = 0 then null else to_long256(x, 2 * x, 3 * x, -x) end)::double d from long_sequence(20)"},
                    {"select x, ext_wide_decimal(x) + 1.50m s, ext_wide_decimal(x) > 10.00m g, ext_wide_decimal(x)::double d from long_sequence(20)",
                            "select x, (case when x % 5 = 0 then null else (x + 0.25)::decimal(20, 2) end) + 1.50m s,"
                                    + " (case when x % 5 = 0 then null else (x + 0.25)::decimal(20, 2) end) > 10.00m g,"
                                    + " (case when x % 5 = 0 then null else (x + 0.25)::decimal(20, 2) end)::double d from long_sequence(20)"},
                    {"select x, interval_start(ext_wide_interval(x)) s, interval_end(ext_wide_interval(x)) e from long_sequence(20)",
                            "select x, interval_start(interval((x * 1_000_000)::timestamp, ((x + 1) * 1_000_000)::timestamp)) s,"
                                    + " interval_end(interval((x * 1_000_000)::timestamp, ((x + 1) * 1_000_000)::timestamp)) e from long_sequence(20)"},
                    {"select x, array_sum(ext_wide_array(x)) s, ext_wide_array(x)[1] f from long_sequence(20)",
                            "select x, array_sum(array[x::double]) s, array[x::double][1] f from long_sequence(20)"}
            };
            try (
                    var db = withFactories(
                            new Factory("ext_wide_uuid(L)", ColumnType.UUID, uuid),
                            new Factory("ext_wide_long256(L)", ColumnType.LONG256, long256),
                            new Factory("ext_wide_decimal(L)", ColumnType.getDecimalType(20, 2), decimal),
                            new Factory("ext_wide_interval(L)", ColumnType.INTERVAL_TIMESTAMP_MICRO, interval),
                            new Factory("ext_wide_array(L)", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), array)
                    );
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                for (String[] query : queries) {
                    final StringSink expected = new StringSink();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (var factory = CairoEngine.select(compiler, query[1], context); var cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
                    }
                    reads.set(0);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final StringSink actual = new StringSink();
                    try (var factory = CairoEngine.select(compiler, query[0], context); var cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    }
                    TestUtils.assertEquals(query[0], expected, actual);
                    Assert.assertTrue(query[0], reads.get() > 0);
                    Assert.assertEquals(query[0], 0, hops.get());
                }
            }
        });
    }

    @Test
    public void testSymbolDictionaryBelongsToTheOpenCursor() throws Exception {
        assertMemoryLeak(() -> {
            final var opened = new AtomicInteger();
            final var closed = new AtomicInteger();
            final var symbols = new Factory("ext_symbol(L)", ColumnType.SYMBOL, (compiler, arg, input) -> {
                final var value = compiler.value(arg, input);
                final class Symbols implements BatchSymbolKeys, BatchKernel.State {
                    private CastLongToSymbolFunctionFactory.Func table;

                    @Override
                    public void cursorClosed() {
                        table = Misc.free(table);
                    }

                    @Override
                    public SymbolFunction dictionary() {
                        Assert.assertNotNull("dictionary used outside its cursor", table);
                        return table;
                    }

                    @Override
                    public int keyAt(int row) {
                        final long x = value.get(row);
                        return table.intern(x % 5 == 0 ? Numbers.LONG_NULL : x % 13);
                    }

                    @Override
                    public void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
                        Assert.assertNull(table);
                        table = new CastLongToSymbolFunctionFactory.Func(LongConstant.NULL, 0) {
                            @Override
                            public void close() {
                                closed.incrementAndGet();
                                super.close();
                            }

                            @Override
                            public void cursorClosed() {
                                Assert.fail("dictionary released by its borrower");
                            }
                        };
                        table.init(source, context);
                        opened.incrementAndGet();
                    }
                }
                return new Symbols();
            });
            try (var db = withFactories(symbols); var context = TestUtils.createSqlExecutionCtx(db); var compiler = db.getSqlCompiler()) {
                context.setQueryEngine(QueryEngine.BATCH);
                final String sql = "select ext_symbol(x), length(ext_symbol(x)) from long_sequence(2050)";
                try (var factory = CairoEngine.select(compiler, sql, context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        try (var cursor = factory.getCursor(context)) {
                            final var row = cursor.getRecord();
                            final var table = cursor.getSymbolTable(0);
                            for (int x = 1; x <= 2050; x++) {
                                Assert.assertTrue(cursor.hasNext());
                                final String s = x % 5 == 0 ? null : Integer.toString(x % 13);
                                Assert.assertEquals(s, Chars.toString(row.getSymA(0)));
                                Assert.assertEquals(s, Chars.toString(table.valueOf(row.getInt(0))));
                                Assert.assertEquals(s == null ? -1 : s.length(), row.getInt(1));
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(opened.get(), closed.get());
                    }
                }
                Assert.assertTrue(opened.get() >= 4);
                Assert.assertEquals(opened.get(), closed.get());
            }
        });
    }

    /**
     * Counts a read of a kernel, and a read that a legacy function or a record passes on from the expression that reads
     * the kernel.
     */
    private static void observeRead(AtomicInteger reads, AtomicInteger hops) {
        reads.incrementAndGet();
        if (StackWalker.getInstance().walk(frames -> frames
                .map(StackWalker.StackFrame::getClassName)
                .takeWhile(name -> !name.equals("io.questdb.griffin.batch.BatchExpression"))
                .anyMatch(name -> name.startsWith("io.questdb.griffin.batch.BatchFunctionArgument") || name.equals("io.questdb.griffin.batch.BatchRecord")))) {
            hops.incrementAndGet();
        }
    }

    private static CairoEngine withFactories(Factory... extra) {
        return new CairoEngine(configuration) {
            @Override
            public Iterable<FunctionFactory> getFunctionFactories() {
                final var functions = new ArrayList<FunctionFactory>(List.of(extra));
                super.getFunctionFactories().forEach(functions::add);
                return functions;
            }
        };
    }

    private interface Compile {
        BatchKernel build(BatchExpressionCompiler compiler, BoundExpression arg, OutputSchema input) throws SqlException;
    }

    private record Factory(String signature, int type, Compile compile) implements BatchKernelFactory<BatchKernel> {
        @Override
        public BatchKernel compileValue(BatchExpressionCompiler compiler, OutputSchema input, int position, ReadOnlyObjList<BoundExpression> args, boolean negated) throws SqlException {
            return compile.build(compiler, args.getQuick(0), input);
        }

        @Override
        public int getResultType(IntList args) {
            return type;
        }

        @Override
        public String getSignature() {
            return signature;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function argument = args.getQuick(0);
            class TypeOnly extends UntypedFunction implements UnaryFunction {
                @Override
                public Function getArg() {
                    return argument;
                }

                @Override
                public int getType() {
                    return type;
                }
            }
            return new TypeOnly();
        }
    }
}
