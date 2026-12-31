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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.SingleElementDoubleArray;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.BinFunction;
import io.questdb.griffin.engine.functions.IntervalFunction;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.cast.CastLongToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.decimal.Decimal128Function;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class BatchExtensionResultTest extends AbstractCairoTest {
    @Test
    public void testBorrowedResultsSurviveSortAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            final var uuidRows = new AtomicInteger();
            final var bytes = new Factory("ext_bytes(L)", ColumnType.BINARY, arg -> new BytesFunction(arg));
            final var text = new Factory("ext_text(L)", ColumnType.VARCHAR, arg -> new TextFunction(arg));
            final var uuid = new Factory("ext_uuid(L)", ColumnType.UUID, arg -> new PairFunction(arg, uuidRows::incrementAndGet));
            final var halves = new Factory("ext_halves(Z)", ColumnType.LONG, arg -> new HalvesFunction(arg));
            final var binaryCopy = new Factory("ext_copy_bin(U)", ColumnType.BINARY, arg -> arg);
            try (var db = withFactories(bytes, text, uuid, halves, binaryCopy); var context = TestUtils.createSqlExecutionCtx(db); var compiler = db.getSqlCompiler()) {
                // legacy calls the functions
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(queryEngine);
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
                        if (queryEngine == QueryEngine.BATCH) {
                            Assert.assertEquals(count, uuidRows.get());
                        }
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
                    db.execute("drop table typed_args", context);
                }
            }
        });
    }

    @Test
    public void testMaterializedWideColumnsOutliveSource() throws Exception {
        assertMemoryLeak(() -> {
            final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            try (
                    var db = withFactories(
                            new Factory("ext_copy_uuid(Z)", ColumnType.UUID, arg -> arg),
                            new Factory("ext_copy_long256(H)", ColumnType.LONG256, arg -> arg),
                            new Factory("ext_copy_array(D[])", arrayType, arg -> arg)
                    );
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                // legacy calls the functions
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(queryEngine);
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
                    db.execute("drop table copies", context);
                }
            }
        });
    }

    @Test
    public void testOperatorsReadWideHostResults() throws Exception {
        assertMemoryLeak(() -> {
            final var reads = new AtomicInteger();
            final String[][] queries = {
                    {"select x, ext_wide_uuid(x) = to_uuid(x, -x) e, ext_wide_uuid(x)::string s, coalesce(ext_wide_uuid(x), to_uuid(0, 0)) c from long_sequence(20)",
                            expectedWideUuidRows()},
                    {"select x, ext_wide_long256(x) = to_long256(x, 2 * x, 3 * x, -x) e, ext_wide_long256(x)::double d from long_sequence(20)",
                            expectedWideLong256Rows()},
                    {"select x, ext_wide_decimal(x) + 1.50m s, ext_wide_decimal(x) > 10.00m g, ext_wide_decimal(x)::double d from long_sequence(20)",
                            expectedWideDecimalRows()},
                    {"select x, interval_start(ext_wide_interval(x)) s, interval_end(ext_wide_interval(x)) e from long_sequence(20)",
                            expectedWideIntervalRows()},
                    {"select x, array_sum(ext_wide_array(x)) s, ext_wide_array(x)[1] f from long_sequence(20)",
                            expectedWideArrayRows()}
            };
            try (
                    var db = withFactories(
                            new Factory("ext_wide_uuid(L)", ColumnType.UUID, arg -> new PairFunction(arg, reads::incrementAndGet)),
                            new Factory("ext_wide_long256(L)", ColumnType.LONG256, arg -> new WordsFunction(arg, reads::incrementAndGet)),
                            new Factory("ext_wide_decimal(L)", ColumnType.getDecimalType(20, 2), arg -> new AmountFunction(arg, reads::incrementAndGet)),
                            new Factory("ext_wide_interval(L)", ColumnType.INTERVAL_TIMESTAMP_MICRO, arg -> new SecondFunction(arg, reads::incrementAndGet)),
                            new Factory("ext_wide_array(L)", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), arg -> new ElementFunction(arg, reads::incrementAndGet))
                    );
                    var context = TestUtils.createSqlExecutionCtx(db);
                    var compiler = db.getSqlCompiler()
            ) {
                for (String[] query : queries) {
                    // verify both engines produce the independently derived expected output
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        reads.set(0);
                        context.setQueryEngine(queryEngine);
                        final StringSink actual = new StringSink();
                        try (var factory = CairoEngine.select(compiler, query[0], context); var cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                        }
                        TestUtils.assertEquals(query[0], query[1], actual);
                    }
                    Assert.assertTrue(query[0], reads.get() > 0);
                }
            }
        });
    }

    @Test
    public void testSymbolDictionaryBelongsToTheOpenCursor() throws Exception {
        assertMemoryLeak(() -> {
            final var opened = new AtomicInteger();
            final var closed = new AtomicInteger();
            final var symbols = new Factory("ext_symbol(L)", ColumnType.SYMBOL, arg -> new CastLongToSymbolFunctionFactory.Func(arg) {
                @Override
                public void cursorClosed() {
                    super.cursorClosed();
                    closed.incrementAndGet();
                }

                @Override
                public void init(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
                    super.init(source, context);
                    opened.incrementAndGet();
                }

                @Override
                protected long keyOf(Record rec) {
                    final long x = super.keyOf(rec);
                    return x % 5 == 0 ? Numbers.LONG_NULL : x % 13;
                }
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

    private static String expectedWideArrayRows() {
        final StringSink sink = new StringSink();
        sink.put("x\ts\tf\n");
        for (long x = 1; x <= 20; x++) {
            sink.put(x).put('\t').put((double) x).put('\t').put((double) x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedWideDecimalRows() {
        final StringSink sink = new StringSink();
        sink.put("x\ts\tg\td\n");
        for (long x = 1; x <= 20; x++) {
            sink.put(x).put('\t');
            if (x % 5 == 0) {
                sink.put("\tfalse\tnull\n");
            } else {
                sink.put(x + 1).put(".75\t").put(x > 10).put('\t').put(x + 0.25).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWideIntervalRows() {
        final StringSink sink = new StringSink();
        sink.put("x\ts\te\n");
        for (long x = 1; x <= 20; x++) {
            sink.put(x).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, x * 1_000_000L);
            sink.put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, (x + 1) * 1_000_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedWideLong256Rows() {
        final BigInteger mask64 = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
        final StringSink sink = new StringSink();
        sink.put("x\te\td\n");
        for (long x = 1; x <= 20; x++) {
            sink.put(x).put('\t');
            if (x % 5 == 0) {
                sink.put("false\tnull\n");
            } else {
                final BigInteger value = BigInteger.valueOf(-x).and(mask64).shiftLeft(192)
                        .or(BigInteger.valueOf(3 * x).and(mask64).shiftLeft(128))
                        .or(BigInteger.valueOf(2 * x).and(mask64).shiftLeft(64))
                        .or(BigInteger.valueOf(x).and(mask64));
                sink.put("true\t").put(value.doubleValue()).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWideUuidRows() {
        final StringSink sink = new StringSink();
        final Uuid uuid = new Uuid();
        sink.put("x\te\ts\tc\n");
        for (long x = 1; x <= 20; x++) {
            sink.put(x).put('\t');
            if (x % 5 == 0) {
                sink.put("false\t\t00000000-0000-0000-0000-000000000000\n");
            } else {
                uuid.of(x, -x);
                sink.put("true\t");
                uuid.toSink(sink);
                sink.put('\t');
                uuid.toSink(sink);
                sink.put('\n');
            }
        }
        return sink.toString();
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

    /**
     * The function of the call over its argument.
     */
    private interface Construct {
        Function build(Function arg);
    }

    /**
     * The DECIMAL(20,2) x + 0.25, or NULL for each fifth x.
     */
    private static final class AmountFunction extends Decimal128Function implements UnaryFunction {
        private final Function arg;
        private final Runnable onRead;

        private AmountFunction(Function arg, Runnable onRead) {
            super(ColumnType.getDecimalType(20, 2));
            this.arg = arg;
            this.onRead = onRead;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            onRead.run();
            final long x = arg.getLong(rec);
            if (x % 5 == 0) {
                sink.ofRawNull();
            } else {
                sink.ofRaw(x * 100 + 25);
            }
        }
    }

    /**
     * The bytes x and x + 1, in a view that the next call moves, or NULL for each fifth x.
     */
    private static final class BytesFunction extends BinFunction implements BinarySequence, UnaryFunction {
        private final Function arg;
        private long x;

        private BytesFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public byte byteAt(long i) {
            return (byte) (x + i);
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public BinarySequence getBin(Record rec) {
            x = arg.getLong(rec);
            return x % 5 == 0 ? null : this;
        }

        @Override
        public long getBinLen(Record rec) {
            return arg.getLong(rec) % 5 == 0 ? TableUtils.NULL_LEN : length();
        }

        @Override
        public long length() {
            return 2;
        }
    }

    /**
     * The array [x], in a view that the next call moves.
     */
    private static final class ElementFunction extends ArrayFunction implements UnaryFunction {
        private final Function arg;
        private final Runnable onRead;
        private final SingleElementDoubleArray result = new SingleElementDoubleArray(1);

        private ElementFunction(Function arg, Runnable onRead) {
            this.arg = arg;
            this.onRead = onRead;
            this.type = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public ArrayView getArray(Record rec) {
            onRead.run();
            result.of(arg.getLong(rec));
            return result;
        }
    }

    private record Factory(String signature, int type, Construct construct) implements HostFunctionFactory {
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
            return construct.build(args.getQuick(0));
        }
    }

    /**
     * The low half of a UUID less the high one.
     */
    private static final class HalvesFunction extends LongFunction implements UnaryFunction {
        private final Function arg;

        private HalvesFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            return arg.getLong128Lo(rec) - arg.getLong128Hi(rec);
        }
    }

    /**
     * The UUID of the halves -x and x, or NULL for each fifth x.
     */
    private static final class PairFunction extends UuidFunction implements UnaryFunction {
        private final Function arg;
        private final Runnable onRead;

        private PairFunction(Function arg, Runnable onRead) {
            this.arg = arg;
            this.onRead = onRead;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong128Hi(Record rec) {
            final long x = arg.getLong(rec);
            return x % 5 == 0 ? Numbers.LONG_NULL : -x;
        }

        @Override
        public long getLong128Lo(Record rec) {
            onRead.run();
            final long x = arg.getLong(rec);
            return x % 5 == 0 ? Numbers.LONG_NULL : x;
        }
    }

    /**
     * The second that starts x seconds after the epoch, in a view that the next call moves.
     */
    private static final class SecondFunction extends IntervalFunction implements UnaryFunction {
        private final Function arg;
        private final Runnable onRead;
        private final Interval result = new Interval();

        private SecondFunction(Function arg, Runnable onRead) {
            super(ColumnType.INTERVAL_TIMESTAMP_MICRO);
            this.arg = arg;
            this.onRead = onRead;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public @NotNull Interval getInterval(Record rec) {
            onRead.run();
            final long x = arg.getLong(rec);
            return result.of(x * 1_000_000, (x + 1) * 1_000_000);
        }
    }

    /**
     * The text of x after an accent, in a sink that the next call of the getter rewrites, or NULL for each fifth x.
     */
    private static final class TextFunction extends VarcharFunction implements UnaryFunction {
        private final Function arg;
        private final Utf8StringSink sinkA = new Utf8StringSink();
        private final Utf8StringSink sinkB = new Utf8StringSink();

        private TextFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return text(rec, sinkA);
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return text(rec, sinkB);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        private Utf8Sequence text(Record rec, Utf8StringSink sink) {
            final long x = arg.getLong(rec);
            sink.clear();
            sink.put("\u00e9").put(x);
            return x % 5 == 0 ? null : sink;
        }
    }

    /**
     * The LONG256 of the words x, 2 * x, 3 * x and -x, or NULL for each fifth x.
     */
    private static final class WordsFunction extends Long256Function implements UnaryFunction {
        private final Function arg;
        private final Runnable onRead;
        private final Long256Impl wordsA = new Long256Impl();
        private final Long256Impl wordsB = new Long256Impl();

        private WordsFunction(Function arg, Runnable onRead) {
            this.arg = arg;
            this.onRead = onRead;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            Numbers.appendLong256(getLong256A(rec), sink);
        }

        @Override
        public Long256 getLong256A(Record rec) {
            return words(rec, wordsA);
        }

        @Override
        public Long256 getLong256B(Record rec) {
            return words(rec, wordsB);
        }

        private Long256 words(Record rec, Long256Impl sink) {
            onRead.run();
            final long x = arg.getLong(rec);
            sink.setAll(x, 2 * x, 3 * x, -x);
            return x % 5 == 0 ? Long256Impl.NULL_LONG256 : sink;
        }
    }
}
