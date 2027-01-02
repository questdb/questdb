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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ByteFunction;
import io.questdb.griffin.engine.functions.CharFunction;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.GeoByteFunction;
import io.questdb.griffin.engine.functions.GeoIntFunction;
import io.questdb.griffin.engine.functions.GeoLongFunction;
import io.questdb.griffin.engine.functions.GeoShortFunction;
import io.questdb.griffin.engine.functions.IPv4Function;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.ShortFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.table.WaitWalTableSeqTxnFunctionFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class RuntimeConstFunctionTest extends BaseFunctionFactoryTest {

    private static final AtomicInteger evalCounter = new AtomicInteger();

    @Override
    @Before
    public void setUp() {
        // Small page frames so the parallel-filter test table splits into several frames that get
        // dispatched to multiple workers; harmless for the other (tiny, single-frame) tables here.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        super.setUp();
    }

    @Test
    public void testFoldedValueReadViaWideningGetters() throws SqlException {
        // Regression for a query-fuzz divergence. A folded subtree is consumed through whatever getter
        // the parent expects, which is not always the wrapped type's native getter: numeric promotion
        // reads a LONG subtree via getDouble()/getFloat(), a CHAR subtree via getInt(), and so on. Each
        // typed wrapper must convert exactly like a real function of that type, including NULL handling.
        // The earlier flat-getter wrapper served a separate, never-populated double field, so a folded
        // LONG read as a double came back as 0 instead of the long's value.
        {
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new LongFunction() {
                @Override
                public long getLong(Record rec) {
                    return -357_724L;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                assertEquals(-357_724L, f.getLong(null));
                assertEquals(-357_724.0, f.getDouble(null), 0.0);
                assertEquals(-357_724.0f, f.getFloat(null), 0.0f);
            } finally {
                f.close();
            }
        }
        // NULL must widen to NaN, matching LongFunction.getDouble().
        {
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new LongFunction() {
                @Override
                public long getLong(Record rec) {
                    return Numbers.LONG_NULL;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                assertEquals(Numbers.LONG_NULL, f.getLong(null));
                assertTrue("NULL long must widen to NaN", Numbers.isNull(f.getDouble(null)));
            } finally {
                f.close();
            }
        }
        // INT widening: getDouble()/getLong() must derive from the cached int.
        {
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    return 42;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                assertEquals(42, f.getInt(null));
                assertEquals(42L, f.getLong(null));
                assertEquals(42.0, f.getDouble(null), 0.0);
            } finally {
                f.close();
            }
        }
        // INT overflow: an overflowing INT arithmetic arg wraps mod 2^32, and every width the
        // wrapper serves is that wrapped value sign-extended - the wrapper caches one int and
        // inherits IntFunction's wider getters, so no context can see the pre-wrap product.
        {
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    return (int) -2_856_928_958L; // +1_438_038_338
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                assertEquals(1_438_038_338, f.getInt(null));
                assertEquals(1_438_038_338L, f.getLong(null));
                assertEquals(1_438_038_338L, f.getTimestamp(null));
                assertEquals(1_438_038_338L, f.getDate(null));
            } finally {
                f.close();
            }
        }
        // INT NULL: an IntFunction arg whose getInt() returns INT_NULL. init() reads getInt() directly,
        // so the cached int is INT_NULL with no LONG_NULL round-trip. It caches the widened long from the
        // arg's inherited IntFunction.getLong(), which maps INT_NULL to LONG_NULL, and the inherited
        // getDouble() widens INT_NULL to NaN - exactly like a real INT function over a NULL column.
        {
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    return Numbers.INT_NULL;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                assertEquals(Numbers.INT_NULL, f.getInt(null));
                assertEquals(Numbers.LONG_NULL, f.getLong(null));
                assertTrue("NULL int must widen to NaN", Numbers.isNull(f.getDouble(null)));
            } finally {
                f.close();
            }
        }
    }

    @Test
    public void testFoldedSubtreeFedToWiderArithmetic() throws Exception {
        // End-to-end shape that the query fuzzer hit: a runtime-constant LONG subtree (a bind variable
        // cast to LONG) feeds DOUBLE arithmetic, so the folded wrapper is read via the widening
        // getDouble(); the result is then narrowed to CHAR. The bind form must match the literal form,
        // whose constants fold at compile time.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT rnd_double() c FROM long_sequence(8))");
            bindVariableService.clear();
            bindVariableService.setStr("b0", "-357724");
            // the intermediate DOUBLE, read straight through the widening getter
            assertSqlCursors(
                    "SELECT (c - -357_724L) e0 FROM t",
                    "SELECT (c - :b0::LONG) e0 FROM t"
            );
            // and narrowed to CHAR, the exact projection the fuzzer flagged
            assertSqlCursors(
                    "SELECT (c - -357_724L)::CHAR e0 FROM t",
                    "SELECT (c - :b0::LONG)::CHAR e0 FROM t"
            );
        });
    }

    @Test
    public void testAllFoldableTypesCacheAndRoundTrip() throws SqlException {
        // The wrapper reads its arg once in init() through a type-specific getter, caching it into its
        // typed value field (value, or hi/lo for UUID), then serves the cached primitive every row. Each
        // foldable type has its own init()/getter pair; exercise all of them so a mis-wired getter, a truncating
        // cast or a hi/lo swap cannot regress unnoticed. We build the wrapper directly over a typed leaf
        // to isolate the per-type round-trip - the boundary-wrapping decision is covered by the
        // structural tests and testIsFoldableTypeMatrix. Each leaf returns a distinct magic value from
        // its native getter and bumps a counter, so a mis-wired init() reading the wrong getter surfaces
        // as a value mismatch or an extra evaluation. (Some numeric base classes cross-convert getters -
        // e.g. IntFunction.getDouble/getLong, BooleanFunction.getByte/getDouble - rather than throwing,
        // so the magic-value and counter checks, not a loud throw, are what catch a mis-wiring here.)

        // BOOLEAN
        {
            final int[] c = {0};
            assertCachedRoundTrip(new BooleanFunction() {
                @Override
                public boolean getBool(Record rec) {
                    c[0]++;
                    return true;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getBool(null), Boolean.TRUE);
        }

        // BYTE
        {
            final int[] c = {0};
            assertCachedRoundTrip(new ByteFunction() {
                @Override
                public byte getByte(Record rec) {
                    c[0]++;
                    return (byte) 90;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getByte(null), (byte) 90);
        }

        // SHORT
        {
            final int[] c = {0};
            assertCachedRoundTrip(new ShortFunction() {
                @Override
                public short getShort(Record rec) {
                    c[0]++;
                    return (short) 12_345;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getShort(null), (short) 12_345);
        }

        // CHAR
        {
            final int[] c = {0};
            assertCachedRoundTrip(new CharFunction() {
                @Override
                public char getChar(Record rec) {
                    c[0]++;
                    return 'Q';
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getChar(null), 'Q');
        }

        // INT - one cached value serves every width, so init() reads the subtree exactly once.
        {
            final int[] c = {0};
            assertCachedRoundTrip(new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    c[0]++;
                    return 1_234_567;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getInt(null), 1_234_567);
        }

        // LONG
        {
            final int[] c = {0};
            assertCachedRoundTrip(new LongFunction() {
                @Override
                public long getLong(Record rec) {
                    c[0]++;
                    return 9_876_543_210L;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getLong(null), 9_876_543_210L);
        }

        // FLOAT
        {
            final int[] c = {0};
            assertCachedRoundTrip(new FloatFunction() {
                @Override
                public float getFloat(Record rec) {
                    c[0]++;
                    return 3.5f;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getFloat(null), 3.5f);
        }

        // DOUBLE
        {
            final int[] c = {0};
            assertCachedRoundTrip(new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    c[0]++;
                    return 6.25;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getDouble(null), 6.25);
        }

        // DATE
        {
            final int[] c = {0};
            assertCachedRoundTrip(new DateFunction() {
                @Override
                public long getDate(Record rec) {
                    c[0]++;
                    return 1_700_000_000_000L;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getDate(null), 1_700_000_000_000L);
        }

        // TIMESTAMP
        {
            final int[] c = {0};
            assertCachedRoundTrip(new TimestampFunction(ColumnType.TIMESTAMP) {
                @Override
                public long getTimestamp(Record rec) {
                    c[0]++;
                    return 1_700_000_000_000_000L;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getTimestamp(null), 1_700_000_000_000_000L);
        }

        // IPv4
        {
            final int[] c = {0};
            assertCachedRoundTrip(new IPv4Function() {
                @Override
                public int getIPv4(Record rec) {
                    c[0]++;
                    return 0x01020304;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getIPv4(null), 0x01020304);
        }

        // GEOBYTE
        {
            final int[] c = {0};
            assertCachedRoundTrip(new GeoByteFunction(ColumnType.getGeoHashTypeWithBits(5)) {
                @Override
                public byte getGeoByte(Record rec) {
                    c[0]++;
                    return (byte) 21;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getGeoByte(null), (byte) 21);
        }

        // GEOSHORT
        {
            final int[] c = {0};
            assertCachedRoundTrip(new GeoShortFunction(ColumnType.getGeoHashTypeWithBits(12)) {
                @Override
                public short getGeoShort(Record rec) {
                    c[0]++;
                    return (short) 2_047;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getGeoShort(null), (short) 2_047);
        }

        // GEOINT
        {
            final int[] c = {0};
            assertCachedRoundTrip(new GeoIntFunction(ColumnType.getGeoHashTypeWithBits(24)) {
                @Override
                public int getGeoInt(Record rec) {
                    c[0]++;
                    return 1_048_575;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getGeoInt(null), 1_048_575);
        }

        // GEOLONG
        {
            final int[] c = {0};
            assertCachedRoundTrip(new GeoLongFunction(ColumnType.getGeoHashTypeWithBits(40)) {
                @Override
                public long getGeoLong(Record rec) {
                    c[0]++;
                    return 1_099_511_627_775L;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            }, c, f -> f.getGeoLong(null), 1_099_511_627_775L);
        }

        // UUID (128-bit: both halves must be cached, independently and without swapping)
        {
            final int[] c = {0};
            final long lo = 0x1122334455667788L;
            final long hi = 0x99AABBCCDDEEFF00L;
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new UuidFunction() {
                @Override
                public long getLong128Hi(Record rec) {
                    c[0]++;
                    return hi;
                }

                @Override
                public long getLong128Lo(Record rec) {
                    c[0]++;
                    return lo;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                final int afterInit = c[0];
                assertEquals("uuid: both halves read in init()", 2, afterInit);
                for (int i = 0; i < 64; i++) {
                    assertEquals("uuid lo", lo, f.getLong128Lo(null));
                    assertEquals("uuid hi", hi, f.getLong128Hi(null));
                }
                assertEquals("uuid must be cached, not re-evaluated per row", afterInit, c[0]);
            } finally {
                f.close();
            }
        }
    }

    @Test
    public void testCompositeRuntimeConstArgIsWrappedAndEvaluatedInInit() throws SqlException {
        evalCounter.set(0);
        registerTestFunctions();

        FunctionParser parser = createFunctionParser();
        // boundary's left arg is per-row, so its runtime-constant right arg is a maximal subtree to fold.
        Function f = parseFunction("boundary(per_row(), rc_unary(rc_unary(rc_count())))", new GenericRecordMetadata(), parser);

        // structural: wrapped exactly once, at the boundary (maximal subtree, no double-wrapping below)
        assertTrue(f instanceof BinaryFunction);
        Function right = ((BinaryFunction) f).getRight();
        assertTrue("right arg must be folded", right instanceof RuntimeConstFunction);
        Function inner = ((RuntimeConstFunction) right).getArg();
        assertFalse("inner subtree must not be double-wrapped", inner instanceof RuntimeConstFunction);
        assertTrue(inner instanceof UnaryFunction);
        assertFalse(((UnaryFunction) inner).getArg() instanceof RuntimeConstFunction);

        // behavioral: the subtree is evaluated in init(), never per row. What matters most is that
        // the count does not grow with the row count.
        f.init(null, sqlExecutionContext);
        final int afterInit = evalCounter.get();
        assertEquals("an INT subtree is read once in init()", 1, afterInit);
        for (int i = 0; i < 100; i++) {
            assertEquals(7, f.getInt(null));
        }
        assertEquals("runtime-constant subtree must not be re-evaluated per row", afterInit, evalCounter.get());
        f.close();
    }

    @Test
    public void testIntRuntimeConstInheritsArgThreadSafetyLikeEveryOtherWrapper() throws SqlException {
        // Every wrapper, INT included, is read-only after init(), so all of them inherit the arg's
        // thread-safety (UnaryFunction.isThreadSafe) and one instance serves every parallel worker.
        //
        // A lazy getter that derived a value outside init() would mutate state after init() and
        // force isThreadSafe()=false. BinaryFunction.isThreadSafe() ANDs its children, so a single
        // false anywhere in a predicate makes FunctionInstantiator.instantiateWorkers
        // re-parse and re-compile the *whole* filter once per shared query worker - an ordinary
        // prepared statement like "WHERE i = :x + 1" wraps ":x + 1" as an INT runtime constant and
        // would pay N compiles on an N-worker box.
        //
        // This pins that: an override would flip the first assertion.
        final RuntimeConstFunction intFn = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return 42;
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }

            @Override
            public boolean isThreadSafe() {
                return true;
            }
        });
        try {
            assertTrue("INT wrapper inherits a thread-safe arg", intFn.isThreadSafe());
        } finally {
            intFn.close();
        }

        // ... and inherits a non-thread-safe arg too - pure delegation, no override.
        final RuntimeConstFunction intFnUnsafe = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return 42;
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }

            @Override
            public boolean isThreadSafe() {
                return false;
            }
        });
        try {
            assertFalse("INT wrapper inherits a non-thread-safe arg", intFnUnsafe.isThreadSafe());
        } finally {
            intFnUnsafe.close();
        }

        // LONG behaves identically - the two wrappers agree.
        final RuntimeConstFunction longFnSafe = RuntimeConstFunction.newInstance(new LongFunction() {
            @Override
            public long getLong(Record rec) {
                return 42L;
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }

            @Override
            public boolean isThreadSafe() {
                return true;
            }
        });
        try {
            assertTrue("LONG wrapper inherits a thread-safe arg", longFnSafe.isThreadSafe());
        } finally {
            longFnSafe.close();
        }

        final RuntimeConstFunction longFnUnsafe = RuntimeConstFunction.newInstance(new LongFunction() {
            @Override
            public long getLong(Record rec) {
                return 42L;
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }

            @Override
            public boolean isThreadSafe() {
                return false;
            }
        });
        try {
            assertFalse("LONG wrapper inherits a non-thread-safe arg", longFnUnsafe.isThreadSafe());
        } finally {
            longFnUnsafe.close();
        }
    }

    @Test
    public void testIntRuntimeConstReadsTheArgOnlyFromInit() throws SqlException {
        // The thread-safety report above is only sound while no getter touches the arg or writes a
        // field. init() reads the arg exactly once - one value serves every width - and every row
        // after that is served from the cached field. A lazy wide getter would show up here as a
        // second evaluation on the first LONG read.
        final int[] argReads = {0};
        final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                argReads[0]++;
                return (int) -2_856_928_958L; // +1_438_038_338 as INT
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        });
        try {
            f.init(null, sqlExecutionContext);
            assertEquals("init() must read the arg exactly once", 1, argReads[0]);

            for (int i = 0; i < 100; i++) {
                assertEquals(1_438_038_338, f.getInt(null));
                assertEquals(1_438_038_338L, f.getLong(null));
                assertEquals(1_438_038_338L, f.getTimestamp(null));
            }
            assertEquals("no getter may read the arg after init()", 1, argReads[0]);
        } finally {
            f.close();
        }
    }

    @Test
    public void testIntRuntimeConstReInitRefreshesCachedValue() throws SqlException {
        // init() runs once per cursor and must refresh the cached value, so re-running the same
        // factory for a new cursor (a re-bound prepared statement) re-evaluates the arg instead of
        // serving the previous cursor's value.
        final int[] narrow = {10};
        final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return narrow[0];
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        });
        try {
            // first cursor
            f.init(null, sqlExecutionContext);
            assertEquals(10, f.getInt(null));
            assertEquals(10L, f.getLong(null));

            // re-bind / re-cursor: the arg now evaluates to a new value
            narrow[0] = 20;
            f.init(null, sqlExecutionContext);
            assertEquals(20, f.getInt(null));
            assertEquals(20L, f.getLong(null));
        } finally {
            f.close();
        }
    }

    @Test
    public void testIsFoldableTypeMatrix() {
        // Exactly these fixed-width scalar tags fold; every other type (variable-width STRING/VARCHAR/
        // BINARY, SYMBOL, LONG256, the 128-bit LONG128, decimals, intervals, arrays, cursors, ...)
        // delegates to the arg and is served per row. This doubles as a tripwire: the foldable set
        // here must stay in lockstep with the init() switch and getters in RuntimeConstFunction -
        // adding a tag without a matching init() case would make the wrapper throw at runtime, so a
        // new foldable type forces a new round-trip case in testAllFoldableTypesCacheAndRoundTrip too.
        IntHashSet foldable = new IntHashSet();
        foldable.add(ColumnType.BOOLEAN);
        foldable.add(ColumnType.BYTE);
        foldable.add(ColumnType.SHORT);
        foldable.add(ColumnType.CHAR);
        foldable.add(ColumnType.INT);
        foldable.add(ColumnType.LONG);
        foldable.add(ColumnType.FLOAT);
        foldable.add(ColumnType.DOUBLE);
        foldable.add(ColumnType.DATE);
        foldable.add(ColumnType.TIMESTAMP);
        foldable.add(ColumnType.IPv4);
        foldable.add(ColumnType.GEOBYTE);
        foldable.add(ColumnType.GEOSHORT);
        foldable.add(ColumnType.GEOINT);
        foldable.add(ColumnType.GEOLONG);
        foldable.add(ColumnType.UUID);

        for (short tag = ColumnType.UNDEFINED; tag <= ColumnType.NULL; tag++) {
            assertEquals(
                    "isFoldableType mismatch for " + ColumnType.nameOf(tag),
                    foldable.contains(tag),
                    RuntimeConstFunction.isFoldableType(tag)
            );
        }

        // isFoldableType keys off tagOf(): encoded variants fold like their tag, and the deliberate
        // exclusions (notably LONG128, even though the 128-bit UUID folds) stay excluded.
        assertTrue(RuntimeConstFunction.isFoldableType(ColumnType.getGeoHashTypeWithBits(5)));   // GEOBYTE
        assertTrue(RuntimeConstFunction.isFoldableType(ColumnType.getGeoHashTypeWithBits(12)));  // GEOSHORT
        assertTrue(RuntimeConstFunction.isFoldableType(ColumnType.getGeoHashTypeWithBits(24)));  // GEOINT
        assertTrue(RuntimeConstFunction.isFoldableType(ColumnType.getGeoHashTypeWithBits(40)));  // GEOLONG
        assertTrue(RuntimeConstFunction.isFoldableType(ColumnType.TIMESTAMP_NANO));
        assertFalse(RuntimeConstFunction.isFoldableType(ColumnType.LONG128));
        assertFalse(RuntimeConstFunction.isFoldableType(ColumnType.getDecimalType(18, 3)));
    }

    @Test
    public void testRuntimeConstLeafIsNotWrapped() throws SqlException {
        evalCounter.set(0);
        registerTestFunctions();

        FunctionParser parser = createFunctionParser();
        // rc_count() is a trivial runtime-constant leaf (already caches); wrapping would only add overhead.
        Function f = parseFunction("boundary(per_row(), rc_count())", new GenericRecordMetadata(), parser);

        assertTrue(f instanceof BinaryFunction);
        Function right = ((BinaryFunction) f).getRight();
        assertFalse("runtime-constant leaf must not be folded", right instanceof RuntimeConstFunction);

        // not folded -> re-evaluated per row
        f.init(null, sqlExecutionContext);
        for (int i = 0; i < 5; i++) {
            assertEquals(7, f.getInt(null));
        }
        assertEquals(5, evalCounter.get());
        f.close();
    }

    @Test
    public void testWaitWalWithSeqTxnIsNotFolded() throws SqlException {
        functions.add(new AndFunctionFactory());
        functions.add(new WaitWalTableSeqTxnFunctionFactory());

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("b", ColumnType.BOOLEAN));

        final FunctionParser parser = createFunctionParser();
        bindVariableService.clear();
        bindVariableService.setLong(0, 999_999L);

        final String[] expressions = {
                "b AND wait_wal_table('t', 999_999L)",
                "b AND wait_wal_table('t', $1)",
                "b AND wait_wal_table('t', null)"
        };
        for (String expr : expressions) {
            final Function f = parseFunction(expr, metadata, parser);
            try {
                assertTrue(expr, f instanceof BinaryFunction);
                final Function right = ((BinaryFunction) f).getRight();
                assertFalse(expr + " must not wrap wait_wal_table in RuntimeConstFunction", right instanceof RuntimeConstFunction);
                assertTrue(expr + " must keep UnaryFunction for AST walkers", right instanceof UnaryFunction);
                assertTrue(expr + " must preserve isRuntimeConstant()", right.isRuntimeConstant());
                assertFalse(expr + " must report isFoldable() == false", RuntimeConstFunction.isFoldable(right));
            } finally {
                f.close();
            }
        }
    }

    @Test
    public void testRuntimeConstParentIsNotFoldedAtChildBoundary() throws SqlException {
        evalCounter.set(0);
        registerTestFunctions();

        FunctionParser parser = createFunctionParser();
        // wholly runtime constant: no enclosing boundary, so nothing is wrapped (we only fold at boundaries)
        Function f = parseFunction("rc_unary(rc_unary(rc_count()))", new GenericRecordMetadata(), parser);

        assertFalse("a runtime-constant root has no enclosing boundary to fold against", f instanceof RuntimeConstFunction);
        assertTrue(f instanceof UnaryFunction);
        assertFalse(((UnaryFunction) f).getArg() instanceof RuntimeConstFunction);
        f.close();
    }

    @Test
    public void testEndToEndCorrectnessTimestampThresholdInCase() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trades AS (" +
                            "  SELECT (x * 1_000_000)::timestamp ts, x amount FROM long_sequence(10)" +
                            ") TIMESTAMP(ts) PARTITION BY NONE"
            );

            // runtime-constant threshold ($1 + dateadd) in a CASE: folded, but must match the
            // literal-threshold reference (where dateadd of constants folds at compile time).
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 6_000_000L);

            assertSqlCursors(
                    "SELECT sum(CASE WHEN ts >= dateadd('s', -2, 6_000_000::timestamp) THEN amount ELSE 0 END) s FROM trades",
                    "SELECT sum(CASE WHEN ts >= dateadd('s', -2, $1::timestamp) THEN amount ELSE 0 END) s FROM trades"
            );

            // reference value: 6s threshold - 2s => 4s; rows ts >= 4s have amount 4..10 -> 49
            assertQuery(
                    "SELECT sum(CASE WHEN ts >= dateadd('s', -2, 6_000_000::timestamp) THEN amount ELSE 0 END) s FROM trades"
            ).noRandomAccess().expectSize().returns("s\n49\n");
        });
    }

    @Test
    public void testEndToEndDoubleRuntimeConstThresholdInWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::double v, x amount FROM long_sequence(10))");

            // A non-TIMESTAMP foldable type end-to-end: ($1::double * 2.0) is a runtime-constant DOUBLE
            // subtree folded into a DoubleRuntimeConstFunction at the '>=' boundary, exercising the DOUBLE
            // wrapper through a real compile/execute path (the unit tests fold it only via direct
            // construction). It must match the literal-threshold reference, where 3.0 * 2.0 folds at
            // compile time.
            bindVariableService.clear();
            bindVariableService.setDouble(0, 3.0);

            assertSqlCursors(
                    "SELECT v, amount FROM t WHERE v >= (3.0 * 2.0)",
                    "SELECT v, amount FROM t WHERE v >= ($1::double * 2.0)"
            );

            // threshold 3.0 * 2.0 = 6.0; rows v in 6..10 -> sum(amount) = 40
            assertQuery("SELECT sum(amount) s FROM t WHERE v >= ($1::double * 2.0)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("s\n40\n");
        });
    }

    @Test
    public void testEndToEndJsonExtractOverColumnSourceRegression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT ('{\"x\":' || x || '}')::varchar j, x::int base FROM long_sequence(5))");

            // json_extract reads its JSON source per row, so a cast/arithmetic node over it must NOT fold
            // as runtime constant. The folded wrapper would call json_extract.getInt(null) in init() and
            // NPE on the per-row column. These three shapes crashed before the fix; each must now match the
            // plain column-arithmetic equivalent (json_extract(j,'$.x')::int equals base here).

            // projection: e = base + x = 2*x
            assertSqlCursors(
                    "SELECT (base + (base * 1)) e FROM t",
                    "SELECT (base + (json_extract(j, '$.x')::int * 1)) e FROM t"
            );

            // WHERE / async filter: base > x - 100 is always true, so every row survives
            assertSqlCursors(
                    "SELECT base FROM t WHERE base > (base - 100)",
                    "SELECT base FROM t WHERE base > (json_extract(j, '$.x')::int - 100)"
            );

            // CASE: same predicate inside a CASE, all rows qualify -> sum(base) = 15
            assertSqlCursors(
                    "SELECT sum(CASE WHEN base > (base - 100) THEN base ELSE 0 END) s FROM t",
                    "SELECT sum(CASE WHEN base > (json_extract(j, '$.x')::int - 100) THEN base ELSE 0 END) s FROM t"
            );
        });
    }

    @Test
    public void testEndToEndJsonExtractOverRuntimeConstSourceFolds() throws Exception {
        assertMemoryLeak(() -> {
            // When the JSON source is runtime constant (here a bind variable), json_extract is too, so
            // arithmetic over it is a foldable subtree: the wrapper evaluates getInt(null) once - safe,
            // since the runtime-const source ignores the null record - and serves the cached value per row.
            bindVariableService.clear();
            bindVariableService.setStr(0, "{\"x\":7}");
            assertQuery("SELECT (json_extract($1::varchar, '$.x')::int * 2) e FROM long_sequence(3)")
                    .expectSize()
                    .returns("e\n14\n14\n14\n");
        });
    }

    @Test
    public void testEndToEndNullDoubleRuntimeConstThreshold() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::double v, x amount FROM long_sequence(10))");

            // Non-timestamp NULL fold: the folded DOUBLE threshold is NULL (NaN). The wrapper must cache
            // and serve the NaN sentinel, matching the compile-time-folded null::double reference. v >= NaN
            // is never true, so the CASE always takes the ELSE branch and both sides sum to 0.
            bindVariableService.clear();
            bindVariableService.setDouble(0, Double.NaN);

            assertSqlCursors(
                    "SELECT sum(CASE WHEN v >= (null::double + 0.0) THEN amount ELSE 0 END) s FROM t",
                    "SELECT sum(CASE WHEN v >= ($1::double + 0.0) THEN amount ELSE 0 END) s FROM t"
            );

            // every row takes the ELSE branch -> sum = 0
            assertQuery("SELECT sum(CASE WHEN v >= ($1::double + 0.0) THEN amount ELSE 0 END) s FROM t")
                    .noRandomAccess()
                    .expectSize()
                    .returns("s\n0\n");
        });
    }

    @Test
    public void testEndToEndNullRuntimeConstThreshold() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trades AS (" +
                            "  SELECT (x * 1_000_000)::timestamp ts, x amount FROM long_sequence(10)" +
                            ") TIMESTAMP(ts) PARTITION BY NONE"
            );

            // The folded threshold itself evaluates to NULL: the wrapper must cache and serve the NULL
            // sentinel, producing the same result as the compile-time-folded literal-NULL reference. A
            // botched NULL round-trip (caching a non-null value) would diverge from that reference.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, Numbers.LONG_NULL);

            assertSqlCursors(
                    "SELECT sum(CASE WHEN ts >= dateadd('s', -2, null::timestamp) THEN amount ELSE 0 END) s FROM trades",
                    "SELECT sum(CASE WHEN ts >= dateadd('s', -2, $1::timestamp) THEN amount ELSE 0 END) s FROM trades"
            );
        });
    }

    @Test
    public void testEndToEndParallelFilterReadsIntRuntimeConstViaGetLong() throws Exception {
        // Companion to testEndToEndParallelFilterSharesFoldedThreshold, but for the INT wrapper's
        // widened getLong() path: an overflowing INT runtime-const product (:b0::INT * 17_161::SHORT)
        // read through a LONG-promoting multiply by a per-row LONG column, inside an async (parallel)
        // filter. The INT wrapper is read-only after init(), so all four workers share one instance;
        // this asserts they concurrently read the widened long correctly, matching the literal form
        // whose constants fold at compile time. 166_478 * 17_161 = 2_856_928_958 overflows INT
        // (getInt() wraps to -1_438_038_338, getLong() widens to +2_856_928_958), so the product
        // with the positive LONG column is positive on every row and the filter keeps them all.
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE t AS (" +
                                    "  SELECT (x * 1_000_000)::timestamp ts, x::long bigv" +
                                    "  FROM long_sequence(1000)" +
                                    ") TIMESTAMP(ts) PARTITION BY NONE",
                            sqlExecutionContext
                    );

                    // prove the async (parallel) filter path is taken for this table/config
                    assertQuery("SELECT bigv FROM t WHERE (166_478 * 17_161::SHORT) * bigv > 0")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -------------------------------------
                                    | Id | Operation  | Table | Workers |
                                    -------------------------------------
                                    |* 0 | Table Scan | t     |       1 |
                                    -------------------------------------
                                    
                                      0 - filter: -1438038338 * bigv > 0
                                    """)
                            .assertsPlanContaining("Async");

                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr("b0", "166478");

                    // folded ($b0-derived) INT runtime-const vs literal, both executed in parallel
                    TestUtils.assertSqlCursors(
                            compiler,
                            sqlExecutionContext,
                            "SELECT bigv FROM t WHERE (166_478 * 17_161::SHORT) * bigv > 0",
                            "SELECT bigv FROM t WHERE (:b0::INT * 17_161::SHORT) * bigv > 0",
                            LOG,
                            false
                    );
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testEndToEndParallelFilterSharesFoldedThreshold() throws Exception {
        // Highest-risk path: a folded runtime-constant threshold in a WHERE predicate, shared across
        // (thread-safe) or cloned per (non-thread-safe) parallel-filter workers reading the cached
        // fields. We filter on ts2, a non-designated timestamp, so the planner keeps it a real (parallel)
        // filter rather than rewriting it into a designated-timestamp interval scan. The plan check
        // proves the async filter engaged; the cursor comparison proves the folded result matches the
        // literal-threshold reference, which folds at compile time.
        final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE trades AS (" +
                                    "  SELECT (x * 1_000_000)::timestamp ts, (x * 1_000_000)::timestamp ts2, x amount" +
                                    "  FROM long_sequence(1000)" +
                                    ") TIMESTAMP(ts) PARTITION BY NONE",
                            sqlExecutionContext
                    );

                    // prove the async (parallel) filter path is taken for this table/config
                    assertQuery("SELECT ts2, amount FROM trades WHERE ts2 >= dateadd('s', -2, 500_000_000::timestamp)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Table Scan", "trades", "filter: ts2 >= 498000000::TIMESTAMP")
                            .assertsPlanContaining("Async");

                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setTimestamp(0, 500_000_000L);

                    // folded ($1-derived) threshold vs. literal threshold, both executed in parallel
                    TestUtils.assertSqlCursors(
                            compiler,
                            sqlExecutionContext,
                            "SELECT ts2, amount FROM trades WHERE ts2 >= dateadd('s', -2, 500_000_000::timestamp)",
                            "SELECT ts2, amount FROM trades WHERE ts2 >= dateadd('s', -2, $1::timestamp)",
                            LOG,
                            false
                    );
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testEndToEndParallelGroupByReadsIntRuntimeConstViaGetLong() throws Exception {
        // The GROUP BY twin of testEndToEndParallelFilterReadsIntRuntimeConstViaGetLong, and the shape
        // that makes the INT wrapper's thread-safety load-bearing: mode() over a boolean whose right
        // operand is an overflowing INT runtime-const product, read at LONG width. ModeBooleanGroupByFunction
        // keeps no map and once hard-coded isThreadSafe()=true, so every parallel worker gets the *same*
        // wrapper instance regardless of what the wrapper reports - a wrapper that mutated a field on the
        // first getLong() would race here. The wrapper is now read-only after init(), so sharing is safe.
        //
        // 786_870_912 * 8 = 6_294_967_296 overflows INT and wraps to 2_000_000_000. l is LONG, so
        // "l > product" resolves the LONG comparison, which reads the INT product through getLong() -
        // an exact sign extension of the wrap. Every worker must see that same threshold: reading a
        // stale or re-derived value here would move the boundary and change each group's mode.
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE t AS (" +
                                    "  SELECT (x * 1_000_000)::timestamp ts, (x % 4)::int k, (x * 5_000_000)::long l" +
                                    "  FROM long_sequence(1000)" +
                                    ") TIMESTAMP(ts) PARTITION BY NONE",
                            sqlExecutionContext
                    );

                    // prove the async (parallel) GROUP BY path is taken for this table/config
                    assertQuery("SELECT k, mode(l > 786_870_912 * 8::SHORT) m FROM t ORDER BY k")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -----------------------------------------
                                    | Id | Operation      | Table | Workers |
                                    -----------------------------------------
                                    |  0 | Sort           |       |       1 |
                                    |  1 | └─Group By     |       |       1 |
                                    |  2 |   └─Table Scan | t     |       1 |
                                    -----------------------------------------
                                    
                                      0 - keys: [k]
                                      1 - keys: [k]
                                          values: [mode(l > 2000000000) AS m]
                                    """)
                            .assertsPlanContaining("Async Group By");

                    // l straddles the wrapped threshold, so the booleans genuinely vary inside every
                    // group (600 of the 1000 rows are true) and each group's mode resolves to true.
                    assertQuery("SELECT k, mode(l > 786_870_912 * 8::SHORT) m FROM t ORDER BY k")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\tm
                                    0\ttrue
                                    1\ttrue
                                    2\ttrue
                                    3\ttrue
                                    """);

                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr("b0", "166478");

                    // folded ($b0-derived) INT runtime-const vs literal, both executed in parallel
                    TestUtils.assertSqlCursors(
                            compiler,
                            sqlExecutionContext,
                            "SELECT k, mode(l > 166_478 * 17_161::SHORT) m FROM t ORDER BY k",
                            "SELECT k, mode(l > :b0::INT * 17_161::SHORT) m FROM t ORDER BY k",
                            LOG,
                            false
                    );
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testEndToEndPlanIsTransparent() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trades AS (" +
                            "  SELECT (x * 1_000_000)::timestamp ts, x amount FROM long_sequence(10)" +
                            ") TIMESTAMP(ts) PARTITION BY NONE"
            );

            // the wrapper delegates toPlan() to its arg, so it stays invisible in plans
            StringSink planSink = new StringSink();
            printSql(
                    "EXPLAIN SELECT sum(CASE WHEN ts >= dateadd('s', -2, now()) THEN amount ELSE 0 END) s FROM trades",
                    planSink
            );
            String plan = planSink.toString();
            assertFalse("wrapper must not leak into the plan: " + plan, plan.contains("RuntimeConst"));
            assertTrue("plan should still mention the folded dateadd subtree: " + plan, plan.contains("dateadd"));
        });
    }

    @Test
    public void testEndToEndRebindRefreshesCachedThreshold() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trades AS (" +
                            "  SELECT (x * 1_000_000)::timestamp ts, x amount FROM long_sequence(10)" +
                            ") TIMESTAMP(ts) PARTITION BY NONE"
            );

            // The wrapper caches its value once per cursor in init(), not once forever. Re-binding $1 and
            // re-running the SAME compiled factory must re-evaluate the folded threshold via init(), not
            // reuse the value cached on the previous run - the core hazard of a cached runtime constant.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 6_000_000L);
            try (RecordCursorFactory factory = select(
                    "SELECT sum(CASE WHEN ts >= dateadd('s', -2, $1::timestamp) THEN amount ELSE 0 END) s FROM trades"
            )) {
                // first run: threshold 6s - 2s = 4s -> rows ts >= 4s carry amount 4..10 -> 49
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                }
                TestUtils.assertEquals("s\n49\n", sink);

                // re-bind and re-run the same factory: threshold 9s - 2s = 7s -> rows 7..10 -> 34
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 9_000_000L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                }
                TestUtils.assertEquals("s\n34\n", sink);
            }
        });
    }

    @Test
    public void testEndToEndVarcharEqJsonExtractRegression() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t2 AS (SELECT ('{\"k\":\"v' || x || '\"}')::varchar j, ('v' || x)::varchar label FROM long_sequence(3))");

            // Same root cause, different consumer: EqVarcharFunctionFactory builds a HalfRuntimeConstFunc
            // when a side reports isRuntimeConstant(), caching right.getVarcharA(null) in init() - which
            // NPE'd on a per-row json_extract column (pre-existing latent bug). json_extract now reports
            // false, so equality falls back to per-row evaluation; every row matches the all-rows reference.
            assertSqlCursors(
                    "SELECT count(*) c FROM t2 WHERE label = label",
                    "SELECT count(*) c FROM t2 WHERE label = json_extract(j, '$.k')"
            );
        });
    }

    @Test
    public void testEndToEndWhereFilterThreshold() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE trades AS (" +
                            "  SELECT (x * 1_000_000)::timestamp ts, (x * 1_000_000)::timestamp ts2, x amount" +
                            "  FROM long_sequence(10)" +
                            ") TIMESTAMP(ts) PARTITION BY NONE"
            );

            // The PR names WHERE filters as a primary use case. Put the folded runtime-constant threshold
            // directly in the predicate. We filter on ts2 (a non-designated timestamp) so it stays a real
            // per-row filter rather than a designated-timestamp interval scan, and assert it matches the
            // literal-threshold reference, which folds at compile time.
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 6_000_000L);

            assertSqlCursors(
                    "SELECT ts2, amount FROM trades WHERE ts2 >= dateadd('s', -2, 6_000_000::timestamp)",
                    "SELECT ts2, amount FROM trades WHERE ts2 >= dateadd('s', -2, $1::timestamp)"
            );

            // threshold 6s - 2s = 4s; ts2 = x seconds -> rows x in 4..10 -> sum(amount) 49
            assertQuery("SELECT sum(amount) s FROM trades WHERE ts2 >= dateadd('s', -2, $1::timestamp)")
                    .noRandomAccess()
                    .expectSize()
                    .returns("s\n49\n");
        });
    }

    @Test
    public void testAllFoldableTypesDeferRuntimeErrorsUntilRead() throws SqlException {
        // Every foldable wrapper must defer deferrable runtime errors from init() until a getter
        // actually runs, throw a fresh exception on each read, rethrow non-deferrable errors
        // immediately from init(), and clear hasInitError on a subsequent valid re-init().
        // 0 = throw ImplicitCastException, 1 = throw non-critical CairoException,
        // 2 = return value, 3 = throw NPE (non-deferrable), 4 = throw once in init then return value.
        final int[] mode = {0};
        final int[] reads = {0};

        // BOOLEAN
        assertDeferredErrorLifecycle(
                new BooleanFunction() {
                    @Override
                    public boolean getBool(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.BOOLEAN, "bad_bool", "deferred bool error");
                        return true;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getBool(null), true, "deferred bool error"
        );

        // BYTE
        assertDeferredErrorLifecycle(
                new ByteFunction() {
                    @Override
                    public byte getByte(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.BYTE, "bad_byte", "deferred byte error");
                        return (byte) 7;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getByte(null), (byte) 7, "deferred byte error"
        );

        // SHORT
        assertDeferredErrorLifecycle(
                new ShortFunction() {
                    @Override
                    public short getShort(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.SHORT, "bad_short", "deferred short error");
                        return (short) 123;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getShort(null), (short) 123, "deferred short error"
        );

        // CHAR
        assertDeferredErrorLifecycle(
                new CharFunction() {
                    @Override
                    public char getChar(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.CHAR, "bad_char", "deferred char error");
                        return 'Z';
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getChar(null), 'Z', "deferred char error"
        );

        // INT (also checks widening getters getLong() and getDouble() when deferred)
        assertDeferredErrorLifecycle(
                new IntFunction() {
                    @Override
                    public int getInt(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.INT, "bad_int", "deferred int error");
                        return 42;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getInt(null), 42, "deferred int error"
        );
        {
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    throw ImplicitCastException.inconvertibleValue("bad_widen", ColumnType.STRING, ColumnType.INT);
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                f.init(null, sqlExecutionContext);
                try {
                    f.getLong(null);
                    fail("expected ImplicitCastException from getLong()");
                } catch (ImplicitCastException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "bad_widen");
                }
                try {
                    f.getDouble(null);
                    fail("expected ImplicitCastException from getDouble()");
                } catch (ImplicitCastException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "bad_widen");
                }
            } finally {
                f.close();
            }
        }

        // LONG
        assertDeferredErrorLifecycle(
                new LongFunction() {
                    @Override
                    public long getLong(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.LONG, "bad_long", "deferred long error");
                        return 9_000_000_000L;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getLong(null), 9_000_000_000L, "deferred long error"
        );

        // FLOAT
        assertDeferredErrorLifecycle(
                new FloatFunction() {
                    @Override
                    public float getFloat(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.FLOAT, "bad_float", "deferred float error");
                        return 1.5f;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getFloat(null), 1.5f, "deferred float error"
        );

        // DOUBLE
        assertDeferredErrorLifecycle(
                new DoubleFunction() {
                    @Override
                    public double getDouble(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.DOUBLE, "bad_double", "deferred double error");
                        return 2.5;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getDouble(null), 2.5, "deferred double error"
        );

        // DATE
        assertDeferredErrorLifecycle(
                new DateFunction() {
                    @Override
                    public long getDate(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.DATE, "bad_date", "deferred date error");
                        return 1_700_000_000_000L;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getDate(null), 1_700_000_000_000L, "deferred date error"
        );

        // TIMESTAMP
        assertDeferredErrorLifecycle(
                new TimestampFunction(ColumnType.TIMESTAMP_NANO) {
                    @Override
                    public long getTimestamp(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.TIMESTAMP_NANO, "bad_ts", "deferred ts error");
                        return 555_000_000L;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getTimestamp(null), 555_000_000L, "deferred ts error"
        );

        // IPv4
        assertDeferredErrorLifecycle(
                new IPv4Function() {
                    @Override
                    public int getIPv4(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.IPv4, "bad_ip", "deferred ip error");
                        return 0x7f000001;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getIPv4(null), 0x7f000001, "deferred ip error"
        );

        // GEOBYTE
        assertDeferredErrorLifecycle(
                new GeoByteFunction(ColumnType.getGeoHashTypeWithBits(5)) {
                    @Override
                    public byte getGeoByte(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.GEOBYTE, "bad_gb", "deferred gb error");
                        return (byte) 9;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getGeoByte(null), (byte) 9, "deferred gb error"
        );

        // GEOSHORT
        assertDeferredErrorLifecycle(
                new GeoShortFunction(ColumnType.getGeoHashTypeWithBits(12)) {
                    @Override
                    public short getGeoShort(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.GEOSHORT, "bad_gs", "deferred gs error");
                        return (short) 42;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getGeoShort(null), (short) 42, "deferred gs error"
        );

        // GEOINT
        assertDeferredErrorLifecycle(
                new GeoIntFunction(ColumnType.getGeoHashTypeWithBits(24)) {
                    @Override
                    public int getGeoInt(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.GEOINT, "bad_gi", "deferred gi error");
                        return 12_345;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getGeoInt(null), 12_345, "deferred gi error"
        );

        // GEOLONG
        assertDeferredErrorLifecycle(
                new GeoLongFunction(ColumnType.getGeoHashTypeWithBits(40)) {
                    @Override
                    public long getGeoLong(Record rec) {
                        maybeThrowDeferred(mode[0], ++reads[0], ColumnType.GEOLONG, "bad_gl", "deferred gl error");
                        return 123_456_789L;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }
                },
                mode, reads, f -> f.getGeoLong(null), 123_456_789L, "deferred gl error"
        );

        // UUID: throwing on lo, throwing on hi, non-deferrable NPE, and recovery on re-init
        {
            final int[] uuidMode = {0}; // 0=lo throws, 1=hi throws, 2=valid, 3=NPE
            final int[] uuidReads = {0};
            final RuntimeConstFunction f = RuntimeConstFunction.newInstance(new UuidFunction() {
                @Override
                public long getLong128Hi(Record rec) {
                    uuidReads[0]++;
                    if (uuidMode[0] == 1) {
                        throw CairoException.nonCritical().put("deferred uuid hi");
                    }
                    if (uuidMode[0] == 3) {
                        throw new NullPointerException("uuid bug");
                    }
                    return 0x1122334455667788L;
                }

                @Override
                public long getLong128Lo(Record rec) {
                    uuidReads[0]++;
                    if (uuidMode[0] == 0) {
                        throw ImplicitCastException.inconvertibleValue("bad_uuid_lo", ColumnType.STRING, ColumnType.UUID);
                    }
                    return 0x8877665544332211L;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            });
            try {
                // lo throws in init -> deferred; hi still delegates cleanly, lo throws fresh errors
                uuidMode[0] = 0;
                f.init(null, sqlExecutionContext);
                assertEquals(0x1122334455667788L, f.getLong128Hi(null));
                ImplicitCastException first = null;
                try {
                    f.getLong128Lo(null);
                    fail("expected ImplicitCastException from getLong128Lo");
                } catch (ImplicitCastException e) {
                    first = e;
                    TestUtils.assertContains(e.getFlyweightMessage(), "bad_uuid_lo");
                }
                try {
                    f.getLong128Lo(null);
                    fail("expected fresh ImplicitCastException");
                } catch (ImplicitCastException second) {
                    assertNotSame(first, second);
                }

                // hi throws in init -> deferred; lo delegates cleanly, hi throws
                uuidMode[0] = 1;
                f.init(null, sqlExecutionContext);
                assertEquals(0x8877665544332211L, f.getLong128Lo(null));
                try {
                    f.getLong128Hi(null);
                    fail("expected CairoException from getLong128Hi");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "deferred uuid hi");
                }

                // valid re-init clears hasInitError and caches both halves
                uuidMode[0] = 2;
                uuidReads[0] = 0;
                f.init(null, sqlExecutionContext);
                assertEquals(2, uuidReads[0]);
                assertEquals(0x8877665544332211L, f.getLong128Lo(null));
                assertEquals(0x1122334455667788L, f.getLong128Hi(null));
                assertEquals(2, uuidReads[0]);

                // non-deferrable NPE propagates directly from init()
                uuidMode[0] = 3;
                try {
                    f.init(null, sqlExecutionContext);
                    fail("expected NullPointerException from init()");
                } catch (NullPointerException expected) {
                    assertEquals("uuid bug", expected.getMessage());
                }
            } finally {
                f.close();
            }
        }
    }

    @Test
    public void testIsDeferrableRuntimeErrorClassification() throws SqlException {
        // Deferrable value/data errors
        assertTrue(RuntimeConstFunction.isDeferrableRuntimeError(
                ImplicitCastException.inconvertibleValue("bad", ColumnType.STRING, ColumnType.INT)
        ));
        assertTrue(RuntimeConstFunction.isDeferrableRuntimeError(new UnsupportedOperationException("width mismatch")));
        assertTrue(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.nonCritical().put("out of bounds")));
        assertTrue(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.malformedUtf8().put("bad utf8")));
        assertTrue(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.schemaMismatch().put("bad schema")));

        // Non-deferrable CairoExceptions: non-NON_CRITICAL errnos (including non-critical table errors
        // and data-sync failures, which always carry a critical OS errno)
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.critical(1).put("io")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.dataSyncFailureCarry(5, "fsync")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(
                CairoException.tableDropped(new TableToken("t", "t", null, 1, false, false, false))
        ));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(
                CairoException.tableSuspended(new TableToken("t", "t", null, 1, false, false, false))
        ));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.tableSuspended("t")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.tableDoesNotExist("t")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.partitionManipulationRecoverable().put("p")));

        // Non-deferrable CairoException flags on NON_CRITICAL errno
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.nonCritical().setOutOfMemory(true).put("oom")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.queryTimedOut()));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(
                CairoException.nonCritical()
                        .put("wait_wal_table aborted, connection closing [tableName=t]")
                        .setInterruptionReason(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION)
        ));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.nonCritical().setCancellation(true).put("cancelled")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.authorization().put("denied")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.readOnlyAccess()));
        final CairoException housekeeping = CairoException.nonCritical().put("housekeeping");
        housekeeping.setHousekeeping(true);
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(housekeeping));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(CairoException.preferencesOutOfDate(1, 2)));

        // Non-deferrable programming errors
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(new NullPointerException("bug")));
        assertFalse(RuntimeConstFunction.isDeferrableRuntimeError(new IllegalStateException("bug")));

        // arg.init() errors (SqlException and RuntimeException) stay outside the try block and
        // propagate directly from init(); java.lang.Error also propagates untouched.
        final RuntimeConstFunction sqlExFn = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return 0;
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                throw SqlException.$(0, "init failed");
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        });
        try {
            sqlExFn.init(null, sqlExecutionContext);
            fail("expected SqlException from arg.init()");
        } catch (SqlException expected) {
            TestUtils.assertContains(expected.getFlyweightMessage(), "init failed");
        } finally {
            sqlExFn.close();
        }

        final RuntimeConstFunction runtimeInitExFn = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return 0;
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                throw ImplicitCastException.inconvertibleValue("from_init", ColumnType.STRING, ColumnType.INT);
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        });
        try {
            runtimeInitExFn.init(null, sqlExecutionContext);
            fail("expected ImplicitCastException from arg.init() not to be caught");
        } catch (ImplicitCastException expected) {
            TestUtils.assertContains(expected.getFlyweightMessage(), "from_init");
        } finally {
            runtimeInitExFn.close();
        }

        final RuntimeConstFunction errorFn = RuntimeConstFunction.newInstance(new IntFunction() {
            @Override
            public int getInt(Record rec) {
                throw new AssertionError("fatal error");
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        });
        try {
            errorFn.init(null, sqlExecutionContext);
            fail("expected AssertionError from init()");
        } catch (AssertionError expected) {
            assertEquals("fatal error", expected.getMessage());
        } finally {
            errorFn.close();
        }
    }

    @Test
    public void testEndToEndGuardedThrowingSubtreesNotEvaluatedInInit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (0), (0)");
            execute("CREATE TABLE empty_t (x INT)");

            // CASE WHEN: direct boundary, nested inner boundary, and second WHEN with STRING bind
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_number");
            assertQuery("SELECT CASE WHEN x = 0 THEN 0 ELSE (1 + $1) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");
            assertQuery("SELECT CASE WHEN x = 0 THEN 0 ELSE (x + (1 + $1)) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");
            assertQuery("SELECT CASE WHEN x = 0 THEN 0 WHEN (1 + $1) > 0 THEN 1 ELSE 2 END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");

            // SWITCH and COALESCE (direct and nested)
            assertQuery("SELECT CASE x WHEN 0 THEN 0 ELSE (1 + $1) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");
            assertQuery("SELECT coalesce(x, 1 + $1) r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");
            assertQuery("SELECT coalesce(x, x + (1 + $1)) r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");

            // AND and OR short-circuit (direct and nested)
            assertQuery("SELECT x FROM t WHERE x = 1 AND (1 + $1) > 0")
                    .noLeakCheck()
                    .returns("x\n");
            assertQuery("SELECT x FROM t WHERE x = 1 AND x < (1 + $1)")
                    .noLeakCheck()
                    .returns("x\n");
            assertQuery("SELECT x FROM t WHERE x = 0 OR (1 + $1) > 0")
                    .noLeakCheck()
                    .returns("x\n0\n0\n");
            assertQuery("SELECT x FROM t WHERE x = 0 OR x < (1 + $1)")
                    .noLeakCheck()
                    .returns("x\n0\n0\n");

            // Empty table (0 rows) must not throw from folded runtime constants
            assertQuery("SELECT x FROM empty_t WHERE x < (1 + $1)")
                    .noLeakCheck()
                    .returns("x\n");
            assertQuery("SELECT x + (1 + $1) r FROM empty_t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n");

            // CHAR -> INT cast in guarded CASE
            bindVariableService.clear();
            bindVariableService.setChar(0, 'a');
            assertQuery("SELECT CASE WHEN x = 0 THEN 0 ELSE cast($1 AS int) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");

            // Column-guarded CASE with bind guard
            bindVariableService.clear();
            bindVariableService.setStr(0, "str");
            bindVariableService.setChar(1, 'a');
            assertQuery("SELECT CASE WHEN x = 1 AND $1 = 'int' THEN cast($2 AS int) ELSE 0 END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");

            // Out-of-range TIMESTAMP -> TIMESTAMP_NS cast in guarded CASE
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 253_402_214_400_000_000L);
            assertQuery("SELECT CASE WHEN x = 0 THEN 0::timestamp_ns ELSE cast($1 AS timestamp_ns) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n1970-01-01T00:00:00.000000000Z\n1970-01-01T00:00:00.000000000Z\n");

            // Non-critical CairoException: dim_length out of bounds
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertQuery("SELECT CASE WHEN x = 0 THEN 0 ELSE dim_length(ARRAY[1.0], $1 + 1) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");
            assertQuery("SELECT x FROM t WHERE x = 1 AND dim_length(ARRAY[1.0], $1 + 1) > 0")
                    .noLeakCheck()
                    .returns("x\n");

            // Non-critical CairoException: dateadd with null stride
            bindVariableService.clear();
            bindVariableService.setChar(0, 'd');
            assertQuery("SELECT CASE WHEN x = 0 THEN 0::timestamp ELSE dateadd($1, null::int, now()) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n1970-01-01T00:00:00.000000Z\n1970-01-01T00:00:00.000000Z\n");

            // No bind variables at all (now() is runtime constant)
            bindVariableService.clear();
            assertQuery("SELECT CASE WHEN x = 0 THEN 0 ELSE (1 + cast(now() AS string)) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n0\n0\n");
            assertQuery("SELECT CASE WHEN x = 0 THEN 0::timestamp_ns ELSE cast(dateadd('y', 1000, now()) AS timestamp_ns) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\n1970-01-01T00:00:00.000000000Z\n1970-01-01T00:00:00.000000000Z\n");
            assertQuery("SELECT x FROM t WHERE x = 1 AND (1 + cast(now() AS string)) > 0")
                    .noLeakCheck()
                    .returns("x\n");

            // DECIMAL overflow and division by zero inside foldable BOOLEAN comparisons
            bindVariableService.clear();
            bindVariableService.setInt(0, 999);
            assertQuery("SELECT CASE WHEN x = 0 THEN false ELSE (cast($1 AS decimal(2, 0)) > 0) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\nfalse\nfalse\n");
            assertQuery("SELECT x FROM t WHERE x = 1 AND cast($1 AS decimal(2, 0)) > 0")
                    .noLeakCheck()
                    .returns("x\n");

            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery("SELECT CASE WHEN x = 0 THEN false ELSE (1m / cast($1 AS decimal(10, 0)) > 0m) END r FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("r\nfalse\nfalse\n");

            // Reached branches must still throw their exact runtime errors
            bindVariableService.clear();
            bindVariableService.setStr(0, "bad_reached");
            assertQueryThrows("SELECT CASE WHEN x = 1 THEN 0 ELSE (1 + $1) END r FROM t", ImplicitCastException.class, "bad_reached");
            assertQueryThrows("SELECT x FROM t WHERE x = 0 AND (1 + $1) > 0", ImplicitCastException.class, "bad_reached");
            assertQueryThrows("SELECT x FROM t WHERE x = 1 OR x < (1 + $1)", ImplicitCastException.class, "bad_reached");

            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertQueryThrows("SELECT CASE WHEN x = 1 THEN 0 ELSE dim_length(ARRAY[1.0], $1 + 1) END r FROM t", CairoException.class, "array dimension out of bounds");

            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQueryThrows("SELECT CASE WHEN x = 1 THEN false ELSE (1m / cast($1 AS decimal(10, 0)) > 0m) END r FROM t", CairoException.class, "Division by zero");

            // Rebinding a single compiled factory across bad -> good -> bad2
            bindVariableService.clear();
            bindVariableService.setStr(0, "bad_first");
            try (RecordCursorFactory factory = select("SELECT CASE WHEN x = 1 THEN 0 ELSE (1 + $1) END r FROM t")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    fail("expected ImplicitCastException for bad_first");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "bad_first");
                }

                bindVariableService.clear();
                bindVariableService.setStr(0, "41");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                }
                TestUtils.assertEquals("r\n42\n42\n", sink);

                bindVariableService.clear();
                bindVariableService.setStr(0, "bad_second");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    fail("expected ImplicitCastException for bad_second");
                } catch (ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "bad_second");
                }
            }
        });
    }

    @Test
    public void testEndToEndParallelFilterAndGroupByDeferThrowingSubtree() throws Exception {
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE t AS (" +
                                    "  SELECT (x * 1_000_000)::timestamp ts, (x % 4)::int k, x::int v" +
                                    "  FROM long_sequence(1000)" +
                                    ") TIMESTAMP(ts) PARTITION BY NONE",
                            sqlExecutionContext
                    );

                    // Prove parallel Async Filter and Async Group By engage for these shapes
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr(0, "not_a_number");

                    assertQuery("SELECT v FROM t WHERE v < 0 AND v < (1 + $1)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -------------------------------------
                                    | Id | Operation  | Table | Workers |
                                    -------------------------------------
                                    |* 0 | Table Scan | t     |       1 |
                                    -------------------------------------
                                    
                                      0 - filter: v < 0 AND v < 1 + $1
                                    """)
                            .withPlanContaining("Async")
                            .returns("v\n");

                    assertQuery("SELECT k, sum(CASE WHEN v > 0 THEN v ELSE (1 + $1) END) s FROM t ORDER BY k")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -----------------------------------------
                                    | Id | Operation      | Table | Workers |
                                    -----------------------------------------
                                    |  0 | Sort           |       |       1 |
                                    |  1 | └─Group By     |       |       1 |
                                    |  2 |   └─Table Scan | t     |       1 |
                                    -----------------------------------------
                                    
                                      0 - keys: [k]
                                      1 - keys: [k]
                                          values: [sum(case(v > 0, v, 1 + $1)) AS s]
                                    """)
                            .withPlanContaining("Async Group By")
                            .expectSize()
                            .returns("""
                                    k\ts
                                    0\t125500
                                    1\t124750
                                    2\t125000
                                    3\t125250
                                    """);

                    // When the branch IS reached across 4 parallel workers, each worker throws a
                    // fresh ImplicitCastException (no shared mutable Throwable / self-suppression).
                    try (RecordCursorFactory factory = compiler.compile("SELECT v FROM t WHERE v > 0 AND v < (1 + $1)", sqlExecutionContext).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                // consume
                            }
                            fail("expected ImplicitCastException on reached parallel filter");
                        } catch (ImplicitCastException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "not_a_number");
                        }
                    }

                    // Engine remains healthy after parallel failure
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setStr(0, "3");
                    assertQuery("SELECT v FROM t WHERE v > 0 AND v < (1 + $1) ORDER BY v")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .returns("v\n1\n2\n3\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testAllFoldableTypesOfferStateAndReleaseArgInInit() throws SqlException {
        final Function nonMatching = new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return 0;
            }
        };

        // BOOLEAN
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new BooleanFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public boolean getBool(Record rec) {
                            return state.onRead(ColumnType.BOOLEAN, true, false);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getBool(null),
                Boolean.TRUE,
                Boolean.FALSE,
                1,
                nonMatching
        );

        // BYTE
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new ByteFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public byte getByte(Record rec) {
                            return state.onRead(ColumnType.BYTE, (byte) 17, (byte) 42);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getByte(null),
                (byte) 17,
                (byte) 42,
                1,
                nonMatching
        );

        // SHORT
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new ShortFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public short getShort(Record rec) {
                            return state.onRead(ColumnType.SHORT, (short) 1_234, (short) 5_678);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getShort(null),
                (short) 1_234,
                (short) 5_678,
                1,
                nonMatching
        );

        // CHAR
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new CharFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public char getChar(Record rec) {
                            return state.onRead(ColumnType.CHAR, 'A', 'Z');
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getChar(null),
                'A',
                'Z',
                1,
                nonMatching
        );

        // INT
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new IntFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public int getInt(Record rec) {
                            return state.onRead(ColumnType.INT, 100_001, 200_002);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getInt(null),
                100_001,
                200_002,
                1,
                nonMatching
        );

        // LONG
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new LongFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public long getLong(Record rec) {
                            return state.onRead(ColumnType.LONG, 1_111_111_111L, 2_222_222_222L);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getLong(null),
                1_111_111_111L,
                2_222_222_222L,
                1,
                nonMatching
        );

        // FLOAT
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new FloatFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public float getFloat(Record rec) {
                            return state.onRead(ColumnType.FLOAT, 1.5f, 3.25f);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getFloat(null),
                1.5f,
                3.25f,
                1,
                nonMatching
        );

        // DOUBLE
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new DoubleFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public double getDouble(Record rec) {
                            return state.onRead(ColumnType.DOUBLE, 12.75, -9.5);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getDouble(null),
                12.75,
                -9.5,
                1,
                nonMatching
        );

        // DATE
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new DateFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public long getDate(Record rec) {
                            return state.onRead(ColumnType.DATE, 1_700_000_000_000L, 1_800_000_000_000L);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getDate(null),
                1_700_000_000_000L,
                1_800_000_000_000L,
                1,
                nonMatching
        );

        // TIMESTAMP
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new TimestampFunction(ColumnType.TIMESTAMP_MICRO) {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public long getTimestamp(Record rec) {
                            return state.onRead(ColumnType.TIMESTAMP_MICRO, 1_704_067_200_000_000L, 1_704_153_600_000_000L);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getTimestamp(null),
                1_704_067_200_000_000L,
                1_704_153_600_000_000L,
                1,
                nonMatching
        );

        // IPv4
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new IPv4Function() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public int getIPv4(Record rec) {
                            return state.onRead(ColumnType.IPv4, 0x0A_00_00_01, 0x7F_00_00_01);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getIPv4(null),
                0x0A_00_00_01,
                0x7F_00_00_01,
                1,
                nonMatching
        );

        // GEOBYTE
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new GeoByteFunction(ColumnType.getGeoHashTypeWithBits(5)) {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public byte getGeoByte(Record rec) {
                            return state.onRead(ColumnType.GEOBYTE, (byte) 7, (byte) 19);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getGeoByte(null),
                (byte) 7,
                (byte) 19,
                1,
                nonMatching
        );

        // GEOSHORT
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new GeoShortFunction(ColumnType.getGeoHashTypeWithBits(12)) {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public short getGeoShort(Record rec) {
                            return state.onRead(ColumnType.GEOSHORT, (short) 101, (short) 202);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getGeoShort(null),
                (short) 101,
                (short) 202,
                1,
                nonMatching
        );

        // GEOINT
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new GeoIntFunction(ColumnType.getGeoHashTypeWithBits(24)) {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public int getGeoInt(Record rec) {
                            return state.onRead(ColumnType.GEOINT, 12_345, 54_321);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getGeoInt(null),
                12_345,
                54_321,
                1,
                nonMatching
        );

        // GEOLONG
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new GeoLongFunction(ColumnType.getGeoHashTypeWithBits(40)) {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public long getGeoLong(Record rec) {
                            return state.onRead(ColumnType.GEOLONG, 123_456_789L, 987_654_321L);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getGeoLong(null),
                123_456_789L,
                987_654_321L,
                1,
                nonMatching
        );

        // UUID (caches and offers both lo and hi halves)
        assertOfferStateAndCursorClosedLifecycle(
                () -> {
                    final TrackedState state = new TrackedState();
                    return new TrackedArg(state, new UuidFunction() {
                        @Override
                        public void cursorClosed() {
                            state.onCursorClosed();
                        }

                        @Override
                        public long getLong128Hi(Record rec) {
                            return state.onRead(ColumnType.UUID, 0x1122334455667788L, 0x2233445566778899L);
                        }

                        @Override
                        public long getLong128Lo(Record rec) {
                            return state.onRead(ColumnType.UUID, 0x8877665544332211L, 0x9988776655443322L);
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            state.onInit();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public void offerStateTo(Function that) {
                            state.offerCount++;
                        }
                    });
                },
                f -> f.getLong128Lo(null) + ":" + f.getLong128Hi(null),
                0x8877665544332211L + ":" + 0x1122334455667788L,
                0x9988776655443322L + ":" + 0x2233445566778899L,
                2,
                nonMatching
        );
    }

    private void assertOfferStateAndCursorClosedLifecycle(
            Supplier<TrackedArg> argFactory,
            ValueReader reader,
            Object val1,
            Object val2,
            int readsPerEval,
            Function nonMatching
    ) throws SqlException {
        final TrackedArg ownerTracked = argFactory.get();
        final TrackedArg cloneTracked = argFactory.get();
        final TrackedState ownerState = ownerTracked.state;
        final TrackedState cloneState = cloneTracked.state;
        final RuntimeConstFunction owner = RuntimeConstFunction.newInstance(ownerTracked.fn);
        final RuntimeConstFunction clone = RuntimeConstFunction.newInstance(cloneTracked.fn);
        try {
            // 1. Owner init evaluates once and releases arg immediately via cursorClosed().
            ownerState.mode = TrackedState.MODE_VAL1;
            owner.init(null, sqlExecutionContext);
            assertEquals(1, ownerState.initCount);
            assertEquals(readsPerEval, ownerState.readCount);
            assertEquals(1, ownerState.cursorClosedCount);
            assertEquals(val1, reader.read(owner));
            assertEquals(readsPerEval, ownerState.readCount);
            owner.cursorClosed();
            assertEquals(1, ownerState.cursorClosedCount);

            // 2. offerStateTo ignores a non-matching function type.
            owner.offerStateTo(nonMatching);
            assertEquals(0, ownerState.offerCount);

            // 3. offerStateTo(clone) + clone.init() serves the cached value without touching clone's arg.
            owner.offerStateTo(clone);
            assertEquals(1, ownerState.offerCount);
            clone.init(null, sqlExecutionContext);
            assertEquals(0, cloneState.initCount);
            assertEquals(0, cloneState.readCount);
            assertEquals(0, cloneState.cursorClosedCount);
            assertEquals(val1, reader.read(clone));
            assertEquals(0, cloneState.readCount);
            clone.cursorClosed();
            assertEquals(0, cloneState.cursorClosedCount);

            // 4. Direct clone.init() without a preceding offerStateTo() evaluates fresh.
            cloneState.mode = TrackedState.MODE_VAL2;
            clone.init(null, sqlExecutionContext);
            assertEquals(1, cloneState.initCount);
            assertEquals(readsPerEval, cloneState.readCount);
            assertEquals(1, cloneState.cursorClosedCount);
            assertEquals(val2, reader.read(clone));

            // 5. Deferred error keeps owner arg open until cursorClosed(); clone initializes its own
            //    arg on offerStateTo + init without evaluating getXxx(), throws fresh on read, and
            //    deflates the leftover arg on an ERR -> OK transition even without cursorClosed().
            ownerState.mode = TrackedState.MODE_DEFERRABLE_ERR;
            cloneState.mode = TrackedState.MODE_DEFERRABLE_ERR;
            owner.init(null, sqlExecutionContext);
            assertEquals(2, ownerState.initCount);
            assertEquals(1, ownerState.cursorClosedCount);

            owner.offerStateTo(clone);
            assertEquals(2, ownerState.offerCount);
            final int cloneReadsBeforeErrInit = cloneState.readCount;
            clone.init(null, sqlExecutionContext);
            assertEquals(2, cloneState.initCount);
            assertEquals(cloneReadsBeforeErrInit, cloneState.readCount);
            assertEquals(1, cloneState.cursorClosedCount);
            try {
                reader.read(clone);
                fail("expected deferred ImplicitCastException on clone");
            } catch (ImplicitCastException expected) {
                TestUtils.assertContains(expected.getFlyweightMessage(), "deferred");
            }

            owner.cursorClosed();
            assertEquals(2, ownerState.cursorClosedCount);
            owner.cursorClosed();
            assertEquals(2, ownerState.cursorClosedCount);

            // ERR -> OK transition on clone without calling clone.cursorClosed() first.
            ownerState.mode = TrackedState.MODE_VAL2;
            owner.init(null, sqlExecutionContext);
            assertEquals(3, ownerState.cursorClosedCount);
            owner.offerStateTo(clone);
            clone.init(null, sqlExecutionContext);
            assertEquals(2, cloneState.initCount);
            assertEquals(2, cloneState.cursorClosedCount);
            assertEquals(val2, reader.read(clone));

            // 6. cursorClosed() clears an unconsumed offerStateTo() so a subsequent direct init() runs fresh.
            ownerState.mode = TrackedState.MODE_VAL1;
            owner.init(null, sqlExecutionContext);
            owner.offerStateTo(clone);
            clone.cursorClosed();
            cloneState.mode = TrackedState.MODE_VAL2;
            clone.init(null, sqlExecutionContext);
            assertEquals(3, cloneState.initCount);
            assertEquals(3, cloneState.cursorClosedCount);
            assertEquals(val2, reader.read(clone));

            // 7. Non-deferrable failures release arg immediately and fold cleanup failures into primary.
            final int ownerClosedBeforeOom = ownerState.cursorClosedCount;
            ownerState.mode = TrackedState.MODE_NON_DEFERRABLE_OOM;
            try {
                owner.init(null, sqlExecutionContext);
                fail("expected OOM CairoException from init()");
            } catch (CairoException expected) {
                assertTrue(expected.isOutOfMemory());
            }
            assertEquals(ownerClosedBeforeOom + 1, ownerState.cursorClosedCount);
            owner.cursorClosed();
            assertEquals(ownerClosedBeforeOom + 1, ownerState.cursorClosedCount);

            final RuntimeException cleanupFailure = new RuntimeException("cleanup boom");
            ownerState.mode = TrackedState.MODE_FATAL_ERROR;
            ownerState.cursorClosedFailure = cleanupFailure;
            try {
                owner.init(null, sqlExecutionContext);
                fail("expected AssertionError from init()");
            } catch (AssertionError expected) {
                assertEquals("fatal", expected.getMessage());
                assertArrayEquals(new Throwable[]{cleanupFailure}, expected.getSuppressed());
            } finally {
                ownerState.cursorClosedFailure = null;
            }
            assertEquals(ownerClosedBeforeOom + 2, ownerState.cursorClosedCount);
            owner.cursorClosed();
            assertEquals(ownerClosedBeforeOom + 2, ownerState.cursorClosedCount);

            // 8. Failure inside arg.init() keeps isArgOpen true so enclosing cursorClosed() cleans up.
            final int ownerClosedBeforeInitFail = ownerState.cursorClosedCount;
            final RuntimeException initFailure = new RuntimeException("arg init failed");
            ownerState.initFailure = initFailure;
            try {
                owner.init(null, sqlExecutionContext);
                fail("expected RuntimeException from arg.init()");
            } catch (RuntimeException expected) {
                assertSame(initFailure, expected);
            } finally {
                ownerState.initFailure = null;
            }
            assertEquals(ownerClosedBeforeInitFail, ownerState.cursorClosedCount);
            owner.cursorClosed();
            assertEquals(ownerClosedBeforeInitFail + 1, ownerState.cursorClosedCount);

            // 9. close() clears isArgOpen so a subsequent cursorClosed() does not resurrect arg.
            ownerState.mode = TrackedState.MODE_DEFERRABLE_ERR;
            owner.init(null, sqlExecutionContext);
            final int ownerClosedBeforeClose = ownerState.cursorClosedCount;
            owner.close();
            owner.cursorClosed();
            assertEquals(ownerClosedBeforeClose, ownerState.cursorClosedCount);
        } finally {
            owner.close();
            clone.close();
        }
    }

    private void assertCachedRoundTrip(Function arg, int[] counter, ValueReader reader, Object expected) throws SqlException {
        assertCachedRoundTrip(arg, counter, reader, expected, 1);
    }

    private void assertCachedRoundTrip(
            Function arg,
            int[] counter,
            ValueReader reader,
            Object expected,
            int expectedInitEvals
    ) throws SqlException {
        final RuntimeConstFunction f = RuntimeConstFunction.newInstance(arg);
        try {
            f.init(null, sqlExecutionContext);
            final int afterInit = counter[0];
            assertEquals("arg must be evaluated exactly " + expectedInitEvals + " time(s) in init()", expectedInitEvals, afterInit);
            for (int i = 0; i < 64; i++) {
                assertEquals("cached value must round-trip", expected, reader.read(f));
            }
            assertEquals("runtime-constant value must be cached, not re-evaluated per row", afterInit, counter[0]);
        } finally {
            f.close();
        }
    }

    private void assertDeferredErrorLifecycle(
            Function arg,
            int[] mode,
            int[] reads,
            ValueReader reader,
            Object validExpected,
            String cairoErrorMsg
    ) throws SqlException {
        final RuntimeConstFunction f = RuntimeConstFunction.newInstance(arg);
        try {
            // 1. Deferrable ImplicitCastException in init() -> deferred until getter runs
            mode[0] = 0;
            reads[0] = 0;
            f.init(null, sqlExecutionContext);
            assertEquals(1, reads[0]);
            ImplicitCastException first;
            try {
                reader.read(f);
                fail("expected ImplicitCastException");
                return;
            } catch (ImplicitCastException e) {
                first = e;
            }
            try {
                reader.read(f);
                fail("expected fresh ImplicitCastException on second read");
            } catch (ImplicitCastException second) {
                assertNotSame("each read must throw a fresh exception", first, second);
            }

            // 2. Deferrable non-critical CairoException in init() -> deferred until getter runs
            mode[0] = 1;
            f.init(null, sqlExecutionContext);
            try {
                reader.read(f);
                fail("expected CairoException");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), cairoErrorMsg);
            }

            // 3. Subsequent valid re-init() clears hasInitError and caches the value
            mode[0] = 2;
            reads[0] = 0;
            f.init(null, sqlExecutionContext);
            assertEquals(1, reads[0]);
            for (int i = 0; i < 8; i++) {
                assertEquals(validExpected, reader.read(f));
            }
            assertEquals(1, reads[0]);

            // 4. Non-deferrable RuntimeException propagates immediately from init()
            mode[0] = 3;
            try {
                f.init(null, sqlExecutionContext);
                fail("expected NullPointerException from init()");
            } catch (NullPointerException expected) {
                assertEquals("bug", expected.getMessage());
            }

            // 5. Degenerate arg that throws once in init() then succeeds on getter returns live value
            mode[0] = 4;
            reads[0] = 0;
            f.init(null, sqlExecutionContext);
            assertEquals(validExpected, reader.read(f));
        } finally {
            f.close();
        }
    }

    private void assertQueryThrows(String sql, Class<? extends Throwable> expectedClass, String expectedMsg) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                println(factory, cursor);
            }
            fail("Expected " + expectedClass.getSimpleName() + " for: " + sql);
        } catch (Throwable t) {
            if (!expectedClass.isInstance(t)) {
                throw new AssertionError("Expected " + expectedClass.getSimpleName() + " for: " + sql + ", got " + t, t);
            }
            if (expectedMsg != null) {
                TestUtils.assertContains(t.getMessage(), expectedMsg);
            }
        }
    }

    private static void maybeThrowDeferred(int mode, int readCount, int type, String tag, String cairoMsg) {
        switch (mode) {
            case 0 -> throw ImplicitCastException.inconvertibleValue(tag, ColumnType.STRING, type);
            case 1 -> throw CairoException.nonCritical().put(cairoMsg);
            case 3 -> throw new NullPointerException("bug");
            case 4 -> {
                if (readCount == 1) {
                    throw ImplicitCastException.inconvertibleValue("once", ColumnType.STRING, type);
                }
            }
            default -> {
            }
        }
    }

    private static void registerTestFunctions() {
        functions.clear();
        // Zero-arg, per-row (neither constant nor runtime constant) leaf.
        functions.add(new FunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.ROW;
            }

            @Override
            public String getSignature() {
                return "per_row()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new IntFunction() {
                    @Override
                    public int getInt(Record rec) {
                        return 0;
                    }
                };
            }
        });
        // Zero-arg runtime-constant leaf that counts how many times it is evaluated.
        functions.add(new FunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.RUNTIME_CONSTANT;
            }

            @Override
            public String getSignature() {
                return "rc_count()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new IntFunction() {
                    @Override
                    public int getInt(Record rec) {
                        evalCounter.incrementAndGet();
                        return 7;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });
        // Runtime-constant unary (composite) pass-through.
        functions.add(new FunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.RUNTIME_CONSTANT;
            }

            @Override
            public String getSignature() {
                return "rc_unary(I)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                final Function arg = args.getQuick(0);
                return new RcUnaryFunction(arg);
            }
        });
        // non-runtime-constant boundary; returns only its right arg, so left needs no record
        functions.add(new FunctionFactory() {
            @Override
            public Constness getConstness() {
                return Constness.ARGUMENTS;
            }

            @Override
            public String getSignature() {
                return "boundary(II)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                final Function left = args.getQuick(0);
                final Function right = args.getQuick(1);
                return new BoundaryFunction(left, right);
            }
        });
    }

    @FunctionalInterface
    private interface ValueReader {
        Object read(RuntimeConstFunction f);
    }

    private record TrackedArg(TrackedState state, Function fn) {
    }

    private static final class TrackedState {
        static final int MODE_DEFERRABLE_ERR = 2;
        static final int MODE_FATAL_ERROR = 4;
        static final int MODE_NON_DEFERRABLE_OOM = 3;
        static final int MODE_VAL1 = 0;
        static final int MODE_VAL2 = 1;
        int cursorClosedCount;
        RuntimeException cursorClosedFailure;
        int initCount;
        RuntimeException initFailure;
        int mode;
        int offerCount;
        int readCount;

        void onCursorClosed() {
            cursorClosedCount++;
            if (cursorClosedFailure != null) {
                throw cursorClosedFailure;
            }
        }

        void onInit() {
            initCount++;
            if (initFailure != null) {
                throw initFailure;
            }
        }

        <T> T onRead(int type, T val1, T val2) {
            readCount++;
            return switch (mode) {
                case MODE_VAL1 -> val1;
                case MODE_VAL2 -> val2;
                case MODE_DEFERRABLE_ERR ->
                        throw ImplicitCastException.inconvertibleValue("deferred", ColumnType.STRING, type);
                case MODE_NON_DEFERRABLE_OOM -> throw CairoException.nonCritical().setOutOfMemory(true).put("oom");
                case MODE_FATAL_ERROR -> throw new AssertionError("fatal");
                default -> throw new IllegalStateException("unexpected mode: " + mode);
            };
        }
    }

    private static class BoundaryFunction extends IntFunction implements BinaryFunction {
        private final Function left;
        private final Function right;

        private BoundaryFunction(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public int getInt(Record rec) {
            return right.getInt(rec);
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public String getName() {
            return "boundary";
        }

        @Override
        public Function getRight() {
            return right;
        }
    }

    private static class RcUnaryFunction extends IntFunction implements UnaryFunction {
        private final Function arg;

        private RcUnaryFunction(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getInt(Record rec) {
            return arg.getInt(rec);
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }

        @Override
        public String getName() {
            return "rc_unary";
        }
    }
}
