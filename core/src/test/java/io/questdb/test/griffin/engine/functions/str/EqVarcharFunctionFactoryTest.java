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

package io.questdb.test.griffin.engine.functions.str;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.eq.EqVarcharFunctionFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class EqVarcharFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testHalfRuntimeConstFuncReleasesOversizedCachedSink() throws Exception {
        assertMemoryLeak(() -> {
            final Utf8Sequence[] colVal = new Utf8Sequence[1];
            final Utf8Sequence[] bindVal = new Utf8Sequence[1];
            final int[] leftClosedCount = new int[1];
            final int[] rightClosedCount = new int[1];
            final int[] rightDeflateCount = new int[1];
            final VarcharFunction colFn = new VarcharFunction() {
                @Override
                public void cursorClosed() {
                    leftClosedCount[0]++;
                }

                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    return colVal[0];
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    return colVal[0];
                }
            };
            final VarcharFunction runtimeConstFn = new VarcharFunction() {
                @Override
                public void cursorClosed() {
                    rightClosedCount[0]++;
                }

                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    return bindVal[0];
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    return bindVal[0];
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }

                @Override
                public void releaseOversizedBuffers(long maxBytes) {
                    rightDeflateCount[0]++;
                    if (bindVal[0] instanceof DirectUtf8Sink sink) {
                        sink.closeIfOversized(maxBytes);
                    }
                }
            };

            final ObjList<Function> args = new ObjList<>();
            args.add(colFn);
            args.add(runtimeConstFn);
            final EqVarcharFunctionFactory factory = new EqVarcharFunctionFactory();
            final EqVarcharFunctionFactory.HalfRuntimeConstFunc eq =
                    (EqVarcharFunctionFactory.HalfRuntimeConstFunc) factory.newInstance(
                            0,
                            args,
                            new IntList(),
                            configuration,
                            sqlExecutionContext
                    );

            final Utf8String exactCap = new Utf8String("a".repeat(64 * 1024));
            final Utf8String oversized = new Utf8String("b".repeat(100 * 1024));
            final Utf8String small = new Utf8String("hit");
            final Utf8String utf8 = new Utf8String("日本語🚀");
            final Utf8String empty = new Utf8String("");
            try (DirectUtf8Sink nativeSink = new DirectUtf8Sink(64)) {
                // Plain heap Utf8StringSink (e.g., VarcharBindVariable) never copies or allocates cachedSink,
                // even across releaseOversizedBuffers().
                final Utf8StringSink bindSink = new Utf8StringSink();
                bindSink.put(oversized);
                bindVal[0] = bindSink;
                eq.init(null, sqlExecutionContext);
                Assert.assertEquals(0L, eq.getCachedSinkCapacity());
                eq.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(0L, eq.getCachedSinkCapacity());
                Assert.assertEquals(1, rightDeflateCount[0]);
                colVal[0] = oversized;
                Assert.assertTrue(eq.getBool(null));
                eq.cursorClosed();
                Assert.assertEquals(0L, eq.getCachedSinkCapacity());
                Assert.assertEquals(1, leftClosedCount[0]);
                Assert.assertEquals(1, rightClosedCount[0]);

                // Native DirectUtf8Sink (e.g., JsonExtractFunction.destUtf8Sink) is aliased in init() with zero copy,
                // snapshotted once in releaseOversizedBuffers() BEFORE right deflates, and survives native deflation.
                nativeSink.clear();
                nativeSink.put(exactCap);
                bindVal[0] = nativeSink;
                eq.init(null, sqlExecutionContext);
                Assert.assertEquals(0L, eq.getCachedSinkCapacity());

                // First releaseOversizedBuffers snapshots exactCap (64 KiB) before nativeSink deflates.
                eq.releaseOversizedBuffers(1024L);
                Assert.assertEquals(64 * 1024L, eq.getCachedSinkCapacity());
                Assert.assertFalse(nativeSink.closeIfOversized(0L)); // already deflated by right
                colVal[0] = exactCap;
                Assert.assertTrue(eq.getBool(null));
                colVal[0] = small;
                Assert.assertFalse(eq.getBool(null));

                // Second releaseOversizedBuffers sees cachedSink (Utf8StringSink) and skips re-copying.
                eq.releaseOversizedBuffers(1024L);
                Assert.assertEquals(64 * 1024L, eq.getCachedSinkCapacity());
                colVal[0] = exactCap;
                Assert.assertTrue(eq.getBool(null));

                // Exact 64 KiB boundary stays warm across cursorClosed() and subsequent init().
                eq.cursorClosed();
                Assert.assertEquals(64 * 1024L, eq.getCachedSinkCapacity());
                Assert.assertEquals(2, leftClosedCount[0]);
                Assert.assertEquals(2, rightClosedCount[0]);

                // Oversized native value (> 64 KiB) snapshots on releaseOversizedBuffers(), survives deflation,
                // and shrinks back to 32 B on cursorClosed().
                nativeSink.reopen(oversized.size());
                nativeSink.put(oversized);
                bindVal[0] = nativeSink;
                eq.init(null, sqlExecutionContext);
                Assert.assertEquals(64 * 1024L, eq.getCachedSinkCapacity());
                eq.releaseOversizedBuffers(64 * 1024L);
                Assert.assertTrue(eq.getCachedSinkCapacity() >= 100 * 1024L);
                colVal[0] = oversized;
                Assert.assertTrue(eq.getBool(null));
                eq.cursorClosed();
                Assert.assertEquals(32L, eq.getCachedSinkCapacity());
                Assert.assertEquals(3, leftClosedCount[0]);
                Assert.assertEquals(3, rightClosedCount[0]);

                // Re-init without cursorClosed() shrinks an oversized cachedSink back to 32 B,
                // and supports UTF-8, empty string, and NULL transitions cleanly.
                nativeSink.reopen(oversized.size());
                nativeSink.put(oversized);
                bindVal[0] = nativeSink;
                eq.init(null, sqlExecutionContext);
                eq.releaseOversizedBuffers(64 * 1024L);
                Assert.assertTrue(eq.getCachedSinkCapacity() >= 100 * 1024L);

                nativeSink.reopen(utf8.size());
                nativeSink.put(utf8);
                eq.init(null, sqlExecutionContext);
                Assert.assertEquals(32L, eq.getCachedSinkCapacity());
                eq.releaseOversizedBuffers(0L);
                colVal[0] = utf8;
                Assert.assertTrue(eq.getBool(null));

                nativeSink.reopen(16);
                nativeSink.put(empty);
                eq.init(null, sqlExecutionContext);
                eq.releaseOversizedBuffers(0L);
                colVal[0] = empty;
                Assert.assertTrue(eq.getBool(null));
                colVal[0] = null;
                Assert.assertFalse(eq.getBool(null));

                bindVal[0] = null;
                eq.init(null, sqlExecutionContext);
                eq.releaseOversizedBuffers(0L);
                colVal[0] = null;
                Assert.assertTrue(eq.getBool(null));
                colVal[0] = small;
                Assert.assertFalse(eq.getBool(null));
                eq.cursorClosed();
            } finally {
                eq.close();
            }

            // End-to-end cached-factory SQL check across operators that skip Function.cursorClosed()
            // (GROUP BY key, parallel WHERE + GROUP BY, LEFT JOIN ON).
            execute("CREATE TABLE t_eq_rc (k INT, v VARCHAR)");
            execute("INSERT INTO t_eq_rc VALUES (1, 'hit'), (2, '" + oversized + "'), (3, null)");
            final String[] queries = {
                    "SELECT k, count() cnt FROM t_eq_rc WHERE v = $1 GROUP BY k ORDER BY k",
                    "SELECT (v = $1) eq, count() cnt FROM t_eq_rc GROUP BY (v = $1) ORDER BY eq",
                    "SELECT a.k, b.k bk FROM t_eq_rc a LEFT JOIN t_eq_rc b ON a.k = b.k AND a.v = $1 ORDER BY a.k"
            };
            final String[][] expectedPerBind = {
                    {"k\tcnt\n2\t1\n", "k\tcnt\n1\t1\n", "k\tcnt\n3\t1\n"},
                    {"eq\tcnt\nfalse\t2\ntrue\t1\n", "eq\tcnt\nfalse\t2\ntrue\t1\n", "eq\tcnt\nfalse\t2\ntrue\t1\n"},
                    {"k\tbk\n1\tnull\n2\t2\n3\tnull\n", "k\tbk\n1\t1\n2\tnull\n3\tnull\n", "k\tbk\n1\tnull\n2\tnull\n3\t3\n"}
            };
            final Utf8String[] binds = {oversized, small, null};
            for (int q = 0; q < queries.length; q++) {
                try (RecordCursorFactory rcf = select(queries[q])) {
                    for (int b = 0; b < binds.length; b++) {
                        bindVariableService.clear();
                        bindVariableService.setVarchar(0, binds[b]);
                        try (RecordCursor cursor = rcf.getCursor(sqlExecutionContext)) {
                            assertCursorTwoPass(expectedPerBind[q][b], cursor, rcf.getMetadata());
                        }
                    }
                }
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testVarcharEqualsToStr() throws Exception {
        String aaLines = """
                x\tk
                1\taa
                6\taa
                9\taa
                12\taa
                17\taa
                """;
        assertQuery("select x, k from x where k = 'aa'")
                .ddl("create table x as (select x, rnd_varchar('aa', 'abcабв你好\uD83D\uDE00', null, 'абв') k, rnd_str('aa', 'abcабв你好\uD83D\uDE00', null, 'абв') ks from long_sequence(20))")
                .returns(aaLines);

        assertQuery("select x, k from x where 'aa' = k")
                .returns(aaLines);

        assertQuery("select x, ks from x where cast('aa' as varchar) = ks")
                .returns("""
                        x\tks
                        5\taa
                        6\taa
                        8\taa
                        13\taa
                        14\taa
                        15\taa
                        19\taa
                        20\taa
                        """);

        assertQuery("select x, k from x where k is null")
                .returns("""
                        x\tk
                        4\t
                        5\t
                        7\t
                        14\t
                        18\t
                        """);

        assertQuery("select x, ks from x where ks = cast(null as varchar)")
                .returns("""
                        x\tks
                        1\t
                        10\t
                        """);

        assertQuery("select x, k, ks from x where k = ks")
                .returns("""
                        x\tk\tks
                        6\taa\taa
                        11\tабв\tабв
                        """);

        assertQuery("select x, k, ks from x where ks = k")
                .returns("""
                        x\tk\tks
                        6\taa\taa
                        11\tабв\tабв
                        """);

        assertQuery("select x, k, ks from x where ks = k")
                .returns("""
                        x\tk\tks
                        6\taa\taa
                        11\tабв\tабв
                        """);
    }

}
