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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.PriorityMetadata;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.memoization.VarcharFunctionMemoizer;
import io.questdb.griffin.engine.functions.table.ReadParquetPageFrameRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortKeyMaterializingRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.ExtraNullColumnCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowLightRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class RecordComparatorFlyweightAliasingTest extends AbstractCairoTest {

    @Test
    public void testDynamicSymbolAndMultiKeyRecordTreeChainAliasing() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t (id INT, k INT, v VARCHAR, s STRING)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 1, 'k1', 's1'),
                    (2, 1, 'k5', 's5'),
                    (3, 2, 'k2', 's2'),
                    (4, 2, 'k4', 's4'),
                    (5, 3, 'k3', 's3')
                    """);

            // SortedRecordCursorFactory -> VirtualRecordCursorFactory -> SortedLight:
            // dynamic SYMBOL from RecordChain shares SymbolTable.valueOf across recordA/recordB.
            assertQuery("""
                    SELECT s, length(s) n
                    FROM (SELECT v::symbol s FROM (SELECT v, id FROM t UNION ALL SELECT v, id FROM t WHERE id < 0) ORDER BY id)
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            // CachedWindowLight narrowChain dynamic SYMBOL -> VirtualRecord -> SortedLight.
            assertQuery("""
                    SELECT ls, length(ls) n
                    FROM (
                        SELECT lead(s) OVER (ORDER BY id) ls
                        FROM (SELECT id, v::symbol s FROM t)
                    )
                    WHERE ls IS NOT NULL
                    ORDER BY n, ls
                    """)
                    .noLeakCheck()
                    .returns("""
                            ls\tn
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            // Multi-key dynamic SYMBOL sharing one CastVarcharToSymbol.symbolA inside setLeft().
            assertQuery("""
                    SELECT a, b FROM (
                        SELECT first(s) a, last(s) b
                        FROM (SELECT v::symbol s, k FROM t)
                        GROUP BY k
                    ) ORDER BY a, b
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb
                            k1\tk5
                            k2\tk4
                            k3\tk3
                            """);

            // Single-key and multi-key RecordTreeChain over JOIN (JoinRecord).
            execute("CREATE TABLE jb (id INT, v VARCHAR, s STRING)");
            execute("""
                    INSERT INTO jb VALUES
                    (1, 'v_00000000000005', 's5'),
                    (2, 'v_00000000000001', 's1'),
                    (3, 'v_00000000000004', 's4'),
                    (4, 'v_00000000000002', 's2'),
                    (5, 'v_00000000000003', 's3')
                    """);
            assertQuery("""
                    SELECT a.id, b.v
                    FROM t a JOIN jb b ON a.id = b.id
                    ORDER BY b.v
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [v]")
                    .returns("""
                            id\tv
                            2\tv_00000000000001
                            4\tv_00000000000002
                            5\tv_00000000000003
                            3\tv_00000000000004
                            1\tv_00000000000005
                            """);
            assertQuery("""
                    SELECT a.id, b.v, b.s
                    FROM t a JOIN jb b ON a.id = b.id
                    ORDER BY b.v, b.s
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [v, s]")
                    .returns("""
                            id\tv\ts
                            2\tv_00000000000001\ts1
                            4\tv_00000000000002\ts2
                            5\tv_00000000000003\ts3
                            3\tv_00000000000004\ts4
                            1\tv_00000000000005\ts5
                            """);

            // Multi-key RecordTreeChain over JSON UNNEST (JsonUnnestSource shares one varcharViewA across columns and getTimestamp).
            assertQuery("""
                    SELECT u.v, u.ts
                    FROM UNNEST('[{"v":"b","ts":"2026-01-01T00:00:02.000000Z"},{"v":"a","ts":"2026-01-01T00:00:03.000000Z"},{"v":"a","ts":"2026-01-01T00:00:01.000000Z"}]'::varchar
                        COLUMNS(v VARCHAR, ts TIMESTAMP)) u
                    ORDER BY u.v, u.ts
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [v, ts]")
                    .returns("""
                            v\tts
                            a\t2026-01-01T00:00:01.000000Z
                            a\t2026-01-01T00:00:03.000000Z
                            b\t2026-01-01T00:00:02.000000Z
                            """);

            // Multi-key RecordTreeChain over LONG256 with SAMPLE BY FILL(PREV)
            // (SimpleMapValue shares one Long256Impl across value columns).
            execute("CREATE TABLE tl (l1 LONG256, l2 LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tl VALUES
                    (0x01, 0x05, '2026-01-01T00:00:00.000000Z'),
                    (0x02, 0x03, '2026-01-01T02:00:00.000000Z')
                    """);
            assertQuery("""
                    SELECT a, b
                    FROM (
                        SELECT ts, sum(l1) a, sum(l2) b
                        FROM tl
                        SAMPLE BY 1h FILL(PREV)
                    )
                    ORDER BY a, b
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [a, b]")
                    .returns("""
                            a\tb
                            0x01\t0x05
                            0x01\t0x05
                            0x02\t0x03
                            """);
        });
    }

    @Test
    public void testMemoizedColumnPassThroughAliasing() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, v VARCHAR)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 'bbb'),
                    (2, 'aaa'),
                    (3, 'ccc'),
                    (4, 'aaa')
                    """);

            // Memoized column 'a' shares VarcharFunctionMemoizer.sinkA when concat(a, ...) evaluates on recordB.
            assertQuery("""
                    SELECT a, b, rank() OVER (ORDER BY a, b) r
                    FROM (SELECT concat('', v)::varchar AS a, concat(a, id::varchar)::varchar AS b FROM t)
                    ORDER BY r, b
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight", "memoize(")
                    .returns("""
                            a\tb\tr
                            aaa\taaa2\t1
                            aaa\taaa4\t2
                            bbb\tbbb1\t3
                            ccc\tccc3\t4
                            """);

            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            assertQuery("""
                    SELECT a, b
                    FROM (SELECT concat('', v)::varchar AS a, concat(a, id::varchar)::varchar AS b FROM t)
                    ORDER BY a, b
                    LIMIT 4
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 4", "memoize(")
                    .returns("""
                            a\tb
                            aaa\taaa2
                            aaa\taaa4
                            bbb\tbbb1
                            ccc\tccc3
                            """);
        });
    }

    @Test
    public void testCopyHelpersAndSinkBulkPut() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink strDst = new StringSink();
            Assert.assertNull(RecordComparatorCompiler.copyStr(null, strDst));
            final String literalStr = "immutable";
            Assert.assertSame(literalStr, RecordComparatorCompiler.copyStr(literalStr, strDst));
            Assert.assertEquals(0, strDst.length());

            final StringSink emptyStrSrc = new StringSink();
            Assert.assertSame("", RecordComparatorCompiler.copyStr(emptyStrSrc, strDst));
            Assert.assertEquals(0, strDst.length());

            final StringSink strSrc = new StringSink();
            strSrc.put("alpha_😀");
            Assert.assertSame(strDst, RecordComparatorCompiler.copyStr(strSrc, strDst));
            TestUtils.assertEquals("alpha_😀", strDst);

            strDst.put(strDst);
            TestUtils.assertEquals("alpha_😀alpha_😀", strDst);
            strDst.clear();
            strDst.put("plain_string");
            TestUtils.assertEquals("plain_string", strDst);

            final StringBuilder sbSrc = new StringBuilder("builder_text");
            Assert.assertSame(strDst, RecordComparatorCompiler.copyStr(sbSrc, strDst));
            TestUtils.assertEquals("builder_text", strDst);

            final String directChars = "direct_utf16_😀";
            final long strMem = Unsafe.malloc((long) directChars.length() << 1, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < directChars.length(); i++) {
                    Unsafe.getUnsafe().putChar(strMem + ((long) i << 1), directChars.charAt(i));
                }
                final DirectString ds = new DirectString().of(strMem, directChars.length());
                Assert.assertSame(strDst, RecordComparatorCompiler.copyStr(ds, strDst));
                TestUtils.assertEquals(directChars, strDst);
            } finally {
                Unsafe.free(strMem, (long) directChars.length() << 1, MemoryTag.NATIVE_DEFAULT);
            }

            final Utf8StringSink varcharDst = new Utf8StringSink();
            Assert.assertNull(RecordComparatorCompiler.copyVarchar(null, varcharDst));
            final Utf8String immutableVarchar = new Utf8String("beta_long_prefix");
            Assert.assertSame(immutableVarchar, RecordComparatorCompiler.copyVarchar(immutableVarchar, varcharDst));
            Assert.assertEquals(0, varcharDst.size());

            final Utf8StringSink emptyVarcharSrc = new Utf8StringSink();
            Assert.assertSame(Utf8String.EMPTY, RecordComparatorCompiler.copyVarchar(emptyVarcharSrc, varcharDst));
            Assert.assertEquals(0, varcharDst.size());
            varcharDst.put(emptyVarcharSrc);
            Assert.assertEquals(0, varcharDst.size());

            final Utf8StringSink asciiSink = new Utf8StringSink();
            asciiSink.put("ascii_sink_value");
            Assert.assertSame(varcharDst, RecordComparatorCompiler.copyVarchar(asciiSink, varcharDst));
            TestUtils.assertEquals("ascii_sink_value", varcharDst);
            Assert.assertTrue(varcharDst.isAscii());

            final Utf8StringSink nonAsciiSink = new Utf8StringSink();
            nonAsciiSink.put("utf8_😀_value");
            Assert.assertSame(varcharDst, RecordComparatorCompiler.copyVarchar(nonAsciiSink, varcharDst));
            TestUtils.assertEquals("utf8_😀_value", varcharDst);
            Assert.assertFalse(varcharDst.isAscii());

            varcharDst.put(varcharDst);
            TestUtils.assertEquals("utf8_😀_valueutf8_😀_value", varcharDst);

            final byte[] utf8Bytes = "native_😀_utf8".getBytes(StandardCharsets.UTF_8);
            final long utf8Mem = Unsafe.malloc(utf8Bytes.length, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < utf8Bytes.length; i++) {
                    Unsafe.getUnsafe().putByte(utf8Mem + i, utf8Bytes[i]);
                }
                final DirectUtf8String dus = new DirectUtf8String().of(utf8Mem, utf8Mem + utf8Bytes.length, false);
                Assert.assertSame(varcharDst, RecordComparatorCompiler.copyVarchar(dus, varcharDst));
                TestUtils.assertEquals("native_😀_utf8", varcharDst);
                Assert.assertFalse(varcharDst.isAscii());
            } finally {
                Unsafe.free(utf8Mem, utf8Bytes.length, MemoryTag.NATIVE_DEFAULT);
            }

            final Utf8Sequence customSeq = new Utf8Sequence() {
                private final byte[] bytes = "custom_seq".getBytes(StandardCharsets.UTF_8);

                @Override
                public CharSequence asAsciiCharSequence() {
                    return "custom_seq";
                }

                @Override
                public byte byteAt(int index) {
                    return bytes[index];
                }

                @Override
                public boolean isAscii() {
                    return true;
                }

                @Override
                public int size() {
                    return bytes.length;
                }
            };
            Assert.assertSame(varcharDst, RecordComparatorCompiler.copyVarchar(customSeq, varcharDst));
            TestUtils.assertEquals("custom_seq", varcharDst);
            Assert.assertTrue(varcharDst.isAscii());

            final Long256Impl l256Dst = new Long256Impl();
            Assert.assertNull(RecordComparatorCompiler.copyLong256(null, l256Dst));
            final Long256Impl l256Src = new Long256Impl();
            l256Src.setAll(1, 2, 3, 4);
            Assert.assertSame(l256Dst, RecordComparatorCompiler.copyLong256(l256Src, l256Dst));
            Assert.assertEquals(l256Src, l256Dst);
        });
    }

    @Test
    public void testHasIndependentFlyweights() throws Exception {
        assertMemoryLeak(() -> {
            final RecordCursorFactory defaultFactory = new RecordCursorFactory() {
                @Override
                public RecordMetadata getMetadata() {
                    return null;
                }

                @Override
                public boolean recordCursorSupportsRandomAccess() {
                    return false;
                }

                @Override
                public void toPlan(PlanSink sink) {
                }
            };
            Assert.assertFalse(defaultFactory.hasIndependentFlyweights(0));

            execute("CREATE TABLE t (id INT, ts TIMESTAMP, v VARCHAR, s STRING, l LONG256) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, '2026-12-01T00:00:01.000000Z', 'abcdef_1', 's1', 0x01),
                    (2, '2026-12-01T00:00:02.000000Z', 'abcdef_2', 's2', 0x02)
                    """);

            try (
                    RecordCursorFactory tableFactory = select("SELECT v, s, l FROM t");
                    RecordCursorFactory virtualFactory = select("SELECT v, concat('k', id::string) c, v AS v2, c AS c2 FROM t");
                    RecordCursorFactory lightWinFactory = select("SELECT v, dense_rank() OVER (ORDER BY v) r FROM t");
                    RecordCursorFactory virtualWinFactory = select("SELECT v, s, dense_rank() OVER (ORDER BY s) r FROM (SELECT v, concat('k', id::string) s FROM t)");
                    RecordCursorFactory asyncGroupByFactory = select("SELECT v, first(v) fv, count() c FROM t GROUP BY v");
                    RecordCursorFactory encodedSortFactory = select("SELECT v FROM (SELECT v FROM t UNION ALL SELECT v FROM t WHERE id < 0) ORDER BY v");
                    RecordCursorFactory joinFactory = select("SELECT a.v, b.s FROM t a JOIN t b ON a.id = b.id")
            ) {
                final RecordCursorFactory tableInner = unwrapProgress(tableFactory);
                final RecordCursorFactory virtualInner = unwrapProgress(virtualFactory);
                final RecordCursorFactory lightWinInner = unwrapProgress(lightWinFactory);
                final RecordCursorFactory virtualWinInner = unwrapProgress(virtualWinFactory);
                final RecordCursorFactory asyncGroupByInner = unwrapProgress(asyncGroupByFactory);
                final RecordCursorFactory encodedSortInner = unwrapProgress(encodedSortFactory);

                Assert.assertTrue(tableInner.hasIndependentFlyweights(0));
                Assert.assertTrue(tableInner.hasIndependentFlyweights(1));
                Assert.assertTrue(tableInner.hasIndependentFlyweights(2));

                Assert.assertTrue(virtualInner instanceof VirtualRecordCursorFactory);
                Assert.assertTrue(virtualInner.hasIndependentFlyweights(0));
                Assert.assertFalse(virtualInner.hasIndependentFlyweights(1));
                Assert.assertTrue(virtualInner.hasIndependentFlyweights(2));
                Assert.assertFalse(virtualInner.hasIndependentFlyweights(3));
                Assert.assertFalse(virtualInner.hasIndependentFlyweights(-1));
                Assert.assertFalse(virtualInner.hasIndependentFlyweights(4));

                Assert.assertTrue(lightWinInner instanceof CachedWindowLightRecordCursorFactory);
                Assert.assertTrue(lightWinInner.hasIndependentFlyweights(0));
                Assert.assertTrue(lightWinInner.hasIndependentFlyweights(1));
                Assert.assertFalse(lightWinInner.hasIndependentFlyweights(-1));
                Assert.assertFalse(lightWinInner.hasIndependentFlyweights(2));

                Assert.assertTrue(virtualWinInner instanceof CachedWindowLightRecordCursorFactory);
                Assert.assertTrue(virtualWinInner.hasIndependentFlyweights(0));
                Assert.assertFalse(virtualWinInner.hasIndependentFlyweights(1));
                Assert.assertTrue(virtualWinInner.hasIndependentFlyweights(2));

                Assert.assertTrue(asyncGroupByInner instanceof AsyncGroupByRecordCursorFactory);
                Assert.assertTrue(asyncGroupByInner.hasIndependentFlyweights(0));
                Assert.assertFalse(asyncGroupByInner.hasIndependentFlyweights(1));
                Assert.assertFalse(asyncGroupByInner.hasIndependentFlyweights(-1));
                Assert.assertFalse(asyncGroupByInner.hasIndependentFlyweights(3));

                Assert.assertTrue(encodedSortInner instanceof EncodedSortRecordCursorFactory);
                Assert.assertTrue(encodedSortInner.hasIndependentFlyweights(0));
                Assert.assertFalse(unwrapProgress(joinFactory).hasIndependentFlyweights(0));

                final IntList crossIndex = new IntList();
                crossIndex.add(1);
                crossIndex.add(0);
                final GenericRecordMetadata selMeta = new GenericRecordMetadata();
                selMeta.add(new TableColumnMetadata("c1", ColumnType.STRING));
                selMeta.add(new TableColumnMetadata("c0", ColumnType.VARCHAR));
                final SelectedRecordCursorFactory selectedOverTable = new SelectedRecordCursorFactory(selMeta, crossIndex, tableInner);
                Assert.assertTrue(selectedOverTable.hasIndependentFlyweights(0));
                Assert.assertTrue(selectedOverTable.hasIndependentFlyweights(1));
                Assert.assertFalse(selectedOverTable.hasIndependentFlyweights(-1));
                Assert.assertFalse(selectedOverTable.hasIndependentFlyweights(2));

                final SelectedRecordCursorFactory selectedOverVirtual = new SelectedRecordCursorFactory(selMeta, crossIndex, virtualInner);
                Assert.assertFalse(selectedOverVirtual.hasIndependentFlyweights(0));
                Assert.assertTrue(selectedOverVirtual.hasIndependentFlyweights(1));

                final GenericRecordMetadata extraMeta = new GenericRecordMetadata();
                extraMeta.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
                extraMeta.add(new TableColumnMetadata("c", ColumnType.STRING));
                extraMeta.add(new TableColumnMetadata("extra", ColumnType.VARCHAR));
                final ExtraNullColumnCursorFactory extraOverVirtual = new ExtraNullColumnCursorFactory(extraMeta, 2, virtualInner);
                Assert.assertTrue(extraOverVirtual.hasIndependentFlyweights(0));
                Assert.assertFalse(extraOverVirtual.hasIndependentFlyweights(1));
                Assert.assertTrue(extraOverVirtual.hasIndependentFlyweights(2));
                Assert.assertFalse(extraOverVirtual.hasIndependentFlyweights(-1));
            }

            final IntList matCols = new IntList();
            matCols.add(0);
            final IntList matTypes = new IntList();
            matTypes.add(ColumnType.INT);
            final RecordCursorFactory matBase = unwrapProgress(select("SELECT v, concat('k', id::string) c FROM t"));
            try (SortKeyMaterializingRecordCursorFactory matOverVirtual = new SortKeyMaterializingRecordCursorFactory(
                    configuration,
                    matBase.getMetadata(),
                    matBase,
                    matCols,
                    matTypes
            )) {
                Assert.assertTrue(matOverVirtual.hasIndependentFlyweights(0));
                Assert.assertFalse(matOverVirtual.hasIndependentFlyweights(1));
            }

            final GenericRecordMetadata vrMeta = new GenericRecordMetadata();
            for (int i = 0; i < 8; i++) {
                vrMeta.add(new TableColumnMetadata("c" + i, ColumnType.VARCHAR));
            }
            final ObjList<Function> vrFunctions = new ObjList<>();
            vrFunctions.add(new VarcharColumn(9)); // base col 0
            vrFunctions.add(new VarcharColumn(0)); // virtual alias -> col 0
            vrFunctions.add(new VarcharColumn(2)); // self-cycle
            vrFunctions.add(new VarcharColumn(4)); // 2-hop cycle: 3 -> 4 -> 3
            vrFunctions.add(new VarcharColumn(3));
            vrFunctions.add(new VarcharColumn(8)); // out-of-range virtual slot
            vrFunctions.add(new VarcharColumn(-1)); // negative index
            vrFunctions.add(new VarcharFunctionMemoizer(new VarcharColumn(9))); // memoized pass-through
            final PriorityMetadata priorityMeta = new PriorityMetadata(9, vrMeta);
            try (RecordCursorFactory tableFactory = select("SELECT v, s, l FROM t")) {
                final VirtualRecordCursorFactory vrOverTable = new VirtualRecordCursorFactory(vrMeta, priorityMeta, vrFunctions, unwrapProgress(tableFactory), 9);
                Assert.assertTrue(vrOverTable.hasIndependentFlyweights(0));
                Assert.assertTrue(vrOverTable.hasIndependentFlyweights(1));
                for (int col = 2; col < 8; col++) {
                    Assert.assertFalse("col " + col, vrOverTable.hasIndependentFlyweights(col));
                }
                Assert.assertFalse(vrOverTable.hasIndependentFlyweights(-1));
                Assert.assertFalse(vrOverTable.hasIndependentFlyweights(8));

                final VirtualRecordCursorFactory vrOverDefault = new VirtualRecordCursorFactory(vrMeta, priorityMeta, vrFunctions, defaultFactory, 9);
                Assert.assertFalse(vrOverDefault.hasIndependentFlyweights(0));
                Assert.assertFalse(vrOverDefault.hasIndependentFlyweights(1));
            }

            execute("CREATE TABLE rv (id INT, x LONG)");
            execute("INSERT INTO rv VALUES (1, 10), (2, 20), (1, 30)");
            try (RecordCursorFactory rostiFactory = select("SELECT id, sum(x) s FROM rv GROUP BY id")) {
                final RecordCursorFactory inner = unwrapProgress(rostiFactory);
                Assert.assertTrue(inner instanceof io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory);
                Assert.assertTrue(inner.hasIndependentFlyweights(0));
            }

            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, false);
            try (RecordCursorFactory fullWinFactory = select("SELECT s, dense_rank() OVER (ORDER BY s) r FROM (SELECT concat('k', id::string) s FROM t)")) {
                final RecordCursorFactory inner = unwrapProgress(fullWinFactory);
                Assert.assertTrue(inner instanceof CachedWindowRecordCursorFactory);
                Assert.assertTrue(inner.hasIndependentFlyweights(0));
            }
            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, true);

            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            try (RecordCursorFactory sortedFactory = select("SELECT v FROM (SELECT v FROM t UNION ALL SELECT v FROM t WHERE id < 0) ORDER BY v")) {
                final RecordCursorFactory inner = unwrapProgress(sortedFactory);
                Assert.assertTrue(inner instanceof SortedRecordCursorFactory);
                Assert.assertTrue(inner.hasIndependentFlyweights(0));
            }
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, true);

            try (
                    RecordCursorFactory asyncFilterFactory = select("SELECT * FROM t WHERE v = 'abcdef_1'");
                    RecordCursorFactory asyncJitFactory = select("SELECT * FROM t WHERE id = 1")
            ) {
                final RecordCursorFactory asyncFilterInner = unwrapProgress(asyncFilterFactory);
                final RecordCursorFactory asyncJitInner = unwrapProgress(asyncJitFactory);
                Assert.assertTrue(asyncFilterInner instanceof AsyncFilteredRecordCursorFactory);
                Assert.assertTrue(asyncFilterInner.hasIndependentFlyweights(0));
                Assert.assertTrue(asyncJitInner instanceof AsyncJitFilteredRecordCursorFactory);
                Assert.assertTrue(asyncJitInner.hasIndependentFlyweights(0));
            }

            node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, false);
            try (RecordCursorFactory serialGroupByFactory = select("SELECT v, first(v) fv FROM (SELECT v FROM t UNION ALL SELECT v FROM t WHERE id < 0) GROUP BY v")) {
                final RecordCursorFactory inner = unwrapProgress(serialGroupByFactory);
                Assert.assertTrue(inner instanceof GroupByRecordCursorFactory);
                Assert.assertTrue(inner.hasIndependentFlyweights(0));
                Assert.assertFalse(inner.hasIndependentFlyweights(1));
                Assert.assertFalse(inner.hasIndependentFlyweights(-1));
                Assert.assertFalse(inner.hasIndependentFlyweights(2));
            }
            node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, true);

            // Predicate on aggregate stays above GroupBy, yielding FilteredRecordCursorFactory.
            try (RecordCursorFactory filterOverGroupBy = select("SELECT v, fv FROM (SELECT v, first(v) fv FROM t GROUP BY v) WHERE fv = 'abcdef_1'")) {
                final RecordCursorFactory inner = unwrapProgress(filterOverGroupBy);
                Assert.assertTrue(inner instanceof FilteredRecordCursorFactory);
                Assert.assertTrue(inner.hasIndependentFlyweights(0));
                Assert.assertFalse(inner.hasIndependentFlyweights(1));
            }

            try (
                    Path parquetPath = new Path().of("t_indep.parquet");
                    ReadParquetPageFrameRecordCursorFactory parquetFactory = new ReadParquetPageFrameRecordCursorFactory(parquetPath, vrMeta)
            ) {
                Assert.assertTrue(parquetFactory.hasIndependentFlyweights(0));
            }
        });
    }

    @Test
    public void testWindowAndTopKComparatorPaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, '2026-12-01T00:00:01.000000Z', 'abcdef_1'),
                    (2, '2026-12-01T00:00:02.000000Z', 'abcdef_2')
                    """);

            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            assertQuery("SELECT v FROM t ORDER BY v LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Top K")
                    .returns("""
                            v
                            abcdef_1
                            """);
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, true);

            assertQuery("SELECT id, rank() OVER (ORDER BY ts) r, rank() OVER (PARTITION BY id ORDER BY ts) pr FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tr\tpr
                            1\t1\t1
                            2\t2\t1
                            """);
            assertQuery("SELECT id, v, percent_rank() OVER (PARTITION BY id ORDER BY v) pr, cume_dist() OVER (PARTITION BY id ORDER BY v) cd FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tpr\tcd
                            1\tabcdef_1\t0.0\t1.0
                            2\tabcdef_2\t0.0\t1.0
                            """);
            assertQuery("""
                    SELECT v, rank() OVER (ORDER BY v) r
                    FROM (SELECT v FROM t UNION ALL SELECT v FROM t WHERE id < 0)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindow\n")
                    .returns("""
                            v\tr
                            abcdef_1\t1
                            abcdef_2\t2
                            """);
            assertQuery("SELECT id, rank() OVER (ORDER BY ts) r1, dense_rank() OVER (ORDER BY v) r2 FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight")
                    .returns("""
                            id\tr1\tr2
                            1\t1\t1
                            2\t2\t2
                            """);
        });
    }

    @Test
    public void testPerColumnFlyweightCopyDecisionInComparator() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("v_ind", ColumnType.VARCHAR));
            meta.add(new TableColumnMetadata("v_shared", ColumnType.VARCHAR));
            meta.add(new TableColumnMetadata("s_ind", ColumnType.STRING));
            meta.add(new TableColumnMetadata("s_shared", ColumnType.STRING));
            meta.add(new TableColumnMetadata("l_ind", ColumnType.LONG256));
            meta.add(new TableColumnMetadata("l_shared", ColumnType.LONG256));
            meta.add(new TableColumnMetadata("sym_dyn", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));

            final IntList keyCols = new IntList();
            for (int i = 1; i <= 7; i++) {
                keyCols.add(i);
            }
            final int[] checkedCols = new int[7];
            final RecordComparator comparator = new RecordComparatorCompiler(new BytecodeAssembler()).newInstance(
                    meta,
                    keyCols,
                    col -> {
                        checkedCols[col]++;
                        return (col % 2) == 0;
                    }
            );
            // The compiler checks STRING/VARCHAR/LONG256 once at compile time (dynamic SYMBOL always copies without consulting the predicate).
            for (int i = 0; i < 6; i++) {
                Assert.assertEquals("col " + i, 1, checkedCols[i]);
            }
            Assert.assertEquals(0, checkedCols[6]);

            final Utf8StringSink vIndLeft = new Utf8StringSink();
            vIndLeft.put("same_v");
            final Utf8StringSink vSharedBuf = new Utf8StringSink();
            vSharedBuf.put("alpha_v");

            final StringSink sIndLeft = new StringSink();
            sIndLeft.put("same_s");
            final StringSink sSharedBuf = new StringSink();
            sSharedBuf.put("alpha_s");

            final Long256Impl lIndLeft = new Long256Impl();
            lIndLeft.setAll(1, 0, 0, 0);
            final Long256Impl lSharedBuf = new Long256Impl();
            lSharedBuf.setAll(10, 0, 0, 0);

            final StringSink symSharedBuf = new StringSink();
            symSharedBuf.put("alpha_sym");

            final Record left = new Record() {
                @Override
                public Long256 getLong256A(int col) {
                    return col == 4 ? lIndLeft : lSharedBuf;
                }

                @Override
                public CharSequence getStrA(int col) {
                    return col == 2 ? sIndLeft : sSharedBuf;
                }

                @Override
                public CharSequence getSymA(int col) {
                    return symSharedBuf;
                }

                @Override
                public Utf8Sequence getVarcharA(int col) {
                    return col == 0 ? vIndLeft : vSharedBuf;
                }
            };

            comparator.setLeft(left);
            for (int i = 0; i < 6; i++) {
                Assert.assertEquals("col " + i, 1, checkedCols[i]);
            }

            // Overwrite the shared buffers (simulating recordB overwriting function sinks) while
            // keeping the independent buffers untouched: copied shared keys and dynamic SYMBOL must
            // retain "alpha_*" / 10, while the comparator holds independent keys by reference without copying.
            vSharedBuf.clear();
            vSharedBuf.put("omega_v");
            sSharedBuf.clear();
            sSharedBuf.put("omega_s");
            lSharedBuf.setAll(20, 0, 0, 0);
            symSharedBuf.clear();
            symSharedBuf.put("omega_sym");

            final Utf8String vIndRight = new Utf8String("same_v");
            final String sIndRight = "same_s";
            final Long256Impl lIndRight = new Long256Impl();
            lIndRight.setAll(1, 0, 0, 0);

            final Record right = new Record() {
                @Override
                public Long256 getLong256B(int col) {
                    return col == 4 ? lIndRight : lSharedBuf;
                }

                @Override
                public CharSequence getStrB(int col) {
                    return col == 2 ? sIndRight : sSharedBuf;
                }

                @Override
                public CharSequence getSymB(int col) {
                    return symSharedBuf;
                }

                @Override
                public Utf8Sequence getVarcharB(int col) {
                    return col == 0 ? vIndRight : vSharedBuf;
                }
            };

            // Independent v_ind matches ("same_v" == "same_v"), then copied v_shared compares
            // "alpha_v" < "omega_v" -> negative!
            Assert.assertTrue(comparator.compare(right) < 0);

            // When v_shared matches ("alpha_v"), s_ind matches ("same_s"), copied s_shared
            // compares "alpha_s" < "omega_s" -> negative!
            vSharedBuf.clear();
            vSharedBuf.put("alpha_v");
            Assert.assertTrue(comparator.compare(right) < 0);

            // When s_shared also matches ("alpha_s"), l_ind matches (1), copied l_shared
            // compares 10 < 20 -> negative!
            sSharedBuf.clear();
            sSharedBuf.put("alpha_s");
            Assert.assertTrue(comparator.compare(right) < 0);

            // When l_shared also matches (10), copied sym_dyn compares "alpha_sym" < "omega_sym".
            lSharedBuf.setAll(10, 0, 0, 0);
            Assert.assertTrue(comparator.compare(right) < 0);

            // When all keys match, compare returns 0.
            symSharedBuf.clear();
            symSharedBuf.put("alpha_sym");
            Assert.assertEquals(0, comparator.compare(right));

            // Prove setLeft() did not copy v_ind, s_ind, or l_ind: mutating them in place changes
            // the comparator's cached left keys.
            lIndLeft.setAll(9, 0, 0, 0);
            Assert.assertTrue(comparator.compare(right) > 0);
            lIndLeft.setAll(1, 0, 0, 0);

            sIndLeft.clear();
            sIndLeft.put("zzzz_s");
            Assert.assertTrue(comparator.compare(right) > 0);
            sIndLeft.clear();
            sIndLeft.put("same_s");

            vIndLeft.clear();
            vIndLeft.put("zzzz_v");
            Assert.assertTrue(comparator.compare(right) > 0);

            // 2-arg newInstance/compile fail closed and copy every flyweight column.
            final RecordComparatorCompiler failClosedCompiler = new RecordComparatorCompiler(new BytecodeAssembler());
            final RecordComparator failClosedComp = failClosedCompiler.newInstance(meta, keyCols);
            vIndLeft.clear();
            vIndLeft.put("alpha_v");
            failClosedComp.setLeft(left);
            vIndLeft.clear();
            vIndLeft.put("zzzz_v");
            Assert.assertTrue(failClosedComp.compare(right) < 0);
        });
    }

    @Test
    public void testRankingOverProjectionAndGroupByVarcharKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, x LONG, v VARCHAR, s STRING)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 10, 'beta_000000000001', 's1'),
                    (2, 20, 'alpha_00000000001', 's2'),
                    (3, 30, 'alpha_00000000001', 's3'),
                    (4, 40, NULL, 's4'),
                    (5, 50, 'gamma_00000000001', 's5')
                    """);

            // Subquery projection (VirtualFunctionRecord over PageFrameMemoryRecord).
            assertQuery("""
                    SELECT
                        v,
                        rank() OVER (ORDER BY v) r,
                        dense_rank() OVER (ORDER BY v) dr,
                        percent_rank() OVER (ORDER BY v) pr,
                        cume_dist() OVER (ORDER BY v) cd
                    FROM (SELECT v, x + 1 y FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tr\tdr\tpr\tcd
                            beta_000000000001\t4\t3\t0.75\t0.8
                            alpha_00000000001\t2\t2\t0.25\t0.6
                            alpha_00000000001\t2\t2\t0.25\t0.6
                            \t1\t1\t0.0\t0.2
                            gamma_00000000001\t5\t4\t1.0\t1.0
                            """);

            // Single-level query with computed expression next to ranking window.
            assertQuery("""
                    SELECT
                        v,
                        x * 2 n,
                        rank() OVER (ORDER BY v) r
                    FROM t
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tn\tr
                            beta_000000000001\t20\t4
                            alpha_00000000001\t40\t2
                            alpha_00000000001\t60\t2
                            \t80\t1
                            gamma_00000000001\t100\t5
                            """);

            // GROUP BY key (UnorderedVarcharMapRecord) and GROUP BY aggregate (first(v) must still copy).
            assertQuery("""
                    SELECT v, c, r FROM (
                        SELECT
                            v,
                            c,
                            rank() OVER (ORDER BY v) r
                        FROM (SELECT v, count() c FROM t GROUP BY v)
                    ) ORDER BY r
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tc\tr
                            \t1\t1
                            alpha_00000000001\t2\t2
                            beta_000000000001\t1\t3
                            gamma_00000000001\t1\t4
                            """);

            assertQuery("""
                    SELECT id, fv, r FROM (
                        SELECT
                            id,
                            fv,
                            rank() OVER (ORDER BY fv) r
                        FROM (SELECT id, first(v) fv FROM t GROUP BY id)
                    ) ORDER BY r, id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tfv\tr
                            4\t\t1
                            2\talpha_00000000001\t2
                            3\talpha_00000000001\t2
                            1\tbeta_000000000001\t4
                            5\tgamma_00000000001\t5
                            """);

            // Mixed pass-through VARCHAR key + computed STRING key in the same ranking ORDER BY.
            assertQuery("""
                    SELECT
                        v,
                        c,
                        length(c) n,
                        dense_rank() OVER (ORDER BY v, n, c) dr
                    FROM (SELECT v, concat('k', id::string) c FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tc\tn\tdr
                            beta_000000000001\tk1\t2\t4
                            alpha_00000000001\tk2\t2\t2
                            alpha_00000000001\tk3\t2\t3
                            \tk4\t2\t1
                            gamma_00000000001\tk5\t2\t5
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByCombinedFlyweightKeys() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        concat('k', (6 - x)::string) s,
                        concat('v', (6 - x)::varchar)::varchar v,
                        to_long256(6 - x, 0, 0, 0) l,
                        length(s) n
                    FROM t
                    ORDER BY n, s, v, l
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tv\tl\tn
                            k1\tv1\t0x01\t2
                            k2\tv2\t0x02\t2
                            k3\tv3\t0x03\t2
                            k4\tv4\t0x04\t2
                            k5\tv5\t0x05\t2
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndLong256Alias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        to_long256(6 - x, 0, 0, 0) l,
                        length(l::string) n
                    FROM t
                    ORDER BY n, l
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tn
                            0x01\t4
                            0x02\t4
                            0x03\t4
                            0x04\t4
                            0x05\t4
                            """);

            execute("CREATE TABLE ul (id INT, l LONG256)");
            execute("INSERT INTO ul VALUES (1, 0x05), (2, NULL), (3, 0x01), (4, 0x03)");
            assertQuery("SELECT l, length(l::string) n FROM ul ORDER BY n, l")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tn
                            \t-1
                            0x01\t4
                            0x03\t4
                            0x05\t4
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndStringAlias() throws Exception {
        assertStringAliasOrdering();
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndStringAliasWithMemoization() throws Exception {
        allowFunctionMemoization();
        assertStringAliasOrdering();
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndSymbolAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("SELECT concat('k', x::string)::symbol s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("""
                    SELECT
                        CASE WHEN x = 3 THEN NULL::symbol ELSE concat('k', x::string)::symbol END s,
                        coalesce(length(s), -1) n
                    FROM t
                    ORDER BY n, s
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            k1\t2
                            k2\t2
                            k4\t2
                            k5\t2
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndVarcharAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("SELECT concat('k', x::varchar)::varchar s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("SELECT concat('k', x::varchar)::varchar s, strpos(s, 'k'::varchar) p FROM t ORDER BY p, s DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tp
                            k5\t1
                            k4\t1
                            k3\t1
                            k2\t1
                            k1\t1
                            """);

            execute("CREATE TABLE uv (v VARCHAR)");
            execute("INSERT INTO uv VALUES (''::varchar), (NULL), ('😀b'::varchar), ('😀a'::varchar), ('zzzzzzzzzzzzzzzzzzzz1'::varchar), ('aaaaaaaaaaaaaaaaaaaa2'::varchar)");
            assertQuery("""
                    SELECT
                        CASE WHEN v IS NULL THEN NULL ELSE concat('', v)::varchar END s,
                        coalesce(length(s), -1) n
                    FROM uv
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            \t0
                            😀a\t2
                            😀b\t2
                            aaaaaaaaaaaaaaaaaaaa2\t21
                            zzzzzzzzzzzzzzzzzzzz1\t21
                            """);
        });
    }

    @Test
    public void testWindowRankOrderByDerivedKeyAndStringAliasDefaultConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        s,
                        n,
                        rank() OVER (ORDER BY n, s) r,
                        dense_rank() OVER (ORDER BY n, s) dr,
                        percent_rank() OVER (ORDER BY n, s) pr,
                        cume_dist() OVER (ORDER BY n, s) cd
                    FROM (SELECT concat('k', x::string) s, length(s) n FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight")
                    .returns("""
                            s\tn\tr\tdr\tpr\tcd
                            k1\t2\t1\t1\t0.0\t0.2
                            k2\t2\t2\t2\t0.25\t0.4
                            k3\t2\t3\t3\t0.5\t0.6
                            k4\t2\t4\t4\t0.75\t0.8
                            k5\t2\t5\t5\t1.0\t1.0
                            """);

            assertQuery("""
                    SELECT
                        c,
                        rank() OVER (ORDER BY c) r
                    FROM (SELECT CASE WHEN length(s) > 0 THEN s END c FROM (SELECT concat('k', (6 - x)::string) s FROM t))
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight")
                    .returns("""
                            c\tr
                            k5\t5
                            k4\t4
                            k3\t3
                            k2\t2
                            k1\t1
                            """);
        });
    }

    @Test
    public void testWindowRankOverIndependentFlyweightRecords() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, sym SYMBOL, v VARCHAR, s STRING, l LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    (1, 'b', 'prefix_same_2', 'prefix_same_2', 0x02, '2026-12-01T00:00:01.000000Z'),
                    (2, 'a', 'prefix_same_1', 'prefix_same_1', 0x01, '2026-12-01T00:00:02.000000Z'),
                    (3, 'a', 'prefix_same_1', 'prefix_same_1', 0x01, '2026-12-01T00:00:03.000000Z'),
                    (4, NULL, NULL, NULL, NULL, '2026-12-02T00:00:01.000000Z'),
                    (5, 'c', '😀_beta', '😀_beta', 0x03, '2026-12-02T00:00:02.000000Z')
                    """);

            final String expected = """
                    v\tr\tdr
                    \t1\t1
                    prefix_same_1\t2\t2
                    prefix_same_1\t2\t2
                    prefix_same_2\t4\t3
                    😀_beta\t5\t4
                    """;

            assertQuery("SELECT id, rank() OVER (ORDER BY id) r FROM t ORDER BY id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tr
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            5\t5
                            """);

            assertQuery("SELECT sym, rank() OVER (ORDER BY sym) r FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tr
                            \t1
                            a\t2
                            a\t2
                            b\t4
                            c\t5
                            """);

            assertQuery("SELECT v, rank() OVER (ORDER BY v) r, dense_rank() OVER (ORDER BY v) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);

            assertQuery("SELECT s, rank() OVER (ORDER BY s) r, dense_rank() OVER (ORDER BY s) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected.replace("v\t", "s\t"));

            assertQuery("SELECT l, rank() OVER (ORDER BY l) r, dense_rank() OVER (ORDER BY l) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tr\tdr
                            \t1\t1
                            0x01\t2\t2
                            0x01\t2\t2
                            0x02\t4\t3
                            0x03\t5\t4
                            """);

            assertQuery("SELECT v, dense_rank() OVER (ORDER BY v) dr FROM t WHERE id > 0 ORDER BY dr, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tdr
                            \t1
                            prefix_same_1\t2
                            prefix_same_1\t2
                            prefix_same_2\t3
                            😀_beta\t4
                            """);

            assertQuery("""
                    SELECT v, r1, dense_rank() OVER (ORDER BY v) r2
                    FROM (SELECT v, rank() OVER (ORDER BY s) r1 FROM t)
                    ORDER BY r2, r1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tr1\tr2
                            \t1\t1
                            prefix_same_1\t2\t2
                            prefix_same_1\t2\t2
                            prefix_same_2\t4\t3
                            😀_beta\t5\t4
                            """);

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2026-12-01T00:00:00.000000Z' AND ts < '2026-12-02T00:00:00.000000Z'");
            assertQuery("SELECT v, rank() OVER (ORDER BY v) r, dense_rank() OVER (ORDER BY v) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testWindowRankOrderByDerivedKeyAndStringAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        s,
                        n,
                        rank() OVER (ORDER BY n, s) r,
                        dense_rank() OVER (ORDER BY n, s) dr
                    FROM (SELECT concat('k', x::string) s, length(s) n FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn\tr\tdr
                            k1\t2\t1\t1
                            k2\t2\t2\t2
                            k3\t2\t3\t3
                            k4\t2\t4\t4
                            k5\t2\t5\t5
                            """);
        });
    }

    private static RecordCursorFactory unwrapProgress(RecordCursorFactory factory) {
        return factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
    }

    private void assertStringAliasOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            final String expectedAsc = """
                    s\tn
                    k1\t2
                    k2\t2
                    k3\t2
                    k4\t2
                    k5\t2
                    """;
            final String expectedDesc = """
                    s\tn
                    k5\t2
                    k4\t2
                    k3\t2
                    k2\t2
                    k1\t2
                    """;

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 5")
                    .returns(expectedAsc);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 5")
                    .returns(expectedDesc);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: -3")
                    .returns("""
                            s\tn
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light")
                    .returns(expectedAsc);

            assertQuery("SELECT concat('k', x::string) s, strpos(s, 'k') p FROM t ORDER BY p, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tp
                            k1\t1
                            k2\t1
                            k3\t1
                            k4\t1
                            k5\t1
                            """);

            assertQuery("""
                    SELECT concat('k', x::string) s, length(s) n
                    FROM (SELECT x FROM t WHERE x > 0 UNION ALL SELECT x FROM t WHERE x < 0)
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [n, s]")
                    .returns(expectedAsc);

            assertQuery("""
                    SELECT
                        concat('p', (6 - x)::string) s1,
                        concat('k', x::string) s2,
                        length(s2) n
                    FROM t
                    ORDER BY n, s1, s2
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s1\ts2\tn
                            p1\tk5\t2
                            p2\tk4\t2
                            p3\tk3\t2
                            p4\tk2\t2
                            p5\tk1\t2
                            """);

            execute("CREATE TABLE u (id INT, v STRING)");
            execute("""
                    INSERT INTO u VALUES
                    (1, ''),
                    (2, NULL),
                    (3, 'bbbbbbbbbbbbbbbbbbbb1'),
                    (4, 'aaaaaaaaaaaaaaaaaaaa2'),
                    (5, '😀b'),
                    (6, '😀a')
                    """);
            assertQuery("""
                    SELECT
                        CASE WHEN v IS NULL THEN NULL ELSE concat('', v) END s,
                        coalesce(length(s), -1) n
                    FROM u
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            \t0
                            😀a\t3
                            😀b\t3
                            aaaaaaaaaaaaaaaaaaaa2\t21
                            bbbbbbbbbbbbbbbbbbbb1\t21
                            """);
        });
    }
}
