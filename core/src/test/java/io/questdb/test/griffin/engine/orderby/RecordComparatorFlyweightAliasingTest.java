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
import io.questdb.cairo.sql.DelegatingRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.table.ExtraNullColumnRecord;
import io.questdb.griffin.engine.table.SelectedRecord;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class RecordComparatorFlyweightAliasingTest extends AbstractCairoTest {

    @Test
    public void testHasIndependentFlyweightsAndCopyHelpers() throws Exception {
        assertMemoryLeak(() -> {
            final Record defaultRecord = new Record() {
            };
            Assert.assertFalse(defaultRecord.hasIndependentFlyweights());

            execute("CREATE TABLE t (id INT, v VARCHAR, s STRING, l LONG256)");
            execute("INSERT INTO t VALUES (1, 'abcdef_1', 's1', 0x01), (2, 'abcdef_2', 's2', 0x02)");

            try (
                    RecordCursorFactory tableFactory = select("SELECT v, s, l FROM t");
                    RecordCursor tableCursor = tableFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory virtualFactory = select("SELECT concat('k', id::string) s FROM t");
                    RecordCursor virtualCursor = virtualFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory lightWinFactory = select("SELECT v, dense_rank() OVER (ORDER BY v) r FROM t");
                    RecordCursor lightWinCursor = lightWinFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory virtualWinFactory = select("SELECT s, dense_rank() OVER (ORDER BY s) r FROM (SELECT concat('k', id::string) s FROM t)");
                    RecordCursor virtualWinCursor = virtualWinFactory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(tableCursor.hasNext());
                final Record tableRecord = tableCursor.getRecord();
                Assert.assertTrue(tableRecord.hasIndependentFlyweights());

                Assert.assertTrue(virtualCursor.hasNext());
                final Record virtualRecord = virtualCursor.getRecord();
                Assert.assertFalse(virtualRecord.hasIndependentFlyweights());

                Assert.assertTrue(lightWinCursor.hasNext());
                Assert.assertTrue(lightWinCursor.getRecord().hasIndependentFlyweights());

                Assert.assertTrue(virtualWinCursor.hasNext());
                Assert.assertFalse(virtualWinCursor.getRecord().hasIndependentFlyweights());

                final IntList crossIndex = new IntList();
                crossIndex.add(0);
                final SelectedRecord selectedRecord = new SelectedRecord(crossIndex);
                selectedRecord.of(tableRecord);
                Assert.assertTrue(selectedRecord.hasIndependentFlyweights());
                selectedRecord.of(virtualRecord);
                Assert.assertFalse(selectedRecord.hasIndependentFlyweights());

                final ExtraNullColumnRecord extraNullRecord = new ExtraNullColumnRecord(1);
                extraNullRecord.of(tableRecord);
                Assert.assertTrue(extraNullRecord.hasIndependentFlyweights());
                extraNullRecord.of(virtualRecord);
                Assert.assertFalse(extraNullRecord.hasIndependentFlyweights());

                final DelegatingRecord delegatingRecord = new DelegatingRecord();
                delegatingRecord.of(tableRecord);
                Assert.assertTrue(delegatingRecord.hasIndependentFlyweights());
                delegatingRecord.of(virtualRecord);
                Assert.assertFalse(delegatingRecord.hasIndependentFlyweights());
            }

            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, false);
            try (
                    RecordCursorFactory fullWinFactory = select("SELECT s, dense_rank() OVER (ORDER BY s) r FROM (SELECT concat('k', id::string) s FROM t)");
                    RecordCursor fullWinCursor = fullWinFactory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(fullWinCursor.hasNext());
                Assert.assertTrue(fullWinCursor.getRecord().hasIndependentFlyweights());
            }

            final StringSink strSrc = new StringSink();
            strSrc.put("alpha");
            final StringSink strDst = new StringSink();
            Assert.assertSame(strSrc, RecordComparatorCompiler.copyStr(strSrc, strDst, true));
            Assert.assertEquals(0, strDst.length());
            Assert.assertSame(strDst, RecordComparatorCompiler.copyStr(strSrc, strDst, false));
            TestUtils.assertEquals("alpha", strDst);
            Assert.assertNull(RecordComparatorCompiler.copyStr(null, strDst, false));
            Assert.assertNull(RecordComparatorCompiler.copyStr(null, strDst, true));

            final Utf8String varcharSrc = new Utf8String("beta_long_prefix");
            final Utf8StringSink varcharDst = new Utf8StringSink();
            Assert.assertSame(varcharSrc, RecordComparatorCompiler.copyVarchar(varcharSrc, varcharDst, true));
            Assert.assertEquals(0, varcharDst.size());
            Assert.assertSame(varcharDst, RecordComparatorCompiler.copyVarchar(varcharSrc, varcharDst, false));
            TestUtils.assertEquals("beta_long_prefix", varcharDst);
            Assert.assertNull(RecordComparatorCompiler.copyVarchar(null, varcharDst, false));
            Assert.assertNull(RecordComparatorCompiler.copyVarchar(null, varcharDst, true));

            final Long256Impl l256Src = new Long256Impl();
            l256Src.setAll(1, 2, 3, 4);
            final Long256Impl l256Dst = new Long256Impl();
            Assert.assertSame(l256Src, RecordComparatorCompiler.copyLong256(l256Src, l256Dst, true));
            Assert.assertEquals(0, l256Dst.getLong0());
            Assert.assertSame(l256Dst, RecordComparatorCompiler.copyLong256(l256Src, l256Dst, false));
            Assert.assertEquals(l256Src, l256Dst);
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
