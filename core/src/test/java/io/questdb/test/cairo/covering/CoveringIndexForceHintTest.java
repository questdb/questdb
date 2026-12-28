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

package io.questdb.test.cairo.covering;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The {@code /*+ force_use_covering *}{@code /} hint. Any key that might be NULL -- a literal
 * {@code null}, or a bind variable whose value is not known until it is bound -- gets a backup
 * plan, and a covering factory that carries one reports no page-frame cursor, costing parallel
 * filter and vectorized GROUP BY. On a table whose indexed column has existed since its first
 * partition there is nothing to defer to and that cost buys nothing. The hint is how a query
 * says so.
 * <p>
 * It is a promise about the COLUMN, not the key: no partition THE SCAN READS carries a top for
 * it. That is runtime state the planner cannot check, so it takes the query's word and re-checks
 * per open; a key resolving to NULL over a scanned top throws rather than answer from a sidecar
 * that holds nothing for those rows.
 * <p>
 * "The scan reads", not "the table holds" -- an interval admitting only top-free partitions keeps
 * the promise; {@link #testHintHoldsOverIntervalAdmittingOnlyTopFreePartitions} pins that.
 */
public class CoveringIndexForceHintTest extends AbstractCairoTest {

    @Test
    public void testHintAppliesToLiteralNullKey() throws Exception {
        // The hint speaks about the column, not the key, so a literal null takes it too: no
        // backup is built. Here the promise is false -- the table does carry a top -- so the
        // open throws instead of answering from a sidecar that holds nothing for those rows.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_lit");
            // No plan assertion here: EXPLAIN opens the cursor, so it trips the same throw.
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_lit WHERE sym = null");
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_lit WHERE sym IN (null, 'A')");
        });
    }

    @Test
    public void testHintHoldsOverIntervalAdmittingOnlyTopFreePartitions() throws Exception {
        // 2024-01-01 carries a top, 2024-01-02 and 2024-01-03 do not: an interval confined to the
        // latter keeps the promise and must be served, while one reaching back over the topped
        // partition, and the unrestricted query, still throw. mustUseBackup() asks the identical
        // question, so this pins the no-hint narrowing too.
        assertMemoryLeak(() -> {
            createSplitTopTable("t_fc_interval");

            assertQuery("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_interval"
                    + " WHERE sym = null AND ts IN '2024-01-02' ORDER BY ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tval
                            2024-01-02T00:00:00.000000Z\t\t40.0
                            2024-01-02T02:00:00.000000Z\t\t60.0
                            """);

            // Two top-free partitions in one interval, and the IN-list site.
            assertQuery("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_interval"
                    + " WHERE sym IN (null, 'B') AND ts BETWEEN '2024-01-02T00:00:00' AND '2024-01-03T23:59:59'"
                    + " ORDER BY ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    // A BETWEEN interval scan reports no concrete size.
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tval
                            2024-01-02T00:00:00.000000Z\t\t40.0
                            2024-01-02T01:00:00.000000Z\tB\t50.0
                            2024-01-02T02:00:00.000000Z\t\t60.0
                            2024-01-03T00:00:00.000000Z\t\t70.0
                            """);

            // The interval reaches the topped partition, so the promise is broken again.
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_interval"
                    + " WHERE sym = null AND ts BETWEEN '2024-01-01T00:00:00' AND '2024-01-02T23:59:59'");
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_interval"
                    + " WHERE sym = null AND ts IN '2024-01-01'");
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_interval"
                    + " WHERE sym = null");
        });
    }

    @Test
    public void testHintHoldsOverRangePastTheLastPartition() throws Exception {
        // A range at or past the end of the data reads no partition at all, so the promise holds
        // however many tops the table carries. The last partition used to report its own ceiling --
        // the first timestamp it CANNOT hold -- as a timestamp it could, so a range opening exactly
        // there read as reaching it, and the hint failed a query that returns nothing.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_past_end");
            for (String where : new String[]{
                    "sym = null AND ts IN '2024-01-02'",
                    "sym = null AND ts >= '2024-01-02'",
                    "sym = null AND ts BETWEEN '2024-01-02T00:00:00' AND '2024-01-05T00:00:00'",
                    "sym IN (null, 'A') AND ts IN '2024-01-02'",
            }) {
                final String sql = "SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_past_end"
                        + " WHERE " + where + " ORDER BY ts";
                QueryAssertion assertion = assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanNotContaining("backup: true")
                        .withBatchPlanContaining("Index Scan", "covering index: sym");
                // The multi-key merge answers size() with -1; the single-key scan knows its own.
                assertion = where.contains("IN (") ? assertion.sizeMayVary() : assertion.expectSize();
                assertion.returns("ts\tsym\tval\n");
                assertSqlCursors(sql, sql.replace("/*+ force_use_covering */", "/*+ no_covering */"));
            }
            // The microsecond below the ceiling is still inside the topped partition, and still an
            // error: the bound moved by one, the rule did not.
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_past_end"
                    + " WHERE sym = null AND ts BETWEEN '2024-01-01T23:59:59.999999' AND '2024-01-05'");
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_past_end"
                    + " WHERE sym = null AND ts IN '2024-01-01'");
        });
    }

    @Test
    public void testIntervalOverTopFreePartitionsKeepsCoveringPlanWithoutHint() throws Exception {
        // No-hint twin: an interval admitting only top-free partitions must not take the backup,
        // and must answer what the plain plan answers. "backup: true" is compile-time and cannot
        // discriminate, so the /*+ no_covering */ cross-check is what carries this.
        assertMemoryLeak(() -> {
            createSplitTopTable("t_fc_interval_nohint");
            for (String where : new String[]{
                    "sym = null AND ts IN '2024-01-02'",
                    "sym = null AND ts IN '2024-01-03'",
                    "sym = null AND ts BETWEEN '2024-01-02T00:00:00' AND '2024-01-03T23:59:59'",
                    "sym = null AND ts BETWEEN '2024-01-01T00:00:00' AND '2024-01-02T23:59:59'",
                    "sym = null",
                    "sym IN (null, 'B') AND ts IN '2024-01-02'"
            }) {
                final String sql = "SELECT ts, sym, val FROM t_fc_interval_nohint WHERE " + where + " ORDER BY ts";
                assertSqlCursors(sql, sql.replace("SELECT ", "SELECT /*+ no_covering */ "));
            }
        });
    }

    @Test
    public void testHintServesLiteralNullKeyWithoutColumnTop() throws Exception {
        // The same literal null where the promise holds: sym has existed since the table's first
        // partition, so every NULL row has a posting and the covering scan answers it with no
        // backup and no throw.
        assertMemoryLeak(() -> {
            createFlatTable("t_fc_lit_flat");
            final String sql = "SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_lit_flat WHERE sym = null ORDER BY ts";
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("backup: true")
                    .withBatchPlanContaining("Index Scan", "keys: sym = null", "covering index: sym")
                    .returns("""
                            ts\tsym\tval
                            2024-01-01T00:00:00.000000Z\t\t10.0
                            2024-01-01T02:00:00.000000Z\t\t30.0
                            """);
            assertSqlCursors(sql, sql.replace("/*+ force_use_covering */", "/*+ no_covering */"));
        });
    }

    @Test
    public void testHintKeepsPageFramesForBoundKey() throws Exception {
        // Without the hint a bind-variable key always gets a backup, and a factory that carries
        // one reports no page-frame cursor. With it, the covering factory is the only plan and
        // the page-frame cursor -- and the parallel GROUP BY above it -- comes back.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_frames");
            bindVariableService.setStr(0, "A");
            final String projection = "SELECT %s sym, sum(val) total, avg(-1) marker FROM t_fc_frames WHERE sym = $1";
            assertQuery(projection.formatted(""))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("backup: true")
                    .withPlanNotContaining("Async Group By")
                    .withBatchPlanContaining("Group By", "Index Scan", "keys: sym = $1", "covering index: sym")
                    .returns("sym\ttotal\tmarker\nA\t30.0\t-1.0\n");
            assertQuery(projection.formatted("/*+ force_use_covering */"))
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Group By")
                    .withPlanNotContaining("backup: true")
                    .withBatchPlanContaining("Group By", "Index Scan", "keys: sym = $1", "covering index: sym")
                    .returns("sym\ttotal\tmarker\nA\t30.0\t-1.0\n");
        });
    }

    @Test
    public void testHintRecheckedOnBatchCursorReopen() throws Exception {
        assertMemoryLeak(() -> {
            createSplitTopTable("t_fc_reopen");
            bindVariableService.setStr(0, "A");
            bindVariableService.setTimestamp(1, 0);
            final String sql = "SELECT %s val FROM t_fc_reopen WHERE sym = $1 AND ts >= $2 ORDER BY ts";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory forced = select(sql.formatted("/*+ force_use_covering */"));
                    RecordCursorFactory ordinary = select(sql.formatted(""))
            ) {
                assertFactory(forced).withContext(sqlExecutionContext).noRandomAccess().sizeMayVary().returns("val\n30.0\n");
                bindVariableService.setStr(0, null);
                final CairoException error = Assert.assertThrows(CairoException.class, () -> forced.getCursor(sqlExecutionContext).close());
                TestUtils.assertContains(error.getFlyweightMessage(), "[hint=force_use_covering, column=sym]");
                assertFactory(ordinary).withContext(sqlExecutionContext).noRandomAccess().sizeMayVary().returns("val\n10.0\n20.0\n40.0\n60.0\n70.0\n");
                bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
                assertFactory(forced).withContext(sqlExecutionContext).noRandomAccess().sizeMayVary().returns("val\n40.0\n60.0\n70.0\n");
                bindVariableService.setTimestamp(1, 0);
                bindVariableService.setStr(0, "B");
                assertFactory(forced).withContext(sqlExecutionContext).noRandomAccess().sizeMayVary().returns("val\n50.0\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testHintServesBoundNonNullKeyOverColumnTop() throws Exception {
        // The promise held: the bound key is not NULL, so the covering scan answers it from the
        // sidecar exactly as it does without the hint. Cross-checked against the plain plan.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_ok");
            bindVariableService.setStr(0, "A");
            final String sql = "SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_ok WHERE sym = $1 ORDER BY ts";
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("backup: true")
                    .withBatchPlanContaining("Index Scan", "keys: sym = $1", "covering index: sym")
                    .returns("ts\tsym\tval\n2024-01-01T02:00:00.000000Z\tA\t30.0\n");
            assertSqlCursors(sql, sql.replace("/*+ force_use_covering */", "/*+ no_covering */"));
        });
    }

    @Test
    public void testHintThrowsWhenBoundKeyIsNullOverColumnTop() throws Exception {
        // The promise broken. Without the hint this open takes the backup; with it there is no
        // backup to take, and the sidecar holds no value for a row below the column top. It has
        // to throw rather than answer with dropped rows or fabricated NULLs.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_throw");
            bindVariableService.setStr(0, null);
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_throw WHERE sym = $1");
            // The IN-list site enforces it the same way.
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_throw WHERE sym IN ($1, 'B')");
        });
    }

    @Test
    public void testHintServesBoundNullKeyWithoutColumnTop() throws Exception {
        // The other half of the promise: the key IS NULL, but no partition carries a top, so
        // every matching row has a posting and the covering scan answers it. No throw, no
        // backup, and the same rows the plain plan returns.
        assertMemoryLeak(() -> {
            createFlatTable("t_fc_flat");
            bindVariableService.setStr(0, null);
            final String sql = "SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_flat WHERE sym = $1 ORDER BY ts";
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("backup: true")
                    .withBatchPlanContaining("Index Scan", "keys: sym = $1", "covering index: sym")
                    .returns("""
                            ts\tsym\tval
                            2024-01-01T00:00:00.000000Z\t\t10.0
                            2024-01-01T02:00:00.000000Z\t\t30.0
                            """);
            assertSqlCursors(sql, sql.replace("/*+ force_use_covering */", "/*+ no_covering */"));
        });
    }

    @Test
    public void testHintHoldsOnLatestOn() throws Exception {
        // The LATEST ON codegen sites build their own backup, so the hint has to suppress it
        // there too. Promise kept: sym has existed since the first partition, so the NULL key
        // has postings and the covering scan answers it.
        assertMemoryLeak(() -> {
            createFlatTable("t_fc_lo_ok");
            final String sql = "SELECT /*+ force_use_covering */ sym, val FROM t_fc_lo_ok"
                    + " WHERE sym = null LATEST ON ts PARTITION BY sym";
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .sizeMayVary()
                    .withPlanNotContaining("backup: true")
                    .withBatchPlanContaining("Latest By", "Index Scan", "keys: sym = null", "covering index: sym")
                    .returns("sym\tval\n\t30.0\n");
            assertSqlCursors(sql, sql.replace("/*+ force_use_covering */", "/*+ no_covering */"));
        });
    }

    @Test
    public void testHintThrowsOnLatestOnOverColumnTop() throws Exception {
        // Promise broken on the LATEST ON path. Without the hint this open takes the LATEST ON
        // backup; with it there is none, and the sidecar holds no value for a row below the
        // column top, so it has to throw rather than drop those rows.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_lo_throw");
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ sym, val FROM t_fc_lo_throw"
                    + " WHERE sym = null LATEST ON ts PARTITION BY sym");
            // The LATEST ON IN-list site has its own backup and its own check.
            assertThrowsForcedNullKey("SELECT /*+ force_use_covering */ sym, val FROM t_fc_lo_throw"
                    + " WHERE sym IN (null, 'A') LATEST ON ts PARTITION BY sym");
        });
    }

    @Test
    public void testHintServesNullResolvingKeyOnPageFrames() throws Exception {
        // The promise-KEPT half of the page-frame check. testHintThrowsFromPageFrameCursorWhenBoundKeyIsNull
        // pins the throw; nothing pinned the branch where the key DOES resolve to NULL and the
        // scan is allowed to proceed. That is the branch the covered decode actually runs with
        // resolvedKey == VALUE_IS_NULL, and the one parallel GROUP BY comes in through.
        assertMemoryLeak(() -> {
            createFlatTable("t_fc_pf_ok");
            bindVariableService.setStr(0, null);
            assertServesOnPageFrames("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_pf_ok WHERE sym = $1", 2);
            // The IN-list cursor carries VALUE_IS_NULL in multiKeys and has its own check.
            assertServesOnPageFrames("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_pf_ok WHERE sym IN ($1, 'A')", 3);
        });
    }

    @Test
    public void testHintThrowsFromPageFrameCursorWhenBoundKeyIsNull() throws Exception {
        // The promise is enforced on both openings, and getPageFrameCursor() is the one the
        // hint exists to keep reachable -- parallel filter and vectorized GROUP BY come in
        // through it, never through getCursor(). Same tables and same shape as
        // testHintKeepsPageFramesForBoundKey; only the bound value changes.
        assertMemoryLeak(() -> {
            createTopTable("t_fc_pf_throw");
            bindVariableService.setStr(0, null);
            assertThrowsForcedNullKeyOnPageFrames("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_pf_throw WHERE sym = $1");
            // The IN-list cursor has its own branch and its own check.
            assertThrowsForcedNullKeyOnPageFrames("SELECT /*+ force_use_covering */ ts, sym, val FROM t_fc_pf_throw WHERE sym IN ($1, 'B')");
        });
    }

    private static void assertThrowsForcedNullKey(String sql) throws Exception {
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
                // drain
            }
            Assert.fail("expected a CairoException naming the force_use_covering hint");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "force_use_covering");
        }
    }

    /**
     * Drives the page-frame cursor to completion and counts the rows it yields, so a NULL-resolving
     * key under the hint is asserted to SERVE rather than merely not to throw.
     */
    private static void assertServesOnPageFrames(String sql, long expectedRows) throws Exception {
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // BatchRecordCursorFactory does not expose LEGACY PageFrameCursor; BATCH execution is verified via assertQuery.
            return;
        }
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertTrue(
                    "the hint has to leave the page-frame cursor reachable, or this asserts nothing",
                    factory.supportsPageFrameCursor()
            );
            long rows = 0;
            try (PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                PageFrame frame;
                while ((frame = cursor.next()) != null) {
                    rows += frame.getPartitionHi() - frame.getPartitionLo();
                }
            }
            Assert.assertEquals(expectedRows, rows);
        }
    }

    private static void assertThrowsForcedNullKeyOnPageFrames(String sql) throws Exception {
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // BatchRecordCursorFactory does not expose LEGACY PageFrameCursor; BATCH rejection is verified via assertThrowsForcedNullKey.
            return;
        }
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertTrue(
                    "the hint has to leave the page-frame cursor reachable, or this asserts nothing",
                    factory.supportsPageFrameCursor()
            );
            try (PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                Assert.fail("expected a CairoException naming the force_use_covering hint, got " + cursor);
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "force_use_covering");
            }
        }
    }

    /**
     * The same shape with no column top at all: {@code sym} has existed since the table's first
     * partition, so every row -- NULL or not -- has a posting.
     */
    private static void createFlatTable(String name) throws Exception {
        execute("CREATE TABLE " + name + " (ts TIMESTAMP, val DOUBLE,"
                + " sym SYMBOL INDEX TYPE POSTING INCLUDE (ts, val))"
                + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO %s VALUES
                ('2024-01-01T00:00:00', 10.0, NULL),
                ('2024-01-01T01:00:00', 20.0, 'A'),
                ('2024-01-01T02:00:00', 30.0, NULL)
                """.formatted(name));
        engine.releaseAllWriters();
        engine.releaseAllReaders();
    }

    /**
     * First partition carries a column top, the later two do not: 2024-01-01 is written before
     * {@code sym} exists, 2024-01-02 and 2024-01-03 entirely after. The shape where "the table
     * carries a top" and "the scanned partitions carry a top" disagree.
     */
    private static void createSplitTopTable(String name) throws Exception {
        execute("CREATE TABLE " + name + " (ts TIMESTAMP, val DOUBLE)"
                + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO %s VALUES
                ('2024-01-01T00:00:00', 10.0),
                ('2024-01-01T01:00:00', 20.0)
                """.formatted(name));
        execute("ALTER TABLE " + name + " ADD COLUMN sym SYMBOL");
        execute("""
                INSERT INTO %s VALUES
                ('2024-01-01T02:00:00', 30.0, 'A'),
                ('2024-01-02T00:00:00', 40.0, NULL),
                ('2024-01-02T01:00:00', 50.0, 'B'),
                ('2024-01-02T02:00:00', 60.0, NULL),
                ('2024-01-03T00:00:00', 70.0, NULL),
                ('2024-01-03T01:00:00', 80.0, 'C')
                """.formatted(name));
        execute("ALTER TABLE " + name + " ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, val)");
        engine.releaseAllWriters();
        engine.releaseAllReaders();
    }

    /**
     * Two rows written before {@code sym} exists -- they carry a column top and match the NULL
     * key implicitly -- then one row with a real key above it.
     */
    private static void createTopTable(String name) throws Exception {
        execute("CREATE TABLE " + name + " (ts TIMESTAMP, val DOUBLE)"
                + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO %s VALUES
                ('2024-01-01T00:00:00', 10.0),
                ('2024-01-01T01:00:00', 20.0)
                """.formatted(name));
        execute("ALTER TABLE " + name + " ADD COLUMN sym SYMBOL");
        execute("INSERT INTO " + name + " VALUES ('2024-01-01T02:00:00', 30.0, 'A')");
        execute("ALTER TABLE " + name + " ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, val)");
        engine.releaseAllWriters();
        engine.releaseAllReaders();
    }
}
