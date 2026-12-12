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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.griffin.SqlException;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class LiveViewWindowCallRulesTest extends AbstractLiveViewTest {
    private static final String ANCHOR = "ANCHOR EXPRESSION timestamp_floor('1d', ts)";
    private static final String BARE = "live view unbounded window must have an ANCHOR clause; bare unbounded windows are not supported. "
            + "Add an ANCHOR to bound per-partition state, e.g. ANCHOR EXPRESSION timestamp_floor('1d', ts)";
    private static final String MULTI_ANCHOR = "live view supports at most one anchored WINDOW in V1";
    private static final String PREFIX = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM BEGINNING AS ";
    private static final String ROWS = "ROWS 1 PRECEDING";

    @Test
    public void testAnchoredWindowOverTheWidestRangeFrame() throws Exception {
        // A RANGE frame reaching back the largest offset is the default frame, which the anchor resets, as the
        // bare-unbounded rule reads it.
        assertMemoryLeak(() -> {
            createBase();
            execute(PREFIX + "SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts "
                    + "RANGE BETWEEN 9223372036854775807 PRECEDING AND CURRENT ROW " + ANCHOR + ")");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T10:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T11:00:00.000000Z', NULL, 'b', 2.0),
                    ('2024-01-01T12:00:00.000000Z', NULL, 'a', 4.0),
                    ('2024-01-02T10:00:00.000000Z', NULL, 'a', 8.0),
                    ('2024-01-02T11:00:00.000000Z', NULL, 'b', 16.0)""");
            refresh();
            assertNoRefreshFaults("lv");
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2024-01-01T10:00:00.000000Z\ta\t1.0
                            2024-01-01T11:00:00.000000Z\tb\t2.0
                            2024-01-01T12:00:00.000000Z\ta\t5.0
                            2024-01-02T10:00:00.000000Z\ta\t8.0
                            2024-01-02T11:00:00.000000Z\tb\t16.0
                            """);
        });
    }

    @Test
    public void testAnchoredWindowRules() throws Exception {
        // The rules on an anchored window read the bound window: one anchored window a block, partitioned by columns
        // of its input over the default frame. Of more than one, the reject points at the ANCHOR of the second declared.
        assertMemoryLeak(() -> {
            createBase();
            final String twoRead = "SELECT ts, sum(px) OVER w2 a, sum(px) OVER w1 b FROM base "
                    + "WINDOW w1 AS (PARTITION BY sym ORDER BY ts " + ANCHOR + "), w2 AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '06:00')";
            assertRejectedAt(twoRead, (PREFIX + twoRead).lastIndexOf("ANCHOR"), MULTI_ANCHOR);
            final String readAndUnread = "SELECT ts, sum(px) OVER w1 a FROM base "
                    + "WINDOW w1 AS (PARTITION BY sym ORDER BY ts " + ANCHOR + "), w2 AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '06:00')";
            assertRejectedAt(readAndUnread, (PREFIX + readAndUnread).lastIndexOf("ANCHOR"), MULTI_ANCHOR);
            final String unreadAndRead = "SELECT ts, sum(px) OVER w2 a FROM base "
                    + "WINDOW w1 AS (PARTITION BY sym ORDER BY ts " + ANCHOR + "), w2 AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '06:00')";
            assertRejectedAt(unreadAndRead, (PREFIX + unreadAndRead).lastIndexOf("ANCHOR"), MULTI_ANCHOR);
            final String twoUnread = "SELECT ts, sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") a FROM base "
                    + "WINDOW w1 AS (PARTITION BY sym ORDER BY ts " + ANCHOR + "), w2 AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '06:00')";
            assertRejectedAt(twoUnread, (PREFIX + twoUnread).lastIndexOf("ANCHOR"), MULTI_ANCHOR);
            final String three = "SELECT ts, sum(px) OVER v a FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00'), "
                    + "u AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '06:00'), v AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '12:00')";
            assertRejected(three, "ANCHOR DAILY '06:00'", MULTI_ANCHOR);
            // one window read by two calls is one anchored window
            assertCreated("SELECT ts, sum(px) OVER w a, count() OVER w c FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")");

            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (ORDER BY ts " + ANCHOR + ")", "ANCHOR",
                    "live view anchored WINDOW requires PARTITION BY");
            // the rules on the window come before those on the value of its ANCHOR
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (ORDER BY ts ANCHOR EXPRESSION 1)", "ANCHOR",
                    "live view anchored WINDOW requires PARTITION BY");
            // a window that names another window cannot declare the PARTITION BY the anchor keys on
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW b AS (PARTITION BY sym ORDER BY ts), w AS (b ORDER BY ts " + ANCHOR + ")",
                    "ANCHOR", "live view anchored WINDOW requires PARTITION BY");

            final String bounded = "ANCHOR is incompatible with bounded frames; use a separate WINDOW without ANCHOR for ROWS / RANGE windows";
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS + " " + ANCHOR + ")",
                    "ANCHOR", bounded);
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts "
                    + "RANGE BETWEEN '1' HOUR PRECEDING AND CURRENT ROW " + ANCHOR + ")", "ANCHOR", bounded);
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts "
                    + "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW " + ANCHOR + ")", "ANCHOR", bounded);
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS
                    + " ANCHOR EXPRESSION rnd_long())", "ANCHOR", bounded);

            final String direct = "live view ANCHOR currently requires PARTITION BY to reference base columns directly";
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym::string ORDER BY ts " + ANCHOR + ")",
                    "::string", direct);
            // a cast to the type the column has is a cast all the same
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym::symbol ORDER BY ts " + ANCHOR + ")",
                    "::symbol", direct);
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY px::double ORDER BY ts " + ANCHOR + ")",
                    "::double", direct);
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym, concat(sym, 'x') ORDER BY ts ANCHOR DAILY '00:00')",
                    "concat", direct);
            // a SELECT alias names the column it computes
            assertCreated("SELECT ts, concat(sym, 'x') k, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHOR + ")");
        });
    }

    @Test
    public void testAnchoredWindowsKeepNoUnboundedState() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertCreated("SELECT ts, sym, sum(px) OVER w s, row_number() OVER w r FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")");
        });
    }

    @Test
    public void testAnchoredWindowsOfASubqueryAnswerTheAnchorRules() throws Exception {
        // The code generator builds the anchor of a window in any block, so the rules on anchored windows read the
        // windows of a sub-query too, unlike the rules on window calls.
        assertMemoryLeak(() -> {
            createBase();
            final String outer = "SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") s FROM base WHERE sym IN (SELECT sym FROM ";
            assertCreated(outer + "(SELECT sym, sum(px) OVER u t FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")) WHERE t > 0)");
            final String two = outer + "(SELECT sym, sum(px) OVER u t, sum(px) OVER v t2 FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts "
                    + ANCHOR + "), v AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')) WHERE t > t2)";
            assertRejectedAt(two, (PREFIX + two).lastIndexOf("ANCHOR"), MULTI_ANCHOR);
            assertRejected(outer + "(SELECT sym, sum(px) OVER u t FROM base WINDOW u AS (ORDER BY ts " + ANCHOR + ")) WHERE t > 0)",
                    "ANCHOR", "live view anchored WINDOW requires PARTITION BY");
            assertRejected(outer + "(SELECT sym, sum(px) OVER u t FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ROWS + " " + ANCHOR
                            + ")) WHERE t > 0)", "ANCHOR",
                    "ANCHOR is incompatible with bounded frames; use a separate WINDOW without ANCHOR for ROWS / RANGE windows");
            assertRejected(outer + "(SELECT sym, sum(px) OVER u t FROM base WINDOW u AS (PARTITION BY sym::string ORDER BY ts " + ANCHOR
                    + ")) WHERE t > 0)", "::string", "live view ANCHOR currently requires PARTITION BY to reference base columns directly");
        });
    }

    @Test
    public void testBareUnboundedWindowIsRejectedAtItsPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts) s FROM base", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM base",
                    "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, px + sum(px) OVER (PARTITION BY sym ORDER BY ts) s FROM base", "sym ORDER", BARE);
            // a named window, read or inherited, answers at its definition
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, sum(px) OVER (w) s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE);
            // last_value at the current row keeps no state, unless it skips NULLs or reads no order
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts) l FROM base");
            assertRejected("SELECT ts, sym, last_value(px) IGNORE NULLS OVER (PARTITION BY sym ORDER BY ts) l FROM base", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym) l FROM base", "sym)", BARE);
            // one call keeping state is enough
            assertRejected("SELECT ts, sym, last_value(px) OVER w l, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts)",
                    "sym ORDER", BARE);
        });
    }

    @Test
    public void testLeadIsRejectedAtTheCall() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String message = "lead() is not supported in live views; use lag() for lookback";
            assertRejected("SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") n FROM base", "lead", message);
            assertRejected("SELECT ts, sym, LEAD(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") + 1 n FROM base", "LEAD", message);
            // the bare-unbounded reject of its window comes first
            assertRejected("SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts) n FROM base", "sym ORDER", BARE);
        });
    }

    @Test
    public void testLegacyPlannerKeepsItsParserRules() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            assertRejected("SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") n FROM base", "lead",
                    "lead() is not supported in live views; use lag() for lookback");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            // the legacy parser keeps the anchor rules, and points at a constant anchor itself
            final String twoAnchors = "SELECT ts, sum(px) OVER w2 a, sum(px) OVER w1 b FROM base "
                    + "WINDOW w1 AS (PARTITION BY sym ORDER BY ts " + ANCHOR + "), w2 AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '06:00')";
            assertRejectedAt(twoAnchors, (PREFIX + twoAnchors).lastIndexOf("ANCHOR"), MULTI_ANCHOR);
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym::string ORDER BY ts " + ANCHOR + ")",
                    "::string", "live view ANCHOR currently requires PARTITION BY to reference base columns directly");
            assertRejected("SELECT ts, sum(px) OVER w a FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION 1)",
                    "1)", "ANCHOR EXPRESSION must not be a constant");
            assertRejected("SELECT ts, sum(px) OVER (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00') a FROM base", "ANCHOR",
                    "ANCHOR is only supported on named WINDOW clauses; declare the window with WINDOW <name> AS (...) and reference it from the SELECT");
            // the legacy parser reads no SELECT alias in the ORDER BY of a named window
            assertRejected("SELECT ts, ts AS t2, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY t2 " + ROWS + ")",
                    "t2 " + ROWS, "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, ts AS t2, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") s FROM base "
                    + "WINDOW u AS (PARTITION BY sym ORDER BY t2 " + ROWS + ")", "t2 " + ROWS, "live view named WINDOW must ORDER BY ts");
        });
    }

    @Test
    public void testNamedWindowMustOrderByTheDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym " + ROWS + ")", "sym " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            // with neither PARTITION BY nor ORDER BY, the reject points at the call
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (" + ROWS + ")", "sum",
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts, px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY a single column (ts)");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts2 " + ROWS + ")", "ts2 " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY timestamp_floor('1s', ts) " + ROWS + ")",
                    "timestamp_floor('1s'", "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts DESC " + ROWS + ")", "ts DESC",
                    "live view named WINDOW must ORDER BY ts ASC");
            // the binder names a column the input does not have
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY nosuch " + ROWS + ")", "nosuch",
                    "Invalid column: nosuch");
            // a named window in a sub-query, over an input without a designated timestamp, passes the rule
            assertCreated("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") s FROM base "
                    + "WHERE sym IN (SELECT sym FROM (SELECT sym, sum(px) OVER w s FROM (SELECT sym, px FROM base) WINDOW w AS (PARTITION BY sym " + ROWS + ")))");
        });
    }

    @Test
    public void testNamedWindowOrderedByASelectAlias() throws Exception {
        // A SELECT alias in the ORDER BY of a named window names the column it stands for, whether a call reads the
        // window or not.
        assertMemoryLeak(() -> {
            createBase();
            final String aliased = "SELECT ts, ts AS t2, sym, ";
            final String read = "sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS + "), ";
            assertCreated(aliased + "sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY t2 " + ROWS + ")");
            assertCreated(aliased + "sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") s FROM base "
                    + "WINDOW u AS (PARTITION BY sym ORDER BY t2 " + ROWS + ")");
            assertCreated(aliased + read + "u AS (PARTITION BY sym ORDER BY t2 " + ROWS + ")");
            assertRejected(aliased + "px FROM base WINDOW u AS (PARTITION BY sym ORDER BY t2 " + ROWS + ")", "SELECT",
                    "live view select must contain at least one window function");
            // the alias of a computed column names no column of the input
            final String floored = "SELECT ts, timestamp_floor('1s', ts) f, sym, ";
            assertRejected(floored + "sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY f " + ROWS + ")", "f " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected(floored + read + "u AS (PARTITION BY sym ORDER BY f " + ROWS + ")", "f " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            // nor does the alias of a window call
            final String windowAlias = "SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY s " + ROWS + ")";
            assertRejectedAt(windowAlias, (PREFIX + windowAlias).indexOf("BY s ") + 3, "Invalid column: s");
        });
    }

    @Test
    public void testNamedWindowOrderedByTheTimestampUnderAnotherSpelling() throws Exception {
        // The rule reads the column the ORDER BY binds to, not its spelling.
        assertMemoryLeak(() -> {
            createBase();
            execute(PREFIX + "SELECT ts, sym, sum(px) OVER w s FROM base b WINDOW w AS (PARTITION BY sym ORDER BY b.ts " + ROWS + ")");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'a', 2.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'b', 4.0),
                    ('2024-01-01T00:00:03.000000Z', NULL, 'a', 3.0)""");
            refresh();
            assertNoRefreshFaults("lv");
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:01.000000Z\ta\t3.0
                            2024-01-01T00:00:02.000000Z\tb\t4.0
                            2024-01-01T00:00:03.000000Z\ta\t5.0
                            """);
            execute("DROP LIVE VIEW lv");
            drainWalQueue();
            assertCreated("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY \"ts\" " + ROWS + ")");
            assertCreated("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY base.ts ASC " + ROWS + ")");
            // a window no call reads takes the same spellings
            final String read = "sum(px) OVER w s FROM base b WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS + "), ";
            assertCreated("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY b.ts " + ROWS + ")");
            assertCreated("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY \"ts\" " + ROWS + ")");
            assertCreated("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS + "), "
                    + "u AS (PARTITION BY sym ORDER BY base.ts " + ROWS + ")");
            // as in a SELECT without window calls, which the check of the plan then rejects for having none
            assertRejected("SELECT ts, sym, px FROM base b WINDOW u AS (PARTITION BY sym ORDER BY b.ts " + ROWS + ")", "SELECT",
                    "live view select must contain at least one window function");
        });
    }

    @Test
    public void testRankingNeedsAnAnchor() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, row_number() OVER (ORDER BY ts) r FROM base", "row_number",
                    "live view select cannot use row_number() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
                            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
            assertRejected("SELECT ts, sym, RANK() OVER (ORDER BY ts) r FROM base", "RANK",
                    "live view select cannot use RANK() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
                            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
            assertRejected("SELECT ts, sym, dense_rank() OVER (ORDER BY ts " + ROWS + ") r FROM base", "dense_rank",
                    "live view select cannot use dense_rank() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
                            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
        });
    }

    @Test
    public void testUnboundedFrameStartNeedsAnAnchor() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, sum(px) OVER (ORDER BY ts) s FROM base", "sum", unboundedStart("sum"));
            assertRejected("SELECT ts, sym, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) a FROM base",
                    "avg", unboundedStart("avg"));
            assertRejected("SELECT ts, sym, first_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) f FROM base",
                    "first_value", unboundedStart("first_value"));
            // last_value over a ROWS frame ending below the current row keeps the rows behind it, unless it skips NULLs
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) l FROM base");
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) l FROM base");
            // ending at the current row, it keeps no state at all
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) l FROM base");
            // ending above the current row, it reads rows yet to come
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) l FROM base",
                    "last_value", unboundedStart("last_value"));
            // a frame starting at the current row passes the rule, and the check of the factories names what sum() lacks
            assertRejectedAt("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS CURRENT ROW) s FROM base", "CREATE LIVE VIEW ".length(),
                    "live view select cannot use window function sum(); incremental snapshot is not supported for this function yet");
            // no frame ends at UNBOUNDED PRECEDING, inline or named
            final String endMessage = "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING";
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) l "
                    + "FROM base", "PRECEDING) l", endMessage);
            assertRejected("SELECT ts, sym, last_value(px) OVER w l FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING)", "PRECEDING)", endMessage);
            assertRejected("SELECT ts, sym, last_value(px) IGNORE NULLS OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) l FROM base",
                    "last_value", unboundedStart("last_value"));
            // a RANGE end is a time offset, which names no row
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND '1' SECOND PRECEDING) l FROM base",
                    "last_value", unboundedStart("last_value"));
        });
    }

    @Test
    public void testUnreadNamedWindows() throws Exception {
        // A named window no call reads still answers to the ORDER BY rule, carries no ANCHOR, and keeps no bare
        // unbounded frame; a call inheriting from it does not read it.
        assertMemoryLeak(() -> {
            createBase();
            final String read = "sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS + "), ";
            assertCreated("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY ts " + ROWS + ")");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY ts DESC " + ROWS + ")", "ts DESC",
                    "live view named WINDOW must ORDER BY ts ASC");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY ts)", "sym ORDER BY ts)", BARE);
            assertCreated("SELECT ts, sym, " + read + "u AS (ORDER BY ts)");
            // the ORDER BY of a window no call reads binds as that of a window a call reads does
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY nosuch " + ROWS + ")", "nosuch",
                    "Invalid column: nosuch");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY timestamp_floor('1s', ts) " + ROWS + ")",
                    "timestamp_floor('1s'", "live view named WINDOW must ORDER BY ts");
            // without PARTITION BY the reject points at the ORDER BY, and without either at the SELECT
            assertRejected("SELECT ts, sym, " + read + "u AS (ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, " + read + "u AS (" + ROWS + ")", "SELECT",
                    "live view named WINDOW must ORDER BY ts");
            // a SELECT without window calls reads none of its windows
            assertRejected("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ROWS + ")", "SELECT",
                    "live view select must contain at least one window function");
            // the windows no call reads resolve in the order they are declared, each answering to the rules on its ANCHOR
            final String resolveFirst = "SELECT ts, sym, " + read + "u1 AS (PARTITION BY sym ORDER BY ts ROWS nosuch PRECEDING), "
                    + "u2 AS (ORDER BY ts " + ANCHOR + ")";
            assertRejected(resolveFirst, "nosuch", "Invalid column: nosuch");
            final String anchorFirst = "SELECT ts, sym, " + read + "u1 AS (ORDER BY ts " + ANCHOR + "), "
                    + "u2 AS (PARTITION BY sym ORDER BY ts ROWS nosuch PRECEDING)";
            assertRejected(anchorFirst, "ANCHOR", "live view anchored WINDOW requires PARTITION BY");
            assertRejected("SELECT ts, sym, sum(px) OVER (u " + ROWS + ") s FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")",
                    "ANCHOR", "live view anchored WINDOW 'u' is not referenced by any window function; an ANCHOR bounds the state of the calls "
                            + "over its window, so it has nothing to reset. A window inheriting from it, e.g. WINDOW w2 AS (u ORDER BY ts), "
                            + "does not carry its ANCHOR either - the call has to name it directly, e.g. OVER u");
        });
    }

    @Test
    public void testPlainSelectAnswersNoLiveViewRule() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'b', 2.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'a', 3.0)""");
            drainWalQueue();
            assertQuery("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY px)")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tpx
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:01.000000Z\tb\t2.0
                            2024-01-01T00:00:02.000000Z\ta\t3.0
                            """);
        });
    }

    @Test
    public void testWindowOverARightJoinAnswersTheSingleTableRule() throws Exception {
        // The parser refuses the join before the window rules read the window it orders by c.px.
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT b.ts, b.sym, sum(b.px) OVER w s FROM base b RIGHT JOIN base c ON (sym) "
                            + "WINDOW w AS (PARTITION BY b.sym ORDER BY c.px " + ROWS + ")",
                    "RIGHT", "live view requires a single base table in FROM clause");
        });
    }

    @Test
    public void testWindowsOfAnExpressionSubqueryAnswerNoRule() throws Exception {
        // A sub-query in WHERE runs whole each time the refresh evaluates the filter, so the rules on the window state
        // the refresh keeps do not read its windows: neither lead() nor a named window ordered by another column.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE TABLE plain (sym SYMBOL, px DOUBLE)");
            execute("INSERT INTO plain VALUES ('a', 1.0), ('b', 2.0), ('c', 3.0)");
            execute(PREFIX + "SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") s FROM base "
                    + "WHERE sym IN (SELECT sym FROM (SELECT sym, lead(px) OVER (ORDER BY px) n, sum(px) OVER u t FROM plain "
                    + "WINDOW u AS (PARTITION BY sym ORDER BY px " + ROWS + ")) WHERE n IS NOT NULL)");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'c', 5.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'b', 2.0),
                    ('2024-01-01T00:00:03.000000Z', NULL, 'a', 3.0)""");
            refresh();
            assertNoRefreshFaults("lv");
            // lead(px) is NULL for 'c' alone, the largest px of plain
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:02.000000Z\tb\t2.0
                            2024-01-01T00:00:03.000000Z\ta\t4.0
                            """);
        });
    }

    @Test
    public void testUnreadNamedWindowAliasDoesNotLeakAcrossBlocks() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            // Block 1 aggregates with 4 columns and an unread named window referencing a SELECT alias,
            // populating BindScope.selectAliasIndexes without running hasProjectionReferences().
            // Block 2 has fewer columns and its own unread named window alias at the same scope depth.
            assertCreated("""
                    WITH a AS (
                        SELECT sym, px, ts2, ts AS t_alias, count() c
                        FROM base
                        GROUP BY sym, px, ts2, ts
                        WINDOW w1 AS (ORDER BY t_alias ROWS 1 PRECEDING)
                    )
                    SELECT ts, ts AS t_alias2, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS 1 PRECEDING) s
                    FROM base
                    WINDOW w2 AS (ORDER BY t_alias2 ROWS 1 PRECEDING)
                    """);
        });
    }

    private static void assertCreated(String select) throws SqlException {
        execute(PREFIX + select);
        Assert.assertNotNull(engine.getTableTokenIfExists("lv"));
        execute("DROP LIVE VIEW lv");
        drainWalQueue();
    }

    private static void assertRejected(String select, String token, String message) {
        final int position = (PREFIX + select).indexOf(token, PREFIX.length());
        Assert.assertTrue(token, position > -1);
        assertRejectedAt(select, position, message);
    }

    private static void assertRejectedAt(String select, int position, String message) {
        final String sql = PREFIX + select;
        try {
            execute(sql);
            Assert.fail("expected a reject: " + sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        Assert.assertNull(engine.getTableTokenIfExists("lv"));
    }

    private static String unboundedStart(String function) {
        return "live view select cannot use " + function + "() over a frame starting at UNBOUNDED PRECEDING; it has no finite out-of-order "
                + "influence boundary, so a late row would replay the whole history. Bound the frame, e.g. ROWS BETWEEN 1000 PRECEDING AND "
                + "CURRENT ROW, or add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION "
                + "timestamp_floor('1d', <ts>))";
    }

    private void createBase() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, ts2 TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private void refresh() {
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            driveRefreshToQuiescence(job);
        }
    }
}
