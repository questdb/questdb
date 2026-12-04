/*******************************************************************************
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
import io.questdb.cairo.CairoEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPool;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * cairo.sql.pivot.fuse.source.enabled: a PIVOT over a plain projection subquery aggregates the
 * subquery's table directly, so its inner GROUP BY runs as a parallel GROUP BY.
 * Each query runs with the fusion off first; that output, column names and order included, is the
 * expected output with the fusion on. The measures are sums of quarters, which add exactly in any order,
 * so the comparison is exact even though the fused GROUP BY merges per-worker partial sums.
 */
public class PivotFuseSourceTest extends AbstractCairoTest {
    private static final String SYMS = "('A','B','C','D','E','zz')";
    // the start of every hour the quote rows cover, and of one more, for the outer side of a JOIN
    private static final String HOURS = "SELECT ((x - 1) * 3_600_000_000)::TIMESTAMP AS hh FROM long_sequence(12)";
    // three rows with the columns of PIVOT_AB that no PIVOT produces: a statement that reads them first has
    // its PIVOT in a later branch, so only that PIVOT can match the fused-plan check
    private static final String NON_PIVOT_ROWS = "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, bid AS A, ask AS B FROM quote LIMIT 3)";
    private static final String PIVOT_AB = "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM quote) "
            + "PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h)";
    private static final String PIVOT_CD = "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, ask AS a FROM quote WHERE bsize > 50) "
            + "PIVOT (sum(a) FOR sym IN ('C', 'D') GROUP BY h)";
    private static final String[] FUSED = {
            // the IN list from an unordered SELECT DISTINCT, ORDER BY the group key
            "SELECT * FROM (SELECT timestamp_floor('10m', ts) AS minute, sym, (bsize * bid + asize * ask) / (bsize + asize) AS liq FROM quote WHERE sym IN " + SYMS + ") "
                    + "PIVOT (avg(liq) FOR sym IN (SELECT DISTINCT sym FROM quote WHERE sym IN " + SYMS + ") GROUP BY minute) ORDER BY minute",
            // a literal IN list, several aggregates, count(*) and sum (zero on empty)
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2, ask - bid AS spread, bsize FROM quote) "
                    + "PIVOT (sum(b2), avg(spread) AS sp, count(*) AS n, max(bsize) FOR sym IN ('A', 'B', 'C') GROUP BY h) ORDER BY h",
            // NULL symbols, NULL measures, a FOR value without rows
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, CASE WHEN bsize % 5 = 0 THEN NULL ELSE bid END AS v, "
                    + "CASE WHEN bsize % 7 = 0 THEN NULL ELSE ask END AS w FROM quote) "
                    + "PIVOT (avg(v), first(w) AS f FOR sym IN ('A', NULL, 'nope') GROUP BY h) ORDER BY h",
            "SELECT * FROM (SELECT ts, sym, bid FROM quote) PIVOT (sum(bid) FOR sym IN (NULL, 'A') GROUP BY timestamp_floor('2h', ts)) ORDER BY 1",
            // two FOR columns and two GROUP BY keys
            "SELECT * FROM (SELECT timestamp_floor('2h', ts) AS h, sym, bsize, bid > 50 AS big, ask AS a FROM quote WHERE bid > 2) "
                    + "PIVOT (sum(a) FOR sym IN ('A', 'B') bsize IN (10, 60, 61) GROUP BY h, big) ORDER BY h, big",
            // a WHERE between the subquery and PIVOT, references qualified by the source alias
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid + ask AS mid2, bid FROM quote) q WHERE q.bid > 10 "
                    + "PIVOT (sum(mid2), count() AS n FOR sym IN ('A', 'C') GROUP BY h) ORDER BY h",
            // a CTE source
            "WITH src AS (SELECT timestamp_floor('1h', ts) AS h, sym, bid * bsize AS notional FROM quote WHERE bsize < 90) "
                    + "SELECT * FROM src PIVOT (sum(notional) FOR sym IN ('A', 'B', 'D') GROUP BY h) ORDER BY h",
            // order-sensitive aggregates
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid, ts AS t FROM quote) "
                    + "PIVOT (first(bid) AS fb, last(bid) AS lb, min(t) AS mt FOR sym IN ('B', 'E') GROUP BY h) ORDER BY h",
            // a projected expression reading a column projected as itself: the name means the same either way
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid, bid * 2 AS b2 FROM quote) "
                    + "PIVOT (sum(bid), max(b2) AS mx FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
    };
    // A PIVOT in a later set-operation branch or on the joined side of a JOIN sits off its query's top-level
    // nested chain, inside a sub-query too. There, the optimiser once left the fused PIVOT's filter model
    // without columns, and the statement failed with "Invalid column".
    private static final String[] FUSED_IN_SET_OPERATIONS_AND_JOINS = {
            // the second branch of a UNION ALL, then the second and the third
            "SELECT * FROM (" + NON_PIVOT_ROWS + " UNION ALL " + PIVOT_AB + ") ORDER BY h, A, B",
            "SELECT * FROM (" + NON_PIVOT_ROWS + " UNION ALL " + PIVOT_CD + " UNION ALL " + PIVOT_AB + ") ORDER BY h, A, B",
            // UNION, EXCEPT and INTERSECT
            "SELECT * FROM (" + NON_PIVOT_ROWS + " UNION " + PIVOT_AB + ") ORDER BY h, A, B",
            "SELECT * FROM (" + NON_PIVOT_ROWS + " EXCEPT " + PIVOT_AB + ") ORDER BY h, A, B",
            "SELECT * FROM (" + PIVOT_AB + " INTERSECT " + PIVOT_AB + ") ORDER BY h, A, B",
            // the joined side of a LEFT JOIN and of a CROSS JOIN
            "SELECT t.hh, p.A, p.B FROM (" + HOURS + ") t LEFT JOIN (" + PIVOT_AB + ") p ON t.hh = p.h ORDER BY t.hh",
            "SELECT * FROM (SELECT x FROM long_sequence(2)) l CROSS JOIN (" + PIVOT_AB + ") p ORDER BY x, h",
            // the right side of a LATERAL join, correlated and not
            "SELECT t.hh, p.A, p.B FROM (" + HOURS + ") t CROSS JOIN LATERAL (SELECT * FROM (" + PIVOT_AB + ") WHERE h = t.hh) p ORDER BY t.hh",
            "SELECT l.x, p.h, p.A FROM (SELECT x FROM long_sequence(2)) l CROSS JOIN LATERAL (" + PIVOT_AB + ") p ORDER BY l.x, p.h",
            // two PIVOTs, the second off the chain: both sides of a JOIN, and two UNION ALL branches over one CTE
            "SELECT a.h, a.A, a.B, c.C, c.D FROM (" + PIVOT_AB + ") a JOIN (" + PIVOT_CD + ") c ON a.h = c.h ORDER BY a.h",
            "WITH src AS (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM quote) "
                    + "SELECT * FROM (SELECT * FROM src PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h) "
                    + "UNION ALL SELECT * FROM src PIVOT (sum(b2) FOR sym IN ('C', 'D') GROUP BY h)) ORDER BY h, A, B",
            // a source alias, a WHERE and a sub-query IN list in a UNION ALL branch
            "SELECT * FROM (" + NON_PIVOT_ROWS + " UNION ALL SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid AS b FROM quote) q WHERE q.b > 10 "
                    + "PIVOT (sum(b) FOR sym IN (SELECT DISTINCT sym FROM quote WHERE sym IN ('A', 'E') ORDER BY sym) GROUP BY h)) ORDER BY h, A, B",
            // a UNION ALL in a sub-query of a WHERE clause
            "SELECT ts, sym, bid FROM quote WHERE sym IN (SELECT CASE WHEN h < '1970-01-01T05:00:00.000000Z' THEN 'A'::VARCHAR ELSE 'C'::VARCHAR END "
                    + "FROM (" + NON_PIVOT_ROWS + " UNION ALL " + PIVOT_AB + ")) LIMIT 4",
    };
    private static final String[] NOT_FUSED = {
            // an aggregating subquery (the hand-written form of the same query) is already parallel inside
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, avg(bid) AS v FROM quote GROUP BY h, sym) "
                    + "PIVOT (avg(v) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // an implicitly aggregating subquery
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, count_distinct(bsize) AS v FROM quote) "
                    + "PIVOT (avg(v) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // a window function in the subquery
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid - lag(bid) OVER (PARTITION BY sym ORDER BY ts) AS d FROM quote) "
                    + "PIVOT (sum(d) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // a projected expression referenced twice
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM quote) "
                    + "PIVOT (sum(b2), max(b2) AS mx FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // LIMIT and ORDER BY in the subquery
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid FROM quote ORDER BY ts LIMIT 5000) "
                    + "PIVOT (sum(bid) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // a computed FOR column: referenced by the inner GROUP BY and by the pushed-down IN filter
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, coalesce(sym, 'none') AS s, bid FROM quote) "
                    + "PIVOT (avg(bid) FOR s IN ('A', 'none', 'nope') GROUP BY h) ORDER BY h",
            "SELECT * FROM (SELECT timestamp_floor('2h', ts) AS h, sym, bsize % 2 AS odd, bsize > 50 AS big, ask AS a FROM quote WHERE bid > 2) "
                    + "PIVOT (sum(a) FOR sym IN ('A', 'B') odd IN (0, 1) GROUP BY h, big) ORDER BY h, big",
            // columns qualified by the FROM's alias
            "SELECT * FROM (SELECT timestamp_floor('1h', q.ts) AS h, q.sym AS sym, q.bid AS bid FROM quote q) "
                    + "PIVOT (sum(bid) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // a projected column the PIVOT does not use
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid, ask * 2 AS unused FROM quote) "
                    + "PIVOT (sum(bid) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // an alias shadowing a FROM column, read by another projected expression
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid AS ask, ask * 2 AS a2 FROM quote) "
                    + "PIVOT (sum(ask), sum(a2) AS s2 FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            "SELECT * FROM (SELECT ts, sym, s * 2 AS s2 FROM (SELECT ts, sym, sum(bid) s FROM quote SAMPLE BY 1h)) "
                    + "PIVOT (sum(s2) FOR sym IN ('A', 'B') GROUP BY ts) ORDER BY ts",
            // DISTINCT, UNION ALL and LATEST ON under the projection
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM (SELECT DISTINCT ts, sym, bid FROM quote)) "
                    + "PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM (SELECT ts, sym, bid FROM quote WHERE bsize < 50 UNION ALL SELECT ts, sym, ask FROM quote WHERE bsize > 70)) "
                    + "PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM (SELECT * FROM quote LATEST ON ts PARTITION BY sym, bsize)) "
                    + "PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h",
            // a table source is parallel already
            "SELECT * FROM quote PIVOT (sum(bid) FOR sym IN ('A', 'B') GROUP BY bsize) ORDER BY bsize",
    };

    @Test
    public void testExplain() throws Exception {
        assertMemoryLeak(() -> {
            createQuote(engine, sqlExecutionContext);
            final String query = "SELECT * FROM (SELECT timestamp_floor('10m', ts) AS minute, sym, (bsize * bid + asize * ask) / (bsize + asize) AS liq "
                    + "FROM quote WHERE sym IN ('A', 'B')) PIVOT (avg(liq) FOR sym IN ('A', 'B') GROUP BY minute) ORDER BY minute";
            setProperty(PropertyKey.CAIRO_SQL_PIVOT_FUSE_SOURCE_ENABLED, "false");
            assertPlan(
                    query,
                    """
                            Encode sort light
                              keys: [minute]
                                GroupBy vectorized: false
                                  keys: [minute]
                                  values: [first_not_null(case([avg(liq),NaN,sym,switch(sym,'A',avg(liq),NaN)])),first_not_null(case([avg(liq),NaN,sym,switch(sym,'B',avg(liq),NaN)]))]
                                    GroupBy vectorized: false
                                      keys: [minute,sym]
                                      values: [avg(liq)]
                                        VirtualRecord
                                          functions: [timestamp_floor('minute',ts),bsize*bid+asize*ask/bsize+asize,sym]
                                            Async JIT Filter workers: 1
                                              filter: (sym in [A,B] and sym in [A,B])
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: quote
                            """
            );
            setProperty(PropertyKey.CAIRO_SQL_PIVOT_FUSE_SOURCE_ENABLED, "true");
            assertPlan(
                    query,
                    """
                            Encode sort light
                              keys: [minute]
                                GroupBy vectorized: false
                                  keys: [minute]
                                  values: [first_not_null(case([avg(liq),NaN,sym,switch(sym,'A',avg(liq),NaN)])),first_not_null(case([avg(liq),NaN,sym,switch(sym,'B',avg(liq),NaN)]))]
                                    Async JIT Stream Group By workers: 1
                                      segmentKey: timestamp_floor('minute',ts)
                                      keys: [minute,sym]
                                      keyFunctions: [timestamp_floor('minute',ts)]
                                      values: [avg(bsize*bid+asize*ask/bsize+asize)]
                                      filter: (sym in [A,B] and sym in [A,B])
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: quote
                            """
            );
        });
    }

    @Test
    public void testFusedMatchesUnfused() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createQuote(engine, ctx);
                        for (String query : FUSED) {
                            assertMatchesUnfused(engine, ctx, query, true);
                        }
                        for (String query : NOT_FUSED) {
                            assertMatchesUnfused(engine, ctx, query, false);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testFusedInSetOperationsAndJoinsMatchesUnfused() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createQuote(engine, ctx);
                        for (String query : FUSED_IN_SET_OPERATIONS_AND_JOINS) {
                            assertMatchesUnfused(engine, ctx, query, true);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testAliasOfAnEarlierAliasNotFused() throws Exception {
        // b3 reads the projected alias b2x, which the projection's FROM does not have: substituting b3 alone
        // made a valid query fail with "Invalid column: b2x"
        assertNotFused(
                "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2x, b2x + 1 AS b3 FROM quote) "
                        + "PIVOT (sum(b3), max(b2x) AS mx FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h"
        );
    }

    @Test
    public void testFromSelectStarPassThroughNotFused() throws Exception {
        // only a table FROM is fused; fusing through these pass-throughs failed with "Invalid column: ts"
        assertNotFused(
                "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM (SELECT * FROM (SELECT * FROM quote) WHERE bsize > 10)) "
                        + "PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h"
        );
    }

    @Test
    public void testHintsStillApply() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE q (ts TIMESTAMP, sym SYMBOL INDEX, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO q SELECT (x * 60_000_000)::timestamp, rnd_symbol('A', 'B', 'C'), x * 0.25 FROM long_sequence(500)");
            final String query = "SELECT /*+ no_index */ * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid * 2 AS b2 FROM q WHERE sym IN ('A', 'B')) "
                    + "PIVOT (sum(b2) FOR sym IN ('A', 'B') GROUP BY h) ORDER BY h";
            for (String enabled : new String[]{"false", "true"}) {
                setProperty(PropertyKey.CAIRO_SQL_PIVOT_FUSE_SOURCE_ENABLED, enabled);
                final String plan = plan(engine, sqlExecutionContext, query);
                Assert.assertFalse(plan, plan.contains("Index"));
                Assert.assertTrue(plan, plan.contains("Frame forward scan on: q"));
            }
            assertMatchesUnfused(engine, sqlExecutionContext, query, true);
        });
    }

    @Test
    public void testSampleByFillSourceNotFused() throws Exception {
        // the pivot IN filter sits above the fill; fused, it was pushed below it and the fill made an extra
        // all-NULL bucket for a row of another symbol
        assertNotFused(
                "SELECT * FROM (SELECT ts, sym, s * 2 AS s2 FROM (SELECT ts, sym, sum(bid) s FROM quote SAMPLE BY 1h FILL(NULL))) "
                        + "PIVOT (sum(s2) FOR sym IN ('A', 'B') GROUP BY ts) ORDER BY ts"
        );
    }

    @Test
    public void testUnknownColumnErrorUnchanged() throws Exception {
        assertMemoryLeak(() -> {
            createQuote(engine, sqlExecutionContext);
            final String query = "SELECT * FROM (SELECT timestamp_floor('1h', ts) AS h, sym, bid FROM quote) PIVOT (sum(ask) FOR sym IN ('A') GROUP BY h)";
            String unfused = null;
            for (String enabled : new String[]{"false", "true"}) {
                setProperty(PropertyKey.CAIRO_SQL_PIVOT_FUSE_SOURCE_ENABLED, enabled);
                try {
                    plan(engine, sqlExecutionContext, query);
                    Assert.fail();
                } catch (SqlException e) {
                    if (unfused == null) {
                        unfused = e.getMessage();
                    } else {
                        Assert.assertEquals(unfused, e.getMessage());
                    }
                }
            }
        });
    }

    private static void assertNotFused(String query) throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createQuote(engine, ctx);
                        assertMatchesUnfused(engine, ctx, query, false);
                    },
                    configuration,
                    LOG
            );
        });
    }

    private static void assertMatchesUnfused(CairoEngine engine, SqlExecutionContext ctx, String query, boolean fused) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PIVOT_FUSE_SOURCE_ENABLED, "false");
        final String unfusedPlan = plan(engine, ctx, query);
        final StringSink expected = new StringSink();
        TestUtils.printSql(engine, ctx, query, expected);
        setProperty(PropertyKey.CAIRO_SQL_PIVOT_FUSE_SOURCE_ENABLED, "true");
        final String fusedPlan = plan(engine, ctx, query);
        if (fused) {
            // the pivot's inner GROUP BY reads the table: no projection between them; a GROUP BY of a time
            // bucket runs as a stream GROUP BY, which prints its segment key first
            Assert.assertTrue(query + '\n' + fusedPlan, fusedPlan.matches("(?s).*Async (JIT )?(Stream )?Group By workers: \\d+\\n(\\s+segmentKey: [^\\n]*\\n)?\\s+keys: .*"));
        } else {
            Assert.assertEquals(query, unfusedPlan, fusedPlan);
        }
        Assert.assertTrue(query + '\n' + expected, expected.toString().split("\n").length > 2);
        new QueryAssertion(engine, ctx, () -> {
        }, query)
                .noLeakCheck()
                .sizeMayVary()
                .inferRandomAccess()
                .inferTimestamp()
                .returns(expected.toString());
    }

    private static void assertPlan(String query, String expected) throws SqlException {
        TestUtils.assertEquals("QUERY PLAN\n" + expected, plan(engine, sqlExecutionContext, query));
    }

    private static void createQuote(CairoEngine engine, SqlExecutionContext ctx) throws SqlException {
        engine.execute("CREATE TABLE quote (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE, bsize INT, asize INT) TIMESTAMP(ts) PARTITION BY HOUR", ctx);
        // quarters only (sums are exact in any order); bsize = asize keeps the size-weighted
        // mid exact too: (b * bid + b * ask) / 2b = (bid + ask) / 2
        engine.execute(
                """
                        INSERT INTO quote SELECT
                            (x * 3_000_000)::timestamp,
                            CASE WHEN x % 17 = 0 THEN NULL ELSE rnd_symbol('A', 'B', 'C', 'D', 'E', 'F') END,
                            rnd_int(1, 400, 0) * 0.25,
                            rnd_int(1, 400, 0) * 0.25,
                            rnd_int(1, 100, 0) AS b,
                            0
                        FROM long_sequence(12_000)
                        """,
                ctx
        );
        engine.execute("UPDATE quote SET asize = bsize", ctx);
    }

    private static String plan(CairoEngine engine, SqlExecutionContext ctx, String query) throws SqlException {
        final StringSink sink = new StringSink();
        engine.print("EXPLAIN " + query, sink, ctx);
        return sink.toString();
    }
}
