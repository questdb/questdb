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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * Regression coverage for the posting-index DISTINCT fast path in
 * {@code ScanFactoryGenerator.generatePostingDistinct()} when the base table's WHERE clause
 * carries a scalar-subquery designated-timestamp bound (a plain {@code ts >= (SELECT ...)}
 * or a nested {@code LATEST ON ...} subquery).
 *
 * <p>That branch runs {@code IntervalExtractor.extract()} on the base table's WHERE clause
 * to decide whether the predicate reduces to interval-only intrinsics. When the scalar-subquery
 * timestamp bound resolves to a pure runtime interval (no residual filter, no key predicate), the
 * generator dispatches to {@code PostingIndexDistinctRecordCursorFactory} over an
 * {@code IntervalPartitionFrameCursorFactory}. These tests pin that both the plan (posting-index
 * DISTINCT over an interval scan) and the rows match the equivalent constant-bound query.
 */
public class PostingIndexDistinctSubqueryBoundTest extends AbstractCairoTest {

    @Test
    public void testInSubqueryOverSerialPostingIndexDistinct() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, false);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A'),
                        ('2024-01-01T01:00:00.000000Z', 'B'),
                        ('2024-01-02T00:00:00.000000Z', 'A')
                    """);
            final String expected = """
                    ts	sym
                    2024-01-01T00:00:00.000000Z	A
                    2024-01-01T01:00:00.000000Z	B
                    2024-01-02T00:00:00.000000Z	A
                    """;
            assertQuery("SELECT ts, sym FROM t WHERE sym IN (SELECT sym FROM t GROUP BY sym)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expected);
            assertQuery("SELECT ts, sym FROM t WHERE sym IN (SELECT DISTINCT sym FROM t)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(expected);
        });
    }

    @Test
    public void testPostingIndexDistinctOverListOfTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d_events3 (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO d_events3 VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A'),
                        ('2024-01-01T12:00:00.000000Z', 'B'),
                        ('2024-01-02T00:00:00.000000Z', 'A'),
                        ('2024-01-02T06:00:00.000000Z', 'C')
                    """);
            engine.releaseAllWriters();
            final String list = "ts IN ('2024-01-01T00:00:00.000000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T06:00:00.000000Z')";
            for (String predicate : new String[]{list, list + " AND ts IN '2024-01'", "ts > '2023-12-31' AND " + list}) {
                // the index would look A, B and C up at each of the timestamps
                assertQuery("SELECT DISTINCT sym FROM d_events3 WHERE " + predicate + " ORDER BY sym")
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Interval forward scan on: d_events3")
                        .withPlanNotContaining("PostingIndex")
                        .withBatchPlanContaining("Interval Scan", "d_events3")
                        .withBatchPlanNotContaining("Distinct Index Scan")
                        .returns("sym\nA\nC\n");
            }
            // one interval that is a range keeps the index
            assertQuery("SELECT DISTINCT sym FROM d_events3 WHERE ts = '2024-01-01T00:00:00.000000Z' OR ts IN '2024-01-02' ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("PostingIndex op: distinct on: sym")
                    .withBatchPlanContaining("Distinct Index Scan", "d_events3")
                    .returns("sym\nA\nC\n");
            // the timestamps a bind variable holds are not known at planning
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-02T06:00:00.000000Z"));
            assertQuery("SELECT DISTINCT sym FROM d_events3 WHERE ts = $1 OR ts = '2024-01-01T00:00:00.000000Z' ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("PostingIndex op: distinct on: sym")
                    .withBatchPlanContaining("Distinct Index Scan", "d_events3")
                    .returns("sym\nA\nC\n");
        });
    }

    @Test
    public void testPostingIndexDistinctOverRepeatedTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            // 80 rows of 2 symbols, 20 at each of 4 timestamps
            execute("CREATE TABLE d_events4 (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO d_events4 SELECT ((x - 1) / 20 * 1_000_000)::TIMESTAMP, 'k' || (2 - x % 2) FROM long_sequence(80)");
            engine.releaseAllWriters();
            // 2 symbols at 2 timestamps are 4 lookups, one per 20 rows of the table
            final String two = "'1970-01-01T00:00:01.000000Z', '1970-01-01T00:00:03.000000Z'";
            assertQuery("SELECT DISTINCT sym FROM d_events4 WHERE ts IN (" + two + ") ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("PostingIndex op: distinct on: sym")
                    .withBatchPlanContaining("Distinct Index Scan", "d_events4")
                    .returns("sym\nk1\nk2\n");
            // 2 more lookups cost more than the rows
            assertQuery("SELECT DISTINCT sym FROM d_events4 WHERE ts IN (" + two + ", '1970-01-01T00:00:02.000000Z') ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("PostingIndex")
                    .withBatchPlanNotContaining("Distinct Index Scan")
                    .returns("sym\nk1\nk2\n");
            // no timestamp
            assertQuery("SELECT DISTINCT sym FROM d_events4 WHERE ts IN (" + two + ") AND ts IN '1971'")
                    .noLeakCheck()
                    .sizeMayVary()
                    .withPlanNotContaining("PostingIndex")
                    .withBatchPlanNotContaining("Distinct Index Scan")
                    .returns("sym\n");
        });
    }

    @Test
    public void testPostingIndexDistinctWithNestedLatestBySubqueryBound() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE d_events (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO d_events VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A'),
                        ('2024-01-01T12:00:00.000000Z', 'B'),
                        ('2024-01-02T00:00:00.000000Z', 'A'),
                        ('2024-01-02T06:00:00.000000Z', 'C'),
                        ('2024-01-03T00:00:00.000000Z', 'B'),
                        ('2024-01-03T12:00:00.000000Z', 'D')
                    """);
            // The latest lo per selector 'x' is 2024-01-02T12:00, so the bound is that instant.
            execute("CREATE TABLE latest_bounds (lo TIMESTAMP, selector SYMBOL) TIMESTAMP(lo) PARTITION BY DAY");
            execute("""
                    INSERT INTO latest_bounds VALUES
                        ('2024-01-01T00:00:00.000000Z', 'x'),
                        ('2024-01-02T12:00:00.000000Z', 'x')
                    """);
            engine.releaseAllWriters();

            String subquery = """
                    SELECT DISTINCT sym FROM d_events
                    WHERE ts >= (
                        SELECT lo FROM latest_bounds
                        WHERE selector = 'x'
                        LATEST ON lo PARTITION BY selector
                    )
                    """;

            // Plan: the scalar LATEST BY bound reduces to an interval-only intrinsic, so the
            // generator takes the posting-index DISTINCT fast path over an interval scan.
            assertQuery(subquery)
                    .noRandomAccess()
                    .noLeakCheck()
                    .withPlan("""
                            PostingIndex op: distinct on: sym
                                Interval forward scan on: d_events
                                  intervals: [("2024-01-02T12:00:00.000000Z","MAX")]
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |* 0 | Distinct Index Scan | d_events      |       1 |
                            |  1 | └─Subquery #1       |               |       1 |
                            |  2 |   └─Projection      |               |       1 |
                            |* 3 |     └─Latest By     |               |       1 |
                            |* 4 |       └─Table Scan  | latest_bounds |       1 |
                            ------------------------------------------------------
                            
                              0 - keys: [sym]
                                  intervals: ts >= (subquery #1)
                              2 - columns: [lo]
                              3 - keys: [selector]
                                  timestamp: lo
                                  filter: selector IN ('x')
                              4 - filter: selector = 'x'
                                  order: lo desc
                            """)
                    .returns("""
                            sym
                            B
                            D
                            """);

            // Rows must equal the equivalent constant-bound query, which itself takes the same
            // posting-index DISTINCT interval path, so the cursor order is apples-to-apples.
            assertSqlCursors(
                    "SELECT DISTINCT sym FROM d_events WHERE ts >= '2024-01-02T12:00:00.000000Z'",
                    subquery
            );
        });
    }

    @Test
    public void testPostingIndexDistinctWithScalarSubqueryBound() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE d_events2 (
                        ts TIMESTAMP,
                        sym SYMBOL INDEX TYPE POSTING
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO d_events2 VALUES
                        ('2024-01-01T00:00:00.000000Z', 'A'),
                        ('2024-01-01T12:00:00.000000Z', 'B'),
                        ('2024-01-02T00:00:00.000000Z', 'A'),
                        ('2024-01-02T06:00:00.000000Z', 'C'),
                        ('2024-01-03T00:00:00.000000Z', 'B'),
                        ('2024-01-03T12:00:00.000000Z', 'D')
                    """);
            execute("CREATE TABLE bounds2 (lo TIMESTAMP, sel INT)");
            execute("INSERT INTO bounds2 VALUES ('2024-01-02T12:00:00.000000Z', 100)");
            engine.releaseAllWriters();

            String subquery = """
                    SELECT DISTINCT sym FROM d_events2
                    WHERE ts >= (SELECT lo FROM bounds2 WHERE sel = 100)
                    """;

            assertQuery(subquery)
                    .noRandomAccess()
                    .noLeakCheck()
                    .withPlan("""
                            PostingIndex op: distinct on: sym
                                Interval forward scan on: d_events2
                                  intervals: [("2024-01-02T12:00:00.000000Z","MAX")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------------
                            | Id | Operation           | Table     | Workers |
                            --------------------------------------------------
                            |* 0 | Distinct Index Scan | d_events2 |       1 |
                            |  1 | └─Subquery #1       |           |       1 |
                            |  2 |   └─Projection      |           |       1 |
                            |* 3 |     └─Table Scan    | bounds2   |       1 |
                            --------------------------------------------------
                            
                              0 - keys: [sym]
                                  intervals: ts >= (subquery #1)
                              2 - columns: [lo]
                              3 - filter: sel = 100
                            """)
                    .returns("""
                            sym
                            B
                            D
                            """);

            assertSqlCursors(
                    "SELECT DISTINCT sym FROM d_events2 WHERE ts >= '2024-01-02T12:00:00.000000Z'",
                    subquery
            );
        });
    }
}
