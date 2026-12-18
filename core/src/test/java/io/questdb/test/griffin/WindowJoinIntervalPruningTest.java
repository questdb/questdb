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
import io.questdb.test.AbstractCairoTest;
import org.junit.Before;
import org.junit.Test;

public class WindowJoinIntervalPruningTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 2);
    }

    @Test
    public void testDynamicOffsetsDoNotNarrowSlaveScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, lo_bound INT, hi_bound INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', 120, 60, '2024-01-01T12:00:00.000000Z')");
            execute("""
                    INSERT INTO slave VALUES
                        ('a', 2.0, '2024-01-01T10:30:00.000000Z'),
                        ('a', 3.0, '2024-01-01T12:30:00.000000Z')
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String query = "SELECT m.ts, m.sym, sum(s.val) AS agg " +
                            "FROM master m WINDOW JOIN slave s" + (isKeyed ? " ON (m.sym = s.sym)" : "") +
                            " RANGE BETWEEN m.lo_bound MINUTES PRECEDING AND m.hi_bound MINUTES FOLLOWING " +
                            "EXCLUDE PREVAILING " +
                            "WHERE m.ts = '2024-01-01T12:00:00.000000Z'::TIMESTAMP " +
                            "ORDER BY m.ts";
                    assertQuery(query)
                            .withPlanContaining(isParallel ? "Async Window Join" : "Window Join")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    ts\tsym\tagg
                                    2024-01-01T12:00:00.000000Z\ta\t5.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testDisjointMasterIntervalsRemainAUnion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO master VALUES
                        ('a', '2024-01-01T12:00:00.000000Z'),
                        ('a', '2024-01-01T13:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO slave VALUES
                        ('a', 10.0, '2024-01-01T10:30:00.000000Z'),
                        ('a', 20.0, '2024-01-01T11:00:00.000000Z'),
                        ('a', 30.0, '2024-01-01T11:40:00.000000Z'),
                        ('a', 40.0, '2024-01-01T12:40:00.000000Z')
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String query = "SELECT m.ts, m.sym, sum(s.val) AS agg " +
                            "FROM master m WINDOW JOIN slave s" + (isKeyed ? " ON (m.sym = s.sym)" : "") +
                            " RANGE BETWEEN 120 MINUTES PRECEDING AND 30 MINUTES PRECEDING " +
                            "EXCLUDE PREVAILING " +
                            "WHERE m.ts != '2020-01-01T00:00:00.000000Z'::TIMESTAMP " +
                            "ORDER BY m.ts";
                    final String plan = isParallel
                            ? (isKeyed ? "Async Window Fast Join" : "Async Window Join")
                            : (isKeyed ? "Window Fast Join" : "Window Join");
                    assertQuery(query)
                            .withPlanContaining(plan)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    ts\tsym\tagg
                                    2024-01-01T12:00:00.000000Z\ta\t30.0
                                    2024-01-01T13:00:00.000000Z\ta\t50.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testMicroMasterUnitlessRangeDoesNotPruneNanoSlaveMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', '2024-01-01T00:00:00.000000Z')");
            execute("""
                    INSERT INTO slave VALUES
                        ('a', 2.0, '2023-12-31T23:59:59.999999500Z'),
                        ('a', 3.0, '2024-01-01T00:00:00.000000500Z')
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String query = "SELECT m.ts, m.sym, sum(s.val) AS agg " +
                            "FROM master m WINDOW JOIN slave s" + (isKeyed ? " ON (m.sym = s.sym)" : "") +
                            " RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING " +
                            "EXCLUDE PREVAILING " +
                            "WHERE m.ts = '2024-01-01T00:00:00.000000Z'::TIMESTAMP " +
                            "ORDER BY m.ts";
                    final String plan = isParallel
                            ? (isKeyed ? "Async Window Fast Join" : "Async Window Join")
                            : (isKeyed ? "Window Fast Join" : "Window Join");
                    assertQuery(query)
                            .withPlanContaining(plan)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    ts\tsym\tagg
                                    2024-01-01T00:00:00.000000Z\ta\t5.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testNanoLowerOffsetOverflowDoesNotPruneMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', '2020-01-01T00:00:05.000000000Z')");
            execute("INSERT INTO slave VALUES ('a', 3.0, '2020-01-01T00:00:02.000000000Z')");

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String query = "SELECT m.ts, m.sym, sum(s.val) AS agg " +
                            "FROM master m WINDOW JOIN slave s" + (isKeyed ? " ON (m.sym = s.sym)" : "") +
                            " RANGE BETWEEN 10 SECONDS PRECEDING AND 0 SECONDS FOLLOWING " +
                            "EXCLUDE PREVAILING " +
                            "WHERE m.ts >= '1677-09-21T00:12:44.000000000Z'::TIMESTAMP_NS " +
                            "ORDER BY m.ts";
                    final String plan = isParallel
                            ? (isKeyed ? "Async Window Fast Join" : "Async Window Join")
                            : (isKeyed ? "Window Fast Join" : "Window Join");
                    assertQuery(query)
                            .withPlanContaining(plan)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    ts\tsym\tagg
                                    2020-01-01T00:00:05.000000000Z\ta\t3.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testNanoMasterSubMicroRangeDoesNotPruneMicroSlaveMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO master VALUES
                        ('a', '2024-01-01T00:00:00.000000001Z'),
                        ('a', '2024-01-01T00:00:00.000000999Z')
                    """);
            execute("""
                    INSERT INTO slave VALUES
                        ('a', 2.0, '2024-01-01T00:00:00.000000Z'),
                        ('a', 3.0, '2024-01-01T00:00:00.000001Z')
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String query = "SELECT m.ts, m.sym, sum(s.val) AS agg " +
                            "FROM master m WINDOW JOIN slave s" + (isKeyed ? " ON (m.sym = s.sym)" : "") +
                            " RANGE BETWEEN 1 NANOSECOND PRECEDING AND 1 NANOSECOND FOLLOWING " +
                            "EXCLUDE PREVAILING " +
                            "WHERE m.ts IN ('2024-01-01T00:00:00.000000001Z'::TIMESTAMP_NS, " +
                            "'2024-01-01T00:00:00.000000999Z'::TIMESTAMP_NS) " +
                            "ORDER BY m.ts";
                    final String plan = isParallel
                            ? (isKeyed ? "Async Window Fast Join" : "Async Window Join")
                            : (isKeyed ? "Window Fast Join" : "Window Join");
                    assertQuery(query)
                            .withPlanContaining(plan)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    ts\tsym\tagg
                                    2024-01-01T00:00:00.000000001Z\ta\t2.0
                                    2024-01-01T00:00:00.000000999Z\ta\t3.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testNanoUpperOffsetOverflowDoesNotPruneMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', '2020-01-01T00:00:05.000000000Z')");
            execute("INSERT INTO slave VALUES ('a', 3.0, '2020-01-01T00:00:08.000000000Z')");

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String query = "SELECT m.ts, m.sym, sum(s.val) AS agg " +
                            "FROM master m WINDOW JOIN slave s" + (isKeyed ? " ON (m.sym = s.sym)" : "") +
                            " RANGE BETWEEN 0 SECONDS PRECEDING AND 10 SECONDS FOLLOWING " +
                            "EXCLUDE PREVAILING " +
                            "WHERE m.ts <= '2262-04-11T23:47:12.000000000Z'::TIMESTAMP_NS " +
                            "ORDER BY m.ts";
                    final String plan = isParallel
                            ? (isKeyed ? "Async Window Fast Join" : "Async Window Join")
                            : (isKeyed ? "Window Fast Join" : "Window Join");
                    assertQuery(query)
                            .withPlanContaining(plan)
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .returns("""
                                    ts\tsym\tagg
                                    2020-01-01T00:00:05.000000000Z\ta\t3.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testMasterSubqueryFilterDoesNotMisPruneSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, sym_idx SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE other (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', 'a', 1, '2026-01-10T12:00:00.000000Z')");
            execute("INSERT INTO other VALUES ('a', 1, '2026-01-20T12:00:00.000000Z')");
            execute("""
                    INSERT INTO slave VALUES
                        ('a', 100.0, '2026-01-10T12:00:00.000000Z'),
                        ('a', 200.0, '2026-01-20T12:00:00.000000Z')
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);

                // Non-indexed IN subquery with timestamp filter
                assertQuery("""
                        SELECT m.sym, m.ts, sum(s.val) AS total
                        FROM master m
                        WINDOW JOIN slave s ON m.sym = s.sym
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.sym IN (SELECT sym FROM other WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Frame forward scan on: slave")
                        .returns("""
                                sym\tts\ttotal
                                a\t2026-01-10T12:00:00.000000Z\t100.0
                                """);

                // Indexed IN subquery with timestamp filter (generateKeySubQuery)
                assertQuery("""
                        SELECT m.sym, m.ts, sum(s.val) AS total
                        FROM master m
                        WINDOW JOIN slave s ON m.sym = s.sym
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.sym_idx IN (SELECT sym FROM other WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Frame forward scan on: slave")
                        .returns("""
                                sym\tts\ttotal
                                a\t2026-01-10T12:00:00.000000Z\t100.0
                                """);

                // Scalar subquery with timestamp filter
                assertQuery("""
                        SELECT m.sym, m.ts, sum(s.val) AS total
                        FROM master m
                        WINDOW JOIN slave s ON m.sym = s.sym
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.v = (SELECT max(v) FROM other WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Frame forward scan on: slave")
                        .returns("""
                                sym\tts\ttotal
                                a\t2026-01-10T12:00:00.000000Z\t100.0
                                """);

                // Master has its own interval AND a subquery with a stricter interval: slave keeps master's interval
                assertQuery("""
                        SELECT m.sym, m.ts, sum(s.val) AS total
                        FROM master m
                        WINDOW JOIN slave s ON m.sym = s.sym
                        RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                        WHERE m.ts >= '2026-01-09' AND m.sym_idx IN (SELECT sym FROM other WHERE ts >= '2026-01-18')
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Interval forward scan on: slave")
                        .returns("""
                                sym\tts\ttotal
                                a\t2026-01-10T12:00:00.000000Z\t100.0
                                """);
            }
        });
    }

    @Test
    public void testMasterTimestampReplacementOrTransformDoesNotMisPruneSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (sym SYMBOL, v INT, event_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE master2 (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', 1, '2026-01-10T12:00:00.000000Z', '2026-01-20T12:00:00.000000Z')");
            execute("INSERT INTO master2 VALUES ('a', 1, '2026-01-10T12:00:00.000000Z')");
            execute("""
                    INSERT INTO slave VALUES
                        ('a', 100.0, '2026-01-10T12:00:00.000000Z'),
                        ('a', 200.0, '2026-01-12T12:00:00.000000Z'),
                        ('a', 300.0, '2026-01-20T00:00:00.000000Z'),
                        ('a', 400.0, '2026-01-20T12:00:00.000000Z')
                    """);

            for (boolean isParallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelWindowJoinEnabled(isParallel);
                for (boolean isKeyed : new boolean[]{false, true}) {
                    final String onClause = isKeyed ? " ON m.sym = s.sym" : "";

                    // 1. Master re-ordered by another timestamp column
                    assertQuery("SELECT m.sym, m.event_ts, sum(s.val) AS total "
                            + "FROM (SELECT ts, event_ts, sym FROM master WHERE ts >= '2026-01-18' ORDER BY event_ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tevent_ts\ttotal
                                    a\t2026-01-10T12:00:00.000000Z\t100.0
                                    """);

                    // 2. Explicit TIMESTAMP(event_ts) designation
                    assertQuery("SELECT m.sym, m.event_ts, sum(s.val) AS total "
                            + "FROM ((SELECT ts, event_ts, sym FROM master WHERE ts >= '2026-01-18') TIMESTAMP(event_ts)) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tevent_ts\ttotal
                                    a\t2026-01-10T12:00:00.000000Z\t100.0
                                    """);

                    // 3. Alias-swapped TIMESTAMP(ts) where ts refers to event_ts
                    assertQuery("SELECT m.sym, m.ts, sum(s.val) AS total "
                            + "FROM ((SELECT event_ts AS ts, ts AS orig_ts, sym FROM master WHERE ts >= '2026-01-18') TIMESTAMP(ts)) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tts\ttotal
                                    a\t2026-01-10T12:00:00.000000Z\t100.0
                                    """);

                    // 4. Shifted virtual timestamp (with and without ORDER BY)
                    assertQuery("SELECT m.sym, m.ts_shifted, sum(s.val) AS total "
                            + "FROM (SELECT dateadd('d', -8, ts) AS ts_shifted, sym FROM master WHERE ts >= '2026-01-18') m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts_shifted")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tts_shifted\ttotal
                                    a\t2026-01-12T12:00:00.000000Z\t200.0
                                    """);

                    assertQuery("SELECT m.sym, m.ts_shifted, sum(s.val) AS total "
                            + "FROM (SELECT dateadd('d', -8, ts) AS ts_shifted, sym FROM master WHERE ts >= '2026-01-18' ORDER BY ts_shifted) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts_shifted")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tts_shifted\ttotal
                                    a\t2026-01-12T12:00:00.000000Z\t200.0
                                    """);

                    // 5. UNION ALL master: first branch filtered by ts >= '2026-01-18', second branch unfiltered
                    assertQuery("SELECT m.sym, m.ts, sum(s.val) AS total "
                            + "FROM ((SELECT sym, ts FROM master WHERE ts >= '2026-01-18' "
                            + "UNION ALL SELECT sym, ts FROM master2) ORDER BY ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tts\ttotal
                                    a\t2026-01-10T12:00:00.000000Z\t100.0
                                    a\t2026-01-20T12:00:00.000000Z\t400.0
                                    """);

                    // 6. SAMPLE BY 1d master: floor shifts 2026-01-20T12:00:00Z back to 2026-01-20T00:00:00Z
                    assertQuery("SELECT m.sym, m.ts, sum(s.val) AS total "
                            + "FROM (SELECT sym, ts, count() AS c FROM master WHERE ts >= '2026-01-20T11:30:00.000000Z' SAMPLE BY 1d) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tts\ttotal
                                    a\t2026-01-20T00:00:00.000000Z\t300.0
                                    """);

                    // 7. Nested join in master where inner operand 0 has a stricter filter than outer master timestamp
                    assertQuery("SELECT m.sym, m.ts, sum(s.val) AS total "
                            + "FROM (SELECT m2.sym, m2.ts FROM master m1 JOIN master2 m2 ON m1.sym = m2.sym "
                            + "WHERE m1.ts >= '2026-01-18' ORDER BY m2.ts) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Frame forward scan on: slave")
                            .returns("""
                                    sym\tts\ttotal
                                    a\t2026-01-10T12:00:00.000000Z\t100.0
                                    """);

                    // 8. Positive control: ORDER BY ts, TIMESTAMP(ts), and unmodified virtual projection preserve static pruning
                    assertQuery("SELECT m.sym, m.ts, sum(s.val) AS total "
                            + "FROM ((SELECT ts, sym, v + 1 AS v2 FROM master WHERE ts >= '2026-01-18' ORDER BY ts) TIMESTAMP(ts)) m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("ts")
                            .withPlanContaining("Interval forward scan on: slave")
                            .returns("""
                                    sym\tts\ttotal
                                    a\t2026-01-20T12:00:00.000000Z\t400.0
                                    """);

                    // 9. Positive control: outer query omits m.ts so virtual projection prunes and implicitly restores
                    //    unmodified base ts, preserving static Interval forward scan on slave.
                    assertQuery("SELECT m.sym, m.v2, sum(s.val) AS total "
                            + "FROM (SELECT ts, sym, v + 1 AS v2 FROM master WHERE ts >= '2026-01-18') m "
                            + "WINDOW JOIN slave s" + onClause + " "
                            + "RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING")
                            .noLeakCheck()
                            .noRandomAccess()
                            .withPlanContaining("Interval forward scan on: slave")
                            .returns("""
                                    sym\tv2\ttotal
                                    a\t2\t400.0
                                    """);
                }
            }

            // 10. Failed join compilation must still pop interval state so a subsequent WINDOW JOIN is unaffected
            assertException(
                    """
                    SELECT m.sym, sum(s.val) AS total
                    FROM master m
                    WINDOW JOIN slave s ON m.sym = s.sym
                    RANGE BETWEEN 1 HOUR PRECEDING AND 2 HOURS PRECEDING EXCLUDE PREVAILING
                    WHERE m.ts >= '2026-01-18'
                    """,
                    120,
                    "WINDOW join hi value cannot be less than lo value"
            );
            assertQuery("""
                    SELECT m.sym, m.ts, sum(s.val) AS total
                    FROM master2 m
                    WINDOW JOIN slave s ON m.sym = s.sym
                    RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING EXCLUDE PREVAILING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Frame forward scan on: slave")
                    .returns("""
                            sym\tts\ttotal
                            a\t2026-01-10T12:00:00.000000Z\t100.0
                            """);
        });
    }
}
