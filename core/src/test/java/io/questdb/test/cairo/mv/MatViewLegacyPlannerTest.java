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


package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CountingSqlCompilerFactory;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Under {@code cairo.sql.legacy.planner.enabled}, the legacy planner reads the SQL of a materialized view wherever
 * the engine reads it outside a statement's own compile: RESUME's validation and the bare-name guard's parse.
 */
public class MatViewLegacyPlannerTest extends AbstractCairoTest {
    private static final CountingSqlCompilerFactory COMPILER_FACTORY = new CountingSqlCompilerFactory();
    // the new planner refuses the SQL, as it reads w.ts, a non-aggregate column of the WINDOW JOIN's right table
    private static final String WINDOW_JOIN_VIEW_SQL = """
            SELECT ts, sum(s) AS s FROM (
                SELECT *, sum(w.c) AS s FROM base t
                WINDOW JOIN y w ON (t.k = w.k) RANGE BETWEEN 1 hour PRECEDING AND 1 hour FOLLOWING INCLUDE PREVAILING
            ) SAMPLE BY 1h""";

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = COMPILER_FACTORY.engineFactory();
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testBareNameGuardParsesWithLegacyPlanner() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 1), ('2024-01-01T01:10:00.000000Z', 2)");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, sum(v) AS s FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            final int newPlannerCompiles = COMPILER_FACTORY.getNewPlannerCompiles();
            final int legacyReads = COMPILER_FACTORY.getLegacyMatViewSqlReads();
            execute("ALTER TABLE base ADD COLUMN count LONG");
            drainWalAndMatViewQueues();
            Assert.assertEquals(newPlannerCompiles, COMPILER_FACTORY.getNewPlannerCompiles());
            Assert.assertEquals(legacyReads + 1, COMPILER_FACTORY.getLegacyMatViewSqlReads());
            assertViewStatus("valid");
        });
    }

    @Test
    public void testCreateAcceptsSleepWithLegacyPlanner() throws Exception {
        // The new planner refuses sleep() in a materialized view as non-deterministic; the legacy planner keeps
        // master's answer, deterministic, see LegacyPlannerTest#testSharedFunctionsKeepTheStabilityLegacyReads().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 1), ('2024-01-01T01:10:00.000000Z', 2)");
            drainWalQueue();
            final String sql = "CREATE MATERIALIZED VIEW mv AS (SELECT b.ts, sum(b.v) AS s FROM base b CROSS JOIN sleep(0.0) z "
                    + "WHERE z.sleep IS NOT NULL SAMPLE BY 1h) PARTITION BY DAY";
            assertExceptionNoLeakCheck(sql, sql.indexOf("sleep"), "non-deterministic function cannot be used in materialized view: sleep");

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute(sql);
            drainWalAndMatViewQueues();
            assertViewStatus("valid");
            assertQuery("mv").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\ts
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-01T01:00:00.000000Z\t2
                    """);
        });
    }

    @Test
    public void testResumeValidatesWithLegacyPlanner() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k SYMBOL, c DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE y (ts TIMESTAMP, k SYMBOL, c DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO y VALUES
                    ('2024-01-01T00:30:00.000000Z', 'a', 10.0),
                    ('2024-01-01T05:00:00.000000Z', 'a', 20.0),
                    ('2024-01-01T05:10:00.000000Z', 'b', 40.0)
                    """);
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:10:00.000000Z', 'a', 1.0),
                    ('2024-01-01T05:30:00.000000Z', 'a', 3.0),
                    ('2024-01-01T05:40:00.000000Z', 'b', 4.0)
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv WITH BASE base AS (" + WINDOW_JOIN_VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "test invalidation");
            drainWalAndMatViewQueues();
            assertViewStatus("invalid");

            final int newPlannerCompiles = COMPILER_FACTORY.getNewPlannerCompiles();
            final int legacyReads = COMPILER_FACTORY.getLegacyMatViewSqlReads();
            execute("REFRESH MATERIALIZED VIEW mv RESUME");
            Assert.assertEquals(newPlannerCompiles, COMPILER_FACTORY.getNewPlannerCompiles());
            Assert.assertEquals(legacyReads + 1, COMPILER_FACTORY.getLegacyMatViewSqlReads());
            drainWalAndMatViewQueues();
            assertViewStatus("valid");
            assertQuery("mv")
                    .timestamp("ts")
                    .expectSize()
                    .noLeakCheck()
                    .returns("""
                            ts\ts
                            2024-01-01T00:00:00.000000Z\t10.0
                            2024-01-01T05:00:00.000000Z\t70.0
                            """);
        });
    }

    @Test
    public void testResumeValidatesWithNewPlannerByDefault() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 1), ('2024-01-01T01:10:00.000000Z', 2)");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, sum(v) AS s FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "test invalidation");
            drainWalAndMatViewQueues();
            assertViewStatus("invalid");

            final int newPlannerCompiles = COMPILER_FACTORY.getNewPlannerCompiles();
            final int legacyReads = COMPILER_FACTORY.getLegacyMatViewSqlReads();
            execute("REFRESH MATERIALIZED VIEW mv RESUME");
            Assert.assertTrue(COMPILER_FACTORY.getNewPlannerCompiles() > newPlannerCompiles);
            Assert.assertEquals(legacyReads, COMPILER_FACTORY.getLegacyMatViewSqlReads());
            drainWalAndMatViewQueues();
            assertViewStatus("valid");
        });
    }

    private void assertViewStatus(String expectedStatus) throws Exception {
        assertQuery("SELECT view_name, view_status FROM materialized_views()")
                .noRandomAccess()
                .noLeakCheck()
                .returns("view_name\tview_status\nmv\t" + expectedStatus + "\n");
    }
}
