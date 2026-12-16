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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashOuterJoinFilteredRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinKeyFilter;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies {@code ImpliedKeyFilterGate}'s sampling decision, threshold scaling, long-chain
 * re-arming, empty-slave fallback, and {@code toTop()} reset by attaching counting master-only
 * {@link JoinKeyFilter}s to implied-key outer join factories in both light and full-fat modes.
 */
public class ImpliedKeyFilterGateTest extends AbstractCairoTest {
    private static final int SAMPLE_SIZE = 1_024;

    @Test
    public void testDeactivatesOnUniformHighMatchAndRetainsOnSkewedHighDrop() throws Exception {
        assertMemoryLeak(() -> {
            // Uniform 1:1 keys (avgBucketSize = 1): 2,500 master rows, 0 drops.
            // Gate must deactivate after SAMPLE_SIZE probes and skip probing the remaining 1,476 rows.
            execute("CREATE TABLE a_unif (id INT, k INT, v INT)");
            execute("INSERT INTO a_unif SELECT x::INT, x::INT, 0 FROM long_sequence(2500)");
            execute("CREATE TABLE b_unif (k INT, v INT)");
            execute("INSERT INTO b_unif SELECT x::INT, 1 FROM long_sequence(2500)");

            // Skewed keys (2,500 rows across 25 buckets -> avgBucketSize = 100):
            // 90% drop rate (and even 10% drop rate, since 102 * 102 >= 2,048) must retain the gate.
            execute("CREATE TABLE a_skew (id INT, k INT, v INT)");
            execute("INSERT INTO a_skew SELECT x::INT, ((x % 25) + 1)::INT, 0 FROM long_sequence(2500)");
            execute("CREATE TABLE b_skew (k INT, v INT)");
            execute("INSERT INTO b_skew SELECT ((x % 25) + 1)::INT, 1 FROM long_sequence(2500)");

            final String unifSql = "SELECT a.id, a.k, b.v FROM a_unif a LEFT JOIN b_unif b ON a.v < b.v WHERE a.k = b.k";
            final String skewSql = "SELECT a.id, a.k, b.v FROM a_skew a LEFT JOIN b_skew b ON a.v < b.v WHERE a.k = b.k";

            for (boolean isFullFat : new boolean[]{false, true}) {
                // Uniform high-match stream: gate deactivates after exactly SAMPLE_SIZE checks;
                // toTop() resets the gate so a second pass also performs exactly SAMPLE_SIZE checks.
                try (RecordCursorFactory factory = compileJoin(unifSql, isFullFat)) {
                    final AtomicInteger calls = new AtomicInteger();
                    attachMasterOnlyFilter(factory, record -> {
                        calls.incrementAndGet();
                        return true;
                    });
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(2_500L, drainCount(cursor));
                        Assert.assertEquals("uniform high-match stream must deactivate gate after one sample",
                                SAMPLE_SIZE, calls.get());

                        calls.set(0);
                        cursor.toTop();
                        Assert.assertEquals(2_500L, drainCount(cursor));
                        Assert.assertEquals("toTop() must reset gate to active for the next pass",
                                SAMPLE_SIZE, calls.get());
                    }
                }

                // Skewed 90%-drop stream: gate stays active for all 2,500 master rows.
                try (RecordCursorFactory factory = compileJoin(skewSql, isFullFat)) {
                    final int idCol = findJoinFactory(factory).getMetadata().getColumnIndex("id");
                    final AtomicInteger calls = new AtomicInteger();
                    attachMasterOnlyFilter(factory, record -> {
                        calls.incrementAndGet();
                        return record.getInt(idCol) % 10 == 0;
                    });
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(25_000L, drainCount(cursor));
                        Assert.assertEquals("skewed 90%-drop stream must retain gate across all rows",
                                2_500, calls.get());
                    }
                }

                // Skewed 10%-drop stream with avgBucketSize = 100 (102 * 102 = 10,404 >= 2,048):
                // gate still stays active because large buckets amortize the pre-probe lookups.
                try (RecordCursorFactory factory = compileJoin(skewSql, isFullFat)) {
                    final int idCol = findJoinFactory(factory).getMetadata().getColumnIndex("id");
                    final AtomicInteger calls = new AtomicInteger();
                    attachMasterOnlyFilter(factory, record -> {
                        calls.incrementAndGet();
                        return record.getInt(idCol) % 10 != 0;
                    });
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(225_000L, drainCount(cursor));
                        Assert.assertEquals("skewed 10%-drop stream with avgBucketSize=100 must retain gate",
                                2_500, calls.get());
                    }
                }
            }
        });
    }

    @Test
    public void testEmptySlaveFallsBackToUnitBucketSize() throws Exception {
        assertMemoryLeak(() -> {
            // Empty slave (bucketCount == 0): setBucketStats(0, 0) must fall back to avgBucketSize = 1L.
            execute("CREATE TABLE a_es (id INT, k INT, v INT)");
            execute("INSERT INTO a_es SELECT x::INT, x::INT, 0 FROM long_sequence(1500)");
            execute("CREATE TABLE b_es (k INT, v INT)");

            final String sql = "SELECT a.id, a.k, b.v FROM a_es a LEFT JOIN b_es b ON a.v < b.v WHERE a.k = b.k";
            for (boolean isFullFat : new boolean[]{false, true}) {
                // 0 drops -> deactivates at SAMPLE_SIZE.
                try (RecordCursorFactory factory = compileJoin(sql, isFullFat)) {
                    final AtomicInteger calls = new AtomicInteger();
                    attachMasterOnlyFilter(factory, record -> {
                        calls.incrementAndGet();
                        return true;
                    });
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(0L, drainCount(cursor));
                        Assert.assertEquals(SAMPLE_SIZE, calls.get());
                    }
                }

                // 100% drops -> 1,024 * (2 + 1) = 3,072 >= 2,048 -> retains for all 1,500 rows.
                try (RecordCursorFactory factory = compileJoin(sql, isFullFat)) {
                    final AtomicInteger calls = new AtomicInteger();
                    attachMasterOnlyFilter(factory, record -> {
                        calls.incrementAndGet();
                        return false;
                    });
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(0L, drainCount(cursor));
                        Assert.assertEquals(1_500, calls.get());
                    }
                }
            }
        });
    }

    @Test
    public void testLongChainRecheckMatchStaysInactiveAndDropRearms() throws Exception {
        assertMemoryLeak(() -> {
            // 1,024 single-row buckets (k=1..1024) + 1 long bucket (k=9000, 35 rows -> avgBucketSize = 1).
            // In bucket 9000, 17 rows before and 17 rows after the single matching row (v = 1) fail
            // a.v < b.v (v = -1), so the matching row sits at step 18 (> CHAIN_STEP_RECHECK = 16) in both
            // LIFO (light LongChain) and FIFO (full-fat RecordChain) traversal orders.
            execute("CREATE TABLE b_lc (k INT, v INT)");
            execute("INSERT INTO b_lc SELECT x::INT, 1 FROM long_sequence(1024)");
            execute("INSERT INTO b_lc SELECT 9000, -1 FROM long_sequence(17)");
            execute("INSERT INTO b_lc VALUES (9000, 1)");
            execute("INSERT INTO b_lc SELECT 9000, -1 FROM long_sequence(17)");

            execute("CREATE TABLE a_lc (id INT, k INT, v INT)");
            // Rows 1..1024: match all -> gate deactivates at 1,024.
            execute("INSERT INTO a_lc SELECT x::INT, x::INT, 0 FROM long_sequence(1024)");
            // Row 1025: long bucket k=9000, filter MATCHES -> isRowDroppedOnLongChain() returns false, gate stays off.
            execute("INSERT INTO a_lc VALUES (1025, 9000, 0)");
            // Row 1026: short bucket k=1 -> must NOT be probed because gate stayed off after row 1025.
            execute("INSERT INTO a_lc VALUES (1026, 1, 0)");
            // Row 1027: long bucket k=9000, filter DROPS -> isRowDroppedOnLongChain() returns true, aborts chain & re-arms gate!
            execute("INSERT INTO a_lc VALUES (1027, 9000, 0)");
            // Rows 1028..1050 (23 rows): short bucket k=1 -> all 23 MUST be probed because row 1027 re-armed the gate!
            execute("INSERT INTO a_lc SELECT (1027 + x)::INT, 1, 0 FROM long_sequence(23)");

            final String sql = "SELECT a.id, a.k, b.v FROM a_lc a LEFT JOIN b_lc b ON a.v < b.v WHERE a.k = b.k";
            // Expected probes: 1024 (sample) + 1 (row 1025 long chain) + 0 (row 1026) + 1 (row 1027) + 23 (rows 1028..1050) = 1049.
            final int expectedCalls = SAMPLE_SIZE + 1 + 1 + 23;
            // Expected rows: 1024 + 1 (row 1025) + 1 (row 1026) + 0 (row 1027 dropped at step 16) + 23 (rows 1028..1050) = 1049.
            final long expectedRows = 1_024L + 1L + 1L + 23L;

            for (boolean isFullFat : new boolean[]{false, true}) {
                try (RecordCursorFactory factory = compileJoin(sql, isFullFat)) {
                    final int idCol = findJoinFactory(factory).getMetadata().getColumnIndex("id");
                    final AtomicInteger calls = new AtomicInteger();
                    attachMasterOnlyFilter(factory, record -> {
                        calls.incrementAndGet();
                        return record.getInt(idCol) != 1_027;
                    });
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(expectedRows, drainCount(cursor));
                        Assert.assertEquals(expectedCalls, calls.get());

                        calls.set(0);
                        cursor.toTop();
                        Assert.assertEquals(expectedRows, drainCount(cursor));
                        Assert.assertEquals(expectedCalls, calls.get());
                    }
                }
            }
        });
    }

    @Test
    public void testSamplingThresholdBoundariesAndMultiFilterScaling() throws Exception {
        assertMemoryLeak(() -> {
            // 1) avgBucketSize = 1, filters.size() = 1:
            //    drops * (2 + 1) >= 2 * 1,024 * 1  <=>  drops * 3 >= 2,048  <=>  drops >= 683.
            execute("CREATE TABLE a_t1 (id INT, k INT, v INT)");
            execute("INSERT INTO a_t1 SELECT x::INT, x::INT, 0 FROM long_sequence(2500)");
            execute("CREATE TABLE b_t1 (k INT, v INT)");
            execute("INSERT INTO b_t1 SELECT x::INT, 1 FROM long_sequence(2500)");

            // 2) avgBucketSize = 8 (2,000 rows / 250 buckets), filters.size() = 1 and 2:
            //    1 filter:  drops * (2 + 8) >= 2,048  <=>  drops >= 205 (204 deactivates, 205 retains).
            //    2 filters: drops * (2 + 8) >= 4,096  <=>  drops >= 410 (409 deactivates, 410 retains).
            execute("CREATE TABLE a_t8 (id INT, k INT, v INT)");
            execute("INSERT INTO a_t8 SELECT x::INT, ((x % 250) + 1)::INT, 0 FROM long_sequence(2500)");
            execute("CREATE TABLE b_t8 (k INT, v INT)");
            execute("INSERT INTO b_t8 SELECT ((x % 250) + 1)::INT, 1 FROM long_sequence(2000)");

            final String sql1 = "SELECT a.id, a.k, b.v FROM a_t1 a LEFT JOIN b_t1 b ON a.v < b.v WHERE a.k = b.k";
            final String sql8 = "SELECT a.id, a.k, b.v FROM a_t8 a LEFT JOIN b_t8 b ON a.v < b.v WHERE a.k = b.k";

            for (boolean isFullFat : new boolean[]{false, true}) {
                // avgBucketSize = 1, 1 filter: 682 drops deactivates, 683 retains.
                assertSingleFilterThreshold(sql1, isFullFat, 682, SAMPLE_SIZE);
                assertSingleFilterThreshold(sql1, isFullFat, 683, 2_500);

                // avgBucketSize = 8, 1 filter: 204 drops deactivates, 205 retains.
                assertSingleFilterThreshold(sql8, isFullFat, 204, SAMPLE_SIZE);
                assertSingleFilterThreshold(sql8, isFullFat, 205, 2_500);

                // avgBucketSize = 8, 2 filters: 409 combined drops deactivates (with short-circuit on filter 1),
                // 410 combined drops retains across all 2,500 rows.
                assertTwoFilterThreshold(sql8, isFullFat, 200, 409, SAMPLE_SIZE, SAMPLE_SIZE - 200);
                assertTwoFilterThreshold(sql8, isFullFat, 200, 410, 2_500, 2_500 - 2 * 200 - 200);
            }
        });
    }

    private static void attachMasterOnlyFilter(RecordCursorFactory root, JoinKeyFilter filter) {
        final RecordCursorFactory join = findJoinFactory(root);
        if (join instanceof HashOuterJoinFilteredLightRecordCursorFactory light) {
            light.addJoinKeyFilter(filter, true);
        } else if (join instanceof HashOuterJoinFilteredRecordCursorFactory fullFat) {
            fullFat.addJoinKeyFilter(filter, true);
        } else {
            Assert.fail("unexpected join factory: " + join.getClass().getName());
        }
    }

    private static long drainCount(RecordCursor cursor) {
        long count = 0;
        while (cursor.hasNext()) {
            count++;
        }
        return count;
    }

    private static RecordCursorFactory findJoinFactory(RecordCursorFactory root) {
        final RecordCursorFactory[] found = new RecordCursorFactory[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof HashOuterJoinFilteredLightRecordCursorFactory
                        || p instanceof HashOuterJoinFilteredRecordCursorFactory) {
                    Assert.assertNull("expected a single implied-key outer join factory", found[0]);
                    found[0] = (RecordCursorFactory) p;
                }
                return super.child(p);
            }
        };
        sink.of(root, sqlExecutionContext);
        Assert.assertNotNull("implied-key outer join factory not found in plan", found[0]);
        return found[0];
    }

    private void assertSingleFilterThreshold(String sql, boolean isFullFat, int dropsPerSample, int expectedCalls) throws SqlException {
        try (RecordCursorFactory factory = compileJoin(sql, isFullFat)) {
            final int idCol = findJoinFactory(factory).getMetadata().getColumnIndex("id");
            final AtomicInteger calls = new AtomicInteger();
            attachMasterOnlyFilter(factory, record -> {
                calls.incrementAndGet();
                return ((record.getInt(idCol) - 1) % SAMPLE_SIZE) >= dropsPerSample;
            });
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                drainCount(cursor);
                Assert.assertEquals(
                        "fullFat=" + isFullFat + ", dropsPerSample=" + dropsPerSample,
                        expectedCalls,
                        calls.get()
                );
            }
        }
    }

    private void assertTwoFilterThreshold(
            String sql,
            boolean isFullFat,
            int filter1DropsPerSample,
            int totalDropsPerSample,
            int expectedFilter1Calls,
            int expectedFilter2Calls
    ) throws SqlException {
        try (RecordCursorFactory factory = compileJoin(sql, isFullFat)) {
            final int idCol = findJoinFactory(factory).getMetadata().getColumnIndex("id");
            final AtomicInteger calls1 = new AtomicInteger();
            final AtomicInteger calls2 = new AtomicInteger();
            attachMasterOnlyFilter(factory, record -> {
                calls1.incrementAndGet();
                return ((record.getInt(idCol) - 1) % SAMPLE_SIZE) >= filter1DropsPerSample;
            });
            attachMasterOnlyFilter(factory, record -> {
                calls2.incrementAndGet();
                return ((record.getInt(idCol) - 1) % SAMPLE_SIZE) >= totalDropsPerSample;
            });
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                drainCount(cursor);
                Assert.assertEquals(
                        "filter1 calls fullFat=" + isFullFat + ", totalDrops=" + totalDropsPerSample,
                        expectedFilter1Calls,
                        calls1.get()
                );
                Assert.assertEquals(
                        "filter2 calls fullFat=" + isFullFat + ", totalDrops=" + totalDropsPerSample,
                        expectedFilter2Calls,
                        calls2.get()
                );
            }
        }
    }

    private RecordCursorFactory compileJoin(String sql, boolean isFullFat) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(isFullFat);
            return select(compiler, sql, sqlExecutionContext);
        }
    }
}
