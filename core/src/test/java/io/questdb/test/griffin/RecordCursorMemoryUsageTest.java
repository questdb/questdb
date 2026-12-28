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

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.groupby.SampleByFillNoneRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class RecordCursorMemoryUsageTest extends AbstractCairoTest {

    // HashJoinRecordCursorFactory

    @Test
    public void testAsOfJoinRecordCursorReleasesMemoryOnClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select" +
                    " rnd_symbol(20,4,4,20000) sym1," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(1000)) timestamp(ts)");
            final String sql = "select * from tab t1 asof join tab t2;";
            long expectedRows = -1;
            if (!isBatchEngine()) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.setFullFatJoins(true);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        long freeDuring;
                        long memDuring;

                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            freeDuring = Unsafe.getFreeCount();
                            memDuring = getMemUsedByFactories();
                            expectedRows = drainAndCount(cursor);
                        }

                        long memAfter = getMemUsedByFactories();
                        long freeAfter = Unsafe.getFreeCount();

                        Assert.assertTrue(memAfter < memDuring);
                        Assert.assertTrue(freeAfter > freeDuring);
                    }
                }
            }
            assertBatchCursorReleasesMemoryOnClose(sql, expectedRows);
        });
    }

    @Test
    public void testSampleByFillNoneRecordCursorReleasesMemoryOnCloseCalendar() throws Exception {
        testSampleByCursorReleasesMemoryOnClose("", SelectedRecordCursorFactory.class, "CALENDAR");
    }

    @Test
    public void testSampleByFillNoneRecordCursorReleasesMemoryOnCloseFirstObservation() throws Exception {
        testSampleByCursorReleasesMemoryOnClose("", SampleByFillNoneRecordCursorFactory.class, "FIRST OBSERVATION");

    }

    @Test
    public void testSampleByFillNullRecordCursorReleasesMemoryOnCloseCalendar() throws Exception { //prev / value
        testSampleByCursorReleasesMemoryOnClose("FILL(null)", SampleByFillRecordCursorFactory.class, "CALENDAR");
    }

    @Test
    public void testSampleByFillNullRecordCursorReleasesMemoryOnCloseFirstObservation() throws Exception { //prev / value
        testSampleByCursorReleasesMemoryOnClose("FILL(null)", SampleByFillRecordCursorFactory.class, "FIRST OBSERVATION");
    }

    @Test
    public void testSampleByFillPrevRecordCursorReleasesMemoryOnCloseCalendar() throws Exception {
        testSampleByCursorReleasesMemoryOnClose("FILL(prev)", SampleByFillRecordCursorFactory.class, "CALENDAR");
    }

    @Test
    public void testSampleByFillPrevRecordCursorReleasesMemoryOnFirstObservation() throws Exception {
        testSampleByCursorReleasesMemoryOnClose("FILL(prev)", SampleByFillRecordCursorFactory.class, "FIRST OBSERVATION");
    }

    @Test
    public void testSampleByFillValueRecordCursorReleasesMemoryOnCloseCalendar() throws Exception { //prev / value
        testSampleByCursorReleasesMemoryOnClose("FILL(10)", SampleByFillRecordCursorFactory.class, "CALENDAR");
    }

    @Test
    public void testSampleByFillValueRecordCursorReleasesMemoryOnCloseFirstObservtion() throws Exception { //prev / value
        testSampleByCursorReleasesMemoryOnClose("FILL(10)", SampleByFillRecordCursorFactory.class, "FIRST OBSERVATION");
    }

    private static long drainAndCount(RecordCursor cursor) {
        long rows = 0;
        while (cursor.hasNext()) {
            rows++;
        }
        return rows;
    }

    private void assertBatchCursorReleasesMemoryOnClose(String sql, long expectedRows) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            long batchExpectedRows = expectedRows;
            try (RecordCursorFactory factory = select(sql)) {
                final long memAfterCompile = getMemUsedByFactories();
                long memAfterSteadyCursor = -1;
                for (int i = 0; i < 3; i++) {
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    final MemoryTracker tracker;
                    final long rows;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        rows = drainAndCount(cursor);
                    }
                    if (batchExpectedRows < 0) {
                        batchExpectedRows = rows;
                    }
                    Assert.assertEquals("BATCH row count mismatch at iteration " + i, batchExpectedRows, rows);
                    Assert.assertTrue("expected non-empty result for " + sql, rows > 0);
                    Assert.assertNull("BATCH cursor left tracker bound at iteration " + i, sqlExecutionContext.getMemoryTracker());
                    Assert.assertEquals("BATCH cursor left tracked bytes charged at iteration " + i, 0, tracker.getUsed());
                    // BATCH retains at most small idle ExecutionMemory buffers on the factory for warm reuse
                    // (capped at 15 KiB plus allocator headers) and releases everything else on cursor close.
                    final long memAfterCursor = getMemUsedByFactories();
                    final long retained = memAfterCursor - memAfterCompile;
                    Assert.assertTrue("BATCH retained excessive factory memory after cursor close: " + retained, retained <= 64 * 1024L);
                    if (i == 1) {
                        memAfterSteadyCursor = memAfterCursor;
                    } else if (i > 1) {
                        Assert.assertEquals("BATCH repeated cursor runs grew factory-tagged memory", memAfterSteadyCursor, memAfterCursor);
                    }
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void testSampleByCursorReleasesMemoryOnClose(String fill, Class<?> expectedFactoryClass, String alignment) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (select" +
                    " rnd_symbol(20,4,4,20000) sym1," +
                    " rnd_double(2) d," +
                    " timestamp_sequence(0, 1000000000) ts" +
                    " from long_sequence(10000)) timestamp(ts)");

            final String sql = "select sym1, sum(d) from tab SAMPLE BY 1d " + fill + " ALIGN TO " + alignment;
            long expectedRows = -1;
            if (!isBatchEngine()) {
                try (RecordCursorFactory factory = select(sql)) {
                    // Walk the base-factory chain: SampleByFillRecordCursorFactory
                    // lives below an outer SelectedRecordCursorFactory wrap.
                    RecordCursorFactory cur = factory.getBaseFactory();
                    boolean isExpectedClassFound = false;
                    while (cur != null) {
                        if (expectedFactoryClass.isInstance(cur)) {
                            isExpectedClassFound = true;
                            break;
                        }
                        RecordCursorFactory next = cur.getBaseFactory();
                        if (next == cur) {
                            break;
                        }
                        cur = next;
                    }
                    Assert.assertTrue(
                            "expected factory class " + expectedFactoryClass.getSimpleName() + " not found in base chain of " + factory.getClass().getSimpleName(),
                            isExpectedClassFound
                    );

                    long freeDuring;
                    long memDuring;

                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        expectedRows = drainAndCount(cursor);
                        freeDuring = Unsafe.getFreeCount();
                        memDuring = Unsafe.getMemUsed();
                    }

                    long memAfter = Unsafe.getMemUsed();
                    long freeAfter = Unsafe.getFreeCount();

                    Assert.assertTrue(memAfter < memDuring);
                    Assert.assertTrue(freeAfter > freeDuring);
                }
            }
            assertBatchCursorReleasesMemoryOnClose(sql, expectedRows);
        });
    }
}
