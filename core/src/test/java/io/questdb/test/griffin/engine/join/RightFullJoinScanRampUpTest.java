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

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.cairo.sql.async.WorkStealingStrategyFactory;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Numbers;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The scan ahead of a RIGHT or FULL join takes no LIMIT, so a LIMIT above the join reads it until
 * the join has its rows. Its parallel filter pulls and reduces ramped frames locally on the owner
 * thread up to cairo.sql.page.frame.ramp.start.rows scanned rows before preparing the remaining
 * frames for parallel dispatch, so a small LIMIT returns its first rows without opening every
 * partition, enumerating every frame, or waking workers. Once a read continues past that local
 * prefix, the remaining frames ramp up to their regular size and run in parallel. Reads that do
 * not stop early, and filters that feed no RIGHT or FULL join, keep their regular frames.
 * <p>
 * No worker pool runs in the single-threaded tests below: the query owner reduces the frames
 * itself, so a LIMIT satisfied by the first frame leaves only that single frame listed and
 * reduced. t holds one day of 1_000 rows, and with cairo.sql.page.frame.min.rows and max.rows of
 * 1_000 a regular frame holds the whole day. The test execution context runs one shared query
 * worker, so from a first frame of 10 rows each frame holds as many rows as the frames before it:
 * 10, 10, 20, 40, 80, 160, 320 and the 360 rows left. t.k is id % 5, so the ids that match w keys
 * 1 and 2 are 1, 2, 6, 7, 11, 12 and so on, and no t row matches w key 7.
 */
public class RightFullJoinScanRampUpTest extends AbstractCairoTest {
    private static final String FIRST_RAMPED_FRAME = "10";
    private static final String FULL_JOIN = "SELECT t.id, w.k FROM t FULL JOIN w ON t.k = w.k WHERE t.x > 0";
    private static final String RAMPED_FRAMES = "10 10 20 40 80 160 320 360";
    private static final String REGULAR_FRAMES = "1000";
    private static final String RIGHT_JOIN = "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.x > 0";
    // The reduce task counter of the last page frame sequence that a cursor opened.
    private static volatile AtomicInteger reducedFrameCount;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 1);
        // room for every frame of t in flight
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 16);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testErrorInLocalFirstFramePreservesTypeAndCleansUp() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k,"
                    + " CASE WHEN x = 3 THEN 'bad' ELSE x::STRING END s,"
                    + " timestamp_sequence('2024-01-01'::TIMESTAMP, 100_000) ts"
                    + " FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE w (k INT)");
            execute("INSERT INTO w VALUES (1), (2)");
            try (RecordCursorFactory factory = select(
                    "SELECT t.id, w.k FROM t RIGHT JOIN w ON t.k = w.k WHERE t.s > 0 LIMIT 3"
            )) {
                Assert.assertTrue(findScanFilter(factory) instanceof AsyncFilteredRecordCursorFactory);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected ImplicitCastException");
                } catch (ImplicitCastException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "inconvertible value: `bad`");
                }
            }
        });
    }

    private static void assertRows(RecordCursorFactory factory, RecordCursor cursor, String expected) {
        final StringSink sink = new StringSink();
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, factory.getMetadata(), sink);
        }
        TestUtils.assertEquals(expected, sink);
    }

    private static int countRows(RecordCursorFactory factory, SqlExecutionContext ctx) throws Exception {
        int count = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                count++;
            }
        }
        return count;
    }

    private static void createMultiPartitionTables(
            CairoEngine engine,
            SqlExecutionContext ctx,
            int partitionCount,
            int rowsPerPartition
    ) throws Exception {
        final long totalRows = (long) partitionCount * rowsPerPartition;
        final long stepUs = 86_400_000_000L / rowsPerPartition;
        engine.execute(
                "CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k, x::INT x,"
                        + " timestamp_sequence('2024-01-01'::TIMESTAMP, " + stepUs + "L) ts"
                        + " FROM long_sequence(" + totalRows + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                ctx
        );
        engine.execute("CREATE TABLE w (k INT)", ctx);
        engine.execute("INSERT INTO w VALUES (1), (2), (7)", ctx);
    }

    private static RecordCursorFactory findScanFilter(RecordCursorFactory factory) {
        return findScanFilter(factory, sqlExecutionContext);
    }

    private static RecordCursorFactory findScanFilter(RecordCursorFactory factory, SqlExecutionContext ctx) {
        final RecordCursorFactory[] found = new RecordCursorFactory[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof AsyncJitFilteredRecordCursorFactory || p instanceof AsyncFilteredRecordCursorFactory) {
                    Assert.assertNull("one parallel filter", found[0]);
                    found[0] = (RecordCursorFactory) p;
                }
                return super.child(p);
            }
        };
        sink.of(factory, ctx);
        Assert.assertNotNull("no parallel filter under " + factory.getClass().getName(), found[0]);
        return found[0];
    }

    private void createTables() throws Exception {
        createTables(1_000);
    }

    private void createTables(int rowCount) throws Exception {
        execute("CREATE TABLE t AS (SELECT x::INT id, (x % 5)::INT k, x::INT x, timestamp_sequence('2024-01-01'::TIMESTAMP, 100_000) ts"
                + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("CREATE TABLE w (k INT)");
        execute("INSERT INTO w VALUES (1), (2), (7)");
    }
}
