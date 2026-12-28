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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.mp.Job;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.ProfilerEvents;
import io.questdb.std.ProfilerSpans;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class ProfilerEventsCairoTest extends AbstractCairoTest {

    @After
    public void tearDown() throws Exception {
        ProfilerEvents.setTestListener(null);
        super.tearDown();
    }

    @Test
    public void testCancelledFilterClearsAttributionBeforeReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_cancel AS (SELECT x FROM long_sequence(100_000))");
            final var ctx = (SqlExecutionContextImpl) sqlExecutionContext;
            final var previous = ctx.getCircuitBreaker();
            final List<String> queries = new CopyOnWriteArrayList<>();
            final List<String> tags = new CopyOnWriteArrayList<>();
            ctx.with(new AtomicBooleanCircuitBreaker(engine));
            ctx.setParallelFilterEnabled(true);
            try (var factory = select("SELECT x FROM prof_cancel WHERE x = 100_000")) {
                ProfilerEvents.setTestListener((name, value) -> {
                    if ("questdb.query".equals(name)) {
                        queries.add(value);
                    } else if ("profiler.Span".equals(name)) {
                        tags.add(value);
                    }
                });
                currentMicros = 5;
                final long cancelled;
                try (var cursor = factory.getCursor(ctx)) {
                    cancelled = ctx.getExecutionResources().getQueryId();
                    Assert.assertTrue(engine.getQueryRegistry().cancel(cancelled, ctx));
                    try {
                        cursor.hasNext();
                        Assert.fail("expected query cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    }
                }
                Assert.assertNull(ctx.getExecutionResources());
                tags.clear();
                final long reopened;
                try (var cursor = factory.getCursor(ctx)) {
                    reopened = ctx.getExecutionResources().getQueryId();
                    Assert.assertNotEquals(cancelled, reopened);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(100_000, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                assertQueryTags(reopened, tags);
                Assert.assertEquals(List.of(
                        "id=" + cancelled + " elapsed_ns=0 client_wait_ns=0 outcome=error",
                        "id=" + reopened + " elapsed_ns=0 client_wait_ns=0 outcome=ok"
                ), queries);
            } finally {
                ctx.with(previous);
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testFailedCursorOpensEndBeforeQueryCompletion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_open AS (SELECT x FROM long_sequence(1))");
            final String sql = "SELECT x FROM prof_open";
            try (var factory = select(sql)) {
                execute("ALTER TABLE prof_open ADD COLUMN y INT");
                final LongList ids = new LongList();
                final List<String> events = new ArrayList<>();
                engine.getQueryRegistry().setListener((text, id, context) -> ids.add(id));
                ProfilerEvents.setTestListener((name, payload) -> {
                    if ("profiler.Span".equals(name) || "questdb.query".equals(name)) {
                        events.add(payload);
                    }
                });
                currentMicros = 10;
                ProfilerSpans.switchTo("outer");
                Assert.assertThrows(TableReferenceOutOfDateException.class, () -> factory.getCursor(sqlExecutionContext).close());
                Assert.assertThrows(TableReferenceOutOfDateException.class, () ->
                        factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC).close());
                Assert.assertEquals("outer", ProfilerSpans.switchTo(null));
                Assert.assertEquals(2, ids.size());
                Assert.assertEquals(List.of(
                        "outer", "q:" + ids.getQuick(0) + ":open",
                        "id=" + ids.getQuick(0) + " elapsed_ns=0 client_wait_ns=0 outcome=error",
                        "outer", "q:" + ids.getQuick(1) + ":open",
                        "id=" + ids.getQuick(1) + " elapsed_ns=0 client_wait_ns=0 outcome=error",
                        "outer"
                ), events);
            } finally {
                ProfilerSpans.switchTo(null);
                ProfilerEvents.setTestListener(null);
                engine.getQueryRegistry().setListener(null);
            }
            assertQuery(sql).expectSize().returns("x\n1\n");
        });
    }

    @Test
    public void testFullO3Queues() throws Exception {
        assertMemoryLeak(() -> {
            final var config = new DefaultTestCairoConfiguration(temp.newFolder("small-o3-queues").getAbsolutePath()) {
                @Override
                public int getO3CopyQueueCapacity() {
                    return 2;
                }

                @Override
                public int getO3OpenColumnQueueCapacity() {
                    return 2;
                }

                @Override
                public int getO3PartitionQueueCapacity() {
                    return 2;
                }
            };
            try (
                    var db = new CairoEngine(config);
                    var ctx = new SqlExecutionContextImpl(db, 1).with(AllowAllSecurityContext.INSTANCE)
            ) {
                db.load();
                db.execute("CREATE TABLE wide (x LONG, y LONG, z LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                db.execute("INSERT INTO wide SELECT x, x, x, timestamp_sequence(0, 3_600_000_000L) FROM long_sequence(144)", ctx);
                final int id = db.verifyTableName("wide").getTableId();
                final List<String> tags = new CopyOnWriteArrayList<>();
                ProfilerEvents.setTestListener((name, value) -> {
                    if ("profiler.Span".equals(name)) {
                        tags.add(value);
                    }
                });
                try {
                    TestUtils.drainWalQueue(db);
                    String prefix = "wal:" + id + ":1:";
                    for (String phase : List.of("apply", "partition", "open", "copy")) {
                        Assert.assertTrue(tags.toString(), tags.contains(prefix + phase));
                    }
                    try (var writer = getWriter(db, "wide")) {
                        Assert.assertNull(writer.getWalPartitionTag());
                        Assert.assertNull(writer.getWalOpenTag());
                        Assert.assertNull(writer.getWalCopyTag());
                    }
                    try (var factory = db.select("SELECT count() FROM wide", ctx); var cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(144, cursor.getRecord().getLong(0));
                    }
                } finally {
                    ProfilerEvents.setTestListener(null);
                }
            }
        });
    }

    @Test
    public void testIndexedCursorScopesOnlyOpenAndFirstFetch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_index (s SYMBOL INDEX, v LONG)");
            execute("INSERT INTO prof_index VALUES ('a', 1), (NULL, 2), ('a', 3)");
            final List<String> tags = new ArrayList<>();
            try (
                    var hits = select("SELECT v FROM prof_index WHERE s = 'a'");
                    var miss = select("SELECT v FROM prof_index WHERE s = 'absent'")
            ) {
                ProfilerEvents.setTestListener((name, value) -> {
                    if ("profiler.Span".equals(name)) {
                        tags.add(value);
                    }
                });
                try (var cursor = hits.getCursor(sqlExecutionContext)) {
                    final long id = sqlExecutionContext.getExecutionResources().getQueryId();
                    Assert.assertNull(ProfilerSpans.switchTo(null));
                    Assert.assertEquals(List.of("q:" + id + ":open"), tags);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertNull(ProfilerSpans.switchTo(null));
                    Assert.assertEquals(List.of("q:" + id + ":open", "q:" + id + ":first"), tags);
                    tags.clear();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(3, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertTrue(tags.toString(), tags.isEmpty());
                try (var cursor = miss.getCursor(sqlExecutionContext)) {
                    final long id = sqlExecutionContext.getExecutionResources().getQueryId();
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(List.of("q:" + id + ":open", "q:" + id + ":first"), tags);
                }
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testNestedCursorsKeepIndependentIdsAndSkipValidation() throws Exception {
        assertMemoryLeak(() -> {
            final var ctx = (SqlExecutionContextImpl) sqlExecutionContext;
            final List<String> events = new CopyOnWriteArrayList<>();
            try (var outer = select("SELECT 1"); var inner = select("SELECT 2")) {
                ProfilerEvents.setTestListener((name, payload) -> {
                    if ("questdb.query".equals(name) || "profiler.Span".equals(name)) {
                        events.add(payload);
                    }
                });
                ctx.setValidationOnly(true);
                try (var cursor = outer.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertTrue(events.isEmpty());
                ctx.setValidationOnly(false);
                currentMicros = 10;
                final SqlExecutionResources outerResources;
                final long outerId;
                final long innerId;
                try (var left = outer.getCursor(ctx)) {
                    outerResources = ctx.getExecutionResources();
                    outerId = outerResources.getQueryId();
                    currentMicros = 11;
                    try (var right = inner.getCursor(ctx)) {
                        innerId = ctx.getExecutionResources().getQueryId();
                        Assert.assertNotEquals(outerId, innerId);
                        Assert.assertTrue(right.hasNext());
                        Assert.assertEquals(2, right.getRecord().getInt(0));
                        currentMicros = 13;
                    }
                    Assert.assertEquals(outerId, outerResources.getQueryId());
                    Assert.assertTrue(left.hasNext());
                    Assert.assertEquals(1, left.getRecord().getInt(0));
                    currentMicros = 14;
                }
                Assert.assertEquals(-1, outerResources.getQueryId());
                Assert.assertEquals(List.of(
                        "q:" + outerId + ":open",
                        "q:" + innerId + ":open",
                        "q:" + innerId + ":first",
                        "id=" + innerId + " elapsed_ns=2000 client_wait_ns=0 outcome=ok",
                        "q:" + outerId + ":first",
                        "id=" + outerId + " elapsed_ns=4000 client_wait_ns=0 outcome=ok"
                ), events);
            } finally {
                ctx.setValidationOnly(false);
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testOrderedFilterUsesMountedOwnerAfterResume() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_filter AS (SELECT x FROM long_sequence(100_000))");
            sqlExecutionContext.setParallelFilterEnabled(true);
            final String sql = "SELECT x FROM prof_filter WHERE x % 10_000 = 0";
            final List<String> tags = new CopyOnWriteArrayList<>();
            final List<String> events = new CopyOnWriteArrayList<>();
            try (RecordCursorFactory factory = select(sql)) {
                final var registry = engine.getQueryRegistry();
                final long owner = registry.registerOwner(sql, sqlExecutionContext);
                try {
                    ProfilerEvents.setTestListener((name, value) -> {
                        if ("profiler.Span".equals(name)) {
                            tags.add(value);
                        } else if ("questdb.query".equals(name)) {
                            events.add(value);
                        }
                    });
                    currentMicros = 10;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10_000, cursor.getRecord().getLong(0));
                        cursor.suspendTimer();
                        registry.unmountOwner(owner, sqlExecutionContext);
                        Assert.assertTrue(events.isEmpty());
                        currentMicros = 20;
                        registry.mountOwner(owner, sqlExecutionContext);
                        cursor.resumeTimer();
                        for (int i = 2; i <= 10; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(i * 10_000L, cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertEquals(List.of("id=" + owner + " elapsed_ns=10000 client_wait_ns=10000 outcome=ok"), events);
                    assertQueryTags(owner, tags);
                } finally {
                    ProfilerEvents.setTestListener(null);
                    registry.unregister(owner, sqlExecutionContext);
                }
            }
        });
    }

    @Test
    public void testPageFrameCursorRestoresEnclosingSpan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_frames AS (SELECT x FROM long_sequence(3))");
            final List<String> tags = new ArrayList<>();
            try (var factory = select("SELECT x FROM prof_frames")) {
                final ProfilerEvents.EventListener listener = (name, value) -> {
                    if ("profiler.Span".equals(name)) {
                        tags.add(value);
                    }
                };
                ProfilerEvents.setTestListener(listener);
                ProfilerSpans.switchTo("outer");
                try (var frames = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    final long id = sqlExecutionContext.getExecutionResources().getQueryId();
                    Assert.assertEquals(3, frames.next().getRowCountHi());
                    Assert.assertNull(frames.next());
                    Assert.assertEquals("outer", ProfilerSpans.switchTo(null));
                    Assert.assertEquals(List.of("outer", "q:" + id + ":open", "outer", "q:" + id + ":first", "outer"), tags);
                }
                ProfilerEvents.setTestListener(null);
                execute("TRUNCATE TABLE prof_frames");
                tags.clear();
                ProfilerEvents.setTestListener(listener);
                try (var frames = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    final long id = sqlExecutionContext.getExecutionResources().getQueryId();
                    Assert.assertNull(frames.next());
                    Assert.assertEquals(List.of("q:" + id + ":open", "q:" + id + ":first"), tags);
                }
            } finally {
                ProfilerSpans.switchTo(null);
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testPartitionMergeReportsPhysicalGrowthOnlyForMergedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_merge (sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final List<String> merges = new CopyOnWriteArrayList<>();
            ProfilerEvents.setTestListener((name, value) -> {
                if ("questdb.partition.merge".equals(name)) {
                    merges.add(value);
                }
            });
            try {
                execute("INSERT INTO prof_merge SELECT 'A', (x * 100)::TIMESTAMP FROM long_sequence(16_384)");
                drainWalQueue();
                execute("INSERT INTO prof_merge VALUES ('B', 1_638_500)");
                drainWalQueue();
                Assert.assertTrue(merges.toString(), merges.isEmpty());
                execute("INSERT INTO prof_merge VALUES ('A', 1_200_050), (NULL, 1_637_950)");
                drainWalQueue();
                try (var reader = getReader("prof_merge")) {
                    Assert.assertEquals(16_387, reader.openPartition(0));
                    final long physicalRows = reader.getPartitionPhysicalRowCount(0);
                    Assert.assertTrue(physicalRows > reader.size());
                    Assert.assertEquals(List.of("table=prof_merge table_id=" + reader.getTableToken().getTableId()
                            + " target_txn=" + reader.getTxn() + " part=0 incoming_rows=2 written_rows=" + (physicalRows - 16_385)
                            + " live_rows=16387 physical_rows=" + physicalRows), merges);
                }
            } finally {
                ProfilerEvents.setTestListener(null);
            }
            assertQuery("SELECT count() FROM prof_merge WHERE sym = 'A'").noRandomAccess().expectSize().returns("count\n16385\n");
            execute("INSERT INTO prof_merge VALUES ('A', 1_200_060), ('A', 1_637_960)");
            drainWalQueue();
            assertQuery("SELECT count() FROM prof_merge WHERE sym = 'A'").noRandomAccess().expectSize().returns("count\n16387\n");
        });
    }

    @Test
    public void testPartitionSplitEmitsEvent() throws Exception {
        // Force O3 partition split on tiny partitions
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        final List<String> splitEvents = new CopyOnWriteArrayList<>();

        assertMemoryLeak(() -> {
            try {
                execute("create table splits (x long, ts timestamp) timestamp(ts) partition by DAY BYPASS WAL");
                // Insert initial in-order rows across the day
                execute("insert into splits values "
                        + "(1, '2024-02-24T01:00:00.000000Z'),"
                        + "(2, '2024-02-24T02:00:00.000000Z'),"
                        + "(3, '2024-02-24T10:00:00.000000Z'),"
                        + "(4, '2024-02-24T11:00:00.000000Z')");

                ProfilerEvents.setTestListener((name, payload) -> {
                    if (ProfilerEvents.EVENT_NAME_PARTITION_SPLIT.equals(name)) {
                        splitEvents.add(payload);
                    }
                });

                // Insert out-of-order row into the middle of the existing partition to trigger a split
                execute("insert into splits values (99, '2024-02-24T05:00:00.000000Z')");

                Assert.assertEquals("expected one partition split event: " + splitEvents, 1, splitEvents.size());
                final String payload = splitEvents.get(0);
                Assert.assertTrue("missing table=splits in: " + payload, payload.startsWith("table=splits "));
                Assert.assertTrue("missing old_rows=4 in: " + payload, payload.contains("old_rows=4"));
                Assert.assertTrue("missing new_rows=2 in: " + payload, payload.contains("new_rows=2"));
                Assert.assertTrue("missing split_rows=3 in: " + payload, payload.contains("split_rows=3"));
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testProjectionFailureClearsOnCursorReopen() throws Exception {
        assertMemoryLeak(() -> {
            final List<String> outcomes = new ArrayList<>();
            try (var factory = select("SELECT (x * 1_000)::DECIMAL(4,0) FROM long_sequence(10)")) {
                ProfilerEvents.setTestListener((name, data) -> {
                    if (ProfilerEvents.EVENT_NAME_QUERY.equals(name)) {
                        outcomes.add(data.substring(data.lastIndexOf(' ') + 1));
                    }
                });
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 1; i < 10; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(i * 1_000, cursor.getRecord().getDecimal16(0));
                    }
                    Assert.assertTrue(cursor.hasNext());
                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> cursor.getRecord().getDecimal16(0));
                    TestUtils.assertEquals("inconvertible value: 10000 [LONG -> DECIMAL(4,0)]", error.getFlyweightMessage());
                    cursor.markResultError();
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_000, cursor.getRecord().getDecimal16(0));
                }
                Assert.assertEquals(List.of("outcome=error", "outcome=ok"), outcomes);
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testQueryCompletionAndReducerOwnership() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
            sqlExecutionContext.setParallelGroupByEnabled(true);
            execute("CREATE TABLE prof AS (SELECT (x % 2)::INT k, x v FROM long_sequence(100_000))");
            final LongList ids = new LongList();
            final List<String> queries = new CopyOnWriteArrayList<>();
            final List<String> tags = new CopyOnWriteArrayList<>();
            try (RecordCursorFactory factory = select("SELECT k, sum(v + 1), count(), sum(sin(v)) FROM prof GROUP BY k")) {
                engine.getQueryRegistry().setListener((sql, id, context) -> ids.add(id));
                ProfilerEvents.setTestListener((name, payload) -> {
                    if ("questdb.query".equals(name)) {
                        queries.add(payload);
                    } else if ("profiler.Span".equals(name)) {
                        tags.add(payload);
                    }
                });
                for (int i = 0; i < 2; i++) {
                    currentMicros = 1_000;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows += cursor.getRecord().getLong(2);
                        }
                        Assert.assertEquals(100_000, rows);
                        currentMicros = 1_100;
                        cursor.suspendTimer();
                        currentMicros = 1_400;
                        cursor.resumeTimer();
                        currentMicros = 1_500;
                    }
                    Assert.assertEquals(i + 1, ids.size());
                    final long id = ids.getQuick(i);
                    Assert.assertEquals(i + 1, queries.size());
                    Assert.assertEquals("id=" + id + " elapsed_ns=500000 client_wait_ns=300000 outcome=ok", queries.get(i));
                    assertQueryTags(id, tags);
                    tags.clear();
                }
                Assert.assertNotEquals(ids.getQuick(0), ids.getQuick(1));
            } finally {
                engine.getQueryRegistry().setListener(null);
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testQueryErrorThenSuccessfulReopen() throws Exception {
        assertMemoryLeak(() -> {
            final LongList ids = new LongList();
            final List<String> events = new CopyOnWriteArrayList<>();
            final String sql = "SELECT x FROM long_sequence(100) WHERE (x * 1_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
            try (RecordCursorFactory factory = select(sql)) {
                engine.getQueryRegistry().setListener((text, id, context) -> ids.add(id));
                ProfilerEvents.setTestListener((name, payload) -> {
                    if ("questdb.query".equals(name)) {
                        events.add(payload);
                    }
                });
                currentMicros = 100;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    currentMicros = 105;
                    try {
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), new RecordCursor.Counter());
                        Assert.fail("expected DECIMAL overflow");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertEquals("inconvertible value: 10000 [LONG -> DECIMAL(4,0)]", e.getFlyweightMessage());
                    }
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                }
                Assert.assertEquals(2, ids.size());
                Assert.assertEquals(List.of(
                        "id=" + ids.getQuick(0) + " elapsed_ns=5000 client_wait_ns=0 outcome=error",
                        "id=" + ids.getQuick(1) + " elapsed_ns=0 client_wait_ns=0 outcome=ok"
                ), events);
            } finally {
                engine.getQueryRegistry().setListener(null);
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testQueryReportsReaderSnapshotEvenWithoutReload() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE \"my ticks\" (sym SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO \"my ticks\" VALUES ('A', 1, 100), ('B', 2, 200)");
            drainWalQueue();
            final var ctx = (SqlExecutionContextImpl) sqlExecutionContext;
            final int tableId = engine.verifyTableName("my ticks").getTableId();
            final List<String> readers = new ArrayList<>();
            try (var factory = select("SELECT sum(v) FROM \"my ticks\" WHERE sym = 'A'")) {
                ProfilerEvents.setTestListener((name, value) -> {
                    if ("questdb.reader".equals(name)) {
                        readers.add(value);
                    }
                });
                ctx.setValidationOnly(true);
                try (var cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                ctx.setValidationOnly(false);
                Assert.assertTrue(readers.toString(), readers.isEmpty());
                for (int i = 0; i < 3; i++) {
                    if (i == 2) {
                        execute("INSERT INTO \"my ticks\" VALUES ('A', 3, 150), (NULL, 4, 300)");
                        drainWalQueue();
                    }
                    final long txn;
                    try (var reader = getReader("my ticks")) {
                        txn = reader.getTxn();
                    }
                    try (var cursor = factory.getCursor(ctx)) {
                        final long queryId = ctx.getExecutionResources().getQueryId();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(i == 2 ? 4 : 1, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(List.of("id=" + queryId + " table=\"my ticks\" table_id=" + tableId
                                + " txn=" + txn + " seq_txn=" + (i == 2 ? 2 : 1)
                                + " rows=" + (i == 2 ? 4 : 2) + " partitions=1"), readers);
                        readers.clear();
                    }
                }
            } finally {
                ctx.setValidationOnly(false);
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testRegistrationRollbackRestoresQueryZero() throws Exception {
        assertMemoryLeak(() -> {
            final var registry = new QueryRegistry(engine.getConfiguration());
            final long id = registry.register("SELECT 1", sqlExecutionContext);
            try {
                Assert.assertEquals(0, id);
                final var resources = sqlExecutionContext.getExecutionResources();
                Assert.assertEquals(id, resources.getQueryId());
                final var failure = new RuntimeException("registration failed");
                registry.setListener((sql, innerId, context) -> {
                    Assert.assertNotEquals(id, innerId);
                    Assert.assertEquals(innerId, context.getExecutionResources().getQueryId());
                    throw failure;
                });
                Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, () ->
                        registry.register("SELECT 2", sqlExecutionContext)
                ));
                Assert.assertSame(resources, sqlExecutionContext.getExecutionResources());
                Assert.assertEquals(id, resources.getQueryId());
            } finally {
                registry.setListener(null);
                registry.unregister(id, sqlExecutionContext);
            }
            Assert.assertNull(sqlExecutionContext.getExecutionResources());
        });
    }

    @Test
    public void testStealingQueryUsesDispatchingQueryTag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prof_steal AS (SELECT (x % 2)::INT k, x v, timestamp_sequence(0, 8_640_000L) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            node1.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
            sqlExecutionContext.setParallelGroupByEnabled(true);
            final Thread owner = Thread.currentThread();
            final List<String> helperTags = new CopyOnWriteArrayList<>();
            final FutureTask<Long> helper = new FutureTask<>(() -> {
                try (
                        var ctx = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE);
                        var factory = engine.select("SELECT k, sum(ln(v)), count() FROM prof_steal GROUP BY k", ctx);
                        var cursor = factory.getCursor(ctx)
                ) {
                    long count = 0;
                    while (cursor.hasNext()) {
                        count += cursor.getRecord().getLong(2);
                    }
                    Assert.assertEquals(100_000, count);
                    return ctx.getExecutionResources().getQueryId();
                } finally {
                    Path.clearThreadLocals();
                }
            });
            try (var factory = select("SELECT k, sum(sin(v)), count() FROM prof_steal GROUP BY k")) {
                ProfilerEvents.setTestListener((name, tag) -> {
                    if ("profiler.Span".equals(name) && tag.endsWith(":reduce")) {
                        if (Thread.currentThread() != owner) {
                            helperTags.add(tag);
                        } else if (!helper.isDone()) {
                            // The first reducer has released its slot. Leave its siblings in the
                            // shared FIFO while the other query dispatches and drains its own work.
                            runHelper(helper);
                        }
                    }
                });
                try (var cursor = factory.getCursor(sqlExecutionContext)) {
                    long count = 0;
                    while (cursor.hasNext()) {
                        count += cursor.getRecord().getLong(2);
                    }
                    Assert.assertEquals(100_000, count);
                    Assert.assertTrue(helper.isDone());
                    final long firstId = sqlExecutionContext.getExecutionResources().getQueryId();
                    final long secondId = helper.get();
                    Assert.assertNotEquals(firstId, secondId);
                    Assert.assertEquals("q:" + firstId + ":reduce", helperTags.getFirst());
                    Assert.assertEquals("q:" + secondId + ":reduce", helperTags.getLast());
                }
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testWalPhasesAcrossTablesAndPartitions() throws Exception {
        assertMemoryLeak(() -> {
            final List<String> tags = new CopyOnWriteArrayList<>();
            final List<String> batches = new CopyOnWriteArrayList<>();
            final List<String> tables = List.of("trades", "quotes");
            for (String table : tables) {
                String dedup = table.equals("quotes") ? " DEDUP UPSERT KEYS(ts)" : "";
                execute("CREATE TABLE " + table + " (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL" + dedup);
                execute("INSERT INTO " + table + " SELECT x, timestamp_sequence(345_600_000_000L, 3_600_000_000L) FROM long_sequence(96)");
            }
            try {
                ProfilerEvents.setTestListener((name, value) -> {
                    if ("profiler.Span".equals(name)) {
                        tags.add(value);
                    } else if ("questdb.wal.txn".equals(name)) {
                        batches.add(value);
                    }
                });
                drainWalQueue();
                Assert.assertEquals(2, batches.size());
                for (String table : tables) {
                    final int tableId = engine.verifyTableName(table).getTableId();
                    final String prefix = "wal:" + tableId + ":1:";
                    for (String phase : List.of("apply", "partition", "open", "copy")) {
                        Assert.assertTrue(tags.toString(), tags.contains(prefix + phase));
                    }
                    execute("INSERT INTO " + table + " SELECT -x, timestamp_sequence(0, 3_600_000_000L) FROM long_sequence(120)");
                }
                tags.clear();
                batches.clear();
                final var trades = engine.verifyTableName("trades");
                final var quotes = engine.verifyTableName("quotes");
                final String first = "wal:" + trades.getTableId() + ":2:";
                final String second = "wal:" + quotes.getTableId() + ":2:";
                final Thread owner = Thread.currentThread();
                final List<String> helperTags = new CopyOnWriteArrayList<>();
                final FutureTask<Void> helper = new FutureTask<>(() -> {
                    try (var job = new ApplyWal2TableJob(engine, 1)) {
                        job.applyWalDirect(quotes, Job.RUNNING_STATUS);
                    } finally {
                        O3PartitionJob.THREAD_LOCAL_CLEANER.close();
                        Path.clearThreadLocals();
                    }
                    return null;
                });
                ProfilerEvents.setTestListener((name, value) -> {
                    if ("profiler.Span".equals(name)) {
                        tags.add(value);
                        if (Thread.currentThread() != owner) {
                            helperTags.add(value);
                        } else if (value.equals(first + "partition") && !helper.isDone()) {
                            // Leave the remaining trades partitions in the FIFO for the quotes writer.
                            runHelper(helper);
                        }
                    } else if ("questdb.wal.txn".equals(name)) {
                        batches.add(value);
                    }
                });
                try (var job = new ApplyWal2TableJob(engine, 1)) {
                    job.applyWalDirect(trades, Job.RUNNING_STATUS);
                }
                Assert.assertTrue(helper.isDone());
                helper.get();
                for (String phase : List.of("partition", "open", "copy")) {
                    Assert.assertTrue(helperTags.toString(), helperTags.contains(first + phase));
                    Assert.assertTrue(helperTags.toString(), helperTags.contains(second + phase));
                }
                Assert.assertFalse(helperTags.contains(first + "apply"));
                Assert.assertEquals(second + "apply", helperTags.getLast());
                Assert.assertEquals(2, batches.size());
                for (String batch : batches) {
                    Assert.assertEquals(2, parseLongField(batch, "seq_from"));
                    Assert.assertEquals(2, parseLongField(batch, "seq_to"));
                    Assert.assertEquals(120, parseLongField(batch, "rows"));
                }
                for (String tag : tags) {
                    Assert.assertTrue(tag, tag.startsWith(first) || tag.startsWith(second));
                }
                assertQuery("SELECT count() FROM trades").noRandomAccess().expectSize().returns("count\n216\n");
                assertQuery("SELECT count(), sum(v) FROM quotes").noRandomAccess().expectSize().returns("count\tsum\n192\t-2904\n");
                tags.clear();
                execute("CREATE TABLE plain (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO plain VALUES (1, 10), (2, 1)");
                Assert.assertTrue(tags.toString(), tags.isEmpty());
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testWalRetryAfterWriterEviction() throws Exception {
        final AtomicBoolean isFailing = new AtomicBoolean();
        final var ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ path, int opts) {
                if (isFailing.get() && Utf8s.endsWithAscii(path, "1970-01-01" + Files.SEPARATOR + "v.d")) {
                    return -1;
                }
                return super.openRW(path, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE retry (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO retry VALUES (42, 0)");
            final var token = engine.verifyTableName("retry");
            final var tracker = engine.getTableSequencerAPI().getTxnTracker(token);
            final String prefix = "wal:" + token.getTableId() + ":1:";
            final List<String> spans = new CopyOnWriteArrayList<>();
            final List<String> batches = new CopyOnWriteArrayList<>();
            ProfilerEvents.setTestListener((name, value) -> {
                if ("profiler.Span".equals(name)) {
                    spans.add(value);
                } else if ("questdb.wal.txn".equals(name)) {
                    batches.add(value);
                }
            });
            try {
                isFailing.set(true);
                drainWalQueue();
                isFailing.set(false);
                Assert.assertTrue(tracker.isSuspended());
                Assert.assertEquals("bulk update failed and will be rolled back", tracker.getErrorMessage());
                Assert.assertTrue(spans.toString(), spans.contains(prefix + "apply"));
                Assert.assertTrue(batches.isEmpty());
                engine.releaseAllWriters();
                spans.clear();
                execute("ALTER TABLE retry RESUME WAL");
                drainWalQueue();
                Assert.assertFalse(tracker.isSuspended());
                Assert.assertTrue(spans.toString(), spans.contains(prefix + "retry2:apply"));
                Assert.assertEquals(1, batches.size());
                Assert.assertEquals(2, parseLongField(batches.getFirst(), "attempt"));
                assertQuery("SELECT v FROM retry").expectSize().returns("v\n42\n");
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    @Test
    public void testWalTxnAppliedEmitsEvent() throws Exception {
        final List<String> spans = new CopyOnWriteArrayList<>();
        final List<String> walEvents = new CopyOnWriteArrayList<>();

        assertMemoryLeak(() -> {
            try {
                execute("create table \"my trades\" (x long, ts timestamp) timestamp(ts) partition by DAY WAL");

                ProfilerEvents.setTestListener((name, payload) -> {
                    if (ProfilerEvents.EVENT_NAME_WAL_TXN.equals(name)) {
                        walEvents.add(payload);
                    } else if ("profiler.Span".equals(name)) {
                        spans.add(payload);
                    }
                });

                execute("insert into \"my trades\" values (1, '2024-02-24T01:00:00.000000Z'), (2, '2024-02-24T02:00:00.000000Z')");
                execute("insert into \"my trades\" values (3, '2024-02-24T03:00:00.000000Z')");
                drainWalQueue();

                Assert.assertFalse("expected at least one questdb.wal.txn event", walEvents.isEmpty());
                int tableId = engine.verifyTableName("my trades").getTableId();
                long totalRows = 0;
                for (String payload : walEvents) {
                    Assert.assertTrue("expected quoted table name in: " + payload, payload.startsWith("table=\"my trades\" "));
                    Assert.assertTrue("missing wal= in: " + payload, payload.contains(" wal="));
                    Assert.assertTrue("missing seq_from= in: " + payload, payload.contains(" seq_from="));
                    Assert.assertTrue("missing seq_to= in: " + payload, payload.contains(" seq_to="));
                    Assert.assertTrue("missing phys_rows= in: " + payload, payload.contains(" phys_rows="));
                    Assert.assertTrue("missing dur_ns= in: " + payload, payload.contains(" dur_ns="));
                    Assert.assertEquals(tableId, parseLongField(payload, "table_id"));
                    String tag = "wal:" + tableId + ":" + parseLongField(payload, "seq_from") + ":apply";
                    Assert.assertTrue(spans.toString(), spans.contains(tag));
                    totalRows += parseLongField(payload, "rows");
                }
                Assert.assertEquals(3L, totalRows);
            } finally {
                ProfilerEvents.setTestListener(null);
            }
        });
    }

    private static void assertQueryTags(long id, List<String> tags) {
        final String prefix = "q:" + id + ":";
        Assert.assertTrue(tags.toString(), tags.contains(prefix + "open"));
        Assert.assertTrue(tags.toString(), tags.contains(prefix + "first"));
        String reducer = null;
        for (String tag : tags) {
            if (!tag.equals(prefix + "open") && !tag.equals(prefix + "first")) {
                Assert.assertEquals(prefix + "reduce", tag);
                if (reducer != null) {
                    Assert.assertSame(reducer, tag);
                }
                reducer = tag;
            }
        }
        Assert.assertNotNull("expected reduction spans", reducer);
    }

    private static void runHelper(FutureTask<?> helper) {
        Thread.ofPlatform().start(helper);
        try {
            helper.get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static long parseLongField(String payload, String key) {
        final String token = " " + key + "=";
        final int start = payload.indexOf(token);
        Assert.assertTrue("missing " + key + " in " + payload, start >= 0);
        final int valStart = start + token.length();
        int valEnd = payload.indexOf(' ', valStart);
        if (valEnd < 0) {
            valEnd = payload.length();
        }
        return Long.parseLong(payload.substring(valStart, valEnd));
    }
}
