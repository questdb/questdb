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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class EncodedSortRecordCursorReuseTest extends AbstractCairoTest {

    @Test
    public void testChainResetOnReuse() throws Exception {
        // EncodedSortRecordCursor.of() runs only after construction or a close() (it asserts
        // baseCursor == null), so reuse goes through close() -> of(), as the factory drives it.
        // This exercises that cycle 5x under a tight 4 KiB / 1-page value budget: each run must
        // start from a clean recordChain, else a carried-forward varAppendOffset overflows the
        // single page. Per row (key LONG, payload LONG, ts TIMESTAMP): 8B header + 24B = 32B;
        // 100 rows = 3_200B fit one 4_096B page, but two runs' worth (6_400B) would not.
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 4096);
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, 4096);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (key LONG, payload LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t " +
                    "SELECT cast(100 - x AS LONG), x, " +
                    "       timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) " +
                    "FROM long_sequence(100)");

            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            final ListColumnFilter sortFilter = new ListColumnFilter();
            sortFilter.add(1);  // sort ascending by column index 0 (key); ListColumnFilter encodes as columnIndex+1

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);

                try (
                        TestTableReaderRecordCursor base = new TestTableReaderRecordCursor().of(reader);
                        EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                configuration,
                                reader.getMetadata(),
                                new SingleCursorFactory(reader.getMetadata(), base),
                                sink,
                                sortFilter,
                                configuration.getSqlSortValueMaxBytes()
                        )
                ) {
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor sortCursor = factory.getCursor(sqlExecutionContext)) {
                            Record record = sortCursor.getRecord();
                            long lastKey = Long.MIN_VALUE;
                            int rows = 0;
                            while (sortCursor.hasNext()) {
                                long key = record.getLong(0);
                                Assert.assertTrue(
                                        "iteration " + i + " row " + rows + " key must be ascending",
                                        key > lastKey);
                                lastKey = key;
                                rows++;
                            }
                            Assert.assertEquals("iteration " + i + " row count", 100, rows);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFirstRunGrowsEntryBufferLikeLaterRuns() throws Exception {
        // The encoded sorts declare a 16_384-long (128 KiB) entry buffer that stays closed until a run needs it.
        // Every run after the first reopens it at that capacity in of(), with one malloc() call. The first run of a
        // compiled query finds it closed and, without a size to presize it with, grows it from closed: one realloc()
        // call to the initial capacity, then the doublings a later run makes too. So the first run makes exactly one
        // realloc() call more than each later one. A sort that presizes its buffer from a sized input, or puts no
        // entry, makes the same calls on every run. The filter runs serially: the closed result slots of a parallel
        // filter would regrow on every run after the first and add calls of their own.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "false");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x k, x % 7 j, rnd_str(4, 4, 0) s, rnd_str(4, 4, 0)::VARCHAR vc, rnd_symbol('x', 'y', 'z') sy"
                    + " FROM long_sequence(2_000))");
            execute("CREATE TABLE a2 AS (SELECT x + 2_000 k FROM long_sequence(2_000))");
            execute("CREATE TABLE b AS (SELECT x k, x % 7 j FROM long_sequence(7))");
            execute("CREATE TABLE e AS (SELECT x k, x % 7 j FROM long_sequence(2_000) WHERE x < 0)");
            execute("CREATE TABLE lt AS (SELECT x k, x % 7 j, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts)");
            sqlExecutionContext.setParallelFilterEnabled(false);
            // Every a row joins the one b row with its j, and the cross join keeps min(a.k - 1, 7) b rows per a row.
            final LongList crossJoinKeys = new LongList();
            for (long k = 2_000; k > 1; k--) {
                for (long i = 0, n = Math.min(k - 1, 7); i < n; i++) {
                    crossJoinKeys.add(k);
                }
            }
            // query, sort factory, expected keys in the first column (null: 2_000 strings in descending order),
            // realloc() calls of the first run minus those of each later run
            final Object[][] shapes = {
                    {"SELECT a.k FROM a JOIN b ON (j) ORDER BY a.k DESC", EncodedSortRecordCursorFactory.class, keys(2_000, 1), 1},
                    {"SELECT a.vc FROM a JOIN b ON (j) ORDER BY a.vc DESC", EncodedSortRecordCursorFactory.class, null, 1},
                    {"SELECT a.s FROM a JOIN b ON (j) ORDER BY a.s DESC", EncodedSortRecordCursorFactory.class, null, 1},
                    {"SELECT a.sy FROM a JOIN b ON (j) ORDER BY a.sy DESC", EncodedSortRecordCursorFactory.class, null, 1},
                    // 13_972 entries of 16 bytes, past the initial capacity
                    {"SELECT a.k, b.k FROM a CROSS JOIN b WHERE a.k > b.k ORDER BY a.k DESC", EncodedSortRecordCursorFactory.class, crossJoinKeys, 1},
                    {"SELECT * FROM lt WHERE k > 1 ORDER BY k DESC", EncodedSortLightRecordCursorFactory.class, keys(2_000, 2), 1},
                    {"SELECT * FROM lt LATEST ON ts PARTITION BY j ORDER BY k DESC", EncodedSortLightRecordCursorFactory.class, keys(2_000, 1_994), 1},
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k DESC LIMIT 5_000", EncodedSortLimitedLightRecordCursorFactory.class, keys(4_000, 1), 1},
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k LIMIT -3", EncodedSortLimitedLightRecordCursorFactory.class, keys(3_998, 4_000), 1},
                    {"SELECT a.k FROM a JOIN b ON (j) ORDER BY a.k DESC LIMIT -3", EncodedSortLimitedLightRecordCursorFactory.class, keys(3, 1), 1},
                    // the top-K copies the rows of a base without random access
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k DESC LIMIT 3", EncodedSortLimitedLightRecordCursorFactory.class, keys(4_000, 3_998), 1},
                    {"SELECT e.k FROM e JOIN b ON (j) ORDER BY e.k DESC", EncodedSortRecordCursorFactory.class, new LongList(), 0},
                    // UNION ALL of two tables knows its size
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k DESC", EncodedSortRecordCursorFactory.class, keys(4_000, 1), 0},
            };
            for (Object[] shape : shapes) {
                final String sql = (String) shape[0];
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertFactoryInTree(factory, (Class<?>) shape[1], sql);
                    long firstReallocCount = 0;
                    for (int run = 0; run < 3; run++) {
                        final long reallocCountBefore = Unsafe.getReallocCount();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            assertSortKeys(sql + ", run " + run, cursor, factory.getMetadata(), (LongList) shape[2]);
                        }
                        final long reallocCount = Unsafe.getReallocCount() - reallocCountBefore;
                        if (run == 0) {
                            firstReallocCount = reallocCount;
                        } else {
                            Assert.assertEquals(sql + ", realloc() calls of the first run minus run " + run, (int) shape[3], firstReallocCount - reallocCount);
                        }
                    }
                }
            }

            // With a per-query tracker, the entry buffer of every run, the first included, starts at the same
            // 131_072 bytes, so each run holds the same tracked memory once its sort is built. The light sort over
            // the serial filter holds nothing else.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            // query, tracked bytes after the build when known up front (-1: only equal on every run)
            final Object[][] trackedShapes = {
                    {"SELECT a.k FROM a JOIN b ON (j) ORDER BY a.k DESC", -1L},
                    {"SELECT * FROM lt WHERE k > 1 ORDER BY k DESC", 16_384L * Long.BYTES},
                    {"SELECT * FROM lt LATEST ON ts PARTITION BY j ORDER BY k DESC", -1L},
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k DESC LIMIT 5_000", -1L},
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k LIMIT -3", -1L},
                    {"SELECT k FROM (SELECT k FROM a UNION ALL SELECT k FROM a2) ORDER BY k DESC LIMIT 3", -1L},
            };
            for (Object[] shape : trackedShapes) {
                final String sql = (String) shape[0];
                try (RecordCursorFactory factory = select(sql)) {
                    final LongList usedAfterBuild = new LongList();
                    for (int run = 0; run < 3; run++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                            Assert.assertNotNull(sql, tracker);
                            usedAfterBuild.add(tracker.getUsed());
                        }
                    }
                    Assert.assertEquals(sql, usedAfterBuild.getQuick(0), usedAfterBuild.getQuick(1));
                    Assert.assertEquals(sql, usedAfterBuild.getQuick(0), usedAfterBuild.getQuick(2));
                    final long expectedUsed = (long) shape[1];
                    if (expectedUsed > -1) {
                        Assert.assertEquals(sql, expectedUsed, usedAfterBuild.getQuick(0));
                    }
                }
            }
        });
    }

    @Test
    public void testGroupingSetsSizeEstimateMatchesAllSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (" +
                    "SELECT timestamp_sequence('2024-01-01', 600_000_000L) ts, " +
                    "(x % 3)::SYMBOL sym, x v FROM long_sequence(100)" +
                    ") TIMESTAMP(ts) PARTITION BY DAY");
            final String query = "SELECT timestamp_floor('1h', ts) ts, sym, sum(v) s FROM t GROUP BY timestamp_floor('1h', ts), ROLLUP(sym)";
            for (boolean parallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                try (RecordCursorFactory factory = select(query);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final long initialEstimate = cursor.sizeEstimate();
                    if (!parallel) {
                        Assert.assertEquals("parallel=false before build must not scan", -1, initialEstimate);
                    }
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertTrue(rows > 0);
                    if (parallel) {
                        // VirtualFunctionRecordCursor.of() calls toTop(), which builds the async maps;
                        // sizeEstimate() must report the sum of all grouping sets, not just set 0.
                        Assert.assertEquals("parallel=true initial sizeEstimate must cover all sets", rows, initialEstimate);
                    }
                    Assert.assertEquals("parallel=" + parallel + " after build sizeEstimate", rows, cursor.sizeEstimate());
                    Assert.assertEquals("parallel=" + parallel + " after build size", rows, cursor.size());
                    cursor.toTop();
                    Assert.assertEquals("parallel=" + parallel + " after toTop sizeEstimate", rows, cursor.sizeEstimate());
                }
            }
        });
    }

    @Test
    public void testPresizeFallsBackOnUpperBoundOomAndUnderreportedSize() throws Exception {
        // 100 rows * (8B header + 24B row) = 3_200B fits in one 4_096B RecordChain page, so after
        // row 0 every increase in tracker.getUsed() comes from entryMem reallocations (16B/entry).
        final long valuePageSize = 4096;
        final long entrySize = 16;
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, (int) valuePageSize);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (key LONG, payload LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t " +
                    "SELECT cast(100 - x AS LONG), x, " +
                    "       timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) " +
                    "FROM long_sequence(100)");

            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            final ListColumnFilter sortFilter = new ListColumnFilter();
            sortFilter.add(1);

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);
                final long limitBytes = 64 * 1024;

                // 1. Cheap cursor under-reporting size()=10 presizes 10 entries (160B) and doubles
                //    4 times (160 -> 320 -> 640 -> 1_280 -> 2_560B) to hold 100 rows.
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, true, 10, -1, -1);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(10 * entrySize, base.usedAfterPresize);
                            Assert.assertEquals(4, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(160 * entrySize + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }

                // 2. Non-cheap cursor whose sizeUpperBound()=500 fits under the 64 KiB limit
                //    presizes 500 entries (8_000B), skips sizeEstimate(), and performs zero reallocs.
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, false, -1, 80, 500);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(500 * entrySize, base.usedAfterPresize);
                            Assert.assertEquals(0, base.sizeEstimateCalls);
                            Assert.assertEquals(0, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(500 * entrySize + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }

                // 3. Non-cheap cursor whose sizeUpperBound()=10_000 (160_000B > 64 KiB) OOMs falls
                //    back to sizeEstimate()=80 (1_280B), then doubles once (1_280 -> 2_560B) at row 81.
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, false, -1, 80, 10_000);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(1, base.sizeEstimateCalls);
                            Assert.assertEquals(80 * entrySize, base.usedAfterPresize);
                            Assert.assertEquals(1, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(160 * entrySize + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
            }
        });
    }

    @Test
    public void testUnsizedBuildStartsEntryBufferAtInitialCapacity() throws Exception {
        // A base cursor with no size, no estimate and no upper bound leaves the entry buffer closed until row 0,
        // which grows it to its initial capacity, 16_384 longs = 131_072 bytes. The 100 entries of 16 bytes fit
        // there, so the buffer never grows after row 0, and the tracker holds the buffer and one 4_096-byte record
        // chain page. A limit below 128 KiB fails row 0 on the buffer's initial capacity.
        final long valuePageSize = 4096;
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, (int) valuePageSize);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (key LONG, payload LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t " +
                    "SELECT cast(100 - x AS LONG), x, " +
                    "       timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) " +
                    "FROM long_sequence(100)");

            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            final ListColumnFilter sortFilter = new ListColumnFilter();
            sortFilter.add(1);

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);

                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(256 * 1024)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, false, -1, -1, -1);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(0, base.usedAfterPresize);
                            Assert.assertEquals(1, base.sizeEstimateCalls);
                            Assert.assertEquals(0, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(16_384 * Long.BYTES + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }

                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, false, -1, -1, -1);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            sortCursor.hasNext();
                            Assert.fail("expected the per-query limit to fail the entry buffer at row 0");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            TestUtils.assertContains(e.getFlyweightMessage(), "size=131072");
                        }
                        Assert.assertEquals(1, base.hasNextCalls);
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
            }
        });
    }

    // Asserts the first column of a sort's rows: the expected keys, or 2_000 strings in descending order.
    private static void assertSortKeys(String description, RecordCursor cursor, RecordMetadata metadata, LongList expectedKeys) {
        final Record record = cursor.getRecord();
        if (expectedKeys != null) {
            final LongList keys = new LongList();
            while (cursor.hasNext()) {
                keys.add(record.getLong(0));
            }
            Assert.assertEquals(description, expectedKeys, keys);
            return;
        }
        final int columnType = metadata.getColumnType(0);
        String previous = null;
        int rows = 0;
        while (cursor.hasNext()) {
            final String value = switch (ColumnType.tagOf(columnType)) {
                case ColumnType.VARCHAR -> Utf8s.toString(record.getVarcharA(0));
                case ColumnType.STRING -> Chars.toString(record.getStrA(0));
                case ColumnType.SYMBOL -> Chars.toString(record.getSymA(0));
                default -> throw new AssertionError("unexpected key type: " + ColumnType.nameOf(columnType));
            };
            Assert.assertNotNull(description, value);
            if (previous != null) {
                Assert.assertTrue(description + ": " + previous + " before " + value, previous.compareTo(value) >= 0);
            }
            previous = value;
            rows++;
        }
        Assert.assertEquals(description, 2_000, rows);
    }

    private static void assertSortedRows(RecordCursor sortCursor, int expectedRows) {
        final Record record = sortCursor.getRecord();
        long lastKey = Long.MIN_VALUE;
        int rows = 0;
        while (sortCursor.hasNext()) {
            final long key = record.getLong(0);
            Assert.assertTrue(key > lastKey);
            lastKey = key;
            rows++;
        }
        Assert.assertEquals(expectedRows, rows);
    }

    // The keys from first to last, one apart, in either direction.
    private static LongList keys(long first, long last) {
        final LongList keys = new LongList();
        final long step = first <= last ? 1 : -1;
        for (long k = first; k != last + step; k += step) {
            keys.add(k);
        }
        return keys;
    }

    private static final class ObservingCursor extends TestTableReaderRecordCursor {
        private final boolean isCheap;
        private final long reportedEstimate;
        private final long reportedSize;
        private final long reportedUpperBound;
        private final LimitedMemoryTracker tracker;
        private int entryGrowthsAfterRow0;
        private int hasNextCalls;
        private long prevUsed;
        private int sizeEstimateCalls;
        private long usedAfterPresize = -1;

        ObservingCursor(
                LimitedMemoryTracker tracker,
                boolean isCheap,
                long reportedSize,
                long reportedEstimate,
                long reportedUpperBound
        ) {
            this.tracker = tracker;
            this.isCheap = isCheap;
            this.reportedSize = reportedSize;
            this.reportedEstimate = reportedEstimate;
            this.reportedUpperBound = reportedUpperBound;
        }

        @Override
        public boolean hasNext() {
            final long used = tracker.getUsed();
            if (hasNextCalls == 0) {
                usedAfterPresize = used;
            } else if (hasNextCalls == 1) {
                prevUsed = used;
            } else if (used != prevUsed) {
                entryGrowthsAfterRow0++;
                prevUsed = used;
            }
            hasNextCalls++;
            return super.hasNext();
        }

        @Override
        public boolean isSizeCheap() {
            return isCheap;
        }

        @Override
        public long size() {
            return reportedSize;
        }

        @Override
        public long sizeEstimate() {
            sizeEstimateCalls++;
            return reportedEstimate;
        }

        @Override
        public long sizeUpperBound() {
            return reportedUpperBound;
        }
    }

    private static final class SingleCursorFactory extends AbstractRecordCursorFactory {
        private final RecordCursor cursor;

        SingleCursorFactory(RecordMetadata metadata, RecordCursor cursor) {
            super(metadata);
            this.cursor = cursor;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            cursor.toTop();
            return cursor;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("test");
        }
    }
}
