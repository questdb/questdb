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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.tools.LimitedMemoryTracker;
import org.junit.Assert;
import org.junit.Test;

import java.io.Closeable;
import java.lang.reflect.Constructor;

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
            final IntList sortFilter = new IntList();
            sortFilter.add(1);  // sort ascending by column index 0 (key); IntList encodes as columnIndex+1

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);

                Class<?> cursorClass = Class.forName(
                        "io.questdb.griffin.engine.orderby.EncodedSortRecordCursor");
                Constructor<?> ctor = cursorClass.getDeclaredConstructor(
                        CairoConfiguration.class, RecordMetadata.class,
                        IntList.class, RecordSink.class, long.class);
                ctor.setAccessible(true);

                DelegatingRecordCursor sortCursor = (DelegatingRecordCursor) ctor.newInstance(
                        configuration, reader.getMetadata(), sortFilter, sink, configuration.getSqlSortValueMaxBytes());
                try (TestTableReaderRecordCursor base = new TestTableReaderRecordCursor().of(reader)) {
                    for (int i = 0; i < 5; i++) {
                        base.toTop();
                        sortCursor.of(base, sqlExecutionContext);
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
                        // of() requires a preceding close(); close before the next reuse.
                        sortCursor.close();
                    }
                } finally {
                    Misc.free((Closeable) sortCursor);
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
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (key LONG, payload LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t " +
                    "SELECT cast(100 - x AS LONG), x, " +
                    "       timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) " +
                    "FROM long_sequence(100)");

            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            final IntList sortFilter = new IntList();
            sortFilter.add(1);

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);

                Class<?> cursorClass = Class.forName(
                        "io.questdb.griffin.engine.orderby.EncodedSortRecordCursor");
                Constructor<?> ctor = cursorClass.getDeclaredConstructor(
                        CairoConfiguration.class, RecordMetadata.class,
                        IntList.class, RecordSink.class, long.class);
                ctor.setAccessible(true);

                // 1. Cheap cursor under-reporting size() must resize safely instead of overflowing entryMem.
                DelegatingRecordCursor sortCursor = (DelegatingRecordCursor) ctor.newInstance(
                        configuration, reader.getMetadata(), sortFilter, sink, configuration.getSqlSortValueMaxBytes());
                try (TestTableReaderRecordCursor base = new TestTableReaderRecordCursor() {
                    @Override
                    public long size() {
                        return 10;
                    }
                }.of(reader)) {
                    sortCursor.of(base, sqlExecutionContext);
                    Record record = sortCursor.getRecord();
                    long lastKey = Long.MIN_VALUE;
                    int rows = 0;
                    while (sortCursor.hasNext()) {
                        long key = record.getLong(0);
                        Assert.assertTrue(key > lastKey);
                        lastKey = key;
                        rows++;
                    }
                    Assert.assertEquals(100, rows);
                    sortCursor.close();
                } finally {
                    Misc.free((Closeable) sortCursor);
                }

                // 2. Non-cheap cursor whose sizeUpperBound() exceeds the query memory limit falls back
                //    to sizeEstimate() (and grows dynamically if needed) instead of failing early.
                final long limitBytes = 64 * 1024;
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    DelegatingRecordCursor boundedSort = (DelegatingRecordCursor) ctor.newInstance(
                            configuration, reader.getMetadata(), sortFilter, sink, configuration.getSqlSortValueMaxBytes());
                    try (TestTableReaderRecordCursor base = new TestTableReaderRecordCursor() {
                        @Override
                        public boolean isSizeCheap() {
                            return false;
                        }

                        @Override
                        public long sizeEstimate() {
                            return 80;
                        }

                        @Override
                        public long sizeUpperBound() {
                            return 10_000; // 160 KB > 64 KB tracker limit
                        }
                    }.of(reader)) {
                        boundedSort.of(base, boundedCtx);
                        Record record = boundedSort.getRecord();
                        long lastKey = Long.MIN_VALUE;
                        int rows = 0;
                        while (boundedSort.hasNext()) {
                            long key = record.getLong(0);
                            Assert.assertTrue(key > lastKey);
                            lastKey = key;
                            rows++;
                        }
                        Assert.assertEquals(100, rows);
                        boundedSort.close();
                    } finally {
                        Misc.free((Closeable) boundedSort);
                    }
                }
            }
        });
    }
}
