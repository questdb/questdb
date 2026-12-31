/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Tests {@link io.questdb.griffin.batch.ExecutionMemory} reuse, bind-constant updates,
 * {@code LIMIT} early close, mid-execution OOM recovery, 64 KiB idle cap, and mid-query
 * {@code RoundsInput#finishRead()} memory release for both unkeyed and keyed {@code SAMPLE BY ... FILL}.
 */
public class FillExecutionMemoryTest extends AbstractCairoTest {
    private static final long MAX_IDLE_BYTES = 64 * 1024;

    @Test
    public void testFillWarmReuseChangingBindsLimitOomAndIdleCap() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE f (
                        ts TIMESTAMP,
                        k SYMBOL,
                        v LONG,
                        d DOUBLE,
                        w VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO f
                    SELECT
                        ('2024-01-01'::TIMESTAMP + (x * 2) * 3_600_000_000L)::TIMESTAMP,
                        'k' || (x % 4),
                        x,
                        x * 1.5,
                        'txt_' || x
                    FROM long_sequence(40)
                    """);

            final String[] queries = {
                    // Unkeyed BatchFill: PREV, LINEAR, CONSTANT (fixed + varlen constant + changing WHERE/SELECT binds)
                    "SELECT ts, sum(v), avg(d), last(w) FROM f WHERE v <= $1::LONG SAMPLE BY 1h FILL(PREV, LINEAR, PREV)",
                    "SELECT ts, sum(v + $2::LONG), last(coalesce($3::VARCHAR, w)) FROM f WHERE v <= $1::LONG SAMPLE BY 1h FILL(999, 'fill_const_payload_text')",
                    // Keyed KeyedFill: LINEAR, PREV, CONSTANT (fixed + varlen constant + changing WHERE/SELECT binds)
                    "SELECT ts, k, sum(v), avg(d) FROM f WHERE v <= $1::LONG SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, k, sum(v), last(w) FROM f WHERE v <= $1::LONG SAMPLE BY 1h FILL(PREV, PREV)",
                    "SELECT ts, k, sum(v + $2::LONG), last(coalesce($3::VARCHAR, w)) FROM f WHERE v <= $1::LONG SAMPLE BY 1h FILL(999, 'fill_const_payload_text')",
                    // LIMIT early close + reuse
                    "SELECT ts, k, sum(v), last(w) FROM f WHERE v <= $1::LONG SAMPLE BY 1h FILL(PREV, PREV) LIMIT 7",
            };

            final long[] rowBounds = {5, 30, 1, 40, 0, 20};
            final long[] fillLongs = {100, -50, 0, 999, 7, 42};
            final String[] fillStrs = {"alpha", "", "a_longer_constant_fill_string_payload", null, "beta", "gamma"};

            final long baseTs = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final String[] expected = new String[rowBounds.length];
                    for (int i = 0; i < rowBounds.length; i++) {
                        expected[i] = expectedFill(q, baseTs, rowBounds[i], fillLongs[i], fillStrs[i]);
                    }

                    setBinds(rowBounds[0], fillLongs[0], fillStrs[0]);
                    final long beforeCompile = keptFillBytes();
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        final long compiled = keptFillBytes();
                        for (int i = 0; i < rowBounds.length; i++) {
                            setBinds(rowBounds[i], fillLongs[i], fillStrs[i]);
                            // Full pass + toTop() second pass on the same cursor.
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertEquals(sql + " pass1 i=" + i, expected[i], drain(cursor, factory));
                                cursor.toTop();
                                Assert.assertEquals(sql + " toTop i=" + i, expected[i], drain(cursor, factory));
                            }
                            final long idle = keptFillBytes() - compiled;
                            Assert.assertTrue(sql + " idle bytes exceeded cap: " + idle, idle <= MAX_IDLE_BYTES);
                        }

                        // Early close after 1 row, then full reuse.
                        setBinds(40, 777, "early_close_const");
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                        }
                        Assert.assertTrue(keptFillBytes() - compiled <= MAX_IDLE_BYTES);
                        setBinds(rowBounds[1], fillLongs[1], fillStrs[1]);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertEquals(sql + " after early close", expected[1], drain(cursor, factory));
                        }

                        // Mid-execution OOM under a tight per-query limit, followed by clean reuse.
                        final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
                        binds.setLong(0, 40);
                        binds.setLong(1, 555);
                        binds.setVarchar(2, new Utf8String("oom_const"));
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512);
                        try (
                                MemoryTracker tight = engine.getMemoryTrackerProvider().acquire(
                                        sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY
                                );
                                SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 1)
                        ) {
                            oomCtx.with(sqlExecutionContext.getSecurityContext(), binds, null, -1, null);
                            oomCtx.setMemoryTracker(tight);
                            oomCtx.setQueryEngine(QueryEngine.BATCH);
                            boolean failed = false;
                            try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isOutOfMemory());
                                failed = true;
                            }
                            Assert.assertTrue("expected OOM for " + sql, failed);
                            Assert.assertEquals("tracker leak after OOM for " + sql, 0, tight.getUsed());
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        // Clean recovery on the exact same factory after OOM.
                        setBinds(rowBounds[3], fillLongs[3], fillStrs[3]);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertEquals(sql + " after OOM", expected[3], drain(cursor, factory));
                        }
                        Assert.assertTrue(keptFillBytes() - compiled <= MAX_IDLE_BYTES);
                    }
                    Assert.assertEquals("fill memory leak for " + sql, beforeCompile, keptFillBytes());
                }
            } finally {
                sqlExecutionContext.getBindVariableService().clear();
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    /**
     * Proves that {@code KeyedFill#release()} (invoked from {@code RoundsInput#finishRead()})
     * immediately trims kept buffers exceeding {@code MAX_IDLE_BYTES} so a downstream blocking
     * {@code ORDER BY} has headroom under a tight {@link MemoryTracker} limit.
     */
    @Test
    public void testKeyedFillFinishReadReleasesWideTextsForDownstreamOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE wide_fill (
                        ts TIMESTAMP,
                        k SYMBOL,
                        w VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            // 20 keys x 100 hourly buckets with 2 KiB VARCHAR payloads (~4 MiB of wide text data).
            execute("""
                    INSERT INTO wide_fill
                    SELECT
                        ('2024-01-01'::TIMESTAMP + (x / 20) * 3_600_000_000L)::TIMESTAMP,
                        'k' || (x % 20),
                        rpad('v' || x || '_', 2_000, 'x')
                    FROM long_sequence(2_000)
                    """);

            // Full blocking downstream ORDER BY (no small LIMIT) forces KeyedFill to complete and call
            // RoundsInput#finishRead() -> KeyedFill#release() before row 0 is yielded by cursor.hasNext().
            final String sql = "SELECT ts, k, last(w) AS lw FROM wide_fill SAMPLE BY 1h FILL(PREV) ORDER BY lw DESC, ts DESC";
            final String expected = expectedWideFill(MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01"));
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    for (int pass = 0; pass < 3; pass++) {
                        try (
                                MemoryTracker tight = engine.getMemoryTrackerProvider().acquire(
                                        sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY
                                );
                                SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                        ) {
                            ctx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                            ctx.setMemoryTracker(tight);
                            ctx.setQueryEngine(QueryEngine.BATCH);
                            final StringSink sink = new StringSink();
                            CursorPrinter.println(factory.getMetadata(), sink);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue("pass " + pass + " expected rows", cursor.hasNext());
                                // CRITICAL mid-query check BEFORE cursor.close() (so ExecutionMemory.end()
                                // has NOT run yet): KeyedFill#release() must already have trimmed wide text
                                // buffers back within MAX_IDLE_BYTES so downstream ORDER BY does not share
                                // memory with retained fill arenas. Deleting KeyedFill#trimExcess() fails here!
                                final long midQueryFillBytes = keptFillBytes();
                                Assert.assertTrue(
                                        "pass " + pass + " KeyedFill retained " + midQueryFillBytes
                                                + " bytes mid-query during downstream ORDER BY (limit " + MAX_IDLE_BYTES + ")",
                                        midQueryFillBytes <= MAX_IDLE_BYTES
                                );
                                do {
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                                } while (cursor.hasNext());
                            }
                            Assert.assertEquals("pass " + pass, expected, sink.toString());
                            Assert.assertEquals(0, tight.getUsed());
                        }
                        Assert.assertTrue("idle fill bytes=" + keptFillBytes(), keptFillBytes() <= MAX_IDLE_BYTES);
                    }
                }
            } finally {
                sqlExecutionContext.getBindVariableService().clear();
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private static String drain(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(factory.getMetadata(), sink);
        while (cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String expectedFill(int queryIndex, long baseTs, long bound, long fillLong, String fillStr) {
        final long hourMicros = 3_600_000_000L;
        final StringSink sink = new StringSink();
        switch (queryIndex) {
            case 0 -> sink.put("ts\tsum\tavg\tlast\n");
            case 1 -> sink.put("ts\tsum\tlast\n");
            case 2 -> sink.put("ts\tk\tsum\tavg\n");
            default -> sink.put("ts\tk\tsum\tlast\n");
        }
        if (bound <= 0) {
            return sink.toString();
        }
        final int maxHour = (int) (2 * bound);
        if (queryIndex == 0) {
            for (int h = 2; h <= maxHour; h++) {
                MicrosTimestampDriver.INSTANCE.append(sink, baseTs + h * hourMicros);
                final int x = h / 2;
                final double avg = (h & 1) == 0 ? x * 1.5 : x * 1.5 + 0.75;
                sink.put('\t').put((long) x).put('\t').put(avg).put("\ttxt_").put(x).put('\n');
            }
            return sink.toString();
        }
        if (queryIndex == 1) {
            for (int h = 2; h <= maxHour; h++) {
                MicrosTimestampDriver.INSTANCE.append(sink, baseTs + h * hourMicros);
                if ((h & 1) == 0) {
                    final int x = h / 2;
                    sink.put('\t').put(x + fillLong).put('\t').put(fillStr != null ? fillStr : "txt_" + x).put('\n');
                } else {
                    sink.put("\t999\tfill_const_payload_text\n");
                }
            }
            return sink.toString();
        }

        final int numKeys = (int) Math.min(bound, 4);
        final int rowLimit = queryIndex == 5 ? 7 : Integer.MAX_VALUE;
        // FillPlan over AggregatePlan (PREV / constant FILL) emits observed data rows of each bucket before filled rows.
        final boolean isDataFirst = queryIndex >= 3;
        final int[] keyOrder = new int[numKeys];
        int emitted = 0;
        for (int h = 2; h <= maxHour && emitted < rowLimit; h++) {
            final int obsKi = isDataFirst && (h & 1) == 0 ? ((h / 2 - 1) % 4) : -1;
            int pos = 0;
            if (obsKi >= 0) {
                keyOrder[pos++] = obsKi;
            }
            for (int ki = 0; ki < numKeys; ki++) {
                if (ki != obsKi) {
                    keyOrder[pos++] = ki;
                }
            }
            for (int ko = 0; ko < numKeys && emitted < rowLimit; ko++) {
                final int ki = keyOrder[ko];
                final int x0 = ki + 1;
                final String key = "k" + (x0 % 4);
                MicrosTimestampDriver.INSTANCE.append(sink, baseTs + h * hourMicros);
                sink.put('\t').put(key).put('\t');
                final boolean isObserved = (h & 1) == 0 && (h / 2) >= x0 && (((h / 2) - x0) % 4 == 0);
                if (queryIndex == 2) {
                    if (isObserved) {
                        final int x = h / 2;
                        sink.put((long) x).put('\t').put(x * 1.5).put('\n');
                    } else {
                        final int obsCount = (int) ((bound - x0) / 4 + 1);
                        if (obsCount < 2) {
                            sink.put("null\tnull\n");
                        } else {
                            final int firstObsHour = 2 * x0;
                            final int lastObsX = x0 + 4 * (obsCount - 1);
                            final int lastObsHour = 2 * lastObsX;
                            final long interpV;
                            final double interpD;
                            if (h < firstObsHour) {
                                final int x1 = x0;
                                final int x2 = x0 + 4;
                                interpV = lerpLong(h, 2 * x1, x1, 2 * x2, x2);
                                interpD = lerpDouble(h, 2 * x1, x1 * 1.5, 2 * x2, x2 * 1.5);
                            } else if (h > lastObsHour) {
                                final int x1 = lastObsX - 4;
                                final int x2 = lastObsX;
                                final int near = 2 * x2 - 1;
                                final long vNear = lerpLong(near, 2 * x1, x1, 2 * x2, x2);
                                final double dNear = lerpDouble(near, 2 * x1, x1 * 1.5, 2 * x2, x2 * 1.5);
                                interpV = lerpLong(h, near, vNear, 2 * x2, x2);
                                interpD = lerpDouble(h, near, dNear, 2 * x2, x2 * 1.5);
                            } else {
                                final int idx = ((h - firstObsHour) / 8);
                                final int x1 = x0 + 4 * idx;
                                final int x2 = x1 + 4;
                                interpV = lerpLong(h, 2 * x1, x1, 2 * x2, x2);
                                interpD = lerpDouble(h, 2 * x1, x1 * 1.5, 2 * x2, x2 * 1.5);
                            }
                            sink.put(interpV).put('\t').put(interpD).put('\n');
                        }
                    }
                } else if (queryIndex == 3 || queryIndex == 5) {
                    if (h < 2 * x0) {
                        sink.put("null\t\n");
                    } else {
                        final int lastX = x0 + 4 * (((h / 2) - x0) / 4);
                        sink.put((long) lastX).put("\ttxt_").put(lastX).put('\n');
                    }
                } else {
                    if (isObserved) {
                        final int x = h / 2;
                        sink.put(x + fillLong).put('\t').put(fillStr != null ? fillStr : "txt_" + x).put('\n');
                    } else {
                        sink.put("999\tfill_const_payload_text\n");
                    }
                }
                emitted++;
            }
        }
        return sink.toString();
    }

    private static String expectedWideFill(long baseTs) {
        final long hourMicros = 3_600_000_000L;
        record WideRow(long ts, String k, String lw) {
        }
        final List<WideRow> rows = new ArrayList<>(101 * 20);
        for (int h = 0; h <= 100; h++) {
            final long ts = baseTs + h * hourMicros;
            for (int r = 0; r < 20; r++) {
                final String k = "k" + r;
                final String lw;
                if (h == 0 && r == 0) {
                    lw = null;
                } else {
                    final int srcX = (h == 100 && r > 0) ? (1_980 + r) : (20 * h + r);
                    final String prefix = "v" + srcX + "_";
                    lw = prefix + "x".repeat(2_000 - prefix.length());
                }
                rows.add(new WideRow(ts, k, lw));
            }
        }
        // ORDER BY lw DESC, ts DESC (QuestDB DESC places NULLs last)
        rows.sort((a, b) -> {
            if (a.lw == null && b.lw == null) {
                return Long.compare(b.ts, a.ts);
            }
            if (a.lw == null) {
                return 1;
            }
            if (b.lw == null) {
                return -1;
            }
            final int cmp = b.lw.compareTo(a.lw);
            return cmp != 0 ? cmp : Long.compare(b.ts, a.ts);
        });
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tlw\n");
        for (WideRow row : rows) {
            MicrosTimestampDriver.INSTANCE.append(sink, row.ts);
            sink.put('\t').put(row.k).put('\t');
            if (row.lw != null) {
                sink.put(row.lw);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static long keptFillBytes() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST);
    }

    private static double lerpDouble(long x, long x1, double y1, long x2, double y2) {
        return (y1 * (x2 - x) + y2 * (x - x1)) / (double) (x2 - x1);
    }

    private static long lerpLong(long x, long x1, long y1, long x2, long y2) {
        return (long) lerpDouble(x, x1, (double) y1, x2, (double) y2);
    }

    private static void setBinds(long bound, long fillLong, String fillStr) throws Exception {
        sqlExecutionContext.getBindVariableService().clear();
        sqlExecutionContext.getBindVariableService().setLong(0, bound);
        sqlExecutionContext.getBindVariableService().setLong(1, fillLong);
        sqlExecutionContext.getBindVariableService().setVarchar(2, fillStr == null ? null : new Utf8String(fillStr));
    }
}
