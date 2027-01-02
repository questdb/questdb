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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.lv.LiveViewCheckpointDataSegmentWriter;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointPartitionMapEntry;
import io.questdb.cairo.lv.LiveViewCheckpointRangeRingStateReader;
import io.questdb.cairo.lv.LiveViewCheckpointRingSeal;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewFunctionSnapshot;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive parity, bidirectional checkpoint compatibility, zero-GC allocation, fault safety, and end-to-end
 * live-view refresh tests for all deterministic window kernel shapes routed by {@code LiveViewWindowKernels}.
 */
public class LiveViewWindowKernelFullCoverageTest extends AbstractLiveViewTest {
    private static final String ANCHORED_EXCLUDED_RANGE =
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1s', ts)";

    @Test
    public void testExhaustiveDeterministicRoutingMatrix() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base ("
                    + "ts TIMESTAMP, g SYMBOL, k LONG, i INT, s SHORT, b BYTE, ch CHAR, "
                    + "x DOUBLE, f FLOAT, txt VARCHAR, str STRING, "
                    + "dt DATE, tns TIMESTAMP_NS, "
                    + "d8 DECIMAL(2, 0), d16 DECIMAL(4, 1), d32 DECIMAL(9, 2), d64 DECIMAL(18, 2), "
                    + "d128 DECIMAL(38, 2), d256 DECIMAL(76, 2)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            final String anchored = "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
            final String anchoredExcl = "WINDOW w AS (PARTITION BY g ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
            final String rowsCurr = "WINDOW w AS (PARTITION BY g ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)";
            final String rowsPrec = "WINDOW w AS (PARTITION BY g ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING)";
            final String rowsUnbPrec = "WINDOW w AS (PARTITION BY g ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)";
            final String rangeCurr = "WINDOW w AS (PARTITION BY g ORDER BY ts RANGE BETWEEN 5 PRECEDING AND CURRENT ROW)";
            final String rangePrec = "WINDOW w AS (PARTITION BY g ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
            final String rangeUnbPrec = "WINDOW w AS (PARTITION BY g ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)";

            final String[] allRoutedQueries = {
                    // Running MIN/MAX across all types (including widened integer, float, string, varchar, typed NULL)
                    "SELECT ts, min(k) OVER w c0, max(k) OVER w c1, min(i) OVER w c2, max(s) OVER w c3, min(b) OVER w c4, max(ch) OVER w c5, "
                            + "min(x) OVER w c6, max(x) OVER w c7, min(f) OVER w c8, max(txt) OVER w c9, min(str) OVER w c10, max(NULL::DOUBLE) OVER w c11, "
                            + "min(dt) OVER w c12, max(ts) OVER w c13, min(tns) OVER w c14, "
                            + "min(d8) OVER w c15, max(d16) OVER w c16, min(d32) OVER w c17, max(d64) OVER w c18, min(d128) OVER w c19, max(d256) OVER w c20 "
                            + "FROM base " + anchored,

                    // Bounded ROWS MIN/MAX (ending at CURRENT ROW and M PRECEDING) across all types
                    "SELECT ts, min(k) OVER w c0, max(k) OVER w c1, min(x) OVER w c2, max(x) OVER w c3, min(i) OVER w c4, max(f) OVER w c5, "
                            + "min(dt) OVER w c6, max(ts) OVER w c7, min(tns) OVER w c8, "
                            + "min(d8) OVER w c9, max(d16) OVER w c10, min(d32) OVER w c11, max(d64) OVER w c12, min(d128) OVER w c13, max(d256) OVER w c14 "
                            + "FROM base " + rowsCurr,
                    "SELECT ts, min(k) OVER w c0, max(k) OVER w c1, min(x) OVER w c2, max(x) OVER w c3, "
                            + "min(dt) OVER w c4, max(ts) OVER w c5, min(tns) OVER w c6, "
                            + "min(d8) OVER w c7, max(d16) OVER w c8, min(d32) OVER w c9, max(d64) OVER w c10, min(d128) OVER w c11, max(d256) OVER w c12 "
                            + "FROM base " + rowsPrec,

                    // LAG across every legacy checkpoint-capable type, offset >= 1, RESPECT/IGNORE NULLS, defaults, anchored and unanchored
                    "SELECT ts, lag(k) OVER w c0, lag(k, 3) OVER w c1, lag(k, 3, -1L) OVER w c2, lag(k, 3, i) OVER w c3, "
                            + "lag(k, 1) IGNORE NULLS OVER w c4, lag(k, 4, -9L) IGNORE NULLS OVER w c5, "
                            + "lag(i, 2) OVER w c6, lag(s, 2) OVER w c7, lag(b, 2) OVER w c8, lag(ch, 2) OVER w c9, "
                            + "lag(x, 2) OVER w c10, lag(x, 3, 0.5) IGNORE NULLS OVER w c11, lag(f, 2) OVER w c12, lag(txt, 2) OVER w c13, lag(str, 2) OVER w c14, "
                            + "lag(dt, 2) OVER w c15, lag(dt, 2) IGNORE NULLS OVER w c16, lag(ts, 2) OVER w c17, lag(tns, 3, ts) IGNORE NULLS OVER w c18, "
                            + "lag(d8, 2) OVER w c19, lag(d16, 3) IGNORE NULLS OVER w c20, lag(d32, 2) OVER w c21, lag(d64, 4) IGNORE NULLS OVER w c22, "
                            + "lag(NULL::DOUBLE, 2) OVER w c23 "
                            + "FROM base " + anchored,

                    // FIRST_VALUE / LAST_VALUE / NTH_VALUE on anchored EXCLUDE CURRENT ROW (including FIRST_VALUE IGNORE NULLS!)
                    "SELECT ts, first_value(k) OVER w c0, first_value(k) IGNORE NULLS OVER w c1, "
                            + "first_value(x) IGNORE NULLS OVER w c2, first_value(dt) IGNORE NULLS OVER w c3, "
                            + "first_value(ts) IGNORE NULLS OVER w c4, first_value(tns) IGNORE NULLS OVER w c5, "
                            + "first_value(d8) IGNORE NULLS OVER w c6, first_value(d16) IGNORE NULLS OVER w c7, "
                            + "first_value(d32) IGNORE NULLS OVER w c8, first_value(d64) IGNORE NULLS OVER w c9, "
                            + "first_value(d128) IGNORE NULLS OVER w c10, first_value(d256) IGNORE NULLS OVER w c11, "
                            + "first_value(NULL::DOUBLE) OVER w c12, first_value(NULL::LONG) IGNORE NULLS OVER w c13, "
                            + "last_value(k) OVER w c14, last_value(k) IGNORE NULLS OVER w c15, nth_value(k, 2) OVER w c16 "
                            + "FROM base " + anchoredExcl,

                    // General RANGE BETWEEN UNBOUNDED PRECEDING AND M PRECEDING
                    "SELECT ts, count(*) OVER w c0, count(x) OVER w c1, sum(x) OVER w c2, avg(x) OVER w c3, "
                            + "sum(d32) OVER w c4, avg(d64) OVER w c5, avg(d64, 4) OVER w c6, "
                            + "first_value(k) OVER w c7, first_value(k) IGNORE NULLS OVER w c8, "
                            + "last_value(k) OVER w c9, last_value(k) IGNORE NULLS OVER w c10, nth_value(k, 2) OVER w c11 "
                            + "FROM base " + rangeUnbPrec,

                    // General ROWS BETWEEN UNBOUNDED PRECEDING AND M PRECEDING for aggregates and delayed LAST_VALUE
                    "SELECT ts, count(*) OVER w c0, count(x) OVER w c1, sum(x) OVER w c2, avg(x) OVER w c3, ksum(x) OVER w c4, "
                            + "sum(d32) OVER w c5, avg(d64) OVER w c6, avg(d64, 4) OVER w c7, last_value(k) OVER w c8 "
                            + "FROM base " + rowsUnbPrec,

                    // Bounded RANGE and ROWS with typed NULL in FIRST/LAST/NTH
                    "SELECT ts, first_value(NULL::DOUBLE) OVER w c0, first_value(NULL::LONG) IGNORE NULLS OVER w c1, "
                            + "last_value(NULL::DOUBLE) OVER w c2, last_value(NULL::LONG) IGNORE NULLS OVER w c3, nth_value(NULL::DOUBLE, 2) OVER w c4 "
                            + "FROM base " + rangeCurr,
                    "SELECT ts, first_value(NULL::DOUBLE) OVER w c0, first_value(NULL::LONG) IGNORE NULLS OVER w c1, "
                            + "last_value(NULL::DOUBLE) OVER w c2, last_value(NULL::LONG) IGNORE NULLS OVER w c3, nth_value(NULL::DOUBLE, 2) OVER w c4 "
                            + "FROM base " + rangePrec,
                    "SELECT ts, first_value(NULL::DOUBLE) OVER w c0, first_value(NULL::LONG) IGNORE NULLS OVER w c1, "
                            + "last_value(NULL::DOUBLE) OVER w c2, last_value(NULL::LONG) IGNORE NULLS OVER w c3, nth_value(NULL::DOUBLE, 2) OVER w c4 "
                            + "FROM base " + rowsCurr,
                    "SELECT ts, first_value(NULL::DOUBLE) OVER w c0, first_value(NULL::LONG) IGNORE NULLS OVER w c1, "
                            + "last_value(NULL::DOUBLE) OVER w c2, last_value(NULL::LONG) IGNORE NULLS OVER w c3, nth_value(NULL::DOUBLE, 2) OVER w c4 "
                            + "FROM base " + rowsPrec,
            };

            for (String sql : allRoutedQueries) {
                Assert.assertEquals("expected batch routing for: " + sql, 0, liveViewLegacyWindowCalls(sql));
            }

            // Legacy-uncheckpointed or out-of-range ring shapes remain unrouted.
            final String[] legacyUncheckpointed = {
                    "SELECT ts, lag(g) OVER (PARTITION BY k ORDER BY ts) v FROM base",
                    "SELECT ts, lag(d128) OVER (PARTITION BY k ORDER BY ts) v FROM base",
                    "SELECT ts, lag(d256) OVER (PARTITION BY k ORDER BY ts) v FROM base",
                    "SELECT ts, lag(k, 0) OVER (PARTITION BY g ORDER BY ts) v FROM base",
                    "SELECT ts, lag(k, 2147483648L) OVER (PARTITION BY g ORDER BY ts) v FROM base",
                    "SELECT ts, lag(k) OVER (ORDER BY ts) v FROM base",
                    "SELECT ts, max(k) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) v FROM base",
                    "SELECT ts, max(k) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) v FROM base",
            };
            for (String sql : legacyUncheckpointed) {
                Assert.assertEquals("expected legacy fallback for: " + sql, 1, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    @Test
    public void testRunningLongAndDoubleExtremaSparseResetAndFormatVersion2() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            bindVariableService.setDouble(1, Double.NEGATIVE_INFINITY);
            // Day 1 (anchor 0):
            //   k=1: NULL first, then -0.0, +0.0, MIN+1, MAX
            //   k=2: ONLY NULL / +Inf / -Inf (tests sparse unanchored vs materialized anchored!)
            //   k=3: +0.0 then -0.0, then 1.0 and 1.0 - 5e-11 (MIN tolerance check!)
            // Day 2 (anchor 86_400_000_000):
            //   k=1: NULL on anchor crossing, then value
            //   k=2: non-NULL after NULL-only day 1
            //   k=4: brand-new key on Day 2 arriving with NULL
            final long day = 86_400_000_000L;
            execute("INSERT INTO base VALUES "
                    + "(1, 1, NULL, NULL), "
                    + "(2, 2, NULL, $1), "
                    + "(3, 2, NULL, $2), "
                    + "(4, 1, -9223372036854775807L, -0.0), "
                    + "(5, 1, 9223372036854775807L, 0.0), "
                    + "(6, 3, 0L, 0.0), "
                    + "(7, 3, -1L, -0.0), "
                    + "(8, 3, 1L, 1.0), "
                    + "(9, 3, 1L, 0.99999999995), "
                    + "(" + (day + 1) + ", 1, NULL, NULL), "
                    + "(" + (day + 2) + ", 4, NULL, NULL), "
                    + "(" + (day + 3) + ", 1, 42L, -2.5), "
                    + "(" + (day + 4) + ", 2, -7L, 3.25), "
                    + "(" + (day + 5) + ", 4, 100L, -0.0)");
            drainWalQueue();

            final String[] windows = {
                    "PARTITION BY k ORDER BY ts",
                    "PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts)"
            };
            for (String w : windows) {
                final String sql = "SELECT ts, k, min(v) OVER w min_v, max(v) OVER w max_v, "
                        + "min(x) OVER w min_x, max(x) OVER w max_x, sum(x) OVER w sum_x "
                        + "FROM base WINDOW w AS (" + w + ")";
                Assert.assertEquals(w, 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    for (int i = 0; i < 4; i++) {
                        Assert.assertEquals(2, batch.plan.getWindowFactory().getWindowFunctions().getQuick(i).checkpointStateFormatVersion());
                    }
                    // Fold through row 3 (k=1 and k=2 have seen only NULL/Inf)
                    assertExactFoldEqual(legacy, batch, 1, 3);
                    assertSameCheckpointState(legacy, batch);
                    // Fold through row 9 (end of day 1)
                    assertExactFoldEqual(legacy, batch, 4, 9);
                    assertSameCheckpointState(legacy, batch);
                    // Bidirectional restore at end of day 1
                    fromLegacy.restoreFrom(legacy);
                    fromBatch.restoreFrom(batch);
                    // Fold across anchor crossing on day 2 (k=1 NULL reset, k=4 brand-new NULL)
                    final String expectedReset = legacy.foldWithDoubleBits(day + 1, day + 2);
                    for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                        Assert.assertEquals(expectedReset, other.foldWithDoubleBits(day + 1, day + 2));
                        assertSamePartitionStates(legacy, other);
                    }
                    // Continue after reset with non-NULL values
                    final String expectedTail = legacy.foldWithDoubleBits(day + 3, day + 5);
                    for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                        Assert.assertEquals(expectedTail, other.foldWithDoubleBits(day + 3, day + 5));
                        assertSamePartitionStates(legacy, other);
                    }
                }
            }
        });
    }

    @Test
    public void testRunningLongAndDoubleExtremaKeyBeforeValueErrorParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k VARCHAR, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, '1', '10'), (2, 'bad_key', 'bad_val')");
            drainWalQueue();
            for (String call : new String[]{
                    "min(v::DECIMAL(18,0)::LONG) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts)",
                    "max(v::DECIMAL(18,0)::DOUBLE) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts)",
                    "min(v::DECIMAL(18,0)::LONG) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts ROWS 2 PRECEDING)",
                    "max(v::DECIMAL(18,0)::DOUBLE) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts ROWS 2 PRECEDING)"}) {
                final String sql = "SELECT ts, " + call + " r FROM base";
                Assert.assertEquals(sql, 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final ImplicitCastException expected = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(1, 2));
                    final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(1, 2));
                    TestUtils.assertEquals(expected.getFlyweightMessage(), actual.getFlyweightMessage());
                    TestUtils.assertContains(actual.getFlyweightMessage(), "bad_key");
                }
            }
        });
    }

    @Test
    public void testBoundedRowsExtremaAllTypesFramesAndDoubleSignedZeros() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base ("
                    + "ts TIMESTAMP, k LONG, v_long LONG, v_dbl DOUBLE, v_date DATE, v_ts TIMESTAMP, v_tns TIMESTAMP_NS, "
                    + "d8 DECIMAL(2, 0), d16 DECIMAL(4, 1), d32 DECIMAL(9, 2), d64 DECIMAL(18, 2), "
                    + "d128 DECIMAL(38, 2), d256 DECIMAL(76, 2)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            bindVariableService.setDouble(1, Double.NEGATIVE_INFINITY);
            execute("INSERT INTO base VALUES "
                    + "(1, 1, 10, -0.0, 100::DATE, 1000::TIMESTAMP, 10000::TIMESTAMP_NS, 5m, 5.5m, 50.25m, 500.25m, 5000.25m, 50000.25m), "
                    + "(2, 1, NULL, 0.0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
                    + "(3, 2, NULL, $1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
                    + "(4, 1, 25, -1.0, -50::DATE, -500::TIMESTAMP, -5000::TIMESTAMP_NS, -9m, -9.5m, -90.25m, -900.25m, -9000.25m, -90000.25m), "
                    + "(5, 1, 25, 1.0, 200::DATE, 2000::TIMESTAMP, 20000::TIMESTAMP_NS, 9m, 9.5m, 90.25m, 900.25m, 9000.25m, 90000.25m), "
                    + "(6, 1, -9223372036854775807L, 0.99999999995, 200::DATE, 2000::TIMESTAMP, 20000::TIMESTAMP_NS, 9m, 9.5m, 90.25m, 900.25m, 9000.25m, 90000.25m), "
                    + "(7, 1, 9223372036854775807L, $2, 0::DATE, 0::TIMESTAMP, 0::TIMESTAMP_NS, 0m, 0.0m, 0.00m, 0.00m, 0.00m, 0.00m), "
                    + "(8, 2, 7, -0.0, 50::DATE, 500::TIMESTAMP, 5000::TIMESTAMP_NS, 3m, 3.1m, 30.10m, 300.10m, 3000.10m, 30000.10m), "
                    + "(9, 1, 3, -2.0, 10::DATE, 100::TIMESTAMP, 1000::TIMESTAMP_NS, -1m, -1.1m, -10.10m, -100.10m, -1000.10m, -10000.10m), "
                    + "(10, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
                    + "(11, 1, 8, 4.5, 300::DATE, 3000::TIMESTAMP, 30000::TIMESTAMP_NS, 7m, 7.2m, 70.20m, 700.20m, 7000.20m, 70000.20m), "
                    + "(12, 2, 1, 0.0, 60::DATE, 600::TIMESTAMP, 6000::TIMESTAMP_NS, 1m, 1.0m, 10.00m, 100.00m, 1000.00m, 10000.00m)");
            drainWalQueue();

            final String[] frames = {
                    "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING",
                    "ROWS BETWEEN 3 PRECEDING AND 3 PRECEDING"
            };
            final long[][] frameSpecs = {
                    {1, 2}, // ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                    {1, 1}, // ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING
                    {3, 4}, // ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
                    {4, 3}, // ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING
                    {3, 1}, // ROWS BETWEEN 3 PRECEDING AND 3 PRECEDING
            };
            final int[] widths = {8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 1, 1, 2, 2, 4, 4, 8, 8, 16, 16, 32, 32};
            for (int f = 0; f < frames.length; f++) {
                final String frame = frames[f];
                final String sql = "SELECT ts, k, "
                        + "min(v_long) OVER w c0, max(v_long) OVER w c1, "
                        + "min(v_dbl) OVER w c2, max(v_dbl) OVER w c3, "
                        + "min(v_date) OVER w c4, max(v_date) OVER w c5, "
                        + "min(v_ts) OVER w c6, max(v_ts) OVER w c7, "
                        + "min(v_tns) OVER w c8, max(v_tns) OVER w c9, "
                        + "min(d8) OVER w c10, max(d8) OVER w c11, "
                        + "min(d16) OVER w c12, max(d16) OVER w c13, "
                        + "min(d32) OVER w c14, max(d32) OVER w c15, "
                        + "min(d64) OVER w c16, max(d64) OVER w c17, "
                        + "min(d128) OVER w c18, max(d128) OVER w c19, "
                        + "min(d256) OVER w c20, max(d256) OVER w c21 "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
                Assert.assertEquals(frame, 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    assertExactFoldEqual(legacy, batch, 1, 6);
                    assertSameRowsExtremumStates(legacy, batch, frameSpecs[f][0], frameSpecs[f][1], widths);
                    fromLegacy.restoreFrom(legacy);
                    fromBatch.restoreFrom(batch);
                    final String expected = legacy.foldWithDoubleBits(7, 12);
                    for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                        Assert.assertEquals(frame, expected, other.foldWithDoubleBits(7, 12));
                    }
                    // Restored engines preserve exact bytes of their source snapshots (including untouched deque slots).
                    assertSamePartitionStates(legacy, fromLegacy);
                    assertSamePartitionStates(batch, fromBatch);
                    assertSameRowsExtremumStates(legacy, batch, frameSpecs[f][0], frameSpecs[f][1], widths);
                }
            }
        });
    }

    @Test
    public void testBoundedRowsExtremaLegacy1030NormalizationAndCorruptionGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, 1, 5), (2, 1, 9), (3, 1, 3), (4, 1, 7), (5, 1, 2)");
            drainWalQueue();
            final String sql = "SELECT ts, k, max(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) m FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding normalized = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                assertExactFoldEqual(legacy, batch, 1, 3);
                final byte[] page = KernelFolding.snapshot(legacy.plan.getWindowFactory().getWindowFunctions().getQuick(0));
                // Snapshot header: keyCount(4) + keyType(4) + partitions(8) + key(8) + len(8) = 32 bytes.
                // State payload starts at 32: loIdx(8), dequeStartIndex(8), dequeEndIndex(8), ring(2*8), deque(3*8).
                final ByteBuffer buf = ByteBuffer.wrap(page.clone()).order(ByteOrder.LITTLE_ENDIAN);
                final long dqStart = buf.getLong(32 + 8);
                final long dqEnd = buf.getLong(32 + 16);
                // Simulate legacy 10.3.0 checkpoint with unbounded dequeStartIndex (+ 30 = 10 * dequeBufferSize).
                buf.putLong(32 + 8, dqStart + 30);
                buf.putLong(32 + 16, dqEnd + 30);
                restoreRawSnapshot(normalized, buf.array());
                final String expected = legacy.foldWithDoubleBits(4, 5);
                Assert.assertEquals(expected, batch.foldWithDoubleBits(4, 5));
                Assert.assertEquals(expected, normalized.foldWithDoubleBits(4, 5));
                assertSamePartitionStates(legacy, normalized);

                // Corrupt pages must be rejected without leaking native memory.
                final long[][] corruptTriples = {
                        {-1, 0, 0},
                        {2, 0, 0},
                        {0, -1, 0},
                        {0, 2, 1},
                        {0, 0, 4},
                        {0, Long.MAX_VALUE, -1},
                };
                for (long[] triple : corruptTriples) {
                    final ByteBuffer bad = ByteBuffer.wrap(page.clone()).order(ByteOrder.LITTLE_ENDIAN);
                    bad.putLong(32, triple[0]);
                    bad.putLong(32 + 8, triple[1]);
                    bad.putLong(32 + 16, triple[2]);
                    final CairoException e = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(normalized, bad.array()));
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                }
            }
        });
    }

    @Test
    public void testBoundedRowsExtremaFullDequeStrictlyDecreasingRoundTripAndCorruptionGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG, x DOUBLE, d256 DECIMAL(76, 2)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Strictly decreasing values hit the maximum reachable deque length at rest (dequeBufferSize - 1)
            // for both hi == 0 and hi < 0, plus signed-zero eviction sequences for MAX(DOUBLE).
            execute("INSERT INTO base VALUES "
                    + "(1, 1, 1000, -0.0, 1000.00m), "
                    + "(2, 1, 900, 0.0, 900.00m), "
                    + "(3, 1, 800, -0.0, 800.00m), "
                    + "(4, 1, 700, -1.0, 700.00m), "
                    + "(5, 1, 600, -2.0, 600.00m), "
                    + "(6, 1, 500, -3.0, 500.00m), "
                    + "(7, 1, 400, -4.0, 400.00m), "
                    + "(8, 1, 300, -5.0, 300.00m), "
                    + "(9, 1, 200, -6.0, 200.00m), "
                    + "(10, 1, 100, -7.0, 100.00m)");
            drainWalQueue();

            final String[] frames = {
                    "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING",
                    "ROWS BETWEEN 3 PRECEDING AND 3 PRECEDING"
            };
            final long[][] frameSpecs = {{2, 3}, {3, 4}, {2, 2}, {4, 3}, {3, 1}};
            final int[] widths = {8, 8, 8, 8, 32, 32};
            for (int f = 0; f < frames.length; f++) {
                final String sql = "SELECT ts, k, max(v) OVER w c0, min(v) OVER w c1, max(x) OVER w c2, min(x) OVER w c3, "
                        + "max(d256) OVER w c4, min(d256) OVER w c5 "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[f] + ")";
                Assert.assertEquals(frames[f], 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    assertExactFoldEqual(legacy, batch, 1, 5);
                    assertSameRowsExtremumStates(legacy, batch, frameSpecs[f][0], frameSpecs[f][1], widths);
                    fromLegacy.restoreFrom(legacy);
                    fromBatch.restoreFrom(batch);
                    final String expected = legacy.foldWithDoubleBits(6, 10);
                    for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                        Assert.assertEquals(frames[f], expected, other.foldWithDoubleBits(6, 10));
                    }
                    assertSamePartitionStates(legacy, fromLegacy);
                    assertSamePartitionStates(batch, fromBatch);
                    assertSameRowsExtremumStates(legacy, batch, frameSpecs[f][0], frameSpecs[f][1], widths);
                }
            }

            // Adversarial corrupt ROWS extremum checkpoints (CRITICAL-1): must fail cleanly with LV_CHECKPOINT_TIMELINE_INVALID
            // and never cause an out-of-bounds native write or memory leak.
            final String hiZeroSql = "SELECT ts, k, max(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) m FROM base";
            try (KernelFolding target = new KernelFolding(hiZeroSql, QueryEngine.BATCH, null)) {
                // 1) dqEnd - dqStart == dqSize (loIdx=0, dqStart=2, dqEnd=5, bufSize=2, dqSize=3)
                assertRowsExtremumCorruptRejected(target, 0, 2, 5,
                        new long[]{Numbers.LONG_NULL, Numbers.LONG_NULL}, new long[]{100, 100, 100});
                // 2) Phantom deque entries not present in the ring (loIdx=0, dqStart=2, dqEnd=4)
                assertRowsExtremumCorruptRejected(target, 0, 2, 4,
                        new long[]{Numbers.LONG_NULL, Numbers.LONG_NULL}, new long[]{100, 100, 100});
                // 3) NULL active deque entry
                assertRowsExtremumCorruptRejected(target, 0, 0, 1,
                        new long[]{100, 50}, new long[]{Numbers.LONG_NULL, 0, 0});
                // 4) Non-monotonic active deque for MAX (50 followed by 100 violates MAX deque invariant)
                assertRowsExtremumCorruptRejected(target, 0, 0, 2,
                        new long[]{50, 100}, new long[]{50, 100, 0});
                // 5) Out-of-order subsequence (ring=[50, 100], deque=[100, 50])
                assertRowsExtremumCorruptRejected(target, 0, 0, 2,
                        new long[]{50, 100}, new long[]{100, 50, 0});
            }

            // hi < 0 (ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING): bufSize=2, dqSize=2, maxDequeAtRest=1
            final String hiNegSql = "SELECT ts, k, max(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) m FROM base";
            try (KernelFolding target = new KernelFolding(hiNegSql, QueryEngine.BATCH, null)) {
                // dqEnd - dqStart == dqSize (2 > maxDequeAtRest=1)
                assertRowsExtremumCorruptRejected(target, 0, 1, 3,
                        new long[]{100, 50}, new long[]{100, 50});
                // Active deque entry only exists in buffered tail slot ring[1], not in active slot ring[0]
                assertRowsExtremumCorruptRejected(target, 0, 0, 1,
                        new long[]{Numbers.LONG_NULL, 100}, new long[]{100, 0});
            }
        });
    }

    @Test
    public void testUnboundedLoPositionalRangeCorruptCheckpointRejectedWithoutCrash() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, 1, 10), (2, 1, 20), (3, 1, 30)");
            drainWalQueue();

            // CRITICAL-2: unbounded-lo FIRST_VALUE / NTH_VALUE (RESPECT NULLS) Positional must enforce count <= size
            // on both whole-state pages and shared ring chunks so a corrupt page cannot trigger a native null deref.
            final String[] queries = {
                    "SELECT ts, first_value(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) r FROM base",
                    "SELECT ts, nth_value(v, 2) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) r FROM base",
                    "SELECT ts, first_value(v) OVER (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ") r FROM base",
                    "SELECT ts, nth_value(v, 2) OVER (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ") r FROM base"
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                Assert.assertEquals(sql, 0, liveViewLegacyWindowCalls(sql));
                final long badFrameSize = (q % 2 == 0) ? 1 : 2;
                final long badSize = badFrameSize - 1;
                try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    // Whole-state page with frameSize > size
                    final ByteBuffer page = ByteBuffer.allocate(16 + 16 + 16 + (int) badSize * 16).order(ByteOrder.LITTLE_ENDIAN);
                    page.putInt(1).putInt(ColumnType.LONG).putLong(1);
                    page.putLong(1L).putLong(16L + badSize * 16L);
                    page.putLong(badFrameSize).putLong(badSize);
                    for (int r = 0; r < badSize; r++) {
                        page.putLong(r + 1L).putLong(10L * (r + 1));
                    }
                    final CairoException pageEx = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(batch, page.array()));
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, pageEx.getErrno());

                    // Shared ring chunk with frameSize > rowCount
                    final RingBufferCapture corruptRing = new RingBufferCapture();
                    corruptRing.putScalarState(0L, badFrameSize);
                    for (int r = 0; r < badSize; r++) {
                        corruptRing.putRow(r + 1L, 10L * (r + 1));
                    }
                    batch.plan.getWindowFactory().openForLiveViewRestore(batch.context);
                    final WindowFunction fn = batch.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                    fn.onCheckpointRestoreBegin();
                    final MapKey mk = fn.getPartitionMap().withKey();
                    mk.putLong(1L);
                    final CairoException ringEx = Assert.assertThrows(CairoException.class,
                            () -> fn.restoreCheckpointRingState(corruptRing, mk.createValue()));
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, ringEx.getErrno());
                }

                // Truncated page claiming huge size must fail with LV_CHECKPOINT_TIMELINE_INVALID before allocating native memory.
                try (LimitedTracker tracker = new LimitedTracker();
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, tracker)) {
                    batch.plan.getWindowFactory().openForLiveViewRestore(batch.context);
                    final long usedBefore = tracker.getUsed();
                    tracker.setLimit(usedBefore + 4_096);
                    final ByteBuffer truncated = ByteBuffer.allocate(16 + 16 + 16).order(ByteOrder.LITTLE_ENDIAN);
                    truncated.putInt(1).putInt(ColumnType.LONG).putLong(1);
                    truncated.putLong(1L).putLong(16L);
                    truncated.putLong(0L).putLong(500_000L);
                    final CairoException truncEx = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(batch, truncated.array()));
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, truncEx.getErrno());
                    tracker.setLimit(0);
                }
            }
        });
    }

    @Test
    public void testFirstValueIgnoreNullsUnboundedRangeLazyFallibleArgParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long sec = 1_000_000L;
            execute("INSERT INTO base VALUES "
                    + "(1, 1, '42'), "
                    + "(2, 1, 'bad_after_capture'), "
                    + "(3, 1, 'still_bad'), "
                    + "(4, 1, 'bad_after_restore'), "
                    + "(" + (sec + 1) + ", 1, 'bad_day2')");
            drainWalQueue();

            // HIGH-1: once first non-null is captured, later rows with fallible arg(0) must NOT be evaluated.
            final String[] windows = {
                    "PARTITION BY k ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE
            };
            for (String w : windows) {
                final String sql = "SELECT ts, k, "
                        + "first_value(s::DECIMAL(18,0)::LONG) IGNORE NULLS OVER w l, "
                        + "first_value(s::DECIMAL(18,2)::DOUBLE) IGNORE NULLS OVER w d, "
                        + "first_value(s::DECIMAL(38,2)) IGNORE NULLS OVER w dec "
                        + "FROM base WINDOW w AS (" + w + ")";
                Assert.assertEquals(w, 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    assertExactFoldEqual(legacy, batch, 1, 3);
                    assertSameCheckpointState(legacy, batch);
                    fromLegacy.restoreFrom(legacy);
                    fromBatch.restoreFrom(batch);
                    final String expected = legacy.foldWithDoubleBits(4, 4);
                    for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                        Assert.assertEquals(w, expected, other.foldWithDoubleBits(4, 4));
                        assertSamePartitionStates(legacy, other);
                    }
                    // Verify anchor reset via real CREATE LIVE VIEW + LiveViewRefreshJob:
                    // Bucket 0 captures '42' and skips 'bad_after_capture'; Bucket 1 resets size to 0 and faults on 'bad_day2'!
                    if (w.contains("ANCHOR")) {
                        execute("CREATE TABLE base_anc (ts TIMESTAMP, k LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        execute("INSERT INTO base_anc VALUES (1, 1, '42'), (2, 1, 'bad_after_capture'), (3, 1, 'still_bad')");
                        drainWalQueue();
                        final String lvSql = "SELECT ts, k, "
                                + "first_value(s::DECIMAL(18,0)::LONG) IGNORE NULLS OVER w l, "
                                + "first_value(s::DECIMAL(18,2)::DOUBLE) IGNORE NULLS OVER w d, "
                                + "first_value(s::DECIMAL(38,2)) IGNORE NULLS OVER w dec "
                                + "FROM base_anc WINDOW w AS (" + w + ")";
                        selectEngine(QueryEngine.LEGACY);
                        execute("CREATE LIVE VIEW lv_fv_leg FLUSH EVERY 100ms START FROM BEGINNING AS " + lvSql);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            driveRefreshToQuiescence(job);
                            assertNoRefreshFaults("lv_fv_leg");
                        }
                        selectEngine(QueryEngine.BATCH);
                        execute("CREATE LIVE VIEW lv_fv_bat FLUSH EVERY 100ms START FROM BEGINNING AS " + lvSql);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            driveRefreshToQuiescence(job);
                            assertNoRefreshFaults("lv_fv_bat");
                        }
                        assertViewsEqualBitForBit("lv_fv_leg", "lv_fv_bat");

                        // Bucket 1 row resets partition state to size=0, so both engines MUST evaluate arg(0) and fault on 'bad_day2'.
                        execute("INSERT INTO base_anc VALUES (" + (sec + 1) + ", 1, 'bad_day2')");
                        drainWalQueue();
                        selectEngine(QueryEngine.LEGACY);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            for (int tick = 0; tick < 10 && engine.getLiveViewRegistry().getViewInstance("lv_fv_leg").getRefreshFaultCount() == 0; tick++) {
                                advanceClockToNextRefreshPass();
                                drainJob(job);
                            }
                        }
                        selectEngine(QueryEngine.BATCH);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            for (int tick = 0; tick < 10 && engine.getLiveViewRegistry().getViewInstance("lv_fv_bat").getRefreshFaultCount() == 0; tick++) {
                                advanceClockToNextRefreshPass();
                                drainJob(job);
                            }
                        }
                        final var legInst = engine.getLiveViewRegistry().getViewInstance("lv_fv_leg");
                        final var batInst = engine.getLiveViewRegistry().getViewInstance("lv_fv_bat");
                        Assert.assertTrue(legInst.getRefreshFaultCount() > 0);
                        Assert.assertTrue(batInst.getRefreshFaultCount() > 0);
                        // Neither view published the faulting bucket-1 row.
                        assertViewsEqualBitForBit("lv_fv_leg", "lv_fv_bat");
                        selectEngine(QueryEngine.LEGACY);
                        assertQuery("SELECT count() FROM lv_fv_bat").noRandomAccess().expectSize().returns("count\n3\n");
                        execute("DROP LIVE VIEW lv_fv_leg");
                        execute("DROP LIVE VIEW lv_fv_bat");
                        execute("DROP TABLE base_anc");

                        // Positive control across anchor reset: Bucket 1 captures '99' then skips 'bad_day2_after_capture'!
                        execute("CREATE TABLE base_anc2 (ts TIMESTAMP, k LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        execute("INSERT INTO base_anc2 VALUES (1, 1, '42'), (2, 1, 'bad_after_capture'), "
                                + "(" + (sec + 1) + ", 1, '99'), (" + (sec + 2) + ", 1, 'bad_day2_after_capture')");
                        drainWalQueue();
                        final String lvSql2 = "SELECT ts, k, "
                                + "first_value(s::DECIMAL(18,0)::LONG) IGNORE NULLS OVER w l, "
                                + "first_value(s::DECIMAL(18,2)::DOUBLE) IGNORE NULLS OVER w d, "
                                + "first_value(s::DECIMAL(38,2)) IGNORE NULLS OVER w dec "
                                + "FROM base_anc2 WINDOW w AS (" + w + ")";
                        selectEngine(QueryEngine.LEGACY);
                        execute("CREATE LIVE VIEW lv_fv2_leg FLUSH EVERY 100ms START FROM BEGINNING AS " + lvSql2);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            driveRefreshToQuiescence(job);
                            assertNoRefreshFaults("lv_fv2_leg");
                        }
                        selectEngine(QueryEngine.BATCH);
                        execute("CREATE LIVE VIEW lv_fv2_bat FLUSH EVERY 100ms START FROM BEGINNING AS " + lvSql2);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            driveRefreshToQuiescence(job);
                            assertNoRefreshFaults("lv_fv2_bat");
                        }
                        assertViewsEqualBitForBit("lv_fv2_leg", "lv_fv2_bat");
                        selectEngine(QueryEngine.LEGACY);
                        assertQuery("SELECT ts, l FROM lv_fv2_bat ORDER BY ts").timestamp("ts").expectSize().returns(
                                "ts\tl\n"
                                        + "1970-01-01T00:00:00.000001Z\tnull\n"
                                        + "1970-01-01T00:00:00.000002Z\t42\n"
                                        + "1970-01-01T00:00:01.000001Z\tnull\n"
                                        + "1970-01-01T00:00:01.000002Z\t99\n"
                        );
                    }
                }
            }

            // Leading NULL followed by bad row BEFORE capture must fail identically on both engines.
            execute("CREATE TABLE base_null_bad (ts TIMESTAMP, k LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_null_bad VALUES (1, 1, NULL), (2, 1, 'bad_before_capture')");
            drainWalQueue();
            final String badBeforeSql = "SELECT ts, first_value(s::DECIMAL(18,0)::LONG) IGNORE NULLS OVER "
                    + "(PARTITION BY k ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) r FROM base_null_bad";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(badBeforeSql));
            try (KernelFolding legacy = new KernelFolding(badBeforeSql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(badBeforeSql, QueryEngine.BATCH, null)) {
                final ImplicitCastException expectedErr = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(1, 2));
                final ImplicitCastException actualErr = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(1, 2));
                TestUtils.assertEquals(expectedErr.getFlyweightMessage(), actualErr.getFlyweightMessage());
                TestUtils.assertContains(actualErr.getFlyweightMessage(), "bad_before_capture");
            }

            // Key-before-value error precedence when size == 0.
            execute("CREATE TABLE base_key_bad (ts TIMESTAMP, k VARCHAR, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_key_bad VALUES (1, 'bad_key', 'bad_val')");
            drainWalQueue();
            final String badKeySql = "SELECT ts, first_value(s::DECIMAL(18,0)::LONG) IGNORE NULLS OVER "
                    + "(PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) r FROM base_key_bad";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(badKeySql));
            try (KernelFolding legacy = new KernelFolding(badKeySql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(badKeySql, QueryEngine.BATCH, null)) {
                final ImplicitCastException expectedErr = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(1, 1));
                final ImplicitCastException actualErr = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(1, 1));
                TestUtils.assertEquals(expectedErr.getFlyweightMessage(), actualErr.getFlyweightMessage());
                TestUtils.assertContains(actualErr.getFlyweightMessage(), "bad_key");
            }
        });
    }

    @Test
    public void testTruncatedAndInvalidCheckpointsReturnTimelineInvalidWithoutAllocating() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, 1, 10)");
            drainWalQueue();

            // MEDIUM-1: truncated LAG checkpoint with large offset under a 4 KiB memory limit must fail with
            // LV_CHECKPOINT_TIMELINE_INVALID before allocating the 4 MiB ring slab.
            final String largeLagSql = "SELECT ts, lag(v, 500000) OVER (PARTITION BY k ORDER BY ts) r FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(largeLagSql));
            try (LimitedTracker tracker = new LimitedTracker();
                 KernelFolding batch = new KernelFolding(largeLagSql, QueryEngine.BATCH, tracker)) {
                batch.plan.getWindowFactory().openForLiveViewRestore(batch.context);
                final long usedBefore = tracker.getUsed();
                tracker.setLimit(usedBefore + 4_096);
                final ByteBuffer truncated = ByteBuffer.allocate(16 + 16 + 24).order(ByteOrder.LITTLE_ENDIAN);
                truncated.putInt(1).putInt(ColumnType.LONG).putLong(1);
                truncated.putLong(1L).putLong(24L);
                truncated.putLong(0L).putLong(1L).putLong(10L);
                final CairoException e = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(batch, truncated.array()));
                Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                tracker.setLimit(0);
            }

            // MEDIUM-1: truncated ROWS extremum checkpoint with large frame under a 4 KiB memory limit must fail with
            // LV_CHECKPOINT_TIMELINE_INVALID before allocating the 8 MiB slab.
            final String largeRowsExtSql = "SELECT ts, max(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 500000 PRECEDING AND CURRENT ROW) r FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(largeRowsExtSql));
            try (LimitedTracker tracker = new LimitedTracker();
                 KernelFolding batch = new KernelFolding(largeRowsExtSql, QueryEngine.BATCH, tracker)) {
                batch.plan.getWindowFactory().openForLiveViewRestore(batch.context);
                final long usedBefore = tracker.getUsed();
                tracker.setLimit(usedBefore + 4_096);
                final ByteBuffer truncated = ByteBuffer.allocate(16 + 16 + 32).order(ByteOrder.LITTLE_ENDIAN);
                truncated.putInt(1).putInt(ColumnType.LONG).putLong(1);
                truncated.putLong(1L).putLong(32L);
                truncated.putLong(0L).putLong(0L).putLong(0L).putLong(Numbers.LONG_NULL);
                final CairoException e = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(batch, truncated.array()));
                Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                tracker.setLimit(0);
            }

            // MEDIUM-1: truncated ROWS aggregate checkpoint must also fail with LV_CHECKPOINT_TIMELINE_INVALID before allocating.
            final String largeRowsAggSql = "SELECT ts, sum(v::DOUBLE) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 500000 PRECEDING AND CURRENT ROW) r FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(largeRowsAggSql));
            try (LimitedTracker tracker = new LimitedTracker();
                 KernelFolding batch = new KernelFolding(largeRowsAggSql, QueryEngine.BATCH, tracker)) {
                batch.plan.getWindowFactory().openForLiveViewRestore(batch.context);
                final long usedBefore = tracker.getUsed();
                tracker.setLimit(usedBefore + 4_096);
                final ByteBuffer truncated = ByteBuffer.allocate(16 + 16 + 32).order(ByteOrder.LITTLE_ENDIAN);
                truncated.putInt(1).putInt(ColumnType.LONG).putLong(1);
                truncated.putLong(1L).putLong(32L);
                truncated.putLong(0L).putLong(0L).putLong(0L).putLong(0L);
                final CairoException e = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(batch, truncated.array()));
                Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                tracker.setLimit(0);
            }
        });
    }

    @Test
    public void testDecimalAggregatesKeyBeforeValueErrorParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k VARCHAR, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, '1', '10.00'), (2, 'bad_key', 'bad_val')");
            drainWalQueue();
            // MEDIUM-2: legacy DECIMAL SUM / AVG / AVG(..., scale) always evaluate partition key before arg(0).
            final String[] queries = {
                    "SELECT ts, sum(v::DECIMAL(18,2)) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts) r FROM base",
                    "SELECT ts, avg(v::DECIMAL(18,2)) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts) r FROM base",
                    "SELECT ts, avg(v::DECIMAL(18,2), 4) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts) r FROM base",
                    "SELECT ts, sum(v::DECIMAL(18,2)) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) r FROM base",
                    "SELECT ts, avg(v::DECIMAL(18,2), 4) OVER (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) r FROM base"
            };
            for (String sql : queries) {
                Assert.assertEquals(sql, 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final ImplicitCastException expectedErr = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(1, 2));
                    final ImplicitCastException actualErr = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(1, 2));
                    TestUtils.assertEquals(expectedErr.getFlyweightMessage(), actualErr.getFlyweightMessage());
                    TestUtils.assertContains(actualErr.getFlyweightMessage(), "bad_key");
                }
            }
        });
    }

    @Test
    public void testLagAllTypesOffsetsIgnoreNullsDefaultsAnchorAndCorruptionGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base ("
                    + "ts TIMESTAMP, g SYMBOL, k LONG, i INT, s SHORT, b BYTE, ch CHAR, "
                    + "x DOUBLE, f FLOAT, dt DATE, tns TIMESTAMP_NS, "
                    + "d8 DECIMAL(2, 0), d16 DECIMAL(4, 1), d32 DECIMAL(9, 2), d64 DECIMAL(18, 2), "
                    + "def_l LONG, def_d DOUBLE"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            final long day = 86_400_000_000L;
            execute("INSERT INTO base VALUES "
                    + "(1, 'a', 10, 1, 2, 3, '1', -0.0, 1.5, 100::DATE, 1000::TIMESTAMP_NS, 1m, 1.1m, 10.10m, 100.10m, -100, -1.5), "
                    + "(2, 'a', NULL, NULL, 4, 5, '2', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, -200, -2.5), "
                    + "(3, 'b', 20, 2, 6, 7, '3', $1, 2.5, 200::DATE, 2000::TIMESTAMP_NS, 2m, 2.2m, 20.20m, 200.20m, -300, -3.5), "
                    + "(4, 'a', 30, 3, 8, 9, '4', 0.0, 3.5, 300::DATE, 3000::TIMESTAMP_NS, 3m, 3.3m, 30.30m, 300.30m, -400, -4.5), "
                    + "(5, 'a', 40, 4, 10, 11, '5', 4.5, 4.5, 400::DATE, 4000::TIMESTAMP_NS, 4m, 4.4m, 40.40m, 400.40m, -500, -5.5), "
                    + "(6, 'a', NULL, NULL, 12, 13, '6', 5.5, 5.5, 500::DATE, 5000::TIMESTAMP_NS, 5m, 5.5m, 50.50m, 500.50m, -600, -6.5), "
                    + "(7, 'a', 50, 5, 14, 15, '7', 6.5, 6.5, 600::DATE, 6000::TIMESTAMP_NS, 6m, 6.6m, 60.60m, 600.60m, -700, -7.5), "
                    // Anchor crossing on Day 2: stale ring bytes survive legacy resetPartition()!
                    + "(" + (day + 1) + ", 'a', 60, 6, 16, 17, '8', 7.5, 7.5, 700::DATE, 7000::TIMESTAMP_NS, 7m, 7.7m, 70.70m, 700.70m, -800, -8.5), "
                    + "(" + (day + 2) + ", 'a', NULL, NULL, 18, 19, '9', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, -900, -9.5), "
                    + "(" + (day + 3) + ", 'a', 70, 7, 20, 21, '0', 8.5, 8.5, 800::DATE, 8000::TIMESTAMP_NS, 8m, 8.8m, 80.80m, 800.80m, -1000, -10.5), "
                    + "(" + (day + 4) + ", 'b', 80, 8, 22, 23, '1', 9.5, 9.5, 900::DATE, 9000::TIMESTAMP_NS, 9m, 9.9m, 90.90m, 900.90m, -1100, -11.5), "
                    + "(" + (day + 5) + ", 'a', 90, 9, 24, 25, '2', 10.5, 10.5, 1000::DATE, 10000::TIMESTAMP_NS, 10m, 10.0m, 100.00m, 1000.00m, -1200, -12.5)");
            drainWalQueue();

            final String sql = "SELECT ts, g, "
                    + "lag(k, 1) OVER w c0, lag(k, 3) OVER w c1, lag(k, 3, def_l) OVER w c2, "
                    + "lag(k, 1) IGNORE NULLS OVER w c3, lag(k, 2, -99L) IGNORE NULLS OVER w c4, lag(k, 3, def_l) IGNORE NULLS OVER w c5, "
                    + "lag(i, 2) OVER w c6, lag(s, 2) OVER w c7, lag(b, 2) OVER w c8, lag(ch, 2) OVER w c9, "
                    + "lag(x, 2, def_d) OVER w c10, lag(x, 2, def_d) IGNORE NULLS OVER w c11, lag(f, 3) IGNORE NULLS OVER w c12, "
                    + "lag(dt, 2) OVER w c13, lag(dt, 2) IGNORE NULLS OVER w c14, "
                    + "lag(ts, 2) OVER w c15, lag(tns, 2, ts) IGNORE NULLS OVER w c16, "
                    + "lag(d8, 3) OVER w c17, lag(d8, 2) IGNORE NULLS OVER w c18, "
                    + "lag(d16, 3) OVER w c19, lag(d16, 2) IGNORE NULLS OVER w c20, "
                    + "lag(d32, 3) OVER w c21, lag(d32, 2) IGNORE NULLS OVER w c22, "
                    + "lag(d64, 3) OVER w c23, lag(d64, 2) IGNORE NULLS OVER w c24, "
                    + "lag(k, '2') OVER w c25 "
                    + "FROM base WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            final int[] widths = {8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 1, 1, 2, 2, 4, 4, 8, 8, 8};
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                assertExactFoldEqual(legacy, batch, 1, 7);
                assertSameLagLiveStates(legacy, batch, widths);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                // Fold right across anchor crossing and check stale ring bytes match source byte-for-byte!
                final String expectedAfterReset = legacy.foldWithDoubleBits(day + 1, day + 2);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expectedAfterReset, other.foldWithDoubleBits(day + 1, day + 2));
                }
                assertSamePartitionStates(legacy, fromLegacy);
                assertSamePartitionStates(batch, fromBatch);
                assertSameLagLiveStates(legacy, batch, widths);
                final String expectedTail = legacy.foldWithDoubleBits(day + 3, day + 5);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expectedTail, other.foldWithDoubleBits(day + 3, day + 5));
                }
                assertSamePartitionStates(legacy, fromLegacy);
                assertSamePartitionStates(batch, fromBatch);
                assertSameLagLiveStates(legacy, batch, widths);
            }

            // Corrupt LAG checkpoint guard (negative firstIdx, firstIdx >= offset, negative count)
            final String simple = "SELECT ts, lag(k, 3) OVER (PARTITION BY g ORDER BY ts) v FROM base";
            try (KernelFolding legacy = new KernelFolding(simple, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(simple, QueryEngine.BATCH, null)) {
                legacy.fold(1, 3);
                final byte[] page = KernelFolding.snapshot(legacy.plan.getWindowFactory().getWindowFunctions().getQuick(0));
                final int stateOffset = findFirstPartitionStateOffset(page);
                for (long[] badPair : new long[][]{{-1, 0}, {3, 0}, {0, -1}}) {
                    final ByteBuffer bad = ByteBuffer.wrap(page.clone()).order(ByteOrder.LITTLE_ENDIAN);
                    bad.putLong(stateOffset, badPair[0]);
                    bad.putLong(stateOffset + 8, badPair[1]);
                    final CairoException e = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(batch, bad.array()));
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                }
            }
        });
    }

    @Test
    public void testLagFallibleDefaultWithOffsetGreaterThanOneAndIgnoreNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES "
                    + "(1, 1, NULL, '10'), "
                    + "(2, 1, 100, 'bad_row2'), "
                    + "(3, 1, 200, 'bad_row3'), "
                    + "(4, 1, 300, 'bad_row4')");
            drainWalQueue();
            // With offset=2 IGNORE NULLS:
            //   row 1: count=0 < 2 -> default '10' -> 10, v=NULL skipped (count=0)
            //   row 2: count=0 < 2 -> default 'bad_row2' -> THROWS!
            final String sql = "SELECT ts, lag(v, 2, txt::DECIMAL(18,0)::LONG) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts) r FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                final ImplicitCastException expected = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(1, 4));
                final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(1, 4));
                TestUtils.assertEquals(expected.getFlyweightMessage(), actual.getFlyweightMessage());
                TestUtils.assertContains(actual.getFlyweightMessage(), "bad_row2");
            }
            // When the ring already holds offset non-nulls, later bad defaults are never evaluated.
            execute("CREATE TABLE base2 (ts TIMESTAMP, k LONG, v LONG, txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base2 VALUES (1, 1, 100, '1'), (2, 1, 200, '2'), (3, 1, 300, 'bad_row3')");
            drainWalQueue();
            final String sql2 = "SELECT ts, lag(v, 2, txt::DECIMAL(18,0)::LONG) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts) r FROM base2";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql2));
            try (KernelFolding legacy = new KernelFolding(sql2, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql2, QueryEngine.BATCH, null)) {
                assertExactFoldEqual(legacy, batch, 1, 3);
                assertSameCheckpointState(legacy, batch);
            }
        });
    }

    @Test
    public void testFirstValueIgnoreNullsAnchoredExcludedRangeAndRingCheckpoints() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base ("
                    + "ts TIMESTAMP, k LONG, v_long LONG, v_dbl DOUBLE, v_date DATE, v_ts TIMESTAMP, v_tns TIMESTAMP_NS, "
                    + "d8 DECIMAL(2, 0), d16 DECIMAL(4, 1), d32 DECIMAL(9, 2), d64 DECIMAL(18, 2), "
                    + "d128 DECIMAL(38, 2), d256 DECIMAL(76, 2)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            final long sec = 1_000_000L;
            execute("INSERT INTO base VALUES "
                    // Bucket 0: leading NULLs, two non-NULLs at same ts=2, then ts=3 (> ts=2 -> becomes eligible)
                    + "(1, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
                    + "(2, 1, 41, -0.0, 10::DATE, 100::TIMESTAMP, 1000::TIMESTAMP_NS, 4m, 4.1m, 41.00m, 410.00m, 4100.00m, 41000.00m), "
                    + "(2, 1, 99, 9.0, 99::DATE, 999::TIMESTAMP, 9999::TIMESTAMP_NS, 9m, 9.9m, 99.00m, 990.00m, 9900.00m, 99000.00m), "
                    + "(2, 2, NULL, $1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
                    + "(3, 1, 55, 5.5, 55::DATE, 550::TIMESTAMP, 5500::TIMESTAMP_NS, 5m, 5.5m, 55.00m, 550.00m, 5500.00m, 55000.00m), "
                    + "(4, 1, 77, 7.7, 77::DATE, 770::TIMESTAMP, 7700::TIMESTAMP_NS, 7m, 7.7m, 77.00m, 770.00m, 7700.00m, 77000.00m), "
                    // Bucket 1 (anchor reset): NULL first, then non-NULL at sec+2, eligible at sec+5
                    + "(" + (sec + 1) + ", 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), "
                    + "(" + (sec + 2) + ", 1, 88, 8.8, 88::DATE, 880::TIMESTAMP, 8800::TIMESTAMP_NS, 8m, 8.8m, 88.00m, 880.00m, 8800.00m, 88000.00m), "
                    + "(" + (sec + 5) + ", 1, 12, 1.2, 12::DATE, 120::TIMESTAMP, 1200::TIMESTAMP_NS, 1m, 1.2m, 12.00m, 120.00m, 1200.00m, 12000.00m), "
                    + "(" + (sec + 6) + ", 2, 33, 3.3, 33::DATE, 330::TIMESTAMP, 3300::TIMESTAMP_NS, 3m, 3.3m, 33.00m, 330.00m, 3300.00m, 33000.00m), "
                    + "(" + (sec + 7) + ", 2, 44, 4.4, 44::DATE, 440::TIMESTAMP, 4400::TIMESTAMP_NS, 4m, 4.4m, 44.00m, 440.00m, 4400.00m, 44000.00m)");
            drainWalQueue();

            final String sql = "SELECT ts, k, "
                    + "first_value(v_long) IGNORE NULLS OVER w c0, "
                    + "first_value(v_dbl) IGNORE NULLS OVER w c1, "
                    + "first_value(v_date) IGNORE NULLS OVER w c2, "
                    + "first_value(v_ts) IGNORE NULLS OVER w c3, "
                    + "first_value(v_tns) IGNORE NULLS OVER w c4, "
                    + "first_value(d8) IGNORE NULLS OVER w c5, "
                    + "first_value(d16) IGNORE NULLS OVER w c6, "
                    + "first_value(d32) IGNORE NULLS OVER w c7, "
                    + "first_value(d64) IGNORE NULLS OVER w c8, "
                    + "first_value(d128) IGNORE NULLS OVER w c9, "
                    + "first_value(d256) IGNORE NULLS OVER w c10, "
                    + "first_value(NULL::DOUBLE) IGNORE NULLS OVER w c11 "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacyPage = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatchPage = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacyRing = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatchRing = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                // Fold up to ts=2 (captured 1 row, still pending eligibility)
                assertExactFoldEqual(legacy, batch, 1, 2);
                assertSameCheckpointState(legacy, batch);
                assertSameRingHeaders(legacy, batch, 1L);
                assertSameRingHeaders(legacy, batch, 2L);

                // Fold to ts=3 (eligible! firstIdx=1 in legacy; still 1 row in ring)
                assertExactFoldEqual(legacy, batch, 3, 3);
                assertSameCheckpointState(legacy, batch);
                assertSameRingHeaders(legacy, batch, 1L);

                // Restore bidirectionally via BOTH whole-state pages AND shared ring chunks
                fromLegacyPage.restoreFrom(legacy);
                fromBatchPage.restoreFrom(batch);
                restoreAllRings(legacy, fromLegacyRing, 1L, 2L);
                restoreAllRings(batch, fromBatchRing, 1L, 2L);

                final String expectedTail = legacy.foldWithDoubleBits(4, sec + 7);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacyPage, fromBatchPage, fromLegacyRing, fromBatchRing}) {
                    Assert.assertEquals(expectedTail, other.foldWithDoubleBits(4, sec + 7));
                    assertSamePartitionStates(legacy, other);
                }
            }
        });
    }

    @Test
    public void testUnboundedPrecedingToMPrecedingRangeAndRowsParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG, x DOUBLE, d32 DECIMAL(9, 2), d64 DECIMAL(18, 2)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES "
                    + "(1, 1, NULL, NULL, NULL, NULL), "
                    + "(2, 1, 10, 1.5, 1.50m, 10.50m), "
                    + "(3, 1, 20, 2.5, 2.50m, 20.50m), "
                    + "(5, 1, 30, NULL, NULL, NULL), "
                    + "(6, 1, 40, 3.5, 3.50m, 30.50m), "
                    + "(9, 1, 50, 4.5, 4.50m, 40.50m), "
                    + "(12, 1, 60, 5.5, 5.50m, 50.50m), "
                    + "(15, 1, 70, 6.5, 6.50m, 60.50m)");
            drainWalQueue();

            final String rangeSql = "SELECT ts, k, "
                    + "count(*) OVER w c0, count(x) OVER w c1, sum(x) OVER w c2, avg(x) OVER w c3, "
                    + "sum(d32) OVER w c4, avg(d64) OVER w c5, avg(d64, 4) OVER w c6, "
                    + "first_value(v) OVER w c7, first_value(v) IGNORE NULLS OVER w c8, "
                    + "last_value(v) OVER w c9, last_value(v) IGNORE NULLS OVER w c10, nth_value(v, 2) OVER w c11 "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(rangeSql));
            try (KernelFolding legacy = new KernelFolding(rangeSql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(rangeSql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(rangeSql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(rangeSql, QueryEngine.LEGACY, null)) {
                assertExactFoldEqual(legacy, batch, 1, 6);
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.foldWithDoubleBits(9, 15);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.foldWithDoubleBits(9, 15));
                    assertSamePartitionStates(legacy, other);
                }
            }

            // ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING: count exceeds capacity (bufferSize=2) before restore!
            final String rowsSql = "SELECT ts, k, "
                    + "count(*) OVER w c0, count(x) OVER w c1, sum(x) OVER w c2, avg(x) OVER w c3, ksum(x) OVER w c4, "
                    + "sum(d32) OVER w c5, avg(d64) OVER w c6, avg(d64, 4) OVER w c7, last_value(v) OVER w c8 "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(rowsSql));
            try (KernelFolding legacy = new KernelFolding(rowsSql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(rowsSql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(rowsSql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(rowsSql, QueryEngine.LEGACY, null)) {
                assertExactFoldEqual(legacy, batch, 1, 9);
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.foldWithDoubleBits(12, 15);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.foldWithDoubleBits(12, 15));
                    assertSamePartitionStates(legacy, other);
                }
            }
        });
    }

    @Test
    public void testEndToEndLiveViewSeedIncrementalO3AndCrossEngineRestart() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base ("
                    + "ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, d32 DECIMAL(9, 2), d128 DECIMAL(38, 2)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long day = 86_400_000_000L;
            execute("INSERT INTO base VALUES "
                    + "(1000, 'a', NULL, NULL, NULL, NULL), "
                    + "(1500, 'c', NULL, NULL, NULL, NULL), "
                    + "(2000, 'a', 10, -0.0, 1.50m, 10.50m), "
                    + "(3000, 'b', NULL, NULL, NULL, NULL), "
                    + "(4000, 'a', 30, 0.0, 3.50m, 30.50m), "
                    + "(5000, 'a', 20, 2.5, 2.50m, 20.50m), "
                    + "(6000, 'b', 7, -1.0, -1.00m, -10.00m)");
            drainWalQueue();

            // Verify w_anc + w_rows view routes 100% on batch kernels (only one anchored window per view per LiveViewWindowRules).
            final String view1Sql = "SELECT ts, g, "
                    + "min(k) OVER w_anc min_k, max(x) OVER w_anc max_x, sum(x) OVER w_anc sum_x, "
                    + "lag(k, 2, -1L) IGNORE NULLS OVER w_anc lag_k, lag(d32, 2) OVER w_anc lag_d32, "
                    + "min(k) OVER w_rows min_rows_k, max(x) OVER w_rows max_rows_x, max(d128) OVER w_rows max_rows_d128 "
                    + "FROM base "
                    + "WINDOW w_anc AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts)), "
                    + "w_rows AS (PARTITION BY g ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING)";
            final String view2Sql = "SELECT ts, g, "
                    + "count(*) OVER w cnt_all, count(x) OVER w cnt_x, sum(x) OVER w sum_x, avg(x) OVER w avg_x, "
                    + "sum(d32) OVER w sum_d32, avg(d128, 4) OVER w avg_d128, "
                    + "first_value(k) OVER w first_all_k, first_value(k) IGNORE NULLS OVER w first_k, "
                    + "first_value(x) IGNORE NULLS OVER w first_x, first_value(d128) IGNORE NULLS OVER w first_d128, "
                    + "nth_value(k, 2) OVER w nth_k, last_value(k) OVER w last_all_k, last_value(k) IGNORE NULLS OVER w last_k "
                    + "FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW "
                    + "ANCHOR EXPRESSION timestamp_floor('1d', ts))";
            final String view3Sql = "SELECT ts, g, "
                    + "last_value(k) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) last_unb_k, "
                    + "max(k) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) max_hi0_k, "
                    + "min(x) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) min_hi0_x "
                    + "FROM base";

            Assert.assertEquals(0, liveViewLegacyWindowCalls(view1Sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls(view2Sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls(view3Sql));

            // Create pairs of live views: one set starts on LEGACY (lv*_leg), one set starts on BATCH (lv*_bat).
            selectEngine(QueryEngine.LEGACY);
            execute("CREATE LIVE VIEW lv1_leg FLUSH EVERY 100ms START FROM BEGINNING AS " + view1Sql);
            execute("CREATE LIVE VIEW lv2_leg FLUSH EVERY 100ms START FROM BEGINNING AS " + view2Sql);
            execute("CREATE LIVE VIEW lv3_leg FLUSH EVERY 100ms START FROM BEGINNING AS " + view3Sql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv1_leg");
                assertNoRefreshFaults("lv2_leg");
                assertNoRefreshFaults("lv3_leg");
            }

            selectEngine(QueryEngine.BATCH);
            execute("CREATE LIVE VIEW lv1_bat FLUSH EVERY 100ms START FROM BEGINNING AS " + view1Sql);
            execute("CREATE LIVE VIEW lv2_bat FLUSH EVERY 100ms START FROM BEGINNING AS " + view2Sql);
            execute("CREATE LIVE VIEW lv3_bat FLUSH EVERY 100ms START FROM BEGINNING AS " + view3Sql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv1_bat");
                assertNoRefreshFaults("lv2_bat");
                assertNoRefreshFaults("lv3_bat");
            }

            assertViewsEqualBitForBit("lv1_leg", "lv1_bat");
            assertViewsEqualBitForBit("lv2_leg", "lv2_bat");
            assertViewsEqualBitForBit("lv3_leg", "lv3_bat");

            // Swap engines across restart: lv*_leg (written by LEGACY) now restore & refresh on BATCH,
            // while lv*_bat (written by BATCH) now restore & refresh on LEGACY!
            // Insert incremental Day 2 rows (anchor crossing) + an out-of-order Day 1 row (O3 repair)!
            execute("INSERT INTO base VALUES "
                    + "(2500, 'a', 5, 1.25, 0.50m, 5.50m), "
                    + "(" + (day + 1000) + ", 'a', NULL, NULL, NULL, NULL), "
                    + "(" + (day + 1500) + ", 'c', NULL, NULL, NULL, NULL), "
                    + "(" + (day + 2000) + ", 'a', 40, -0.5, 4.00m, 40.00m), "
                    + "(" + (day + 3000) + ", 'a', 15, 3.0, 1.50m, 15.00m), "
                    + "(" + (day + 4000) + ", 'b', 99, 9.0, 9.90m, 99.90m)");
            drainWalQueue();

            // Restart with BATCH running all views (including checkpoints persisted by LEGACY)
            selectEngine(QueryEngine.BATCH);
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv1_leg");
                assertNoRefreshFaults("lv2_leg");
                assertNoRefreshFaults("lv3_leg");
                assertNoRefreshFaults("lv1_bat");
                assertNoRefreshFaults("lv2_bat");
                assertNoRefreshFaults("lv3_bat");
            }
            assertViewsEqualBitForBit("lv1_leg", "lv1_bat");
            assertViewsEqualBitForBit("lv2_leg", "lv2_bat");
            assertViewsEqualBitForBit("lv3_leg", "lv3_bat");

            // Now restart with LEGACY restoring checkpoints persisted by BATCH, then insert another incremental WAL commit!
            execute("INSERT INTO base VALUES "
                    + "(" + (day + 5000) + ", 'a', 60, 0.0, 6.00m, 60.00m), "
                    + "(" + (day + 5500) + ", 'c', 12, -3.5, 1.20m, 12.00m), "
                    + "(" + (day + 6000) + ", 'b', 50, -2.0, 5.00m, 50.00m)");
            drainWalQueue();

            selectEngine(QueryEngine.LEGACY);
            restartLiveViews();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv1_leg");
                assertNoRefreshFaults("lv2_leg");
                assertNoRefreshFaults("lv3_leg");
                assertNoRefreshFaults("lv1_bat");
                assertNoRefreshFaults("lv2_bat");
                assertNoRefreshFaults("lv3_bat");
            }
            assertViewsEqualBitForBit("lv1_leg", "lv1_bat");
            assertViewsEqualBitForBit("lv2_leg", "lv2_bat");
            assertViewsEqualBitForBit("lv3_leg", "lv3_bat");
        });
    }

    @Test
    public void testZeroPerRowHeapAllocationsAndMemoryLimitFaultSafety() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG, x DOUBLE, d32 DECIMAL(9, 2)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final StringBuilder insert = new StringBuilder("INSERT INTO base VALUES ");
            for (int i = 1; i <= 40; i++) {
                if (i > 1) {
                    insert.append(", ");
                }
                insert.append('(').append(i * 1000L).append(", ").append(i % 4).append(", ")
                        .append(i % 5 == 0 ? "NULL" : Long.toString(i * 7L)).append(", ")
                        .append(i % 6 == 0 ? "NULL" : Double.toString(i * 0.5)).append(", ")
                        .append(i % 7 == 0 ? "NULL" : i + ".25m").append(')');
            }
            execute(insert.toString());
            drainWalQueue();

            final String[] queries = {
                    "SELECT ts, min(v) OVER w a, max(x) OVER w b FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))",
                    "SELECT ts, min(v) OVER w a, max(x) OVER w b, max(d32) OVER w c FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING)",
                    "SELECT ts, lag(v, 3, -1L) IGNORE NULLS OVER w a, lag(d32, 3) OVER w b FROM base WINDOW w AS (PARTITION BY k ORDER BY ts)",
                    "SELECT ts, first_value(v) IGNORE NULLS OVER w a FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")"
            };
            final com.sun.management.ThreadMXBean threadBean = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
            for (String sql : queries) {
                Assert.assertEquals(sql, 0, liveViewLegacyWindowCalls(sql));
                try (LimitedTracker tracker = new LimitedTracker();
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, tracker)) {
                    // Warm up partitions (keys 0..3), output buffers (20 rows), and JIT
                    batch.fold(1_000L, 20_000L);
                    final long nativeBefore = tracker.getUsed();
                    final long heapBytes = heapAllocationsOfFold(batch, threadBean, 21_000L, 40_000L, 20);
                    Assert.assertEquals("unexpected heap allocation in steady-state fold for " + sql, 0, heapBytes);
                    Assert.assertEquals("unexpected native memory growth in steady-state fold for " + sql, nativeBefore, tracker.getUsed());
                }
            }

            // Tight MemoryTracker limit must fail cleanly with zero native leak.
            final String tightSql = "SELECT ts, max(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1024 PRECEDING AND CURRENT ROW) m, "
                    + "lag(v, 1024) OVER (PARTITION BY k ORDER BY ts) l FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(tightSql));
            try (LimitedTracker tracker = new LimitedTracker()) {
                tracker.setLimit(4_096);
                try (KernelFolding batch = new KernelFolding(tightSql, QueryEngine.BATCH, tracker)) {
                    Assert.assertThrows(CairoException.class, () -> batch.fold(1_000L, 40_000L));
                }
            }
        });
    }

    @Test
    public void testFrontierSweepCompactionAndRelocationParity() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 2048);
            execute("CREATE TABLE base ("
                    + "ts TIMESTAMP, k LONG, v LONG, x DOUBLE, d8 DECIMAL(2, 0), d64 DECIMAL(18, 2), d256 DECIMAL(76, 2)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT (x * 1_000_000)::TIMESTAMP, x % 101, "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE x * 13 - 500 END, "
                    + "CASE WHEN x % 11 = 0 THEN NULL WHEN x % 17 = 0 THEN -0.0 ELSE (x % 37) * 0.25 - 4.0 END, "
                    + "CASE WHEN x % 9 = 0 THEN NULL ELSE ((x % 19) - 9)::DECIMAL(2, 0) END, "
                    + "CASE WHEN x % 5 = 0 THEN NULL ELSE (x * 1.25)::DECIMAL(18, 2) END, "
                    + "CASE WHEN x % 13 = 0 THEN NULL ELSE (x * 100.5)::DECIMAL(76, 2) END "
                    + "FROM long_sequence(3_000)");
            drainWalQueue();

            // Running LONG/DOUBLE extrema prune expired keys and reclaim native memory.
            assertSweepParity("SELECT ts, k, min(v) OVER w a, max(v) OVER w b, min(x) OVER w c, max(x) OVER w d "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))", 29, true);

            // Anchored excluded RANGE FIRST_VALUE IGNORE NULLS prunes expired keys and reclaims ring memory.
            assertSweepParity("SELECT ts, k, first_value(v) IGNORE NULLS OVER w a, first_value(x) IGNORE NULLS OVER w b, "
                    + "first_value(d256) IGNORE NULLS OVER w c "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")", 29, true);

            // Multi-slot LAG with IGNORE NULLS and DECIMAL64 retains expired keys across sweeps just like legacy.
            assertSweepParity("SELECT ts, k, lag(v, 3, -1L) IGNORE NULLS OVER w a, lag(d64, 3) OVER w b "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))", 3, false);

            // Bounded ROWS extremum relocates its single contiguous ring+deque slab across sweeps without dangling pointers.
            assertSweepParity("SELECT ts, k, min(v) OVER w a, max(x) OVER w b, min(d8) OVER w c, max(d256) OVER w d "
                            + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING)", 1, false,
                    new long[]{4, 4}, new int[]{8, 8, 1, 32});
        });
    }

    private void assertSweepParity(String sql, int survivorStride, boolean isMemoryReclaimExpected) throws SqlException {
        assertSweepParity(sql, survivorStride, isMemoryReclaimExpected, null, null);
    }

    private void assertSweepParity(
            String sql,
            int survivorStride,
            boolean isMemoryReclaimExpected,
            @Nullable long[] rowsExtremumSpec,
            @Nullable int[] rowsExtremumWidths
    ) throws SqlException {
        Assert.assertEquals(sql, 0, liveViewLegacyWindowCalls(sql));
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        keyTypes.add(ColumnType.LONG);
        final ArrayColumnTypes anchorTypes = new ArrayColumnTypes();
        anchorTypes.add(ColumnType.LONG);
        anchorTypes.add(ColumnType.LONG);
        final ListColumnFilter keyColumn = new ListColumnFilter();
        keyColumn.add(2);
        final RecordSink survivorKeys = RecordSinkFactory.getInstance(configuration, new BytecodeAssembler(), anchorTypes, keyColumn);
        try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
             KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
             Map survivors = MapFactory.createUnorderedMap(configuration, keyTypes, new SingleColumnType(ColumnType.LONG))) {
            assertExactFoldEqual(legacy, batch, 1, 1_000_000_000L);
            for (long k = 0; k < 101; k += survivorStride) {
                final MapKey key = survivors.withKey();
                key.putLong(k);
                key.createValue().putLong(0, 0);
            }
            for (int sweep = 0; sweep < 2; sweep++) {
                final ObjList<WindowFunction> legacyFns = legacy.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < legacyFns.size(); i++) {
                    legacyFns.getQuick(i).retainPartitions(survivors, survivorKeys, false);
                }
                final long before = isMemoryReclaimExpected ? Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) : 0;
                final ObjList<WindowFunction> batchFns = batch.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < batchFns.size(); i++) {
                    batchFns.getQuick(i).retainPartitions(survivors, survivorKeys, false);
                }
                if (isMemoryReclaimExpected) {
                    final long after = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                    Assert.assertTrue("expected native memory reclaim before=" + before + ", after=" + after, after < before);
                }
                if (rowsExtremumSpec != null) {
                    assertSameRowsExtremumStates(legacy, batch, rowsExtremumSpec[0], rowsExtremumSpec[1], rowsExtremumWidths);
                } else {
                    assertSamePartitionStates(legacy, batch);
                }
                final long lo = 1_000_000_001L + sweep * 1_000_000_000L;
                assertExactFoldEqual(legacy, batch, lo, lo + 999_999_999L);
                if (rowsExtremumSpec != null) {
                    assertSameRowsExtremumStates(legacy, batch, rowsExtremumSpec[0], rowsExtremumSpec[1], rowsExtremumWidths);
                } else {
                    assertSamePartitionStates(legacy, batch);
                }
            }
        }
    }

    private static long heapAllocationsOfFold(KernelFolding folding, com.sun.management.ThreadMXBean bean, long lo, long hi, long expectedRows)
            throws SqlException {
        try (RecordCursor base = openRange(folding.plan, folding.context, lo, hi);
             RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(folding.plan.wrapWindowInput(base, folding.context), folding.context)) {
            final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
            final long heapBefore = bean.getCurrentThreadAllocatedBytes();
            long rows = 0;
            while (out.hasNext()) {
                rows++;
            }
            final long heapBytes = bean.getCurrentThreadAllocatedBytes() - heapBefore;
            Assert.assertEquals(expectedRows, rows);
            return heapBytes;
        }
    }

    /**
     * Compares bounded ROWS extremum checkpoints ignoring unwritten legacy malloc padding in unused deque slots.
     */
    private static void assertSameRowsExtremumStates(KernelFolding expected, KernelFolding actual, long bufferSize, long dequeBufferSize, int[] widths) {
        final ObjList<WindowFunction> expectedFunctions = expected.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> actualFunctions = actual.plan.getWindowFactory().getWindowFunctions();
        Assert.assertEquals(expectedFunctions.size(), actualFunctions.size());
        for (int i = 0; i < expectedFunctions.size(); i++) {
            Assert.assertEquals(expectedFunctions.getQuick(i).checkpointStateFormatVersion(), actualFunctions.getQuick(i).checkpointStateFormatVersion());
            Assert.assertArrayEquals(expectedFunctions.getQuick(i).checkpointFunctionIdentity().getEncoded(),
                    actualFunctions.getQuick(i).checkpointFunctionIdentity().getEncoded());
            Assert.assertEquals("function " + i,
                    canonicalRowsExtremumStates(expectedFunctions.getQuick(i), bufferSize, dequeBufferSize, widths[i]),
                    canonicalRowsExtremumStates(actualFunctions.getQuick(i), bufferSize, dequeBufferSize, widths[i]));
        }
    }

    private static String canonicalRowsExtremumStates(WindowFunction function, long bufferSize, long dequeBufferSize, int width) {
        final ByteBuffer payload = ByteBuffer.wrap(KernelFolding.snapshot(function)).order(ByteOrder.LITTLE_ENDIAN);
        final int keyCount = payload.getInt();
        final IntList keyTypes = new IntList();
        for (int i = 0; i < keyCount; i++) {
            keyTypes.add(payload.getInt());
        }
        final StringBuilder header = new StringBuilder("keys ").append(keyTypes).append(", partitions ").append(payload.getLong()).append('\n');
        final List<String> partitions = new ArrayList<>();
        while (payload.hasRemaining()) {
            final int keyStart = payload.position();
            for (int i = 0; i < keyCount; i++) {
                if (ColumnType.tagOf(keyTypes.getQuick(i)) == ColumnType.STRING) {
                    final int length = payload.getInt();
                    payload.position(payload.position() + Math.max(length, 0) * Character.BYTES);
                } else {
                    payload.position(payload.position() + ColumnType.sizeOf(keyTypes.getQuick(i)));
                }
            }
            final byte[] keyBytes = Arrays.copyOfRange(payload.array(), keyStart, payload.position());
            final long pageLength = payload.getLong();
            final int pageStart = payload.position();
            final long loIdx = payload.getLong();
            final long dqStart = payload.getLong();
            final long dqEnd = payload.getLong();
            final int ringBytes = (int) (bufferSize * width);
            final byte[] ring = new byte[ringBytes];
            payload.get(ring);
            final int dqStartPos = payload.position();
            final int dqSize = (int) (dqEnd - dqStart);
            final byte[] liveDeque = new byte[dqSize * width];
            for (int d = 0; d < dqSize; d++) {
                final int slot = (int) ((dqStart + d) % dequeBufferSize);
                System.arraycopy(payload.array(), dqStartPos + slot * width, liveDeque, d * width, width);
            }
            payload.position(pageStart + (int) pageLength);
            partitions.add(Arrays.toString(keyBytes) + ":" + loIdx + ":" + dqStart + ":" + dqEnd + ":"
                    + Arrays.toString(ring) + ":" + Arrays.toString(liveDeque));
        }
        Collections.sort(partitions);
        return header + String.join("\n", partitions);
    }

    /**
     * Compares LAG checkpoints ignoring unwritten legacy malloc padding in ring bytes beyond {@code min(count, offset) * width}.
     */
    private static void assertSameLagLiveStates(KernelFolding expected, KernelFolding actual, int[] widths) {
        final ObjList<WindowFunction> expectedFunctions = expected.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> actualFunctions = actual.plan.getWindowFactory().getWindowFunctions();
        Assert.assertEquals(expectedFunctions.size(), actualFunctions.size());
        for (int i = 0; i < expectedFunctions.size(); i++) {
            Assert.assertEquals(expectedFunctions.getQuick(i).checkpointStateFormatVersion(), actualFunctions.getQuick(i).checkpointStateFormatVersion());
            Assert.assertArrayEquals(expectedFunctions.getQuick(i).checkpointFunctionIdentity().getEncoded(),
                    actualFunctions.getQuick(i).checkpointFunctionIdentity().getEncoded());
            Assert.assertEquals("function " + i,
                    canonicalLagStates(expectedFunctions.getQuick(i), widths[i]),
                    canonicalLagStates(actualFunctions.getQuick(i), widths[i]));
        }
    }

    private static String canonicalLagStates(WindowFunction function, int width) {
        final ByteBuffer payload = ByteBuffer.wrap(KernelFolding.snapshot(function)).order(ByteOrder.LITTLE_ENDIAN);
        final int keyCount = payload.getInt();
        final IntList keyTypes = new IntList();
        for (int i = 0; i < keyCount; i++) {
            keyTypes.add(payload.getInt());
        }
        final StringBuilder header = new StringBuilder("keys ").append(keyTypes).append(", partitions ").append(payload.getLong()).append('\n');
        final List<String> partitions = new ArrayList<>();
        while (payload.hasRemaining()) {
            final int keyStart = payload.position();
            for (int i = 0; i < keyCount; i++) {
                if (ColumnType.tagOf(keyTypes.getQuick(i)) == ColumnType.STRING) {
                    final int length = payload.getInt();
                    payload.position(payload.position() + Math.max(length, 0) * Character.BYTES);
                } else {
                    payload.position(payload.position() + ColumnType.sizeOf(keyTypes.getQuick(i)));
                }
            }
            final byte[] keyBytes = Arrays.copyOfRange(payload.array(), keyStart, payload.position());
            final long pageLength = payload.getLong();
            final int pageStart = payload.position();
            final long firstIdx = payload.getLong();
            final long count = payload.getLong();
            final int offset = (int) ((pageLength - 2 * Long.BYTES) / Long.BYTES);
            final int filledBytes = (int) Math.min(count, offset) * width;
            final byte[] live = Arrays.copyOfRange(payload.array(), pageStart + 2 * Long.BYTES, pageStart + 2 * Long.BYTES + filledBytes);
            payload.position(pageStart + (int) pageLength);
            partitions.add(Arrays.toString(keyBytes) + ":" + firstIdx + ":" + count + ":" + offset + ":" + Arrays.toString(live));
        }
        Collections.sort(partitions);
        return header + String.join("\n", partitions);
    }

    private static void assertRowsExtremumCorruptRejected(
            KernelFolding target,
            long loIdx,
            long dqStart,
            long dqEnd,
            long[] ring,
            long[] deque
    ) {
        final int stateBytes = (3 + ring.length + deque.length) * Long.BYTES;
        final ByteBuffer page = ByteBuffer.allocate(16 + 16 + stateBytes).order(ByteOrder.LITTLE_ENDIAN);
        page.putInt(1).putInt(ColumnType.LONG).putLong(1);
        page.putLong(1L).putLong(stateBytes);
        page.putLong(loIdx).putLong(dqStart).putLong(dqEnd);
        for (long v : ring) {
            page.putLong(v);
        }
        for (long v : deque) {
            page.putLong(v);
        }
        final CairoException e = Assert.assertThrows(CairoException.class, () -> restoreRawSnapshot(target, page.array()));
        Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
    }

    private static void assertExactFoldEqual(KernelFolding expected, KernelFolding actual, long lo, long hi) throws SqlException {
        Assert.assertEquals(expected.foldWithDoubleBits(lo, hi), actual.foldWithDoubleBits(lo, hi));
    }

    private static void assertSameCheckpointState(KernelFolding expected, KernelFolding actual) {
        final ObjList<WindowFunction> expectedFunctions = expected.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> actualFunctions = actual.plan.getWindowFactory().getWindowFunctions();
        Assert.assertEquals(expectedFunctions.size(), actualFunctions.size());
        for (int i = 0; i < expectedFunctions.size(); i++) {
            Assert.assertEquals(expectedFunctions.getQuick(i).checkpointStateFormatVersion(), actualFunctions.getQuick(i).checkpointStateFormatVersion());
            Assert.assertArrayEquals(expectedFunctions.getQuick(i).checkpointFunctionIdentity().getEncoded(),
                    actualFunctions.getQuick(i).checkpointFunctionIdentity().getEncoded());
            Assert.assertArrayEquals("function " + i, KernelFolding.snapshot(expectedFunctions.getQuick(i)),
                    KernelFolding.snapshot(actualFunctions.getQuick(i)));
        }
    }

    private static void assertSamePartitionStates(KernelFolding expected, KernelFolding actual) {
        final ObjList<WindowFunction> expectedFunctions = expected.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> actualFunctions = actual.plan.getWindowFactory().getWindowFunctions();
        Assert.assertEquals(expectedFunctions.size(), actualFunctions.size());
        for (int i = 0; i < expectedFunctions.size(); i++) {
            Assert.assertEquals("function " + i, partitionStates(expectedFunctions.getQuick(i)), partitionStates(actualFunctions.getQuick(i)));
        }
    }

    private static int findFirstPartitionStateOffset(byte[] snapshot) {
        final ByteBuffer buf = ByteBuffer.wrap(snapshot).order(ByteOrder.LITTLE_ENDIAN);
        final int keyCount = buf.getInt();
        final IntList keyTypes = new IntList();
        for (int i = 0; i < keyCount; i++) {
            keyTypes.add(buf.getInt());
        }
        buf.getLong(); // partitions
        for (int i = 0; i < keyCount; i++) {
            if (ColumnType.tagOf(keyTypes.getQuick(i)) == ColumnType.STRING) {
                final int len = buf.getInt();
                buf.position(buf.position() + Math.max(len, 0) * Character.BYTES);
            } else {
                buf.position(buf.position() + ColumnType.sizeOf(keyTypes.getQuick(i)));
            }
        }
        buf.getLong(); // stateLen
        return buf.position();
    }

    private static RecordCursor openRange(LiveViewCompiledPlan plan, SqlExecutionContext context, long lo, long hi) throws SqlException {
        return plan.getWindowFactory() instanceof BatchLiveViewWindowFactory batch
                ? batch.openAppliedInput(plan, context, lo, hi)
                : plan.getPageFrameFactory().getCursorInTimestampRange(context, lo, hi);
    }

    private static String partitionStates(WindowFunction function) {
        final ByteBuffer payload = ByteBuffer.wrap(KernelFolding.snapshot(function)).order(ByteOrder.LITTLE_ENDIAN);
        final int keyCount = payload.getInt();
        final IntList keyTypes = new IntList();
        for (int i = 0; i < keyCount; i++) {
            keyTypes.add(payload.getInt());
        }
        final StringBuilder header = new StringBuilder("keys ").append(keyTypes).append(", partitions ").append(payload.getLong()).append('\n');
        final List<String> partitions = new ArrayList<>();
        while (payload.hasRemaining()) {
            final int start = payload.position();
            for (int i = 0; i < keyCount; i++) {
                if (ColumnType.tagOf(keyTypes.getQuick(i)) == ColumnType.STRING) {
                    final int length = payload.getInt();
                    payload.position(payload.position() + Math.max(length, 0) * Character.BYTES);
                } else {
                    payload.position(payload.position() + ColumnType.sizeOf(keyTypes.getQuick(i)));
                }
            }
            final long pageLength = payload.getLong();
            payload.position(payload.position() + (int) pageLength);
            partitions.add(Arrays.toString(Arrays.copyOfRange(payload.array(), start, payload.position())));
        }
        Collections.sort(partitions);
        return header + String.join("\n", partitions);
    }

    private static void restoreRawSnapshot(KernelFolding target, byte[] bytes) {
        target.plan.getWindowFactory().openForLiveViewRestore(target.context);
        try (MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
            for (byte b : bytes) {
                payload.putByte(b);
            }
            LiveViewFunctionSnapshot.restore(payload, 0, bytes.length, target.plan.getWindowFactory().getWindowFunctions().getQuick(0));
        }
    }

    private void assertSameRingHeaders(KernelFolding expected, KernelFolding actual, long partitionKey) {
        final ObjList<WindowFunction> expectedFns = expected.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> actualFns = actual.plan.getWindowFactory().getWindowFunctions();
        Assert.assertEquals(expectedFns.size(), actualFns.size());
        for (int i = 0; i < expectedFns.size(); i++) {
            final WindowFunction e = expectedFns.getQuick(i);
            final WindowFunction a = actualFns.getQuick(i);
            Assert.assertTrue(e.supportsCheckpointRingState());
            Assert.assertTrue(a.supportsCheckpointRingState());
            final long[] eh = readRingHeader(e, partitionKey, "e" + i);
            final long[] ah = readRingHeader(a, partitionKey, "a" + i);
            Assert.assertArrayEquals("ring header mismatch for call " + i, eh, ah);
        }
    }

    private void assertViewsEqualBitForBit(String expectedView, String actualView) throws SqlException {
        final QueryEngine saved = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory ef = engine.select("SELECT * FROM " + expectedView + " ORDER BY 1, 2", sqlExecutionContext);
             RecordCursorFactory af = engine.select("SELECT * FROM " + actualView + " ORDER BY 1, 2", sqlExecutionContext);
             RecordCursor ec = ef.getCursor(sqlExecutionContext);
             RecordCursor ac = af.getCursor(sqlExecutionContext)) {
            final var meta = ef.getMetadata();
            TestUtils.assertEquals(ec, meta, ac, af.getMetadata(), false);
            ec.toTop();
            ac.toTop();
            while (ec.hasNext()) {
                Assert.assertTrue(ac.hasNext());
                for (int c = 0; c < meta.getColumnCount(); c++) {
                    if (meta.getColumnType(c) == ColumnType.DOUBLE) {
                        Assert.assertEquals(meta.getColumnName(c),
                                Double.doubleToRawLongBits(ec.getRecord().getDouble(c)),
                                Double.doubleToRawLongBits(ac.getRecord().getDouble(c)));
                    }
                }
            }
            Assert.assertFalse(ac.hasNext());
        } finally {
            sqlExecutionContext.setQueryEngine(saved);
        }
    }

    private int liveViewLegacyWindowCalls(String sql) throws SqlException {
        final AtomicInteger legacyWindowCalls = new AtomicInteger();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
            }

            @Override
            public void onLegacyWindow() {
                legacyWindowCalls.incrementAndGet();
            }
        });
        try (SqlExecutionContextImpl context = new UncheckedLiveViewCompileContext()) {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = engine.select(sql, context)) {
                Assert.assertNotNull(LiveViewCompiledPlan.of(factory, 0).getWindowFactory().getBatchWindow());
            }
            return legacyWindowCalls.get();
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
        }
    }

    private long[] readRingHeader(WindowFunction call, long partitionKey, String tag) {
        final MapKey key = call.getPartitionMap().withKey();
        key.putLong(partitionKey);
        final MapValue value = key.findValue();
        Assert.assertNotNull(value);
        try (Path path = new Path();
             LiveViewCheckpointRingSeal seal = new LiveViewCheckpointRingSeal(configuration, null);
             LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
             LiveViewCheckpointRangeRingStateReader reader = new LiveViewCheckpointRangeRingStateReader(configuration);
             LiveViewCheckpointPartitionMapEntry entry = new LiveViewCheckpointPartitionMapEntry()) {
            path.of(configuration.getDbRoot()).concat("ring-hdr-" + tag + "-" + partitionKey);
            final int dirLen = path.size();
            configuration.getFilesFacade().mkdirs(path.concat(LiveViewCheckpointLayout.DATA_DIR_NAME).slash(), configuration.getMkDirMode());
            writer.of(path.trimTo(dirLen), 1);
            seal.seal(writer, call, value, 0L, 0, null, 0L, entry);
            reader.ofMetadata(entry);
            return new long[]{reader.getRowCount(), reader.getFrameSize(), reader.getScalarBits()};
        }
    }

    private void restartLiveViews() {
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
    }

    private void restoreAllRings(KernelFolding source, KernelFolding target, long... keys) {
        final ObjList<WindowFunction> srcFns = source.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> dstFns = target.plan.getWindowFactory().getWindowFunctions();
        target.plan.getWindowFactory().openForLiveViewRestore(target.context);
        final RingBufferCapture capture = new RingBufferCapture();
        for (int i = 0; i < srcFns.size(); i++) {
            final WindowFunction src = srcFns.getQuick(i);
            final WindowFunction dst = dstFns.getQuick(i);
            dst.onCheckpointRestoreBegin();
            for (long k : keys) {
                final MapKey sk = src.getPartitionMap().withKey();
                sk.putLong(k);
                final MapValue sv = sk.findValue();
                if (sv == null) {
                    continue;
                }
                capture.clear();
                src.freezeCheckpointRingState(capture, sv);
                final MapKey dk = dst.getPartitionMap().withKey();
                dk.putLong(k);
                dst.restoreCheckpointRingState(capture, dk.createValue());
            }
        }
    }

    private void selectEngine(QueryEngine selected) {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, selected == QueryEngine.BATCH ? "batch" : "legacy");
        sqlExecutionContext.setQueryEngine(selected);
    }

    private static final class KernelFolding implements QuietCloseable {
        private final SqlExecutionContextImpl context;
        private final RecordCursorFactory factory;
        private final LiveViewCompiledPlan plan;

        private KernelFolding(String sql, QueryEngine queryEngine, @Nullable MemoryTracker tracker) throws SqlException {
            context = new UncheckedLiveViewCompileContext();
            context.setQueryEngine(queryEngine);
            context.setMemoryTracker(tracker);
            factory = engine.select(sql, context);
            plan = LiveViewCompiledPlan.of(factory, 0);
        }

        @Override
        public void close() {
            factory.close();
            context.close();
        }

        private static byte[] snapshot(WindowFunction function) {
            try (MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                LiveViewFunctionSnapshot.write(payload, function);
                final byte[] bytes = new byte[(int) payload.getAppendOffset()];
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = payload.getByte(i);
                }
                return bytes;
            }
        }

        private String fold(long lo, long hi) throws SqlException {
            try (RecordCursor base = openRange(plan, context, lo, hi);
                 RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, context), context)) {
                final StringSink rows = new StringSink();
                CursorPrinter.println(plan.wrapWindowOutput(window, context), factory.getMetadata(), rows, false, false);
                return rows.toString();
            }
        }

        /**
         * Formats each row identically to CursorPrinter, replacing DOUBLE columns with exact raw IEEE 754 hex bits.
         */
        private String foldWithDoubleBits(long lo, long hi) throws SqlException {
            try (RecordCursor base = openRange(plan, context, lo, hi);
                 RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, context), context)) {
                final RecordCursor out = plan.wrapWindowOutput(window, context);
                final var meta = factory.getMetadata();
                final StringSink sink = new StringSink();
                final StringSink rowSink = new StringSink();
                while (out.hasNext()) {
                    rowSink.clear();
                    final var rec = out.getRecord();
                    for (int c = 0, n = meta.getColumnCount(); c < n; c++) {
                        if (c > 0) {
                            rowSink.put('\t');
                        }
                        if (meta.getColumnType(c) == ColumnType.DOUBLE) {
                            rowSink.put("0x").put(Long.toHexString(Double.doubleToRawLongBits(rec.getDouble(c))));
                        } else {
                            CursorPrinter.printColumn(rec, meta, c, rowSink, false);
                        }
                    }
                    sink.put(rowSink).put('\n');
                }
                return sink.toString();
            }
        }

        private void restoreFrom(KernelFolding other) {
            final ObjList<WindowFunction> functions = plan.getWindowFactory().getWindowFunctions();
            final ObjList<WindowFunction> others = other.plan.getWindowFactory().getWindowFunctions();
            plan.getWindowFactory().openForLiveViewRestore(context);
            try (MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                for (int i = 0, n = functions.size(); i < n; i++) {
                    payload.jumpTo(0);
                    final byte[] bytes = snapshot(others.getQuick(i));
                    for (byte b : bytes) {
                        payload.putByte(b);
                    }
                    LiveViewFunctionSnapshot.restore(payload, 0, bytes.length, functions.getQuick(i));
                }
            }
        }
    }

    private static final class LimitedTracker extends MemoryTracker {
        @Override
        public void close() {
            if (nativeAddress() != 0) {
                destroyNativeBlock();
            }
        }

        @Override
        public long getQueryId() {
            return 1;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.LIVE_VIEW_REFRESH;
        }

        private void setLimit(long limitBytes) {
            Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
        }
    }

    private static final class RingBufferCapture implements LiveViewCheckpointRingStateSink, LiveViewCheckpointRingStateSource {
        private final LongList rows = new LongList();
        private final long[] scalars = new long[4];
        private long frameSize;
        private int rowKind;
        private int scalarWordCount;

        void clear() {
            rows.clear();
            Arrays.fill(scalars, 0);
            frameSize = 0;
            rowKind = 0;
            scalarWordCount = 0;
        }

        @Override
        public void forEachRow(RowConsumer consumer) {
            for (int i = 0, n = rows.size(); i < n; i += 2) {
                consumer.accept(rows.getQuick(i), rows.getQuick(i + 1));
            }
        }

        @Override
        public void forEachRow(Decimal128RowConsumer consumer) {
            for (int i = 0, n = rows.size(); i < n; i += 3) {
                consumer.accept(rows.getQuick(i), rows.getQuick(i + 1), rows.getQuick(i + 2));
            }
        }

        @Override
        public void forEachRow(Decimal256RowConsumer consumer) {
            for (int i = 0, n = rows.size(); i < n; i += 5) {
                consumer.accept(rows.getQuick(i), rows.getQuick(i + 1), rows.getQuick(i + 2), rows.getQuick(i + 3), rows.getQuick(i + 4));
            }
        }

        @Override
        public void forEachTimestamp(TimestampConsumer consumer) {
            for (int i = 0, n = rows.size(); i < n; i++) {
                consumer.accept(rows.getQuick(i));
            }
        }

        @Override
        public long getFrameSize() {
            return frameSize;
        }

        @Override
        public long getRowCount() {
            return switch (rowKind) {
                case 1 -> rows.size();
                case 2 -> rows.size() / 2;
                case 3 -> rows.size() / 3;
                case 5 -> rows.size() / 5;
                default -> 0;
            };
        }

        @Override
        public long getScalarBits() {
            return scalars[0];
        }

        @Override
        public long getScalarWord(int index) {
            return scalars[index];
        }

        @Override
        public int getScalarWordCount() {
            return scalarWordCount;
        }

        @Override
        public void putRow(long timestamp) {
            rowKind = 1;
            rows.add(timestamp);
        }

        @Override
        public void putRow(long timestamp, long valueBits) {
            rowKind = 2;
            rows.add(timestamp);
            rows.add(valueBits);
        }

        @Override
        public void putRow(long timestamp, long hi, long lo) {
            rowKind = 3;
            rows.add(timestamp);
            rows.add(hi);
            rows.add(lo);
        }

        @Override
        public void putRow(long timestamp, long hh, long hl, long lh, long ll) {
            rowKind = 5;
            rows.add(timestamp);
            rows.add(hh);
            rows.add(hl);
            rows.add(lh);
            rows.add(ll);
        }

        @Override
        public void putScalarState(long scalarBits, long frameSize) {
            scalars[0] = scalarBits;
            this.frameSize = frameSize;
            this.scalarWordCount = 1;
        }

        @Override
        public void putScalarState(long w0, long w1, long frameSize) {
            scalars[0] = w0;
            scalars[1] = w1;
            this.frameSize = frameSize;
            this.scalarWordCount = 2;
        }

        @Override
        public void putScalarState(long w0, long w1, long w2, long w3, long frameSize) {
            scalars[0] = w0;
            scalars[1] = w1;
            scalars[2] = w2;
            scalars[3] = w3;
            this.frameSize = frameSize;
            this.scalarWordCount = 4;
        }
    }
}
