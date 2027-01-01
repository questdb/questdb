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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.lv.LiveViewCheckpointContracts;
import io.questdb.cairo.lv.LiveViewCheckpointDataSegmentWriter;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointPartitionMapEntry;
import io.questdb.cairo.lv.LiveViewCheckpointRangeRingStateReader;
import io.questdb.cairo.lv.LiveViewCheckpointRingSeal;
import io.questdb.cairo.lv.LiveViewCheckpointRoot;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.lv.LiveViewFunctionSnapshot;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshSqlExecutionContext;
import io.questdb.cairo.lv.WalSegmentPageFrameCursor;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.JsonPlanSink;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.LiveViewWalScan;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.metrics.MetricSnapshotVisitor;
import io.questdb.metrics.MetricType;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.security.NoSystemAdminSecurityContext;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class LiveViewRefreshCompatibilityTest extends AbstractLiveViewTest {
    // a live view body older releases accepted from anyone, before CREATE required SYSTEM ADMIN for
    // visibility-dependent functions
    private static final String LEGACY_SQL = "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts "
            + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn "
            + "FROM base WHERE g IN (SELECT table_name FROM tables())";
    // Families for which all live-view calls still use the bound legacy functions. A family with some supported
    // layouts can retain others, including the bounded extrema frames (W4) and running LONG and DOUBLE extrema.
    private static final String LIVE_VIEW_KERNEL_PENDING = """
            CADENCE
            CUME_DIST
            LEAD
            LTTB
            M4
            MINMAX
            MULTI_PERCENTILE_CONT
            MULTI_PERCENTILE_DISC
            NTILE
            PERCENTILE_CONT
            PERCENTILE_DISC
            PERCENT_RANK
            SDT
            UNIFORM
            """;
    // the PARTITION BY of each view of the kernel tests: a SYMBOL key, which a live view keys by its text, a LONG key,
    // whose map moves its values as it grows, both, and none
    private static final String[] LIVE_VIEW_KERNEL_PARTITIONS = {"PARTITION BY g", "PARTITION BY k", "PARTITION BY g, k", ""};
    private static final String[] LIVE_VIEW_KERNEL_LAG = {"lag(k)", "lag(k, 1, -9L)"};
    private static final String[] LIVE_VIEW_KERNEL_ANCHORED_LAG = {"lag(k)", "lag(k, 1, k + 101L)", "lag(x, 1, x + 0.5)"};
    private static final String[] LIVE_VIEW_KERNEL_TYPED_LAG = {
            "lag(k::DOUBLE, 1, -0.25)", "lag(k::DATE, 1, 123::DATE)", "lag(k::TIMESTAMP, 1, 13000::TIMESTAMP_NS)",
            "lag(k::TIMESTAMP_NS, 1, 13::TIMESTAMP)", "lag(k::DECIMAL(18,2), 1, -19.25::DECIMAL(18,2))"
    };
    private static final String[] LIVE_VIEW_KERNEL_COUNTS = {
            "count(*)", "count(k)", "count(g)", "count(x)", "count(g::VARCHAR)", "count(x::DECIMAL(2,0))", "count(x::DECIMAL(4,1))",
            "count(x::DECIMAL(9,2))", "count(x::DECIMAL(18,2))", "count(x::DECIMAL(38,2))", "count(x::DECIMAL(76,2))"
    };
    private static final String[] LIVE_VIEW_KERNEL_MOMENTS = {"ksum(x)", "stddev_pop(x)", "stddev_samp(x)", "var_pop(x)", "var_samp(x)", "stddev(x)", "variance(x)"};
    private static final String[] LIVE_VIEW_KERNEL_RUNNING_COUNTS;
    private static final String[] LIVE_VIEW_KERNEL_BIVARIATE_EMA = {
            "corr(x, y)", "covar_pop(x, y)", "covar_samp(x, y)", "avg(x, 'alpha', 0.5)", "avg(x, 'period', 3)", "avg(x, 'minute', 5)",
            "avg(x, 'period', 3, y)", "avg(x, 'minute', 5, y)"
    };
    private static final String[] LIVE_VIEW_KERNEL_RUNNING_DOUBLE = {"avg(x)", "sum(x)", "sum(y)", "avg(y)", "count(x)"};

    static {
        LIVE_VIEW_KERNEL_RUNNING_COUNTS = Arrays.copyOf(LIVE_VIEW_KERNEL_COUNTS, LIVE_VIEW_KERNEL_COUNTS.length + 1);
        LIVE_VIEW_KERNEL_RUNNING_COUNTS[LIVE_VIEW_KERNEL_COUNTS.length] = "row_number()";
    }

    private static final String[] LIVE_VIEW_KERNEL_ROW_NUMBER = {"row_number()"};
    // a call of each family done over the frame that ends at the current row, and the moving averages: DOUBLE values
    // with NULL and -0.0 among them, counts of each key type, a pair whose volume is NULL, zero or positive
    private static final String[] LIVE_VIEW_KERNEL_RUNNING = {
            "row_number()", "rank()", "dense_rank()", "count(*)", "count(x)", "count(k)", "count(g)", "sum(x)", "avg(x)", "ksum(x)", "stddev_pop(x)",
            "stddev_samp(x)", "var_pop(x)", "var_samp(x)", "corr(x, y)", "covar_pop(x, y)", "covar_samp(x, y)",
            "avg(x, 'period', 5)", "avg(x, 'minute', 5)", "avg(x, 'period', 5, y)", "avg(x, 'minute', 5, y)"
    };
    private static final String[] LIVE_VIEW_KERNEL_FIRST = {
            "first_value(ts)", "first_value(k)", "first_value(x)", "first_value(k) IGNORE NULLS", "first_value(x) IGNORE NULLS"
    };
    private static final String[] LIVE_VIEW_KERNEL_FIRST_WIDE = {
            "first_value(x)", "first_value(y)", "first_value(x) IGNORE NULLS", "first_value(y) IGNORE NULLS"
    };
    private static final String[] LIVE_VIEW_KERNEL_DECIMAL_AGGREGATES = {"sum(x)", "avg(x)", "sum(y)", "avg(y)", "avg(x, 4)", "avg(y, 1)"};
    private static final String[] LIVE_VIEW_KERNEL_NTH = {"nth_value(ts, 2)", "nth_value(k, 1)", "nth_value(x, 3)", "nth_value(y, 2)"};
    private static final String[] LIVE_VIEW_KERNEL_MIXED_STATELESS = {"last_value(x)", "row_number()", "last_value(k)"};
    // the views of the restart tests: CREATE LIVE VIEW takes row_number() only over an anchored window, which has a
    // PARTITION BY
    private static final int LIVE_VIEW_KERNEL_VIEWS = 3;
    private static final String RANGE_DOUBLE_MIN_SQL = "SELECT ts,k,min(v) OVER w mn FROM base "
            + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
    private static final String ROWS_DECIMAL128 = "1234567890123456789012345678901234567";
    private static final String ROWS_DECIMAL256 = "123456789012345678901234567890123456789012345678901234567890123456789012345";
    private static final String WIDE_RANGE_EXTREMA_SQL = "SELECT ts,k,min(d) OVER w md,max(d) OVER w xd,min(e) OVER w me,max(e) OVER w xe "
            + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
    // the frontier sweeps of the PARTITION BY k view the restart tests counted
    private long kernelViewSweeps;

    @Test
    public void testTypedHistoryWithResidualAndWindowProjections() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            final QueryEngine initial = configuration.getSqlQueryEngine();
            final QueryEngine other = initial == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
            try {
                final List<String> first = runTypedHistory(initial);
                Assert.assertEquals(first, runTypedHistory(other));
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, initial == QueryEngine.BATCH ? "batch" : "legacy");
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    private List<String> runTypedHistory(QueryEngine selected) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, selected == QueryEngine.BATCH ? "batch" : "legacy");
        sqlExecutionContext.setQueryEngine(selected);
        Assert.assertEquals(selected, configuration.getSqlQueryEngine());
        final List<String> history = new ArrayList<>();
        long localFromTs = Long.MAX_VALUE;
        setCurrentMicros(20_000_000);
        execute("create table base (ts timestamp, g symbol, label varchar, x double, d decimal(12,2), a double[], id long) "
                + "timestamp(ts) partition by day wal");
        final String[] frames = {
                "sum(x*2) over (partition by g order by ts rows 3 preceding)+0.125 z",
                "sum(x*2) over (partition by g order by ts range '30' second preceding)+0.125 z",
                "sum(x*2) over w+0.125 z",
                "max(x*2) over (partition by g order by ts range '30' second preceding)+0.125 z"
        };
        final String[] modes = {"now", "beginning", "'1970-01-01T00:00:15.000000Z'", "beginning"};
        final String[] bounds = {" and ts >= 20000000", "", " and ts >= 15000000", ""};
        final String[] references = new String[frames.length];
        final String insert = "insert into base select ";
        final String values = ",'g',('v'||x)::varchar,(x/7.0)::double,x::decimal(12,2),array[x*1.0,-x*1.0],x from long_sequence(4)";
        execute(insert + "(10000000+x)::timestamp" + values);
        drainWalQueue();
        for (int i = 0; i < frames.length; i++) {
            final String query = "select ts,g,label,x,d,a,id," + frames[i]
                    + ",last_value(x) over (partition by g order by ts rows current row) lastx from base where id%4<>1";
            final String anchor = i == 2 ? " window w as (partition by g order by ts anchor daily '00:00')" : "";
            execute("create live view lv" + i + " flush every 1s in memory 1h start from " + modes[i] + " as " + query + anchor);
            references[i] = query + bounds[i] + anchor.replace(" anchor daily '00:00'", "");
        }
        final String dedupReference = references[0].replace("from base", "from dedup_base").replace(bounds[0], "");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
            assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
            Assert.assertEquals(selected == QueryEngine.BATCH,
                    engine.getLiveViewRegistry().getViewInstance("lv1").getCompiledPlan().getWindowFactory().getBatchWindow() != null);
            for (int k = 3; k <= 14; k++) {
                long ts = k * 10_000_000L;
                execute(insert + "(" + ts + "+x)::timestamp" + values);
                drainWalQueue();
                if (k != 4) {
                    setCurrentMicros(currentMicros + 1_100_000L);
                }
                drainJob(job);
                drainWalQueue();
                assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
                if (k == 4) {
                    Assert.assertTrue("accepted rows should still be in the lead",
                            engine.getLiveViewRegistry().getViewInstance("lv0").getLeadRowCount() > 0);
                    setCurrentMicros(currentMicros + 1_100_000L);
                    drainJob(job);
                    drainWalQueue();
                    Assert.assertEquals(0, engine.getLiveViewRegistry().getViewInstance("lv0").getLeadRowCount());
                    assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
                }
            }
            execute("create table dedup_base (ts timestamp, g symbol, label varchar, x double, d decimal(12,2), a double[], id long) "
                    + "timestamp(ts) partition by day wal dedup upsert keys(ts,g)");
            execute("create live view dedup_lv flush every 100ms start from beginning as " + dedupReference);
            driveRefreshToQuiescence(job);
            assertTypedHistoryRow(engine, sqlExecutionContext, dedupReference, "dedup_lv", history, Long.MAX_VALUE);
            execute("insert into dedup_base select (140000000+x)::timestamp" + values);
            driveRefreshToQuiescence(job);
            assertTypedHistoryRow(engine, sqlExecutionContext, dedupReference, "dedup_lv", history, Long.MAX_VALUE);
            execute("insert into dedup_base values (150000001,'g','old',-1,12,array[1.0],2),"
                    + "(150000001,'g','new',15.1,13,array[2.0],2)");
            driveRefreshToQuiescence(job);
            assertTypedHistoryRow(engine, sqlExecutionContext, dedupReference, "dedup_lv", history, Long.MAX_VALUE);
            execute(insert + "(150000000+x)::timestamp" + values);
            driveRefreshToQuiescence(job);
            assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
            final LiveViewInstance range = engine.getLiveViewRegistry().getViewInstance("lv1");
            execute(insert + "(145000000+x)::timestamp" + values);
            driveRefreshToQuiescence(job);
            Assert.assertTrue("near-head correction must replay its checkpoint anchor", range.getO3ResumeReplayRows() > 0);
            assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
            final long repairedRoots = range.getCheckpointRepairRootsVersioned();
            localFromTs = 55_000_001;
            execute(insert + "(55000000+x)::timestamp" + values);
            driveRefreshToQuiescence(job);
            Assert.assertTrue("bounded head miss must publish a localized repair", range.getCheckpointRepairRootsVersioned() > repairedRoots);
            assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
            final LiveViewInstance anchored = engine.getLiveViewRegistry().getViewInstance("lv2");
            final long oldScans = anchored.getO3ReplayScanRows();
            localFromTs = 15_000_001;
            execute(insert + "(15000000+x)::timestamp" + values);
            driveRefreshToQuiescence(job);
            Assert.assertTrue("the earliest change must rebuild the running state", anchored.getO3ReplayScanRows() > oldScans);
            assertTypedHistoryRows(engine, sqlExecutionContext, references, history, localFromTs);
        }
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
        engine.closeNameRegistry();
        try (CairoEngine restarted = new CairoEngine(configuration);
             SqlExecutionContextImpl context = new SqlExecutionContextImpl(restarted, 1).with(AllowAllSecurityContext.INSTANCE)) {
            restarted.load();
            restarted.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, restarted, 1)) {
                drainJob(job);
                assertTypedHistoryRows(restarted, context, references, history, localFromTs);
                assertTypedHistoryRow(restarted, context, dedupReference, "dedup_lv", history, Long.MAX_VALUE);
                restarted.execute(insert + "(160000000+x)::timestamp" + values, context);
                TestUtils.drainWalQueue(restarted);
                setCurrentMicros(currentMicros + 1_100_000L);
                drainJob(job);
                TestUtils.drainWalQueue(restarted);
                assertTypedHistoryRows(restarted, context, references, history, localFromTs);
                assertTypedHistoryRow(restarted, context, dedupReference, "dedup_lv", history, Long.MAX_VALUE);
            }
        } finally {
            engine.reloadTableNames();
        }
        for (int i = 0; i < frames.length; i++) {
            execute("drop live view lv" + i);
        }
        execute("drop live view dedup_lv");
        execute("drop table dedup_base");
        execute("drop table base");
        drainWalQueue();
        return history;
    }

    private static void assertTypedHistoryRows(
            CairoEngine engine,
            SqlExecutionContext context,
            String[] references,
            List<String> history,
            long localFromTs
    ) throws SqlException {
        for (int i = 0; i < references.length; i++) {
            assertTypedHistoryRow(engine, context, references[i], "lv" + i, history, i < 2 ? localFromTs : Long.MAX_VALUE);
        }
    }

    private static void assertTypedHistoryRow(
            CairoEngine engine,
            SqlExecutionContext context,
            String reference,
            String name,
            List<String> history,
            long localFromTs
    ) throws SqlException {
        Assert.assertEquals(name, 0, engine.getLiveViewRegistry().getViewInstance(name).getRefreshFaultCount());
        // A live view keeps the sum of a sliding frame as LEGACY does: it subtracts the rows that leave the frame.
        // A query of the BATCH engine adds the rows of each frame, so the last digits of the two can differ.
        final boolean isSlidingSum = !name.equals("lv2") && !name.equals("lv3");
        final long inexactFromTs = isSlidingSum && context.getQueryEngine() == QueryEngine.BATCH ? Long.MIN_VALUE : localFromTs;
        try (RecordCursorFactory ref = engine.select(reference, context);
             RecordCursorFactory live = engine.select("select * from " + name, context);
             RecordCursor expected = ref.getCursor(context);
             RecordCursor actual = live.getCursor(context)) {
            final var meta = live.getMetadata();
            TestUtils.assertEquals(expected, ref.getMetadata(), actual, meta, false);
            final StringSink snapshot = new StringSink();
            actual.toTop();
            println(meta, actual, snapshot);
            actual.toTop();
            expected.toTop();
            while (expected.hasNext()) {
                Assert.assertTrue(actual.hasNext());
                for (int c = 0; c < meta.getColumnCount(); c++) {
                    if (meta.getColumnType(c) == ColumnType.DOUBLE) {
                        final double value = actual.getRecord().getDouble(c);
                        final double refValue = expected.getRecord().getDouble(c);
                        snapshot.put(Double.doubleToRawLongBits(value)).put(' ');
                        // A local SUM starts its additions at the repair's warm-up floor.
                        // The full-history reference starts at START FROM. Both server
                        // histories above are compared bit for bit, including this column.
                        if ("z".contentEquals(meta.getColumnName(c))
                                && actual.getRecord().getTimestamp(0) >= inexactFromTs) {
                            Assert.assertTrue(LiveViewCheckpointContracts.isWithinFloatingTolerance(refValue, value));
                        } else {
                            Assert.assertEquals(Double.doubleToRawLongBits(refValue), Double.doubleToRawLongBits(value));
                        }
                    } else if (ColumnType.isArray(meta.getColumnType(c))) {
                        final var left = expected.getRecord().getArray(c, meta.getColumnType(c));
                        final var right = actual.getRecord().getArray(c, meta.getColumnType(c));
                        for (int j = 0; j < right.getCardinality(); j++) {
                            final long bits = Double.doubleToRawLongBits(right.getDouble(j));
                            Assert.assertEquals(Double.doubleToRawLongBits(left.getDouble(j)), bits);
                            snapshot.put(bits).put(' ');
                        }
                    }
                }
                snapshot.put('\n');
            }
            Assert.assertFalse(actual.hasNext());
            history.add(snapshot.toString());
        }
    }

    @Test
    public void testAppliedRangeOpenFailureReleasesReader() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table readings (ts timestamp) timestamp(ts) partition by day");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public int getPageFrameMinRows() {
                    throw new IllegalStateException("range open failure");
                }
            }.with(AllowAllSecurityContext.INSTANCE)) {
                context.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = engine.select("readings", context)) {
                    RecordCursorFactory base = factory;
                    while (!(base instanceof PageFrameRecordCursorFactory)) {
                        base = base.getBaseFactory();
                        Assert.assertNotNull(base);
                    }
                    PageFrameRecordCursorFactory scan = (PageFrameRecordCursorFactory) base;
                    int busy = engine.getBusyReaderCount();
                    Assert.assertEquals("range open failure", Assert.assertThrows(IllegalStateException.class,
                            () -> scan.getPageFramesInTimestampRange(context, 0, 100)).getMessage());
                    Assert.assertEquals(busy, engine.getBusyReaderCount());
                }
            }
        });
    }

    @Test
    public void testRestartRestoresFunctionsAndSharedRangeRingWithOtherEngine() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_MAX_DURATION_MICROS, 86_400_000_000L);
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("create table base (ts timestamp, g symbol, x double, d decimal(12,2)) timestamp(ts) partition by day wal");
            final String[] bodies = {
                    "select ts,g,sum(x) over w s from base window w as (partition by g order by ts range 100000 preceding)",
                    "select ts,g,avg(x) over w a,sum(d) over w s,ksum(x) over w k,count(*) over w c,count(x) over w cx,"
                            + "min(d) over w lo,max(x) over w hi,first_value(x) over w f,last_value(d) over w l,nth_value(x,2) over w n "
                            + "from base window w as (partition by g order by ts rows 7 preceding)",
                    "select ts,g,row_number() over w rn,rank() over w r,dense_rank() over w dr,lag(x) over w prev,"
                            + "sum(d) over w s,avg(d) over w a,min(d) over w lo,max(d) over w hi,"
                            + "var_pop(x) over w vr,covar_pop(x,x) over w cv,stddev_samp(x) over w sd,corr(x,x) over w cr,"
                            + "avg(x,'period',5) over w ep,avg(x,'minute',5) over w et,"
                            + "avg(x,'period',5,x) over w vp,avg(x,'minute',5,x) over w vt "
                            + "from base window w as (partition by g order by ts anchor daily '00:00')",
                    "select ts,g,count(*) over w c,avg(x) over w a,min(x) over w lo,max(d) over w hi,"
                            + "first_value(x) over w f,last_value(d) over w l,nth_value(x,2) over w n from base "
                            + "window w as (partition by g order by ts range between 8 preceding and 2 preceding)"
            };
            final boolean startedBatch = configuration.getSqlQueryEngine() == QueryEngine.BATCH;
            for (int i = 0; i < bodies.length; i++) {
                execute("create live view lv" + i + " flush every 100ms start from now as " + bodies[i]);
            }
            final byte[][][] identities = new byte[bodies.length][][];
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("insert into base select x::timestamp, 'g', x*1.0, x::decimal(12,2) from long_sequence(4096)");
                driveRefreshToQuiescence(job);
                final LiveViewInstance ring = engine.getLiveViewRegistry().getViewInstance("lv0");
                final long firstBytes = checkpointDataBytes(ring);
                execute("insert into base select (x+4096)::timestamp, 'g', x*3.0, x::decimal(12,2) from long_sequence(200)");
                driveRefreshToQuiescence(job);
                final long appendedBytes = checkpointDataBytes(ring) - firstBytes;
                Assert.assertTrue("new root must share the 4096-row prefix, delta=" + appendedBytes
                        + ", total=" + firstBytes, appendedBytes > 0 && appendedBytes * 3 < firstBytes);

                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
                execute("insert into base values (4297,'g',11,11), (4298,'g',13,13), (4299,'g',17,17)");
                driveRefreshToQuiescence(job);
                for (int i = 0; i < bodies.length; i++) {
                    LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv" + i);
                    Assert.assertEquals(4296, view.getHeadCheckpointMaxTs());
                    Assert.assertEquals(4299, view.getLvRowsTotal());
                    Assert.assertEquals(0, view.getRefreshFaultCount());
                    Assert.assertEquals(startedBatch, view.getCompiledPlan().getWindowFactory().getBatchWindow() != null);
                    identities[i] = functionIdentities(view);
                }
            }
            engine.getLiveViewRegistry().clear();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.releaseInactive();
            engine.closeNameRegistry();
            setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, startedBatch ? "legacy" : "batch");
            try (CairoEngine restarted = new CairoEngine(configuration);
                 SqlExecutionContextImpl context = new SqlExecutionContextImpl(restarted, 1).with(AllowAllSecurityContext.INSTANCE)) {
                restarted.load();
                restarted.buildViewGraphs();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, restarted, 1)) {
                    drainJob(job);
                    for (int i = 0; i < bodies.length; i++) {
                        LiveViewInstance view = restarted.getLiveViewRegistry().getViewInstance("lv" + i);
                        Assert.assertTrue("lv" + i, view.isCheckpointRestoreSucceeded());
                        Assert.assertEquals(4296, view.getHeadCheckpointMaxTs());
                        Assert.assertEquals(4299, view.getLvRowsTotal());
                        Assert.assertEquals(!startedBatch, view.getCompiledPlan().getWindowFactory().getBatchWindow() != null);
                        Assert.assertArrayEquals(identities[i], functionIdentities(view));
                    }
                    // The next row needs the restored aggregate/rank state, including the three-row gap.
                    restarted.execute("insert into base values (4300,'g',19,19)", context);
                    TestUtils.drainWalQueue(restarted);
                    setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                    drainJob(job);
                    for (int i = 0; i < bodies.length; i++) {
                        Assert.assertEquals(0, restarted.getLiveViewRegistry().getViewInstance("lv" + i).getRefreshFaultCount());
                        String reference = bodies[i].replace(" anchor daily '00:00'", "");
                        assertCheckpointRows(restarted, context, reference, "select * from lv" + i);
                    }
                }
            } finally {
                engine.reloadTableNames();
            }
        });
    }

    @Test
    public void testLiveWindowReadsDirectTextDoubleOnSeedAndAppend() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, s STRING, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base VALUES (1,'a','2','2'),(2,'a','4','4'),(3,'a',NULL,NULL)");
                drainWalQueue();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, "
                        + "avg(s) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) a,"
                        + "avg(v) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) b FROM base");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    driveRefreshToQuiescence(job);
                    Assert.assertNotNull(engine.getLiveViewRegistry().getViewInstance("lv").getCompiledPlan().getWindowFactory().getBatchWindow());
                    execute("INSERT INTO base VALUES (4,'a','8','8')");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT a, b FROM lv ORDER BY ts").expectSize()
                            .returns("a\tb\n2.0\t2.0\n3.0\t3.0\n4.0\t4.0\n8.0\t8.0\n");
                    Assert.assertEquals(0, engine.getLiveViewRegistry().getViewInstance("lv").getRefreshFaultCount());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testIncrementalRefreshUsesConfiguredEngine() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            long[] before = refreshCounts();
            execute("INSERT INTO base SELECT x::timestamp, 'A', x FROM long_sequence(2051)");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, g, "
                    + "sum(x * 2) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) + 1 AS total "
                    + "FROM base WHERE x % 2 = 1");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                Assert.assertEquals(engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH,
                        engine.getLiveViewRegistry().getViewInstance("lv").getCompiledPlan().getWindowFactory().getBatchWindow() != null);
                execute("INSERT INTO base VALUES (2052, 'A', 2052), (2053, 'A', 2053), (2054, 'B', 5)");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("SELECT total::long AS total FROM lv WHERE ts >= 2049::timestamp ORDER BY ts")
                        .returns("total\n8193\n8201\n8209\n11\n");
                int selected = engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH ? 1 : 0;
                long[] after = refreshCounts();
                Assert.assertTrue(after[selected] > before[selected]);
                Assert.assertEquals(before[1 - selected], after[1 - selected]);
                if (selected == 1) {
                    final var plan = engine.getLiveViewRegistry().getViewInstance("lv").getCompiledPlan();
                    try (RecordCursor base = openRange(plan, sqlExecutionContext, Numbers.LONG_NULL, Long.MAX_VALUE);
                         RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, sqlExecutionContext), sqlExecutionContext)) {
                        Assert.assertTrue(plan.wrapWindowOutput(window, sqlExecutionContext).getRecord() instanceof BatchRecord);
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelPendingFamiliesKeepTheirFunctions() throws Exception {
        final StringBuilder pending = new StringBuilder();
        for (WindowLowering.Family family : WindowLowering.Family.values()) {
            if (!LiveViewWindowKernels.isCheckpointed(family)) {
                pending.append(family.name()).append('\n');
            }
        }
        Assert.assertEquals(LIVE_VIEW_KERNEL_PENDING, pending.toString());
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // every call has a codec: the view refreshes on kernels
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, row_number() OVER w a, row_number() OVER v b FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts)), "
                    + "v AS (PARTITION BY k ORDER BY ts)"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, min(k) OVER w a, max(x) OVER w b FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
            // Legacy's unpartitioned running sum has no checkpoint payload to restore across engines.
            Assert.assertEquals(1, liveViewLegacyWindowCalls("SELECT ts, sum(x) OVER (ORDER BY ts) s FROM base"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, row_number() OVER w a, max(x) OVER (PARTITION BY g ORDER BY ts ROWS 3 PRECEDING) s FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
            // one call without a legacy checkpoint keeps every call of the view on legacy's functions
            Assert.assertEquals(2, liveViewLegacyWindowCalls("SELECT ts, row_number() OVER w a, "
                    + "ksum(x) OVER (PARTITION BY g ORDER BY ts RANGE 3 PRECEDING) s FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, sum(x::DECIMAL(12, 2)) OVER w s FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, avg(x::DECIMAL(12, 8), 0) OVER w s FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
        });
    }

    private static final String ANCHORED_EXCLUDED_RANGE =
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1s',ts)";

    private static String anchoredExcludedRangeSql() {
        return "SELECT ts,k,count(*) OVER w c,count(v) OVER w n,sum(v) OVER w s,avg(v) OVER w a FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
    }

    private static String[] anchoredDecimalCalls(String column) {
        final List<String> calls = new ArrayList<>();
        for (int precision : new int[]{2, 4, 9, 18, 38, 74}) {
            final String arg = column + "::DECIMAL(" + precision + ",0)";
            calls.add("sum(" + arg + ")");
            calls.add("avg(" + arg + ")");
            calls.add("avg(" + arg + ",2)");
        }
        return calls.toArray(String[]::new);
    }

    private static String anchoredDecimalSql() {
        return "SELECT ts,k" + kernelCalls(anchoredDecimalCalls("v"), "w", "") + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts "
                + ANCHORED_EXCLUDED_RANGE + ")";
    }

    private void createAnchoredDecimalData() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES (1,1,-7),(1,1,2),(2,1,NULL),(3,1,5),(3,1,-8),(3,2,NULL)");
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedDecimalState() throws Exception {
        assertMemoryLeak(() -> {
            createAnchoredDecimalData();
            execute("INSERT INTO base VALUES (4,1,NULL),(5,1,10),(6,1,NULL)");
            drainWalQueue();
            final String sql = anchoredDecimalSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                assertSameCheckpointState(legacy, batch);
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                final int[] sumWords = {1, 1, 4, 1, 1, 4, 2, 1, 4, 2, 2, 4, 4, 4, 4, 4, 4, 4};
                Assert.assertEquals(sumWords.length, calls.size());
                for (int i = 0; i < calls.size(); i++) {
                    final int bytes = 1 << (i / 3);
                    final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                    assertSignedWords(page, BigInteger.valueOf(-5), sumWords[i]);
                    Assert.assertEquals(2, page.getLong());
                    Assert.assertEquals(2, page.getLong());
                    for (int pending : new int[]{5, -8}) {
                        Assert.assertEquals(3, page.getLong());
                        switch (bytes) {
                            case 1 -> Assert.assertEquals(pending, page.get());
                            case 2 -> Assert.assertEquals(pending, page.getShort());
                            case 4 -> Assert.assertEquals(pending, page.getInt());
                            default -> assertSignedWords(page, BigInteger.valueOf(pending), bytes / Long.BYTES);
                        }
                    }
                    Assert.assertFalse(page.hasRemaining());
                    assertStateWords(longKeyStatePage(calls.getQuick(i), 2), new long[sumWords[i] + 2]);
                }
                fromBatch.restoreFrom(batch);
                fromLegacy.restoreFrom(legacy);
                final String expected = legacy.fold(4, 6);
                for (KernelFolding other : new KernelFolding[]{batch, fromBatch, fromLegacy}) {
                    Assert.assertEquals(expected, other.fold(4, 6));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedDecimalRestarts() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createAnchoredDecimalData();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + anchoredDecimalSql());
                final String query = "SELECT c0,c2,c11,c15,c17 FROM lv WHERE ts=";
                final String header = "c0\tc2\tc11\tc15\tc17\n";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4,1,NULL),(5,1,10),(6,1,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(query + "6::TIMESTAMP").returns(header + "2\t0.40\t0.40\t2\t0.40\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (1000000,1,4),(1000001,1,7)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(query + "1000001::TIMESTAMP").returns(header + "4\t4.00\t4.00\t4\t4.00\n");
                    execute("INSERT INTO base VALUES (4,1,3)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query + "6::TIMESTAMP").returns(header + "5\t0.83\t0.83\t5\t0.83\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedDecimalCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(anchoredDecimalCalls("x"), "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW "
                + "EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedDecimalMemoryIsBoundedByPeers() throws Exception {
        assertFrameMemoryIsBounded("sum(k::DECIMAL(18,0)) OVER w s, avg(k::DECIMAL(74,0),2) OVER w a", ANCHORED_EXCLUDED_RANGE);
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedDecimalSurvivorMemory() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 2048);
        assertSurvivingKernelState("SELECT ts,k,avg(k::DECIMAL(38,0),2) OVER (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ") a FROM base", 29, true);
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedRangeState() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-0.0),(1,1,NULL),(2,1,4),(2,1,-1),(3,1,NULL),(3,2,NULL),(4,1,8),(5,1,2)");
            drainWalQueue();
            final String sql = anchoredExcludedRangeSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                final String displayed = windowFunctionPlan(legacy);
                Assert.assertEquals(displayed, windowFunctionPlan(batch));
                TestUtils.assertContains(displayed, "count(*) over (partition by [k] range between unbounded preceding and 1 preceding)");
                Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                assertSameCheckpointState(legacy, batch);
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                // Eligible rows have left the ring. The timestamp peer group is still pending.
                assertStateWords(longKeyStatePage(calls.getQuick(0), 1), 4, 1, 3);
                assertStateWords(longKeyStatePage(calls.getQuick(1), 1), 3, 0);
                assertStateWords(longKeyStatePage(calls.getQuick(0), 2), 0, 1, 3);
                assertStateWords(longKeyStatePage(calls.getQuick(1), 2), 0, 0);
                for (int i = 2; i < 4; i++) {
                    assertStateWords(longKeyStatePage(calls.getQuick(i), 1), Double.doubleToRawLongBits(3), 3, 0);
                    assertStateWords(longKeyStatePage(calls.getQuick(i), 2), 0, 0, 0);
                }
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(4, 5);
                for (KernelFolding other : new KernelFolding[]{batch, fromBatch, fromLegacy}) {
                    Assert.assertEquals(expected, other.fold(4, 5));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedRangeRestarts() throws Exception {
        assertAnchoredExcludedRangeRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelCountRangeBindingAnchoredRestartsLegacyFirst() throws Exception {
        assertAnchoredExcludedRangeRestarts(QueryEngine.LEGACY);
    }

    private void assertAnchoredExcludedRangeRestarts(QueryEngine first) throws Exception {
        final QueryEngine second = first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + anchoredExcludedRangeSql());
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,-0.0),(1,1,NULL),(2,1,4),(2,1,-1),(3,1,NULL),(3,2,NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(second);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4,1,8),(5,1,2),(999999,1,1)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT c,n,s,a FROM lv WHERE ts IN (4::TIMESTAMP,5::TIMESTAMP) ORDER BY ts")
                            .returns("c\tn\ts\ta\n5\t3\t3.0\t1.0\n6\t4\t11.0\t2.75\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (1000000,1,-0.0),(1000000,1,12),(1000001,1,-2)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT c,n,s,a FROM lv WHERE ts >= 1000000::TIMESTAMP ORDER BY ts")
                            .returns("c\tn\ts\ta\n0\t0\tnull\tnull\n0\t0\tnull\tnull\n2\t2\t12.0\t6.0\n");
                    execute("INSERT INTO base VALUES (999998,1,10)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT c,n,s FROM lv WHERE ts=999999::TIMESTAMP").returns("c\tn\ts\n8\t6\t23.0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedRangeCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(new String[]{"count(*)", "count(x)", "sum(x)", "avg(x)", "avg(y)", "sum(y)"},
                "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedRangeMemoryIsBoundedByPeers() throws Exception {
        assertFrameMemoryIsBounded("count(*) OVER w c, sum(ts::DOUBLE) OVER w s", ANCHORED_EXCLUDED_RANGE);
    }

    @Test
    public void testLiveViewKernelAnchoredExcludedRangeSurvivorMemory() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 2048);
        assertSurvivingKernelState("SELECT ts,k,avg(k * 0.25) OVER (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ") a FROM base", 29, true);
    }

    @Test
    public void testLiveViewKernelDelayedRangePendingTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,4),(1,1,NULL),(2,1,6),(3,1,1),(3,1,-0.0),(5,1,NULL),(7,1,-2),(11,1,7),(12,1,NULL),(13,1,9)");
            drainWalQueue();
            final String sql = delayedRangeSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                assertSameCheckpointState(legacy, batch);
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                assertStateWords(longKeyStatePage(calls.getQuick(0), 1), 2, 5, 1, 1, 2, 3, 3);
                assertStateWords(longKeyStatePage(calls.getQuick(1), 1), 1, 4, 1, 2, 3, 3);
                assertStateWords(longKeyStatePage(calls.getQuick(2), 1), Double.doubleToRawLongBits(4), 1, 4,
                        1, Double.doubleToRawLongBits(4), 2, Double.doubleToRawLongBits(6), 3, Double.doubleToRawLongBits(1),
                        3, Double.doubleToRawLongBits(-0.0));
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(5, 13);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(5, 13));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    private static String delayedRangeSql() {
        return "SELECT ts,count(*) OVER w a,count(x) OVER w b,sum(x) OVER w s,avg(x) OVER w v FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
    }

    @Test
    public void testLiveViewKernelDelayedRangeExactTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,2),(2,1,3),(4,1,5),(4,1,7),(5,1,11),(9,1,13),(20,1,17)");
            drainWalQueue();
            final String sql = "SELECT ts,count(*) OVER w c,sum(x) OVER w s FROM base "
                    + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 3 PRECEDING AND 3 PRECEDING)";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                legacy.fold(1, 2);
                assertStateWords(longKeyStatePage(legacy.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), 0, 2, 1, 2);
                batch.restoreFrom(legacy);
                for (long ts : new long[]{4, 5, 9, 20}) {
                    Assert.assertEquals(legacy.fold(ts, ts), batch.fold(ts, ts));
                    assertSamePartitionStates(legacy, batch);
                }
                assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), 0, 1, 20);
            }
        });
    }

    @Test
    public void testLiveViewKernelDelayedRangeSurvivorRings() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,sum(k * 0.25) OVER w s,avg(x) OVER w a,sum(x) OVER w b FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 1000000000 PRECEDING AND 400000000 PRECEDING)", 3);
    }

    @Test
    public void testLiveViewKernelDelayedRangeCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"count(*)", "count(x)", "sum(x)", "avg(x)", "avg(y)"},
                "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDelayedRangeRestartsBatchFirst() throws Exception {
        assertDelayedRangeRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelDelayedRangeRestartsLegacyFirst() throws Exception {
        assertDelayedRangeRestarts(QueryEngine.LEGACY);
    }

    private void assertDelayedRangeRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + delayedRangeSql());
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,4),(1,1,NULL),(2,1,6),(3,1,1),(3,1,-0.0)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (5,1,NULL),(7,1,-2)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT a,b,s,v FROM lv WHERE ts >= 3::TIMESTAMP ORDER BY ts")
                            .returns("a\tb\ts\tv\n2\t1\t4.0\t4.0\n2\t1\t4.0\t4.0\n5\t4\t11.0\t2.75\n4\t3\t7.0\t2.3333333333333335\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (11,1,7),(12,1,NULL),(13,1,9)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT a,b,s,v FROM lv WHERE ts >= 11::TIMESTAMP ORDER BY ts")
                            .returns("a\tb\ts\tv\n1\t1\t-2.0\t-2.0\n1\t1\t-2.0\t-2.0\n1\t1\t7.0\t7.0\n");
                    execute("INSERT INTO base VALUES (4,1,8)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a,b,s,v FROM lv WHERE ts = 7::TIMESTAMP")
                            .returns("a\tb\ts\tv\n5\t4\t15.0\t3.75\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDelayedRangeMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("count(*) OVER w c, sum(ts::DOUBLE) OVER w s", "RANGE BETWEEN 500 PRECEDING AND 200 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRangeEmptyCheckpointBits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-0.0),(2,2,NULL),(3,3,1e16),(4,3,-1e16),(5,3,1),(11,3,NULL),(12,2,-0.0),(13,3,5)");
            drainWalQueue();
            final String sql = "SELECT ts, k, sum(x) OVER w s, avg(x) OVER w a FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE 4 PRECEDING)";
            final long negativeZero = Double.doubleToRawLongBits(-0.0);
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 11), batch.fold(1, 11));
                assertDoubleStatePage(legacy, 1, negativeZero, 1, 1, 1, negativeZero);
                assertDoubleStatePage(legacy, 2, 0, 0, 0);
                // Floating-point addition and removal in timestamp order leave -1 in the empty frame.
                assertDoubleStatePage(legacy, 3, Double.doubleToRawLongBits(-1), 0, 0);
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(12, 13);
                for (KernelFolding other : new KernelFolding[]{batch, fromBatch, fromLegacy}) {
                    Assert.assertEquals(expected, other.fold(12, 13));
                    assertSamePartitionStates(legacy, other);
                }
                assertDoubleStatePage(legacy, 2, 0, 1, 1, 12, negativeZero);
                assertDoubleStatePage(legacy, 3, Double.doubleToRawLongBits(4), 1, 1, 13, Double.doubleToRawLongBits(5));
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            final String decimal = "SELECT ts,sum(x::DECIMAL(18,0)) OVER (PARTITION BY k ORDER BY ts RANGE 4 PRECEDING) s FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(decimal));
            try (KernelFolding legacy = new KernelFolding(decimal, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(decimal, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 11), batch.fold(1, 11));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(12, 13), batch.fold(12, 13));
                assertSamePartitionStates(legacy, batch);
            }
        });
    }

    private static void assertDoubleStatePage(KernelFolding folding, long wantedKey, long... words) {
        final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
        for (int i = 0; i < calls.size(); i++) {
            assertStateWords(longKeyStatePage(calls.getQuick(i), wantedKey), words);
        }
    }

    private static void assertStateWords(ByteBuffer page, long... words) {
        Assert.assertEquals(words.length * Long.BYTES, page.remaining());
        for (long word : words) {
            Assert.assertEquals(word, page.getLong());
        }
    }

    private static ByteBuffer longKeyStatePage(WindowFunction call, long wantedKey) {
        final ByteBuffer snapshot = ByteBuffer.wrap(KernelFolding.snapshot(call)).order(ByteOrder.LITTLE_ENDIAN);
        Assert.assertEquals(1, snapshot.getInt());
        Assert.assertEquals(ColumnType.LONG, snapshot.getInt());
        final long partitions = snapshot.getLong();
        for (long k = 0; k < partitions; k++) {
            final long key = snapshot.getLong();
            final int length = Math.toIntExact(snapshot.getLong());
            if (key == wantedKey) {
                return snapshot.slice(snapshot.position(), length).order(ByteOrder.LITTLE_ENDIAN);
            }
            snapshot.position(snapshot.position() + length);
        }
        throw new AssertionError("missing key " + wantedKey);
    }

    private void createDoubleRangeMin() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
        execute("INSERT INTO base VALUES (1,1,-0.0),(2,2,$1),(3,1,0.0),(4,1,-5e-11),(5,1,2),(6,1,NULL)");
        drainWalQueue();
    }

    @Test
    public void testLiveViewKernelDoubleRangeMaxOfAbs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            execute("INSERT INTO base VALUES (1,1,-0.0),(2,1,0.0),(2,2,$1),(3,1,-4),(4,1,4),(5,1,NULL),"
                    + "(6,1,1),(8,1,NULL),(9,1,NULL),(14,1,NULL)");
            drainWalQueue();
            final String window = " OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) mx FROM base";
            final String sql = "SELECT ts,k,max(abs(v))" + window;
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,k,max(v)" + window));
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql.replace("RANGE BETWEEN", "ROWS BETWEEN")));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                for (long ts : new long[]{6, 8, 9, 14}) {
                    final String expected = legacy.fold(ts, ts);
                    for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                        Assert.assertEquals(expected, other.fold(ts, ts));
                        assertSamePartitionStates(legacy, other);
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelDoubleRangeMaxOfIntegerColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,b BYTE,s SHORT,i INT,v LONG,f FLOAT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-1,-1,-1,9007199254740993L,-0.0),(2,1,0,0,0,9007199254740992L,0.0),"
                    + "(3,1,0,0,0,-7,-1.0),(4,1,-2,-2,-2,NULL,NULL),(5,1,4,4,4,0,NULL),(9,1,1,1,1,1,NULL)");
            drainWalQueue();
            final String window = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE 2 PRECEDING)";
            final String sql = "SELECT ts,max(b::DOUBLE) OVER w b,max(s::DOUBLE) OVER w s,max(i::DOUBLE) OVER w i,max(v::DOUBLE) OVER w v" + window;
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,max(f::DOUBLE) OVER w f" + window));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                assertSameCheckpointState(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(4, 4), batch.fold(4, 4));
                assertSameCheckpointState(legacy, batch);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(5, 9), batch.fold(5, 9));
                assertSamePartitionStates(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewDoubleRangeMaxRestoresHistoricalDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-0.0),(4,1,0.0),(5,1,-1.0),(6,1,-2.0),(7,1,-3.0),(8,1,-4.0),(9,1,-5.0)");
            drainWalQueue();
            final String sql = "SELECT ts,k,max(v) OVER (PARTITION BY k ORDER BY ts RANGE 4 PRECEDING) m FROM base";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding restored = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding direct = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                legacy.fold(1, 6);
                Assert.assertTrue(direct.fold(1, 6).endsWith("\t0.0\n"));
                restoreHistoricalWindow(restored, "bounded-double-max.bin");
                assertSamePartitionStates(direct, restored);
                for (long ts = 7; ts <= 9; ts++) {
                    final String expected = direct.fold(ts, ts);
                    Assert.assertTrue(expected, expected.endsWith(ts < 9 ? "\t0.0\n" : "\t-1.0\n"));
                    Assert.assertEquals(expected, restored.fold(ts, ts));
                }
                legacy.restoreFrom(restored);
                assertSamePartitionStates(restored, legacy);
            }
        });
    }

    @Test
    public void testHistoricalFirstCanBeRebuiltFromItsStartBoundary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL),(2,1,41),(3,1,92),(4,1,17),(5,1,14),(6,1,33),(7,1,51)");
            drainWalQueue();
            final String sql = "SELECT ts,k,first_value(v) IGNORE NULLS OVER w a FROM base WINDOW w AS (PARTITION BY k ORDER BY ts "
                    + ANCHORED_EXCLUDED_RANGE + ")";
            try (KernelFolding old = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                restoreHistoricalWindow(old, "anchored-first-long.bin");
                Assert.assertTrue(old.fold(7, 7).endsWith("\t0\n"));
            }
            setCurrentMicros(0);
            execute("CREATE LIVE VIEW rebuilt FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("rebuilt");
                assertLiveViewScan("SELECT a FROM rebuilt WHERE ts = 7::TIMESTAMP").returns("a\n41\n");
            }
        });
    }

    // Compact pages written by 10.0.2-SNAPSHOT (d21ff2d9) after consuming the first six timestamps.
    private static void restoreHistoricalWindow(KernelFolding folding, String name) throws Exception {
        folding.plan.getWindowFactory().openForLiveViewRestore(folding.context);
        try (var stream = LiveViewRefreshCompatibilityTest.class.getResourceAsStream("/live-view-checkpoints/" + name);
             MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
            Assert.assertNotNull(name, stream);
            for (byte b : stream.readAllBytes()) {
                payload.putByte(b);
            }
            LiveViewFunctionSnapshot.restore(payload, 0, payload.getAppendOffset(), folding.plan.getWindowFactory().getWindowFunctions().getQuick(0));
        }
    }

    @Test
    public void testLiveViewKernelDoubleRangeMaxCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"max(abs(x))", "max(k::DOUBLE)"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRangeMaxOfAbsRestarts() throws Exception {
        assertBoundedRangeRestarts(longRangeExtremaSql("abs(v::DOUBLE)"), "m", "x", "m\tx\n2.0\t9.0\n2.0\t9.0\n",
                "m\tx\n1\t6\n1\t1\nnull\tnull\n", "m\tx\n1.0\t20.0\n");
    }

    @Test
    public void testLiveViewKernelDoubleRangeMinLogicalDeque() throws Exception {
        assertMemoryLeak(() -> {
            createDoubleRangeMin();
            execute("INSERT INTO base VALUES (7,1,NULL),(8,1,-2),(10,1,NULL),(12,1,NULL),(20,1,NULL)");
            drainWalQueue();
            try (KernelFolding legacy = new KernelFolding(RANGE_DOUBLE_MIN_SQL, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(RANGE_DOUBLE_MIN_SQL, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(RANGE_DOUBLE_MIN_SQL, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(RANGE_DOUBLE_MIN_SQL, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                final long negZero = Double.doubleToRawLongBits(-0.0);
                final long epsilon = Double.doubleToRawLongBits(-5e-11);
                assertDoubleStatePage(legacy, 1, 3, 4, 3, 1, negZero, 3, 0, 4, epsilon, 5, Double.doubleToRawLongBits(2), negZero, 0, epsilon);
                assertDoubleStatePage(legacy, 2, 0, 0, 0);
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    assertRangeRingHeader(folding.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1, Double.doubleToRawLongBits(Double.NaN), 3, 4);
                }
                assertSameCheckpointState(legacy, batch);
                fromBatch.restoreFrom(batch);
                fromLegacy.restoreFrom(legacy);
                final String expected = legacy.fold(7, 20);
                for (KernelFolding folding : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, folding.fold(7, 20));
                    assertSamePartitionStates(legacy, folding);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(RANGE_DOUBLE_MIN_SQL));
        });
    }

    @Test
    public void testLiveViewKernelDoubleRangeMinRestarts() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createDoubleRangeMin();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + RANGE_DOUBLE_MIN_SQL);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(6, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                    assertLiveViewScan("SELECT mn FROM lv WHERE ts=6::TIMESTAMP").returns("mn\n-0.0\n");
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (7,1,NULL),(8,1,-2)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT mn FROM lv WHERE ts>=7::TIMESTAMP ORDER BY ts").returns("mn\n0.0\n0.0\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (10,1,NULL),(12,1,NULL),(20,1,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT mn FROM lv WHERE ts>=10::TIMESTAMP ORDER BY ts").returns("mn\n-2.0\n-2.0\nnull\n");
                    execute("INSERT INTO base VALUES (9,1,-9)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT mn FROM lv WHERE ts=12::TIMESTAMP").returns("mn\n-9.0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDoubleRangeMinCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"min(x)", "min(y)"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelTimeRangeExtremaLogicalDeque() throws Exception {
        assertMemoryLeak(() -> {
            createTimeRangeExtrema();
            execute("INSERT INTO base VALUES (6,1,-6,-3000,-998),(8,1,NULL,NULL,NULL)");
            drainWalQueue();
            final String sql = timeRangeExtremaSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                final long[][] values = {{-9, -4, -4}, {-2001, -1000, -1000}, {-1001, -999, -997}};
                final long[] timestamps = {1, 3, 4};
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < calls.size(); i++) {
                        final long[] input = values[i / 2];
                        // All three inputs are increasing. Equal trailing maxima remain separate candidates.
                        final int first = (i & 1) == 0 ? 0 : i == 5 ? 2 : 1;
                        final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                        Assert.assertEquals(3, page.getLong());
                        Assert.assertEquals(3, page.getLong());
                        Assert.assertEquals(3 - first, page.getLong());
                        for (int row = 0; row < 3; row++) {
                            Assert.assertEquals(timestamps[row], page.getLong());
                            Assert.assertEquals(input[row], page.getLong());
                        }
                        for (int row = first; row < 3; row++) {
                            Assert.assertEquals(input[row], page.getLong());
                        }
                        Assert.assertFalse(page.hasRemaining());
                        assertStateWords(longKeyStatePage(calls.getQuick(i), 2), 0, 0, 0);
                    }
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(6, 8);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(6, 8));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    private void createTimeRangeExtrema() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DATE,u TIMESTAMP,n TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES (1,1,-9,-2001,-1001),(2,1,NULL,NULL,NULL),(3,1,-4,-1000,-999),(4,1,-4,-1000,-997),(5,2,NULL,NULL,NULL)");
    }

    private static String timeRangeExtremaSql() {
        return "SELECT ts,k,min(d) OVER w d0,max(d) OVER w d1,min(u) OVER w u0,max(u) OVER w u1,min(n) OVER w n0,max(n) OVER w n1 FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE 4 PRECEDING)";
    }

    @Test
    public void testLiveViewKernelTimeRangeExtremaRestarts() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createTimeRangeExtrema();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + timeRangeExtremaSql());
                final String query = "SELECT d0::LONG d0,d1::LONG d1,u0::LONG u0,u1::LONG u1,n0::LONG n0,n1::LONG n1 FROM lv WHERE ts=";
                final String header = "d0\td1\tu0\tu1\tn0\tn1\n";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(5, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (6,1,-6,-3000,-998)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(query + "6::TIMESTAMP").returns(header + "-6\t-4\t-3000\t-1000\t-999\t-997\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (8,1,NULL,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(query + "8::TIMESTAMP").returns(header + "-6\t-4\t-3000\t-1000\t-998\t-997\n");
                    execute("INSERT INTO base VALUES (7,1,-20,2500,-1002)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query + "8::TIMESTAMP").returns(header + "-20\t-4\t-3000\t2500\t-1002\t-997\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelTimeRangeExtremaCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"min(k::DATE)", "max(k::DATE)", "min(k::TIMESTAMP)", "max(k::TIMESTAMP)",
                "min(k::TIMESTAMP_NS)", "max(k::TIMESTAMP_NS)"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaLogicalDeque() throws Exception {
        assertWordRangeExtremaState("v");
    }

    private static String[] narrowDecimalExtrema(String value) {
        return new String[]{"min(" + value + "::DECIMAL(2,0))", "max(" + value + "::DECIMAL(2,0))",
                "min(" + value + "::DECIMAL(4,0))", "max(" + value + "::DECIMAL(4,0))",
                "min(" + value + "::DECIMAL(9,0))", "max(" + value + "::DECIMAL(9,0))"};
    }

    private static String narrowDecimalExtremaSql() {
        return "SELECT ts,k" + kernelCalls(narrowDecimalExtrema("v"), "w", "")
                + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
    }

    @Test
    public void testLiveViewKernelNarrowDecimalRangeExtremaLogicalDeque() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-4),(2,2,NULL),(3,1,9),(3,1,9),(4,1,-2),(5,1,6),(6,1,NULL),"
                    + "(7,1,NULL),(8,1,-7),(10,1,NULL),(12,1,NULL)");
            drainWalQueue();
            final String sql = narrowDecimalExtremaSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                assertSameCheckpointState(legacy, batch);
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < calls.size(); i++) {
                    final int width = 1 << (i / 2);
                    final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                    final int[] deque = i % 2 == 0 ? new int[]{-4, -2} : new int[]{9, 9, -2};
                    Assert.assertEquals(4, page.getLong());
                    Assert.assertEquals(5, page.getLong());
                    Assert.assertEquals(deque.length, page.getLong());
                    final int[] ts = {1, 3, 3, 4, 5};
                    final int[] values = {-4, 9, 9, -2, 6};
                    for (int j = 0; j < ts.length; j++) {
                        Assert.assertEquals(ts[j], page.getLong());
                        Assert.assertEquals(values[j], readNarrowDecimal(page, width));
                    }
                    for (int value : deque) {
                        Assert.assertEquals(value, readNarrowDecimal(page, width));
                    }
                    Assert.assertFalse(page.hasRemaining());
                    assertStateWords(longKeyStatePage(calls.getQuick(i), 2), 0, 0, 0);
                }
                fromBatch.restoreFrom(batch);
                fromLegacy.restoreFrom(legacy);
                final String expected = legacy.fold(7, 12);
                for (KernelFolding other : new KernelFolding[]{batch, fromBatch, fromLegacy}) {
                    Assert.assertEquals(expected, other.fold(7, 12));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    private static int readNarrowDecimal(ByteBuffer page, int width) {
        return switch (width) {
            case 1 -> page.get();
            case 2 -> page.getShort();
            default -> page.getInt();
        };
    }

    @Test
    public void testLiveViewKernelNarrowDecimalRangeExtrema8Restarts() throws Exception {
        assertWordRangeExtremaRestarts("v::DECIMAL(2,0)");
    }

    @Test
    public void testLiveViewKernelNarrowDecimalRangeExtrema16Restarts() throws Exception {
        assertWordRangeExtremaRestarts("v::DECIMAL(4,0)");
    }

    @Test
    public void testLiveViewKernelNarrowDecimalRangeExtrema32Restarts() throws Exception {
        assertWordRangeExtremaRestarts("v::DECIMAL(9,0)");
    }

    @Test
    public void testLiveViewKernelNarrowDecimalRangeExtremaCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(narrowDecimalExtrema("x"), "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelNarrowDecimalRangeExtremaMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("min(((ts::LONG%13)-7)::DECIMAL(2,0)) OVER w m,max(((ts::LONG%17)-9)::DECIMAL(9,2)) OVER w x",
                "RANGE BETWEEN 500 PRECEDING AND 200 PRECEDING");
    }

    private void createWideDecimalRangeExtrema(BigInteger d, BigInteger e) throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DECIMAL(38,0),e DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final BigInteger nextD = d.add(BigInteger.ONE);
        final BigInteger nextE = e.add(BigInteger.ONE);
        execute("INSERT INTO base VALUES (1,1,'-" + d + "','-" + e + "'),(2,2,NULL,NULL),(3,1,'" + nextD + "','" + nextE
                + "'),(3,1,'" + nextD + "','" + nextE + "'),(4,1,'" + d + "','" + e + "'),(5,1,'-" + nextD + "','-" + nextE + "'),(6,1,NULL,NULL)");
        drainWalQueue();
    }

    @Test
    public void testLiveViewKernelWideDecimalRangeExtremaLogicalDeque() throws Exception {
        assertMemoryLeak(() -> {
            final BigInteger d = new BigInteger(ROWS_DECIMAL128);
            final BigInteger e = new BigInteger(ROWS_DECIMAL256);
            createWideDecimalRangeExtrema(d, e);
            execute("INSERT INTO base VALUES (7,1,NULL,NULL),(8,1,'" + d + "','" + e + "'),(12,1,NULL,NULL)");
            drainWalQueue();
            try (KernelFolding legacy = new KernelFolding(WIDE_RANGE_EXTREMA_SQL, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(WIDE_RANGE_EXTREMA_SQL, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(WIDE_RANGE_EXTREMA_SQL, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(WIDE_RANGE_EXTREMA_SQL, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                assertSameCheckpointState(legacy, batch);
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < calls.size(); i++) {
                    final BigInteger v = i < 2 ? d : e;
                    final BigInteger next = v.add(BigInteger.ONE);
                    final int words = i < 2 ? 2 : 4;
                    final BigInteger[] deque = i % 2 == 0 ? new BigInteger[]{v.negate(), v} : new BigInteger[]{next, next, v};
                    final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                    Assert.assertEquals(4, page.getLong());
                    Assert.assertEquals(5, page.getLong());
                    Assert.assertEquals(deque.length, page.getLong());
                    final int[] timestamps = {1, 3, 3, 4, 5};
                    final BigInteger[] ring = {v.negate(), next, next, v, next.negate()};
                    for (int j = 0; j < ring.length; j++) {
                        Assert.assertEquals(timestamps[j], page.getLong());
                        assertSignedWords(page, ring[j], words);
                    }
                    for (BigInteger value : deque) {
                        assertSignedWords(page, value, words);
                    }
                    Assert.assertFalse(page.hasRemaining());
                    assertStateWords(longKeyStatePage(calls.getQuick(i), 2), 0, 0, 0);
                }
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(7, 12);
                for (KernelFolding restored : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, restored.fold(7, 12));
                    assertSamePartitionStates(legacy, restored);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(WIDE_RANGE_EXTREMA_SQL));
        });
    }

    @Test
    public void testLiveViewKernelWideDecimalRangeExtremaValidateDequeLowLimb() throws Exception {
        assertMemoryLeak(() -> {
            createWideDecimalRangeExtrema(new BigInteger(ROWS_DECIMAL128), new BigInteger(ROWS_DECIMAL256));
            try (KernelFolding legacy = new KernelFolding(WIDE_RANGE_EXTREMA_SQL, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(WIDE_RANGE_EXTREMA_SQL, QueryEngine.BATCH, null);
                 MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                legacy.fold(1, 6);
                batch.plan.getWindowFactory().openForLiveViewRestore(batch.context);
                for (int i : new int[]{0, 2}) {
                    final ByteBuffer page = longKeyStatePage(legacy.plan.getWindowFactory().getWindowFunctions().getQuick(i), 1);
                    final int lowLimb = page.limit() - Long.BYTES;
                    page.putLong(lowLimb, page.getLong(lowLimb) ^ 1L);
                    payload.jumpTo(0);
                    for (byte b : page.array()) {
                        payload.putByte(b);
                    }
                    try {
                        LiveViewFunctionSnapshot.restore(payload, 0, payload.getAppendOffset(), batch.plan.getWindowFactory().getWindowFunctions().getQuick(i));
                        Assert.fail("the stored deque must agree with the ring");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "extremum RANGE deque value mismatch");
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelWideDecimalRangeExtremaRestarts() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            final BigInteger d = new BigInteger(ROWS_DECIMAL128);
            final BigInteger e = new BigInteger(ROWS_DECIMAL256);
            final BigInteger nextD = d.add(BigInteger.ONE);
            final BigInteger nextE = e.add(BigInteger.ONE);
            final String header = "md\txd\tme\txe\n";
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createWideDecimalRangeExtrema(d, e);
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + WIDE_RANGE_EXTREMA_SQL);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(6, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (7,1,NULL,NULL),(8,1,'" + d + "','" + e + "')");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT md,xd,me,xe FROM lv WHERE ts=8::TIMESTAMP")
                            .returns(header + "-" + nextD + "\t" + nextD + "\t-" + nextE + "\t" + nextE + "\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (10,1,NULL,NULL),(12,1,NULL,NULL),(20,1,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT md,xd,me,xe FROM lv WHERE ts>=10::TIMESTAMP ORDER BY ts").returns(header
                            + "-" + nextD + "\t" + d + "\t-" + nextE + "\t" + e + "\n"
                            + d + "\t" + d + "\t" + e + "\t" + e + "\n\t\t\t\n");
                    execute("INSERT INTO base VALUES (9,1,'" + nextD + "','" + nextE + "')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT md,xd,me,xe FROM lv WHERE ts=12::TIMESTAMP").returns(header
                            + d + "\t" + nextD + "\t" + e + "\t" + nextE + "\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelWideDecimalRangeExtremaCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"min(x::DECIMAL(38,2))", "max(y::DECIMAL(38,2))",
                "min(x::DECIMAL(76,2))", "max(y::DECIMAL(76,2))"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelWideDecimalRangeExtremaRelocateDeque() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,min(((ts::LONG/1000000)%19-10)::DECIMAL(76,45)) OVER "
                + "(PARTITION BY k ORDER BY ts RANGE BETWEEN 500000000 PRECEDING AND 200000000 PRECEDING) m FROM base", 1);
    }

    @Test
    public void testLiveViewKernelWideDecimalRangeExtremaMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("min(((ts::LONG%13)-7)::DECIMAL(38,2)) OVER w m,max(((ts::LONG%17)-9)::DECIMAL(76,2)) OVER w x",
                "RANGE BETWEEN 500 PRECEDING AND 200 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimal64RangeExtremaLogicalDeque() throws Exception {
        assertWordRangeExtremaState("v::DECIMAL(18,0)");
    }

    private void assertWordRangeExtremaState(String arg) throws Exception {
        assertMemoryLeak(() -> {
            createLongRangeExtrema();
            execute("INSERT INTO base VALUES (7,1,NULL),(8,1,1),(10,1,NULL),(12,1,NULL)");
            drainWalQueue();
            final String sql = longRangeExtremaSql(arg);
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    assertStateWords(longKeyStatePage(calls.getQuick(0), 1), 4, 5, 1, 1, 4, 3, 9, 3, 9, 4, 2, 5, 6, 2);
                    assertStateWords(longKeyStatePage(calls.getQuick(1), 1), 4, 5, 3, 1, 4, 3, 9, 3, 9, 4, 2, 5, 6, 9, 9, 2);
                    assertStateWords(longKeyStatePage(calls.getQuick(0), 2), 0, 0, 0);
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(7, 12);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(7, 12));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,max(v::DOUBLE) OVER (PARTITION BY k ORDER BY ts RANGE 5 PRECEDING) m FROM base"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,max(v) OVER (PARTITION BY k ORDER BY ts ROWS 5 PRECEDING) m FROM base"));
        });
    }

    private void createLongRangeExtrema() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES (1,1,4),(2,2,NULL),(3,1,9),(3,1,9),(4,1,2),(5,1,6),(6,1,NULL)");
    }

    private static String longRangeExtremaSql(String arg) {
        return "SELECT ts,k,min(" + arg + ") OVER w m,max(" + arg + ") OVER w x FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaRestarts() throws Exception {
        assertWordRangeExtremaRestarts("v");
    }

    @Test
    public void testLiveViewKernelDecimal64RangeExtremaRestarts() throws Exception {
        assertWordRangeExtremaRestarts("v::DECIMAL(18,0)");
    }

    private void assertWordRangeExtremaRestarts(String arg) throws Exception {
        assertBoundedRangeRestarts(longRangeExtremaSql(arg), "m", "x", "m\tx\n2\t9\n2\t9\n", "m\tx\n1\t6\n1\t1\nnull\tnull\n", "m\tx\n1\t20\n");
    }

    private void assertBoundedRangeRestarts(String definition, String a, String b, String appended, String expired, String repaired) throws Exception {
        final String scan = "SELECT " + a + "," + b + " FROM lv ";
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createLongRangeExtrema();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(6, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (7,1,NULL),(8,1,1)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(scan + "WHERE ts>=7::TIMESTAMP ORDER BY ts").returns(appended);
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (10,1,NULL),(12,1,NULL),(20,1,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT " + a + "::LONG " + a + "," + b + "::LONG " + b + " FROM lv WHERE ts>=10::TIMESTAMP ORDER BY ts").returns(expired);
                    execute("INSERT INTO base VALUES (9,1,20)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(scan + "WHERE ts=12::TIMESTAMP").returns(repaired);
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaKeepTheirFrameAcrossAnotherWindowsAnchor() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String sql = "SELECT ts,k,min(v) OVER w m,max(v) OVER w x,row_number() OVER a r FROM base "
                        + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE 5 PRECEDING),"
                        + "a AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1s',ts))";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (999999,1,9)");
                    driveRefreshToQuiescence(job);
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (1000000,1,2),(1000001,1,4)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT m,x,r FROM lv ORDER BY ts").expectSize().returns("m\tx\tr\n9\t9\t1\n2\t9\t1\n2\t9\t2\n");
                    execute("INSERT INTO base VALUES (1999999,1,8)");
                    driveRefreshToQuiescence(job);
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (2000000,1,3),(2000001,1,6)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT m,x,r FROM lv WHERE ts>=2000000::TIMESTAMP ORDER BY ts").returns("m\tx\tr\n3\t8\t1\n3\t8\t2\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimal64RangeExtremaMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("min(((ts::LONG%13)-7)::DECIMAL(18,1)) OVER w m,max(((ts::LONG%17)-9)::DECIMAL(18,2)) OVER w x",
                "RANGE BETWEEN 500 PRECEDING AND 200 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimal64RangeExtremaCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"min(x::DECIMAL(18,2))", "max(y::DECIMAL(18,2))"},
                "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"min(x::LONG)", "max(y::LONG)"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("min((ts::LONG%23)-10) OVER w m,max((ts::LONG%17)-11) OVER w x,"
                + "min(ts::DATE) OVER w d,max(ts) OVER w u,min(ts::TIMESTAMP_NS) OVER w n", "RANGE 500 PRECEDING");
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaSurvivorDeques() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,max((ts::LONG/1000000)%19) OVER (PARTITION BY k ORDER BY ts RANGE 300000000 PRECEDING) m FROM base", 1);
    }

    @Test
    public void testLiveViewKernelLongRangeExtremaFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,min(k) OVER (PARTITION BY g,k ORDER BY ts RANGE 10000000 PRECEDING) m,"
                + "max(k) OVER (PARTITION BY g,k ORDER BY ts RANGE 20000000 PRECEDING) x FROM base");
    }

    @Test
    public void testLiveViewKernelDecimalRangeRawState() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalRange();
            execute("INSERT INTO base VALUES (7,1,NULL,NULL),(8,1,-4,-420),(12,1,NULL,NULL)");
            drainWalQueue();
            final String sql = decimalRangeSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < calls.size(); i++) {
                        final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                        Assert.assertEquals(i == 0 ? -7 : -270, page.getLong());
                        Assert.assertEquals(3, page.getLong());
                        Assert.assertEquals(4, page.getLong());
                        final long[] timestamps = {1, 3, 3, 6};
                        final int[] values = i == 0 ? new int[]{-9, 4, -2, 5} : new int[]{-900, 750, -120, 600};
                        for (int j = 0; j < timestamps.length; j++) {
                            Assert.assertEquals(timestamps[j], page.getLong());
                            Assert.assertEquals(values[j], i == 0 ? page.get() : page.getShort());
                        }
                        Assert.assertFalse(page.hasRemaining());
                        assertStateWords(longKeyStatePage(calls.getQuick(i), 2), 0, 0, 0);
                    }
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(7, 12);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(7, 12));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    private void createDecimalRange() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DECIMAL(2,0),e DECIMAL(4,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES (1,1,-9,-900),(2,2,NULL,NULL),(3,1,4,750),(3,1,-2,-120),(5,1,NULL,NULL),(6,1,5,600)");
    }

    private static String decimalRangeSql() {
        return "SELECT ts,k,sum(d) OVER w s,avg(e) OVER w a FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
    }

    @Test
    public void testLiveViewKernelDecimalRangeCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"sum(x::DECIMAL(2,0))", "avg(y::DECIMAL(2,0))",
                "sum(x::DECIMAL(4,1))", "avg(y::DECIMAL(4,1))", "sum(x::DECIMAL(9,1))", "avg(y::DECIMAL(9,1))",
                "sum(x::DECIMAL(18,2))", "avg(y::DECIMAL(18,2))", "sum(x::DECIMAL(38,2))", "avg(y::DECIMAL(38,2))",
                "sum(x::DECIMAL(76,2))", "avg(y::DECIMAL(76,2))"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimalRangeCurrentCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"sum(x::DECIMAL(2,0))", "avg(y::DECIMAL(4,1))"}, "RANGE 4000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimalRangeSurvivorsOwnTheirRings() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,avg((k*19-1000)::DECIMAL(4,0)) OVER (PARTITION BY k ORDER BY ts RANGE 300000000 PRECEDING) a FROM base", 1);
    }

    @Test
    public void testLiveViewKernelDecimalRangeFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,sum((k%20-10)::DECIMAL(2,0)) OVER (PARTITION BY g,k ORDER BY ts RANGE 10000000 PRECEDING) s,"
                + "avg((k%20-10)::DECIMAL(4,1)) OVER (PARTITION BY g,k ORDER BY ts RANGE 20000000 PRECEDING) a FROM base");
    }

    @Test
    public void testLiveViewKernelDecimalRangeRestarts() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createDecimalRange();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + decimalRangeSql());
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(6, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (7,1,NULL,NULL),(8,1,-4,-420)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a FROM lv WHERE ts>=7::TIMESTAMP ORDER BY ts").returns("s\ta\n2\t315\n7\t410\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (12,1,NULL,NULL),(20,1,NULL,NULL),(21,1,-3,300),(23,1,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a FROM lv WHERE ts>=12::TIMESTAMP ORDER BY ts").returns("s\ta\n-4\t-420\n\t\n\t\n-3\t300\n");
                    execute("INSERT INTO base VALUES (9,1,6,120)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT s,a FROM lv WHERE ts=12::TIMESTAMP").returns("s\ta\n2\t-150\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimalRangeMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("sum(k::DECIMAL(2,0)) OVER w s,avg(k::DECIMAL(4,1)) OVER w a,"
                + "sum(k::DECIMAL(9,1)) OVER w v,avg(k::DECIMAL(18,2)) OVER w b,"
                + "sum(k::DECIMAL(38,2)) OVER w c,avg(k::DECIMAL(76,1)) OVER w d,"
                + "avg(k::DECIMAL(2,0),2) OVER w e,avg(k::DECIMAL(75,1),2) OVER w f", "RANGE BETWEEN 500 PRECEDING AND 200 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimalRowsRescaledRawState() throws Exception {
        assertDecimalRescaledRawState(false);
    }

    @Test
    public void testLiveViewKernelDecimalRangeRescaledRawState() throws Exception {
        assertDecimalRescaledRawState(true);
    }

    private void assertDecimalRescaledRawState(boolean range) throws Exception {
        assertMemoryLeak(() -> {
            createDecimalRowsRescaled();
            execute("INSERT INTO base VALUES (4,1,4,'2.65'),(5,2,NULL,NULL)");
            drainWalQueue();
            final String frame = range ? "RANGE 3 PRECEDING" : "ROWS 2 PRECEDING";
            final String sql = decimalRescaledSql(frame);
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < calls.size(); i++) {
                        final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                        assertSignedWords(page, BigInteger.valueOf(i == 0 ? -3 : -125), 4);
                        Assert.assertEquals(1, page.getLong());
                        if (range) {
                            Assert.assertEquals(1, page.getLong());
                            Assert.assertEquals(1, page.getLong());
                        } else {
                            Assert.assertEquals(0, page.getLong());
                        }
                        if (i == 0) {
                            Assert.assertEquals(-3, page.get());
                            if (!range) {
                                Assert.assertEquals(Byte.MIN_VALUE, page.get());
                            }
                        } else {
                            assertSignedWords(page, BigInteger.valueOf(-125), 2);
                            if (!range) {
                                Assert.assertEquals(Long.MIN_VALUE, page.getLong());
                                Assert.assertEquals(0, page.getLong());
                            }
                        }
                        Assert.assertFalse(page.hasRemaining());
                    }
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(4, 5);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(4, 5));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,avg(e,0) OVER (PARTITION BY k ORDER BY ts " + frame + ") a FROM base"));
        });
    }

    private void createDecimalRowsRescaled() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DECIMAL(2,0),e DECIMAL(20,2)) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES (1,1,-3,'-1.25'),(2,1,NULL,NULL),(3,2,1,'0.20')");
    }

    private static String decimalRescaledSql(String frame) {
        return "SELECT ts,k,avg(d,2) OVER w a,avg(e,1) OVER w b FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
    }

    @Test
    public void testLiveViewKernelDecimalRowsRescaledCheckpointSegments() throws Exception {
        assertRescaledDecimalSegments("ROWS BETWEEN 17 PRECEDING AND 5 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimalRangeRescaledCheckpointSegments() throws Exception {
        assertRescaledDecimalSegments("RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    private void assertRescaledDecimalSegments(String frame) throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"avg(x::DECIMAL(2,0),1)", "avg(y::DECIMAL(4,1),2)", "avg(x::DECIMAL(9,2),3)",
                "avg(y::DECIMAL(18,2),3)", "avg(x::DECIMAL(38,2),3)", "avg(y::DECIMAL(76,2),2)"}, frame);
    }

    @Test
    public void testLiveViewKernelDecimalRowsRescaledRestarts() throws Exception {
        assertRescaledDecimalRestarts("ROWS 2 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimalRangeRescaledRestarts() throws Exception {
        assertRescaledDecimalRestarts("RANGE 3 PRECEDING");
    }

    private void assertRescaledDecimalRestarts(String frame) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createDecimalRowsRescaled();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + decimalRescaledSql(frame));
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4,1,4,'2.65'),(5,2,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT a,b FROM lv WHERE ts>=4::TIMESTAMP ORDER BY ts").returns("a\tb\n0.50\t0.7\n1.00\t0.2\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (7,1,6,'0.55')");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT a,b FROM lv WHERE ts=7::TIMESTAMP").returns("a\tb\n5.00\t1.6\n");
                    execute("INSERT INTO base VALUES (6,1,8,'2.80')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a,b FROM lv WHERE ts=7::TIMESTAMP").returns("a\tb\n6.00\t2.0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimalRows128And256PhysicalLimbs() throws Exception {
        assertDecimal128And256PhysicalLimbs(false);
    }

    @Test
    public void testLiveViewKernelDecimalRange128And256PhysicalLimbs() throws Exception {
        assertDecimal128And256PhysicalLimbs(true);
    }

    private void assertDecimal128And256PhysicalLimbs(boolean range) throws Exception {
        assertMemoryLeak(() -> {
            final String d = ROWS_DECIMAL128;
            final String e = ROWS_DECIMAL256;
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DECIMAL(38,0),e DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            insertDecimalRows128And256(d, e);
            execute("INSERT INTO base VALUES (5,1,'" + d + "','" + e + "'),(6,0,'-" + d + "','-" + e + "')");
            drainWalQueue();
            final String sql = "SELECT ts,k,sum(d) OVER w s,avg(d) OVER w a,sum(e) OVER w v,avg(e) OVER w b "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + (range ? "RANGE 8 PRECEDING" : "ROWS 3 PRECEDING") + ")";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 4), batch.fold(1, 4));
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < calls.size(); i++) {
                    for (long key = 0; key <= 1; key++) {
                        final ByteBuffer page = longKeyStatePage(calls.getQuick(i), key);
                        final BigInteger value = new BigInteger((key == 0 ? "-" : "") + (i < 2 ? d : e));
                        final int words = i < 2 ? 2 : 4;
                        assertSignedWords(page, value, 4);
                        Assert.assertEquals(1, page.getLong());
                        if (range) {
                            Assert.assertEquals(1, page.getLong());
                            Assert.assertEquals(key == 0 ? 1 : 3, page.getLong());
                        } else {
                            Assert.assertEquals(2, page.getLong());
                        }
                        assertSignedWords(page, value, words);
                        for (int slot = 1; !range && slot < 3; slot++) {
                            Assert.assertEquals(Long.MIN_VALUE, page.getLong());
                            for (int limb = 1; limb < words; limb++) {
                                Assert.assertEquals(0, page.getLong());
                            }
                        }
                        Assert.assertFalse(page.hasRemaining());
                    }
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(5, 6);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(5, 6));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    private static void assertSignedWords(ByteBuffer page, BigInteger value, int words) {
        for (int i = words - 1; i >= 0; i--) {
            Assert.assertEquals(value.shiftRight(i * Long.SIZE).longValue(), page.getLong());
        }
    }

    private void insertDecimalRows128And256(String d, String e) throws SqlException {
        execute("INSERT INTO base VALUES (1,0,'-" + d + "','-" + e + "'),(2,0,NULL,NULL),(3,1,'" + d + "','" + e + "'),(4,1,NULL,NULL)");
    }

    @Test
    public void testLiveViewKernelDecimalRows128And256Restarts() throws Exception {
        assertDecimal128And256Restarts(false);
    }

    @Test
    public void testLiveViewKernelDecimalRange128And256Restarts() throws Exception {
        assertDecimal128And256Restarts(true);
    }

    private void assertDecimal128And256Restarts(boolean range) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            final String d = ROWS_DECIMAL128;
            final String e = ROWS_DECIMAL256;
            final String twiceD = new BigInteger(d).shiftLeft(1).toString();
            final String twiceE = new BigInteger(e).shiftLeft(1).toString();
            final String expected = "s\ta\tv\tb\n" + twiceD + "\t" + d + "\t" + twiceE + "\t" + e + "\n-"
                    + twiceD + "\t-" + d + "\t-" + twiceE + "\t-" + e + "\n";
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DECIMAL(38,0),e DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts,k,sum(d) OVER w s,avg(d) OVER w a,"
                        + "sum(e) OVER w v,avg(e) OVER w b FROM base WINDOW w AS (PARTITION BY k ORDER BY ts "
                        + (range ? "RANGE 8 PRECEDING" : "ROWS 3 PRECEDING") + ")");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    insertDecimalRows128And256(d, e);
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(4, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (5,1,'" + d + "','" + e + "'),(6,0,'-" + d + "','-" + e + "')");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a,v,b FROM lv WHERE ts>=5::TIMESTAMP ORDER BY ts").returns(expected);
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (8,1,NULL,NULL),(9,0,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a,v,b FROM lv WHERE ts>=8::TIMESTAMP ORDER BY ts").returns(expected);
                    if (range) {
                        execute("INSERT INTO base VALUES (10,0,NULL,NULL)");
                        driveRefreshToQuiescence(job);
                        assertLiveViewScan("SELECT s,v FROM lv WHERE ts=10::TIMESTAMP").returns("s\tv\n-" + d + "\t-" + e + "\n");
                    }
                    execute("INSERT INTO base VALUES (7,1,'-" + d + "','-" + e + "')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    if (range) {
                        assertLiveViewScan("SELECT s,v FROM lv WHERE ts=8::TIMESTAMP").returns("s\tv\n" + d + "\t" + e + "\n");
                    } else {
                        assertLiveViewScan("SELECT s,a,v,b FROM lv WHERE ts=8::TIMESTAMP").returns("s\ta\tv\tb\n0\t0\t0\t0\n");
                    }
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimalRowsWideScalar() throws Exception {
        assertDecimal32And64State(false);
    }

    @Test
    public void testLiveViewKernelDecimalRangeWideScalar() throws Exception {
        assertDecimal32And64State(true);
    }

    private void assertDecimal32And64State(boolean range) throws Exception {
        assertMemoryLeak(() -> {
            createDecimalRows32And64();
            insertDecimalRows32And64();
            execute("INSERT INTO base VALUES (49,1,NULL,NULL),(50,0,0,0),(51,1,-900000000,-900000000000000000L)");
            drainWalQueue();
            final String sql = decimal32And64Sql(range ? "RANGE 50 PRECEDING" : "ROWS 31 PRECEDING");
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 48), batch.fold(1, 48));
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < calls.size(); i++) {
                    for (long key = 0; key <= 1; key++) {
                        final long value = (key == 0 ? -1 : 1) * (i < 2 ? 900000000L : 900000000000000000L);
                        final BigInteger sum = BigInteger.valueOf(value).multiply(BigInteger.valueOf(24));
                        final ByteBuffer page = longKeyStatePage(calls.getQuick(i), key);
                        if (i != 1) {
                            // SUM(DECIMAL32) and both DECIMAL64 calls accumulate 128 bits. AVG(DECIMAL32) uses 64 bits.
                            Assert.assertEquals(sum.shiftRight(64).longValue(), page.getLong());
                        }
                        Assert.assertEquals(sum.longValue(), page.getLong());
                        Assert.assertEquals(24, page.getLong());
                        Assert.assertEquals(24, page.getLong());
                        // RANGE stores the 24 live rows in logical order. ROWS stores all 31 physical slots.
                        for (int slot = 0, n = range ? 24 : 31; slot < n; slot++) {
                            if (range) {
                                Assert.assertEquals(slot * 2 + (key == 0 ? 2 : 1), page.getLong());
                            }
                            if (i < 2) {
                                Assert.assertEquals(slot < 24 ? value : Integer.MIN_VALUE, page.getInt());
                            } else {
                                Assert.assertEquals(slot < 24 ? value : Long.MIN_VALUE, page.getLong());
                            }
                        }
                        Assert.assertFalse(page.hasRemaining());
                    }
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(49, 51);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(49, 51));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    private void createDecimalRows32And64() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,d DECIMAL(9,0),e DECIMAL(18,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private void insertDecimalRows32And64() throws SqlException {
        execute("INSERT INTO base SELECT x::TIMESTAMP,x%2, CASE WHEN x%2=0 THEN -900000000 ELSE 900000000 END, "
                + "CASE WHEN x%2=0 THEN -900000000000000000L ELSE 900000000000000000L END FROM long_sequence(48)");
    }

    private static String decimal32And64Sql(String frame) {
        return "SELECT ts,k,sum(d) OVER w s,avg(d) OVER w a,sum(e) OVER w v,avg(e) OVER w b FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
    }

    @Test
    public void testLiveViewKernelDecimalRowsWideScalarRestarts() throws Exception {
        assertDecimal32And64Restarts("ROWS 31 PRECEDING", "21600000000\t864000000\t21600000000000000000\t864000000000000000", "20700000000\t20700000000000000000");
    }

    @Test
    public void testLiveViewKernelDecimalRangeWideScalarRestarts() throws Exception {
        assertDecimal32And64Restarts("RANGE 50 PRECEDING", "17100000000\t855000000\t17100000000000000000\t855000000000000000", "16200000000\t16200000000000000000");
    }

    private void assertDecimal32And64Restarts(String frame, String beforeRepair, String afterRepair) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                createDecimalRows32And64();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + decimal32And64Sql(frame));
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    insertDecimalRows32And64();
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(48, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (49,1,NULL,NULL),(50,0,0,0)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a,v,b FROM lv WHERE ts>=49::TIMESTAMP ORDER BY ts")
                            .returns("s\ta\tv\tb\n21600000000\t900000000\t21600000000000000000\t900000000000000000\n"
                                    + "-21600000000\t-864000000\t-21600000000000000000\t-864000000000000000\n");
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (61,1,0,0)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a,v,b FROM lv WHERE ts=61::TIMESTAMP")
                            .returns("s\ta\tv\tb\n" + beforeRepair + "\n");
                    execute("INSERT INTO base VALUES (51,1,-900000000,-900000000000000000L)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT s,v FROM lv WHERE ts=61::TIMESTAMP").returns("s\tv\n" + afterRepair + "\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimalRowsPhysicalSlots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-9),(2,1,NULL),(3,2,-12),(4,2,-8),(5,1,3),(6,2,NULL),(7,2,5),(8,2,6)");
            drainWalQueue();
            final String sql = decimalRowsSql();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 4), batch.fold(1, 4));
                final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                for (int i = 0; i < calls.size(); i++) {
                    final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                    Assert.assertEquals(i < 2 ? -9 : -909, page.getLong());
                    Assert.assertEquals(1, page.getLong());
                    Assert.assertEquals(2, page.getLong());
                    if (i < 2) {
                        Assert.assertEquals(3, page.remaining());
                        Assert.assertEquals(-9, page.get());
                        Assert.assertEquals(Byte.MIN_VALUE, page.get());
                        Assert.assertEquals(Byte.MIN_VALUE, page.get());
                    } else {
                        Assert.assertEquals(6, page.remaining());
                        Assert.assertEquals(-909, page.getShort());
                        Assert.assertEquals(Short.MIN_VALUE, page.getShort());
                        Assert.assertEquals(Short.MIN_VALUE, page.getShort());
                    }
                }
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(5, 8);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(5, 8));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,avg(x::DECIMAL(12,8),0) OVER (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING) a FROM base"));
        });
    }

    private static String decimalRowsSql() {
        return "SELECT ts,k,sum(x::DECIMAL(2,0)) OVER w s,avg(x::DECIMAL(2,0)) OVER w a, "
                + "sum((x * 101)::DECIMAL(4,0)) OVER w v,avg((x * 101)::DECIMAL(4,0)) OVER w b FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING)";
    }

    @Test
    public void testLiveViewKernelDecimalRowsCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"sum(x::DECIMAL(2,0))", "avg(y::DECIMAL(2,0))", "sum(x::DECIMAL(4,1))", "avg(y::DECIMAL(4,1))",
                        "sum(x::DECIMAL(9,2))", "avg(y::DECIMAL(9,2))", "sum(x::DECIMAL(18,2))", "avg(y::DECIMAL(18,2))",
                        "sum(x::DECIMAL(38,2))", "avg(y::DECIMAL(38,2))", "sum(x::DECIMAL(76,2))", "avg(y::DECIMAL(76,2))"},
                "ROWS BETWEEN 17 PRECEDING AND 5 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDecimalRowsRestartsBatchFirst() throws Exception {
        assertDecimalRowsRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelDecimalRowsRestartsLegacyFirst() throws Exception {
        assertDecimalRowsRestarts(QueryEngine.LEGACY);
    }

    private void assertDecimalRowsRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + decimalRowsSql());
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,-9),(2,1,NULL),(3,2,-12),(4,2,-8)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(4, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (5,1,3),(6,2,NULL),(7,2,5)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s::LONG s,a::LONG a,v::LONG v,b::LONG b FROM lv WHERE ts >= 5::TIMESTAMP ORDER BY ts")
                            .returns("s\ta\tv\tb\n-6\t-3\t-606\t-303\n-20\t-10\t-2020\t-1010\n-15\t-5\t-1515\t-505\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (9,2,6),(10,1,3)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s::LONG s,a::LONG a,v::LONG v,b::LONG b FROM lv WHERE ts >= 9::TIMESTAMP ORDER BY ts")
                            .returns("s\ta\tv\tb\n3\t1\t303\t101\n-3\t-1\t-303\t-101\n");
                    execute("INSERT INTO base VALUES (8,2,4)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT s::LONG s,a::LONG a,v::LONG v,b::LONG b FROM lv WHERE ts=9::TIMESTAMP")
                            .returns("s\ta\tv\tb\n15\t5\t1515\t505\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimalRowsSurvivorsOwnTheirRings() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,sum((k%20-10)::DECIMAL(2,0)) OVER (PARTITION BY k ORDER BY ts ROWS 7 PRECEDING) s FROM base", 1);
    }

    @Test
    public void testLiveViewKernelDecimalRowsFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,sum(x::DECIMAL(2,0)) OVER (PARTITION BY g,k ORDER BY ts ROWS 3 PRECEDING) s,"
                + "avg(x::DECIMAL(4,1)) OVER (PARTITION BY g,k ORDER BY ts ROWS 13 PRECEDING) a FROM base");
    }

    @Test
    public void testLiveViewKernelDecimalRowsMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("sum(k::DECIMAL(2,0)) OVER w s,avg(k::DECIMAL(4,1)) OVER w a,"
                + "sum(k::DECIMAL(9,0)) OVER w v,avg(k::DECIMAL(18,1)) OVER w b,"
                + "sum(k::DECIMAL(38,0)) OVER w c,avg(k::DECIMAL(76,1)) OVER w d,"
                + "avg(k::DECIMAL(2,0),2) OVER w e,avg(k::DECIMAL(75,1),2) OVER w f", "ROWS 31 PRECEDING");
    }

    @Test
    public void testLiveViewKernelKsumRowsCompensationBits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,9007199254740992.0),(2,2,-1),(3,1,1),(4,2,-9007199254740992.0),"
                    + "(5,2,-9007199254740992.0),(6,1,1),(7,2,1)");
            drainWalQueue();
            final String sql = "SELECT ts,ksum(x) OVER (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING) s FROM base";
            final long a = Double.doubleToRawLongBits(9007199254740992.0);
            final long negA = Double.doubleToRawLongBits(-9007199254740992.0);
            final long negOne = Double.doubleToRawLongBits(-1);
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                // Key 1 lost a low bit on addition. Key 2 lost one subtracting the departing -1.
                assertDoubleStatePage(legacy, 1, a, negOne, 2, 0, a, Double.doubleToRawLongBits(1));
                assertDoubleStatePage(legacy, 2, Double.doubleToRawLongBits(-18014398509481984.0), negOne, 2, 1, negA, negA);
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(6, 7);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(6, 7));
                    assertSamePartitionStates(legacy, other);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(1, liveViewLegacyWindowCalls("SELECT ts,ksum(x) OVER (PARTITION BY k ORDER BY ts RANGE 2 PRECEDING) s FROM base"));
        });
    }

    @Test
    public void testLiveViewKernelKsumRowsCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"ksum(x)"}, "ROWS BETWEEN 17 PRECEDING AND 5 PRECEDING");
    }

    @Test
    public void testLiveViewKernelKsumRowsRestartsBatchFirst() throws Exception {
        assertKsumRowsRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelKsumRowsRestartsLegacyFirst() throws Exception {
        assertKsumRowsRestarts(QueryEngine.LEGACY);
    }

    private void assertKsumRowsRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts,k,ksum(x) OVER w s,ksum(x) OVER e t "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING), "
                        + "e AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,9007199254740992.0),(2,2,-1),(3,1,1),(4,2,-9007199254740992.0),(5,2,-9007199254740992.0)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(5, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (6,1,1),(7,2,1)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s-9007199254740992.0 diff FROM lv WHERE ts=6::TIMESTAMP").returns("diff\n2.0\n");
                    assertLiveViewScan("SELECT s+18014398509481984.0 diff FROM lv WHERE ts=7::TIMESTAMP").returns("diff\n2.0\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (9,1,0)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,t FROM lv WHERE ts=9::TIMESTAMP").returns("s\tt\n2.0\t2.0\n");
                    execute("INSERT INTO base VALUES (8,1,3)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT s,t FROM lv WHERE ts=9::TIMESTAMP").returns("s\tt\n4.0\t4.0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelKsumRowsSurvivorsOwnTheirRings() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,ksum(CASE WHEN (ts::LONG / 1000000) % 2 = 0 THEN 9007199254740992.0 ELSE 1.0 END) "
                + "OVER (PARTITION BY k ORDER BY ts ROWS 5 PRECEDING) s FROM base", 1);
    }

    @Test
    public void testLiveViewKernelKsumRowsFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,ksum(ts::DOUBLE) OVER (PARTITION BY g,k ORDER BY ts ROWS 3 PRECEDING) a, "
                + "ksum(ts::DOUBLE) OVER (PARTITION BY g,k ORDER BY ts ROWS 13 PRECEDING) b FROM base");
    }

    @Test
    public void testLiveViewKernelKsumRowsMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("ksum(ts::DOUBLE) OVER w s", "ROWS BETWEEN 31 PRECEDING AND 3 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRowsPhysicalSlots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,-0.0),(2,2,NULL),(3,3,1e16),(4,3,-1e16),(5,3,1),(6,3,NULL),(7,3,NULL),(8,3,NULL),(9,2,-0.0),(10,3,5)");
            final long nanPayload = 0x7ff800000000beefL;
            bindVariableService.setDouble(0, Double.longBitsToDouble(nanPayload));
            execute("INSERT INTO base VALUES (11,4,$1)");
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            execute("INSERT INTO base VALUES (12,4,$1)");
            drainWalQueue();
            final String sql = "SELECT ts,sum(x) OVER w s,avg(x) OVER w a FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING)";
            final long nan = Double.doubleToRawLongBits(Double.NaN);
            final long negZero = Double.doubleToRawLongBits(-0.0);
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 8), batch.fold(1, 8));
                assertDoubleStatePage(legacy, 1, negZero, 1, 1, negZero, nan, nan);
                assertDoubleStatePage(legacy, 2, 0, 0, 1, nan, nan, nan);
                assertDoubleStatePage(legacy, 3, Double.doubleToRawLongBits(-1), 0, 0, nan, nan, nan);
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(9, 12);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(9, 12));
                    assertSamePartitionStates(legacy, other);
                }
                assertDoubleStatePage(legacy, 2, 0, 1, 2, nan, negZero, nan);
                assertDoubleStatePage(legacy, 3, Double.doubleToRawLongBits(4), 1, 1, Double.doubleToRawLongBits(5), nan, nan);
                assertDoubleStatePage(legacy, 4, 0, 0, 2, nanPayload, Double.doubleToRawLongBits(Double.POSITIVE_INFINITY), nan);
                fromLegacy.restoreFrom(legacy);
                assertSamePartitionStates(legacy, fromLegacy);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelDoubleRowsCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"sum(x)", "avg(x)", "avg(y)"}, "ROWS BETWEEN 17 PRECEDING AND 5 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRowsRestartsBatchFirst() throws Exception {
        assertDoubleRowsRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelDoubleRowsRestartsLegacyFirst() throws Exception {
        assertDoubleRowsRestarts(QueryEngine.LEGACY);
    }

    private void assertDoubleRowsRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts,k,sum(x) OVER w s,avg(x) OVER w a, "
                        + "sum(x) OVER e previous, last_value(x) OVER e last_x FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING), "
                        + "e AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 2 PRECEDING)");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,-0.0),(2,2,NULL),(3,3,1e16),(4,3,-1e16),(5,3,1),(6,3,NULL),(7,3,NULL),(8,3,NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(8, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertTrue(view.isCheckpointRestoreSucceeded());
                    Assert.assertEquals(0, view.getO3BoundaryReplayRows());
                    execute("INSERT INTO base VALUES (9,2,-0.0),(10,3,5)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a,previous,last_x FROM lv WHERE ts >= 9::TIMESTAMP ORDER BY ts")
                            .returns("s\ta\tprevious\tlast_x\n0.0\t0.0\tnull\tnull\n4.0\t4.0\tnull\tnull\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertTrue(view.isCheckpointRestoreSucceeded());
                    Assert.assertEquals(0, view.getO3BoundaryReplayRows());
                    execute("INSERT INTO base VALUES (12,3,1),(13,2,-0.0)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a,previous,last_x FROM lv WHERE ts >= 12::TIMESTAMP ORDER BY ts")
                            .returns("s\ta\tprevious\tlast_x\n5.0\t2.5\tnull\tnull\n0.0\t0.0\tnull\tnull\n");
                    execute("INSERT INTO base VALUES (11,3,3)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT s,a,previous,last_x FROM lv WHERE ts >= 11::TIMESTAMP AND k=3 ORDER BY ts")
                            .returns("s\ta\tprevious\tlast_x\n7.0\t3.5\tnull\tnull\n8.0\t2.6666666666666665\t5.0\t5.0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDoubleRowsMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("sum(ts::DOUBLE) OVER w s, avg(ts::DOUBLE) OVER w a", "ROWS 31 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRowsSurvivorsOwnTheirRings() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,sum(CASE WHEN k % 2 = 0 THEN NULL ELSE k * 0.25 END) OVER w c, "
                + "avg(x) OVER w a,sum(x) OVER w b FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 7 PRECEDING)", 1);
    }

    @Test
    public void testLiveViewKernelDoubleRowsFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,sum(ts::DOUBLE) OVER (PARTITION BY g,k ORDER BY ts ROWS 3 PRECEDING) a, "
                + "avg(ts::DOUBLE) OVER (PARTITION BY g,k ORDER BY ts ROWS 13 PRECEDING) b FROM base");
    }

    @Test
    public void testLiveViewKernelCountRowsPhysicalSlots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL),(2,1,7),(3,1,NULL),(4,1,8),(5,1,9),(6,1,NULL),(7,1,NULL),(8,1,3),(9,2,NULL)");
            drainWalQueue();
            final String sql = "SELECT ts, count(x) OVER (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING) c FROM base";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                assertCountRowsPage(legacy, 1, 1, 2, 0, 1, 0);
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(3, 9);
                for (KernelFolding other : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, other.fold(3, 9));
                    assertSamePartitionStates(legacy, other);
                }
                assertCountRowsPage(legacy, 1, 1, 2, 0, 1, 0);
                assertCountRowsPage(legacy, 2, 0, 1, 0, 0, 0);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, count(x) OVER (PARTITION BY k ORDER BY ts ROWS 1 PRECEDING) c, "
                    + "row_number() OVER (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts)) r FROM base"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,count(*) OVER (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING) c FROM base"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,count(x) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) c FROM base"));
        });
    }

    private static void assertCountRowsPage(KernelFolding folding, long key, long count, long next, int... flags) {
        final ByteBuffer page = longKeyStatePage(folding.plan.getWindowFactory().getWindowFunctions().getQuick(0), key);
        Assert.assertEquals(count, page.getLong());
        Assert.assertEquals(next, page.getLong());
        Assert.assertEquals(flags.length, page.remaining());
        for (int flag : flags) {
            Assert.assertEquals(flag, page.get());
        }
    }

    @Test
    public void testLiveViewKernelCountStarRowsBindingPlans() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'a'),(2,2,'b'),(3,1,'a'),(3,NULL,'a'),(5,2,'b')");
            drainWalQueue();
            final String[] partitions = {"g,k", "CASE WHEN k%2=0 THEN k ELSE NULL END,g"};
            for (int p = 0; p < partitions.length; p++) {
                final String key = "PARTITION BY " + partitions[p] + " ORDER BY ts ";
                final String sql = "SELECT ts,k,g,count(*) OVER a c,count(*) OVER b d,count(*) OVER e f FROM base "
                        + "WINDOW a AS (" + key + "ROWS 3 PRECEDING), b AS (" + key + "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING), "
                        + "e AS (" + key + "ROWS BETWEEN 3 PRECEDING AND 3 PRECEDING)";
                execute("CREATE LIVE VIEW fc" + p + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final String expected = windowFunctionPlan(legacy);
                    TestUtils.assertContains(expected, p == 0 ? "partition by [g,k]" : "partition by [case(");
                    for (String bounds : new String[]{"3 preceding and current row", "7 preceding and 2 preceding", "3 preceding and 3 preceding"}) {
                        TestUtils.assertContains(expected, " rows between " + bounds + ")");
                    }
                    Assert.assertEquals(expected, windowFunctionPlan(batch));
                    for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                        final JsonPlanSink json = new JsonPlanSink();
                        json.of(folding.factory, folding.context);
                        TestUtils.assertContains(json.getLine(1), expected);
                    }
                    for (int i = 0; i < 3; i++) {
                        final WindowFunction bound = legacy.plan.getWindowFactory().getWindowFunctions().getQuick(i);
                        final WindowFunction call = batch.plan.getWindowFactory().getWindowFunctions().getQuick(i);
                        Assert.assertEquals("count()", call.checkpointFunctionIdentity().getFactorySignature());
                        Assert.assertArrayEquals(bound.checkpointFunctionIdentity().getEncoded(), call.checkpointFunctionIdentity().getEncoded());
                        final var dependency = call.checkpointDependency();
                        Assert.assertTrue(dependency.isFiniteRows());
                        Assert.assertEquals(bound.checkpointDependency().getFrameLo(), dependency.getFrameLo());
                        Assert.assertEquals(bound.checkpointDependency().getFrameHi(), dependency.getFrameHi());
                        Assert.assertEquals(-dependency.getFrameLo(), dependency.getRowsPrecedingCount());
                        Assert.assertEquals(bound.getPartitionMap().getClass(), call.getPartitionMap().getClass());
                        Assert.assertFalse(call.getPartitionMap().isOpen());
                    }
                    Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                    assertSameCheckpointState(legacy, batch);
                }
            }
            final String global = "SELECT ts,count(*) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) c FROM base";
            Assert.assertEquals(1, liveViewLegacyWindowCalls(global));
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                try (KernelFolding fallback = new KernelFolding(global, selected, null)) {
                    assertWindowFunctionPlan(fallback, "count(*) over ( rows between unbounded preceding and 1 preceding)");
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelCountStarRowsBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertDeferredPartitionMapBudget("count(*)", " ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING");
        });
    }

    @Test
    public void testLiveViewKernelCountStarRowsOrdinal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP, x % 2, CASE WHEN x % 3 = 0 THEN NULL ELSE x END FROM long_sequence(20)");
            drainWalQueue();
            final String sql = "SELECT ts,count(*) OVER a c,count(*) OVER b d,count(*) OVER e f,count(x) OVER b n FROM base "
                    + "WINDOW a AS (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING), "
                    + "b AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING), "
                    + "e AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 2 PRECEDING)";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                assertSameCheckpointState(legacy, batch);
                fromLegacy.restoreFrom(legacy);
                fromBatch.restoreFrom(batch);
                final String expected = legacy.fold(4, 20);
                for (KernelFolding other : new KernelFolding[]{batch, fromBatch, fromLegacy}) {
                    Assert.assertEquals(expected, other.fold(4, 20));
                    assertSamePartitionStates(legacy, other);
                }
                // All three COUNT(*) results have saturated. The legacy payload still records every row of the key.
                for (int i = 0; i < 3; i++) {
                    final ByteBuffer page = longKeyStatePage(legacy.plan.getWindowFactory().getWindowFunctions().getQuick(i), 0);
                    Assert.assertEquals(Long.BYTES, page.remaining());
                    Assert.assertEquals(10, page.getLong());
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelCountStarRowsCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(new String[]{"count(*)", "count(x)", "count(g)"}, "ROWS BETWEEN 17 PRECEDING AND 5 PRECEDING");
    }

    @Test
    public void testLiveViewKernelCountStarRowsStateIsIndependentOfFrameWidth() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP, x % 2 FROM long_sequence(20_000)");
            drainWalQueue();
            long smallBytes = 0;
            for (int width : new int[]{2, 40_000}) {
                try (LimitedTracker tracker = new LimitedTracker()) {
                    final String sql = "SELECT ts,count(*) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN " + width + " PRECEDING AND 1 PRECEDING) c FROM base";
                    try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, tracker)) {
                        batch.fold(1, 2_000);
                        final long bytes = tracker.getUsed();
                        Assert.assertTrue(bytes > 0);
                        batch.fold(2_001, 20_000);
                        Assert.assertEquals(bytes, tracker.getUsed());
                        if (width == 2) {
                            smallBytes = bytes;
                        } else {
                            Assert.assertEquals(smallBytes, bytes);
                        }
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelCountRowsCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_COUNTS, "ROWS 17 PRECEDING");
    }

    @Test
    public void testLiveViewKernelCountRowsRestarts() throws Exception {
        assertCountRowsRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelCountStarRowsBindingRestartsLegacyFirst() throws Exception {
        assertCountRowsRestarts(QueryEngine.LEGACY);
    }

    private void assertCountRowsRestarts(QueryEngine first) throws Exception {
        final QueryEngine second = first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, count(x) OVER a c, "
                        + "count(*) OVER a s, count(*) OVER b t, count(x) OVER b n, count(*) OVER e p FROM base "
                        + "WINDOW a AS (PARTITION BY 1 ORDER BY ts ROWS 3 PRECEDING), "
                        + "b AS (PARTITION BY 1 ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING), "
                        + "e AS (PARTITION BY 1 ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 5 PRECEDING)");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,NULL),(2,7)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(2, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(second);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (4,NULL),(5,8),(6,9),(7,NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(7, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (8,NULL),(9,3),(10,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT c,p FROM lv ORDER BY ts").expectSize()
                            .returns("c\tp\n0\t0\n1\t0\n1\t0\n2\t0\n3\t0\n2\t1\n2\t1\n2\t1\n1\t1\n");
                    execute("INSERT INTO base VALUES (3,-1)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT c,s,t,n FROM lv ORDER BY ts").expectSize()
                            .returns("c\ts\tt\tn\n0\t1\t0\t0\n1\t2\t1\t0\n2\t3\t2\t1\n2\t4\t3\t2\n3\t4\t3\t2\n"
                                    + "3\t4\t3\t2\n2\t4\t3\t2\n2\t4\t3\t2\n2\t4\t3\t1\n1\t4\t3\t1\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelCountRowsSurvivorsOwnTheirRings() throws Exception {
        assertSurvivingKernelState("SELECT ts, k, count(CASE WHEN k % 2 = 0 THEN NULL ELSE ts::DOUBLE END) "
                + "OVER (PARTITION BY k ORDER BY ts ROWS 7 PRECEDING) c FROM base", 1);
    }

    @Test
    public void testLiveViewKernelCountRowsFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,count(x) OVER (PARTITION BY g,k ORDER BY ts ROWS 3 PRECEDING) a, "
                + "count(y) OVER (PARTITION BY g,k ORDER BY ts ROWS 13 PRECEDING) b FROM base");
    }

    @Test
    public void testLiveViewKernelCountRowsMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("count(CASE WHEN k = 0 THEN NULL ELSE ts::DOUBLE END) OVER w c", "ROWS 31 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRangeRestarts() throws Exception {
        assertDoubleRangeRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelDoubleRangeRestartsLegacyFirst() throws Exception {
        assertDoubleRangeRestarts(QueryEngine.LEGACY);
    }

    private void assertDoubleRangeRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, k LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts,k,sum(x) OVER w s,avg(x) OVER w a "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE 4 PRECEDING)");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,-0.0),(2,2,NULL),(3,3,1e16),(4,3,-1e16),(5,3,1),(6,4,NULL),(11,3,NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(11, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (12,2,-0.0),(13,3,5)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a FROM lv WHERE ts >= 11::TIMESTAMP ORDER BY ts")
                            .returns("s\ta\nnull\tnull\n0.0\t0.0\n4.0\t4.0\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (14,3,1),(15,2,-0.0),(16,4,-0.0)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT s,a FROM lv WHERE ts >= 14::TIMESTAMP ORDER BY ts").returns("s\ta\n5.0\t2.5\n0.0\t0.0\n0.0\t0.0\n");
                    execute("INSERT INTO base VALUES (10,3,2)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT s,a FROM lv WHERE ts >= 10::TIMESTAMP AND k <> 4 ORDER BY ts")
                            .returns("s\ta\n2.0\t2.0\n2.0\t2.0\n-0.0\t-0.0\n7.0\t3.5\n8.0\t2.6666666666666665\n0.0\t0.0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDoubleRangeCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"sum(x)", "avg(y)"}, "RANGE 4000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRangeSurvivorRings() throws Exception {
        assertSurvivingKernelState("SELECT ts, k, sum(CASE WHEN k % 2 = 0 THEN NULL ELSE k * 0.25 END) "
                + "OVER (PARTITION BY k ORDER BY ts RANGE 1000000000 PRECEDING) c FROM base", 3);
    }

    @Test
    public void testLiveViewKernelDoubleRangeFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts, g, k, avg(ts::DOUBLE) OVER (PARTITION BY g,k ORDER BY ts RANGE 10000000 PRECEDING) a, "
                + "sum(ts::DOUBLE) OVER (PARTITION BY g,k ORDER BY ts RANGE 20000000 PRECEDING) b FROM base");
    }

    @Test
    public void testLiveViewKernelFiniteDoubleBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            createWindowBindingBase();
            final String[][] frames = {
                    {"ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "rows between 7 preceding and 1 preceding"},
                    {"ROWS 3 PRECEDING", "rows between 3 preceding and current row"},
                    {"RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING", "range between 7 preceding and 2 preceding"},
                    {"RANGE 3 PRECEDING", "range between 3 preceding and current row"},
                    {ANCHORED_EXCLUDED_RANGE, "range between unbounded preceding and 1 preceding"}
            };
            for (int frame = 0; frame < frames.length; frame++) {
                final String sql = "SELECT ts,k,g,sum(x) OVER w s,avg(x) OVER w a,"
                        + "avg(CASE WHEN test_latched_counter() THEN k::DOUBLE ELSE NULL::DOUBLE END) OVER w e "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame][0] + ")";
                execute("CREATE LIVE VIEW amounts" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                final String window = " over (partition by [k] " + frames[frame][1] + ")";
                assertWindowBindingPlansAndDemand(sql, "sum(x)" + window, "avg(x)" + window, "test_latched_counter()");
                for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                        final ObjList<WindowFunction> functions = folding.plan.getWindowFactory().getWindowFunctions();
                        for (int i = 0; i < functions.size(); i++) {
                            final WindowFunction fn = functions.getQuick(i);
                            Assert.assertEquals(i == 0 ? "sum(D)" : "avg(D)", fn.checkpointFunctionIdentity().getFactorySignature());
                            Assert.assertEquals("OrderedMap", fn.getPartitionMap().getClass().getSimpleName());
                            Assert.assertEquals(selected == QueryEngine.BATCH ? 2 : frames[frame][0].startsWith("ROWS") ? 5 : 7,
                                    fn.getCheckpointKeyStartIndex());
                        }
                        if (selected == QueryEngine.BATCH) {
                            Assert.assertSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(1).getPartitionMap());
                            Assert.assertNotSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(2).getPartitionMap());
                        }
                    }
                }
            }
            for (String unit : new String[]{"ROWS", "RANGE"}) {
                final String global = "SELECT ts,sum(x) OVER w s,avg(x) OVER w a FROM base WINDOW w AS (ORDER BY ts " + unit + " 7 PRECEDING)";
                Assert.assertEquals(2, liveViewLegacyWindowCalls(global));
                try {
                    execute("CREATE LIVE VIEW unsupported FLUSH EVERY 100ms START FROM BEGINNING AS " + global);
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "incremental snapshot is not supported for this function yet");
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteDoubleBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String call : new String[]{"sum(x)", "avg(x)"}) {
                for (String frame : new String[]{" ROWS 7 PRECEDING", " RANGE 7 PRECEDING", " " + ANCHORED_EXCLUDED_RANGE}) {
                    assertDeferredPartitionMapBudget(call, frame);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteDoubleBindingRowsCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(new String[]{"avg(x)", "sum(x)", "sum(y)", "avg(y)"}, "ROWS BETWEEN 17 PRECEDING AND 5 PRECEDING");
    }

    @Test
    public void testLiveViewKernelFiniteDoubleBindingRangeCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(new String[]{"sum(x)", "avg(x)", "avg(y)", "sum(y)"}, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelFiniteCountBindingsRetainPlansAndDemand() throws Exception {
        // Both legacy ring values exceed this limit; the native pointer value and INT key fit.
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            createWindowBindingBase();
            for (String frame : new String[]{"ROWS", "RANGE"}) {
                final boolean rows = frame.equals("ROWS");
                final String sql = "SELECT ts,k,g,count(g) OVER w names,"
                        + "count(CASE WHEN test_latched_counter() THEN k::DOUBLE ELSE NULL::DOUBLE END) OVER w vals "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + " BETWEEN 7 PRECEDING AND 2 PRECEDING)";
                execute("CREATE LIVE VIEW c" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                assertWindowBindingPlansAndDemand(sql, "count(g) over (partition by [k] "
                        + (rows ? "rows between 7 preceding and 1 preceding)" : "range between 7 preceding and 2 preceding)"), "test_latched_counter()");
                for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                        final ObjList<WindowFunction> functions = folding.plan.getWindowFactory().getWindowFunctions();
                        for (int i = 0; i < functions.size(); i++) {
                            final WindowFunction call = functions.getQuick(i);
                            Assert.assertEquals(-7, call.checkpointDependency().getFrameLo());
                            Assert.assertEquals(-2, call.checkpointDependency().getFrameHi());
                            Assert.assertEquals("OrderedMap", call.getPartitionMap().getClass().getSimpleName());
                            final int keyStart = selected == QueryEngine.BATCH ? 2 : rows ? 4 : 6;
                            Assert.assertEquals(keyStart, call.getCheckpointKeyStartIndex());
                        }
                    }
                }
            }
            final String current = "SELECT ts,count(g) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN CURRENT ROW AND CURRENT ROW) n FROM base";
            Assert.assertEquals(1, liveViewLegacyWindowCalls(current));
            try {
                execute("CREATE LIVE VIEW unsnapshottable FLUSH EVERY 100ms START FROM BEGINNING AS " + current);
                Assert.fail();
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "incremental snapshot is not supported for this function yet");
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteCountBindingsDeferPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertDeferredPartitionMapBudget("count(g)", " ROWS 7 PRECEDING");
            assertDeferredPartitionMapBudget("count(g)", " RANGE 7 PRECEDING");
            for (String frame : new String[]{"ROWS 17 PRECEDING", "RANGE 4000000000 PRECEDING", ANCHORED_EXCLUDED_RANGE}) {
                final String sql = "SELECT ts,g,k" + kernelCalls(LIVE_VIEW_KERNEL_COUNTS, "w", "")
                        + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
                Assert.assertEquals(frame, 0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    @Test
    public void testLiveViewKernelCountRangeWrapsAndRestores() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT (CASE WHEN x < 161 THEN (x - 1) / 4 ELSE 1000 + (x - 161) / 2 END)::TIMESTAMP, "
                    + "CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END FROM long_sequence(224)");
            drainWalQueue();
            final String sql = "SELECT ts, g, count(*) OVER w c, count(CASE WHEN g = 'a' THEN NULL ELSE ts::DOUBLE END) OVER w n, "
                    + "count((CASE WHEN ts::LONG % 3 = 0 THEN NULL WHEN g = 'a' THEN '' ELSE g END)::VARCHAR) OVER w v "
                    + "FROM base WINDOW w AS (PARTITION BY g ORDER BY ts RANGE 5 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, count(*) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 1 PRECEDING) c FROM base"));
            try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                long first = 0;
                for (long last : new long[]{2, 5, 15, 39}) {
                    Assert.assertEquals(legacy.fold(first, last), batch.fold(first, last));
                    assertSameCheckpointState(legacy, batch);
                    first = last + 1;
                }
                fromBatch.restoreFrom(batch);
                fromLegacy.restoreFrom(legacy);
                final String expected = legacy.fold(first, 1031);
                Assert.assertEquals(expected, batch.fold(first, 1031));
                Assert.assertEquals(expected, fromLegacy.fold(first, 1031));
                Assert.assertEquals(expected, fromBatch.fold(first, 1031));
                assertSamePartitionStates(legacy, batch);
                assertSamePartitionStates(legacy, fromLegacy);
                assertSamePartitionStates(legacy, fromBatch);
            }
        });
    }

    @Test
    public void testLiveViewKernelCountRangeNullableRestarts() throws Exception {
        assertCountRangeNullableRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelCountRangeNullableRestartsLegacyFirst() throws Exception {
        assertCountRangeNullableRestarts(QueryEngine.LEGACY);
    }

    private void assertCountRangeNullableRestarts(QueryEngine first) throws Exception {
        final QueryEngine second = first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x DOUBLE, s SYMBOL, d DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String sql = "SELECT ts, count(x) OVER w a, count(s) OVER w b, count(d) OVER w c "
                        + "FROM base WINDOW w AS (PARTITION BY g ORDER BY ts RANGE 4 PRECEDING)";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,'a',NULL,NULL,NULL), (2,'a',7,NULL,0), (3,'b',NULL,'s',NULL), (4,'a',NULL,'v',NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(4, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(second);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (6,'a',0,NULL,NULL), (7,'a',NULL,NULL,1), (8,'b',NULL,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(8, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (10,'a',NULL,'w',3), (11,'a',NULL,NULL,NULL), (20,'a',NULL,NULL,NULL)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a,b,c FROM lv ORDER BY ts")
                            .expectSize().returns("a\tb\tc\n0\t0\t0\n1\t0\t1\n0\t1\t0\n1\t1\t1\n"
                                    + "2\t1\t1\n1\t1\t1\n0\t0\t0\n1\t1\t2\n0\t1\t2\n0\t0\t0\n");
                    // Restoring the old root to insert this row changes both frames ending at 6 and 7.
                    execute("INSERT INTO base VALUES (5,'a',2,'late',4)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a,b,c FROM lv WHERE ts BETWEEN 5::TIMESTAMP AND 8::TIMESTAMP ORDER BY ts")
                            .returns("a\tb\tc\n2\t2\t2\n3\t2\t2\n2\t2\t2\n0\t0\t0\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelCountRangeNullableCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_COUNTS, "RANGE 4000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelCountRangeCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"count(*)"}, "RANGE 4000000000 PRECEDING");
    }

    @Test
    public void testLiveViewKernelCountRangeMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("count(*) OVER w c, count(CASE WHEN k = 0 THEN NULL ELSE ts::DOUBLE END) OVER w n", "RANGE 500 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDoubleRangeMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("sum(ts::DOUBLE) OVER w s, avg(ts::DOUBLE) OVER w a", "RANGE 500 PRECEDING");
    }

    private void assertFrameMemoryIsBounded(String projections, String frame) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP, x % 5 FROM long_sequence(64_000)");
            drainWalQueue();
            final String sql = "SELECT ts, " + projections + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
            try (LimitedTracker tracker = new LimitedTracker()) {
                try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, tracker);
                     var allocations = TestUtils.threadAllocationScope()) {
                    batch.fold(1, 4_000);
                    final long stableBytes = tracker.getUsed();
                    Assert.assertTrue(stableBytes > 0);
                    int cleanFolds = 0;
                    // Fold at least 20,000 new rows. Allow more rounds for JIT one-off allocations to settle.
                    for (int lo = 4_001; lo < 64_000 && (lo < 24_000 || cleanFolds < 3); lo += 2_000) {
                        final long[] bytes = allocationsOfFold(batch, allocations.getBean(), lo, lo + 1_999, 2_000);
                        cleanFolds = bytes[0] == 0 ? cleanFolds + 1 : 0;
                        Assert.assertEquals("the frame has reached its maximum size", stableBytes, tracker.getUsed());
                    }
                    Assert.assertTrue("three consecutive folds with no heap allocation", cleanFolds >= 3);
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testLiveViewKernelCountRangeSharesChunksAndRestarts() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            final AtomicInteger legacyCalls = observeLegacyWindowCalls();
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                        + "SELECT ts, count(*) OVER (PARTITION BY g ORDER BY ts RANGE 100000 PRECEDING) c FROM base");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    // Irregular timestamp increments keep the first chunk large enough to measure sharing by data bytes.
                    execute("INSERT INTO base SELECT (CASE WHEN x <= 4 THEN x ELSE x * 10 + (x * 13 % 7) END)::TIMESTAMP, 'g' FROM long_sequence(4096)");
                    driveRefreshToQuiescence(job);
                    final LiveViewInstance lv = engine.getLiveViewRegistry().getViewInstance("lv");
                    final long firstBytes = checkpointDataBytes(lv);
                    execute("INSERT INTO base SELECT ((4096 + x) * 10 + ((4096 + x) * 13 % 7))::TIMESTAMP, 'g' FROM long_sequence(200)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(42962, lv.getHeadCheckpointMaxTs());
                    final long delta = checkpointDataBytes(lv) - firstBytes;
                    Assert.assertTrue("timestamp chunks shared across count checkpoints, first=" + firstBytes + ", delta=" + delta,
                            delta > 0 && 3 * delta < firstBytes);
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (100003, 'g'), (100003, 'g')");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(100003, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (100004, 'g'), (200005, 'g')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT c FROM lv WHERE ts >= 100003::TIMESTAMP ORDER BY ts, c")
                            .returns("c\n4295\n4296\n4296\n1\n");
                    Assert.assertEquals(0, legacyCalls.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelLagRouting() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            Assert.assertEquals(0, liveViewLegacyWindowCalls(kernelSql(LIVE_VIEW_KERNEL_LAG, "PARTITION BY g")));
            Assert.assertEquals(0, liveViewLegacyWindowCalls(kernelSql(LIVE_VIEW_KERNEL_TYPED_LAG, "PARTITION BY g")));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, lag(k) OVER w v FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, lag(k) OVER (PARTITION BY g ORDER BY ts ROWS 1 PRECEDING) v, "
                    + "row_number() OVER w n FROM base WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))"));
            Assert.assertEquals(0, liveViewLegacyWindowCalls(kernelSql(new String[]{"lag(k, 1, g::VARCHAR::LONG)"}, "PARTITION BY g")));
            for (String call : new String[]{"lag(k, 2)", "lag(k, 1) IGNORE NULLS", "lag(k, 3) IGNORE NULLS",
                    "lag(k::DECIMAL(2,0))", "lag(k::DECIMAL(4,0))", "lag(k::DECIMAL(9,0))"}) {
                Assert.assertEquals(call, 0, liveViewLegacyWindowCalls(kernelSql(new String[]{call}, "PARTITION BY g")));
            }
            for (String call : new String[]{"lag(g)", "lag(k::DECIMAL(38,2))", "lag(k::DECIMAL(76,2))"}) {
                Assert.assertEquals(call, 1, liveViewLegacyWindowCalls(kernelSql(new String[]{call}, "PARTITION BY g")));
            }
        });
    }

    @Test
    public void testLiveViewKernelLagReadsTheDefaultFromItsOwnRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,g SYMBOL,k LONG,backup LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'a',8,-11),(2,'b',12,-22),(3,'a',14,-33),(4,'c',NULL,-44),"
                    + "(5,'c',16,-55),(6,'d',NULL,NULL),(7,'e',7,-77),(8,'b',10,-88)");
            drainWalQueue();
            final String sql = "SELECT ts,lag(k,1,backup) OVER w v,lag(k,1,backup + 3L) OVER w u FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ROWS 1 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(6, 8), batch.fold(6, 8));
                assertSamePartitionStates(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewKernelLagFallibleDefaultReadsOnlyMissingOffsets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k INT,v LONG,d VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,10,'-11'),(2,2,NULL,'-22'),(3,1,NULL,'skip'),(4,2,40,'skip'),"
                    + "(5,3,50,'-55'),(6,1,60,'skip'),(7,4,70,'bad_default'),(8,4,80,'-88')");
            drainWalQueue();
            final String sql = "SELECT ts,lag(v,1,d::DECIMAL(18,0)::LONG) OVER w l,lag(v::DECIMAL(18,0),1,d::DECIMAL(18,0)) OVER w dec"
                    + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 1 PRECEDING)";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(3, 4), batch.fold(3, 4));
                assertSamePartitionStates(legacy, batch);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(5, 6), batch.fold(5, 6));
                assertSamePartitionStates(legacy, batch);
                try (KernelFolding checkpoint = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    checkpoint.restoreFrom(batch);
                    TestUtils.assertContains(assertSameFoldCastError(legacy, batch, 7, 7), "bad_default");
                    batch.restoreFrom(checkpoint);
                    Assert.assertEquals(checkpoint.fold(8, 8), batch.fold(8, 8));
                    assertSamePartitionStates(checkpoint, batch);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelLagReportsKeyThenCurrentValueThenMissingDefault() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k VARCHAR,v VARCHAR,d VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'1','10','-1'),(2,'1','11','unused'),(3,'key_error','value_error','default_error'),"
                    + "(4,'2','value_error','default_error'),(5,'3','13','default_error'),(6,'4','14','early_default'),(7,'late_key','15','-15')");
            drainWalQueue();
            final String sql = "SELECT ts,lag(v::DECIMAL(18,0),1,d::DECIMAL(18,0)) OVER "
                    + "(PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts ROWS 1 PRECEDING) l FROM base";
            try (KernelFolding seed = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                seed.fold(1, 2);
                final String[] errors = {"key_error", "value_error", "default_error"};
                for (int i = 0; i < errors.length; i++) {
                    legacy.restoreFrom(seed);
                    batch.restoreFrom(seed);
                    TestUtils.assertContains(assertSameFoldCastError(legacy, batch, 3 + i, 3 + i), errors[i]);
                }
                legacy.restoreFrom(seed);
                batch.restoreFrom(seed);
                TestUtils.assertContains(assertSameFoldCastError(legacy, batch, 6, 7), "early_default");
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelLagPayloadAndRestore() throws Exception {
        assertKernelStateMatchesLegacyAndRestoresAcrossEngines(LIVE_VIEW_KERNEL_LAG,
                Arrays.copyOf(LIVE_VIEW_KERNEL_PARTITIONS, LIVE_VIEW_KERNEL_VIEWS));
    }

    @Test
    public void testLiveViewKernelLagFixedWidthPayloadAndRestore() throws Exception {
        assertKernelStateMatchesLegacyAndRestoresAcrossEngines(
                new String[]{"lag(x)", "lag(k::DATE)", "lag(k::TIMESTAMP)", "lag(k::TIMESTAMP_NS)", "lag(x::DECIMAL(18,2))"},
                Arrays.copyOf(LIVE_VIEW_KERNEL_PARTITIONS, LIVE_VIEW_KERNEL_VIEWS)
        );
    }

    @Test
    public void testLiveViewKernelLagFixedWidthCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_TYPED_LAG, "ROWS 1 PRECEDING");
    }

    @Test
    public void testLiveViewKernelLagCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_LAG, "ROWS 1 PRECEDING");
    }

    @Test
    public void testLiveViewKernelLagAnchoredCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_ANCHORED_LAG);
    }

    @Test
    public void testLiveViewKernelLagAnchoredRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_ANCHORED_LAG);
    }

    @Test
    public void testLiveViewKernelLagAnchoredRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_ANCHORED_LAG);
    }

    @Test
    public void testLiveViewKernelLagRestoresAcrossEnginesBatchFirst() throws Exception {
        assertUnanchoredLagRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelLagRestoresAcrossEnginesLegacyFirst() throws Exception {
        assertUnanchoredLagRestarts(QueryEngine.LEGACY);
    }

    @Test
    public void testLiveViewKernelRowNumberRestoresAcrossEnginesBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_ROW_NUMBER);
    }

    @Test
    public void testLiveViewKernelRowNumberRestoresAcrossEnginesLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_ROW_NUMBER);
    }

    @Test
    public void testLiveViewKernelRowNumberAllocatesNothingPerRow() throws Exception {
        assertKernelFoldsAllocateNothingPerRow(LIVE_VIEW_KERNEL_ROW_NUMBER);
    }

    @Test
    public void testLiveViewKernelLagAllocatesNothingPerRow() throws Exception {
        assertKernelFoldsAllocateNothingPerRow(LIVE_VIEW_KERNEL_LAG);
    }

    @Test
    public void testLiveViewKernelRunningExtremaAllocateNothingPerRow() throws Exception {
        assertKernelFoldsAllocateNothingPerRow(new String[]{"min(nullif(k, 1)::TIMESTAMP)", "max(x::DECIMAL(72,2))"});
    }

    private void assertKernelFoldsAllocateNothingPerRow(String[] calls) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, g, k, x) SELECT (x * 1_000_000)::TIMESTAMP, ('s' || (x % 13))::SYMBOL, x % 701, x / 4.0 FROM long_sequence(6_000)");
            drainWalQueue();
            try (KernelFolding batch = new KernelFolding(kernelSql(calls, "PARTITION BY g", "PARTITION BY k"), QueryEngine.BATCH, null);
                 var allocations = TestUtils.threadAllocationScope()) {
                // Class initialization and JIT compilation can charge one-off allocations to this thread, so the
                // folds repeat until three consecutive ones allocate nothing while their rows fold
                int cleanRounds = 0;
                for (int pass = 0; pass < 10 && cleanRounds < 3; pass++) {
                    // an opening of one batch and one of three take the same buffers, which this context does not
                    // keep across openings, and nothing for their rows or their batches
                    final long[] oneBatch = allocationsOfFold(batch, allocations.getBean(), 4_000_000_001L, 6_000_000_000L, 2_000);
                    final long[] threeBatches = allocationsOfFold(batch, allocations.getBean(), 1, 6_000_000_000L, 6_000);
                    if (pass > 0) {
                        cleanRounds = oneBatch[0] == 0 && threeBatches[0] == 0 && oneBatch[1] == threeBatches[1] ? cleanRounds + 1 : 0;
                    }
                }
                Assert.assertEquals("zero-allocation folds", 3, cleanRounds);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningCountBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, Long.BYTES);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_RUNNING_COUNTS, "ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelRunningCountBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_RUNNING_COUNTS);
    }

    @Test
    public void testLiveViewKernelRunningCountBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_RUNNING_COUNTS);
    }

    @Test
    public void testLiveViewKernelRunningCountBindingPlansAndDemand() throws Exception {
        assertMemoryLeak(() -> {
            createWindowBindingBase();
            final String sql = "SELECT ts,k,g,count(*) OVER w star,count(g) OVER w names,"
                    + "count(CASE WHEN test_latched_counter() THEN k::DOUBLE ELSE NULL::DOUBLE END) OVER w vals "
                    + "FROM base WINDOW w AS (PARTITION BY g,k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            execute("CREATE LIVE VIEW cv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            // The global running binding has no restorable codec.
            Assert.assertEquals(1, liveViewLegacyWindowCalls("SELECT ts,count(*) OVER (ORDER BY ts) a FROM base"));
            assertWindowBindingPlansAndDemand(sql,
                    "count(*) over (partition by [g,k] rows between unbounded preceding and current row)",
                    "count(g) over (partition by [g,k] rows between unbounded preceding and current row)", "test_latched_counter()");
        });
    }

    private void assertWindowBindingPlansAndDemand(String sql, String... expectedFragments) throws Exception {
        assertWindowBindingPlansAndDemand(sql, 6, 0, expectedFragments);
    }

    private void assertWindowBindingPlansAndDemand(String sql, int evaluations, String... expectedFragments) throws Exception {
        assertWindowBindingPlansAndDemand(sql, evaluations, 0, expectedFragments);
    }

    private void assertWindowBindingPlansAndDemand(String sql, int evaluations, int extraReleased, String... expectedFragments) throws Exception {
        String expectedPlan = null;
        String expectedRows = null;
        final List<byte[]> roots = new ArrayList<>();
        final List<byte[]> states = new ArrayList<>();
        for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            final AtomicInteger closed = new AtomicInteger();
            final AtomicInteger scalarReads = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onClose() {
                    closed.incrementAndGet();
                }

                @Override
                public void onScalarGet() {
                    scalarReads.incrementAndGet();
                }
            });
            try {
                final int beforeClose;
                try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                    final String displayed = windowFunctionPlan(folding);
                    if (selected == QueryEngine.LEGACY) {
                        expectedPlan = displayed;
                        for (String fragment : expectedFragments) {
                            TestUtils.assertContains(displayed, fragment);
                        }
                    } else {
                        Assert.assertEquals(expectedPlan, displayed);
                    }
                    final JsonPlanSink json = new JsonPlanSink();
                    json.of(folding.factory, folding.context);
                    TestUtils.assertContains(json.getLine(1), displayed);
                    final String actualRows = folding.fold(1, 3) + folding.fold(4, 6);
                    final ObjList<WindowFunction> functions = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < functions.size(); i++) {
                        final WindowFunction call = functions.getQuick(i);
                        Assert.assertTrue(call.supportsCheckpointState());
                        if (selected == QueryEngine.LEGACY) {
                            roots.add(call.checkpointFunctionIdentity().getEncoded());
                            states.add(KernelFolding.snapshot(call));
                        } else {
                            Assert.assertArrayEquals(roots.get(i), call.checkpointFunctionIdentity().getEncoded());
                            Assert.assertArrayEquals(states.get(i), KernelFolding.snapshot(call));
                        }
                    }
                    if (selected == QueryEngine.LEGACY) {
                        expectedRows = actualRows;
                    } else {
                        Assert.assertEquals(expectedRows, actualRows);
                    }
                    Assert.assertEquals(evaluations, TestLatchedCounterFunctionFactory.getCount());
                    // BATCH may compute the argument without its function, which it otherwise calls once for each evaluation
                    Assert.assertTrue(selected + " scalar reads: " + scalarReads.get(),
                            scalarReads.get() == evaluations || selected == QueryEngine.BATCH && scalarReads.get() == 0);
                    beforeClose = closed.get();
                }
                // BATCH owns the native argument and the scalar expression retained solely for EXPLAIN.
                // A PARTITION BY expression is also compiled once for LiveViewCheckpointKeyProjector (extraReleased = 1).
                Assert.assertEquals(selected + " released arguments", (selected == QueryEngine.LEGACY ? 1 : 2) + extraReleased, closed.get() - beforeClose);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        }
    }

    private void createWindowBindingBase() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES (1,1,'a',1),(2,2,'b',2),(3,1,'a',3),(4,1,NULL,4),(4,1,NULL,NULL),(6,NULL,'a',6)");
        drainWalQueue();
    }

    @Test
    public void testLiveViewKernelRunningCountBindingComputedKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,6,'a'),(2,7,'a'),(3,6,'a'),(4,NULL,'a'),(5,9,NULL),(6,6,'a')");
            drainWalQueue();
            // Acquired window stages also accept computed partition keys. Both fused counters render them.
            final String key = "PARTITION BY CASE WHEN k%2=0 THEN k ELSE NULL END,g ORDER BY ts";
            final String sql = "SELECT ts,row_number() OVER w rn,count(*) OVER w n,count(abs(k)) OVER w v, "
                    + "count(g) OVER wr c,count(abs(k)) OVER wt t FROM base WINDOW w AS (" + key + "), "
                    + "wr AS (" + key + " ROWS 3 PRECEDING),wt AS (" + key + " RANGE 3 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(windowFunctionPlan(legacy), windowFunctionPlan(batch));
                TestUtils.assertContains(windowFunctionPlan(batch), "case(");
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                assertSameCheckpointState(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningCountBindingDefersPartitionMapAllocation() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertDeferredPartitionMapBudget("count(*)", "");
        });
    }

    @Test
    public void testLiveViewKernelRowNumberComputedPartitionPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'a'),(2,2,'b'),(3,1,'a'),(5,2,'b')");
            drainWalQueue();
            // The acquired stage accepts a computed key, so its getter can report ownership and actual row demand.
            final String sql = "SELECT ts,row_number() OVER (PARTITION BY CASE WHEN test_latched_counter() THEN k ELSE k+1 END,g ORDER BY ts) rn FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final AtomicInteger scalarReads = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public void onScalarGet() {
                        scalarReads.incrementAndGet();
                    }
                });
                try {
                    try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                        assertWindowFunctionPlan(folding, "row_number() over (partition by [case([test_latched_counter(),k,k+1]),g])");
                        Assert.assertEquals("1970-01-01T00:00:00.000001Z\t1\n1970-01-01T00:00:00.000002Z\t1\n"
                                + "1970-01-01T00:00:00.000003Z\t2\n1970-01-01T00:00:00.000005Z\t2\n", folding.fold(1, 5));
                        Assert.assertEquals(4, TestLatchedCounterFunctionFactory.getCount());
                        // BATCH may compute the key without its function, which it otherwise calls once for each row
                        Assert.assertTrue(selected + " scalar key reads: " + scalarReads.get(),
                                scalarReads.get() == 4 || selected == QueryEngine.BATCH && scalarReads.get() == 0);
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRowNumberDefersPartitionMapAllocation() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertDeferredPartitionMapBudget("row_number()", "");
        });
    }

    @Test
    public void testLiveViewKernelRowNumberKeepsMapOrderAcrossSweeps() throws Exception {
        // The LONG key fits the configured limit by itself, but its count and tombstone force an ordered map.
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, Long.BYTES);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_ROW_NUMBER, "ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelRowNumberRetainsCompilerMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'a'),(2,2,'b'),(3,1,'a'),(5,2,'b')");
            drainWalQueue();
            final String[] keys = {"", "k", "g,k"};
            final int[][] keyTypes = {{}, {ColumnType.INT}, {ColumnType.STRING, ColumnType.INT}};
            for (int i = 0; i < keys.length; i++) {
                final String key = keys[i];
                final String sql = "SELECT ts,k,g,row_number() OVER w rn FROM base WINDOW w AS ("
                        + (key.isEmpty() ? "ORDER BY ts)" : "PARTITION BY " + key + " ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))");
                if (!key.isEmpty()) {
                    execute("CREATE LIVE VIEW rn" + i + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final WindowFunction bound = legacy.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                    final WindowFunction call = batch.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                    Assert.assertEquals(ColumnType.LONG, call.getType());
                    Assert.assertEquals(bound.getName(), call.getName());
                    Assert.assertEquals(bound.getPassCount(), call.getPassCount());
                    Assert.assertTrue(call.supportsCheckpointState());
                    Assert.assertFalse(call.isCheckpointStateless());
                    Assert.assertEquals(bound.checkpointStateFormatVersion(), call.checkpointStateFormatVersion());
                    Assert.assertEquals(bound.checkpointRingValueKind(), call.checkpointRingValueKind());
                    Assert.assertEquals(bound.checkpointRingScalarWords(), call.checkpointRingScalarWords());
                    Assert.assertEquals("row_number()", call.checkpointFunctionIdentity().getFactorySignature());
                    Assert.assertArrayEquals(bound.checkpointFunctionIdentity().getEncoded(), call.checkpointFunctionIdentity().getEncoded());
                    final var expected = bound.checkpointDependency();
                    final var actual = call.checkpointDependency();
                    Assert.assertEquals(expected.getKind(), actual.getKind());
                    Assert.assertEquals(expected.getFrameLo(), actual.getFrameLo());
                    Assert.assertEquals(expected.getFrameHi(), actual.getFrameHi());
                    Assert.assertEquals(expected.getStateExtentLo(), actual.getStateExtentLo());
                    Assert.assertEquals(expected.getPartitionSignature(), actual.getPartitionSignature());
                    Assert.assertEquals(expected.getOrderSignature(), actual.getOrderSignature());
                    Assert.assertEquals(expected.supportsKeyReset(), actual.supportsKeyReset());
                    if (key.isEmpty()) {
                        Assert.assertNull(call.getPartitionMap());
                        Assert.assertNull(call.getCheckpointKeyColumnTypes());
                    } else {
                        Assert.assertEquals(bound.getPartitionMap().getClass(), call.getPartitionMap().getClass());
                        Assert.assertFalse(call.getPartitionMap().isOpen());
                        Assert.assertEquals(bound.getCheckpointKeyStartIndex(), call.getCheckpointKeyStartIndex());
                        Assert.assertEquals(keyTypes[i].length, call.getCheckpointKeyColumnTypes().getColumnCount());
                        for (int k = 0; k < keyTypes[i].length; k++) {
                            Assert.assertEquals(keyTypes[i][k], call.getCheckpointKeyColumnTypes().getColumnType(k));
                        }
                    }
                    final String plan = key.isEmpty() ? "row_number()" : "row_number() over (partition by [" + key + "])";
                    assertWindowFunctionPlan(legacy, plan);
                    assertWindowFunctionPlan(batch, plan);
                    Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                    assertSameCheckpointState(legacy, batch);
                }
            }
            final String fallback = "SELECT ts,k,row_number() OVER (PARTITION BY k ORDER BY ts) rn,"
                    + "count(k) OVER (PARTITION BY k ORDER BY ts) ck,ksum(k::DOUBLE) OVER (PARTITION BY k ORDER BY ts RANGE 2 PRECEDING) s FROM base";
            Assert.assertEquals(3, liveViewLegacyWindowCalls(fallback));
            try (KernelFolding legacy = new KernelFolding(fallback, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(fallback, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                for (int i = 0; i < 2; i++) {
                    final WindowFunction expected = legacy.plan.getWindowFactory().getWindowFunctions().getQuick(i);
                    final WindowFunction actual = batch.plan.getWindowFactory().getWindowFunctions().getQuick(i);
                    Assert.assertArrayEquals(expected.checkpointFunctionIdentity().getEncoded(), actual.checkpointFunctionIdentity().getEncoded());
                    Assert.assertArrayEquals(KernelFolding.snapshot(expected), KernelFolding.snapshot(actual));
                }
            }
        });
    }

    private static void configurePartitionMapBudget() {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 1 << 16);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 4 << 20);
    }

    private static void assertDeferredPartitionMapBudget(String call, String frame) throws SqlException {
        for (String key : new String[]{"k", "g,k"}) {
            final String sql = "SELECT ts," + call + " OVER (PARTITION BY " + key + " ORDER BY ts" + frame + ") n FROM base";
            try (KernelFolding ignored = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                // Warm the reader and compiler before limiting this compilation.
            }
            final long previous = Unsafe.getRssMemLimit();
            try {
                // Opening either map needs more than the allowed headroom.
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 128L * 1024);
                try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertFalse(sql, batch.plan.getWindowFactory().getWindowFunctions().getQuick(0).getPartitionMap().isOpen());
                }
            } finally {
                Unsafe.setRssMemLimit(previous);
            }
        }
    }

    private static void assertWindowFunctionPlan(KernelFolding folding, String function) {
        Assert.assertEquals('[' + function + ']', windowFunctionPlan(folding));
        final JsonPlanSink json = new JsonPlanSink();
        json.of(folding.factory, folding.context);
        TestUtils.assertContains(json.getLine(1), function);
    }

    private static String windowFunctionPlan(KernelFolding folding) {
        final TextPlanSink text = new TextPlanSink();
        text.of(folding.factory, folding.context);
        for (int i = 1; i <= text.getLineCount(); i++) {
            final String line = text.getLine(i).toString().trim();
            if (line.startsWith("functions: ")) {
                return line.substring("functions: ".length());
            }
        }
        throw new AssertionError("window functions missing from EXPLAIN");
    }

    @Test
    public void testLiveViewKernelRowNumberCheckpointsMatchLegacy() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_ROW_NUMBER);
    }

    @Test
    public void testLiveViewKernelRunningCheckpointsMatchLegacy() throws Exception {
        // Legacy's fused anchor map exceeds the default unordered-map entry cap while batch's unfused anchor map fits;
        // force OrderedMap on both engines so frontier sweeps append residual data records in identical order.
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, Long.BYTES);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_RUNNING);
    }

    @Test
    public void testLiveViewKernelRunningRestoresAcrossEnginesBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_RUNNING);
    }

    @Test
    public void testLiveViewKernelRunningRestoresAcrossEnginesLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_RUNNING);
    }

    private void assertUnanchoredLagRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_PARTITION_COMPACT_THRESHOLD, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            final AtomicInteger legacyCalls = observeLegacyWindowCalls();
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String[] frames = {"ROWS 1 PRECEDING", "RANGE 1 PRECEDING"};
                for (int i = 0; i < frames.length; i++) {
                    execute("CREATE LIVE VIEW lv" + i + " FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, g, k"
                            + kernelCalls(LIVE_VIEW_KERNEL_LAG, "w", "") + kernelCalls(LIVE_VIEW_KERNEL_TYPED_LAG, "w", "t")
                            + ", lag(k,1,k + 101L) OVER w dynamic_default,"
                            + " lag(k,1,(CASE WHEN k=12 THEN 'unused'::VARCHAR ELSE (k + 101L)::VARCHAR END)::DECIMAL(18,0)::LONG) OVER w fallible_default"
                            + " FROM base WINDOW w AS (PARTITION BY g ORDER BY ts " + frames[i] + ')');
                }
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1, 'a', 8), (2, 'b', NULL), (3, 'a', 12)");
                    driveRefreshToQuiescence(job);
                    for (int i = 0; i < frames.length; i++) {
                        final LiveViewInstance lv = engine.getLiveViewRegistry().getViewInstance("lv" + i);
                        Assert.assertNull(lv.getAnchorWindow());
                        Assert.assertEquals(3, lv.getHeadCheckpointMaxTs());
                    }
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    for (int i = 0; i < frames.length; i++) {
                        final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv" + i);
                        Assert.assertTrue(view.isCheckpointRestoreSucceeded());
                        Assert.assertEquals(0, view.getO3BoundaryReplayRows());
                    }
                    execute("INSERT INTO base VALUES (5, 'a', 20), (6, 'b', 17)");
                    driveRefreshToQuiescence(job);
                    for (int i = 0; i < frames.length; i++) {
                        assertNoRefreshFaults("lv" + i);
                        assertLiveViewScan("SELECT c0, c1, c0t f, c1t::LONG d, c2t::LONG us, c3t::LONG ns, c4t dec FROM lv" + i + " ORDER BY ts")
                                .expectSize().returns("c0\tc1\tf\td\tus\tns\tdec\nnull\t-9\t-0.25\t123\t13\t13000\t-19.25\n"
                                        + "null\t-9\t-0.25\t123\t13\t13000\t-19.25\n8\t8\t8.0\t8\t8\t8\t8.00\n"
                                        + "12\t12\t12.0\t12\t12\t12\t12.00\nnull\tnull\tnull\tnull\tnull\tnull\t\n");
                    }
                    execute("INSERT INTO base VALUES (7, 'c', 21)");
                    driveRefreshToQuiescence(job);
                    for (int i = 0; i < frames.length; i++) {
                        for (String column : new String[]{"dynamic_default", "fallible_default"}) {
                            assertLiveViewScan("SELECT " + column + " v FROM lv" + i + " ORDER BY ts")
                                    .expectSize().returns("v\n109\nnull\n8\n12\nnull\n122\n");
                        }
                    }
                    // The later rows of d bound the ROWS repair. It crosses the roots at 6 and 7, then reads the
                    // default of e from its own row in the same batch.
                    execute("INSERT INTO base VALUES (8, 'e', 31), (9, 'd', 32), (10, 'f', 33), "
                            + "(11, 'd', 34), (12, 'a', 35), (13, 'b', 36)");
                    driveRefreshToQuiescence(job);
                    execute("INSERT INTO base VALUES (4, 'd', 40)");
                    driveRefreshToQuiescence(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv0").getCheckpointRepairRootsVersioned() >= 2);
                    for (int i = 0; i < frames.length; i++) {
                        assertNoRefreshFaults("lv" + i);
                        for (String column : new String[]{"dynamic_default", "fallible_default"}) {
                            assertLiveViewScan("SELECT " + column + " v FROM lv" + i + " ORDER BY ts")
                                    .expectSize().returns("v\n109\nnull\n8\n141\n12\nnull\n122\n132\n40\n134\n32\n20\n17\n");
                        }
                    }
                }
                Assert.assertEquals(0, legacyCalls.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                selectEngine(initial);
            }
        });
    }

    private void assertKernelCheckpointsMatchLegacy(String[] calls) throws Exception {
        assertKernelCheckpointsMatchLegacy(calls, "ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DOUBLE");
    }

    private void assertKernelCheckpointsMatchLegacy(String[] calls, String frame) throws Exception {
        assertKernelCheckpointsMatchLegacy(calls, frame, "DOUBLE", "DOUBLE");
    }

    private void assertKernelCheckpointsMatchLegacy(String[] calls, String xType, String yType) throws Exception {
        assertKernelCheckpointsMatchLegacy(calls, "ANCHOR EXPRESSION timestamp_floor('1d', ts)", xType, yType);
    }

    private void assertKernelCheckpointsMatchLegacy(String[] calls, String frame, String xType, String yType) throws Exception {
        assertKernelCheckpointsMatchLegacy(calls, frame, xType, yType, false);
    }

    private void assertKernelCheckpointsMatchLegacy(String[] calls, String frame, String xType, String yType, boolean expectSweep) throws Exception {
        assertKernelCheckpointsMatchLegacy(calls, frame, xType, yType, expectSweep, "");
    }

    private void assertKernelCheckpointsMatchLegacy(String[] calls, String frame, String xType, String yType, boolean expectSweep, String extraProjections) throws Exception {
        // the same history on either engine, the repairs and the frontier sweeps included, leaves the same checkpoint data
        // segments, byte for byte: the state pages of the roots the forward drain seals and of those the repairs freeze
        // between two rows of a batch; the metadata around them names the tables, whose ids differ between the runs
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_PARTITION_COMPACT_THRESHOLD, 10);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                final List<TreeMap<String, String>> checkpoints = new ArrayList<>();
                for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    selectEngine(selected);
                    setCurrentMicros(0);
                    createKernelBase(xType, yType);
                    for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                        execute("CREATE LIVE VIEW rn" + i + " FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, g, k" + kernelCalls(calls, "w", "") + extraProjections
                                + " FROM base WINDOW w AS (" + LIVE_VIEW_KERNEL_PARTITIONS[i] + " ORDER BY ts " + frame + ")");
                    }
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        for (int commit = 0; commit < 6; commit++) {
                            insertKernelRows(commit, xType, yType);
                            driveRefreshToQuiescence(job);
                        }
                        insertKernelOutOfOrderRow(2, xType, yType);
                        driveRefreshToQuiescence(job);
                        insertKernelOutOfOrderRow(3, xType, yType);
                        driveRefreshToQuiescence(job);
                        insertKernelRows(6, xType, yType);
                        driveRefreshToQuiescence(job);
                        if (expectSweep) {
                            Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("rn1").getAnchorWindow().getCompactionCount() > 0);
                        }
                        final TreeMap<String, String> files = new TreeMap<>();
                        for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                            assertNoRefreshFaults("rn" + i);
                            final java.nio.file.Path cpDir = java.nio.file.Paths.get(configuration.getDbRoot().toString(),
                                    engine.getLiveViewRegistry().getViewInstance("rn" + i).getLiveViewToken().getDirName(),
                                    LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
                            final java.nio.file.Path dataDir = cpDir.resolve(LiveViewCheckpointLayout.DATA_DIR_NAME);
                            try (var paths = java.nio.file.Files.walk(dataDir)) {
                                for (java.nio.file.Path file : (Iterable<java.nio.file.Path>) paths.filter(java.nio.file.Files::isRegularFile)::iterator) {
                                    files.put("rn" + i + "/data/" + dataDir.relativize(file), Arrays.toString(java.nio.file.Files.readAllBytes(file)));
                                }
                            }
                            final java.nio.file.Path metaDir = cpDir.resolve(LiveViewCheckpointLayout.META_DIR_NAME);
                            try (var paths = java.nio.file.Files.walk(metaDir)) {
                                for (java.nio.file.Path file : (Iterable<java.nio.file.Path>) paths.filter(java.nio.file.Files::isRegularFile)::iterator) {
                                    files.put("rn" + i + "/meta/" + metaDir.relativize(file), Arrays.toString(normalizeMetaSegment(java.nio.file.Files.readAllBytes(file))));
                                }
                            }
                        }
                        checkpoints.add(files);
                    }
                    for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                        execute("DROP LIVE VIEW rn" + i);
                    }
                    execute("DROP TABLE base");
                    drainWalQueue();
                }
                Assert.assertFalse(checkpoints.get(0).isEmpty());
                Assert.assertEquals(checkpoints.get(0).keySet(), checkpoints.get(1).keySet());
                for (String file : checkpoints.get(0).keySet()) {
                    Assert.assertEquals(file, checkpoints.get(0).get(file), checkpoints.get(1).get(file));
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    /**
     * Zeroes only the table-id-dependent {@code definitionTxn} field and its page CRC inside
     * {@link LiveViewCheckpointRoot} pages so LEGACY and BATCH metadata segments can be compared byte for byte.
     */
    private static byte[] normalizeMetaSegment(byte[] bytes) {
        final ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        int pos = LiveViewCheckpointLayout.SEG_HEADER_SIZE;
        while (pos + LiveViewCheckpointLayout.PAGE_HEADER_SIZE <= bytes.length) {
            final int payloadLength = bb.getInt(pos + LiveViewCheckpointLayout.PAGE_LENGTH_OFFSET);
            final int pageKind = bb.getInt(pos + LiveViewCheckpointLayout.PAGE_KIND_OFFSET);
            if (pageKind == LiveViewCheckpointRoot.PAGE_KIND) {
                bb.putInt(pos + LiveViewCheckpointLayout.PAGE_CRC_OFFSET, 0);
                bb.putLong(pos + LiveViewCheckpointLayout.PAGE_HEADER_SIZE + 2 * Integer.BYTES + 2 * Long.BYTES, 0L);
            }
            pos += LiveViewCheckpointLayout.PAGE_HEADER_SIZE + payloadLength;
        }
        return bytes;
    }

    @Test
    public void testLiveViewKernelRowNumberFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything(kernelSql(LIVE_VIEW_KERNEL_ROW_NUMBER, "PARTITION BY k", "PARTITION BY g, k"));
    }

    @Test
    public void testLiveViewKernelLagFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything(kernelSql(LIVE_VIEW_KERNEL_LAG, "PARTITION BY k", "PARTITION BY g, k"));
    }

    @Test
    public void testLiveViewKernelCountRangeFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts, g, k, count(*) OVER (PARTITION BY g,k ORDER BY ts RANGE 10000000 PRECEDING) a, "
                + "count(*) OVER (PARTITION BY g,k ORDER BY ts RANGE 20000000 PRECEDING) b FROM base");
    }

    private void assertKernelFailuresReleaseEverything(String sql) throws Exception {
        // a memory limit that breaks a fold, a freeze or a restore leaves no memory behind once the view's stage
        // closes, and a fold that failed leaves the state the job then clears, after which the view folds legacy's rows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base (ts, g, k) SELECT (x * 1_000_000)::TIMESTAMP, ('s' || (x % 13))::SYMBOL,
                    CASE WHEN x <= 1_000 THEN x % 50 ELSE x % 5_000 END FROM long_sequence(6_000)""");
            drainWalQueue();
            try (LimitedTracker tracker = new LimitedTracker();
                 KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                final String first = legacy.fold(1, 1_000_000_000L);
                final String expected = first + legacy.fold(1_000_000_001L, 6_000_000_000L);
                try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, tracker)) {
                    Assert.assertEquals(first, batch.fold(1, 1_000_000_000L));
                    // a freeze that outgrows the limit leaves the state as it was
                    tracker.setLimit(tracker.getUsed() + 1_024);
                    try (MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                        payload.setMemoryTracker(tracker);
                        try {
                            LiveViewFunctionSnapshot.write(payload, batch.plan.getWindowFactory().getWindowFunctions().getQuick(1));
                            Assert.fail("the freeze must outgrow the limit");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                    }
                    tracker.setLimit(0);
                    // legacy's functions hold the state of the rows of the first opening once more
                    try (KernelFolding legacyFirst = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                        legacyFirst.fold(1, 1_000_000_000L);
                        assertSameCheckpointState(legacyFirst, batch);
                    }
                    // the 5_000 partitions of the next rows outgrow a limit just above what an opening of as many rows
                    // over partitions the state has takes
                    tracker.setLimit(batch.usedWhileFolding(1, 1_000_000_000L) + 2_048);
                    try {
                        for (long lo = 1_000_000_001L; lo < 6_000_000_000L; lo += 1_000_000_000L) {
                            batch.fold(lo, lo + 999_999_999L);
                        }
                        Assert.fail("the fold must outgrow the limit");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertTrue("the fold failed after it changed the state", batch.plan.getWindowFactory().hasAdvancedWindowState());
                    // the job clears the state a failed fold advanced, then folds the rows again
                    tracker.setLimit(0);
                    clearState(batch);
                    Assert.assertEquals(expected, batch.fold(1, 1_000_000_000L) + batch.fold(1_000_000_001L, 6_000_000_000L));
                    assertSameCheckpointState(legacy, batch);
                    // a restore that outgrows the limit
                    try (KernelFolding restored = new KernelFolding(sql, QueryEngine.BATCH, tracker)) {
                        tracker.setLimit(tracker.getUsed() + 4_096);
                        try {
                            restored.restoreFrom(batch);
                            Assert.fail("the restore must outgrow the limit");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        tracker.setLimit(0);
                    }
                }
                Assert.assertEquals("memory the closed stages hold", 0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testLiveViewKernelRowNumberSweepKeepsTheStateOfSurvivingPartitions() throws Exception {
        assertSurvivingKernelState(kernelSql(LIVE_VIEW_KERNEL_ROW_NUMBER, "PARTITION BY k"), 3);
    }

    @Test
    public void testLiveViewKernelLagRetainsExpiredKeysAtFrontier() throws Exception {
        // The anchor drops two out of three keys. LAG keeps their values until the next anchor reset.
        assertSurvivingKernelState(kernelSql(new String[]{"lag(ts::LONG)"}, "PARTITION BY k"), 3);
    }

    @Test
    public void testLiveViewKernelCountRangeSurvivorRings() throws Exception {
        assertSurvivingKernelState("SELECT ts, k, count(*) OVER (PARTITION BY k ORDER BY ts RANGE 1000000000 PRECEDING) c FROM base", 3);
    }

    @Test
    public void testLiveViewKernelCountRangeNullableSurvivorRings() throws Exception {
        assertSurvivingKernelState("SELECT ts, k, count(CASE WHEN k % 2 = 0 THEN NULL ELSE ts::DOUBLE END) "
                + "OVER (PARTITION BY k ORDER BY ts RANGE 1000000000 PRECEDING) c FROM base", 3);
    }

    private void assertSurvivingKernelState(String sql, int survivorStride) throws Exception {
        assertSurvivingKernelState(sql, survivorStride, false);
    }

    private void assertSurvivingKernelState(String sql, int survivorStride, boolean checkMemory) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, g, k, x) SELECT (x * 1_000_000)::TIMESTAMP, ('s' || (x % 13))::SYMBOL, x % 101, "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE x * 0.125 END FROM long_sequence(3_000)");
            drainWalQueue();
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
                Assert.assertEquals(legacy.fold(1, 1_000_000_000L), batch.fold(1, 1_000_000_000L));
                for (long k = 0; k < 101; k += survivorStride) {
                    final MapKey key = survivors.withKey();
                    key.putLong(k);
                    key.createValue().putLong(0, 0);
                }
                for (int sweep = 0; sweep < 2; sweep++) {
                    final ObjList<WindowFunction> legacyFunctions = legacy.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < legacyFunctions.size(); i++) {
                        legacyFunctions.getQuick(i).retainPartitions(survivors, survivorKeys, false);
                    }
                    // The first sweep can also allocate a map. Measure the allocator holding the kernel states and rings.
                    final long before = checkMemory ? Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) : 0;
                    final ObjList<WindowFunction> batchFunctions = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < batchFunctions.size(); i++) {
                        batchFunctions.getQuick(i).retainPartitions(survivors, survivorKeys, false);
                    }
                    if (checkMemory) {
                        final long after = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                        Assert.assertTrue("kernel allocator bytes before=" + before + ", after=" + after, after < before);
                    }
                    assertSamePartitionStates(legacy, batch);
                    final long lo = 1_000_000_001L + sweep * 1_000_000_000L;
                    Assert.assertEquals(legacy.fold(lo, lo + 999_999_999L), batch.fold(lo, lo + 999_999_999L));
                    assertSamePartitionStates(legacy, batch);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRowNumberStateIsBoundedByPartitions() throws Exception {
        assertKernelStateIsBoundedByPartitions(LIVE_VIEW_KERNEL_ROW_NUMBER);
    }

    @Test
    public void testLiveViewKernelLagStateIsBoundedByPartitions() throws Exception {
        assertKernelStateIsBoundedByPartitions(LIVE_VIEW_KERNEL_LAG);
    }

    private void assertKernelStateIsBoundedByPartitions(String[] calls) throws Exception {
        // the state of a call grows with its partitions, not with the rows it folds, and the stage frees it all when it
        // closes, as the view's drop or rebuild closes it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base (ts, g, k) SELECT (x * 1_000_000)::TIMESTAMP, ('s' || (x % 13))::SYMBOL,
                    CASE WHEN x <= 4_000 THEN x % 50 ELSE x % 2_000 END FROM long_sequence(6_000)""");
            drainWalQueue();
            try (LimitedTracker tracker = new LimitedTracker()) {
                try (KernelFolding batch = new KernelFolding(kernelSql(calls, "PARTITION BY k"), QueryEngine.BATCH, tracker)) {
                    batch.fold(1, 1_000_000_000L);
                    final long fiftyPartitions = tracker.getUsed();
                    Assert.assertTrue(fiftyPartitions > 0);
                    batch.fold(1_000_000_001L, 4_000_000_000L);
                    Assert.assertEquals("3_000 more rows of the same partitions", fiftyPartitions, tracker.getUsed());
                    batch.fold(4_000_000_001L, 6_000_000_000L);
                    Assert.assertTrue("2_000 partitions", tracker.getUsed() > fiftyPartitions);
                    clearState(batch);
                    batch.fold(1, 1_000_000_000L);
                    Assert.assertTrue("a cleared state takes its partitions again", tracker.getUsed() >= fiftyPartitions);
                }
                Assert.assertEquals("memory the closed stage holds", 0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testLiveViewKernelRowNumberStateMatchesLegacyAndRestoresAcrossEngines() throws Exception {
        assertKernelStateMatchesLegacyAndRestoresAcrossEngines(LIVE_VIEW_KERNEL_ROW_NUMBER, LIVE_VIEW_KERNEL_PARTITIONS);
    }

    @Test
    public void testLiveViewKernelCurrentLastValueCheckpointsMatchLegacy() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_MIXED_STATELESS);
    }

    @Test
    public void testLiveViewKernelCurrentLastValueRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_MIXED_STATELESS);
    }

    @Test
    public void testLiveViewKernelCurrentLastValueRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_MIXED_STATELESS);
    }

    @Test
    public void testLiveViewKernelCurrentLastValueUsesNoPartitionScratch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (10, 1), (10, 2), (20, 1)");
            drainWalQueue();
            final String sql = "SELECT ts, last_value(k) OVER (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING) v FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding folding = new KernelFolding(sql, QueryEngine.BATCH, null);
                 RecordCursor base = openRange(folding.plan, folding.context, 0, Long.MAX_VALUE)) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                try (RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(
                        folding.plan.wrapWindowInput(base, folding.context), folding.context, 2)) {
                    final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
                    for (long key : new long[]{1, 2, 1}) {
                        Assert.assertTrue(out.hasNext());
                        Assert.assertEquals(key, out.getRecord().getLong(1));
                    }
                    Assert.assertFalse(out.hasNext());
                    Assert.assertEquals("partition scratch for a stateless window", 0,
                            Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningFirstCapturesNullAcrossFolds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, d DATE, n TIMESTAMP_NS, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (10, 1, NULL, 123456789, -0.0), (11, 2, 2000, NULL, NULL), (12, 1, 4000, 130000000, 2.5), (13, 2, 5000, 135000000, -1.5)");
            drainWalQueue();
            final String sql = "SELECT ts, first_value(d) OVER w d, first_value(n) OVER w n, first_value(k) OVER w k, first_value(v) OVER w v FROM base "
                    + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, first_value(d) IGNORE NULLS "
                    + "OVER (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING) v FROM base"));
            final String bounded = "SELECT ts, first_value(d) OVER (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING) v FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(bounded));
            try (KernelFolding batch = new KernelFolding(bounded, QueryEngine.BATCH, null);
                 KernelFolding legacy = new KernelFolding(bounded, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(10, 13), batch.fold(10, 13));
                assertSamePartitionStates(legacy, batch);
            }
            try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(10, 11), batch.fold(10, 11));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(12, 13), batch.fold(12, 13));
                assertSamePartitionStates(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchorAndWindowErrorsAcrossRows() throws Exception {
        final QueryEngine initial = configuration.getSqlQueryEngine();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            try {
                int index = 0;
                for (QueryEngine first : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    for (boolean sameRow : new boolean[]{false, true}) {
                        selectEngine(first);
                        setCurrentMicros(0);
                        final String base = "base" + index;
                        final String lv = "lv" + index++;
                        execute("CREATE TABLE " + base + "(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts,k)");
                        final String definition = "SELECT ts,k,b,first_value(a::DECIMAL(38,0)) OVER aw r,"
                                + "first_value(k::VARCHAR::DECIMAL(18,0)) OVER rw f FROM " + base
                                + " WINDOW aw AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION b::DECIMAL(18,0)::LONG),"
                                + "rw AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)";
                        Assert.assertEquals(0, liveViewLegacyWindowCalls(definition));
                        execute("CREATE LIVE VIEW " + lv + " FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            execute("INSERT INTO " + base + " SELECT x::TIMESTAMP,x::INT,'11','1' FROM long_sequence(10)");
                            driveRefreshToQuiescence(job);
                            assertNoRefreshFaults(lv);
                        }
                        selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                        restartLiveViews();
                        final String tail = "SELECT r FROM " + lv + " WHERE ts>=11::TIMESTAMP ORDER BY ts";
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            drainJob(job);
                            assertRestoredFromTimeline(lv);
                            execute("INSERT INTO " + base + " VALUES (11,11,'capture_error','" + (sameRow ? "anchor_error" : "1")
                                    + "'),(12,12,'44','anchor_error')");
                            drainWalQueue();
                            setCurrentMicros(currentMicros + 200_000);
                            final LogCapture capture = new LogCapture();
                            try {
                                capture.start();
                                job.processNotificationsForTest();
                            } finally {
                                capture.stop();
                            }
                            Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance(lv).getRefreshFaultCount() > 0);
                            capture.assertLoggedRE("live view refresh failed, window state recovered, retrying \\[view=" + lv + ",[^\\n]*inconvertible value: "
                                    + (sameRow ? "`anchor_error`" : "`capture_error`"));
                            execute("INSERT INTO " + base + " VALUES (11,11,'111','1'),(12,12,'112','1')");
                            driveRefreshToQuiescence(job);
                            assertLiveViewScan(tail).returns("r\n111\n112\n");
                        }
                        selectEngine(first);
                        restartLiveViews();
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            drainJob(job);
                            assertRestoredFromTimeline(lv);
                            execute("INSERT INTO " + base + " VALUES (9,11,'99','1')");
                            driveRefreshToQuiescence(job);
                            assertNoRefreshFaults(lv);
                            assertLiveViewScan(tail).returns("r\n99\n112\n");
                        }
                        execute("DROP LIVE VIEW " + lv);
                        execute("DROP TABLE " + base);
                        drainWalQueue();
                    }
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelBivariateAndEmaBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,g SYMBOL,x DOUBLE,y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'a',2,1),(2,1,'a',4,3),(3,1,'a',6,5),(4,2,'b',8,NULL),(5,2,'b',NULL,3),(6,1,'a',10,1)");
            drainWalQueue();
            final String over = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            final String prefix = "SELECT ts,k,g" + kernelCalls(LIVE_VIEW_KERNEL_BIVARIATE_EMA, "w", "");
            final String weighted = prefix + ",avg(x,'period',3,CASE WHEN test_latched_counter() THEN y ELSE NULL::DOUBLE END) OVER w e" + over;
            execute("CREATE LIVE VIEW weighted FLUSH EVERY 100ms START FROM BEGINNING AS " + weighted);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(weighted));
            assertWindowBindingPlansAndDemand(weighted, "corr(x,y) over (partition by [k]", "covar_samp(x,y) over (partition by [k]",
                    "avg(x, 'alpha', 0.5) over (partition by [k]", "avg(x, 'minute', 5.0, y) over (partition by [k]", "test_latched_counter()");
            final String pair = prefix + ",corr(x,CASE WHEN test_latched_counter() THEN y ELSE NULL::DOUBLE END) OVER w e" + over;
            assertWindowBindingPlansAndDemand(pair, "corr(x,", "test_latched_counter()");
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                try (KernelFolding folding = new KernelFolding(prefix + over, selected, null)) {
                    final ObjList<WindowFunction> fs = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < fs.size(); i++) {
                        final WindowFunction call = fs.getQuick(i);
                        final boolean bivariate = i < 3;
                        final boolean weightedAverage = i >= 6;
                        final String signature = bivariate ? LIVE_VIEW_KERNEL_BIVARIATE_EMA[i].replace("(x, y)", "(DD)") : weightedAverage ? "avg(DSDD)" : "avg(DSD)";
                        Assert.assertEquals(signature, call.checkpointFunctionIdentity().getFactorySignature());
                        Assert.assertEquals("OrderedMap", call.getPartitionMap().getClass().getSimpleName());
                        Assert.assertEquals(selected == QueryEngine.BATCH ? 2 : bivariate ? 7 : weightedAverage ? 5 : 4, call.getCheckpointKeyStartIndex());
                        if (selected == QueryEngine.BATCH && i > 0 && i < 3) {
                            Assert.assertSame(fs.getQuick(0).getPartitionMap(), call.getPartitionMap());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelBivariateAndEmaBindingRawRoots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE,y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,2,1),(2,1,4,3),(2,1,6,5),(2,2,8,NULL),(3,1,'Infinity'::DOUBLE,4),(4,2,10,2),(5,1,12,1)");
            drainWalQueue();
            final String sql = "SELECT ts" + kernelCalls(LIVE_VIEW_KERNEL_BIVARIATE_EMA, "w", "")
                    + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> fs = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < 3; i++) {
                        assertStateWords(longKeyStatePage(fs.getQuick(i), 1), Double.doubleToRawLongBits(3), Double.doubleToRawLongBits(8),
                                Double.doubleToRawLongBits(4), Double.doubleToRawLongBits(8), Double.doubleToRawLongBits(8), 3);
                    }
                    // Fixed alpha and period leave the timestamp word at zero. The time-weighted call takes the tied row in full.
                    for (int i = 3; i < 5; i++) {
                        assertStateWords(longKeyStatePage(fs.getQuick(i), 1), Double.doubleToRawLongBits(4.5), 0, 1);
                    }
                    assertStateWords(longKeyStatePage(fs.getQuick(5), 1), Double.doubleToRawLongBits(6), 2, 1);
                    assertStateWords(longKeyStatePage(fs.getQuick(6), 1), Double.doubleToRawLongBits(18.5), Double.doubleToRawLongBits(3.5), 0, 1);
                    assertStateWords(longKeyStatePage(fs.getQuick(7), 1), Double.doubleToRawLongBits(30), Double.doubleToRawLongBits(5), 2, 1);
                    assertStateWords(longKeyStatePage(fs.getQuick(6), 2), Double.doubleToRawLongBits(Double.NaN), Double.doubleToRawLongBits(Double.NaN), 0, 0);
                    for (int i = 1; i < fs.size(); i++) {
                        Assert.assertFalse(Arrays.equals(fs.getQuick(i - 1).checkpointFunctionIdentity().getEncoded(), fs.getQuick(i).checkpointFunctionIdentity().getEncoded()));
                    }
                }
                batch.restoreFrom(legacy, true);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(3, 5), batch.fold(3, 5));
                assertSameCheckpointState(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewKernelBivariateAndEmaBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_BIVARIATE_EMA, "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelBivariateAndEmaBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_BIVARIATE_EMA);
    }

    @Test
    public void testLiveViewKernelBivariateAndEmaBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_BIVARIATE_EMA);
    }

    @Test
    public void testLiveViewKernelBivariateAndEmaBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL,x DOUBLE,y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String call : LIVE_VIEW_KERNEL_BIVARIATE_EMA) {
                assertDeferredPartitionMapBudget(call, " ANCHOR EXPRESSION timestamp_floor('1d',ts)");
            }
        });
    }

    private static String[] decimalAggregateBindingCalls(boolean useColumns) {
        final List<String> calls = new ArrayList<>();
        final int[] precision = {2, 4, 8, 16, 38, 76};
        for (int i = 0; i < precision.length; i++) {
            final String argument = useColumns ? "d" + (8 << i) : "x::DECIMAL(" + precision[i] + ",0)";
            calls.add("sum(" + argument + ")");
            calls.add("avg(" + argument + ")");
        }
        return calls.toArray(new String[0]);
    }

    private void createDecimalAggregateBindingBase() throws SqlException {
        execute("CREATE TABLE base(ts TIMESTAMP,k LONG,g SYMBOL,d8 DECIMAL(2,0),d16 DECIMAL(4,0),d32 DECIMAL(8,0),"
                + "d64 DECIMAL(16,0),d128 DECIMAL(38,0),d256 DECIMAL(76,0),v_date DATE,v_ns TIMESTAMP_NS,v_double DOUBLE) "
                + "TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base SELECT x::TIMESTAMP,x%2,('g'||(x%2))::SYMBOL,(x-3)::DECIMAL(2,0),(x-3)::DECIMAL(4,0),"
                + "(x-3)::DECIMAL(8,0),(x-3)::DECIMAL(16,0),(x-3)::DECIMAL(38,0),(x-3)::DECIMAL(76,0),"
                + "x::TIMESTAMP::DATE,x::TIMESTAMP::TIMESTAMP_NS,(x%2)::DOUBLE FROM long_sequence(6)");
        drainWalQueue();
    }

    @Test
    public void testLiveViewKernelDecimalAggregateBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String[] frames = {"ANCHOR EXPRESSION timestamp_floor('1d',ts)", "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING",
                    "RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d',ts)"};
            final String[] expected = {"rows between unbounded preceding and current row)", "rows between 7 preceding and 1 preceding)",
                    "range between 7 preceding and 2 preceding)", "range between unbounded preceding and 1 preceding)"};
            for (int frame = 0; frame < frames.length; frame++) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame] + ")";
                final String prefix = "SELECT ts,k,g" + kernelCalls(decimalAggregateBindingCalls(true), "w", "");
                final String sql = prefix + ",avg(CASE WHEN test_latched_counter() THEN d256 ELSE NULL::DECIMAL(76,0) END) OVER w e" + from;
                execute("CREATE LIVE VIEW dec" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                assertWindowBindingPlansAndDemand(sql, "sum(d8) over (partition by [k] " + expected[frame],
                        "avg(d256) over (partition by [k] " + expected[frame], "test_latched_counter()");
                try (KernelFolding scalar = new KernelFolding(prefix + from, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(prefix + from, QueryEngine.BATCH, null)) {
                    final ObjList<WindowFunction> legacy = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> nativeCalls = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < legacy.size(); i++) {
                        final WindowFunction call = nativeCalls.getQuick(i);
                        Assert.assertEquals((i & 1) == 0 ? "sum(Ξ)" : "avg(Ξ)", call.checkpointFunctionIdentity().getFactorySignature());
                        Assert.assertEquals(frame == 0 ? 3 : frame == 1 ? 5 : 7, legacy.getQuick(i).getCheckpointKeyStartIndex());
                        Assert.assertEquals(2, call.getCheckpointKeyStartIndex());
                        Assert.assertSame(legacy.getQuick(i).getPartitionMap().getClass(), call.getPartitionMap().getClass());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    batch.restoreFrom(scalar, true);
                    scalar.restoreFrom(batch);
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                    assertSameCheckpointState(scalar, batch);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelDecimalAggregateBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = decimalAggregateBindingCalls(false);
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW "
                + "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelDecimalAggregateBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, decimalAggregateBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelDecimalAggregateBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, decimalAggregateBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelDecimalAggregateBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String frame : new String[]{" ANCHOR EXPRESSION timestamp_floor('1d',ts)", " ROWS 7 PRECEDING", " RANGE 7 PRECEDING"}) {
                for (String call : decimalAggregateBindingCalls(true)) {
                    assertDeferredPartitionMapBudget(call, frame);
                }
            }
        });
    }

    private static String[] rescaledAggregateBindingCalls(boolean useColumns) {
        final int[] precision = {2, 4, 8, 16, 38, 76};
        final int[] scale = {2, 2, 2, 2, 0, 0};
        final String[] calls = new String[precision.length];
        for (int i = 0; i < calls.length; i++) {
            final String arg = useColumns ? "d" + (8 << i) : "x::DECIMAL(" + precision[i] + ",0)";
            calls[i] = "avg(" + arg + "," + scale[i] + ")";
        }
        return calls;
    }

    @Test
    public void testLiveViewKernelRescaleBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String[] frames = {"ANCHOR EXPRESSION timestamp_floor('1d',ts)", "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING",
                    "RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d',ts)"};
            final String[] suffix = {"rows between unbounded preceding and current row)", "rows between 7 preceding and 1 preceding)",
                    "range between 7 preceding and 2 preceding)", "range between unbounded preceding and 1 preceding)"};
            for (int frame = 0; frame < frames.length; frame++) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame] + ")";
                final String prefix = "SELECT ts,k,g" + kernelCalls(rescaledAggregateBindingCalls(true), "w", "") + ",avg(d8,1) OVER w different_scale";
                final String sql = prefix + ",avg(CASE WHEN test_latched_counter() THEN d64 ELSE NULL::DECIMAL(16,0) END,1) OVER w e" + from;
                execute("CREATE LIVE VIEW res" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                assertWindowBindingPlansAndDemand(sql, frame == 0 ? "avg(d8) over (partition by [k])" : "avg(d8,2) over (partition by [k] " + suffix[frame],
                        "avg(d64, 2) over (partition by [k] " + suffix[frame], "test_latched_counter()");
                try (KernelFolding scalar = new KernelFolding(prefix + from, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(prefix + from, QueryEngine.BATCH, null)) {
                    final ObjList<WindowFunction> legacy = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> nativeCalls = batch.plan.getWindowFactory().getWindowFunctions();
                    Assert.assertFalse(Arrays.equals(nativeCalls.getQuick(0).checkpointFunctionIdentity().getEncoded(),
                            nativeCalls.getQuick(nativeCalls.size() - 1).checkpointFunctionIdentity().getEncoded()));
                    for (int i = 0; i < legacy.size(); i++) {
                        Assert.assertEquals(frame == 0 ? 3 : frame == 1 ? 5 : 7, legacy.getQuick(i).getCheckpointKeyStartIndex());
                        Assert.assertEquals(2, nativeCalls.getQuick(i).getCheckpointKeyStartIndex());
                        Assert.assertSame(legacy.getQuick(i).getPartitionMap().getClass(), nativeCalls.getQuick(i).getPartitionMap().getClass());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    batch.restoreFrom(scalar, true);
                    scalar.restoreFrom(batch);
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                    assertSameCheckpointState(scalar, batch);
                }
                final String narrow = "SELECT ts,avg(d128::DECIMAL(20,10),1) OVER w a" + from;
                Assert.assertEquals(0, liveViewLegacyWindowCalls(narrow));
            }
        });
    }

    @Test
    public void testLiveViewKernelRescaleBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = rescaledAggregateBindingCalls(false);
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW "
                + "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelRescaleBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, rescaledAggregateBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelRescaleBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, rescaledAggregateBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelRescaleBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String frame : new String[]{" ANCHOR EXPRESSION timestamp_floor('1d',ts)", " ROWS 7 PRECEDING", " RANGE 7 PRECEDING"}) {
                for (String call : rescaledAggregateBindingCalls(true)) {
                    assertDeferredPartitionMapBudget(call, frame);
                }
            }
        });
    }

    private static String[] runningOrdinalBindingCalls(boolean useColumns) {
        final List<String> calls = new ArrayList<>();
        final int[] precision = {2, 4, 8, 16, 38, 76};
        final List<String> values = new ArrayList<>(List.of("k", "ts", useColumns ? "v_date" : "ts::DATE",
                useColumns ? "v_ns" : "ts::TIMESTAMP_NS", useColumns ? "v_double" : "k::DOUBLE"));
        for (int i = 0; i < precision.length; i++) {
            values.add(useColumns ? "d" + (8 << i) : "x::DECIMAL(" + precision[i] + ",0)");
        }
        for (String value : values) {
            calls.add("first_value(" + value + ")");
            calls.add("first_value(" + value + ") IGNORE NULLS");
            calls.add("nth_value(" + value + ",2)");
        }
        return calls.toArray(new String[0]);
    }

    @Test
    public void testLiveViewKernelRunningOrdinalBindingPlansAndDemand() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            final String prefix = "SELECT ts,k,g" + kernelCalls(runningOrdinalBindingCalls(true), "w", "");
            final String first = prefix + ",first_value(CASE WHEN test_latched_counter() THEN "
                    + "(CASE WHEN ts<3::TIMESTAMP THEN '11' ELSE 'after_first' END)::DECIMAL(38,0) ELSE NULL::DECIMAL(38,0) END) OVER w e" + from;
            execute("CREATE LIVE VIEW captured FLUSH EVERY 100ms START FROM BEGINNING AS " + first);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(first));
            assertWindowBindingPlansAndDemand(first, 2, "first_value(k) over (partition by [k] rows between unbounded preceding and current row)",
                    "first_value(d8) ignore nulls over (partition by [k] rows between unbounded preceding and current row )", "nth_value(d256,2)");
            final String ignore = prefix + ",first_value(CASE WHEN test_latched_counter() THEN "
                    + "(CASE WHEN ts=1::TIMESTAMP THEN NULL::VARCHAR WHEN ts<=3::TIMESTAMP THEN '12' ELSE 'after_nonnull' END)::DECIMAL(38,0) "
                    + "ELSE NULL::DECIMAL(38,0) END) IGNORE NULLS OVER w e" + from;
            assertWindowBindingPlansAndDemand(ignore, 3, "ignore nulls", "test_latched_counter()");
            final String nth = prefix + ",nth_value(CASE WHEN test_latched_counter() THEN "
                    + "(CASE WHEN ts>=3::TIMESTAMP AND ts<=4::TIMESTAMP THEN '22' ELSE 'outside_ordinal' END)::DECIMAL(38,0) "
                    + "ELSE NULL::DECIMAL(38,0) END,2) OVER w e" + from;
            assertWindowBindingPlansAndDemand(nth, 2, "nth_value(d128,2)", "test_latched_counter()");
        });
    }

    @Test
    public void testLiveViewKernelRunningOrdinalBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(runningOrdinalBindingCalls(false), "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelRunningOrdinalBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, runningOrdinalBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelRunningOrdinalBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, runningOrdinalBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelRunningOrdinalBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String call : runningOrdinalBindingCalls(true)) {
                assertDeferredPartitionMapBudget(call, " ANCHOR EXPRESSION timestamp_floor('1d',ts)");
            }
        });
    }

    private static String[] extremaBindingCalls(boolean range, boolean useColumns) {
        final List<String> calls = new ArrayList<>();
        final int[] precision = {2, 4, 8, 16, 38, 76};
        final List<String> values = new ArrayList<>(List.of(useColumns ? "k::DATE" : "ts::DATE", "ts", "ts::TIMESTAMP_NS"));
        for (int i = 0; i < precision.length; i++) {
            values.add(useColumns ? "d" + (8 << i) : "x::DECIMAL(" + precision[i] + ",0)");
        }
        if (range) {
            values.add("k");
            calls.add("min(k::DOUBLE)");
        }
        for (String value : values) {
            calls.add("min(" + value + ")");
            calls.add("max(" + value + ")");
        }
        return calls.toArray(new String[0]);
    }

    @Test
    public void testLiveViewKernelExtremaBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String[] frames = {"ANCHOR EXPRESSION timestamp_floor('1d',ts)", "RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING"};
            for (int frame = 0; frame < frames.length; frame++) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame] + ")";
                final String prefix = "SELECT ts,k,g" + kernelCalls(extremaBindingCalls(frame == 1, true), "w", "");
                final String sql = prefix + ",min(CASE WHEN test_latched_counter() THEN d256 ELSE NULL::DECIMAL(76,0) END) OVER w e" + from;
                execute("CREATE LIVE VIEW extrema" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                final String bounds = frame == 0 ? "rows between unbounded preceding and current row)" : "range between 7 preceding and 2 preceding)";
                assertWindowBindingPlansAndDemand(sql, "min(d8) over (partition by [k] " + bounds,
                        "max(d256) over (partition by [k] " + bounds, "test_latched_counter()");
                try (KernelFolding scalar = new KernelFolding(prefix + from, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(prefix + from, QueryEngine.BATCH, null)) {
                    final ObjList<WindowFunction> legacy = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> nativeCalls = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < legacy.size(); i++) {
                        Assert.assertEquals(2, nativeCalls.getQuick(i).getCheckpointKeyStartIndex());
                        Assert.assertEquals(frame == 0 ? 2 : 10, legacy.getQuick(i).getCheckpointKeyStartIndex());
                        Assert.assertSame(legacy.getQuick(i).getPartitionMap().getClass(), nativeCalls.getQuick(i).getPartitionMap().getClass());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    batch.restoreFrom(scalar, true);
                    scalar.restoreFrom(batch);
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                    assertSameCheckpointState(scalar, batch);
                }
            }
            final String anchored = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            final String range = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE 7 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,min(k) OVER w m" + anchored));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,max(k::DOUBLE) OVER w m" + range));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts,max(v_double) OVER w m" + range));
        });
    }

    @Test
    public void testLiveViewKernelExtremaBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(extremaBindingCalls(true, false), "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING");
        assertKernelCheckpointsMatchLegacy(extremaBindingCalls(false, false), "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelExtremaBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, extremaBindingCalls(false, false));
    }

    @Test
    public void testLiveViewKernelExtremaBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, extremaBindingCalls(false, false));
    }

    @Test
    public void testLiveViewKernelExtremaBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (boolean range : new boolean[]{false, true}) {
                for (String call : extremaBindingCalls(range, true)) {
                    assertDeferredPartitionMapBudget(call, range ? " RANGE 7 PRECEDING" : " ANCHOR EXPRESSION timestamp_floor('1d',ts)");
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRankBindingPlansAndRoots() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'a'),(1,1,'a'),(1,2,'b'),(1,1,'a'),(2,1,'a'),(3,2,'b')");
            drainWalQueue();
            final String sql = "SELECT ts,k,rank() OVER w r,dense_rank() OVER w d FROM base "
                    + "WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            execute("CREATE LIVE VIEW peers FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding scalar = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals("[rank() over (partition by [k]),dense_rank() over (partition by [k])]", windowFunctionPlan(scalar));
                Assert.assertEquals(windowFunctionPlan(scalar), windowFunctionPlan(batch));
                Assert.assertEquals(scalar.fold(1, 1), batch.fold(1, 1));
                for (KernelFolding f : new KernelFolding[]{scalar, batch}) {
                    final ObjList<WindowFunction> fs = f.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < fs.size(); i++) {
                        final WindowFunction call = fs.getQuick(i);
                        Assert.assertEquals(i == 0 ? "rank()" : "dense_rank()", call.checkpointFunctionIdentity().getFactorySignature());
                        Assert.assertEquals(f == scalar ? 4 : 2, call.getCheckpointKeyStartIndex());
                        Assert.assertEquals("OrderedMap", call.getPartitionMap().getClass().getSimpleName());
                        assertStateWords(longKeyStatePage(call, 1), 1, 1, 4);
                    }
                }
                batch.restoreFrom(scalar, true);
                scalar.restoreFrom(batch);
                Assert.assertEquals(scalar.fold(2, 3), batch.fold(2, 3));
                final ObjList<WindowFunction> fs = batch.plan.getWindowFactory().getWindowFunctions();
                assertStateWords(longKeyStatePage(fs.getQuick(0), 1), 2, 4, 5);
                assertStateWords(longKeyStatePage(fs.getQuick(1), 1), 2, 2, 5);
                assertSameCheckpointState(scalar, batch);
            }
            final String computed = "SELECT ts,rank() OVER (PARTITION BY CASE WHEN test_latched_counter() THEN k ELSE k+1 END,g ORDER BY ts) r FROM base";
            assertWindowBindingPlansAndDemand(computed, 6, 1, "rank() over (partition by [case(", "test_latched_counter()");
        });
    }

    @Test
    public void testLiveViewKernelRankBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(new String[]{"rank()", "dense_rank()"}, "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelRankBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, new String[]{"rank()", "dense_rank()"});
    }

    @Test
    public void testLiveViewKernelRankBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, new String[]{"rank()", "dense_rank()"});
    }

    private void assertNativeCheckpointSegments(String[] calls, String frame, String xType, String yType, boolean expectSweep) throws Exception {
        final AtomicInteger fallback = observeLegacyWindowCalls();
        try {
            assertKernelCheckpointsMatchLegacy(calls, frame, xType, yType, expectSweep);
            Assert.assertEquals("checkpoint fixture used bound BATCH calls", 0, fallback.get());
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
        }
    }

    private void assertAnchoredTypedCheckpointSegments(String[] calls) throws Exception {
        final String frame = "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d',ts)";
        // The anchored ring may skip an input. Direct columns exercise each physical width without a fallible conversion.
        for (String[] types : new String[][]{{"DECIMAL(2,0)", "DECIMAL(4,0)"}, {"DECIMAL(8,0)", "DECIMAL(16,0)"},
                {"DECIMAL(38,0)", "DECIMAL(76,0)"}, {"DATE", "TIMESTAMP_NS"}, {"DOUBLE", "LONG"}}) {
            assertNativeCheckpointSegments(calls, frame, types[0], types[1], true);
        }
    }

    private static String[] finiteOrdinalBindingCalls(boolean useColumns, boolean includeIgnore) {
        final List<String> calls = new ArrayList<>();
        for (String call : runningOrdinalBindingCalls(useColumns)) {
            if (includeIgnore || !call.contains("IGNORE NULLS")) {
                calls.add(call);
            }
        }
        return calls.toArray(new String[0]);
    }

    @Test
    public void testLiveViewKernelFiniteOrdinalBindingPlansAndDemand() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String[] frames = {"ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d',ts)"};
            for (int frame = 0; frame < frames.length; frame++) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame] + ")";
                final String sql = "SELECT ts,k,g" + kernelCalls(finiteOrdinalBindingCalls(true, frame < 2), "w", "") + from;
                execute("CREATE LIVE VIEW ord" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding scalar = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final String plan = windowFunctionPlan(scalar);
                    Assert.assertEquals(plan, windowFunctionPlan(batch));
                    TestUtils.assertContains(plan, "nth_value(d256,2)");
                    if (frame < 2) {
                        TestUtils.assertContains(plan, "first_value(d8) ignore nulls");
                    }
                    final ObjList<WindowFunction> old = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> nativeCalls = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < old.size(); i++) {
                        Assert.assertSame(old.getQuick(i).getPartitionMap().getClass(), nativeCalls.getQuick(i).getPartitionMap().getClass());
                        Assert.assertEquals(2, nativeCalls.getQuick(i).getCheckpointKeyStartIndex());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    batch.restoreFrom(scalar, true);
                    scalar.restoreFrom(batch);
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                    assertSameCheckpointState(scalar, batch);
                }
                if (frame < 2) {
                    final String checked = "SELECT ts,first_value(CASE WHEN test_latched_counter() THEN d16 ELSE NULL::DECIMAL(4,0) END) IGNORE NULLS OVER w v" + from;
                    assertWindowBindingPlansAndDemand(checked, "first_value(case(", "ignore nulls", "test_latched_counter()");
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteOrdinalBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertNativeCheckpointSegments(finiteOrdinalBindingCalls(false, true), "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "DOUBLE", "DOUBLE", false);
        assertNativeCheckpointSegments(finiteOrdinalBindingCalls(false, true), "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "DOUBLE", "DOUBLE", false);
        assertAnchoredTypedCheckpointSegments(new String[]{"first_value(x)", "nth_value(x,2)", "first_value(y)", "nth_value(y,2)", "first_value(ts)", "nth_value(k,2)"});
    }

    @Test
    public void testLiveViewKernelFiniteOrdinalBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String call : finiteOrdinalBindingCalls(true, true)) {
                assertDeferredPartitionMapBudget(call, " ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING");
                assertDeferredPartitionMapBudget(call, " RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING");
            }
        });
    }

    private static String[] finiteLastBindingCalls(boolean useColumns) {
        final List<String> calls = new ArrayList<>();
        for (String call : runningOrdinalBindingCalls(useColumns)) {
            if (call.startsWith("first_value(")) {
                calls.add("last_value" + call.substring("first_value".length()));
            }
        }
        return calls.toArray(new String[0]);
    }

    @Test
    public void testLiveViewKernelFiniteLastBindingPlansAndDemand() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String[] frames = {"ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d',ts)"};
            for (int frame = 0; frame < frames.length; frame++) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame] + ")";
                final String sql = "SELECT ts,k,g" + kernelCalls(finiteLastBindingCalls(true), "w", "") + from;
                execute("CREATE LIVE VIEW last" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding scalar = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final String plan = windowFunctionPlan(scalar);
                    Assert.assertEquals(plan, windowFunctionPlan(batch));
                    TestUtils.assertContains(plan, "last_value(d8) ignore nulls");
                    TestUtils.assertContains(plan, "last_value(d256)");
                    final ObjList<WindowFunction> old = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> nativeCalls = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < old.size(); i++) {
                        Assert.assertSame(old.getQuick(i).getPartitionMap().getClass(), nativeCalls.getQuick(i).getPartitionMap().getClass());
                        Assert.assertEquals(2, nativeCalls.getQuick(i).getCheckpointKeyStartIndex());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    batch.restoreFrom(scalar, true);
                    scalar.restoreFrom(batch);
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                    assertSameCheckpointState(scalar, batch);
                }
                if (frame < 2) {
                    final String checked = "SELECT ts,last_value(CASE WHEN test_latched_counter() THEN d16 ELSE NULL::DECIMAL(4,0) END) IGNORE NULLS OVER w v" + from;
                    assertWindowBindingPlansAndDemand(checked, "last_value(case(", "ignore nulls", "test_latched_counter()");
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteLastBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertNativeCheckpointSegments(finiteLastBindingCalls(false), "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "DOUBLE", "DOUBLE", false);
        assertNativeCheckpointSegments(finiteLastBindingCalls(false), "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "DOUBLE", "DOUBLE", false);
        assertAnchoredTypedCheckpointSegments(new String[]{"last_value(x)", "last_value(x) IGNORE NULLS", "last_value(y)", "last_value(y) IGNORE NULLS",
                "last_value(ts)", "last_value(k) IGNORE NULLS"});
    }

    @Test
    public void testLiveViewKernelFiniteLastBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String call : finiteLastBindingCalls(true)) {
                assertDeferredPartitionMapBudget(call, " ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING");
                assertDeferredPartitionMapBudget(call, " RANGE BETWEEN 7 PRECEDING AND 2 PRECEDING");
            }
        });
    }

    private static String[] currentBindingCalls(boolean columns, boolean withCounter) {
        final List<String> calls = new ArrayList<>();
        for (String call : finiteLastBindingCalls(columns)) {
            if (!call.contains("IGNORE NULLS")) {
                calls.add(call);
            }
        }
        if (withCounter) {
            calls.add("count(*)");
        }
        return calls.toArray(new String[0]);
    }

    @Test
    public void testLiveViewKernelCurrentBindingPlansAndDependencies() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String[] frames = {"ROWS 7 PRECEDING", "RANGE 7 PRECEDING", "ANCHOR EXPRESSION timestamp_floor('1d',ts)"};
            for (int frame = 0; frame < frames.length; frame++) {
                final String sql = "SELECT ts,k,g" + kernelCalls(currentBindingCalls(true, false), "w", "")
                        + " FROM base WINDOW w AS (PARTITION BY g,k ORDER BY ts " + frames[frame] + ")";
                execute("CREATE LIVE VIEW current" + frame + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding scalar = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final String plan = windowFunctionPlan(scalar);
                    Assert.assertEquals(plan, windowFunctionPlan(batch));
                    TestUtils.assertContains(plan, "last_value(d256) over (partition by [g,k]");
                    final ObjList<WindowFunction> reference = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> functions = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < reference.size(); i++) {
                        final WindowFunction bound = reference.getQuick(i);
                        final WindowFunction call = functions.getQuick(i);
                        Assert.assertEquals(bound.getPassCount(), call.getPassCount());
                        Assert.assertEquals(bound.getType(), call.getType());
                        Assert.assertTrue(call.isCheckpointStateless());
                        Assert.assertTrue(call.hasFrameLocalCheckpointState());
                        Assert.assertFalse(call.supportsCheckpointState());
                        Assert.assertNull(call.getPartitionMap());
                        Assert.assertArrayEquals(bound.checkpointFunctionIdentity().getEncoded(), call.checkpointFunctionIdentity().getEncoded());
                        final var expected = bound.checkpointDependency();
                        final var actual = call.checkpointDependency();
                        Assert.assertEquals(expected.getKind(), actual.getKind());
                        Assert.assertTrue(actual.isStateless());
                        Assert.assertEquals(expected.getStateExtentLo(), actual.getStateExtentLo());
                        Assert.assertEquals(expected.getPartitionSignature(), actual.getPartitionSignature());
                        Assert.assertEquals(expected.getOrderSignature(), actual.getOrderSignature());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelCurrentBindingNeverReadsItsPartitionKey() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            final String sql = "SELECT ts,last_value(d256) OVER (PARTITION BY CASE WHEN test_latched_counter() THEN k ELSE k+1 END,"
                    + "(CASE WHEN ts>0::TIMESTAMP THEN 'unused_key' ELSE '0' END)::DECIMAL(18,0) ORDER BY ts ROWS 7 PRECEDING) v FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            String expectedPlan = null;
            String expectedRows = null;
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final AtomicInteger closed = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public void onClose() {
                        closed.incrementAndGet();
                    }
                });
                try {
                    final int beforeClose;
                    try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                        final String plan = windowFunctionPlan(folding);
                        final String rows = folding.fold(1, 6);
                        TestUtils.assertContains(plan, "test_latched_counter()");
                        if (selected == QueryEngine.LEGACY) {
                            expectedPlan = plan;
                            expectedRows = rows;
                        } else {
                            Assert.assertEquals(expectedPlan, plan);
                            Assert.assertEquals(expectedRows, rows);
                        }
                        Assert.assertEquals(0, TestLatchedCounterFunctionFactory.getCount());
                        beforeClose = closed.get();
                    }
                    // 1 for the window function's partition key + 1 for LiveViewCheckpointKeyProjector
                    Assert.assertEquals(2, closed.get() - beforeClose);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelCurrentBindingCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(currentBindingCalls(false, true), "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelCurrentBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, currentBindingCalls(false, true));
    }

    @Test
    public void testLiveViewKernelCurrentBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, currentBindingCalls(false, true));
    }

    private static String[] lagBindingCalls(boolean columns) {
        return new String[]{"lag(k)", "lag(k,1,k+7L)", "lag(k::DOUBLE,1,-0.5)", "lag(ts::DATE,1,13::DATE)",
                "lag(ts,1,13::TIMESTAMP)", "lag(ts::TIMESTAMP_NS,1,13::TIMESTAMP_NS)",
                "lag(" + (columns ? "d64" : "x::DECIMAL(16,0)") + ",1,-17::DECIMAL(16,0))"};
    }

    @Test
    public void testLiveViewKernelLagBindingPlansAndDemand() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String frame : new String[]{"ROWS 1 PRECEDING", "ANCHOR EXPRESSION timestamp_floor('1d',ts)"}) {
                final String from = " FROM base WINDOW w AS (PARTITION BY g,k ORDER BY ts " + frame + ")";
                final String sql = "SELECT ts,k,g" + kernelCalls(lagBindingCalls(true), "w", "") + from;
                execute("CREATE LIVE VIEW lag" + (frame.startsWith("ROWS") ? "r" : "a") + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding scalar = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final String plan = windowFunctionPlan(scalar);
                    Assert.assertEquals(plan, windowFunctionPlan(batch));
                    TestUtils.assertContains(plan, "lag(k, 1, NULL) over (partition by [g,k])");
                    final ObjList<WindowFunction> original = scalar.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> functions = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < functions.size(); i++) {
                        final WindowFunction bound = original.getQuick(i);
                        final WindowFunction call = functions.getQuick(i);
                        Assert.assertEquals(4, bound.getCheckpointKeyStartIndex());
                        Assert.assertEquals(2, call.getCheckpointKeyStartIndex());
                        Assert.assertSame(bound.getPartitionMap().getClass(), call.getPartitionMap().getClass());
                        Assert.assertArrayEquals(bound.checkpointFunctionIdentity().getEncoded(), call.checkpointFunctionIdentity().getEncoded());
                        Assert.assertEquals(bound.checkpointDependency().getKind(), call.checkpointDependency().getKind());
                        Assert.assertEquals(bound.checkpointDependency().getStateExtentLo(), call.checkpointDependency().getStateExtentLo());
                    }
                    Assert.assertEquals(scalar.fold(1, 3), batch.fold(1, 3));
                    scalar.restoreFrom(batch);
                    batch.restoreFrom(scalar, true);
                    Assert.assertEquals(scalar.fold(4, 6), batch.fold(4, 6));
                    assertSameCheckpointState(scalar, batch);
                }
                final String observed = "SELECT ts,lag(CASE WHEN test_latched_counter() THEN k ELSE 0L END,1,k+17L) OVER w v" + from;
                Assert.assertEquals(0, liveViewLegacyWindowCalls(observed));
                assertWindowBindingPlansAndDemand(observed, "lag(case(", "test_latched_counter()", ", 1, k+17L)");
            }
        });
    }

    @Test
    public void testLiveViewKernelLagBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String call : lagBindingCalls(true)) {
                assertDeferredPartitionMapBudget(call, " ROWS 1 PRECEDING");
            }
        });
    }

    @Test
    public void testLiveViewKernelLagBindingCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(lagBindingCalls(false), "ROWS 1 PRECEDING");
        assertKernelCheckpointsMatchLegacy(lagBindingCalls(false), "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelLagBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, lagBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelLagBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, lagBindingCalls(false));
    }

    @Test
    public void testLiveViewKernelUnkeyedCurrentBindingPlansAndDependencies() throws Exception {
        assertMemoryLeak(() -> {
            createDecimalAggregateBindingBase();
            for (String frame : new String[]{"ROWS 7 PRECEDING", "RANGE 7 PRECEDING"}) {
                final String sql = "SELECT ts,k" + kernelCalls(currentBindingCalls(true, false), "w", "")
                        + " FROM base WINDOW w AS (ORDER BY ts " + frame + ")";
                execute("CREATE LIVE VIEW u" + (frame.startsWith("ROWS") ? "r" : "t") + " FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final String plan = windowFunctionPlan(legacy);
                    Assert.assertEquals(plan, windowFunctionPlan(batch));
                    TestUtils.assertContains(plan, "last_value(d256) over (" + (frame.startsWith("ROWS") ? "rows" : "range")
                            + " between 7 preceding and current row)");
                    final ObjList<WindowFunction> bound = legacy.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> nativeCalls = batch.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < bound.size(); i++) {
                        final WindowFunction expected = bound.getQuick(i);
                        final WindowFunction actual = nativeCalls.getQuick(i);
                        Assert.assertEquals(expected.getType(), actual.getType());
                        Assert.assertEquals(expected.getPassCount(), actual.getPassCount());
                        Assert.assertTrue(actual.isCheckpointStateless());
                        Assert.assertFalse(actual.supportsCheckpointState());
                        Assert.assertNull(actual.getPartitionMap());
                        Assert.assertEquals(expected.checkpointDependency().getKind(), actual.checkpointDependency().getKind());
                        Assert.assertArrayEquals(expected.checkpointFunctionIdentity().getEncoded(), actual.checkpointFunctionIdentity().getEncoded());
                    }
                    Assert.assertEquals(legacy.fold(1, 3), batch.fold(1, 3));
                    Assert.assertEquals(legacy.fold(4, 6), batch.fold(4, 6));
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelUnkeyedCurrentBindingCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(new String[]{"count(*)"}, "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "DOUBLE", "DOUBLE", true,
                kernelCalls(currentBindingCalls(false, false), "(ORDER BY ts RANGE 7000000 PRECEDING)", "u"));
    }

    @Test
    public void testLiveViewKernelUnkeyedCurrentBindingRestoresBatchFirst() throws Exception {
        assertUnkeyedCurrentBindingRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelUnkeyedCurrentBindingRestoresLegacyFirst() throws Exception {
        assertUnkeyedCurrentBindingRestarts(QueryEngine.LEGACY);
    }

    private void assertUnkeyedCurrentBindingRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String sql = "SELECT ts,k,last_value(v::DECIMAL(76,0)) OVER (ORDER BY ts ROWS 7 PRECEDING) a,"
                        + "last_value(v::DOUBLE) OVER (ORDER BY ts RANGE 7 PRECEDING) b,"
                        + "count(*) OVER (PARTITION BY k ORDER BY ts ROWS 1 PRECEDING) c FROM base";
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,8),(2,2,NULL),(3,1,12)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (5,1,21),(5,2,NULL)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT a::LONG a,b::LONG b,c FROM lv WHERE ts=5::TIMESTAMP ORDER BY k").returns(
                            "a\tb\tc\n21\t21\t2\nnull\tnull\t2\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4,1,19)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a::LONG a,b::LONG b,c FROM lv WHERE ts>=4::TIMESTAMP ORDER BY ts,k").returns(
                            "a\tb\tc\n19\t19\t2\n21\t21\t2\nnull\tnull\t2\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchoredLastExpressionsReadEveryInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,i INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,1,'11','bad_1'),(1,1,2,NULL,'bad_2'),(2,1,3,'21','bad_3'),"
                    + "(3,1,4,'31','bad_4'),(3,2,5,NULL,'bad_5'),(9,1,6,'91','bad_6')");
            drainWalQueue();
            final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
            int boundCalls = 0;
            for (String treatment : new String[]{"", " IGNORE NULLS"}) {
                for (int failing = 1; failing <= 6; failing++) {
                    final String sql = "SELECT ts,last_value((CASE WHEN i=" + failing
                            + " THEN b ELSE a END)::DECIMAL(38,0))" + treatment + " OVER w v" + from;
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        assertFiniteValueCastFailure(legacy, batch, 1, 9, "bad_" + failing);
                    }
                    if (failing == 1) {
                        boundCalls += liveViewLegacyWindowCalls(sql);
                    }
                }
            }
            final String first = "last_value((CASE WHEN i=4 THEN b ELSE a END)::DECIMAL(38,0)) OVER w f";
            final String second = "last_value((CASE WHEN i=4 THEN 'sibling_error' ELSE a END)::DECIMAL(76,0)) IGNORE NULLS OVER w l";
            for (String left : new String[]{first, second}) {
                final String sql = "SELECT ts," + left + "," + (left.equals(first) ? second : first) + from;
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 1), batch.fold(1, 1));
                    assertSamePartitionStates(legacy, batch);
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(2, 2), batch.fold(2, 2));
                    assertSamePartitionStates(legacy, batch);
                    legacy.restoreFrom(batch);
                    assertFiniteValueCastFailure(legacy, batch, 3, 9, left.equals(first) ? "bad_4" : "sibling_error");
                }
            }
            Assert.assertEquals(0, boundCalls);
        });
    }

    @Test
    public void testLiveViewKernelAnchoredLastExpressionCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = {"last_value(x::DECIMAL(4,2))", "last_value(y::DECIMAL(76,2)) IGNORE NULLS",
                "last_value(x::DECIMAL(9,2)::DOUBLE)", "last_value(y::DECIMAL(9,2)::LONG::DATE) IGNORE NULLS",
                "last_value(x::DECIMAL(9,2)::LONG::TIMESTAMP_NS)"};
        assertNativeCheckpointSegments(calls, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW "
                + "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "VARCHAR", "VARCHAR", true);
    }

    @Test
    public void testLiveViewKernelAnchoredLastExpressionRestartsBatchFirst() throws Exception {
        assertAnchoredLastExpressionRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelAnchoredLastExpressionRestartsLegacyFirst() throws Exception {
        assertAnchoredLastExpressionRestarts(QueryEngine.LEGACY);
    }

    private void assertAnchoredLastExpressionRestarts(QueryEngine first) throws Exception {
        final String definition = "SELECT ts,k,last_value(a::DECIMAL(38,0)) OVER w f,last_value(b::DECIMAL(76,0)) IGNORE NULLS OVER w n,"
                + "last_value(a::DECIMAL(18,0)) IGNORE NULLS OVER w l FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
        assertValueExpressionRestarts(first, definition, "22\t102\t22\n", "44\t104\t44\n55\t105\t55\n", "33\t103\t33\n44\t104\t44\n55\t105\t55\n");
    }

    @Test
    public void testLiveViewKernelAnchoredOrdinalExpressionsReadAfterCapture() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,i INT,v VARCHAR,bad VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,1,'11','bad_1'),(1,1,2,NULL,'bad_2'),(2,1,3,'21','bad_3'),"
                    + "(3,1,4,'31','bad_4'),(3,2,5,NULL,'bad_5'),(9,1,6,'91','bad_6')");
            drainWalQueue();
            final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
            final String[] casts = {"DECIMAL(2,0)", "DECIMAL(4,0)", "DECIMAL(8,0)", "DECIMAL(16,0)", "DECIMAL(38,0)", "DECIMAL(76,0)",
                    "DECIMAL(16,0)::LONG", "DECIMAL(16,0)::DOUBLE", "DECIMAL(16,0)::LONG::DATE", "DECIMAL(16,0)::LONG::TIMESTAMP",
                    "DECIMAL(16,0)::LONG::TIMESTAMP_NS"};
            int boundCalls = 0;
            for (String cast : casts) {
                for (boolean nth : new boolean[]{false, true}) {
                    for (int failing = 1; failing <= 6; failing++) {
                        final String value = "(CASE WHEN i=" + failing + " THEN bad ELSE v END)::" + cast;
                        final String sql = "SELECT ts," + (nth ? "nth_value(" + value + ",2)" : "first_value(" + value + ")") + " OVER w v" + from;
                        try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                             KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                            assertFiniteValueCastFailure(legacy, batch, 1, 9, "bad_" + failing);
                        }
                        if (failing == 1) {
                            boundCalls += liveViewLegacyWindowCalls(sql);
                        }
                    }
                }
            }
            Assert.assertEquals(0, boundCalls);
        });
    }

    @Test
    public void testLiveViewKernelAnchoredOrdinalExpressionCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = {"first_value(x::DECIMAL(4,2))", "nth_value(y::DECIMAL(76,2),2)",
                "first_value(x::DECIMAL(9,2)::DOUBLE)", "nth_value(y::DECIMAL(9,2)::LONG::DATE,4)",
                "first_value(x::DECIMAL(9,2)::LONG::TIMESTAMP_NS)"};
        assertNativeCheckpointSegments(calls, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW "
                + "ANCHOR EXPRESSION timestamp_floor('1d',ts)", "VARCHAR", "VARCHAR", true);
    }

    @Test
    public void testLiveViewKernelAnchoredOrdinalExpressionRestartsBatchFirst() throws Exception {
        assertAnchoredOrdinalExpressionRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelAnchoredOrdinalExpressionRestartsLegacyFirst() throws Exception {
        assertAnchoredOrdinalExpressionRestarts(QueryEngine.LEGACY);
    }

    private void assertAnchoredOrdinalExpressionRestarts(QueryEngine first) throws Exception {
        final String definition = "SELECT ts,k,first_value(a::DECIMAL(38,0)) OVER w f,nth_value(b::DECIMAL(76,0),2) OVER w n,"
                + "first_value(a::DECIMAL(18,0)) OVER w l FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
        final String captured = "11\t102\t11\n";
        assertValueExpressionRestarts(first, definition, captured, captured + captured, captured + captured + captured);
    }

    @Test
    public void testLiveViewKernelDelayedLastExpressionsUseTheirUpperBound() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'-18446744073709551619','11'),(1,1,NULL,'12'),(2,1,'21',NULL),"
                    + "(3,1,'31','33'),(4,2,'41','44'),(5,1,'earlier_value','sibling_error'),(6,1,'later_value','later_sibling')");
            drainWalQueue();
            int boundCalls = 0;
            for (int prior : new int[]{1, 2, 5}) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND " + prior + " PRECEDING)";
                final String first = "last_value(a::DECIMAL(38,0)) OVER w f";
                final String second = "last_value(b::DECIMAL(76,0)) OVER w l";
                for (String left : new String[]{first, second}) {
                    final String sql = "SELECT ts," + left + "," + (left.equals(first) ? second : first) + from;
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 1), batch.fold(1, 1));
                        assertSamePartitionStates(legacy, batch);
                        batch.restoreFrom(legacy);
                        Assert.assertEquals(legacy.fold(2, 3), batch.fold(2, 3));
                        assertSamePartitionStates(legacy, batch);
                        legacy.restoreFrom(batch);
                        Assert.assertEquals(legacy.fold(4, 4), batch.fold(4, 4));
                        assertFiniteValueCastFailure(legacy, batch, 5, 6, left.equals(first) ? "earlier_value" : "sibling_error");
                    }
                    boundCalls += liveViewLegacyWindowCalls(sql);
                }
            }
            Assert.assertEquals(0, boundCalls);
        });
    }

    @Test
    public void testLiveViewKernelDelayedLastExpressionCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = {"last_value(x::DECIMAL(4,2))", "last_value(y::DECIMAL(76,2))",
                "last_value(x::DECIMAL(9,2)::DOUBLE)", "last_value(y::DECIMAL(9,2)::LONG::DATE)", "last_value(x::DECIMAL(9,2)::LONG::TIMESTAMP_NS)"};
        assertNativeCheckpointSegments(calls, "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", "VARCHAR", "VARCHAR", false);
    }

    @Test
    public void testLiveViewKernelDelayedLastExpressionRestartsBatchFirst() throws Exception {
        assertDelayedLastExpressionRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelDelayedLastExpressionRestartsLegacyFirst() throws Exception {
        assertDelayedLastExpressionRestarts(QueryEngine.LEGACY);
    }

    private void assertDelayedLastExpressionRestarts(QueryEngine first) throws Exception {
        final String definition = "SELECT ts,k,last_value(a::DECIMAL(38,0)) OVER w f,last_value(b::DECIMAL(76,0)) OVER w n,"
                + "last_value(a::DECIMAL(18,0)) OVER w l FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)";
        assertValueExpressionRestarts(first, definition, "11\t101\t11\n", "22\t102\t22\n44\t104\t44\n", "22\t102\t22\n33\t103\t33\n44\t104\t44\n");
    }

    @Test
    public void testLiveViewKernelWidenedPositionalInputsAndPages() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,b BYTE,h SHORT,i INT,f FLOAT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final byte[] bytes = {Byte.MIN_VALUE, Byte.MAX_VALUE, -1, 0, 1, 9};
            final short[] shorts = {Short.MAX_VALUE, Short.MIN_VALUE, 0, 1, -1, 9};
            final int[] ints = {Integer.MAX_VALUE, Numbers.INT_NULL, Integer.MIN_VALUE + 1, 0, 1, 9};
            final int[] floats = {0x80000000, 0x7fa12345, 0xffc43210, 1, 0x7f800000, 0xff800000};
            try (WalWriter writer = engine.getWalWriter(engine.verifyTableName("base"))) {
                for (int pass = 0; pass < 2; pass++) {
                    for (int i = 0; i < floats.length; i++) {
                        final TableWriter.Row row = writer.newRow(1 + pass * 10 + i);
                        row.putLong(1, i);
                        row.putByte(2, bytes[i]);
                        row.putShort(3, shorts[i]);
                        row.putInt(4, ints[i]);
                        row.putFloat(5, Float.intBitsToFloat(floats[i]));
                        row.append();
                    }
                }
                writer.commit();
            }
            drainWalQueue();
            final String[] columns = {"b", "h", "i", "f"};
            final String[] frames = {"ANCHOR EXPRESSION timestamp_floor('1d',ts)", "ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING",
                    "RANGE BETWEEN 10 PRECEDING AND 1 PRECEDING", ANCHORED_EXCLUDED_RANGE};
            int boundCalls = 0;
            for (int frame = 0; frame < frames.length; frame++) {
                final List<String> calls = new ArrayList<>();
                for (String col : columns) {
                    calls.add("first_value(" + col + ")");
                }
                for (String col : columns) {
                    calls.add("nth_value(" + col + ",2)");
                    if (frame != 3) {
                        calls.add("first_value(" + col + ") IGNORE NULLS");
                    }
                    if (frame != 0) {
                        calls.add("last_value(" + col + ")");
                        calls.add("last_value(" + col + ") IGNORE NULLS");
                    }
                }
                final String sql = "SELECT ts,k" + kernelCalls(calls.toArray(String[]::new), "w", "") +
                        " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[frame] + ")";
                execute("CREATE LIVE VIEW widened" + frame + " FLUSH EVERY 100ms START FROM NOW AS " + sql);
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                    assertSamePartitionStates(legacy, batch);
                    Assert.assertEquals(windowFunctionPlan(legacy), windowFunctionPlan(batch));
                    if (frame == 0) {
                        for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                            final ObjList<WindowFunction> fs = folding.plan.getWindowFactory().getWindowFunctions();
                            for (int key = 0; key < floats.length; key++) {
                                final long[] words = {bytes[key], shorts[key], Numbers.intToLong(ints[key]),
                                        Double.doubleToRawLongBits(Float.intBitsToFloat(floats[key]))};
                                for (int col = 0; col < columns.length; col++) {
                                    final ByteBuffer state = longKeyStatePage(fs.getQuick(col), key);
                                    Assert.assertEquals(words[col], state.getLong());
                                    Assert.assertEquals(1, state.get());
                                    Assert.assertFalse(state.hasRemaining());
                                }
                            }
                        }
                    }
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(11, 13), batch.fold(11, 13));
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(14, 16), batch.fold(14, 16));
                    assertSamePartitionStates(legacy, batch);
                }
                boundCalls += liveViewLegacyWindowCalls(sql);
            }
            Assert.assertEquals(0, boundCalls);
        });
    }

    @Test
    public void testLiveViewKernelWidenedPositionalCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = {"first_value(x)", "nth_value(y,2)", "last_value(x) IGNORE NULLS", "last_value(y)"};
        assertNativeCheckpointSegments(calls, "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "BYTE", "SHORT", false);
        assertNativeCheckpointSegments(calls, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "INT", "FLOAT", false);
        assertNativeCheckpointSegments(calls, ANCHORED_EXCLUDED_RANGE, "FLOAT", "BYTE", true);
    }

    @Test
    public void testLiveViewKernelWidenedPositionalRestartsBatchFirst() throws Exception {
        assertWidenedPositionalRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelWidenedPositionalRestartsLegacyFirst() throws Exception {
        assertWidenedPositionalRestarts(QueryEngine.LEGACY);
    }

    private void assertWidenedPositionalRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,b BYTE,h SHORT,i INT,f FLOAT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String sql = "SELECT ts,k,first_value(b) OVER w b,nth_value(h,2) OVER w h,"
                        + "first_value(i) IGNORE NULLS OVER w i,last_value(f) IGNORE NULLS "
                        + "OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) f "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,-128,-32768,NULL,-0.0),(2,1,7,20,42,1.5),(3,2,56,56,56,3),(4,1,9,40,84,2.5)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT b,h,i,f FROM lv WHERE k=1 AND ts=4::TIMESTAMP").returns("b\th\ti\tf\n-128\t20\t42\t1.5\n");
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (5,1,10,50,105,4.5),(6,1,12,60,126,6.5)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan("SELECT b,h,i,f FROM lv WHERE ts>=5::TIMESTAMP ORDER BY ts").returns("b\th\ti\tf\n7\t40\t42\t2.5\n9\t50\t84\t4.5\n");
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (3,1,-7,-30,-63,-3.5)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT b,h,i,f FROM lv WHERE ts>=4::TIMESTAMP ORDER BY ts")
                            .returns("b\th\ti\tf\n7\t-30\t42\t-3.5\n-7\t40\t-63\t2.5\n9\t50\t84\t4.5\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelImplicitPositionalTextReadsOnlyCapturedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,c CHAR,d CHAR,s STRING,t STRING,v VARCHAR,z VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'2','X','4.5','skip_t',NULL,'skip_z'),(2,1,'Y','7','skip_s','-2.5','3.25','6.5'),"
                    + "(3,1,'Z','W','skip_s','skip_t','skip_v','skip_z'),(4,2,'Q','P','bad_s','bad_t','bad_v','bad_z'),"
                    + "(5,2,'Q','P','bad_s','bad_t','bad_v','bad_z')");
            drainWalQueue();
            final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            final String[] calls = {"first_value(c)", "nth_value(d,2)", "first_value(s)", "nth_value(t,2)",
                    "first_value(v) IGNORE NULLS", "nth_value(z,2)"};
            final String[] errors = {"Q", "P", "bad_s", "bad_t", "bad_v", "bad_z"};
            int bound = 0;
            for (int i = 0; i < calls.length; i++) {
                final String sql = "SELECT ts,k," + calls[i] + " OVER w a" + from;
                execute("CREATE LIVE VIEW parsed" + i + " FLUSH EVERY 100ms START FROM NOW AS " + sql);
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 1), batch.fold(1, 1));
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(2, 2), batch.fold(2, 2));
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(3, 3), batch.fold(3, 3));
                    assertSamePartitionStates(legacy, batch);
                    assertFiniteValueCastFailure(legacy, batch, 4, 5, errors[i]);
                }
                bound += liveViewLegacyWindowCalls(sql);
            }
            Assert.assertEquals(0, bound);
        });
    }

    @Test
    public void testLiveViewKernelImplicitPositionalTextOrdinaryCapture() throws Exception {
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,ord INT,c CHAR,s STRING,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base VALUES (1,1,2,'3','ord_bad',NULL),(2,1,4,'X','6.5','8.25'),"
                        + "(3,1,3,'Z','skip_s','skip_v'),(4,1,1,'2','skip_s',NULL)");
                drainWalQueue();
                for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    selectEngine(selected);
                    for (String key : new String[]{"", "PARTITION BY k "}) {
                        final String over = " OVER w z FROM base WINDOW w AS (" + key + "ORDER BY ";
                        final String frame = " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ORDER BY ts";
                        final String[] queries = {"first_value(c)" + over + "ts", "first_value(c)" + over + "ord",
                                "nth_value(s,2)" + over + "ts", "first_value(v) IGNORE NULLS" + over + "ts"};
                        final double[][] expected = {{3, 3, 3, 3}, {2, 2, 2, 2}, {Double.NaN, 6.5, 6.5, 6.5},
                                {Double.NaN, 8.25, 8.25, 8.25}};
                        for (int i = 0; i < queries.length; i++) {
                            try (RecordCursorFactory factory = engine.select("SELECT " + queries[i] + frame, sqlExecutionContext)) {
                                for (int opening = 0; opening < 2; opening++) {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        for (double value : expected[i]) {
                                            Assert.assertTrue(cursor.hasNext());
                                            Assert.assertEquals(value, i < 2 ? cursor.getRecord().getLong(0) : cursor.getRecord().getDouble(0), 0);
                                        }
                                        Assert.assertFalse(cursor.hasNext());
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelImplicitPositionalTextReadsEachFiniteRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,c CHAR,s STRING,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'2','1.25','1.75'),(1,1,'7',NULL,NULL),(2,1,'8','2.5','-0.0'),"
                    + "(3,1,'X','bad_string','bad_varchar'),(4,2,'Y','next_string','next_varchar')");
            drainWalQueue();
            for (String frame : new String[]{"ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING", "RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING", ANCHORED_EXCLUDED_RANGE}) {
                final String from = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
                final String[] calls = {"first_value(c)", "nth_value(s,2)", "last_value(v) IGNORE NULLS"};
                final String[] bad = {"X", "bad_string", "bad_varchar"};
                for (int i = 0; i < calls.length; i++) {
                    final String sql = "SELECT ts," + calls[i] + " OVER w a," + calls[(i + 1) % calls.length] + " OVER w b" + from;
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                        assertSamePartitionStates(legacy, batch);
                        batch.restoreFrom(legacy);
                        assertFiniteValueCastFailure(legacy, batch, 3, 4, bad[i]);
                    }
                    Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelImplicitPositionalTextCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = {"first_value(x)", "nth_value(y,2)", "last_value(x) IGNORE NULLS", "last_value(y)",
                "nth_value((abs(coalesce(k,0L))%10)::VARCHAR::CHAR,3)"};
        assertNativeCheckpointSegments(calls, "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "STRING", "VARCHAR", false);
        assertNativeCheckpointSegments(calls, ANCHORED_EXCLUDED_RANGE, "VARCHAR", "STRING", true);
    }

    @Test
    public void testLiveViewKernelImplicitPositionalTextRestartsBatchFirst() throws Exception {
        assertImplicitPositionalTextRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelImplicitPositionalTextRestartsLegacyFirst() throws Exception {
        assertImplicitPositionalTextRestarts(QueryEngine.LEGACY);
    }

    private void assertImplicitPositionalTextRestarts(QueryEngine first) throws Exception {
        final String definition = "SELECT ts,k,first_value(coalesce(a,'0')::CHAR) OVER w f,nth_value(b::STRING,2) OVER w n,last_value(a) OVER w l"
                + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)";
        assertValueExpressionRestarts(first, definition, "1\t102.0\t22.0\n", "2\t104.0\t44.0\n4\t105.0\t55.0\n",
                "2\t103.0\t33.0\n3\t104.0\t44.0\n4\t105.0\t55.0\n");
    }

    @Test
    public void testLiveViewKernelCurrentRangePeersKeepOnlyTheCurrentTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,n LONG,x DOUBLE,d DECIMAL(38,2)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL,-0.0,NULL),(1,1,7,2.0,'19.25'),(1,2,3,'Infinity'::DOUBLE,3),"
                    + "(1,1,9,0.0,9),(2,1,NULL,NULL,NULL),(2,1,-4,-3.0,-4),(4,1,11,4.5,11)");
            drainWalQueue();
            final String[] calls = {"first_value(n)", "nth_value(n,2)", "first_value(n) IGNORE NULLS", "last_value(n) IGNORE NULLS",
                    "count(n)", "sum(x)", "avg(x)", "min(n)", "min(x)", "sum(d)", "avg(d)", "max(d)",
                    "first_value(x)", "nth_value(d,2)", "last_value(x) IGNORE NULLS"};
            final String sql = "SELECT ts,k" + kernelCalls(calls, "w", "") + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE CURRENT ROW)";
            execute("CREATE LIVE VIEW peers FLUSH EVERY 100ms START FROM NOW AS " + sql);
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 1), batch.fold(1, 1));
                assertSamePartitionStates(legacy, batch);
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> fs = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < 2; i++) {
                        assertStateWords(longKeyStatePage(fs.getQuick(i), 1), 3, 3, 1, Numbers.LONG_NULL, 1, 7, 1, 9);
                    }
                    assertStateWords(longKeyStatePage(fs.getQuick(2), 1), 2, 1, 7, 1, 9);
                    assertStateWords(longKeyStatePage(fs.getQuick(3), 1), 1, 1, 9);
                }
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(2, 2), batch.fold(2, 2));
                assertSamePartitionStates(legacy, batch);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(4, 4), batch.fold(4, 4));
                assertSamePartitionStates(legacy, batch);
                assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), 1, 1, 4, 11);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelCurrentRangePeersCheckpointSegments() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        final String[] calls = {"first_value(x)", "first_value(y) IGNORE NULLS", "nth_value(y,2)", "last_value(x) IGNORE NULLS",
                "count(*)", "count(y)", "sum(x)", "avg(y)", "min(x)", "max(k)"};
        assertNativeCheckpointSegments(calls, "RANGE CURRENT ROW", "DOUBLE", "DOUBLE", false);
        assertNativeCheckpointSegments(calls, "RANGE CURRENT ROW", "DECIMAL(4,2)", "DECIMAL(76,2)", false);
    }

    @Test
    public void testLiveViewKernelCurrentRangePeersRestartBatchFirst() throws Exception {
        assertCurrentRangePeersRestart(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelCurrentRangePeersRestartLegacyFirst() throws Exception {
        assertCurrentRangePeersRestart(QueryEngine.LEGACY);
    }

    private void assertCurrentRangePeersRestart(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,id INT,n LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String sql = "SELECT ts,k,id,first_value(n) OVER w f,nth_value(n,2) OVER w nth_n,first_value(n) IGNORE NULLS OVER w i,"
                        + "last_value(n) IGNORE NULLS OVER w l,count(*) OVER w c,min(n) OVER w m,sum(n::DOUBLE) OVER w s "
                        + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE CURRENT ROW)";
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                final String query = "SELECT id,f,nth_n n,i,l,c,m,s::LONG s FROM lv WHERE k=1 ORDER BY ts,id";
                final String header = "id\tf\tn\ti\tl\tc\tm\ts\n";
                final String firstRow = "1\t10\tnull\t10\t10\t1\t10\t10\n";
                final String secondGroup = "2\t20\tnull\t20\t20\t1\t20\t20\n";
                final String later = "3\t20\t30\t20\t30\t2\t20\t50\n4\t20\t30\t20\t30\t3\t20\t50\n5\t40\tnull\t40\t40\t1\t40\t40\n";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,1,10),(3,1,2,20)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(query).returns(header + firstRow + secondGroup);
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (3,1,3,30),(3,1,4,NULL),(5,1,5,40),(5,2,7,NULL)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query).returns(header + firstRow + secondGroup + later);
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (1,1,6,15)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query).returns(header + firstRow + "6\t10\t15\t10\t15\t2\t10\t25\n" + secondGroup + later);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteValuesReadEveryArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,i INT,v VARCHAR,bad VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,1,'11','bad_1'),(2,1,2,NULL,'bad_2'),(3,1,3,'31','bad_3'),(3,1,4,'32','bad_4'),"
                    + "(4,2,5,NULL,'bad_5'),(9,1,6,'91','bad_6')");
            drainWalQueue();
            int boundCalls = 0;
            for (String unit : new String[]{"ROWS", "RANGE"}) {
                for (String hi : new String[]{"CURRENT ROW", "2 PRECEDING"}) {
                    final String frame = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + unit + " BETWEEN 4 PRECEDING AND " + hi + ")";
                    for (String call : new String[]{"first_value(%s)", "first_value(%s) IGNORE NULLS", "nth_value(%s,2)", "nth_value(%s,9)", "last_value(%s)", "last_value(%s) IGNORE NULLS"}) {
                        for (int failing = 1; failing <= 6; failing++) {
                            final String expr = "(CASE WHEN i=" + failing + " THEN bad ELSE v END)::DECIMAL(38,0)";
                            final String sql = "SELECT ts," + String.format(call, expr) + " OVER w d" + frame;
                            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> folding.fold(1, 9));
                                    TestUtils.assertContains(error.getFlyweightMessage(), "bad_" + failing);
                                }
                            }
                            if (failing == 1) {
                                boundCalls += liveViewLegacyWindowCalls(sql);
                            }
                        }
                    }
                }
            }
            Assert.assertEquals(0, boundCalls);
        });
    }

    @Test
    public void testLiveViewKernelFiniteValueErrorsWithFalliblePartitionKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,i INT,k VARCHAR,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'1','11'),(2,2,'2','22'),(3,3,'key_only','33'),"
                    + "(4,4,'key_and_value','value_same_row'),(5,5,'1','value_earlier'),(6,6,'key_later','66')");
            drainWalQueue();
            final String key = "PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts ";
            final String[] calls = {"count(%s)", "first_value(%s)", "first_value(%s) IGNORE NULLS", "nth_value(%s,2)", "last_value(%s)", "last_value(%s) IGNORE NULLS"};
            final String lag = "SELECT ts,lag(v::DECIMAL(18,0)) OVER (" + key + "ROWS 1 PRECEDING) v FROM base";
            execute("CREATE LIVE VIEW lv_lag FLUSH EVERY 100ms START FROM NOW AS " + lag);
            try (KernelFolding legacy = new KernelFolding(lag, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(lag, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                batch.restoreFrom(legacy);
                assertFiniteValueCastFailure(legacy, batch, 4, 4, "key_and_value");
                assertFiniteValueCastFailure(legacy, batch, 5, 6, "value_earlier");
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(lag));
            int view = 0;
            for (String unit : new String[]{"ROWS", "RANGE"}) {
                final String frame = unit + " BETWEEN 4 PRECEDING AND 2 PRECEDING";
                for (String call : calls) {
                    final String sql = "SELECT ts," + String.format(call, "v::DECIMAL(38,0)") + " OVER w v FROM base WINDOW w AS (" + key + frame + ')';
                    execute("CREATE LIVE VIEW lv" + view++ + " FLUSH EVERY 100ms START FROM NOW AS " + sql);
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                        assertSamePartitionStates(legacy, batch);
                        batch.restoreFrom(legacy);
                        assertFiniteValueCastFailure(legacy, batch, 3, 4, "key_only");
                        assertFiniteValueCastFailure(legacy, batch, 4, 4, "key_and_value");
                        assertFiniteValueCastFailure(legacy, batch, 5, 6, "value_earlier");
                    }
                    Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                }
                // A key read ahead for a later row must let an earlier capture fail first, in either call order.
                final String finite = "first_value((i::VARCHAR)::DECIMAL(38,0)) OVER w f";
                final String capture = "first_value(v::DECIMAL(38,0)) OVER a c";
                for (String left : new String[]{finite, capture}) {
                    final String sql = "SELECT ts," + left + "," + (left.equals(capture) ? finite : capture) + " FROM base WINDOW w AS (" + key + frame
                            + "),a AS (PARTITION BY i ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1s',ts))";
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                        legacy.restoreFrom(batch);
                        final String sameRow = assertFiniteValueCastFailure(legacy, batch, 4, 4, null);
                        Assert.assertTrue(sameRow, sameRow.contains("key_and_value") || sameRow.contains("value_same_row"));
                        assertFiniteValueCastFailure(legacy, batch, 5, 6, "value_earlier");
                    }
                    Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteCountKeyErrorsRestartBatchFirst() throws Exception {
        assertFiniteCountKeyErrorsAfterRestart(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelFiniteCountKeyErrorsRestartLegacyFirst() throws Exception {
        assertFiniteCountKeyErrorsAfterRestart(QueryEngine.LEGACY);
    }

    @Test
    public void testLiveViewKernelDoubleAggregateKeyErrorsRestartBatchFirst() throws Exception {
        assertDoubleAggregateKeyErrorsAfterRestart(QueryEngine.BATCH, "sum");
    }

    @Test
    public void testLiveViewKernelDoubleAggregateKeyErrorsRestartLegacyFirst() throws Exception {
        assertDoubleAggregateKeyErrorsAfterRestart(QueryEngine.LEGACY, "sum");
    }

    private void assertFiniteCountKeyErrorsAfterRestart(QueryEngine first) throws Exception {
        assertFiniteAggregateKeyErrorsAfterRestart(first, "count(v::DECIMAL(38,0)) OVER rw rc,count(v::DECIMAL(38,0)) OVER rg tc",
                "3\t2\n", "3\t2\n3\t3\n", "3\t3\n3\t3\n3\t3\n");
    }

    private void assertDoubleAggregateKeyErrorsAfterRestart(QueryEngine first, String sum) throws Exception {
        assertFiniteAggregateKeyErrorsAfterRestart(first, sum + "(v::DECIMAL(38,0)::DOUBLE) OVER rw rc,avg(v::DECIMAL(38,0)::DOUBLE) OVER rg tc",
                "77.0\t33.0\n", "121.0\t49.5\n165.0\t55.0\n", "99.0\t33.0\n132.0\t44.0\n165.0\t55.0\n");
    }

    private void assertFiniteAggregateKeyErrorsAfterRestart(
            QueryEngine first, String calls, String beforeFailure, String afterRepair, String afterO3
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,id INT,k VARCHAR,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts,id)");
                final String key = "PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts ";
                final String definition = "SELECT ts,id," + calls + " FROM base "
                        + "WINDOW rw AS (" + key + "ROWS 2 PRECEDING),rg AS (" + key + "RANGE 2 PRECEDING)";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(definition));
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                final String query = "SELECT rc,tc FROM lv WHERE id=1 AND ts>=4::TIMESTAMP ORDER BY ts";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,'1','11'),(2,1,'1','22'),(3,2,'2',NULL),(4,1,'1','44')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query).returns("rc\ttc\n" + beforeFailure);
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                    execute("INSERT INTO base VALUES (5,1,'bad_aggregate_key','bad_aggregate_value')");
                    drainWalQueue();
                    setCurrentMicros(currentMicros + 200_000);
                    job.processNotificationsForTest();
                    Assert.assertTrue(view.getRefreshFaultCount() > 0);
                    Assert.assertTrue(view.getHeadCheckpointMaxTs() < 5);
                    assertLiveViewScan(query).returns("rc\ttc\n" + beforeFailure);
                    execute("INSERT INTO base VALUES (5,1,'1','55'),(6,1,'1','66')");
                    driveRefreshToQuiescence(job);
                    Assert.assertFalse(view.isInvalid());
                    assertLiveViewScan(query).returns("rc\ttc\n" + beforeFailure + afterRepair);
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (3,1,'1','33')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query).returns("rc\ttc\n" + afterO3);
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelMomentKeyErrorsRestartBatchFirst() throws Exception {
        assertDoubleAggregateKeyErrorsAfterRestart(QueryEngine.BATCH, "ksum");
    }

    @Test
    public void testLiveViewKernelMomentKeyErrorsRestartLegacyFirst() throws Exception {
        assertDoubleAggregateKeyErrorsAfterRestart(QueryEngine.LEGACY, "ksum");
    }

    @Test
    public void testLiveViewKernelMomentKeyAndArgumentFailures() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k VARCHAR,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'1','11'),(2,'2','22'),(3,'key_only','33'),(4,'key_and_value','same_row_value'),"
                    + "(5,'1','earlier_value'),(6,'later_key','66')");
            drainWalQueue();
            for (String function : LIVE_VIEW_KERNEL_MOMENTS) {
                for (String frame : function.equals("ksum(x)")
                        ? new String[]{"ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"}
                        : new String[]{"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"}) {
                    final String sql = "SELECT ts," + function.replace("(x)", "(v::DECIMAL(18,0)::DOUBLE)")
                            + " OVER w s FROM base WINDOW w AS (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts " + frame + ")";
                    Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                        assertSameCheckpointState(legacy, batch);
                        batch.restoreFrom(legacy);
                        legacy.restoreFrom(batch, true);
                        assertFiniteValueCastFailure(legacy, batch, 3, 4, "key_only");
                        assertFiniteValueCastFailure(legacy, batch, 4, 4, "key_and_value");
                        assertFiniteValueCastFailure(legacy, batch, 5, 6, "earlier_value");
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelDoubleAggregateKeyAndArgumentFailures() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k VARCHAR,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'1','10'),(2,'2','20'),(3,'key_only','30'),(4,'key_and_value','same_row_value'),"
                    + "(5,'1','earlier_value'),(6,'later_key','60')");
            drainWalQueue();
            for (String frame : new String[]{"ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 4 PRECEDING AND 2 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", ""}) {
                final String sum = "sum(v::DECIMAL(18,0)::DOUBLE) OVER w s";
                final String avg = "avg(v::DECIMAL(18,0)::DOUBLE) OVER w a";
                for (String calls : new String[]{sum, avg, avg + "," + sum}) {
                    final String sql = "SELECT ts," + calls + " FROM base WINDOW w AS (PARTITION BY k::DECIMAL(18,0)::LONG ORDER BY ts " + frame + ")";
                    Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                        assertSameCheckpointState(legacy, batch);
                        batch.restoreFrom(legacy);
                        legacy.restoreFrom(batch);
                        assertFiniteValueCastFailure(legacy, batch, 3, 4, "key_only");
                        assertFiniteValueCastFailure(legacy, batch, 4, 4, "key_and_value");
                        assertFiniteValueCastFailure(legacy, batch, 5, 6, "earlier_value");
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteValueErrorsAcrossCheckpoints() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'-18446744073709551619','11'),(2,2,NULL,'12'),(3,1,'31',NULL),(3,1,'32','13'),"
                    + "(4,2,'41','14'),(5,1,'value_error','sibling_error'),(6,1,'later_value','later_sibling')");
            drainWalQueue();
            for (String unit : new String[]{"ROWS", "RANGE"}) {
                final String frame = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + unit + " BETWEEN 4 PRECEDING AND 2 PRECEDING)";
                final String first = "first_value(a::DECIMAL(38,0)) OVER w f";
                final String last = "last_value(b::DECIMAL(76,0)) IGNORE NULLS OVER w l";
                for (String left : new String[]{first, last}) {
                    final String sql = "SELECT ts," + left + "," + (left.equals(first) ? last : first) + ",nth_value(a::DECIMAL(38,0),2) OVER w n" + frame;
                    try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                         KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                        Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                        assertSamePartitionStates(legacy, batch);
                        batch.restoreFrom(legacy);
                        Assert.assertEquals(legacy.fold(3, 3), batch.fold(3, 3));
                        assertSamePartitionStates(legacy, batch);
                        legacy.restoreFrom(batch);
                        Assert.assertEquals(legacy.fold(4, 4), batch.fold(4, 4));
                        assertSamePartitionStates(legacy, batch);
                        assertFiniteValueCastFailure(legacy, batch, 5, 6, left.equals(first) ? "value_error" : "sibling_error");
                    }
                    Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteValueExpressionRestartsBatchFirst() throws Exception {
        assertFiniteValueExpressionRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelFiniteValueExpressionRestartsLegacyFirst() throws Exception {
        assertFiniteValueExpressionRestarts(QueryEngine.LEGACY);
    }

    private void assertFiniteValueExpressionRestarts(QueryEngine first) throws Exception {
        final String definition = "SELECT ts,k,first_value(a::DECIMAL(38,0)) OVER rw f,nth_value(b::DECIMAL(76,0),2) OVER rw n,"
                + "last_value(a::DECIMAL(38,0)) IGNORE NULLS OVER rg l FROM base "
                + "WINDOW rw AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING),"
                + " rg AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING)";
        assertValueExpressionRestarts(first, definition, "11\t102\t22\n", "22\t104\t44\n44\t105\t55\n", "22\t103\t33\n33\t104\t44\n44\t105\t55\n");
    }

    private void assertValueExpressionRestarts(QueryEngine first, String definition, String before, String appended, String repaired) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts,k)");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                final String query = "SELECT f,n,l FROM lv WHERE k=1 AND ts>=4::TIMESTAMP ORDER BY ts";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,'11','101'),(2,1,'22','102'),(3,2,NULL,NULL),(4,1,'44','104')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query).returns("f\tn\tl\n" + before);
                }
                selectEngine(first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                    execute("INSERT INTO base VALUES (5,1,'bad_after_restart','105')");
                    drainWalQueue();
                    setCurrentMicros(currentMicros + 200_000);
                    job.processNotificationsForTest();
                    Assert.assertTrue("failed input after restoring the preceding checkpoint", view.getRefreshFaultCount() > 0);
                    Assert.assertTrue(view.getHeadCheckpointMaxTs() < 5);
                    assertLiveViewScan(query).returns("f\tn\tl\n" + before);
                    // Correct the failed base row. The next refresh replays the valid state and writes both rows once.
                    execute("INSERT INTO base VALUES (5,1,'55','105'),(6,1,'66','106')");
                    driveRefreshToQuiescence(job);
                    Assert.assertFalse(view.isInvalid());
                    assertLiveViewScan(query).returns("f\tn\tl\n" + before + appended);
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (3,1,'33','103')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(query).returns("f\tn\tl\n" + repaired);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(definition));
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelFiniteValuesRestoreEarliestErrorInRowOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'1','1'),(2,2,'2','2'),(3,1,'3','3'),(4,3,'first_bad','second_bad'),(5,1,'later_bad','later_bad')");
            drainWalQueue();
            final String tail = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING),"
                    + " a AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1s',ts))";
            final String eager = "last_value(b::DECIMAL(38,0)) IGNORE NULLS OVER w l";
            final String capture = "first_value(a::DECIMAL(38,0)) OVER a f";
            final String later = "nth_value((CASE WHEN k=3 THEN '4' ELSE a END)::DECIMAL(38,0),2) OVER w n";
            for (String first : new String[]{capture, eager, later}) {
                final String sql = "SELECT ts," + first + "," + (first.equals(eager) ? capture : eager) + tail;
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(3, 3), batch.fold(3, 3));
                    legacy.restoreFrom(batch);
                    assertFiniteValueCastFailure(legacy, batch, 4, 5, first.equals(capture) ? "first_bad" : "second_bad");
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    private static String assertFiniteValueCastFailure(KernelFolding legacy, KernelFolding batch, long lo, long hi, @Nullable String needle) {
        final ImplicitCastException expected = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(lo, hi));
        final String message = expected.getFlyweightMessage().toString();
        final int position = expected.getPosition();
        if (needle != null) {
            TestUtils.assertContains(message, needle);
        }
        final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(lo, hi));
        TestUtils.assertEquals(message, actual.getFlyweightMessage());
        Assert.assertEquals(position, actual.getPosition());
        return message;
    }

    @Test
    public void testLiveViewKernelFiniteValueExpressionCheckpointSegments() throws Exception {
        final String[] calls = {"first_value(x::DECIMAL(38,2))", "first_value(y::DECIMAL(76,2)) IGNORE NULLS",
                "nth_value(x::DECIMAL(18,2),2)", "last_value(y::DECIMAL(76,2))", "last_value(x::DECIMAL(4,2)) IGNORE NULLS",
                "first_value((k % 97)::VARCHAR::DECIMAL(2,0))", "nth_value(y::DECIMAL(9,2),9)", "first_value(x::DECIMAL(9,2)::DOUBLE)",
                "first_value(y::DECIMAL(9,2)::LONG) IGNORE NULLS", "last_value(x::DECIMAL(9,2)::LONG::DATE)",
                "nth_value(y::DECIMAL(9,2)::LONG::TIMESTAMP_NS,2)"};
        assertKernelCheckpointsMatchLegacy(calls, "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "VARCHAR", "VARCHAR");
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "VARCHAR", "VARCHAR");
    }

    @Test
    public void testLiveViewKernelValueExpressionsAcrossFolds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,g SYMBOL,k LONG,x DOUBLE,txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'a',10,-0.0,'10'),(2,'b',NULL,2.5,'20'),(3,'a',11,NULL,'bad'),"
                    + "(4,'b',12,-1.5,'bad'),(5,'a',15,5.0,'bad'),(6,'a',21,3.0,'bad'),(7,'b',17,NULL,'bad')");
            drainWalQueue();
            for (boolean running : new boolean[]{true, false}) {
                final String frame = running ? "ROWS UNBOUNDED PRECEDING" : "ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING";
                final String sql = "SELECT ts,first_value(k + 7L) OVER w f,nth_value(x * 2.0,2) OVER w n"
                        + (running ? "" : ",last_value(k - 3L) OVER w l") + " FROM base WINDOW w AS (PARTITION BY g ORDER BY ts " + frame + ')';
                Assert.assertEquals(frame, 0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    long lo = 1;
                    for (long hi : new long[]{2, 4, 7}) {
                        Assert.assertEquals(legacy.fold(lo, hi), batch.fold(lo, hi));
                        assertSamePartitionStates(legacy, batch);
                        batch.restoreFrom(legacy);
                        legacy.restoreFrom(batch);
                        lo = hi + 1;
                    }
                }
            }
            final String lazy = "SELECT ts,first_value(txt::LONG) OVER (PARTITION BY g ORDER BY ts ROWS UNBOUNDED PRECEDING) f FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(lazy));
            try (KernelFolding legacy = new KernelFolding(lazy, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(lazy, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(3, 4), batch.fold(3, 4));
                assertSamePartitionStates(legacy, batch);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(5, 7), batch.fold(5, 7));
                assertSamePartitionStates(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningCapturePreservesSiblingErrorOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'1','1'),(2,1,'skip','2'),(3,2,'first_error','sum_error')");
            drainWalQueue();
            final String first = "first_value(a::DECIMAL(18,0)) OVER w f";
            final String sum = "sum(b::DECIMAL(18,0)) OVER w s";
            final String lag = "lag(1L,1,b::DECIMAL(18,0)::LONG) OVER w l";
            final String lagBoth = "lag(CASE WHEN k=2 THEN a::DECIMAL(18,0)::LONG ELSE 1L END,1,b::DECIMAL(18,0)::LONG) OVER w l";
            for (String projections : new String[]{first + "," + sum, sum + "," + first, first + "," + lag, lag + "," + first, lagBoth}) {
                final String sql = "SELECT ts," + projections + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1s',ts))";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 1), batch.fold(1, 1));
                    batch.restoreFrom(legacy);
                    final String message = assertSameFoldCastError(legacy, batch, 2, 3);
                    if (projections.equals(lagBoth)) {
                        TestUtils.assertContains(message, "first_error");
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningCaptureRestoresBatchFirst() throws Exception {
        assertRunningCaptureRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelRunningCaptureRestoresLegacyFirst() throws Exception {
        assertRunningCaptureRestarts(QueryEngine.LEGACY);
    }

    private void assertRunningCaptureRestarts(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String definition = "SELECT ts,k,first_value(a::DECIMAL(38,0)) OVER w f,nth_value(b::DECIMAL(38,0),2) OVER w n"
                        + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1s',ts))";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(definition));
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                final String firstTwo = "k\tf\tn\n1\t18446744073709551619\t\n2\t\t\n";
                final String firstKey = "1\t18446744073709551619\t33\n";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (10,1,'18446744073709551619','skip'),(20,2,NULL,'skip'),(30,1,'skip','33')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT k,f,n FROM lv ORDER BY ts").expectSize().returns(firstTwo + firstKey);
                }
                for (QueryEngine selected : new QueryEngine[]{first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH, first}) {
                    selectEngine(selected);
                    restartLiveViews();
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        drainJob(job);
                        final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                        Assert.assertTrue(view.isCheckpointRestoreSucceeded());
                        Assert.assertEquals(0, view.getO3BoundaryReplayRows());
                        if (selected != first) {
                            execute("INSERT INTO base VALUES (50,2,'skip','55'),(60,1,'skip','skip')");
                        } else {
                            execute("INSERT INTO base VALUES (25,2,'skip','25'),(70,2,'skip','skip')");
                        }
                        driveRefreshToQuiescence(job);
                        assertNoRefreshFaults("lv");
                        assertLiveViewScan("SELECT k,f,n FROM lv ORDER BY ts").expectSize().returns(selected != first
                                ? firstTwo + firstKey + "2\t\t55\n" + firstKey
                                : firstTwo + "2\t\t25\n" + firstKey + "2\t\t25\n" + firstKey + "2\t\t25\n");
                    }
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningFirstIgnoreNullsCheckpointsItsCaptureFlag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG,x DOUBLE,d DATE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'Infinity'::DOUBLE,NULL),(2,2,NULL,NULL),(3,1,-0.0,3000),"
                    + "(4,2,NULL,4000),(5,1,12.0,5000),(6,2,-2.0,NULL)");
            drainWalQueue();
            final String sql = "SELECT ts,first_value(x) IGNORE NULLS OVER w f,first_value(d) IGNORE NULLS OVER w d"
                    + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                assertSamePartitionStates(legacy, batch);
                final WindowFunction first = legacy.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                final ByteBuffer empty = longKeyStatePage(first, 1);
                Assert.assertEquals(Double.doubleToRawLongBits(Double.NaN), empty.getLong());
                Assert.assertEquals(0, empty.get());
                Assert.assertFalse(empty.hasRemaining());
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(3, 4), batch.fold(3, 4));
                assertSamePartitionStates(legacy, batch);
                final ByteBuffer captured = longKeyStatePage(first, 1);
                Assert.assertEquals(Double.doubleToRawLongBits(-0.0), captured.getLong());
                Assert.assertEquals(1, captured.get());
                Assert.assertFalse(captured.hasRemaining());
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(5, 6), batch.fold(5, 6));
                assertSamePartitionStates(legacy, batch);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelRunningFirstAllocatesNothingPerRow() throws Exception {
        assertKernelFoldsAllocateNothingPerRow(LIVE_VIEW_KERNEL_FIRST);
    }

    @Test
    public void testLiveViewKernelRunningFirstDecimalPagesRestoreAcrossEngines() throws Exception {
        assertRunningDecimalPagesRestoreAcrossEngines("first_value");
    }

    @Test
    public void testLiveViewKernelRunningDecimalAggregatePagesRestoreAcrossEngines() throws Exception {
        assertRunningDecimalPagesRestoreAcrossEngines("sum", "avg");
    }

    @Test
    public void testLiveViewKernelRescaledAverageWithNarrowerResultAfterRestart() throws Exception {
        final QueryEngine initial = configuration.getSqlQueryEngine();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DECIMAL(20,10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base VALUES (1,1,'-8.25'),(2,1,NULL),(3,1,'3.75')");
                final String windows = "SELECT ts,avg(v,2) OVER w a,avg(v,2) OVER r b,avg(v,2) OVER t c FROM base "
                        + "WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR DAILY '00:00'), "
                        + "r AS (PARTITION BY k ORDER BY ts ROWS 1 PRECEDING), "
                        + "t AS (PARTITION BY k ORDER BY ts RANGE 2 PRECEDING)";
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + windows);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a,b,c FROM lv ORDER BY ts").expectSize().returns(
                            "a\tb\tc\n-8.25\t-8.25\t-8.25\n-8.25\t-8.25\t-8.25\n-2.25\t3.75\t-2.25\n"
                    );
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (5,1,'15.75'),(9,1,'24.75')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT a,b,c FROM lv WHERE ts>3::TIMESTAMP ORDER BY ts").returns(
                            "a\tb\tc\n3.75\t9.75\t9.75\n9.00\t20.25\t24.75\n"
                    );
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(windows));
                try (KernelFolding batch = new KernelFolding(windows, QueryEngine.BATCH, null);
                     KernelFolding legacy = new KernelFolding(windows, QueryEngine.LEGACY, null);
                     KernelFolding restored = new KernelFolding(windows, QueryEngine.BATCH, null)) {
                    batch.fold(1, 3);
                    legacy.restoreFrom(batch);
                    assertSamePartitionStates(batch, legacy);
                    restored.restoreFrom(legacy);
                    Assert.assertEquals(batch.fold(5, 9), restored.fold(5, 9));
                    assertSamePartitionStates(batch, restored);
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningRescaledAverageRestoresWithWiderResult() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, a DECIMAL(6,2), b DECIMAL(20,10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'a',1,'-12.25','7.0000000015'), (2,'b',2,NULL,NULL), "
                    + "(3,'a',1,'1.00','7.0000000025'), (4,'b',2,0,'1.0000000005')");
            drainWalQueue();
            final String sql = kernelSql(new String[]{"avg(a, 8)", "avg(b, 9)"}, "PARTITION BY g");
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls(kernelSql(new String[]{"avg(b, 2)"}, "PARTITION BY g")));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding restored = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                restored.restoreFrom(batch);
                final String expected = legacy.fold(3, 4);
                Assert.assertEquals(expected, batch.fold(3, 4));
                Assert.assertEquals(expected, restored.fold(3, 4));
                assertSamePartitionStates(legacy, batch);
                assertSamePartitionStates(legacy, restored);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningDecimalAggregatesReportFirstOverflowInRowOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, a DECIMAL(76,0), b DECIMAL(76,0), d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String zeros = "0".repeat(75);
            execute("INSERT INTO base VALUES (1,'a','6" + zeros + "','7" + zeros + "',1), "
                    + "(2,'a','-1" + zeros + "','7" + zeros + "',3), (3,'a','6" + zeros + "',0,5)");
            drainWalQueue();
            for (String frame : new String[]{"", "ROWS 2 PRECEDING", "RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING"}) {
                final String sql = "SELECT ts, sum(d) OVER v s, avg(a) OVER w av, avg(d) OVER v m, sum(b) OVER w total "
                        + "FROM base WINDOW w AS (PARTITION BY g ORDER BY ts), v AS (PARTITION BY g ORDER BY ts " + frame + ")";
                for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                        final CairoException failure = Assert.assertThrows(CairoException.class, () -> folding.fold(1, 3));
                        TestUtils.assertContains(failure.getFlyweightMessage(), "sum aggregation failed: an overflow occurred");
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningDecimalAggregateCheckpointsMatchLegacy() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_DECIMAL_AGGREGATES, "DECIMAL(18,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelRunningDecimalAggregatesAllocateNothingPerRow() throws Exception {
        assertKernelFoldsAllocateNothingPerRow(new String[]{"sum(k::DECIMAL(12,2))", "avg(k::DECIMAL(12,2))"});
    }

    @Test
    public void testLiveViewKernelRunningDecimalAggregateRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_DECIMAL_AGGREGATES, "DECIMAL(18,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelRunningDecimalAggregateRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_DECIMAL_AGGREGATES, "DECIMAL(18,2)", "DECIMAL(76,2)");
    }

    private void assertRunningDecimalPagesRestoreAcrossEngines(String... functions) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, d8 DECIMAL(2,0), d16 DECIMAL(4,0), d32 DECIMAL(8,0), "
                    + "d64 DECIMAL(16,0), d128 DECIMAL(38,0), d256 DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String values = "9, -987, 7654321, -987654321098765, '12345678901234567890123456789012345678', "
                    + "'-9876543210987654321098765432109876543210987654321098765432109876543210987654'";
            execute("INSERT INTO base VALUES (1,'a',1," + values + "), (2,'b',2,NULL,NULL,NULL,NULL,NULL,NULL), "
                    + "(3,'a',1,0,0,0,0,0,0), (4,'b',2," + values + "), (5,'c',3," + values + ")");
            drainWalQueue();
            final List<String> calls = new ArrayList<>();
            for (String function : functions) {
                for (int bits = 8; bits <= 256; bits *= 2) {
                    calls.add(function + "(d" + bits + ")");
                }
            }
            final String sql = kernelSql(calls.toArray(new String[0]), "PARTITION BY g");
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding restored = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 2), batch.fold(1, 2));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                restored.restoreFrom(batch);
                final String expected = legacy.fold(3, 5);
                Assert.assertEquals(expected, batch.fold(3, 5));
                Assert.assertEquals(expected, restored.fold(3, 5));
                assertSamePartitionStates(legacy, batch);
                assertSamePartitionStates(legacy, restored);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningFirstCheckpointsMatchLegacy() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_FIRST);
    }

    @Test
    public void testLiveViewKernelRunningFirstRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_FIRST);
    }

    @Test
    public void testLiveViewKernelRunningFirstRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_FIRST);
    }

    @Test
    public void testLiveViewKernelRunningFirstWideCheckpointsMatchLegacy() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_FIRST_WIDE, "DECIMAL(38,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelRunningFirstWideRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_FIRST_WIDE, "DECIMAL(38,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelRunningFirstWideRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_FIRST_WIDE, "DECIMAL(38,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelDelayedLastKeepsPhysicalRotationAcrossRestores() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, d DATE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'a',10,-0.0,1), (2,'b',NULL,NULL,2), (3,'a',11,NULL,3), (4,'b',9,4.25,NULL), "
                    + "(5,'a',12,5.5,5), (6,'a',NULL,6.75,6), (7,'a',14,7.5,7), (8,'a',15,8.75,8)");
            drainWalQueue();
            for (String lo : new String[]{"7 PRECEDING", "UNBOUNDED PRECEDING"}) {
                final String sql = "SELECT ts,last_value(k) OVER w k,last_value(x) OVER w x,last_value(d) OVER w d,last_value(ts) OVER w t "
                        + "FROM base WINDOW w AS (PARTITION BY g ORDER BY ts ROWS BETWEEN " + lo + " AND 3 PRECEDING)";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding restored = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    long from = 1;
                    for (long to : new long[]{2, 4, 6, 8}) {
                        final String expected = legacy.fold(from, to);
                        Assert.assertEquals(expected, batch.fold(from, to));
                        Assert.assertEquals(expected, restored.fold(from, to));
                        assertSamePartitionStates(legacy, batch);
                        restored.restoreFrom(batch);
                        batch.restoreFrom(legacy);
                        from = to + 1;
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelDelayedLastDecimalSlotsRetainTheirInputWidths() throws Exception {
        assertValueDecimalSlots("ROWS", "last_value(d%s)");
    }

    @Test
    public void testLiveViewKernelBoundedFirstIgnoreCurrentDoublePreservesInfinity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES(1,1,'Infinity'),(2,1,'-Infinity'),(3,1,7),(4,1,NULL),(5,1,'Infinity'),(6,1,'-Infinity'),(7,1,8)");
            drainWalQueue();
            final String sql = "SELECT ts,first_value(x) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING) f,"
                    + "first_value(x) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) d FROM base";
            final double[] current = {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 7, 7, 7, Double.NEGATIVE_INFINITY, 8};
            final double[] delayed = {Double.NaN, Double.NaN, Double.NaN, 7, 7, Double.NaN, Double.NaN};
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                for (int i = 0; i < current.length; i++) {
                    for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                        try (RecordCursor base = openRange(folding.plan, folding.context, i + 1, i + 1);
                             RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(folding.plan.wrapWindowInput(base, folding.context), folding.context)) {
                            final RecordCursor result = folding.plan.wrapWindowOutput(window, folding.context);
                            Assert.assertTrue(result.hasNext());
                            Assert.assertEquals(Double.doubleToRawLongBits(current[i]), Double.doubleToRawLongBits(result.getRecord().getDouble(1)));
                            Assert.assertEquals(Double.doubleToRawLongBits(delayed[i]), Double.doubleToRawLongBits(result.getRecord().getDouble(2)));
                            Assert.assertFalse(result.hasNext());
                        }
                    }
                    assertSamePartitionStates(legacy, batch);
                    if ((i & 1) == 0) {
                        batch.restoreFrom(legacy);
                    } else {
                        legacy.restoreFrom(batch);
                    }
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            // The computed order key takes the ordinary materialized path over the same chronological rows.
            final String sorted = "SELECT ts,first_value(x) IGNORE NULLS OVER (PARTITION BY k ORDER BY ord ROWS 2 PRECEDING) f"
                    + " FROM (SELECT ts,k,x,ts::LONG+1 ord FROM base) ORDER BY ts";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = engine.select(sorted, sqlExecutionContext); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (double expected : current) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(Double.doubleToRawLongBits(expected), Double.doubleToRawLongBits(cursor.getRecord().getDouble(1)));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedFirstIgnoreNullsRestoresCachedSlot() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL),(2,1,12),(3,1,NULL),(4,1,14),(5,1,NULL),(6,1,NULL),(7,1,17),(8,1,NULL)");
            drainWalQueue();
            for (String end : new String[]{"CURRENT ROW", "1 PRECEDING"}) {
                final String sql = "SELECT ts,first_value(v) IGNORE NULLS OVER w f FROM base WINDOW w AS "
                        + "(PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND " + end + ")";
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    // The second word is the cached physical slot. It is absent when the current row supplied
                    // the result and when the row supplying it was just evicted.
                    final WindowFunction call = legacy.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                    for (int ts = 1; ts <= 8; ts++) {
                        Assert.assertEquals(legacy.fold(ts, ts), batch.fold(ts, ts));
                        if (ts == 2) {
                            assertStateWords(longKeyStatePage(call, 1), 2, -1, Numbers.LONG_NULL, 12, Numbers.LONG_NULL);
                        } else if (ts == 3) {
                            assertStateWords(longKeyStatePage(call, 1), 0, 1, Numbers.LONG_NULL, 12, Numbers.LONG_NULL);
                        } else if (ts == 5) {
                            assertStateWords(longKeyStatePage(call, 1), 2, -1, 14, Numbers.LONG_NULL, Numbers.LONG_NULL);
                        }
                        assertSamePartitionStates(legacy, batch);
                        if (ts % 2 == 0) {
                            legacy.restoreFrom(batch);
                        } else {
                            batch.restoreFrom(legacy);
                        }
                        assertSamePartitionStates(legacy, batch);
                    }
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstIgnoreRetainsOnlyContributors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE,d DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'Infinity',NULL),(2,1,'-Infinity',NULL),(3,1,4,'18446744073709551619'),"
                    + "(3,1,8,8),(4,2,NULL,NULL),(6,1,NULL,NULL),(8,1,'Infinity',NULL),(20,1,'-Infinity',NULL),(22,1,7,7)");
            drainWalQueue();
            final long nullBits = Double.doubleToRawLongBits(Double.NaN);
            for (String end : new String[]{"CURRENT ROW", "2 PRECEDING"}) {
                final boolean includesCurrent = end.equals("CURRENT ROW");
                final String sql = "SELECT ts,first_value(x) IGNORE NULLS OVER w f,first_value(d) IGNORE NULLS OVER w d FROM base WINDOW w AS "
                        + "(PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND " + end + ")";
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    for (int ts = 1; ts <= 2; ts++) {
                        for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                            try (RecordCursor base = openRange(folding.plan, folding.context, ts, ts);
                                 RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(folding.plan.wrapWindowInput(base, folding.context), folding.context)) {
                                final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
                                Assert.assertTrue(out.hasNext());
                                // A new key has no contributing value. An existing key can return the raw current value.
                                Assert.assertEquals(ts == 2 && includesCurrent ? Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY) : nullBits,
                                        Double.doubleToRawLongBits(out.getRecord().getDouble(1)));
                                Assert.assertFalse(out.hasNext());
                            }
                        }
                        assertSamePartitionStates(legacy, batch);
                        batch.restoreFrom(legacy);
                    }
                    Assert.assertEquals(legacy.fold(3, 6), batch.fold(3, 6));
                    for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                        final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                        assertStateWords(longKeyStatePage(calls.getQuick(0), 1), 2, 3, Double.doubleToRawLongBits(4), 3, Double.doubleToRawLongBits(8));
                        assertRangeRingHeader(calls.getQuick(0), 1, nullBits, 2, 2);
                        assertRangeRingHeader(calls.getQuick(1), 1, 0, 2, 2);
                    }
                    assertSamePartitionStates(legacy, batch);
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(7, 20), batch.fold(7, 20));
                    assertSamePartitionStates(legacy, batch);
                    assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), 0);
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(21, 22), batch.fold(21, 22));
                    assertSamePartitionStates(legacy, batch);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstIgnoreOrdinaryPartitionsAndReopen() throws Exception {
        final double[] entire = {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 4, 4, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -0.0};
        final double[] keyed = {Double.NaN, Double.NEGATIVE_INFINITY, 4, 4, Double.POSITIVE_INFINITY, Double.NaN, -0.0};
        assertIgnoreOrdinaryPartitionsAndReopen("first_value", "RANGE", entire, keyed);
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreOrdinaryPartitionsAndReopen() throws Exception {
        final double[] expected = {Double.NaN, Double.NaN, 4, 4, Double.NaN, Double.NaN, -0.0};
        assertIgnoreOrdinaryPartitionsAndReopen("last_value", "RANGE", expected, expected);
    }

    private void assertIgnoreOrdinaryPartitionsAndReopen(String name, String framing, double[] entire, double[] keyed) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'Infinity'),(2,1,'-Infinity'),(3,1,4),(6,1,NULL),(7,1,'Infinity'),(20,2,'-Infinity'),(21,2,'-0.0')");
            drainWalQueue();
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    for (String extra : new String[]{"", ",lead(x) OVER (ORDER BY ts) following_value"}) {
                        final String sql = "SELECT ts," + name + "(x) IGNORE NULLS OVER (ORDER BY ts " + framing + " 3 PRECEDING) entire,"
                                + name + "(x) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts " + framing + " 3 PRECEDING) keyed" + extra + " FROM base ORDER BY ts";
                        try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext)) {
                            for (int pass = 0; pass < 2; pass++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    for (int i = 0; i < entire.length; i++) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(Double.doubleToRawLongBits(entire[i]), Double.doubleToRawLongBits(cursor.getRecord().getDouble(1)));
                                        Assert.assertEquals(Double.doubleToRawLongBits(keyed[i]), Double.doubleToRawLongBits(cursor.getRecord().getDouble(2)));
                                    }
                                    Assert.assertFalse(cursor.hasNext());
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstIgnoreAllDecimalWidths() throws Exception {
        assertValueDecimalSlots("RANGE", "first_value(d%s) IGNORE NULLS");
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstIgnoreRestarts() throws Exception {
        final String sql = "SELECT ts,k,first_value(v) IGNORE NULLS OVER w f,nth_value(v,3) OVER w n FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
        assertBoundedRangeRestarts(sql, "f", "n", "f\tn\n9\t2\n9\t2\n", "f\tn\n6\tnull\n1\tnull\nnull\tnull\n", "f\tn\n1\t20\n");
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstIgnoreCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"first_value(x) IGNORE NULLS", "first_value(y) IGNORE NULLS", "first_value(k) IGNORE NULLS"},
                "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "DECIMAL(38,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstIgnoreSkipsNullRunStorage() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP,1,CASE WHEN x=1 THEN 41L ELSE NULL::LONG END FROM long_sequence(20000)");
            drainWalQueue();
            final String sql = "SELECT ts,first_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts RANGE 50000 PRECEDING) f FROM base";
            try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                batch.fold(1, 100);
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                batch.fold(101, 20000);
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), 1, 1, 41);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreTemporalAndReachability() throws Exception {
        assertMemoryLeak(() -> {
            createTimeRangeExtrema();
            execute("INSERT INTO base VALUES (6,1,-6,-3000,-998),(8,1,NULL,NULL,NULL)");
            drainWalQueue();
            final String sql = "SELECT ts,last_value(d) IGNORE NULLS OVER w d,last_value(u) IGNORE NULLS OVER w u,"
                    + "last_value(n) IGNORE NULLS OVER w n FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING";
            final String anchored = "CREATE LIVE VIEW bad FLUSH EVERY 100ms START FROM BEGINNING AS " + sql + " ANCHOR EXPRESSION timestamp_floor('1s',ts))";
            assertExceptionNoLeakCheck(anchored, -1, "ANCHOR is incompatible with bounded frames");
            try (KernelFolding legacy = new KernelFolding(sql + ")", QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql + ")", QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    final long[][] values = {{-9, -4, -4}, {-2001, -1000, -1000}, {-1001, -999, -997}};
                    for (int i = 0; i < calls.size(); i++) {
                        final long[] v = values[i];
                        assertStateWords(longKeyStatePage(calls.getQuick(i), 1), v[0], 0, v[0], Numbers.LONG_NULL, v[1], v[2]);
                    }
                }
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(6, 6), batch.fold(6, 6));
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(7, 8), batch.fold(7, 8));
                assertSamePartitionStates(legacy, batch);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql + ")"));
        });
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreMemoryIsBoundedByFrame() throws Exception {
        assertFrameMemoryIsBounded("last_value(k::DOUBLE) IGNORE NULLS OVER w f,last_value(k::DECIMAL(76,0)) IGNORE NULLS OVER w d",
                "ROWS BETWEEN 29 PRECEDING AND 3 PRECEDING");
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreFailuresReleaseEverything() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,last_value(x) IGNORE NULLS OVER w d,last_value(k::DECIMAL(76,0)) IGNORE NULLS OVER w e FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING)");
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreOrdinaryPartitionsAndReopen() throws Exception {
        final double[] entire = {Double.NaN, Double.NaN, 4, 4, 4, 4, -0.0};
        final double[] keyed = {Double.NaN, Double.NaN, 4, 4, 4, Double.NaN, -0.0};
        assertIgnoreOrdinaryPartitionsAndReopen("last_value", "ROWS", entire, keyed);
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreRawSlots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long nan = Double.doubleToRawLongBits(Double.NaN);
            final long negZero = Double.doubleToRawLongBits(-0.0);
            final long payload = 0x7ff8000000000005L;
            final long infinity = Double.doubleToRawLongBits(Double.POSITIVE_INFINITY);
            bindVariableService.setDouble(0, Double.longBitsToDouble(payload));
            bindVariableService.setDouble(1, Double.POSITIVE_INFINITY);
            execute("INSERT INTO base VALUES (1,1,-0.0),(1,2,$2),(2,1,0.0),(3,1,$1),(4,1,0.0),(5,1,$2),(6,1,NULL),(7,1,NULL),(8,1,NULL)");
            drainWalQueue();
            final String sql = "SELECT ts,last_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts ROWS 3 PRECEDING) d FROM base";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                final KernelFolding[] engines = {legacy, batch};
                for (KernelFolding folding : engines) {
                    assertLastOutputBits(folding, 1, 1, -0.0, Double.NaN);
                    final WindowFunction call = folding.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                    Assert.assertFalse(call.supportsCheckpointRingState());
                    assertStateWords(longKeyStatePage(call, 1), negZero, 1, negZero, nan, nan);
                    assertStateWords(longKeyStatePage(call, 2), nan, 1, infinity, nan, nan);
                }
                batch.restoreFrom(legacy);
                for (KernelFolding folding : engines) {
                    assertLastOutputBits(folding, 2, 3, 0.0, 0.0);
                    assertDoubleStatePage(folding, 1, 0, 0, negZero, 0, payload);
                    assertLastOutputBits(folding, 4, 4, 0.0);
                    // Evicting -0.0 invalidates the cached +0.0, even when another row supplied it.
                    assertDoubleStatePage(folding, 1, nan, 1, 0, 0, payload);
                }
                legacy.restoreFrom(batch);
                for (KernelFolding folding : engines) {
                    assertLastOutputBits(folding, 5, 5, 0.0);
                    assertDoubleStatePage(folding, 1, nan, 2, 0, infinity, payload);
                    assertLastOutputBits(folding, 6, 8, 0.0, 0.0, Double.NaN);
                    assertDoubleStatePage(folding, 1, nan, 2, nan, nan, nan);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreDecimalHeaders() throws Exception {
        assertMemoryLeak(() -> {
            final int[] precision = {2, 4, 9, 18, 38, 76};
            final String[] inputs = {"-90", "-300", "-9000", "-100000000000", "-" + ROWS_DECIMAL128, "-" + ROWS_DECIMAL256};
            final StringBuilder schema = new StringBuilder(), projections = new StringBuilder();
            final StringBuilder initial = new StringBuilder(), empty = new StringBuilder(), replacement = new StringBuilder();
            for (int i = 0; i < precision.length; i++) {
                schema.append(",d").append(i).append(" DECIMAL(").append(precision[i]).append(",0)");
                projections.append(",last_value(d").append(i).append(") IGNORE NULLS OVER w x").append(i);
                initial.append(",'").append(inputs[i]).append("'");
                empty.append(",NULL");
                replacement.append(",'").append(new BigInteger(inputs[i]).add(BigInteger.ONE)).append("'");
            }
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG" + schema + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1" + initial + "),(2,1" + empty + "),(3,1" + replacement + ")");
            drainWalQueue();
            final String sql = "SELECT ts" + projections + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING)";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                for (int row = 1; row <= 3; row++) {
                    Assert.assertEquals(legacy.fold(row, row), batch.fold(row, row));
                    for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                        final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                        for (int i = 0; i < inputs.length; i++) {
                            final int width = 1 << i;
                            final BigInteger v = new BigInteger(inputs[i]).add(row == 3 ? BigInteger.ONE : BigInteger.ZERO);
                            final ByteBuffer page = longKeyStatePage(calls.getQuick(i), 1);
                            assertSignedWords(page, v, Math.max(1, width / Long.BYTES));
                            Assert.assertEquals(row % 2, page.getLong());
                            if (width < Long.BYTES) {
                                Assert.assertEquals(v.intValueExact(), readNarrowDecimal(page, width));
                                Assert.assertEquals(-(1 << (8 * width - 1)), readNarrowDecimal(page, width));
                            } else {
                                assertSignedWords(page, v, width / Long.BYTES);
                                assertSignedWords(page, BigInteger.ONE.shiftLeft(8 * width - 1).negate(), width / Long.BYTES);
                            }
                            Assert.assertFalse(page.hasRemaining());
                        }
                    }
                    if (row == 1) {
                        batch.restoreFrom(legacy);
                    } else if (row == 2) {
                        legacy.restoreFrom(batch);
                    }
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreDecimalWidths() throws Exception {
        assertValueDecimalSlots("ROWS", "last_value(d%s) IGNORE NULLS");
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreRestarts() throws Exception {
        final String sql = "SELECT ts,k,last_value(v) IGNORE NULLS OVER w v,last_value(k) IGNORE NULLS OVER w p FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING)";
        assertBoundedRangeRestarts(sql, "v", "p", "v\tp\n6\t1\n6\t1\n", "v\tp\n6\t1\n1\t1\n1\t1\n", "v\tp\n20\t1\n");
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreCheckpointSegments() throws Exception {
        final String[] calls = {"last_value(x) IGNORE NULLS", "last_value(y) IGNORE NULLS", "last_value(ts) IGNORE NULLS"};
        assertKernelCheckpointsMatchLegacy(calls, "ROWS BETWEEN 9 PRECEDING AND 2 PRECEDING", "DECIMAL(38,2)", "DECIMAL(76,2)");
        assertKernelCheckpointsMatchLegacy(calls, "ROWS 9 PRECEDING", "DOUBLE", "DECIMAL(4,0)");
    }

    @Test
    public void testLiveViewKernelRowsLastIgnoreSurvivingPartitions() throws Exception {
        assertSurvivingKernelState("SELECT ts,last_value(x) IGNORE NULLS OVER w d,last_value(k::DECIMAL(76,0)) IGNORE NULLS OVER w e FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING)", 1);
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreRawValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final long nan = Double.doubleToRawLongBits(Double.NaN);
            final long negZero = Double.doubleToRawLongBits(-0.0);
            bindVariableService.setDouble(0, Double.POSITIVE_INFINITY);
            bindVariableService.setDouble(1, Double.NEGATIVE_INFINITY);
            bindVariableService.setDouble(2, Double.longBitsToDouble(0x7ff8000000000005L));
            execute("INSERT INTO base VALUES (1,1,$1),(1,2,$2),(2,1,$3),(3,1,-0.0),(4,1,$1),(5,1,7),(5,1,NULL),(5,1,8),(10,1,NULL),(11,1,NULL)");
            drainWalQueue();
            final String[] frames = {"RANGE BETWEEN 5 PRECEDING AND CURRENT ROW", "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING", ANCHORED_EXCLUDED_RANGE};
            for (int i = 0; i < frames.length; i++) {
                final String sql = "SELECT ts,last_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts " + frames[i] + ") d FROM base";
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    final KernelFolding[] engines = {legacy, batch};
                    for (KernelFolding folding : engines) {
                        assertLastOutputBits(folding, 1, 1, Double.NaN, Double.NaN);
                        final WindowFunction call = folding.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                        for (long key : new long[]{1, 2}) {
                            assertStateWords(longKeyStatePage(call, key), 0);
                            assertRangeRingHeader(call, key, nan, 0, 0);
                        }
                    }
                    batch.restoreFrom(legacy);
                    for (KernelFolding folding : engines) {
                        assertLastOutputBits(folding, 2, 2, Double.NaN);
                        assertLastOutputBits(folding, 3, 3, i == 0 ? -0.0 : Double.NaN);
                        final WindowFunction call = folding.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                        assertStateWords(longKeyStatePage(call, 1), 1, 3, negZero);
                        assertLastOutputBits(folding, 4, 4, i == 1 ? Double.NaN : -0.0);
                    }
                    legacy.restoreFrom(batch);
                    for (KernelFolding folding : engines) {
                        final WindowFunction call = folding.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                        if (i == 0) {
                            assertLastOutputBits(folding, 5, 5, 7, 7, 8);
                            assertStateWords(longKeyStatePage(call, 1), 1, 5, Double.doubleToRawLongBits(8));
                        } else {
                            assertLastOutputBits(folding, 5, 5, -0.0, -0.0, -0.0);
                            assertStateWords(longKeyStatePage(call, 1), 3, 3, negZero, 5, Double.doubleToRawLongBits(7), 5, Double.doubleToRawLongBits(8));
                        }
                    }
                    batch.restoreFrom(legacy);
                    for (KernelFolding folding : engines) {
                        assertLastOutputBits(folding, 10, 11, 8, i == 2 ? 8 : Double.NaN);
                        final WindowFunction call = folding.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                        if (i == 2) {
                            assertStateWords(longKeyStatePage(call, 1), 1, 5, Double.doubleToRawLongBits(8));
                        } else {
                            assertStateWords(longKeyStatePage(call, 1), 0);
                        }
                    }
                    assertSamePartitionStates(legacy, batch);
                }
                Assert.assertEquals(frames[i], 0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    private static void assertLastOutputBits(KernelFolding folding, long lo, long hi, double... expected) throws SqlException {
        try (RecordCursor rows = openRange(folding.plan, folding.context, lo, hi);
             RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(folding.plan.wrapWindowInput(rows, folding.context), folding.context)) {
            final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
            for (double value : expected) {
                Assert.assertTrue(out.hasNext());
                Assert.assertEquals(Double.doubleToRawLongBits(value), Double.doubleToRawLongBits(out.getRecord().getDouble(1)));
            }
            Assert.assertFalse(out.hasNext());
        }
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreReadsOnNewAnchor() throws Exception {
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            final AtomicBoolean readBadValue = new AtomicBoolean();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    return readBadValue.compareAndSet(true, false);
                }
            });
            try {
                int index = 0;
                for (QueryEngine selected : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    selectEngine(selected);
                    setCurrentMicros(0);
                    final String base = "base" + index;
                    final String lv = "lv" + index++;
                    execute("CREATE TABLE " + base + "(ts TIMESTAMP,k LONG,txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("CREATE LIVE VIEW " + lv + " FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts,k,last_value("
                            + "CASE WHEN test_latched_counter() THEN txt::DECIMAL(4,0) ELSE 9::DECIMAL(4,0) END) IGNORE NULLS OVER w d "
                            + "FROM " + base + " WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")");
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance(lv);
                        execute("INSERT INTO " + base + " VALUES (1,1,'11'),(2,1,'22')");
                        driveRefreshToQuiescence(job);
                        assertNoRefreshFaults(lv);
                        execute("INSERT INTO " + base + " VALUES (1000001,1,'anchor-bad')");
                        drainWalQueue();
                        setCurrentMicros(currentMicros + 200_000);
                        // The excluded row still supplies a pending argument. The retry reads a valid value.
                        readBadValue.set(true);
                        job.processNotificationsForTest();
                        Assert.assertFalse(readBadValue.get());
                        Assert.assertEquals(1, view.getRefreshFaultCount());
                        Assert.assertEquals(0, view.getO3ReplayScanRows());
                        Assert.assertEquals(2, view.getLvRowsTotal());
                        execute("INSERT INTO " + base + " VALUES (1000002,1,'99')");
                        driveRefreshToQuiescence(job);
                        assertLiveViewScan("SELECT d FROM " + lv + " ORDER BY ts").expectSize().returns("d\n\n9\n\n9\n");
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreDecimalWidths() throws Exception {
        assertValueDecimalSlots("RANGE", "last_value(d%s) IGNORE NULLS");
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreRestarts() throws Exception {
        final String sql = "SELECT ts,k,last_value(v) IGNORE NULLS OVER w v,last_value(k) IGNORE NULLS OVER w p FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 3 PRECEDING)";
        assertBoundedRangeRestarts(sql, "v", "p", "v\tp\n2\t1\n6\t1\n", "v\tp\n6\t1\n1\t1\nnull\tnull\n", "v\tp\n20\t1\n");
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreCheckpointSegments() throws Exception {
        final String[] calls = {"last_value(x) IGNORE NULLS", "last_value(y) IGNORE NULLS", "last_value(ts) IGNORE NULLS"};
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "DECIMAL(38,2)", "DECIMAL(76,2)");
        assertKernelCheckpointsMatchLegacy(calls, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW "
                + "ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DECIMAL(4,0)", true);
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreDoesNotBufferNullRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP,1,CASE WHEN x=1 THEN -0.0 ELSE NULL END FROM long_sequence(20000)");
            drainWalQueue();
            final String sql = "SELECT ts,last_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 50000 PRECEDING AND 30000 PRECEDING) d FROM base";
            try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                batch.fold(1, 100);
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                batch.fold(101, 20000);
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                final WindowFunction call = batch.plan.getWindowFactory().getWindowFunctions().getQuick(0);
                assertStateWords(longKeyStatePage(call, 1), 1, 1, Double.doubleToRawLongBits(-0.0));
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewAnchoredFirstIgnoreCompactCapture() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG,d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL,NULL),(2,1,41,4.25),(2,1,55,5.5),(3,1,92,9.5),(4,1,17,8.25)");
            drainWalQueue();
            final String sql = "SELECT ts,k,first_value(v) IGNORE NULLS OVER w l,first_value(d) IGNORE NULLS OVER w d "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
            for (QueryEngine writer : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                final QueryEngine reader = writer == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
                try (KernelFolding from = new KernelFolding(sql, writer, null); KernelFolding to = new KernelFolding(sql, reader, null)) {
                    Assert.assertTrue(from.fold(1, 3).endsWith("\t41\t4.25\n"));
                    final ObjList<WindowFunction> functions = from.plan.getWindowFactory().getWindowFunctions();
                    assertStateWords(longKeyStatePage(functions.getQuick(0), 1), 1, 2, 41);
                    assertStateWords(longKeyStatePage(functions.getQuick(1), 1), 1, 2, Double.doubleToRawLongBits(4.25));
                    to.restoreFrom(from);
                    final String uninterrupted = from.fold(4, 4);
                    Assert.assertTrue(uninterrupted.endsWith("\t41\t4.25\n"));
                    Assert.assertEquals(uninterrupted, to.fold(4, 4));
                }
            }
        });
    }

    @Test
    public void testLiveViewAnchoredFirstIgnoreRestoresFromBatch() throws Exception {
        assertAnchoredFirstIgnoreRestarts(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewAnchoredFirstIgnoreRestoresFromLegacy() throws Exception {
        assertAnchoredFirstIgnoreRestarts(QueryEngine.LEGACY);
    }

    private void assertAnchoredFirstIgnoreRestarts(QueryEngine writer) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine previous = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(writer);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG,d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final StringBuilder sql = new StringBuilder("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                        + "SELECT ts,k,first_value(v) IGNORE NULLS OVER w l,first_value(d) IGNORE NULLS OVER w d,"
                        + "first_value(v::DATE) IGNORE NULLS OVER w dt,first_value(v::TIMESTAMP) IGNORE NULLS OVER w tm");
                for (int precision : new int[]{2, 4, 9, 18, 38, 74}) {
                    sql.append(",first_value(v::DECIMAL(").append(precision).append(",0)) IGNORE NULLS OVER w c").append(precision);
                }
                execute(sql.append(" FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ").append(ANCHORED_EXCLUDED_RANGE).append(')'));
                final String select = "SELECT l,d,dt::LONG dt,tm::LONG tm,c2,c4,c9,c18,c38,c74 FROM lv WHERE k=1 AND ts=";
                final String header = "l\td\tdt\ttm\tc2\tc4\tc9\tc18\tc38\tc74\n";
                final String captured = header + "41\t4.25\t41\t41\t41\t41\t41\t41\t41\t41\n";
                execute("INSERT INTO base VALUES (1,1,NULL,NULL),(2,1,41,4.25),(2,1,55,5.5),(3,1,92,9.5),(3,2,93,9.75)");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                    assertLiveViewScan(select + "3::TIMESTAMP").returns(captured);
                }
                selectEngine(writer == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4,1,94,9.25)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(select + "4::TIMESTAMP").returns(captured);
                    execute("INSERT INTO base VALUES (1000000,1,71,7.25),(1000001,1,72,8.25)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(select + "1000001::TIMESTAMP").returns(header + "71\t7.25\t71\t71\t71\t71\t71\t71\t71\t71\n");
                    execute("INSERT INTO base VALUES (1,1,31,3.5)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(select + "4::TIMESTAMP").returns(header + "31\t3.5\t31\t31\t31\t31\t31\t31\t31\t31\n");
                }
            } finally {
                selectEngine(previous);
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchoredRangeOrdinalsLockOnFirstEligibleTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL),(1,1,9),(1,1,11),(2,1,22),(3,1,33),(3,2,32),(4,1,44),(5,1,55)");
            drainWalQueue();
            final String sql = "SELECT ts,first_value(v) OVER w f,nth_value(v,2) OVER w n,nth_value(v,4) OVER w fourth "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 1), batch.fold(1, 1));
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(2, 2), batch.fold(2, 2));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    // FIRST stops at one eligible row. NTH counts all three peers even when its ordinal is two.
                    for (int i = 0; i < calls.size(); i++) {
                        final long frameSize = i == 0 ? 1 : 3;
                        assertStateWords(longKeyStatePage(calls.getQuick(i), 1), frameSize, 4, 1, Numbers.LONG_NULL, 1, 9, 1, 11, 2, 22);
                        assertRangeRingHeader(calls.getQuick(i), 1, 0, frameSize, 4);
                    }
                }
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(3, 5), batch.fold(3, 5));
                assertSamePartitionStates(legacy, batch);
                final ObjList<WindowFunction> calls = batch.plan.getWindowFactory().getWindowFunctions();
                assertStateWords(longKeyStatePage(calls.getQuick(0), 1), 1, 4, 1, Numbers.LONG_NULL, 1, 9, 1, 11, 2, 22);
                assertStateWords(longKeyStatePage(calls.getQuick(1), 1), 3, 4, 1, Numbers.LONG_NULL, 1, 9, 1, 11, 2, 22);
                assertStateWords(longKeyStatePage(calls.getQuick(2), 1), 4, 5, 1, Numbers.LONG_NULL, 1, 9, 1, 11, 2, 22, 3, 33);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelAnchoredRangeOrdinalsCheckpointSegments() throws Exception {
        final List<String> calls = new ArrayList<>();
        for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
            calls.add("first_value(x::DECIMAL(" + precision + ",0))");
            calls.add("nth_value(y::DECIMAL(" + precision + ",0),3)");
        }
        calls.add("first_value(ts)");
        calls.add("nth_value(x::DOUBLE,3)");
        assertKernelCheckpointsMatchLegacy(calls.toArray(String[]::new),
                "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d', ts)",
                "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelAnchoredRangeOrdinalsSurvivorMemory() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 2048);
        assertSurvivingKernelState("SELECT ts,k,first_value(x) OVER w v,nth_value(ts,3) OVER w t "
                + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")", 29, true);
    }

    @Test
    public void testLiveViewKernelAnchoredRangeLastRestarts() throws Exception {
        assertAnchoredValueRestarts("last_value(v) OVER w v,last_value(w) OVER w d",
                "31\t-" + ROWS_DECIMAL256 + "\n41\t41\nnull\t\n", "null\t\nnull\t\nnull\t\n82\t82\nnull\t\n90\t90\n",
                999998, "123\t" + ROWS_DECIMAL256 + "\n");
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreAnchoredRestarts() throws Exception {
        assertAnchoredValueRestarts("last_value(v) IGNORE NULLS OVER w v,last_value(w) IGNORE NULLS OVER w d",
                "31\t-" + ROWS_DECIMAL256 + "\n41\t41\n41\t41\n", "null\t\nnull\t\n80\t80\n82\t82\nnull\t\n90\t90\n",
                999998, "123\t" + ROWS_DECIMAL256 + "\n");
    }

    @Test
    public void testLiveViewKernelAnchoredRangeOrdinalsRestarts() throws Exception {
        assertAnchoredValueRestarts("first_value(v) OVER w v,nth_value(w,2) OVER w d",
                "11\t20\n11\t20\n11\t20\n", "null\t\nnull\t\n80\t\n80\t\nnull\t\n90\t\n",
                0, "123\t11\n");
    }

    private void assertAnchoredValueRestarts(String projections, String firstRows, String nextAnchors, long repairTimestamp, String repaired) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_PARTITION_COMPACT_THRESHOLD, 2);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG,w DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String definition = "SELECT ts,k," + projections + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts "
                        + ANCHORED_EXCLUDED_RANGE + ")";
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                final String scan = "SELECT v,d FROM lv WHERE k=1 AND ";
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,11,11),(2,1,20,20),(2,1,NULL,NULL),(3,1,31,'-" + ROWS_DECIMAL256 + "'),"
                            + "(3,2,32,32),(3,3,33,33),(3,4,34,34)");
                    driveRefreshToQuiescence(job);
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertEquals(3, instance.getHeadCheckpointMaxTs());
                    Assert.assertEquals(4, instance.getAnchorWindow().getAnchorMapSize());
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4,1,41,41),(5,1,NULL,NULL),(999999,1,91,91)");
                    driveRefreshToQuiescence(job);
                    assertLiveViewScan(scan + "ts IN (4::TIMESTAMP,5::TIMESTAMP,999999::TIMESTAMP) ORDER BY ts")
                            .returns("v\td\n" + firstRows);
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (1000000,1,80,80),(1000000,1,NULL,NULL),(1000001,1,82,82),(1000002,1,83,83),"
                            + "(2000000,1,90,90),(2000001,1,91,91)");
                    driveRefreshToQuiescence(job);
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertTrue(instance.getAnchorWindow().getCompactionCount() > 0);
                    Assert.assertEquals(1, instance.getAnchorWindow().getAnchorMapSize());
                    assertLiveViewScan(scan + "ts >= 1000000::TIMESTAMP ORDER BY ts")
                            .returns("v\td\n" + nextAnchors);
                    execute("INSERT INTO base VALUES (" + repairTimestamp + ",1,123,'" + ROWS_DECIMAL256 + "')");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan(scan + "ts=999999::TIMESTAMP").returns("v\td\n" + repaired);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(definition));
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchoredRangeLastCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"last_value(x)", "last_value(y)", "last_value(ts)", "last_value(k)"},
                "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW ANCHOR EXPRESSION timestamp_floor('1d', ts)",
                "DECIMAL(38,2)", "DECIMAL(76,2)", true);
    }

    @Test
    public void testLiveViewKernelAnchoredRangeLastSurvivorMemory() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_GROUPBY_ALLOCATOR_DEFAULT_CHUNK_SIZE, 2048);
        assertSurvivingKernelState("SELECT ts,k,last_value(x) OVER w v,last_value(ts) OVER w t "
                + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + ANCHORED_EXCLUDED_RANGE + ")", 29, true);
    }

    @Test
    public void testLiveViewKernelRangeLastTemporalTypes() throws Exception {
        assertRangeLastTemporalTypes(false);
    }

    @Test
    public void testLiveViewKernelRangeLastIgnoreTemporalTypes() throws Exception {
        assertRangeLastTemporalTypes(true);
    }

    private void assertRangeLastTemporalTypes(boolean ignoreNulls) throws Exception {
        assertMemoryLeak(() -> {
            createTimeRangeExtrema();
            execute("INSERT INTO base VALUES (6,1,-6,-3000,-998),(8,1,NULL,NULL,NULL)");
            drainWalQueue();
            for (String frame : new String[]{"RANGE BETWEEN 4 PRECEDING AND 2 PRECEDING", ANCHORED_EXCLUDED_RANGE}) {
                final String modifier = ignoreNulls ? " IGNORE NULLS" : "";
                final String sql = "SELECT ts,last_value(d)" + modifier + " OVER w d,last_value(u)" + modifier + " OVER w u,last_value(n)" + modifier + " OVER w n FROM base "
                        + "WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                    assertSamePartitionStates(legacy, batch);
                    final ObjList<WindowFunction> calls = batch.plan.getWindowFactory().getWindowFunctions();
                    final long[][] values = {{-9, -4, -4}, {-2001, -1000, -1000}, {-1001, -999, -997}};
                    for (int i = 0; i < calls.size(); i++) {
                        if (frame.equals(ANCHORED_EXCLUDED_RANGE)) {
                            assertStateWords(longKeyStatePage(calls.getQuick(i), 1), 2, 3, values[i][1], 4, values[i][2]);
                        } else {
                            assertStateWords(longKeyStatePage(calls.getQuick(i), 1), 3, ignoreNulls ? 1 : 2, ignoreNulls ? values[i][0] : Numbers.LONG_NULL, 3, values[i][1], 4, values[i][2]);
                        }
                    }
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(6, 6), batch.fold(6, 6));
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(7, 8), batch.fold(7, 8));
                    assertSamePartitionStates(legacy, batch);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    @Test
    public void testLiveViewKernelAnchoredRangeLastRetainsNewestEligible() throws Exception {
        assertRangeLastRetainsNewestEligible(ANCHORED_EXCLUDED_RANGE, 2, 7, 71, 20, Numbers.LONG_NULL);
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastRetainsNewestEligible() throws Exception {
        assertRangeLastRetainsNewestEligible("RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING", 1, 20, Numbers.LONG_NULL);
    }

    private void assertRangeLastRetainsNewestEligible(String frame, long... gapState) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG,f DOUBLE,d DECIMAL(4,0),w DECIMAL(38,0),z DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            bindVariableService.setDouble(0, Double.NEGATIVE_INFINITY);
            execute("INSERT INTO base VALUES (1,1,11,1,11,11,11),(2,2,22,2,22,22,22),(3,1,31,3,31,31,31),"
                    + "(3,1,NULL,NULL,NULL,NULL,NULL),(5,1,51,-0.0,-250,'" + ROWS_DECIMAL128 + "','-" + ROWS_DECIMAL256 + "'),"
                    + "(6,1,61,$1,61,61,61),(7,1,71,7,71,71,71),(20,1,NULL,NULL,NULL,NULL,NULL),(22,1,92,9,92,92,92)");
            drainWalQueue();
            final String sql = "SELECT ts,last_value(v) OVER w v,last_value(f) OVER w f,last_value(d) OVER w d,"
                    + "last_value(w) OVER w h,last_value(z) OVER w z FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    assertStateWords(longKeyStatePage(calls.getQuick(0), 1), 2, 3, Numbers.LONG_NULL, 5, 51);
                    assertStateWords(longKeyStatePage(calls.getQuick(1), 1), 2, 3, Double.doubleToRawLongBits(Double.NaN), 5, Double.doubleToRawLongBits(-0.0));
                    final ByteBuffer narrow = longKeyStatePage(calls.getQuick(2), 1);
                    Assert.assertEquals(2, narrow.getLong());
                    Assert.assertEquals(3, narrow.getLong());
                    Assert.assertEquals(Short.MIN_VALUE, narrow.getShort());
                    Assert.assertEquals(5, narrow.getLong());
                    Assert.assertEquals(-250, narrow.getShort());
                    Assert.assertFalse(narrow.hasRemaining());
                    for (int i = 3; i <= 4; i++) {
                        final int words = i == 3 ? 2 : 4;
                        final ByteBuffer wide = longKeyStatePage(calls.getQuick(i), 1);
                        Assert.assertEquals(2, wide.getLong());
                        Assert.assertEquals(3, wide.getLong());
                        Assert.assertEquals(Long.MIN_VALUE, wide.getLong());
                        for (int limb = 1; limb < words; limb++) {
                            Assert.assertEquals(0, wide.getLong());
                        }
                        Assert.assertEquals(5, wide.getLong());
                        assertSignedWords(wide, new BigInteger(i == 3 ? ROWS_DECIMAL128 : "-" + ROWS_DECIMAL256), words);
                        Assert.assertFalse(wide.hasRemaining());
                    }
                    for (int i = 0; i < calls.size(); i++) {
                        assertRangeRingHeader(calls.getQuick(i), 1, i == 1 ? Double.doubleToRawLongBits(Double.NaN) : 0, 2, 2);
                    }
                }
                assertSamePartitionStates(legacy, batch);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(6, 7), batch.fold(6, 7));
                final WindowFunction doubles = batch.plan.getWindowFactory().getWindowFunctions().getQuick(1);
                final long infinity = Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY);
                if (frame.equals(ANCHORED_EXCLUDED_RANGE)) {
                    assertStateWords(longKeyStatePage(doubles, 1), 2, 6, infinity, 7, Double.doubleToRawLongBits(7));
                } else {
                    assertStateWords(longKeyStatePage(doubles, 1), 3, 5, Double.doubleToRawLongBits(-0.0), 6, infinity, 7, Double.doubleToRawLongBits(7));
                }
                assertSamePartitionStates(legacy, batch);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(8, 20), batch.fold(8, 20));
                assertSamePartitionStates(legacy, batch);
                assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), gapState);
                batch.restoreFrom(legacy);
                Assert.assertEquals(legacy.fold(21, 22), batch.fold(21, 22));
                assertSamePartitionStates(legacy, batch);
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastAllDecimalWidths() throws Exception {
        assertValueDecimalSlots("RANGE", "last_value(d%s)");
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastReleasesSupersededRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP,1,x FROM long_sequence(20000)");
            drainWalQueue();
            final String sql = "SELECT ts,last_value(v) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 50000 PRECEDING AND 1 PRECEDING) v FROM base";
            try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                batch.fold(1, 100);
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                batch.fold(101, 20000);
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
                assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(0), 1), 2, 19999, 19999, 20000, 20000);
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastRestarts() throws Exception {
        final String sql = "SELECT ts,k,last_value(v) OVER w v,last_value(k) OVER w p FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 3 PRECEDING)";
        assertBoundedRangeRestarts(sql, "v", "p", "v\tp\n2\t1\n6\t1\n", "v\tp\nnull\t1\n1\t1\nnull\tnull\n", "v\tp\n20\t1\n");
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastCheckpointSegments() throws Exception {
        final String frame = "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING";
        assertKernelCheckpointsMatchLegacy(new String[]{"last_value(x)", "last_value(k)", "last_value(ts)", "last_value(ts::DATE)", "last_value(ts::TIMESTAMP_NS)"}, frame);
        assertKernelCheckpointsMatchLegacy(new String[]{"last_value(x)", "last_value(y)"}, frame, "DECIMAL(38,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastCompaction() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,last_value(x) OVER w v,last_value(ts) OVER w t FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 1000000000 PRECEDING AND 700000000 PRECEDING)", 3, true);
    }

    @Test
    public void testLiveViewKernelBoundedRangeLastReadsEveryRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,txt VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,'10'),(2,1,'bad'),(5,1,'30')");
            drainWalQueue();
            final String sql = "SELECT ts,last_value(CASE WHEN test_latched_counter() THEN txt::LONG ELSE 0L END) "
                    + "OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 3 PRECEDING) v FROM base";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (count == 2) {
                            throw new IllegalStateException("second input");
                        }
                        return true;
                    }
                });
                try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                    folding.fold(1, 1);
                    Assert.assertEquals(1, TestLatchedCounterFunctionFactory.getCount());
                    final IllegalStateException failure = Assert.assertThrows(IllegalStateException.class, () -> folding.fold(2, 2));
                    Assert.assertEquals("second input", failure.getMessage());
                    Assert.assertEquals(2, TestLatchedCounterFunctionFactory.getCount());
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    private void assertRangeRingHeader(WindowFunction call, long partitionKey, long scalar, long frameSize, long rowCount) {
        final MapKey key = call.getPartitionMap().withKey();
        key.putLong(partitionKey);
        final MapValue value = key.findValue();
        Assert.assertNotNull(value);
        try (Path path = new Path();
             LiveViewCheckpointRingSeal seal = new LiveViewCheckpointRingSeal(configuration, null);
             LiveViewCheckpointDataSegmentWriter writer = new LiveViewCheckpointDataSegmentWriter(configuration);
             LiveViewCheckpointRangeRingStateReader reader = new LiveViewCheckpointRangeRingStateReader(configuration);
             LiveViewCheckpointPartitionMapEntry entry = new LiveViewCheckpointPartitionMapEntry()) {
            path.of(configuration.getDbRoot()).concat("ring-header");
            final int dirLen = path.size();
            configuration.getFilesFacade().mkdirs(path.concat(LiveViewCheckpointLayout.DATA_DIR_NAME).slash(), configuration.getMkDirMode());
            writer.of(path.trimTo(dirLen), 1);
            seal.seal(writer, call, value, 0L, 0, null, 0L, entry);
            reader.ofMetadata(entry);
            Assert.assertEquals(rowCount, reader.getRowCount());
            Assert.assertEquals(frameSize, reader.getFrameSize());
            Assert.assertEquals(scalar, reader.getScalarBits());
        }
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstAndNthRestarts() throws Exception {
        final String sql = "SELECT ts,k,first_value(v) OVER w f,nth_value(v,3) OVER w n FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING)";
        assertBoundedRangeRestarts(sql, "f", "n", "f\tn\n9\t2\n9\t2\n", "f\tn\n6\tnull\nnull\tnull\nnull\tnull\n", "f\tn\nnull\t20\n");
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstAndNthCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"first_value(x)", "nth_value(x,2)", "nth_value(y,3)", "first_value(ts)", "nth_value(k,2)"},
                "RANGE BETWEEN 4000000000 PRECEDING AND 1000000000 PRECEDING", "DECIMAL(38,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelRangeDoubleFirstAndNthHeaderUsesNan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, 1, 1.5), (2, 1, NULL), (4, 1, 3.25), (6, 1, 5.5), (8, 1, 7.75), (9, 1, 9.0)");
            drainWalQueue();
            final String sql = "SELECT ts, k, first_value(d) OVER w f, nth_value(d, 2) OVER w n FROM base "
                    + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 4 PRECEDING AND 1 PRECEDING)";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding fromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                final long nanBits = Double.doubleToRawLongBits(Double.NaN);
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> calls = folding.plan.getWindowFactory().getWindowFunctions();
                    Assert.assertEquals(2, calls.size());
                    assertRangeRingHeader(calls.getQuick(0), 1, nanBits, 2, 3);
                    assertRangeRingHeader(calls.getQuick(1), 1, nanBits, 2, 3);
                }
                assertSameCheckpointState(legacy, batch);
                fromBatch.restoreFrom(batch);
                fromLegacy.restoreFrom(legacy);
                final String expected = legacy.fold(7, 9);
                for (KernelFolding folding : new KernelFolding[]{batch, fromLegacy, fromBatch}) {
                    Assert.assertEquals(expected, folding.fold(7, 9));
                    assertSamePartitionStates(legacy, folding);
                }
            }
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
        });
    }

    @Test
    public void testBatchLiveViewUnfusedWindowPreservesDurableStatePlanAcrossRestart() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, "true");
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, k LONG, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base VALUES (1, 1, 10.0), (2, 1, 20.0), (3, 2, 5.0)");
                drainWalQueue();
                final String sql = "SELECT ts, k, sum(v) OVER w s, count(v) OVER w c, avg(v) OVER w a FROM base "
                        + "WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR DAILY '00:00')";
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveRefreshToQuiescence(job);
                    final LiveViewCompiledPlan batchPlan = engine.getLiveViewRegistry().getViewInstance("lv").getCompiledPlan();
                    Assert.assertTrue(batchPlan.getWindowFactory() instanceof BatchLiveViewWindowFactory);
                    Assert.assertNotNull(batchPlan.getWindowFactory().getCheckpointWindowStatePlan());
                    Assert.assertEquals(3, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                    assertLiveViewScan("SELECT k, s, c, a FROM lv ORDER BY ts").expectSize().returns("""
                            k\ts\tc\ta
                            1\t10.0\t1\t10.0
                            1\t30.0\t2\t15.0
                            2\t5.0\t1\t5.0
                            """);
                }
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (4, 1, 30.0), (5, 2, 15.0)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT k, s, c, a FROM lv WHERE ts >= 4::TIMESTAMP ORDER BY ts").returns("""
                            k\ts\tc\ta
                            1\t60.0\t3\t20.0
                            2\t20.0\t2\t10.0
                            """);
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    assertRestoredFromTimeline("lv");
                    execute("INSERT INTO base VALUES (6, 1, 40.0)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT k, s, c, a FROM lv WHERE ts = 6::TIMESTAMP").returns("""
                            k\ts\tc\ta
                            1\t100.0\t4\t25.0
                            """);
                }
            } finally {
                selectEngine(initial);
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED, (String) null);
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstAndNthCompaction() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,first_value(x) OVER w f,nth_value(ts,3) OVER w n FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts RANGE BETWEEN 500000000 PRECEDING AND 1000000 PRECEDING)", 3, true);
    }

    @Test
    public void testLiveViewKernelBoundedRangeFirstAndNthRetainNullRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,v LONG,d DECIMAL(2,0),z DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL,NULL,'-6277101735386680763835789423207666416102355444464034512897'),"
                    + "(2,2,99,99,NULL),(3,1,9,9,9),(3,1,NULL,NULL,NULL),(6,1,-4,-4,'18446744073709551619'),"
                    + "(8,1,7,7,7),(20,1,NULL,NULL,NULL),(22,1,5,5,5)");
            drainWalQueue();
            for (String hi : new String[]{"CURRENT ROW", "2 PRECEDING"}) {
                final String sql = "SELECT ts,first_value(v) OVER w f,nth_value(v,2) OVER w n,first_value(d) OVER w d,"
                        + "nth_value(z,3) OVER w z FROM base WINDOW w AS "
                        + "(PARTITION BY k ORDER BY ts RANGE BETWEEN 5 PRECEDING AND " + hi + ")";
                try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                     KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                    Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                    final ObjList<WindowFunction> calls = legacy.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < 2; i++) {
                        assertStateWords(longKeyStatePage(calls.getQuick(i), 1), hi.equals("CURRENT ROW") ? 4 : 3, 4,
                                1, Numbers.LONG_NULL, 3, 9, 3, Numbers.LONG_NULL, 6, -4);
                    }
                    assertSamePartitionStates(legacy, batch);
                    batch.restoreFrom(legacy);
                    Assert.assertEquals(legacy.fold(7, 20), batch.fold(7, 20));
                    assertSamePartitionStates(legacy, batch);
                    // The gap expires every previous row, including the last active row before the gap.
                    assertStateWords(longKeyStatePage(calls.getQuick(0), 1), hi.equals("CURRENT ROW") ? 1 : 0, 1, 20, Numbers.LONG_NULL);
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(21, 22), batch.fold(21, 22));
                    assertSamePartitionStates(legacy, batch);
                }
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            }
        });
    }

    @Test
    public void testLiveViewKernelBoundedFirstAndNthCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"first_value(ts)", "nth_value(x,3)", "first_value(y)", "nth_value(k,2)",
                        "first_value(k + 7L)", "nth_value(x * 2.0,2)", "last_value(k - 3L)", "first_value(x) IGNORE NULLS"},
                "ROWS BETWEEN 9 PRECEDING AND 2 PRECEDING");
    }

    @Test
    public void testLiveViewKernelBoundedFirstAndNthSurviveCompaction() throws Exception {
        // Both bound ROWS functions retain every key. Moving that set twice exercises both ring owners.
        assertSurvivingKernelState("SELECT ts,k,first_value(ts) OVER w f,nth_value(k,2) OVER w n,first_value(k) IGNORE NULLS OVER w nf FROM base "
                + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING)", 1);
    }

    @Test
    public void testLiveViewKernelBoundedFirstAndNthReleaseFailedAllocations() throws Exception {
        assertKernelFailuresReleaseEverything("SELECT ts,g,k,first_value(ts) OVER w f,nth_value(ts,2) OVER w n,first_value(k) IGNORE NULLS OVER w nf FROM base "
                + "WINDOW w AS (PARTITION BY g,k ORDER BY ts ROWS 13 PRECEDING)");
    }

    @Test
    public void testLiveViewKernelBoundedFirstAndNthDecimalSlotsRetainTheirInputWidths() throws Exception {
        assertValueDecimalSlots("ROWS", "first_value(d%s)", "first_value(d%s) IGNORE NULLS", "nth_value(d%s,1)", "nth_value(d%s,3)", "nth_value(d%s,9)");
    }

    private void assertValueDecimalSlots(String framing, String... calls) throws Exception {
        assertMemoryLeak(() -> {
            final int[] precisions = {2, 4, 9, 18, 38, 76};
            final StringBuilder schema = new StringBuilder(), projections = new StringBuilder();
            for (int precision : precisions) {
                schema.append(",d").append(precision).append(" DECIMAL(").append(precision).append(",0)");
                for (int i = 0; i < calls.length; i++) {
                    projections.append(',').append(String.format(calls[i], precision)).append(" OVER w v").append(precision).append('_').append(i);
                }
            }
            execute("CREATE TABLE base (ts TIMESTAMP,k LONG" + schema + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP, x%2, x, x, x, x, "
                    + "CASE WHEN x=3 THEN NULL ELSE '18446744073709551619' END::DECIMAL(38,0), "
                    + "'-6277101735386680763835789423207666416102355444464034512897'::DECIMAL(76,0) FROM long_sequence(19)");
            drainWalQueue();
            final String sql = "SELECT ts" + projections + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts " + framing + " BETWEEN 5 PRECEDING AND 2 PRECEDING)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                long from = 1;
                for (long to : new long[]{1, 4, 7, 12, 19}) {
                    Assert.assertEquals(legacy.fold(from, to), batch.fold(from, to));
                    assertSamePartitionStates(legacy, batch);
                    batch.restoreFrom(legacy);
                    legacy.restoreFrom(batch);
                    from = to + 1;
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelDelayedLastDecimalRestoresBatchFirst() throws Exception {
        assertDelayedLastDecimalRestart(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewKernelDelayedLastDecimalRestoresLegacyFirst() throws Exception {
        assertDelayedLastDecimalRestart(QueryEngine.LEGACY);
    }

    private void assertDelayedLastDecimalRestart(QueryEngine first) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(first);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP,g INT,x DECIMAL(4,0),y DECIMAL(76,0)) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String definition = "SELECT ts, last_value(x) OVER w a, last_value(y) OVER w b, "
                        + "first_value(x) OVER w f, nth_value(x,2) OVER w n, first_value(y) IGNORE NULLS OVER w nf FROM base "
                        + "WINDOW w AS (PARTITION BY g ORDER BY ts ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING)";
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + definition);
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1,1,'-300','-18446744073709551617'),(2,2,NULL,'3'),(3,1,'0',NULL)");
                    driveRefreshToQuiescence(job);
                }
                for (QueryEngine selected : new QueryEngine[]{first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH, first}) {
                    selectEngine(selected);
                    restartLiveViews();
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        drainJob(job);
                        final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                        Assert.assertTrue(view.isCheckpointRestoreSucceeded());
                        Assert.assertEquals(0, view.getO3BoundaryReplayRows());
                        if (selected != first) {
                            execute("INSERT INTO base VALUES (5,1,'77','18446744073709551618'),(6,2,'22','4')");
                        } else {
                            execute("INSERT INTO base VALUES (7,1,'44','12'),(8,2,'55','13')");
                            driveRefreshToQuiescence(job);
                            execute("INSERT INTO base VALUES (4,1,'33','-9223372036854775809')");
                        }
                        driveRefreshToQuiescence(job);
                        assertNoRefreshFaults("lv");
                        assertLiveViewScan("SELECT a,b,f,n FROM lv WHERE ts IN (5::TIMESTAMP,7::TIMESTAMP) ORDER BY ts")
                                .returns(selected != first ? "a\tb\tf\tn\n-300\t-18446744073709551617\t-300\t\n" : "a\tb\tf\tn\n0\t\t-300\t0\n33\t-9223372036854775809\t-300\t0\n");
                        assertLiveViewScan("SELECT nf FROM lv WHERE ts = 5::TIMESTAMP").returns("nf\n-18446744073709551617\n");
                    }
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelDelayedLastDecimalCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"last_value(x)", "last_value(y)"},
                "ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING", "DECIMAL(4,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelDelayedLastHoldsOnlyTheUpperBound() throws Exception {
        assertFrameMemoryIsBounded("last_value(ts) OVER w v", "ROWS BETWEEN 40000 PRECEDING AND 3 PRECEDING");
    }

    @Test
    public void testLiveViewKernelDelayedLastCheckpointSegments() throws Exception {
        assertKernelCheckpointsMatchLegacy(new String[]{"last_value(k)", "last_value(x)", "last_value(ts)"},
                "ROWS BETWEEN 11 PRECEDING AND 3 PRECEDING");
    }

    @Test
    public void testLiveViewKernelRunningNthCapturesAtOrdinalAcrossRestores() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, y DECIMAL(38,2)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,'a',10,2.5,'-4.00'), (2,'b',NULL,-1,'7.00'), "
                    + "(3,'a',11,2.0,NULL), (4,'b',9,-0.0,'7.25'), (5,'a',12,NULL,'3.75'), (6,'a',13,7.0,'5.00')");
            drainWalQueue();
            final String sql = kernelSql(LIVE_VIEW_KERNEL_NTH, "PARTITION BY g");
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            Assert.assertEquals(0, liveViewLegacyWindowCalls("SELECT ts, nth_value(g::VARCHAR::LONG, 2) "
                    + "OVER (PARTITION BY g ORDER BY ts) v FROM base"));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding restored = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                long from = 1;
                for (long to : new long[]{2, 4, 6}) {
                    final String expected = legacy.fold(from, to);
                    Assert.assertEquals(expected, batch.fold(from, to));
                    Assert.assertEquals(expected, restored.fold(from, to));
                    assertSamePartitionStates(legacy, batch);
                    restored.restoreFrom(batch);
                    batch.restoreFrom(legacy);
                    from = to + 1;
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningNthCheckpointsMatchLegacy() throws Exception {
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_NTH, "DECIMAL(4,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelRunningNthAllocatesNothingPerRow() throws Exception {
        assertKernelFoldsAllocateNothingPerRow(LIVE_VIEW_KERNEL_NTH);
    }

    @Test
    public void testLiveViewKernelRunningNthRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_NTH, "DECIMAL(8,2)", "DECIMAL(38,2)");
    }

    @Test
    public void testLiveViewKernelRunningNthRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_NTH, "DECIMAL(16,2)", "DECIMAL(76,2)");
    }

    @Test
    public void testLiveViewKernelCurrentLastValueAcrossFolds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k LONG, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (10, 1, 3.5), (10, 1, NULL), (20, 2, -4.0), (30, 1, 7.25)");
            drainWalQueue();
            final String sql = "SELECT ts, last_value(x) OVER w a, row_number() OVER w r, last_value(k) OVER w b FROM base "
                    + "WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding folding = new KernelFolding(sql, QueryEngine.BATCH, null);
                 RecordCursor base = openRange(folding.plan, folding.context, 0, Long.MAX_VALUE);
                 RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(
                         folding.plan.wrapWindowInput(base, folding.context), folding.context, 2)) {
                final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
                final double[] values = {3.5, Double.NaN, -4.0, 7.25};
                final long[] ranks = {1, 2, 1, 3};
                final long[] keys = {1, 1, 2, 1};
                for (int i = 0; i < values.length; i++) {
                    Assert.assertTrue(out.hasNext());
                    Assert.assertEquals(values[i], out.getRecord().getDouble(1), 0);
                    Assert.assertEquals(ranks[i], out.getRecord().getLong(2));
                    Assert.assertEquals(keys[i], out.getRecord().getLong(3));
                }
                Assert.assertFalse(out.hasNext());
                int statelessCalls = 0;
                for (int i = 0, n = folding.plan.getWindowFactory().getWindowFunctions().size(); i < n; i++) {
                    final WindowFunction call = folding.plan.getWindowFactory().getWindowFunctions().getQuick(i);
                    if (call.isCheckpointStateless()) {
                        Assert.assertNull(call.getPartitionMap());
                        statelessCalls++;
                    }
                }
                Assert.assertEquals(2, statelessCalls);
            }
        });
    }

    @Test
    public void testLiveViewKernelRankKeepsPeersAcrossFolds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (10, 1), (10, 1), (10, 1), (20, 1), (30, 1), (30, 1)");
            drainWalQueue();
            final String sql = "SELECT ts, rank() OVER w r, dense_rank() OVER w d FROM base WINDOW w AS (PARTITION BY k ORDER BY ts)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding folding = new KernelFolding(sql, QueryEngine.BATCH, null);
                 RecordCursor base = openRange(folding.plan, folding.context, 0, Long.MAX_VALUE);
                 RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(
                         folding.plan.wrapWindowInput(base, folding.context), folding.context, 2)) {
                final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
                final long[] ranks = {1, 1, 1, 4, 5, 5};
                final long[] denseRanks = {1, 1, 1, 2, 3, 3};
                for (int i = 0; i < ranks.length; i++) {
                    Assert.assertTrue(out.hasNext());
                    Assert.assertEquals(ranks[i], out.getRecord().getLong(1));
                    Assert.assertEquals(denseRanks[i], out.getRecord().getLong(2));
                }
                Assert.assertFalse(out.hasNext());
            }
        });
    }

    @Test
    public void testLiveViewKernelSmallFoldsReadEachArgumentOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::TIMESTAMP, 1, x FROM long_sequence(12)");
            drainWalQueue();
            final String sql = "SELECT ts, sum(CASE WHEN test_latched_counter() THEN x ELSE 0 END) "
                    + "OVER (PARTITION BY k ORDER BY ts) s FROM base";
            TestLatchedCounterFunctionFactory.reset(null);
            try (KernelFolding folding = new KernelFolding(sql, QueryEngine.BATCH, null);
                 RecordCursor base = openRange(folding.plan, folding.context, 0, Long.MAX_VALUE);
                 RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(
                         folding.plan.wrapWindowInput(base, folding.context), folding.context, 2)) {
                final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
                int rows = 0;
                while (out.hasNext()) {
                    rows++;
                    Assert.assertEquals(rows * (rows + 1) / 2.0, out.getRecord().getDouble(1), 0.0);
                }
                Assert.assertEquals(12, rows);
                Assert.assertEquals(rows, TestLatchedCounterFunctionFactory.getCount());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningExtremaHandleNullPartitionsAndRestore() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, d128 DECIMAL(38,2), d256 DECIMAL(76,2)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String d128 = "123456789012345678901234567890123456.78";
            final String d256 = "1234567890123456789012345678901234567890123456789012345678901234567890.12";
            execute("INSERT INTO base VALUES (1, 'a', NULL, NULL, NULL, NULL), "
                    + "(2, 'b', 7, -0.0, '" + d128 + "', '-" + d256 + "'), (3, 'a', -5, 1.5, '-" + d128 + "', '" + d256 + "'), "
                    + "(4, 'b', NULL, NULL, NULL, NULL), (5, 'b', -9, 0.0, '-" + d128 + "', '" + d256 + "'), (6, 'a', 9, -1.5, 0, 0)");
            drainWalQueue();
            final String sql = kernelSql(runningExtrema("k::DATE", "k::TIMESTAMP", "d128", "d256"), "PARTITION BY g");
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding batchFromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding legacyFromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                final StringSink folded = new StringSink();
                for (int i = 1; i <= 3; i++) {
                    final String rows = legacy.fold(i, i);
                    Assert.assertEquals(rows, batch.fold(i, i));
                    folded.put(rows);
                    assertSameCheckpointState(legacy, batch);
                }
                batchFromLegacy.restoreFrom(legacy);
                legacyFromBatch.restoreFrom(batch);
                final String rows = legacy.fold(4, 6);
                Assert.assertEquals(rows, batch.fold(4, 6));
                Assert.assertEquals(rows, batchFromLegacy.fold(4, 6));
                Assert.assertEquals(rows, legacyFromBatch.fold(4, 6));
                folded.put(rows);
                assertSameCheckpointState(legacy, batch);
                assertSamePartitionStates(legacy, batchFromLegacy);
                assertSamePartitionStates(legacy, legacyFromBatch);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = engine.select(sql, sqlExecutionContext); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final StringSink expected = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), expected, false, false);
                    TestUtils.assertEquals(expected, folded);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningExtremaSealSparsePartitionAndRestart() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            try {
                selectEngine(QueryEngine.BATCH);
                setCurrentMicros(0);
                execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                        + "SELECT ts, min(k::DATE) OVER w d, max(k::TIMESTAMP) OVER w t, min(k::DECIMAL(12,0)) OVER w lo, max(k::DECIMAL(70,0)) OVER w hi "
                        + "FROM base WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("INSERT INTO base VALUES (1, 'a', 7)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(1, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                    execute("INSERT INTO base VALUES (2, 'b', NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(2, engine.getLiveViewRegistry().getViewInstance("lv").getHeadCheckpointMaxTs());
                }
                final List<String> resetStates = new ArrayList<>();
                selectEngine(QueryEngine.LEGACY);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (3, 'a', 8), (4, 'b', -2), (86400000001, 'a', NULL)");
                    driveRefreshToQuiescence(job);
                    final LiveViewInstance lv = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertEquals(86_400_000_001L, lv.getHeadCheckpointMaxTs());
                    final ObjList<WindowFunction> functions = lv.getCompiledPlan().getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < functions.size(); i++) {
                        resetStates.add(partitionStates(functions.getQuick(i)));
                    }
                    execute("INSERT INTO base VALUES (86400000002, 'a', 4)");
                    driveRefreshToQuiescence(job);
                }
                selectEngine(QueryEngine.BATCH);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    final LiveViewInstance lv = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertTrue(lv.isCheckpointRestoreSucceeded());
                    execute("INSERT INTO base VALUES (172800000001, 'a', NULL)");
                    driveRefreshToQuiescence(job);
                    Assert.assertEquals(172_800_000_001L, lv.getHeadCheckpointMaxTs());
                    final ObjList<WindowFunction> functions = lv.getCompiledPlan().getWindowFactory().getWindowFunctions();
                    Assert.assertEquals(resetStates.size(), functions.size());
                    for (int i = 0; i < functions.size(); i++) {
                        Assert.assertEquals("after reset, function " + i, resetStates.get(i), partitionStates(functions.getQuick(i)));
                    }
                    execute("INSERT INTO base VALUES (172800000002, 'a', 6)");
                    driveRefreshToQuiescence(job);
                    assertNoRefreshFaults("lv");
                    assertLiveViewScan("SELECT d::LONG d, t::LONG t, lo::LONG lo, hi::LONG hi FROM lv ORDER BY ts").expectSize()
                            .returns("d\tt\tlo\thi\n7\t7\t7\t7\nnull\tnull\tnull\tnull\n7\t8\t7\t8\n"
                                    + "-2\t-2\t-2\t-2\nnull\tnull\tnull\tnull\n4\t4\t4\t4\nnull\tnull\tnull\tnull\n6\t6\t6\t6\n");
                }
            } finally {
                selectEngine(initial);
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningExtremaCheckpointSegments() throws Exception {
        // Every date and timestamp key has state before the legacy incremental writer first sees it.
        // Its behavior on a key with no state is covered separately by the batch-to-legacy restart.
        assertKernelCheckpointsMatchLegacy(runningExtrema("ts::DATE", "ts", "x::DECIMAL(38,2)", "x::DECIMAL(76,2)"));
    }

    @Test
    public void testLiveViewKernelRowNumberAndCountKeepTheirOwnCheckpointRoots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k INT,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL),(2,2,2),(3,1,4),(4,1,8),(5,2,NULL),(6,1,3),(7,2,9),(8,2,11)");
            drainWalQueue();
            for (String calls : new String[]{"row_number() OVER w a, count(*) OVER w b", "count(*) OVER w b, row_number() OVER w a"}) {
                final String sql = "SELECT ts," + calls + ", count(x) OVER w c, sum(x) OVER w s FROM base WINDOW w AS (PARTITION BY k ORDER BY ts)";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                    final ObjList<WindowFunction> functions = batch.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> reference = legacy.plan.getWindowFactory().getWindowFunctions();
                    Assert.assertEquals(4, functions.size());
                    Assert.assertSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(1).getPartitionMap());
                    Assert.assertNotSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(2).getPartitionMap());
                    // The COUNT root restores only a count. The SUM root also restores the sum of its finite values.
                    Assert.assertNotSame(functions.getQuick(2).getPartitionMap(), functions.getQuick(3).getPartitionMap());
                    Assert.assertFalse(Arrays.equals(functions.getQuick(0).checkpointFunctionIdentity().getEncoded(), functions.getQuick(1).checkpointFunctionIdentity().getEncoded()));
                    for (int i = 0; i < functions.size(); i++) {
                        Assert.assertArrayEquals(reference.getQuick(i).checkpointFunctionIdentity().getEncoded(), functions.getQuick(i).checkpointFunctionIdentity().getEncoded());
                        Assert.assertArrayEquals(KernelFolding.snapshot(reference.getQuick(i)), KernelFolding.snapshot(functions.getQuick(i)));
                    }
                    batch.restoreFrom(legacy, true);
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(6, 8), batch.fold(6, 8));
                    for (int i = 0; i < functions.size(); i++) {
                        Assert.assertArrayEquals(KernelFolding.snapshot(reference.getQuick(i)), KernelFolding.snapshot(functions.getQuick(i)));
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelSharedRowCounterCheckpointSegments() throws Exception {
        // ROW_NUMBER writes a full root and COUNT tracks dirty partitions. Repairs and frontier sweeps must preserve
        // the persisted segments selected by each logical function, including when the contributor tracks deltas.
        assertKernelCheckpointsMatchLegacy(new String[]{"count(*)", "row_number()", "count(x)"});
    }

    @Test
    public void testLiveViewKernelMomentProjectionsKeepTheirCheckpointRoots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP,k INT,x DOUBLE,y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL,4),(2,2,0.0,NULL),(3,1,1e12,3),(4,1,1e12+0.25,8),"
                    + "(5,2,2,-11),(6,1,1e12-0.125,1),(7,2,NULL,13),(8,2,-9,4)");
            drainWalQueue();
            final String sql = "SELECT ts, var_pop(x) OVER w a,corr(y,x) OVER w b,stddev_samp(x) OVER w c, "
                    + "covar_pop(y,x) OVER w d,var_samp(x) OVER w e,ksum(x) OVER w f,stddev_pop(x) OVER w h, "
                    + "covar_samp(y,x) OVER w j,corr(x,y) OVER w r FROM base WINDOW w AS (PARTITION BY k ORDER BY ts)";
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                 KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                final ObjList<WindowFunction> functions = batch.plan.getWindowFactory().getWindowFunctions();
                final ObjList<WindowFunction> reference = legacy.plan.getWindowFactory().getWindowFunctions();
                // A Kahan sum and a Welford state use three words each. Swapping X and Y exchanges their means.
                final int[] owners = {0, 1, 0, 1, 0, 5, 0, 1, 8};
                Assert.assertEquals(owners.length, functions.size());
                for (int i = 0; i < owners.length; i++) {
                    final WindowFunction function = functions.getQuick(i);
                    Assert.assertArrayEquals(reference.getQuick(i).checkpointFunctionIdentity().getEncoded(), function.checkpointFunctionIdentity().getEncoded());
                    Assert.assertArrayEquals(KernelFolding.snapshot(reference.getQuick(i)), KernelFolding.snapshot(function));
                    for (int j = 0; j < i; j++) {
                        Assert.assertEquals("shared map of calls " + i + " and " + j, owners[i] == owners[j],
                                function.getPartitionMap() == functions.getQuick(j).getPartitionMap());
                        Assert.assertFalse(Arrays.equals(function.checkpointFunctionIdentity().getEncoded(), functions.getQuick(j).checkpointFunctionIdentity().getEncoded()));
                    }
                }
                batch.restoreFrom(legacy, true);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(6, 8), batch.fold(6, 8));
                for (int i = 0; i < functions.size(); i++) {
                    Assert.assertArrayEquals(KernelFolding.snapshot(reference.getQuick(i)), KernelFolding.snapshot(functions.getQuick(i)));
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelSharedMomentsSurviveFrontierSweeps() throws Exception {
        assertSurvivingKernelState("SELECT ts,k,stddev_samp(x) OVER w a,var_pop(x) OVER w b,covar_samp(x,x) OVER w c,corr(x,x) OVER w d "
                + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))", 3);
    }

    @Test
    public void testLiveViewKernelMomentBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertMemoryLeak(() -> {
            createWindowBindingBase();
            final String frame = " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            final String calls = "SELECT ts,g,k" + kernelCalls(LIVE_VIEW_KERNEL_MOMENTS, "w", "");
            final String running = calls + ",ksum(CASE WHEN test_latched_counter() THEN x ELSE NULL::DOUBLE END) OVER w e" + frame;
            execute("CREATE LIVE VIEW moments FLUSH EVERY 100ms START FROM BEGINNING AS " + running);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(running));
            assertWindowBindingPlansAndDemand(running, "ksum(x) over (partition by [k] rows between unbounded preceding and current row)",
                    "stddev(x) over (partition by [k] rows between unbounded preceding and current row)",
                    "variance(x) over (partition by [k] rows between unbounded preceding and current row)", "test_latched_counter()");
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                try (KernelFolding folding = new KernelFolding(calls + frame, selected, null)) {
                    final ObjList<WindowFunction> fs = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < fs.size(); i++) {
                        final WindowFunction call = fs.getQuick(i);
                        Assert.assertEquals(LIVE_VIEW_KERNEL_MOMENTS[i].replace("(x)", "(D)"), call.checkpointFunctionIdentity().getFactorySignature());
                        Assert.assertEquals("OrderedMap", call.getPartitionMap().getClass().getSimpleName());
                        Assert.assertEquals(selected == QueryEngine.BATCH ? 2 : 4, call.getCheckpointKeyStartIndex());
                        if (selected == QueryEngine.BATCH && i > 0) {
                            Assert.assertSame(fs.getQuick(1).getPartitionMap(), call.getPartitionMap());
                            Assert.assertNotSame(fs.getQuick(0).getPartitionMap(), call.getPartitionMap());
                        }
                    }
                }
            }
            final String bounded = "SELECT ts,g,k,ksum(x) OVER w ks,ksum(CASE WHEN test_latched_counter() THEN x ELSE NULL::DOUBLE END) OVER w e "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING)";
            execute("CREATE LIVE VIEW kahan FLUSH EVERY 100ms START FROM BEGINNING AS " + bounded);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(bounded));
            assertWindowBindingPlansAndDemand(bounded, "ksum(x) over (partition by [k] rows between 7 preceding and 1 preceding)", "test_latched_counter()");
            for (String rejected : new String[]{"ksum(x) OVER (PARTITION BY k ORDER BY ts RANGE 7 PRECEDING)",
                    "stddev_pop(x) OVER (PARTITION BY k ORDER BY ts ROWS 7 PRECEDING)"}) {
                final String sql = "SELECT ts," + rejected + " v FROM base";
                Assert.assertEquals(1, liveViewLegacyWindowCalls(sql));
                try {
                    execute("CREATE LIVE VIEW unsupported FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "incremental snapshot is not supported for this function yet");
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelMomentBindingRawRoots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,1),(2,2,1e16),(3,1,3),(4,2,1),(4,1,5),(5,1,'Infinity'::DOUBLE),(6,2,-1e16),(7,1,7)");
            drainWalQueue();
            final String sql = "SELECT ts" + kernelCalls(LIVE_VIEW_KERNEL_MOMENTS, "w", "")
                    + " FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> fs = folding.plan.getWindowFactory().getWindowFunctions();
                    assertStateWords(longKeyStatePage(fs.getQuick(0), 1), Double.doubleToRawLongBits(9), 0, 3);
                    assertStateWords(longKeyStatePage(fs.getQuick(0), 2), Double.doubleToRawLongBits(1e16), Double.doubleToRawLongBits(-1.0), 2);
                    for (int i = 1; i < fs.size(); i++) {
                        assertStateWords(longKeyStatePage(fs.getQuick(i), 1), Double.doubleToRawLongBits(3), Double.doubleToRawLongBits(8), 3);
                        Assert.assertFalse(Arrays.equals(fs.getQuick(i - 1).checkpointFunctionIdentity().getEncoded(), fs.getQuick(i).checkpointFunctionIdentity().getEncoded()));
                    }
                }
                batch.restoreFrom(legacy, true);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(6, 7), batch.fold(6, 7));
                assertSameCheckpointState(legacy, batch);
            }
        });
    }

    @Test
    public void testLiveViewKernelMomentBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 24);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_MOMENTS, "ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelMomentBindingRestoresBatchFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_MOMENTS);
    }

    @Test
    public void testLiveViewKernelMomentBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_MOMENTS);
    }

    @Test
    public void testLiveViewKernelMomentBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String expr : new String[]{"ksum(x)", "stddev_pop(x)", "var_samp(x)"}) {
                assertDeferredPartitionMapBudget(expr, " ANCHOR EXPRESSION timestamp_floor('1d',ts)");
            }
            assertDeferredPartitionMapBudget("ksum(x)", " ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING");
        });
    }

    @Test
    public void testLiveViewKernelRunningDoubleBindingPlansAndDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 20);
        assertMemoryLeak(() -> {
            createWindowBindingBase();
            final String sql = "SELECT ts,k,g,sum(x) OVER w s,avg(x) OVER w a,"
                    + "sum(CASE WHEN test_latched_counter() THEN k::DOUBLE ELSE NULL::DOUBLE END) OVER w sx "
                    + "FROM base WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            execute("CREATE LIVE VIEW amounts FLUSH EVERY 100ms START FROM BEGINNING AS " + sql);
            Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
            assertWindowBindingPlansAndDemand(sql,
                    "sum(x) over (partition by [k] rows between unbounded preceding and current row)",
                    "avg(x) over (partition by [k] rows between unbounded preceding and current row)", "test_latched_counter()");
            for (QueryEngine selected : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                try (KernelFolding folding = new KernelFolding(sql, selected, null)) {
                    final ObjList<WindowFunction> functions = folding.plan.getWindowFactory().getWindowFunctions();
                    for (int i = 0; i < functions.size(); i++) {
                        final WindowFunction call = functions.getQuick(i);
                        Assert.assertEquals(i == 1 ? "avg(D)" : "sum(D)", call.checkpointFunctionIdentity().getFactorySignature());
                        Assert.assertEquals("OrderedMap", call.getPartitionMap().getClass().getSimpleName());
                        Assert.assertEquals(selected == QueryEngine.BATCH ? 2 : 3, call.getCheckpointKeyStartIndex());
                    }
                    if (selected == QueryEngine.BATCH) {
                        Assert.assertSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(1).getPartitionMap());
                        Assert.assertNotSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(2).getPartitionMap());
                    }
                }
            }
            final String computed = "SELECT ts,sum(k::DOUBLE) OVER w s,avg(k::DOUBLE) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY k+1 ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
            try (KernelFolding legacy = new KernelFolding(computed, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(computed, QueryEngine.BATCH, null)) {
                TestUtils.assertContains(windowFunctionPlan(legacy), "partition by [k+1]");
                Assert.assertEquals(windowFunctionPlan(legacy), windowFunctionPlan(batch));
                final ObjList<WindowFunction> functions = batch.plan.getWindowFactory().getWindowFunctions();
                Assert.assertNotSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(1).getPartitionMap());
                Assert.assertEquals(legacy.fold(1, 6), batch.fold(1, 6));
                assertSameCheckpointState(legacy, batch);
            }
            final String global = "SELECT ts,sum(k::DOUBLE) OVER (ORDER BY ts) s,avg(k::DOUBLE) OVER (ORDER BY ts) a FROM base";
            Assert.assertEquals(2, liveViewLegacyWindowCalls(global));
            try {
                execute("CREATE LIVE VIEW unsupported FLUSH EVERY 100ms START FROM BEGINNING AS " + global);
                Assert.fail();
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "no finite out-of-order influence boundary");
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningDoubleBindingRawRoots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k LONG,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1,1,NULL),(2,2,-0.0),(3,1,1e16),(4,1,1.0),(4,1,'Infinity'::DOUBLE),"
                    + "(5,1,-1e16),(5,3,NULL),(5,4,'-Infinity'::DOUBLE),(6,1,0.125),(7,2,NULL)");
            drainWalQueue();
            final String sql = "SELECT ts,sum(x) OVER w s,avg(x) OVER w a,count(x) OVER w n FROM base "
                    + "WINDOW w AS (PARTITION BY k ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d',ts))";
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertEquals(legacy.fold(1, 5), batch.fold(1, 5));
                for (KernelFolding folding : new KernelFolding[]{legacy, batch}) {
                    final ObjList<WindowFunction> functions = folding.plan.getWindowFactory().getWindowFunctions();
                    Assert.assertFalse(Arrays.equals(functions.getQuick(0).checkpointFunctionIdentity().getEncoded(),
                            functions.getQuick(1).checkpointFunctionIdentity().getEncoded()));
                    if (folding == batch) {
                        Assert.assertSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(1).getPartitionMap());
                        Assert.assertNotSame(functions.getQuick(0).getPartitionMap(), functions.getQuick(2).getPartitionMap());
                    }
                    try (RecordCursor base = openRange(folding.plan, folding.context, 1, 1)) {
                        final RecordCursor input = folding.plan.wrapWindowInput(base, folding.context);
                        Assert.assertTrue(input.hasNext());
                        for (int i = 0; i < 2; i++) {
                            final WindowFunction function = functions.getQuick(i);
                            function.markPartitionAlive(input.getRecord(), true);
                            Assert.assertNotNull(function.getName(), function.getCheckpointDirtyPartitionMap());
                        }
                        Assert.assertNotSame(functions.getQuick(0).getCheckpointDirtyPartitionMap(), functions.getQuick(1).getCheckpointDirtyPartitionMap());
                    }
                    for (int i = 0; i < 2; i++) {
                        assertStateWords(longKeyStatePage(functions.getQuick(i), 1), Double.doubleToRawLongBits(0.0), 3);
                        assertStateWords(longKeyStatePage(functions.getQuick(i), 2), Double.doubleToRawLongBits(0.0), 1);
                        assertStateWords(longKeyStatePage(functions.getQuick(i), 3), Double.doubleToRawLongBits(0.0), 0);
                        assertStateWords(longKeyStatePage(functions.getQuick(i), 4), Double.doubleToRawLongBits(0.0), 0);
                    }
                    assertStateWords(longKeyStatePage(functions.getQuick(2), 1), 3);
                    assertStateWords(longKeyStatePage(functions.getQuick(2), 2), 1);
                    assertStateWords(longKeyStatePage(functions.getQuick(2), 3), 0);
                    assertStateWords(longKeyStatePage(functions.getQuick(2), 4), 0);
                }
                batch.restoreFrom(legacy, true);
                legacy.restoreFrom(batch);
                Assert.assertEquals(legacy.fold(6, 7), batch.fold(6, 7));
                assertSameCheckpointState(legacy, batch);
                for (int i = 0; i < 2; i++) {
                    assertStateWords(longKeyStatePage(batch.plan.getWindowFactory().getWindowFunctions().getQuick(i), 1),
                            Double.doubleToRawLongBits(0.125), 4);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningDoubleBindingCheckpoints() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 20);
        assertKernelCheckpointsMatchLegacy(LIVE_VIEW_KERNEL_RUNNING_DOUBLE, "ANCHOR EXPRESSION timestamp_floor('1d', ts)", "DOUBLE", "DOUBLE", true);
    }

    @Test
    public void testLiveViewKernelRunningDoubleBindingRestoresBatchFirst() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 20);
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.BATCH, LIVE_VIEW_KERNEL_RUNNING_DOUBLE);
    }

    @Test
    public void testLiveViewKernelRunningDoubleBindingRestoresLegacyFirst() throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(QueryEngine.LEGACY, LIVE_VIEW_KERNEL_RUNNING_DOUBLE);
    }

    @Test
    public void testLiveViewKernelRunningDoubleBindingDefersPartitionMaps() throws Exception {
        configurePartitionMapBudget();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base(ts TIMESTAMP,k INT,g SYMBOL,x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String call : new String[]{"sum(x)", "avg(x)"}) {
                for (String frame : new String[]{" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"}) {
                    assertDeferredPartitionMapBudget(call, frame);
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelSharedSumKeepsIndependentCheckpointIdentities() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (10, 1, NULL), (11, 1, 1e16), (12, 2, -0.0), (13, 1, -1e16), (14, 1, 0.125)");
            drainWalQueue();
            for (String[] frames : new String[][]{
                    {"ANCHOR EXPRESSION timestamp_floor('1d', ts)", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"},
                    {"ROWS 3 PRECEDING", "ROWS 2 PRECEDING"},
                    {"RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING", "RANGE BETWEEN 3 PRECEDING AND CURRENT ROW"}
            }) {
                final String sql = "SELECT ts, sum(x) OVER w s, avg(x) OVER v b, avg(x) OVER w a FROM base "
                        + "WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[0] + "), v AS (PARTITION BY k ORDER BY ts " + frames[1] + ")";
                Assert.assertEquals(0, liveViewLegacyWindowCalls(sql));
                try (KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    Assert.assertEquals(legacy.fold(0, 12), batch.fold(0, 12));
                    final ObjList<WindowFunction> functions = batch.plan.getWindowFactory().getWindowFunctions();
                    final ObjList<WindowFunction> reference = legacy.plan.getWindowFactory().getWindowFunctions();
                    Assert.assertEquals(3, functions.size());
                    Assert.assertSame(frames[0], functions.getQuick(0).getPartitionMap(), functions.getQuick(2).getPartitionMap());
                    Assert.assertNotSame(frames[1], functions.getQuick(0).getPartitionMap(), functions.getQuick(1).getPartitionMap());
                    Assert.assertFalse(Arrays.equals(functions.getQuick(0).checkpointFunctionIdentity().getEncoded(), functions.getQuick(2).checkpointFunctionIdentity().getEncoded()));
                    for (int i = 0; i < functions.size(); i++) {
                        Assert.assertArrayEquals(reference.getQuick(i).checkpointFunctionIdentity().getEncoded(), functions.getQuick(i).checkpointFunctionIdentity().getEncoded());
                        Assert.assertArrayEquals(KernelFolding.snapshot(reference.getQuick(i)), KernelFolding.snapshot(functions.getQuick(i)));
                    }
                    // Restore the projection before its contributor, then verify the normal forward order too.
                    batch.restoreFrom(legacy, true);
                    legacy.restoreFrom(batch);
                    Assert.assertEquals(legacy.fold(13, 14), batch.fold(13, 14));
                    for (int i = 0; i < functions.size(); i++) {
                        Assert.assertArrayEquals(KernelFolding.snapshot(reference.getQuick(i)), KernelFolding.snapshot(functions.getQuick(i)));
                    }
                }
            }
        });
    }

    @Test
    public void testLiveViewKernelRunningStateMatchesLegacyAndRestoresAcrossEngines() throws Exception {
        // Legacy running aggregates have checkpoint payloads only for partitioned windows.
        assertKernelStateMatchesLegacyAndRestoresAcrossEngines(LIVE_VIEW_KERNEL_RUNNING,
                Arrays.copyOf(LIVE_VIEW_KERNEL_PARTITIONS, LIVE_VIEW_KERNEL_VIEWS));
    }

    @Test
    public void testSkipWriteRowsDoNotEvaluateOutputExpression() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (0, 'A', 3)");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, "
                    + "(case when x < 3 and sum(x) over (partition by g order by ts rows between 1 preceding and current row) > 0 "
                    + "then '2300-01-01' else '2024-01-01' end)::timestamp::timestamp_ns v FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                execute("INSERT INTO base SELECT x::timestamp, 'A', x FROM long_sequence(3)");
                drainWalQueue();
                final var plan = engine.getLiveViewRegistry().getViewInstance("lv").getCompiledPlan();
                for (boolean skipByPosition : new boolean[]{true, false}) {
                    try (RecordCursor base = openRange(plan, sqlExecutionContext, Numbers.LONG_NULL, Long.MAX_VALUE);
                         RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, sqlExecutionContext), sqlExecutionContext)) {
                        RecordCursor out = plan.wrapWindowOutput(window, sqlExecutionContext, skipByPosition ? 3 : 0, skipByPosition ? Numbers.LONG_NULL : 3);
                        for (int ts = 0; ts <= 3; ts++) {
                            Assert.assertTrue(out.hasNext());
                            Assert.assertEquals(ts, out.getRecord().getTimestamp(0));
                        }
                        Assert.assertEquals(1704067200000000000L, out.getRecord().getTimestamp(1));
                        Assert.assertFalse(out.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testSingleWorkerRefreshRunsBoundPredicateOnFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base SELECT x::timestamp, x FROM long_sequence(6)");
            drainWalQueue();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select("select ts, sum(x) over (order by ts rows 1 preceding) + 1 s "
                        + "from base where x % 2 = 1", context)) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    try (LiveViewFrameScan scan = new LiveViewFrameScan()) {
                        scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, 0, Long.MAX_VALUE),
                                true, 1, context);
                        Assert.assertTrue("bound WHERE must run on input frames", scan.hasPushedFilter());
                        for (int i = 1; i <= 5; i += 2) {
                            Assert.assertTrue(scan.hasNext());
                            Assert.assertEquals(i, scan.getRecord().getTimestamp(0));
                        }
                        Assert.assertFalse(scan.hasNext());
                    }
                    for (int open = 0; open < 2; open++) {
                        try (RecordCursor result = factory.getCursor(context)) {
                            Assert.assertTrue(result.getRecord() instanceof BatchRecord);
                            for (double expected : new double[]{2, 5, 9}) {
                                Assert.assertTrue(result.hasNext());
                                Assert.assertEquals(expected, result.getRecord().getDouble(1), 0.0);
                            }
                            Assert.assertFalse(result.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testExpressionHygieneWalBufferedOperandAllocatesNothingAcrossOpenings() throws Exception {
        // x * 3, an operand the projection's x * 3 + 1 reads for all the rows of a batch, is computed into a buffer of
        // its own: the buffer keeps its memory when the WAL pipeline re-arms, as the pipeline's own columns do
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("base");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE);
                 WalWriter writer = engine.getWalWriter(token);
                 WalSegmentPageFrameCursor wal = new WalSegmentPageFrameCursor(configuration)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select("select ts, x * 3 + 1 as p, avg(x) over "
                        + "(partition by p order by ts rows 10 preceding) as ma from base where x > 2000", context)) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    Assert.assertNotNull(plan.getBatchInputProjection());
                    final var input = plan.getWalInput();
                    final var raw = plan.getBaseScanMetadata();
                    final int projected = plan.getWindowInputMetadata().getColumnIndexQuiet("p");
                    Assert.assertTrue(projected >= 0);
                    final IntList columns = new IntList();
                    final IntList shifts = new IntList();
                    for (int i = 0; i < raw.getColumnCount(); i++) {
                        columns.add(writer.getMetadata().getColumnIndexQuiet(raw.getColumnName(i)));
                        shifts.add(3);
                    }
                    for (int i = 0; i < 4200; i++) {
                        final TableWriter.Row row = writer.newRow(i);
                        row.putDouble(1, i);
                        row.append();
                    }
                    writer.commit();
                    try (LiveViewWalScan scan = new LiveViewWalScan(raw)) {
                        wal.of(token, writer.getWalName(), 0, 4200, 0, 4200, raw, columns, shifts, null);
                        scan.ofWal(wal, input, context);
                        int expected = 2001;
                        for (BatchView batch; (batch = scan.nextBatch()) != null; ) {
                            final BatchRecord record = scan.getRecord();
                            record.of(batch);
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                record.setRow(row);
                                Assert.assertEquals(expected * 3.0 + 1, record.getDouble(projected), 0.0);
                                expected++;
                            }
                        }
                        Assert.assertEquals(4200, expected);
                        scan.close();
                        // the first passes take the buffer's memory, which the later ones keep
                        for (int pass = 0; pass < 3; pass++) {
                            final long nativeBefore = Unsafe.getMallocCount();
                            for (int open = 0; open < 16; open++) {
                                wal.toTop();
                                scan.ofWal(wal, input, context);
                                while (scan.nextBatch() != null) {
                                }
                                scan.close();
                            }
                            if (pass > 0) {
                                Assert.assertEquals("native allocations during WAL filtering and projection", nativeBefore, Unsafe.getMallocCount());
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWalBatchFilterProjectionAndPositionAcrossOpenings() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("base");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE);
                 WalWriter writer = engine.getWalWriter(token);
                 WalSegmentPageFrameCursor wal = new WalSegmentPageFrameCursor(configuration)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select("select ts, x * 2 as p2, avg(x) over "
                        + "(partition by p2 order by ts rows 10 preceding) as ma from base where x > 2000", context)) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    Assert.assertNotNull(plan.getBatchInputProjection());
                    final var input = plan.getWalInput();
                    final var raw = plan.getBaseScanMetadata();
                    final int projected = plan.getWindowInputMetadata().getColumnIndexQuiet("p2");
                    Assert.assertTrue(projected >= 0);
                    final IntList columns = new IntList();
                    final IntList shifts = new IntList();
                    for (int i = 0; i < raw.getColumnCount(); i++) {
                        columns.add(writer.getMetadata().getColumnIndexQuiet(raw.getColumnName(i)));
                        shifts.add(3);
                    }
                    for (int i = 0; i < 4200; i++) {
                        final TableWriter.Row row = writer.newRow(i);
                        row.putDouble(1, i);
                        row.append();
                    }
                    writer.commit();
                    for (int start : new int[]{0, 2100, 0}) {
                        try (LiveViewWalScan scan = new LiveViewWalScan(raw)) {
                            wal.of(token, writer.getWalName(), 0, 4200, start, 4200, raw, columns, shifts, null);
                            scan.ofWal(wal, input, context);
                            Assert.assertTrue(scan.hasPushedFilter());
                            Assert.assertTrue(scan.getProjectedTimestampIndex() >= 0);
                            int expected = Math.max(start, 2001);
                            for (BatchView batch; (batch = scan.nextBatch()) != null; ) {
                                final BatchRecord record = scan.getRecord();
                                record.of(batch);
                                for (int row = 0; row < batch.getRowCount(); row++) {
                                    record.setRow(row);
                                    Assert.assertEquals(expected, record.getTimestamp(scan.getProjectedTimestampIndex()));
                                    Assert.assertEquals(expected * 2.0, record.getDouble(projected), 0.0);
                                    Assert.assertEquals(++expected - start, scan.filteredScanRows(batch, row));
                                }
                            }
                            Assert.assertEquals(4200, expected);
                            Assert.assertEquals(4200 - start, scan.filteredScanRows(null, 0));
                            scan.toTop();
                            scan.skipRawRows(1000);
                            Assert.assertTrue(scan.hasNext());
                            Assert.assertEquals(Math.max(2001, start + 1000), scan.getRecord().getTimestamp(scan.getProjectedTimestampIndex()));
                            scan.close();
                            // Re-arm exactly the same WAL pipeline, including its filter selection and computed column.
                            try (var allocations = TestUtils.threadAllocationScope()) {
                                // Class initialization and JIT compilation can charge one-off allocations
                                // to this thread. Require three consecutive zero-allocation steady-state rounds.
                                int cleanRounds = 0;
                                for (int pass = 0; pass < 10 && cleanRounds < 3; pass++) {
                                    final long nativeBefore = Unsafe.getMallocCount();
                                    final long heapBefore = allocations.getBean().getCurrentThreadAllocatedBytes();
                                    for (int open = 0; open < 16; open++) {
                                        wal.toTop();
                                        scan.ofWal(wal, input, context);
                                        while (scan.nextBatch() != null) {
                                        }
                                        scan.close();
                                    }
                                    final long heapBytes = allocations.getBean().getCurrentThreadAllocatedBytes() - heapBefore;
                                    if (pass > 0) {
                                        cleanRounds = heapBytes == 0 ? cleanRounds + 1 : 0;
                                        Assert.assertEquals("native allocations during WAL filtering and projection", nativeBefore, Unsafe.getMallocCount());
                                    }
                                }
                                Assert.assertEquals("zero-allocation rounds during WAL filtering and projection", 3, cleanRounds);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWalScanBorrowsFrameAcrossReopens() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, s VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("base");
            final IntList columns = new IntList();
            columns.add(0);
            columns.add(1);
            columns.add(2);
            final IntList shifts = new IntList();
            shifts.add(3);
            shifts.add(3);
            shifts.add(-1);
            try (var allocations = TestUtils.threadAllocationScope();
                 WalWriter writer = engine.getWalWriter(token);
                 WalSegmentPageFrameCursor wal = new WalSegmentPageFrameCursor(configuration);
                 LiveViewWalScan scan = new LiveViewWalScan(writer.getMetadata())) {
                final Utf8String shortValue = new Utf8String("v");
                final Utf8String longValue = new Utf8String("a value stored outside the auxiliary vector");
                for (int i = 0; i < 4101; i++) {
                    final TableWriter.Row row = writer.newRow(i);
                    row.putLong(1, 17L * i);
                    row.putVarchar(2, i % 2 == 0 ? longValue : shortValue);
                    row.append();
                }
                writer.commit();
                int cleanRounds = 0;
                for (int pass = 0; pass < 10 && cleanRounds < 3; pass++) {
                    wal.of(token, writer.getWalName(), 0, 4101, 3, 4100, writer.getMetadata(), columns, shifts, null);
                    scan.ofWal(wal);
                    for (int i = 3; i < 4100; i++) {
                        Assert.assertTrue(scan.hasNext());
                        final BatchRecord record = scan.getRecord();
                        Assert.assertEquals(i, record.getTimestamp(0));
                        Assert.assertEquals(17L * i, record.getLong(1));
                        Assert.assertEquals(i % 2 == 0 ? longValue.size() : shortValue.size(), record.getVarcharSize(2));
                    }
                    Assert.assertFalse(scan.hasNext());
                    scan.toTop();
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(3, scan.getRecord().getLong(0));
                    scan.close();
                    final long nativeBefore = Unsafe.getMallocCount();
                    final long heapBefore = allocations.getBean().getCurrentThreadAllocatedBytes();
                    int scanned = 0;
                    for (int i = 0; i < 16; i++) {
                        wal.toTop();
                        scan.ofWal(wal);
                        BatchView view;
                        while ((view = scan.nextBatch()) != null) {
                            scanned += view.getRowCount();
                        }
                        scan.close();
                    }
                    final long heapBytes = allocations.getBean().getCurrentThreadAllocatedBytes() - heapBefore;
                    Assert.assertEquals(16 * 4097, scanned);
                    if (pass > 0) {
                        cleanRounds = heapBytes == 0 ? cleanRounds + 1 : 0;
                        Assert.assertEquals("native allocations while consuming the WAL slice", nativeBefore, Unsafe.getMallocCount());
                    }
                }
                Assert.assertEquals("zero-allocation rounds while consuming the WAL slice", 3, cleanRounds);
            }
        });
    }

    @Test
    public void testFixedWidthWindowReusesItsBatchForSingleRowCommits() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (0, 3)");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, "
                    + "sum(x) over (partition by x order by ts rows between 1 preceding and current row) + 1 v FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                 LiveViewRefreshSqlExecutionContext context = new LiveViewRefreshSqlExecutionContext(engine, 1)) {
                driveSeedToCompletion(job, "lv");
                final var instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final var plan = instance.getCompiledPlan();
                for (int i = 1; i <= 16; i++) {
                    execute("INSERT INTO base VALUES (" + i + ", 3)");
                    driveRefreshToQuiescence(job);
                }
                assertQuery("SELECT count(), sum(v) AS total FROM lv").noLeakCheck().noRandomAccess().expectSize().returns("count\ttotal\n17\t116.0\n");
                Assert.assertEquals(0, instance.getRefreshFaultCount());
                context.ofRefreshingInstance(instance);
                long allocations = 0;
                for (int i = 0; i <= 16; i++) {
                    try (RecordCursor base = openRange(plan, context, 0, 0);
                         RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, context), context)) {
                        final RecordCursor out = plan.wrapWindowOutput(window, context);
                        final long before = Unsafe.getMallocCount();
                        Assert.assertTrue(out.hasNext());
                        Assert.assertEquals(7.0, out.getRecord().getDouble(1), 0);
                        Assert.assertFalse(out.hasNext());
                        if (i > 0) {
                            allocations += Unsafe.getMallocCount() - before;
                        }
                    }
                }
                Assert.assertEquals(0, allocations);
            }
        });
    }

    @Test
    public void testBatchLiveViewWindowReleasesRetainedScratchWhenMemoryLimitApplied() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (0, 3)");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, "
                    + "sum(x) over (partition by x order by ts rows between 1 preceding and current row) + 1 v FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                 LiveViewRefreshSqlExecutionContext unlimited = new LiveViewRefreshSqlExecutionContext(engine, 1);
                 LiveViewRefreshSqlExecutionContext limited = new LiveViewRefreshSqlExecutionContext(engine, 1);
                 LimitedTracker firstTracker = new LimitedTracker();
                 LimitedTracker secondTracker = new LimitedTracker()) {
                driveSeedToCompletion(job, "lv");
                final var instance = engine.getLiveViewRegistry().getViewInstance("lv");
                final var plan = instance.getCompiledPlan();
                unlimited.ofRefreshingInstance(instance);
                unlimited.setMemoryTracker(firstTracker);
                limited.ofRefreshingInstance(instance);
                secondTracker.setLimit(4L * 1024 * 1024);
                limited.setMemoryTracker(secondTracker);

                // First refresh with unlimited tracker retains window and projection scratch buffers.
                try (RecordCursor base = openRange(plan, unlimited, 0, 0);
                     RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, unlimited), unlimited)) {
                    final RecordCursor out = plan.wrapWindowOutput(window, unlimited);
                    Assert.assertTrue(out.hasNext());
                    Assert.assertEquals(7.0, out.getRecord().getDouble(1), 0);
                    Assert.assertFalse(out.hasNext());
                }

                // Switching to a different limited tracker must release previously retained projection/window
                // scratch before opening on the new tracker and release all scratch again on close().
                try (RecordCursor base = openRange(plan, limited, 0, 0);
                     RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, limited), limited)) {
                    final RecordCursor out = plan.wrapWindowOutput(window, limited);
                    Assert.assertTrue(out.hasNext());
                    Assert.assertEquals(7.0, out.getRecord().getDouble(1), 0);
                    Assert.assertFalse(out.hasNext());
                }
                Assert.assertEquals(0L, firstTracker.getUsed());
                Assert.assertEquals(0L, secondTracker.getUsed());

                // Retaining scratch on firstTracker, then enabling a limit on the SAME tracker (or via config),
                // must release retained projection/window scratch even when the next refresh reads 0 rows
                // (never enters project()).
                try (RecordCursor base = openRange(plan, unlimited, 0, 0);
                     RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, unlimited), unlimited)) {
                    final RecordCursor out = plan.wrapWindowOutput(window, unlimited);
                    Assert.assertTrue(out.hasNext());
                    Assert.assertFalse(out.hasNext());
                }
                firstTracker.setLimit(4L * 1024 * 1024);
                try (RecordCursor base = openRange(plan, unlimited, 100, 100);
                     RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, unlimited), unlimited)) {
                    final RecordCursor out = plan.wrapWindowOutput(window, unlimited);
                    Assert.assertFalse(out.hasNext());
                }
                Assert.assertEquals(0L, firstTracker.getUsed());
            }
        });
    }

    private static RecordCursor openRange(LiveViewCompiledPlan plan, SqlExecutionContext context, long lo, long hi) throws SqlException {
        return plan.getWindowFactory() instanceof BatchLiveViewWindowFactory batch
                ? batch.openAppliedInput(plan, context, lo, hi)
                : plan.getPageFrameFactory().getCursorInTimestampRange(context, lo, hi);
    }

    private static long[] refreshCounts() {
        long[] counts = new long[2];
        engine.getMetrics().getRegistry().snapshot(new MetricSnapshotVisitor() {
            @Override
            public void visitLong(CharSequence name, MetricType type, CharSequence label, long value) {
                if (Chars.equals(name, "live_view_refreshes")) {
                    counts[Chars.equals(label, "batch") ? 1 : 0] = value;
                }
            }
        });
        return counts;
    }

    @Test
    public void testIfNotExistsReplayOfPersistedCatalogueDefinitionIsNoOp() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            createBaseAndLiveView();
            installPersistedSql(LEGACY_SQL);
            try (SqlExecutionContext nonAdmin = new SqlExecutionContextImpl(engine, 1).with(new NoSystemAdminSecurityContext())) {
                // An idempotent schema script replays the DDL an older release accepted: the live view exists,
                // so the statement is a no-op, which must not compile the body CREATE now rejects first.
                engine.execute("CREATE LIVE VIEW IF NOT EXISTS lv FLUSH EVERY 100ms START FROM BEGINNING AS " + LEGACY_SQL, nonAdmin);
                Assert.assertEquals(LEGACY_SQL, engine.getLiveViewRegistry().getViewInstance("lv").getDefinition().getViewSql());
                // IF NOT EXISTS still rejects the body of a live view that does not exist yet
                assertCreateRejected(nonAdmin, "CREATE LIVE VIEW IF NOT EXISTS lv2 FLUSH EVERY 100ms START FROM BEGINNING AS " + LEGACY_SQL);
                Assert.assertNull(engine.getTableTokenIfExists("lv2"));
            }
        });
    }

    @Test
    public void testEmptyFilteredRebuildClearsFrozenOutputAndWindowState() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REBUILD_RESTATEMENT_GUARD_ENABLED, "false");
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("create table keep_key (k int)");
            execute("create table base (ts timestamp,g symbol) timestamp(ts) partition by day wal");
            execute("create live view lv flush every 100ms start from now as "
                    + "select ts,count(*) over (partition by g order by ts rows 100 preceding) n "
                    + "from base where g in (select table_name from tables())");
            final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("insert into base values ('2026-01-01','keep_key'),('2026-01-02','keep_key')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select n from lv order by ts").expectSize().returns("n\n1\n2\n");

                execute("drop table keep_key");
                execute("alter table base drop partition list '2026-01-01'");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select n from lv order by ts").expectSize().returns("n\n1\n2\n");

                // A non-DATA removal freezes both rows and the running partition count.
                execute("create table keep_key (k int)");
                execute("insert into base values ('2026-01-03','keep_key')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select n from lv order by ts").expectSize().returns("n\n1\n2\n3\n");
                execute("drop table keep_key");
                final long priorTxn;
                try (var reader = engine.getReader(view.getLiveViewToken())) {
                    Assert.assertEquals(3, reader.size());
                    priorTxn = reader.getSeqTxn();
                }
                // A full recovery must publish a deletion even when its first probe
                // sees no surviving row. The applied base still contains two rows.
                view.setWindowStateDirty(true);
                job.refreshInstanceForTest(view, view.getLastProcessedSeqTxn());
                try (var reader = engine.getReader(view.getLiveViewToken())) {
                    Assert.assertTrue(reader.getSeqTxn() > priorTxn);
                    Assert.assertEquals(0, reader.size());
                }
                assertLiveViewScan("select n from lv").expectSize().returns("n\n");

                execute("create table keep_key (k int)");
                execute("insert into base values ('2026-01-04','keep_key')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select n from lv").expectSize().returns("n\n1\n");
                assertNoRefreshFaults("lv");
            }
        });
    }

    @Test
    public void testPersistedCatalogueSubqueryRefreshesAfterRestart() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            createBaseAndLiveView();
            try (SqlExecutionContext nonAdmin = new SqlExecutionContextImpl(engine, 1).with(new NoSystemAdminSecurityContext())) {
                assertCreateRejected(nonAdmin, "CREATE LIVE VIEW rejected FLUSH EVERY 100ms START FROM BEGINNING AS " + LEGACY_SQL);
            }
            execute("INSERT INTO base VALUES ('2026-01-01T00:00:01.000000Z', 10, 'base')");
            drainWalQueue();
            installPersistedSql(LEGACY_SQL);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("SELECT x FROM lv ORDER BY ts").expectSize().returns("x\n10\n");
                execute("INSERT INTO base VALUES ('2026-01-01T00:00:02.000000Z', 20, 'base')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("SELECT x FROM lv ORDER BY ts").expectSize().returns("x\n10\n20\n");
            }
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base VALUES ('2026-01-01T00:00:03.000000Z', 30, 'base')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("SELECT x FROM lv ORDER BY ts").expectSize().returns("x\n10\n20\n30\n");
                execute("insert into base values ('2026-01-01T00:00:04Z',40,'future_key')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select x from lv order by ts").expectSize().returns("x\n10\n20\n30\n");
                execute("create table future_key (k int)");
                execute("insert into base values ('2026-01-01T00:00:05Z',50,'future_key')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select x from lv order by ts").expectSize().returns("x\n10\n20\n30\n50\n");
                // The in-order append retained the old decision about 40. A later replay
                // includes its timestamp and reevaluates the same predicate against tables().
                execute("insert into base values ('2026-01-01T00:00:00Z',5,'base')");
                driveRefreshToQuiescence(job);
                assertLiveViewScan("select x from lv order by ts").expectSize().returns("x\n5\n10\n20\n30\n40\n50\n");
                Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance("lv").getO3ReplayScanRows() > 0);
                assertNoRefreshFaults("lv");
            }
            assertQuery("SELECT view_name, view_status FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck().noRandomAccess().returns("view_name\tview_status\nlv\tactive\n");
        });
    }

    @Test
    public void testPersistedDefinitionThatNoLongerFitsTheViewColumnsInvalidates() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            createBaseAndLiveView();
            execute("INSERT INTO base VALUES ('2026-01-01T00:00:01.000000Z', 10, 'base')");
            drainWalQueue();
            // lv stores x as INT, and this definition now computes it as LONG256, which no copier writes into INT.
            installPersistedSql("SELECT ts, x::long256 x, count(*) OVER (PARTITION BY g ORDER BY ts "
                    + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE g = 'base'");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertQuery("SELECT view_status, invalidation_reason FROM live_views() WHERE view_name = 'lv'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            view_status\tinvalidation_reason
                            invalid\tview column type does not match its query, recreate the view [column=x, view=INT, query=LONG256]
                            """);
        });
    }

    private void assertKernelStateMatchesLegacyAndRestoresAcrossEngines(String[] calls, String[] partitions) throws Exception {
        // the same rows folded through legacy's functions and through the kernels leave the same checkpoint state, byte
        // for byte, and either engine's state restores on the other and continues to legacy's rows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x DOUBLE, y DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("""
                    INSERT INTO base SELECT (x * 1_000_000)::TIMESTAMP,
                    CASE WHEN x % 11 = 0 THEN NULL ELSE ('s' || (x % 13))::SYMBOL END,
                    CASE WHEN x % 17 = 0 THEN NULL ELSE x % 701 END,
                    CASE WHEN x % 7 = 0 THEN NULL WHEN x % 19 = 0 THEN -0.0 ELSE (x * 37 % 101) / 4.0 - 10 END,
                    CASE WHEN x % 9 = 0 THEN NULL WHEN x % 10 = 0 THEN 0.0 ELSE (x * 13 % 23) / 2.0 END
                    FROM long_sequence(6_000)""");
            drainWalQueue();
            final String sql = kernelSql(calls, partitions);
            // each opening folds the rows of (bounds[i], bounds[i + 1]], 3_500 of them in the second, over two batches
            final long[] bounds = {0, 900_000_000, 4_400_000_000L, 6_000_000_000L};
            final StringSink folded = new StringSink();
            try (KernelFolding legacy = new KernelFolding(sql, QueryEngine.LEGACY, null);
                 KernelFolding batch = new KernelFolding(sql, QueryEngine.BATCH, null)) {
                Assert.assertNull(legacy.plan.getWindowFactory().getBatchWindow());
                for (int i = 0; i < 2; i++) {
                    final String rows = legacy.fold(bounds[i] + 1, bounds[i + 1]);
                    Assert.assertEquals(rows, batch.fold(bounds[i] + 1, bounds[i + 1]));
                    folded.put(rows);
                    assertSameCheckpointState(legacy, batch);
                }
                try (KernelFolding batchFromLegacy = new KernelFolding(sql, QueryEngine.BATCH, null);
                     KernelFolding legacyFromBatch = new KernelFolding(sql, QueryEngine.LEGACY, null)) {
                    batchFromLegacy.restoreFrom(legacy);
                    legacyFromBatch.restoreFrom(batch);
                    final String rows = legacy.fold(bounds[2] + 1, bounds[3]);
                    Assert.assertEquals(rows, batch.fold(bounds[2] + 1, bounds[3]));
                    Assert.assertEquals(rows, batchFromLegacy.fold(bounds[2] + 1, bounds[3]));
                    Assert.assertEquals(rows, legacyFromBatch.fold(bounds[2] + 1, bounds[3]));
                    folded.put(rows);
                    assertSameCheckpointState(legacy, batch);
                    // a restored map took its partitions in the order of the payload, so it lists them in another order
                    assertSamePartitionStates(legacy, batchFromLegacy);
                    assertSamePartitionStates(legacy, legacyFromBatch);
                }
            }
            // the openings together hold the rows of the window over the whole table; evaluate the
            // full-table reference on LEGACY because kernelSql has multiple PARTITION BY clauses
            // without an outer ORDER BY ts and EMA kernels match Java Math.exp (LEGACY).
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory reference = engine.select(sql, sqlExecutionContext);
                 RecordCursor cursor = reference.getCursor(sqlExecutionContext)) {
                final StringSink expected = new StringSink();
                CursorPrinter.println(cursor, reference.getMetadata(), expected, false, false);
                TestUtils.assertEquals(expected, folded);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private void assertLiveViewKernelRestoresAcrossEngines(QueryEngine first, String[] calls) throws Exception {
        assertLiveViewKernelRestoresAcrossEngines(first, calls, "DOUBLE", "DOUBLE");
    }

    private void assertLiveViewKernelRestoresAcrossEngines(QueryEngine first, String[] calls, String xType, String yType) throws Exception {
        // a checkpoint one engine writes restores on the other with no rebuild (doc 19), through refreshes, the anchor's
        // resets, a restart replay of rows the job had not refreshed and the repair of an out-of-order row
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_PARTITION_COMPACT_THRESHOLD, 10);
        final QueryEngine second = first == QueryEngine.BATCH ? QueryEngine.LEGACY : QueryEngine.BATCH;
        final QueryEngine initial = configuration.getSqlQueryEngine();
        assertMemoryLeak(() -> {
            final AtomicInteger legacyWindowCalls = observeLegacyWindowCalls();
            try {
                selectEngine(first);
                setCurrentMicros(0);
                createKernelBase(xType, yType);
                for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                    execute("CREATE LIVE VIEW rn" + i + " FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, g, k" + kernelCalls(calls, "w", "")
                            + " FROM base WINDOW w AS (" + LIVE_VIEW_KERNEL_PARTITIONS[i] + " ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))");
                }
                final byte[][][] identities = new byte[LIVE_VIEW_KERNEL_VIEWS][][];
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int commit = 0; commit < 4; commit++) {
                        insertKernelRows(commit, xType, yType);
                        driveRefreshToQuiescence(job);
                        assertKernelViews(first, calls, legacyWindowCalls);
                    }
                    for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                        identities[i] = functionIdentities(engine.getLiveViewRegistry().getViewInstance("rn" + i));
                    }
                }
                // applied, but not refreshed before the restart: the restart replays it on the other engine
                insertKernelRows(4, xType, yType);
                drainWalQueue();
                selectEngine(second);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                        final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("rn" + i);
                        Assert.assertTrue("rn" + i, view.isCheckpointRestoreSucceeded());
                        Assert.assertArrayEquals(identities[i], functionIdentities(view));
                    }
                    driveRefreshToQuiescence(job);
                    assertKernelViews(second, calls, legacyWindowCalls);
                    insertKernelRows(5, xType, yType);
                    driveRefreshToQuiescence(job);
                    assertKernelViews(second, calls, legacyWindowCalls);
                    // the repair of each out-of-order row replays from the root of the boundary before it, which the
                    // replay of the repair before froze between two rows of a batch
                    for (int commit = 2; commit <= 3; commit++) {
                        final long[] replayed = kernelViewReplayRows();
                        insertKernelOutOfOrderRow(commit, xType, yType);
                        driveRefreshToQuiescence(job);
                        assertKernelViewsReplayedSince(replayed);
                        assertKernelViews(second, calls, legacyWindowCalls);
                    }
                }
                selectEngine(first);
                restartLiveViews();
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    drainJob(job);
                    for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
                        Assert.assertTrue("rn" + i, engine.getLiveViewRegistry().getViewInstance("rn" + i).isCheckpointRestoreSucceeded());
                    }
                    insertKernelRows(6, xType, yType);
                    driveRefreshToQuiescence(job);
                    assertKernelViews(first, calls, legacyWindowCalls);
                    for (int commit = 4; commit <= 5; commit++) {
                        final long[] replayed = kernelViewReplayRows();
                        insertKernelOutOfOrderRow(commit, xType, yType);
                        driveRefreshToQuiescence(job);
                        assertKernelViewsReplayedSince(replayed);
                        assertKernelViews(first, calls, legacyWindowCalls);
                    }
                }
                // the frontier sweep dropped the k partitions of past days, and moved the state of the others
                Assert.assertTrue(kernelViewSweeps > 0);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                selectEngine(initial);
            }
        });
    }

    private void assertKernelViews(QueryEngine selected, String[] calls, AtomicInteger legacyWindowCalls) throws SqlException {
        kernelViewSweeps += engine.getLiveViewRegistry().getViewInstance("rn1").getAnchorWindow().getCompactionCount();
        for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
            final String name = "rn" + i;
            assertNoRefreshFaults(name);
            final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance(name);
            Assert.assertEquals(name, selected == QueryEngine.BATCH, view.getCompiledPlan().getWindowFactory().getBatchWindow() != null);
            // the anchor resets each key's calls at the start of each day
            TestUtils.assertSqlCursors(engine, sqlExecutionContext,
                    "SELECT ts, g, k" + kernelCalls(calls, "(" + LIVE_VIEW_KERNEL_PARTITIONS[i] + ", timestamp_floor('1d', ts) ORDER BY ts)", "")
                            + " FROM base ORDER BY ts",
                    "SELECT * FROM " + name + " ORDER BY ts", LOG);
        }
        Assert.assertEquals("live view calls on legacy's functions", 0, legacyWindowCalls.get());
    }

    private void assertKernelViewsReplayedSince(long[] replayed) {
        final long[] now = kernelViewReplayRows();
        for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
            Assert.assertTrue("rn" + i + " must repair the out-of-order row", now[i] > replayed[i]);
        }
    }

    // the base rows each view's repairs and replays have read
    private long[] kernelViewReplayRows() {
        final long[] rows = new long[LIVE_VIEW_KERNEL_VIEWS];
        for (int i = 0; i < LIVE_VIEW_KERNEL_VIEWS; i++) {
            final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("rn" + i);
            rows[i] = view.getO3ReplayScanRows() + view.getO3ResumeReplayRows() + view.getO3BoundaryReplayRows();
        }
        return rows;
    }

    private void createKernelBase(String xType, String yType) throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, k LONG, x " + xType + ", y " + yType + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // 600 rows of commit c, in order after the rows of the commits before it, some days starting among them; NULL keys,
    // and k keys of the commit's own, so that the frontier sweep drops the k partitions of the days before
    private void insertKernelRows(int commit, String xType, String yType) throws SqlException {
        execute("INSERT INTO base SELECT ((" + commit + " * 60_000 + x * 97) * 1_000_000)::TIMESTAMP, "
                + "CASE WHEN x % 7 = 0 THEN NULL ELSE ('s' || ((x + " + commit + ") % 5))::SYMBOL END, "
                + "CASE WHEN x % 13 = 0 THEN NULL ELSE " + commit + " * 100 + x * 7 % 61 END, "
                + "(CASE WHEN x % 11 = 0 THEN NULL WHEN x % 17 = 0 THEN -0.0 ELSE (x * 37 % 101) / 4.0 - 10 END)::" + kernelFixtureCast(xType) + ", "
                + "(CASE WHEN x % 9 = 0 THEN NULL WHEN x % 10 = 0 THEN 0.0 ELSE (x * 13 % 23) / 2.0 END)::" + kernelFixtureCast(yType) + " FROM long_sequence(600)");
    }

    // a row half a second after a row of commit c, which an out-of-order commit repairs the views for
    private void insertKernelOutOfOrderRow(int commit, String xType, String yType) throws SqlException {
        execute("INSERT INTO base VALUES (((" + commit + " * 60_000 + 300 * 97) * 1_000_000L + 500_000)::TIMESTAMP, 's1', 7, "
                + (xType.endsWith(",0)") ? "2" : "2.5") + "::" + kernelFixtureCast(xType) + ", "
                + (yType.endsWith(",0)") ? "3" : "3.0") + "::" + kernelFixtureCast(yType) + ")");
    }

    private static String kernelFixtureCast(String type) {
        return type.equals("DATE") || type.equals("TIMESTAMP_NS") ? "LONG::" + type : type;
    }

    private int liveViewLegacyWindowCalls(String sql) throws SqlException {
        final AtomicInteger legacyWindowCalls = observeLegacyWindowCalls();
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

    private AtomicInteger observeLegacyWindowCalls() {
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
        return legacyWindowCalls;
    }

    private void restartLiveViews() {
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
    }

    private void selectEngine(QueryEngine selected) {
        setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, selected == QueryEngine.BATCH ? "batch" : "legacy");
        sqlExecutionContext.setQueryEngine(selected);
    }

    private QueryAssertion assertLiveViewScan(String sql) {
        return assertQuery(sql).noLeakCheck().supportsRandomAccess(sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY);
    }

    private static void assertCheckpointRows(CairoEngine engine, SqlExecutionContext context, String reference, String actual) throws SqlException {
        try (RecordCursorFactory expectedFactory = engine.select(reference, context);
             RecordCursorFactory actualFactory = engine.select(actual, context);
             RecordCursor expected = expectedFactory.getCursor(context);
             RecordCursor result = actualFactory.getCursor(context)) {
            final var metadata = expectedFactory.getMetadata();
            TestUtils.assertEquals(expected, metadata, result, actualFactory.getMetadata(), false);
            // The general cursor comparison allows a tolerance for DOUBLE. A restored accumulator must retain every bit.
            expected.toTop();
            result.toTop();
            while (expected.hasNext()) {
                Assert.assertTrue(result.hasNext());
                for (int col = 0; col < metadata.getColumnCount(); col++) {
                    if (metadata.getColumnType(col) == ColumnType.DOUBLE) {
                        Assert.assertEquals(metadata.getColumnName(col),
                                Double.doubleToRawLongBits(expected.getRecord().getDouble(col)),
                                Double.doubleToRawLongBits(result.getRecord().getDouble(col)));
                    }
                }
            }
            Assert.assertFalse(result.hasNext());
        }
    }

    private static long checkpointDataBytes(LiveViewInstance view) {
        try (Path dir = new Path(); LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration)) {
            dir.of(configuration.getDbRoot()).concat(view.getLiveViewToken()).concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
            store.of(dir);
            return store.getSuperblock().dataBytes;
        }
    }

    private static byte[][] functionIdentities(LiveViewInstance view) {
        final var functions = unwrapWindowFunctions(view);
        final byte[][] identities = new byte[functions.size()][];
        for (int i = 0; i < functions.size(); i++) {
            identities[i] = functions.getQuick(i).checkpointFunctionIdentity().getEncoded().clone();
        }
        return identities;
    }

    private static void assertCreateRejected(SqlExecutionContext context, String sql) throws Exception {
        try {
            engine.execute(sql, context);
            Assert.fail("CREATE must reject catalogue functions without SYSTEM ADMIN");
        } catch (SqlException e) {
            Assert.assertTrue(e.getFlyweightMessage().toString(), Chars.contains(e.getFlyweightMessage(),
                    "catalogue function cannot be used in live view without SYSTEM ADMIN: tables"));
        }
    }

    private static void createBaseAndLiveView() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS "
                + "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts "
                + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE g = 'base'");
    }

    // {heap bytes, native allocations} of the rows of a fold of [lo, hi], once its opening has opened its cursors
    private static long[] allocationsOfFold(KernelFolding folding, com.sun.management.ThreadMXBean bean, long lo, long hi, long expectedRows)
            throws SqlException {
        try (RecordCursor base = openRange(folding.plan, folding.context, lo, hi);
             RecordCursor window = folding.plan.getWindowFactory().getIncrementalCursor(folding.plan.wrapWindowInput(base, folding.context), folding.context)) {
            final RecordCursor out = folding.plan.wrapWindowOutput(window, folding.context);
            final long nativeBefore = Unsafe.getMallocCount();
            final long heapBefore = bean.getCurrentThreadAllocatedBytes();
            long rows = 0;
            while (out.hasNext()) {
                rows++;
            }
            final long heapBytes = bean.getCurrentThreadAllocatedBytes() - heapBefore;
            Assert.assertEquals(expectedRows, rows);
            return new long[]{heapBytes, Unsafe.getMallocCount() - nativeBefore};
        }
    }

    // the job's clear of the window state, which a refresh that failed after the state advanced ends with
    private static void clearState(KernelFolding folding) {
        final ObjList<WindowFunction> functions = folding.plan.getWindowFactory().getWindowFunctions();
        for (int i = 0; i < functions.size(); i++) {
            functions.getQuick(i).toTop();
        }
    }

    // calls over the window over, named c<call><suffix>
    private static String kernelCalls(String[] calls, String over, String suffix) {
        final StringBuilder sql = new StringBuilder();
        for (int i = 0; i < calls.length; i++) {
            sql.append(", ").append(calls[i]).append(" OVER ").append(over).append(" c").append(i).append(suffix);
        }
        return sql.toString();
    }

    private static String[] runningExtrema(String date, String timestamp, String decimal128, String decimal256) {
        return new String[]{
                "max(" + date + ")", "min(" + timestamp + ")", "max((" + timestamp + ")::TIMESTAMP_NS)",
                "min(x::DECIMAL(2,0))", "max(x::DECIMAL(4,1))", "min(x::DECIMAL(9,2))", "max(x::DECIMAL(18,2))",
                "min(" + decimal128 + ")", "max(" + decimal256 + ")"
        };
    }

    // a live view's SELECT of calls over each of partitions, ordered by the designated timestamp
    private static String kernelSql(String[] calls, String... partitions) {
        final StringBuilder sql = new StringBuilder("SELECT ts, g, k");
        for (int i = 0; i < partitions.length; i++) {
            sql.append(kernelCalls(calls, "(" + partitions[i] + " ORDER BY ts)", "_" + i));
        }
        return sql.append(" FROM base").toString();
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

    private static String assertSameFoldCastError(KernelFolding legacy, KernelFolding batch, long lo, long hi) {
        final ImplicitCastException expected = Assert.assertThrows(ImplicitCastException.class, () -> legacy.fold(lo, hi));
        final String message = expected.getFlyweightMessage().toString();
        final int position = expected.getPosition();
        final ImplicitCastException actual = Assert.assertThrows(ImplicitCastException.class, () -> batch.fold(lo, hi));
        TestUtils.assertEquals(message, actual.getFlyweightMessage());
        Assert.assertEquals(position, actual.getPosition());
        return message;
    }

    private static void assertSamePartitionStates(KernelFolding expected, KernelFolding actual) {
        final ObjList<WindowFunction> expectedFunctions = expected.plan.getWindowFactory().getWindowFunctions();
        final ObjList<WindowFunction> actualFunctions = actual.plan.getWindowFactory().getWindowFunctions();
        Assert.assertEquals(expectedFunctions.size(), actualFunctions.size());
        for (int i = 0; i < expectedFunctions.size(); i++) {
            Assert.assertEquals("function " + i, partitionStates(expectedFunctions.getQuick(i)), partitionStates(actualFunctions.getQuick(i)));
        }
    }

    // the payload of the function's checkpoint state, LiveViewFunctionSnapshot's layout, with its partitions sorted by
    // their bytes: the header, then a line of the key and state page bytes of each partition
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

    // Installs the SQL an older release would have persisted for lv, keeping the CREATE-time
    // metadata/dependencies, then rebuilds the registry from _lv just as startup does.
    private static void installPersistedSql(String sql) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        final LiveViewDefinition current = instance.getDefinition();
        final LiveViewDefinition legacy = new LiveViewDefinition(
                current.getViewName(), sql, current.getBaseTableName(), current.getBaseTableToken(),
                current.getBaseTimestampType(), current.getFlushEveryInterval(), current.getFlushEveryIntervalUnit(),
                current.getInMemoryInterval(), current.getInMemoryIntervalUnit(), current.getPartitionBy(),
                current.getViewLowerBoundTimestamp(), current.getStartFromKind(), current.getAnchorSpec(),
                current.getDependencyColumnNames(), current.getDependencyColumnTypes(), current.getMetadata()
        );
        final TableToken token = instance.getLiveViewToken();
        try (Path path = new Path();
             BlockFileWriter writer = new BlockFileWriter(engine.getConfiguration().getFilesFacade(),
                     engine.getConfiguration().getCommitMode())) {
            path.of(engine.getConfiguration().getDbRoot()).concat(token)
                    .concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME);
            writer.of(path.$());
            LiveViewDefinition.append(legacy, writer);
        }
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
    }

    /**
     * A live view's window compiled on one engine, whose openings fold ranges of the base table into the state of its
     * window functions, as the refresh job's openings do.
     */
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

        // the rows of the window over the base rows of [lo, hi], their designated timestamps
        private String fold(long lo, long hi) throws SqlException {
            try (RecordCursor base = openRange(plan, context, lo, hi);
                 RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, context), context)) {
                final StringSink rows = new StringSink();
                CursorPrinter.println(plan.wrapWindowOutput(window, context), factory.getMetadata(), rows, false, false);
                return rows.toString();
            }
        }

        // the memory the view's tracker holds once an opening over the base rows of [lo, hi] reads its first row
        private long usedWhileFolding(long lo, long hi) throws SqlException {
            try (RecordCursor base = openRange(plan, context, lo, hi);
                 RecordCursor window = plan.getWindowFactory().getIncrementalCursor(plan.wrapWindowInput(base, context), context)) {
                final RecordCursor out = plan.wrapWindowOutput(window, context);
                Assert.assertTrue(out.hasNext());
                return context.getMemoryTracker().getUsed();
            }
        }

        // puts the state of the window functions of other in place of this window's
        private void restoreFrom(KernelFolding other) {
            restoreFrom(other, false);
        }

        private void restoreFrom(KernelFolding other, boolean reverse) {
            final ObjList<WindowFunction> functions = plan.getWindowFactory().getWindowFunctions();
            final ObjList<WindowFunction> others = other.plan.getWindowFactory().getWindowFunctions();
            plan.getWindowFactory().openForLiveViewRestore(context);
            try (MemoryCARW payload = Vm.getCARWInstance(65_536, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                for (int index = 0, n = functions.size(); index < n; index++) {
                    final int i = reverse ? n - index - 1 : index;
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

    /**
     * A live view's memory tracker with a limit the test moves, backed by its own native block as a pooled tracker is.
     */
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
}
