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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.RecordFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.cutlass.pgwire.BasePGTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive integration suite for parallel subquery, CTE, non-table-scan, and multi-step {@code SPLICE JOIN}
 * ({@code SpliceStore} + {@code StoreSlices} + generalized {@code TimeRanges.RangeSide} + mandatory 1-thread
 * zero-tax fast path and tight-{@code MemoryTracker} streaming fallback).
 */
public class BatchSubquerySpliceTest extends BasePGTest {

    @Test(timeout = 120_000)
    public void testTableAndSubquerySpliceCombinationsAndExplain() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);

        final WorkerCheck check = (engine, compiler, context, runtime, workers) -> {
            engine.execute("DROP TABLE IF EXISTS a", context);
            engine.execute("DROP TABLE IF EXISTS b", context);
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT
                            x::INT id,
                            ('k' || (x % 17))::SYMBOL sym,
                            ('vc_' || (x % 23))::VARCHAR vc,
                            (x % 11)::INT ki,
                            (x * 3)::LONG v,
                            ('2024-01-01'::TIMESTAMP + (x / 2) * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE b AS (
                        SELECT
                            x::INT id,
                            ('k' || ((x + 5) % 17))::SYMBOL sym,
                            ('vc_' || ((x + 3) % 23))::VARCHAR vc,
                            (x % 11)::LONG kl,
                            (x * 7)::LONG w,
                            ('2024-01-01'::TIMESTAMP + (x / 3) * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(9_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Precompute exact independent plain-Java reference outputs for all 9 combinations.
            final long t2024 = parseMicros("2024-01-01");
            final SpliceRow[] aBySym = new SpliceRow[8_000];
            final List<SpliceRow> aMod3ByVc = new ArrayList<>();
            final List<SpliceRow> aGt10 = new ArrayList<>();
            final SpliceRow[] aComp = new SpliceRow[8_000];
            final SpliceRow[] aLe6k = new SpliceRow[6_000];
            final List<SpliceRow> aOdd = new ArrayList<>();
            final SpliceRow[] aShared = new SpliceRow[5_000];
            final List<SpliceRow> aUnion = new ArrayList<>();
            final long[] aSampleSum = new long[401];
            for (int x = 1; x <= 8_000; x++) {
                final long ts = t2024 + (x / 2L) * 1_000_000L;
                final String sym = "k" + (x % 17);
                final String vc = "vc_" + (x % 23);
                final long v = x * 3L;
                aBySym[x - 1] = new SpliceRow(x, sym, ts, v, sym, vc, 0);
                if (x % 3 != 0) {
                    aMod3ByVc.add(new SpliceRow(x, vc, ts, v + 5L, vc, null, 0));
                }
                if (x > 10) {
                    aGt10.add(new SpliceRow(x, "", ts, v * 2L, null, null, 0));
                }
                final String cs = "dyn_" + ((x % 11) % 9);
                final String vcx = vc + "_x";
                aComp[x - 1] = new SpliceRow(x, cs + "\0" + vcx, ts, v, cs, vcx, 0);
                if (x <= 6_000) {
                    aLe6k[x - 1] = new SpliceRow(x, sym, ts, v + 1L, sym, null, 0);
                }
                if (x % 2 == 1) {
                    aOdd.add(new SpliceRow(x, sym, ts, v + 2L, null, null, 0));
                }
                if (x <= 5_000) {
                    aShared[x - 1] = new SpliceRow(x, sym, ts, v + 10L, null, null, 0);
                }
                if (x <= 3_000) {
                    aUnion.add(new SpliceRow(x, sym, ts, v, null, null, 0));
                } else if (x > 5_000) {
                    aUnion.add(new SpliceRow(x, sym, ts, v + 1L, null, null, 0));
                }
                aSampleSum[(x / 2) / 10] += v;
            }
            final SpliceRow[] aSample = new SpliceRow[401];
            for (int bi = 0; bi <= 400; bi++) {
                aSample[bi] = new SpliceRow(bi, "", t2024 + bi * 10_000_000L, aSampleSum[bi], null, null, 0);
            }

            final SpliceRow[] bByVc = new SpliceRow[9_000];
            final List<SpliceRow> bEvenBySym = new ArrayList<>();
            final List<SpliceRow> bGt20 = new ArrayList<>();
            final SpliceRow[] bComp = new SpliceRow[9_000];
            final SpliceRow[] bLe6k = new SpliceRow[6_000];
            final List<SpliceRow> bEvenW3 = new ArrayList<>();
            final SpliceRow[] bPlus2 = new SpliceRow[9_000];
            final long[] bSampleSum = new long[201];
            for (int x = 1; x <= 9_000; x++) {
                final long ts = t2024 + (x / 3L) * 1_000_000L;
                final String sym = "k" + ((x + 5) % 17);
                final String vc = "vc_" + ((x + 3) % 23);
                final long w = x * 7L;
                bByVc[x - 1] = new SpliceRow(x, vc, ts, w, vc, null, 0);
                if (x % 2 == 0) {
                    bEvenBySym.add(new SpliceRow(x, sym, ts, w + 1L, sym, null, 0));
                    bEvenW3.add(new SpliceRow(x, sym, ts, w + 3L, null, null, 0));
                }
                if (x > 20) {
                    bGt20.add(new SpliceRow(x, "", ts, w * 3L, null, null, 0));
                }
                final String cs = "dyn_" + ((x % 11) % 9);
                final String vcx = vc + "_x";
                bComp[x - 1] = new SpliceRow(x, cs + "\0" + vcx, ts, w, cs, vcx, 0);
                if (x <= 6_000) {
                    bLe6k[x - 1] = new SpliceRow(x, sym, ts, w + 1L, sym, null, 0);
                }
                bPlus2[x - 1] = new SpliceRow(x, sym, ts, w + 2L, null, null, 0);
                bSampleSum[(x / 3) / 15] += w;
            }
            final SpliceRow[] bSample = new SpliceRow[201];
            for (int bi = 0; bi <= 200; bi++) {
                bSample[bi] = new SpliceRow(bi, "", t2024 + bi * 15_000_000L, bSampleSum[bi], null, null, 0);
            }

            final String expTableSpliceSubq = formatSpliceIdStrIdVal("id\tsym\tsid\tw\n", aBySym, bEvenBySym.toArray(new SpliceRow[0]));
            final String expSubqSpliceTable = formatSpliceIdStrIdVal("id\tvc\tbid\tw\n", aMod3ByVc.toArray(new SpliceRow[0]), bByVc);

            // 1) table SPLICE subquery: table side stays Table Scan (0 Splice Build on left), right has Splice Build
            final String tableSpliceSubq = """
                    SELECT a.id, a.sym, s.id sid, s.w
                    FROM a SPLICE JOIN (SELECT id, sym, w + 1 w, ts FROM b WHERE id % 2 = 0) s ON (sym)""";
            if (workers > 1) {
                final String plan = explainBatch(compiler, context, tableSpliceSubq);
                assertPlanLine(plan, "Splice Join", workers);
                TestUtils.assertContains(plan, "joins time ranges in parallel");
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Build", workers));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Table Scan", workers));
            }
            assertBatchMatchesExpected(compiler, context, tableSpliceSubq, expTableSpliceSubq);

            // 2) subquery SPLICE table: left has Splice Build, right stays Table Scan (0 Splice Build on right)
            final String subqSpliceTable = """
                    SELECT l.id, l.vc, b.id bid, b.w
                    FROM (SELECT id, vc || '' vc, v + 5 v, ts FROM a WHERE id % 3 <> 0) l SPLICE JOIN b ON (vc)""";
            if (workers > 1) {
                final String plan = explainBatch(compiler, context, subqSpliceTable);
                assertPlanLine(plan, "Splice Join", workers);
                TestUtils.assertContains(plan, "joins time ranges in parallel");
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Build", workers));
            }
            assertBatchMatchesExpected(compiler, context, subqSpliceTable, expSubqSpliceTable);

            // 3) subquery SPLICE subquery (unkeyed, composite keyed, and INT-vs-LONG key cast)
            final String[] subqSubqQueries = {
                    // Unkeyed
                    """
                    SELECT l.id, l.v, r.id rid, r.w
                    FROM (SELECT id, v * 2 v, ts FROM a WHERE id > 10) l
                    SPLICE JOIN (SELECT id, w * 3 w, ts FROM b WHERE id > 20) r""",
                    // Computed SYMBOL + VARCHAR composite key
                    """
                    SELECT l.id, l.cs, l.vc, r.id rid, r.w
                    FROM (SELECT id, ('dyn_' || (ki % 9))::SYMBOL cs, vc || '_x' vc, ts FROM a) l
                    SPLICE JOIN (SELECT id, ('dyn_' || (kl % 9))::SYMBOL cs, vc || '_x' vc, w, ts FROM b) r ON (cs, vc)""",
                    // Cross-type SYMBOL = VARCHAR key match (exercises InputProjection on left BuildSide!)
                    """
                    SELECT l.id, l.sym, r.id rid, r.ks
                    FROM (SELECT id, sym, v + 1 v, ts FROM a WHERE id <= 6_000) l
                    SPLICE JOIN (SELECT id, sym::VARCHAR ks, w + 1 w, ts FROM b WHERE id <= 6_000) r ON l.sym = r.ks""",
                    // CTE SPLICE CTE (two distinct CTEs)
                    """
                    WITH ca AS (SELECT id, sym, v + 2 v, ts FROM a WHERE id % 2 = 1),
                         cb AS (SELECT id, sym, w + 3 w, ts FROM b WHERE id % 2 = 0)
                    SELECT ca.id, ca.v, cb.id bid, cb.w FROM ca SPLICE JOIN cb ON (sym)""",
                    // Shared CTE referenced on BOTH sides of SPLICE JOIN
                    """
                    WITH shared AS (SELECT id, sym, v + 10 v, ts FROM a WHERE id <= 5_000)
                    SELECT l.id, l.v, r.id rid, r.v rv FROM shared l SPLICE JOIN shared r ON (sym)""",
                    // SAMPLE BY inputs on both sides
                    """
                    SELECT l.ts, l.s, r.ts rts, r.s rs
                    FROM (SELECT ts, sum(v) s FROM a SAMPLE BY 10s) l
                    SPLICE JOIN (SELECT ts, sum(w) s FROM b SAMPLE BY 15s) r""",
                    // UNION ALL sorted via TIMESTAMP(ts)
                    """
                    SELECT l.id, l.v, r.id rid, r.w
                    FROM (((SELECT id, sym, v, ts FROM a WHERE id <= 3_000
                            UNION ALL
                            SELECT id, sym, v + 1 v, ts FROM a WHERE id > 5_000) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (SELECT id, sym, w + 2 w, ts FROM b) r ON (sym)""",
            };
            final String[] subqSubqExpected = {
                    formatSpliceIdValIdVal("id\tv\trid\tw\n", aGt10.toArray(new SpliceRow[0]), bGt20.toArray(new SpliceRow[0])),
                    formatSpliceComp("id\tcs\tvc\trid\tw\n", aComp, bComp),
                    formatSpliceIdStrIdStr("id\tsym\trid\tks\n", aLe6k, bLe6k),
                    formatSpliceIdValIdVal("id\tv\tbid\tw\n", aOdd.toArray(new SpliceRow[0]), bEvenW3.toArray(new SpliceRow[0])),
                    formatSpliceIdValIdVal("id\tv\trid\trv\n", aShared, aShared),
                    formatSpliceTsValTsVal("ts\ts\trts\trs\n", aSample, bSample),
                    formatSpliceIdValIdVal("id\tv\trid\tw\n", aUnion.toArray(new SpliceRow[0]), bPlus2),
            };
            for (int i = 0; i < subqSubqQueries.length; i++) {
                final String sql = subqSubqQueries[i];
                if (workers > 1) {
                    final String plan = explainBatch(compiler, context, sql);
                    assertPlanLine(plan, "Splice Join", workers);
                    TestUtils.assertContains(plan, "joins time ranges in parallel");
                    Assert.assertTrue(sql + "\n" + plan, plan.contains("Splice Build"));
                }
                assertBatchMatchesExpected(compiler, context, sql, subqSubqExpected[i]);
            }

            // Convert some partitions to Parquet and re-verify mixed native+Parquet subquery SPLICE
            engine.execute("ALTER TABLE a CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01T01'", context);
            engine.execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T01'", context);
            assertBatchMatchesExpected(compiler, context, tableSpliceSubq, expTableSpliceSubq);
            assertBatchMatchesExpected(compiler, context, subqSpliceTable, expSubqSpliceTable);
            assertBatchMatchesExpected(compiler, context, subqSubqQueries[1], subqSubqExpected[1]);
        };

        // Test across 0 (single-thread), 1, 4, and 8 workers!
        assertOnWorkers(0, check);
        assertOnWorkers(1, check);
        assertOnWorkers(4, check);
        assertOnWorkers(8, check);
    }

    @Test(timeout = 120_000)
    public void testMultiStepSplicePositionGreaterThanOneAndChainedSplice() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT x::INT id, (x % 13)::INT k, ('s' || (x % 7))::SYMBOL s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE dim AS (
                        SELECT x::INT k, (x * 100)::LONG factor FROM long_sequence(13)
                    )""", context);
            engine.execute("""
                    CREATE TABLE b AS (
                        SELECT x::INT bid, ('s' || ((x + 2) % 7))::SYMBOL s, (x * 5)::LONG bv,
                               ('2024-01-01'::TIMESTAMP + x * 1_500_000)::TIMESTAMP ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE c AS (
                        SELECT x::INT cid, ('s' || ((x + 4) % 7))::SYMBOL s, (x * 9)::LONG cv,
                               ('2024-01-01'::TIMESTAMP + x * 2_000_000)::TIMESTAMP ts
                        FROM long_sequence(3_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String[] multiStepQueries = {
                    // position == 2: (a JOIN dim) SPLICE JOIN c
                    """
                    SELECT a.id, dim.factor, c.cid, c.cv
                    FROM a JOIN dim ON a.k = dim.k
                    SPLICE JOIN c ON (s)""",
                    // position == 2: (a LEFT JOIN dim) SPLICE JOIN c
                    """
                    SELECT a.id, dim.factor, c.cid, c.cv
                    FROM a LEFT JOIN dim ON a.k = dim.k AND dim.factor > 300
                    SPLICE JOIN c ON (s)""",
                    // position == 2: (a ASOF JOIN b) SPLICE JOIN c
                    """
                    SELECT a.id, b.bv, c.cid, c.cv
                    FROM a ASOF JOIN b ON (s)
                    SPLICE JOIN c ON (s)""",
                    // multi-step BEFORE and AFTER SPLICE: (a JOIN dim) SPLICE JOIN c JOIN dim2
                    """
                    SELECT a.id, dim.factor, c.cid, d2.factor f2
                    FROM a JOIN dim ON a.k = dim.k
                    SPLICE JOIN c ON (s)
                    JOIN dim d2 ON a.k = d2.k""",
                    // chained SPLICE -> SPLICE via true monotonic event timestamp TIMESTAMP(ts)
                    """
                    SELECT ab.id, ab.bv, c.cid, c.cv
                    FROM ((SELECT a.id, coalesce(a.s, b.s) s, b.bv,
                                  CASE WHEN a.ts IS NULL THEN b.ts WHEN b.ts IS NULL THEN a.ts WHEN a.ts >= b.ts THEN a.ts ELSE b.ts END ts
                           FROM a SPLICE JOIN b ON (s)) TIMESTAMP(ts)) ab
                    SPLICE JOIN c ON (s)""",
                    // Unordered global aggregation over multi-step SPLICE
                    """
                    SELECT count(), sum(a.id), sum(dim.factor), sum(c.cv)
                    FROM a JOIN dim ON a.k = dim.k
                    SPLICE JOIN c ON (s)""",
            };
            final long t2024 = parseMicros("2024-01-01");
            final SpliceRow[] aAll = new SpliceRow[6_000];
            final List<SpliceRow> aJoinDim = new ArrayList<>();
            final SpliceRow[] aLeftDim = new SpliceRow[6_000];
            for (int x = 1; x <= 6_000; x++) {
                final int k = x % 13;
                final String s = "s" + (x % 7);
                final long ts = t2024 + x * 1_000_000L;
                aAll[x - 1] = new SpliceRow(x, s, ts, 0L, null, null, k);
                if (k >= 1) {
                    aJoinDim.add(new SpliceRow(x, s, ts, k * 100L, null, null, k));
                }
                aLeftDim[x - 1] = new SpliceRow(x, s, ts, k > 3 ? k * 100L : Numbers.LONG_NULL, null, null, k);
            }
            final SpliceRow[] bRows = new SpliceRow[4_000];
            for (int x = 1; x <= 4_000; x++) {
                bRows[x - 1] = new SpliceRow(x, "s" + ((x + 2) % 7), t2024 + x * 1_500_000L, x * 5L, null, null, 0);
            }
            final SpliceRow[] cRows = new SpliceRow[3_500];
            for (int x = 1; x <= 3_500; x++) {
                cRows[x - 1] = new SpliceRow(x, "s" + ((x + 4) % 7), t2024 + x * 2_000_000L, x * 9L, null, null, 0);
            }
            final SpliceRow[] aJoinDimArr = aJoinDim.toArray(new SpliceRow[0]);
            // a ASOF JOIN b ON (s)
            final SpliceRow[] aAsofB = new SpliceRow[6_000];
            final Map<String, Long> latestBv = new HashMap<>();
            int bPos = 0;
            for (int i = 0; i < 6_000; i++) {
                while (bPos < bRows.length && bRows[bPos].ts <= aAll[i].ts) {
                    latestBv.put(bRows[bPos].key, bRows[bPos].val);
                    bPos++;
                }
                final long bv = latestBv.getOrDefault(aAll[i].key, Numbers.LONG_NULL);
                aAsofB[i] = new SpliceRow(aAll[i].id, aAll[i].key, aAll[i].ts, bv, null, null, 0);
            }
            // (a JOIN dim) SPLICE c JOIN dim d2 ON a.k = d2.k (drops rows with NULL left!)
            final StringSink q3Sink = new StringSink();
            q3Sink.put("id\tfactor\tcid\tf2\n");
            final long[] q5Stats = new long[4]; // count, sum(a.id), sum(dim.factor), sum(c.cv)
            final boolean[] q5Has = new boolean[3];
            runSplice(aJoinDimArr, cRows, (li, ri) -> {
                q5Stats[0]++;
                if (li >= 0) {
                    final SpliceRow l = aJoinDimArr[li];
                    q5Stats[1] += l.id;
                    q5Stats[2] += l.val;
                    q5Has[0] = true;
                    q5Has[1] = true;
                    q3Sink.put(l.id).put('\t').put(l.val).put('\t')
                            .put(ri >= 0 ? cRows[ri].id : Numbers.INT_NULL).put('\t')
                            .put(l.val).put('\n');
                }
                if (ri >= 0) {
                    q5Stats[3] += cRows[ri].val;
                    q5Has[2] = true;
                }
            });
            // Chained (a SPLICE b ON s) -> ab -> ab SPLICE c ON s
            final List<SpliceRow> abList = new ArrayList<>();
            runSplice(aAll, bRows, (li, ri) -> {
                final int id = li >= 0 ? aAll[li].id : Numbers.INT_NULL;
                final String s = li >= 0 ? aAll[li].key : bRows[ri].key;
                final long bv = ri >= 0 ? bRows[ri].val : Numbers.LONG_NULL;
                final long ts;
                if (li < 0) {
                    ts = bRows[ri].ts;
                } else if (ri < 0) {
                    ts = aAll[li].ts;
                } else {
                    ts = Math.max(aAll[li].ts, bRows[ri].ts);
                }
                abList.add(new SpliceRow(id, s, ts, bv, null, null, 0));
            });
            final StringSink q5Sink = new StringSink();
            q5Sink.put("count\tsum\tsum1\tsum2\n")
                    .put(q5Stats[0]).put('\t')
                    .put(q5Has[0] ? q5Stats[1] : Numbers.LONG_NULL).put('\t')
                    .put(q5Has[1] ? q5Stats[2] : Numbers.LONG_NULL).put('\t')
                    .put(q5Has[2] ? q5Stats[3] : Numbers.LONG_NULL).put('\n');

            final String[] multiStepExpected = {
                    formatSpliceIdValIdVal("id\tfactor\tcid\tcv\n", aJoinDimArr, cRows),
                    formatSpliceIdValIdVal("id\tfactor\tcid\tcv\n", aLeftDim, cRows),
                    formatSpliceIdValIdVal("id\tbv\tcid\tcv\n", aAsofB, cRows),
                    q3Sink.toString(),
                    formatSpliceIdValIdVal("id\tbv\tcid\tcv\n", abList.toArray(new SpliceRow[0]), cRows),
                    q5Sink.toString(),
            };
            for (int i = 0; i < multiStepQueries.length; i++) {
                final String sql = multiStepQueries[i];
                final String plan = explainBatch(compiler, context, sql);
                final int expectedSplices = i == 4 ? 2 : 1;
                Assert.assertEquals(sql + "\n" + plan, expectedSplices, countPlanLines(plan, "Splice Join", 4));
                TestUtils.assertContains(sql + "\n" + plan, plan, "joins time ranges in parallel");
                Assert.assertTrue(sql + "\n" + plan, plan.contains("Splice Build"));
                assertBatchMatchesExpected(compiler, context, sql, multiStepExpected[i]);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testTieBoundariesMixedPrecisionNullTimestampsAndSpecialPayloads() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 16);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            // 1) Heavy tie-boundary stress: 1,200 identical timestamps right in the middle of both sides!
            engine.execute("""
                    CREATE TABLE ties_l AS (
                        SELECT
                            x::INT id,
                            ('k' || (x % 5))::SYMBOL k,
                            rpad('L' || x, ((x % 40) + 4)::INT, 'a')::VARCHAR vc,
                            ('str_' || (x % 13))::STRING st,
                            rnd_bin(4, 16, 5) bin,
                            CASE
                                WHEN x <= 500 THEN ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP
                                WHEN x <= 1_700 THEN '2024-01-02T00:00:00.000000Z'::TIMESTAMP
                                ELSE ('2024-01-03'::TIMESTAMP + x * 1_000)::TIMESTAMP
                            END ts
                        FROM long_sequence(2_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE ties_r AS (
                        SELECT
                            x::INT id,
                            ('k' || ((x + 2) % 5))::SYMBOL k,
                            rpad('R' || x, ((x % 35) + 3)::INT, 'z')::VARCHAR vc,
                            ('rstr_' || (x % 11))::STRING st,
                            rnd_bin(4, 16, 5) bin,
                            CASE
                                WHEN x <= 400 THEN ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP
                                WHEN x <= 1_600 THEN '2024-01-02T00:00:00.000000Z'::TIMESTAMP
                                ELSE ('2024-01-03'::TIMESTAMP + x * 1_000)::TIMESTAMP
                            END ts
                        FROM long_sequence(2_400)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String tieSql = """
                    SELECT l.id, l.k, l.vc, l.st, l.bin, r.id rid, r.vc rvc, r.st rst, r.bin rbin
                    FROM (SELECT id, k, vc || '' vc, st, bin, ts FROM ties_l) l
                    SPLICE JOIN (SELECT id, k, vc || '' vc, st, bin, ts FROM ties_r) r ON (k)""";
            final String tiePlan = explainBatch(compiler, context, tieSql);
            assertPlanLine(tiePlan, "Splice Join", 4);
            // Verify full output (including rnd_bin columns) against 1-thread streaming BATCH,
            // AND verify all deterministic columns against independent plain-Java SpliceRef.
            final String tieActual = assertParallelMatchesSerial(engine, compiler, context, tieSql);
            final long tJan1 = parseMicros("2024-01-01");
            final long tJan2 = parseMicros("2024-01-02");
            final long tJan3 = parseMicros("2024-01-03");
            final SpliceRow[] tiesL = new SpliceRow[2_500];
            for (int x = 1; x <= 2_500; x++) {
                final long ts = x <= 500 ? tJan1 + x * 1_000L : x <= 1_700 ? tJan2 : tJan3 + x * 1_000L;
                tiesL[x - 1] = new SpliceRow(x, "k" + (x % 5), ts, 0L, rpad("L" + x, (x % 40) + 4, 'a'), "str_" + (x % 13), 0);
            }
            final SpliceRow[] tiesR = new SpliceRow[2_400];
            for (int x = 1; x <= 2_400; x++) {
                final long ts = x <= 400 ? tJan1 + x * 1_000L : x <= 1_600 ? tJan2 : tJan3 + x * 1_000L;
                tiesR[x - 1] = new SpliceRow(x, "k" + ((x + 2) % 5), ts, 0L, rpad("R" + x, (x % 35) + 3, 'z'), "rstr_" + (x % 11), 0);
            }
            final StringSink tieDetExp = new StringSink();
            tieDetExp.put("id\tk\tvc\tst\trid\trvc\trst\n");
            runSplice(tiesL, tiesR, (li, ri) -> {
                if (li >= 0) {
                    tieDetExp.put(tiesL[li].id).put('\t').put(tiesL[li].key).put('\t').put(tiesL[li].s1).put('\t').put(tiesL[li].s2);
                } else {
                    tieDetExp.put(Numbers.INT_NULL).put("\t\t\t");
                }
                tieDetExp.put('\t');
                if (ri >= 0) {
                    tieDetExp.put(tiesR[ri].id).put('\t').put(tiesR[ri].s1).put('\t').put(tiesR[ri].s2);
                } else {
                    tieDetExp.put(Numbers.INT_NULL).put("\t\t");
                }
                tieDetExp.put('\n');
            });
            TestUtils.assertEquals("tieSql deterministic columns", tieDetExp, stripColumns(tieActual, 4, 8));

            // 2) Mixed TIMESTAMP (micros) + TIMESTAMP_NS (nanos) in BOTH directions, plus pre-1970 subquery timestamps!
            engine.execute("""
                    CREATE TABLE pre_us AS (
                        SELECT
                            x::INT id,
                            ('m' || (x % 7))::SYMBOL k,
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 10_000)::TIMESTAMP ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE pre_ns AS (
                        SELECT
                            x::INT id,
                            ('m' || ((x + 1) % 7))::SYMBOL k,
                            (('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 10_000)::TIMESTAMP_NS + (x % 1000)) ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String[] mixedQueries = {
                    """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (SELECT id, k, ts FROM pre_us WHERE id > 0) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM pre_ns) r ON (k)""",
                    """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (SELECT id + 1 id, k, ts FROM pre_ns) l
                    SPLICE JOIN (SELECT id, k, ts FROM pre_us WHERE id > 0) r ON (k)""",
                    // Mixed with table side + subquery side
                    """
                    SELECT pre_us.id, pre_us.ts, r.id rid, r.ts rts
                    FROM pre_us
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM pre_ns) r ON (k)""",
                    // Pre-1970 negative mixed-precision timestamps (exercises negative snapBorder rounding!)
                    """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (((SELECT x::INT id, ('m' || (x % 7))::SYMBOL k,
                                   ('1969-12-31T23:59:50.000000Z'::TIMESTAMP + x * 10_000)::TIMESTAMP ts
                            FROM long_sequence(3_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (((SELECT x::INT id, ('m' || ((x + 1) % 7))::SYMBOL k,
                                          (('1969-12-31T23:59:50.000000Z'::TIMESTAMP + x * 10_000)::TIMESTAMP_NS + (x % 1000)) ts
                                   FROM long_sequence(3_000)) ORDER BY ts) TIMESTAMP(ts)) r ON (k)""",
                    // Leading NULL timestamps on subquery side(s)
                    """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (((SELECT x::INT id, ('k' || (x % 3))::SYMBOL k,
                                   CASE WHEN x <= 20 THEN NULL::TIMESTAMP ELSE ('2024-01-01'::TIMESTAMP + x * 1_000) END ts
                            FROM long_sequence(3_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (((SELECT x::INT id, ('k' || (x % 3))::SYMBOL k,
                                          CASE WHEN x <= 15 THEN NULL::TIMESTAMP ELSE ('2024-01-01'::TIMESTAMP + x * 1_200) END ts
                                   FROM long_sequence(3_000)) ORDER BY ts) TIMESTAMP(ts)) r ON (k)""",
            };
            final SpliceRow[] preUsRows = new SpliceRow[3_000];
            final SpliceRow[] preNsRows = new SpliceRow[3_000];
            final SpliceRow[] pre1970Us = new SpliceRow[3_000];
            final SpliceRow[] pre1970Ns = new SpliceRow[3_000];
            final SpliceRow[] nullTsL = new SpliceRow[3_000];
            final SpliceRow[] nullTsR = new SpliceRow[3_000];
            final long t1969 = parseMicros("1969-12-31T23:59:50.000000Z");
            for (int x = 1; x <= 3_000; x++) {
                final long us2024 = tJan1 + x * 10_000L;
                preUsRows[x - 1] = new SpliceRow(x, "m" + (x % 7), us2024 * 1_000L, us2024, null, null, 0);
                final long ns2024 = us2024 * 1_000L + (x % 1_000);
                preNsRows[x - 1] = new SpliceRow(x + 1, "m" + ((x + 1) % 7), ns2024, ns2024, null, null, 0);
                final long us1969 = t1969 + x * 10_000L;
                pre1970Us[x - 1] = new SpliceRow(x, "m" + (x % 7), us1969 * 1_000L, us1969, null, null, 0);
                final long ns1969 = us1969 * 1_000L + (x % 1_000);
                pre1970Ns[x - 1] = new SpliceRow(x, "m" + ((x + 1) % 7), ns1969, ns1969, null, null, 0);
                final long nlTs = x <= 20 ? Numbers.LONG_NULL : tJan1 + x * 1_000L;
                nullTsL[x - 1] = new SpliceRow(x, "k" + (x % 3), nlTs, nlTs, null, null, 0);
                final long nrTs = x <= 15 ? Numbers.LONG_NULL : tJan1 + x * 1_200L;
                nullTsR[x - 1] = new SpliceRow(x, "k" + (x % 3), nrTs, nrTs, null, null, 0);
            }
            final String expUsNs = formatSpliceIdTsIdTs(preUsRows, false, preNsRows, true);
            final String[] mixedExpected = {
                    expUsNs,
                    formatSpliceIdTsIdTs(preNsRows, true, preUsRows, false),
                    expUsNs,
                    formatSpliceIdTsIdTs(pre1970Us, false, pre1970Ns, true),
                    formatSpliceIdTsIdTs(nullTsL, false, nullTsR, false),
            };
            for (int i = 0; i < mixedQueries.length; i++) {
                final String sql = mixedQueries[i];
                assertPlanLine(explainBatch(compiler, context, sql), "Splice Join", 4);
                assertBatchMatchesExpected(compiler, context, sql, mixedExpected[i]);
            }

            // 3) Empty side, 1-row side, arrays, and lazy payload CellError ordering on parallel subquery SPLICE
            engine.execute("CREATE TABLE empty_t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            final SpliceRow[] emptyRows = new SpliceRow[0];
            final SpliceRow[] tiesLPlus1 = new SpliceRow[tiesL.length];
            for (int i = 0; i < tiesL.length; i++) {
                tiesLPlus1[i] = new SpliceRow(tiesL[i].id + 1, tiesL[i].key, tiesL[i].ts, 0L, null, null, 0);
            }
            final SpliceRow[] tiesRPlus1 = new SpliceRow[tiesR.length];
            for (int i = 0; i < tiesR.length; i++) {
                tiesRPlus1[i] = new SpliceRow(tiesR[i].id + 1, tiesR[i].key, tiesR[i].ts, 0L, null, null, 0);
            }
            assertBatchMatchesExpected(compiler, context,
                    "SELECT l.id, r.id rid FROM (SELECT id + 1 id, k, ts FROM ties_l) l SPLICE JOIN (SELECT id + 1 id, k, ts FROM empty_t) r ON (k)",
                    formatSpliceIdId(tiesLPlus1, emptyRows));
            assertBatchMatchesExpected(compiler, context,
                    "SELECT l.id, r.id rid FROM (SELECT id + 1 id, k, ts FROM empty_t) l SPLICE JOIN (SELECT id + 1 id, k, ts FROM ties_r) r ON (k)",
                    formatSpliceIdId(emptyRows, tiesRPlus1));
            assertBatchMatchesExpected(compiler, context,
                    "SELECT l.id, r.id rid FROM (SELECT id + 1 id, k, ts FROM ties_l LIMIT 1) l SPLICE JOIN (SELECT id + 1 id, k, ts FROM ties_r) r ON (k)",
                    formatSpliceIdId(new SpliceRow[]{tiesLPlus1[0]}, tiesRPlus1));
            // Double arrays through SpliceStore
            final StringSink arrExp = new StringSink();
            arrExp.put("id\tarr\trid\trarr\n");
            runSplice(tiesL, tiesR, (li, ri) -> {
                if (li >= 0) {
                    final int id = tiesL[li].id;
                    arrExp.put(id).put("\t[").put((double) id).put(',').put((double) (id * 2)).put(']');
                } else {
                    arrExp.put(Numbers.INT_NULL).put("\tnull");
                }
                arrExp.put('\t');
                if (ri >= 0) {
                    final int rid = tiesR[ri].id;
                    arrExp.put(rid).put("\t[").put((double) rid).put(',').put((double) (-rid)).put(']');
                } else {
                    arrExp.put(Numbers.INT_NULL).put("\tnull");
                }
                arrExp.put('\n');
            });
            assertBatchMatchesExpected(compiler, context, """
                    SELECT l.id, l.arr, r.id rid, r.arr rarr
                    FROM (SELECT id, k, ARRAY[id::DOUBLE, (id * 2)::DOUBLE] arr, ts FROM ties_l) l
                    SPLICE JOIN (SELECT id, k, ARRAY[id::DOUBLE, -id::DOUBLE] arr, ts FROM ties_r) r ON (k)""", arrExp.toString());

            // Lazy payload CellError inside SpliceStore: delivers rows strictly before the error, then throws cleanly with 0 leaks!
            final String badCast = "id + (CASE WHEN id = 900 THEN '2300-01-01' ELSE '1970-01-01' END)::TIMESTAMP::TIMESTAMP_NS::LONG";
            final String errLeftSql = "SELECT l.v, r.id rid FROM (SELECT k, " + badCast + " v, ts FROM pre_us) l SPLICE JOIN (SELECT id + 1 id, k, ts FROM pre_us) r ON (k)";
            final String errRightSql = "SELECT l.id, r.v FROM (SELECT id + 1 id, k, ts FROM pre_us) l SPLICE JOIN (SELECT k, " + badCast + " v, ts FROM pre_us) r ON (k)";
            for (String errSql : new String[]{errLeftSql, errRightSql}) {
                assertPlanLine(explainBatch(compiler, context, errSql), "Splice Join", 4);
                final ImplicitCastException err = Assert.assertThrows(ImplicitCastException.class, () -> rows(compiler, context, errSql));
                Assert.assertTrue("expected timestamp overflow error, got: " + err.getFlyweightMessage(),
                        err.getFlyweightMessage().toString().contains("out of range") || err.getFlyweightMessage().toString().contains("inconvertible"));
            }
        });
    }

    @Test(timeout = 120_000)
    public void testBriefLimitObservedAndSingleThreadZeroTaxFastPaths() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            engine.execute("""
                    CREATE TABLE big_l AS (
                        SELECT x::INT id, ('k' || (x % 19))::SYMBOL k, (x * 2)::LONG v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(50_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE big_r AS (
                        SELECT x::INT id, ('k' || (x % 19))::SYMBOL k, (x * 3)::LONG w,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(50_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // 1) Small LIMIT (LIMIT 10 -> delivery.isBrief()) MUST stay on streaming BatchSpliceJoin (Workers = 1, 0 Splice Build)
            //    so LIMIT 10 stops early without materializing all 50,000 rows!
            final String briefSql = """
                    SELECT l.id, l.v, r.id rid, r.w
                    FROM (SELECT id, k, v + 1 v, ts FROM big_l) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM big_r) r ON (k)
                    LIMIT 10""";
            final String briefPlan = explainBatch(compiler, context, briefSql);
            assertPlanLine(briefPlan, "Splice Join", 1);
            Assert.assertFalse("brief LIMIT must not create Splice Build:\n" + briefPlan, briefPlan.contains("Splice Build"));
            final StringSink briefExp = new StringSink();
            briefExp.put("id\tv\trid\tw\n");
            for (int x = 1; x <= 10; x++) {
                briefExp.put(x).put('\t').put(x * 2L + 1L).put('\t').put(x).put('\t').put(x * 3L + 1L).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, briefSql, briefExp.toString());
            // Verify early stop: a late row failure at id = 40_000 is never evaluated under LIMIT 10!
            final String briefEarlyStopSql = """
                    SELECT l.id, l.v, r.id rid, r.w
                    FROM (SELECT id, k, (CASE WHEN id = 40_000 THEN '2300-01-01' ELSE '1970-01-01' END)::TIMESTAMP::TIMESTAMP_NS::LONG + v v, ts FROM big_l) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM big_r) r ON (k)
                    LIMIT 10""";
            final StringSink briefEarlyExp = new StringSink();
            briefEarlyExp.put("id\tv\trid\tw\n");
            for (int x = 1; x <= 10; x++) {
                briefEarlyExp.put(x).put('\t').put(x * 2L).put('\t').put(x).put('\t').put(x * 3L + 1L).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, briefEarlyStopSql, briefEarlyExp.toString());

            // 2) Negative LIMIT (LIMIT -10) runs parallel and matches exact tail rows!
            final String tailSql = """
                    SELECT l.id, l.v, r.id rid, r.w
                    FROM (SELECT id, k, v + 1 v, ts FROM big_l) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM big_r) r ON (k)
                    LIMIT -10""";
            assertPlanLine(explainBatch(compiler, context, tailSql), "Splice Join", 4);
            final StringSink tailExp = new StringSink();
            tailExp.put("id\tv\trid\tw\n");
            for (int x = 49_991; x <= 50_000; x++) {
                tailExp.put(x).put('\t').put(x * 2L + 1L).put('\t').put(x).put('\t').put(x * 3L + 1L).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, tailSql, tailExp.toString());

            // 3) Observed (!canReadAhead()) predicate on LEFT or RIGHT stays on streaming BatchSpliceJoin (Workers = 1, NO Splice Build)!
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "obs_pass_i(I)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public void close() {
                            arg.close();
                        }

                        @Override
                        public boolean getBool(Record rec) {
                            return arg.getInt(rec) >= 0;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_pass_i", descriptors);
            try {
                final String observedLeft = """
                        SELECT l.id, r.id rid
                        FROM (SELECT id, k, ts FROM big_l WHERE obs_pass_i(id)) l
                        SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM big_r) r ON (k)""";
                final String observedRight = """
                        SELECT l.id, r.id rid
                        FROM (SELECT id, k, v + 1 v, ts FROM big_l) l
                        SPLICE JOIN (SELECT id, k, ts FROM big_r WHERE obs_pass_i(id)) r ON (k)""";
                final StringSink obsExp = new StringSink();
                obsExp.put("id\trid\n");
                for (int x = 1; x <= 50_000; x++) {
                    obsExp.put(x).put('\t').put(x).put('\n');
                }
                final String obsExpStr = obsExp.toString();
                for (String sql : new String[]{observedLeft, observedRight}) {
                    final String plan = explainBatch(compiler, context, sql);
                    assertPlanLine(plan, "Splice Join", 1);
                    Assert.assertFalse("observed side must not build SpliceStore:\n" + plan, plan.contains("Splice Build"));
                    assertBatchMatchesExpected(compiler, context, sql, obsExpStr);
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_pass_i");
            }

            // 4) Plan-time PARALLEL(1): direct streaming BatchSpliceJoin (Workers = 1, 0 Splice Build, 0 Ordered Gather, 0 fiber launches!)
            final String parallelOneSql = """
                    SELECT /*+ parallel(1) */ l.id, l.v, r.id rid, r.w
                    FROM (SELECT id, k, v + 1 v, ts FROM big_l) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM big_r) r ON (k)""";
            final String p1Plan = explainBatch(compiler, context, parallelOneSql);
            assertPlanLine(p1Plan, "Splice Join", 1);
            Assert.assertFalse("PARALLEL(1) must not create Splice Build:\n" + p1Plan, p1Plan.contains("Splice Build"));
            Assert.assertFalse("PARALLEL(1) must not create Ordered Gather:\n" + p1Plan, p1Plan.contains("Ordered Gather"));
            final StringSink expectedFullSink = new StringSink();
            expectedFullSink.put("id\tv\trid\tw\n");
            for (int x = 1; x <= 50_000; x++) {
                expectedFullSink.put(x).put('\t').put(x * 2L + 1L).put('\t').put(x).put('\t').put(x * 3L + 1L).put('\n');
            }
            final String expectedFull = expectedFullSink.toString();
            final long launchesBeforeP1 = runtime.getLaunchCount(LaunchResult.LAUNCHED);
            final String actualP1 = rows(compiler, context, parallelOneSql);
            TestUtils.assertEquals(expectedFull, actualP1);
            Assert.assertEquals("PARALLEL(1) subquery SPLICE must launch 0 fibers",
                    launchesBeforeP1, runtime.getLaunchCount(LaunchResult.LAUNCHED));

            // 5) Runtime activeDriverCount == 1 fallback on a cached 4-driver factory:
            //    4 workers -> 0 workers (streaming fallback, 0 launches!) -> 4 workers (stored parallel!)
            final String cachedSql = """
                    SELECT count(), sum(l.v), sum(r.w)
                    FROM (SELECT id, k, v + 1 v, ts FROM big_l) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM big_r) r ON (k)""";
            final long sum1To50k = 50_000L * 50_001L / 2L;
            final String expectedCached = "count\tsum\tsum1\n50000\t" + (2L * sum1To50k + 50_000L) + "\t" + (3L * sum1To50k + 50_000L) + "\n";
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = compiler.compile(cachedSql, context).getRecordCursorFactory();
                    SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())
            ) {
                singleCtx.setQueryEngine(QueryEngine.BATCH);
                // Pass 1: 4 workers (stored parallel)
                TestUtils.assertEquals("4-worker pass 1", expectedCached, rows(factory, context));
                // Pass 2: 0 sharedQueryWorkerCount -> runtime streaming fallback, 0 fiber launches!
                final long launchesBefore1T = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals("1-thread fallback pass", expectedCached, rows(factory, singleCtx));
                Assert.assertEquals("runtime 1-thread fallback must launch 0 fibers",
                        launchesBefore1T, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                // Pass 3: back to 4 workers (stored parallel again on same factory -- H1 parallel recovery!)
                final long launchesBefore4W = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals("4-worker pass 2", expectedCached, rows(factory, context));
                Assert.assertTrue("4-worker pass after 1-thread fallback must recover parallel fiber launches (H1)",
                        runtime.getLaunchCount(LaunchResult.LAUNCHED) > launchesBefore4W);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testTightMemoryTrackerFallbackAndUltraTightOomZeroLeak() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 128);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            // Wide VARCHAR subqueries (~30K rows x ~256B = ~7.5 MiB each, ~15 MiB total) with only 12 distinct keys!
            engine.execute("""
                    CREATE TABLE wide_l AS (
                        SELECT x::INT id, ('k' || (x % 12))::SYMBOL k,
                               rpad('L' || x, 200, 'a')::VARCHAR payload,
                               rpad('K' || (x % 12), 180, 'k')::VARCHAR wide_k,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE wide_r AS (
                        SELECT x::INT id, ('k' || (x % 12))::SYMBOL k,
                               rpad('R' || x, 200, 'b')::VARCHAR payload,
                               rpad('K' || (x % 12), 180, 'k')::VARCHAR wide_k,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String sql = """
                    SELECT count(), sum(length(l.payload)), sum(length(r.payload))
                    FROM (SELECT id, k, (payload || '!')::VARCHAR payload, ts FROM wide_l) l
                    SPLICE JOIN (SELECT id, k, (payload || '?')::VARCHAR payload, ts FROM wide_r) r ON (k)""";
            final String expected = "count\tsum\tsum1\n30000\t" + (30_000L * 201L) + "\t" + (30_000L * 201L) + "\n";

            // Compile once with 4 workers -> parallel Splice Join + 2 Splice Builds
            final String plan = explainBatch(compiler, context, sql);
            assertPlanLine(plan, "Splice Join", 4);
            Assert.assertEquals(plan, 2, countPlanLines(plan, "Splice Build", 4));

            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // Pass 1: unlimited -> parallel SpliceStore path
                TestUtils.assertEquals("unlimited pass 1", expected, rows(factory, context));

                // Pass 2: tight 4 MiB limit (estimated store > limit / 4 = 1 MiB) -> open-time streaming fallback!
                // Succeeds without OOM and launches 0 worker fibers!
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                try {
                    final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals("tight 4 MiB streaming fallback", expected, rows(factory, context));
                    Assert.assertEquals("tight-memory streaming fallback must launch 0 fibers",
                            launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Pass 3: generous 64 MiB limit -> VARCHAR stays zero-copy (M1) and recovers multi-range parallelism (H1)!
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                try {
                    final long launchesBeforeGenerous = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals("generous 64 MiB parallel VARCHAR pass", expected, rows(factory, context));
                    Assert.assertTrue("generous memory limit over VARCHAR must preserve parallel launches (H1/M1)",
                            runtime.getLaunchCount(LaunchResult.LAUNCHED) > launchesBeforeGenerous);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Pass 4: unlimited again -> back to parallel SpliceStore cleanly on same factory!
                final long launchesBeforeUnlimited = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals("unlimited pass 2", expected, rows(factory, context));
                Assert.assertTrue("unlimited pass after limit must stay parallel (H1)",
                        runtime.getLaunchCount(LaunchResult.LAUNCHED) > launchesBeforeUnlimited);

                // Pass 5: ultra-tight 16 KiB limit -> clean OOM with zero native leak!
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 10);
                try {
                    final CairoException oom = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    Assert.assertTrue("expected out-of-memory error, got: " + oom.getFlyweightMessage(), oom.isOutOfMemory());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Pass 6: factory still works cleanly after OOM!
                TestUtils.assertEquals("post-OOM recovery", expected, rows(factory, context));
            }

            // M1: STRING (UTF-16, copied per range) under a memory limit falls back cleanly to streaming without OOM!
            final String stringSql = """
                    SELECT count(), sum(length(l.payload)), sum(length(r.payload))
                    FROM (SELECT id, k, payload || '!' payload, ts FROM wide_l) l
                    SPLICE JOIN (SELECT id, k, payload || '?' payload, ts FROM wide_r) r ON (k)""";
            final String expectedString = expected;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            try {
                final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals("STRING under memory limit streaming fallback",
                        expectedString, rows(compiler, context, stringSql));
                Assert.assertEquals("STRING under memory limit must fall back to streaming (M1)",
                        launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // M2: Key-only wide VARCHAR (used in ON (wide_k), NOT in SELECT) MUST count toward store budget
            //     and trigger open-time streaming fallback under a tight 4 MiB limit!
            final String keyOnlySql = """
                    SELECT count(), sum(l.id), sum(r.id)
                    FROM (SELECT id, (wide_k || '')::VARCHAR wide_k, ts FROM wide_l) l
                    SPLICE JOIN (SELECT id, (wide_k || '')::VARCHAR wide_k, ts FROM wide_r) r ON (wide_k)""";
            final long sum30k = 30_000L * 30_001L / 2L;
            final String expectedKeyOnly = "count\tsum\tsum1\n30000\t" + sum30k + "\t" + sum30k + "\n";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                final String actualKeyOnly = rows(compiler, context, keyOnlySql);
                TestUtils.assertEquals("key-only wide VARCHAR tight fallback", expectedKeyOnly, actualKeyOnly);
                Assert.assertEquals("key-only wide VARCHAR must trigger streaming fallback (M2)",
                        launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testRepeatedExecutionBindVarsToTopAndDataMutation() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            engine.execute("CREATE TABLE ml (id INT, k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE mr (id INT, k SYMBOL, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);

            final String bindSql = """
                    SELECT l.id, l.k, l.v, r.id rid, r.w
                    FROM (SELECT id, k, v + $1 v, ts FROM ml WHERE id >= $2) l
                    SPLICE JOIN (SELECT id, k, w + $1 w, ts FROM mr WHERE id >= $2) r ON (k)""";

            context.setQueryEngine(QueryEngine.BATCH);
            final BindVariableService binds = context.getBindVariableService();
            try (RecordCursorFactory factory = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                final int[] rowCounts = {4_000, 100, 5_000};
                for (int pass = 0; pass < rowCounts.length; pass++) {
                    final int n = rowCounts[pass];
                    engine.execute("TRUNCATE TABLE ml", context);
                    engine.execute("TRUNCATE TABLE mr", context);
                    // Use distinct symbol prefixes per pass so dictionaries change across executions!
                    engine.execute(
                            "INSERT INTO ml SELECT x::INT, ('p" + pass + "_' || (x % 9))::SYMBOL, x * 2, "
                                    + "('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP FROM long_sequence(" + n + ")",
                            context
                    );
                    engine.execute(
                            "INSERT INTO mr SELECT x::INT, ('p" + pass + "_' || ((x + 3) % 9))::SYMBOL, x * 3, "
                                    + "('2024-01-01'::TIMESTAMP + x * 1_200_000)::TIMESTAMP FROM long_sequence(" + n + ")",
                            context
                    );

                    final long add = (pass + 1) * 10L;
                    final int minId = pass * 50;
                    binds.clear();
                    binds.setLong(0, add);
                    binds.setInt(1, minId);

                    final long t2024 = parseMicros("2024-01-01");
                    final List<SpliceRow> mlRows = new ArrayList<>();
                    final List<SpliceRow> mrRows = new ArrayList<>();
                    for (int x = Math.max(1, minId); x <= n; x++) {
                        final String kl = "p" + pass + "_" + (x % 9);
                        final String kr = "p" + pass + "_" + ((x + 3) % 9);
                        mlRows.add(new SpliceRow(x, kl, t2024 + x * 1_000_000L, x * 2L + add, kl, null, 0));
                        mrRows.add(new SpliceRow(x, kr, t2024 + x * 1_200_000L, x * 3L + add, kr, null, 0));
                    }
                    final SpliceRow[] mlArr = mlRows.toArray(new SpliceRow[0]);
                    final SpliceRow[] mrArr = mrRows.toArray(new SpliceRow[0]);
                    final StringSink expSink = new StringSink();
                    expSink.put("id\tk\tv\trid\tw\n");
                    runSplice(mlArr, mrArr, (li, ri) -> {
                        if (li >= 0) {
                            expSink.put(mlArr[li].id).put('\t').put(mlArr[li].s1).put('\t').put(mlArr[li].val);
                        } else {
                            expSink.put(Numbers.INT_NULL).put("\t\t").put(Numbers.LONG_NULL);
                        }
                        expSink.put('\t');
                        if (ri >= 0) {
                            expSink.put(mrArr[ri].id).put('\t').put(mrArr[ri].val);
                        } else {
                            expSink.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
                        }
                        expSink.put('\n');
                    });
                    final String expected = expSink.toString();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink pass1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                        TestUtils.assertEquals("pass=" + pass + " first read", expected, pass1);

                        // Re-read via toTop() on the same cursor!
                        cursor.toTop();
                        final StringSink pass2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                        TestUtils.assertEquals("pass=" + pass + " toTop read", expected, pass2);
                    }
                }
            }
        });
    }

    @Test(timeout = 120_000)
    public void testOverlappedAbortCancelMultiPhaseAndSerialDriverRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            engine.execute("""
                    CREATE TABLE oa AS (
                        SELECT x::INT id, (x % 17)::INT k, ('s' || (x % 9))::SYMBOL sym,
                               rpad('A' || x, 120, 'a')::VARCHAR pad,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE ob AS (
                        SELECT x::INT id, (x % 17)::INT k, ('s' || ((x + 3) % 9))::SYMBOL sym,
                               rpad('B' || x, 120, 'b')::VARCHAR pad,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE dim AS (
                        SELECT x::INT k, (x * 10)::LONG dv FROM long_sequence(25)
                    )""", context);
            engine.execute("""
                    CREATE TABLE bad_dim AS (
                        SELECT x::INT k, CASE WHEN x = 500 THEN 999 ELSE 1 END::INT dv FROM long_sequence(1_000)
                    )""", context);

            // C1: Overlapped SpliceBuild abort when a concurrent relational build fails -> must quiesce build workers
            //     BEFORE freeing SpliceStore/driverHandles (0 UAF, 0 native leaks)!
            final String abortSql = """
                    SELECT l.id, r.id rid, d.dv
                    FROM (SELECT id, k, sym, pad || '!' pad, ts FROM oa) l
                    SPLICE JOIN (SELECT id, k, sym, pad || '?' pad, ts FROM ob) r ON (sym)
                    JOIN (SELECT k, dv FROM bad_dim WHERE dv::DECIMAL(2,0) > 0) d ON l.k = d.k""";
            for (int iter = 0; iter < 5; iter++) {
                Assert.assertThrows(ImplicitCastException.class, () -> rows(compiler, context, abortSql));
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }

            // C1: Mid-SpliceBuild cancellation under 4 workers via circuit breaker!
            final AtomicInteger seen = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final io.questdb.cairo.sql.SqlExecutionCircuitBreaker prevBreaker = context.getCircuitBreaker();
            final ObjList<FunctionFactoryDescriptor> cancelDesc = new ObjList<>();
            cancelDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.INT;
                }

                @Override
                public String getSignature() {
                    return "cancel_mid_build(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new io.questdb.griffin.engine.functions.IntFunction() {
                        @Override
                        public void close() {
                            arg.close();
                        }

                        @Override
                        public int getInt(Record rec) {
                            if (seen.incrementAndGet() == 4_000) {
                                breaker.cancel();
                            }
                            return arg.getInt(rec);
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("cancel_mid_build", cancelDesc);
            ((SqlExecutionContextImpl) context).with(breaker);
            try {
                final String cancelSql = """
                        SELECT l.id, r.id rid
                        FROM (SELECT cancel_mid_build(id) id, sym, pad || '!' pad, ts FROM oa) l
                        SPLICE JOIN (SELECT id, sym, pad || '?' pad, ts FROM ob) r ON (sym)""";
                for (int iter = 0; iter < 3; iter++) {
                    seen.set(0);
                    breaker.reset();
                    final CairoException err = Assert.assertThrows(CairoException.class,
                            () -> rows(compiler, context, cancelSql));
                    Assert.assertTrue("expected interruption, got: " + err.getFlyweightMessage(), err.isInterruption());
                }
            } finally {
                breaker.reset();
                ((SqlExecutionContextImpl) context).with(prevBreaker);
                engine.getFunctionFactoryCache().getFactories().remove("cancel_mid_build");
            }

            // C2: Streaming fallback inside multi-phase RIGHT JOIN, FULL JOIN, and UNION ALL on 4 workers
            //     under a tight MemoryTracker (must NOT crash on worker driverIndex != 0!).
            final String[] multiPhaseQueries = {
                    """
                    SELECT count(), sum(l.id), sum(r.id), sum(dim.dv)
                    FROM (SELECT id, k, sym, pad || '!' pad, ts FROM oa) l
                    SPLICE JOIN (SELECT id, k, sym, pad || '?' pad, ts FROM ob) r ON (sym)
                    RIGHT JOIN dim ON l.k = dim.k""",
                    """
                    SELECT count(), sum(l.id), sum(r.id), sum(dim.dv)
                    FROM (SELECT id, k, sym, pad || '!' pad, ts FROM oa) l
                    SPLICE JOIN (SELECT id, k, sym, pad || '?' pad, ts FROM ob) r ON (sym)
                    FULL JOIN dim ON l.k = dim.k""",
                    """
                    SELECT count(), sum(id) FROM (
                        SELECT l.id
                        FROM (SELECT id, sym, pad || '!' pad, ts FROM oa) l
                        SPLICE JOIN (SELECT id, sym, pad || '?' pad, ts FROM ob) r ON (sym)
                        UNION ALL
                        SELECT id FROM oa WHERE id <= 500
                    )""",
            };
            final long t2024 = parseMicros("2024-01-01");
            final SpliceRow[] oaRows = new SpliceRow[20_000];
            final SpliceRow[] obRows = new SpliceRow[20_000];
            for (int x = 1; x <= 20_000; x++) {
                final long ts = t2024 + x * 1_000_000L;
                oaRows[x - 1] = new SpliceRow(x, "s" + (x % 9), ts, 0L, null, null, x % 17);
                obRows[x - 1] = new SpliceRow(x, "s" + ((x + 3) % 9), ts, 0L, null, null, x % 17);
            }
            // Precompute RIGHT JOIN dim, FULL JOIN dim, and UNION ALL aggregates over (oa SPLICE ob ON sym).
            final long[] rjStats = new long[4];
            final long[] fjStats = new long[4];
            final long[] uStats = new long[2];
            runSplice(oaRows, obRows, (li, ri) -> {
                final boolean hasL = li >= 0;
                final boolean hasR = ri >= 0;
                final int lk = hasL ? oaRows[li].auxInt : Numbers.INT_NULL;
                final int lid = hasL ? oaRows[li].id : 0;
                final int rid = hasR ? obRows[ri].id : 0;
                uStats[0]++;
                if (hasL) {
                    uStats[1] += lid;
                }
                if (hasL && lk >= 1 && lk <= 25) {
                    final long dv = lk * 10L;
                    rjStats[0]++;
                    rjStats[1] += lid;
                    if (hasR) {
                        rjStats[2] += rid;
                    }
                    rjStats[3] += dv;
                    fjStats[0]++;
                    fjStats[1] += lid;
                    if (hasR) {
                        fjStats[2] += rid;
                    }
                    fjStats[3] += dv;
                } else {
                    fjStats[0]++;
                    if (hasL) {
                        fjStats[1] += lid;
                    }
                    if (hasR) {
                        fjStats[2] += rid;
                    }
                }
            });
            // Unmatched dim rows: k = 17..25 (oa.k = x % 17 is only 0..16)
            for (int dk = 17; dk <= 25; dk++) {
                rjStats[0]++;
                rjStats[3] += dk * 10L;
                fjStats[0]++;
                fjStats[3] += dk * 10L;
            }
            uStats[0] += 500;
            uStats[1] += 500L * 501L / 2L;
            final String[] multiPhaseExpected = {
                    "count\tsum\tsum1\tsum2\n" + rjStats[0] + "\t" + rjStats[1] + "\t" + rjStats[2] + "\t" + rjStats[3] + "\n",
                    "count\tsum\tsum1\tsum2\n" + fjStats[0] + "\t" + fjStats[1] + "\t" + fjStats[2] + "\t" + fjStats[3] + "\n",
                    "count\tsum\n" + uStats[0] + "\t" + uStats[1] + "\n",
            };
            for (int i = 0; i < multiPhaseQueries.length; i++) {
                final String sql = multiPhaseQueries[i];
                final String expected = multiPhaseExpected[i];
                // First run unlimited (parallel stored), then tight 4 MiB (streaming fallback inside multi-phase/UNION ALL!)
                TestUtils.assertEquals("unlimited " + sql, expected, rows(compiler, context, sql));
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                try {
                    TestUtils.assertEquals("tight-fallback " + sql, expected, rows(compiler, context, sql));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }

            // C3: Serial DriverRows (driven.isSerial() via serial filter / rnd_int stage) feeding SPLICE JOIN!
            final String serialDrivenSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id, sym, ts FROM oa WHERE id <= 4_000 AND rnd_int(0, 1, 0) >= 0) l
                    SPLICE JOIN (SELECT id, sym, ts FROM ob WHERE id <= 4_000) r ON (sym)""";
            final SpliceRow[] oa4k = Arrays.copyOf(oaRows, 4_000);
            final SpliceRow[] ob4k = Arrays.copyOf(obRows, 4_000);
            assertBatchMatchesExpected(compiler, context, serialDrivenSql, formatSpliceIdId(oa4k, ob4k));
            // Also multi-step serial probe (RIGHT JOIN with serial residual / inline filter) feeding SPLICE JOIN
            final String serialJoinStepSql = """
                    SELECT oa.id, dim.dv, r.id rid
                    FROM oa JOIN dim ON oa.k = dim.k AND rnd_int(0, 1, 0) >= 0
                    SPLICE JOIN (SELECT id, sym, ts FROM ob WHERE id <= 4_000) r ON (sym)""";
            final List<SpliceRow> oaDimList = new ArrayList<>();
            for (SpliceRow row : oaRows) {
                if (row.auxInt >= 1) {
                    oaDimList.add(new SpliceRow(row.id, row.key, row.ts, row.auxInt * 10L, null, null, 0));
                }
            }
            final SpliceRow[] oaDimArr = oaDimList.toArray(new SpliceRow[0]);
            final StringSink serialJoinExp = new StringSink();
            serialJoinExp.put("id\tdv\trid\n");
            runSplice(oaDimArr, ob4k, (li, ri) -> {
                if (li >= 0) {
                    serialJoinExp.put(oaDimArr[li].id).put('\t').put(oaDimArr[li].val);
                } else {
                    serialJoinExp.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
                }
                serialJoinExp.put('\t').put(ri >= 0 ? ob4k[ri].id : Numbers.INT_NULL).put('\n');
            });
            assertBatchMatchesExpected(compiler, context, serialJoinStepSql, serialJoinExp.toString());
        });
    }

    @Test(timeout = 120_000)
    public void testStreamingFallbackParquetCancelErrorsAndCrossSidePrecedence() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            engine.execute("""
                    CREATE TABLE pq_l AS (
                        SELECT x::INT id, ('k' || (x % 11))::SYMBOL k,
                               rpad('L' || x, 180, 'a')::VARCHAR pad,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE pq_r AS (
                        SELECT x::INT id, ('k' || (x % 11))::SYMBOL k,
                               rpad('R' || x, 180, 'b')::VARCHAR pad,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE pq_l CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
            engine.execute("ALTER TABLE pq_r CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);

            // H2a: Parquet subquery under tight MemoryTracker streaming fallback (both mmap and io read modes!)
            final String pqVarcharSql = """
                    SELECT count(), sum(length(l.pad)), sum(length(r.pad))
                    FROM (SELECT id, k, (pad || '!')::VARCHAR pad, ts FROM pq_l) l
                    SPLICE JOIN (SELECT id, k, (pad || '?')::VARCHAR pad, ts FROM pq_r) r ON (k)""";
            final String expectedPqVarchar = "count\tsum\tsum1\n25000\t" + (25_000L * 181L) + "\t" + (25_000L * 181L) + "\n";
            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
                try {
                    final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals("Parquet VARCHAR tight 6 MiB fallback mode=" + readMode,
                            expectedPqVarchar, rows(compiler, context, pqVarcharSql));
                    Assert.assertEquals("Parquet tight fallback must launch 0 fibers mode=" + readMode,
                            launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                }
            }
            // Also test UTF-16 STRING Parquet subqueries under a tight 6 MiB limit (still << store estimate -> streaming fallback!)
            final String pqStringSql = """
                    SELECT count(), sum(length(l.pad)), sum(length(r.pad))
                    FROM (SELECT id, k, pad || '!' pad, ts FROM pq_l) l
                    SPLICE JOIN (SELECT id, k, pad || '?' pad, ts FROM pq_r) r ON (k)""";
            final String expectedPqString = expectedPqVarchar;
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
            try {
                final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals("Parquet STRING tight 6 MiB fallback",
                        expectedPqString, rows(compiler, context, pqStringSql));
                Assert.assertEquals("Parquet STRING tight fallback must launch 0 fibers",
                        launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            }

            // H2b: Cancellation mid-stream during selective-filter streaming fallback (empty-batch loop polls circuitBreaker!)
            final AtomicInteger filterSeen = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final io.questdb.cairo.sql.SqlExecutionCircuitBreaker prevBreaker = context.getCircuitBreaker();
            final ObjList<FunctionFactoryDescriptor> cancelStreamDesc = new ObjList<>();
            cancelStreamDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.INT;
                }

                @Override
                public String getSignature() {
                    return "cancel_in_stream(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new io.questdb.griffin.engine.functions.IntFunction() {
                        @Override
                        public void close() {
                            arg.close();
                        }

                        @Override
                        public int getInt(Record rec) {
                            if (filterSeen.incrementAndGet() == 4_000) {
                                breaker.cancel();
                            }
                            return arg.getInt(rec);
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("cancel_in_stream", cancelStreamDesc);
            ((SqlExecutionContextImpl) context).with(breaker);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                final String selectiveSql = """
                        SELECT l.id, r.id rid
                        FROM (SELECT id, k, (pad || '!')::VARCHAR pad, ts FROM pq_l WHERE cancel_in_stream(id) < 0) l
                        SPLICE JOIN (SELECT id, k, (pad || '?')::VARCHAR pad, ts FROM pq_r WHERE id < 0) r ON (k)""";
                final CairoException interrupted = Assert.assertThrows(CairoException.class,
                        () -> rows(compiler, context, selectiveSql));
                Assert.assertTrue("expected interruption, got: " + interrupted.getFlyweightMessage(), interrupted.isInterruption());
                Assert.assertTrue("cancellation must stop scan well before all 25,000 rows, saw=" + filterSeen.get(),
                        filterSeen.get() < 20_000);
            } finally {
                breaker.reset();
                ((SqlExecutionContextImpl) context).with(prevBreaker);
                engine.getFunctionFactoryCache().getFactories().remove("cancel_in_stream");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // H2c: Row error inside streaming fallback subquery (delivers rows before error, raises ImplicitCastException!)
            final String fallbackErrSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id, k, (pad || '!')::VARCHAR pad, ts FROM pq_l WHERE (CASE WHEN id = 500 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0) l
                    SPLICE JOIN (SELECT id, k, (pad || '?')::VARCHAR pad, ts FROM pq_r) r ON (k)""";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try {
                final ImplicitCastException err = Assert.assertThrows(ImplicitCastException.class,
                        () -> rows(compiler, context, fallbackErrSql));
                TestUtils.assertContains(err.getFlyweightMessage(), "inconvertible value: 999");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // H3a: Cross-side row-error precedence in parallel SpliceStore:
            //      Right fails at ts=10 (value 999) vs Left fails at ts=5000 (value 888) -> 999 MUST win!
            //      And reverse: Left fails at ts=10 (value 777) vs Right fails at ts=5000 (value 666) -> 777 MUST win!
            engine.execute("""
                    CREATE TABLE err_l AS (
                        SELECT x::INT id, ('k' || (x % 5))::SYMBOL k,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE err_r AS (
                        SELECT x::INT id, ('k' || (x % 5))::SYMBOL k,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String rightWinsSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id + 1 id, k, ts FROM err_l WHERE (CASE WHEN id = 5_000 THEN 888 ELSE 1 END)::DECIMAL(2,0) > 0) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM err_r WHERE (CASE WHEN id = 10 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0) r ON (k)""";
            assertPlanLine(explainBatch(compiler, context, rightWinsSql), "Splice Join", 4);
            final ImplicitCastException rightErr = Assert.assertThrows(ImplicitCastException.class,
                    () -> rows(compiler, context, rightWinsSql));
            TestUtils.assertContains("right ts=10 error (999) must beat left ts=5000 error (888)",
                    rightErr.getFlyweightMessage(), "inconvertible value: 999");

            final String leftWinsSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id + 1 id, k, ts FROM err_l WHERE (CASE WHEN id = 10 THEN 777 ELSE 1 END)::DECIMAL(2,0) > 0) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM err_r WHERE (CASE WHEN id = 5_000 THEN 666 ELSE 1 END)::DECIMAL(2,0) > 0) r ON (k)""";
            assertPlanLine(explainBatch(compiler, context, leftWinsSql), "Splice Join", 4);
            final ImplicitCastException leftErr = Assert.assertThrows(ImplicitCastException.class,
                    () -> rows(compiler, context, leftWinsSql));
            TestUtils.assertContains("left ts=10 error (777) must beat right ts=5000 error (666)",
                    leftErr.getFlyweightMessage(), "inconvertible value: 777");

            // H3b: Positive LIMIT > 2048 (LIMIT 3_000) over a fallible subquery whose error sits at row 20_000
            //      must NOT evaluate past LIMIT 3_000 and must return exact first 3_000 rows!
            final String limitFilterSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id + 1 id, k, ts FROM pq_l WHERE (CASE WHEN id = 20_000 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM pq_r) r ON (k)
                    LIMIT 3_000""";
            final StringSink limFilterExp = new StringSink();
            limFilterExp.put("id\trid\n");
            for (int x = 1; x <= 3_000; x++) {
                limFilterExp.put(x + 1).put('\t').put(x + 1).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, limitFilterSql, limFilterExp.toString());

            final String limitProjSql = """
                    SELECT l.id, l.d, r.id rid
                    FROM (SELECT id, k, (CASE WHEN id = 20_000 THEN 999 ELSE 1 END)::DECIMAL(2,0) d, ts FROM pq_l) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM pq_r) r ON (k)
                    LIMIT 3_000""";
            final StringSink limProjExp = new StringSink();
            limProjExp.put("id\td\trid\n");
            for (int x = 1; x <= 3_000; x++) {
                limProjExp.put(x).put("\t1\t").put(x + 1).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, limitProjSql, limProjExp.toString());

            // R2-2: Asymmetric isAlone (6_000 rows <= 16_384) vs multi-driver (25_000 rows) cross-side error
            //       precedence: if isAlone truncated to morsel 0, left's failure at id=4_500 would falsely beat
            //       right's earlier failure at id=2_500!
            engine.execute("""
                    CREATE TABLE small_err_l AS (
                        SELECT x::INT id, ('k' || (x % 5))::SYMBOL k,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE big_err_r AS (
                        SELECT x::INT id, ('k' || (x % 5))::SYMBOL k,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String aloneRightWinsSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id + 1 id, k, ts FROM small_err_l WHERE (CASE WHEN id = 4_500 THEN 888 ELSE 1 END)::DECIMAL(2,0) > 0) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM big_err_r WHERE (CASE WHEN id = 2_500 THEN 999 ELSE 1 END)::DECIMAL(2,0) > 0) r ON (k)""";
            assertPlanLine(explainBatch(compiler, context, aloneRightWinsSql), "Splice Join", 4);
            final ImplicitCastException aloneRightErr = Assert.assertThrows(ImplicitCastException.class,
                    () -> rows(compiler, context, aloneRightWinsSql));
            TestUtils.assertContains("multi-driver right error at id=2_500 (999) must beat isAlone left error at id=4_500 (888)",
                    aloneRightErr.getFlyweightMessage(), "inconvertible value: 999");

            final String aloneLeftWinsSql = """
                    SELECT l.id, r.id rid
                    FROM (SELECT id + 1 id, k, ts FROM small_err_l WHERE (CASE WHEN id = 2_500 THEN 777 ELSE 1 END)::DECIMAL(2,0) > 0) l
                    SPLICE JOIN (SELECT id + 1 id, k, ts FROM big_err_r WHERE (CASE WHEN id = 4_500 THEN 666 ELSE 1 END)::DECIMAL(2,0) > 0) r ON (k)""";
            assertPlanLine(explainBatch(compiler, context, aloneLeftWinsSql), "Splice Join", 4);
            final ImplicitCastException aloneLeftErr = Assert.assertThrows(ImplicitCastException.class,
                    () -> rows(compiler, context, aloneLeftWinsSql));
            TestUtils.assertContains("isAlone left error at id=2_500 (777) must beat multi-driver right error at id=4_500 (666)",
                    aloneLeftErr.getFlyweightMessage(), "inconvertible value: 777");

            // R2-3: Positive LIMIT > 2048 over a multi-step relational JOIN ON expression (a JOIN b ON
            //       a.v::DECIMAL(2,0) = b.k) feeding SPLICE JOIN c must not evaluate row 20_000 past LIMIT 3_000!
            engine.execute("""
                    CREATE TABLE lim_a AS (
                        SELECT x::INT id,
                               CASE WHEN x = 20_000 THEN 999 ELSE (x % 7)::INT + 1 END v,
                               CASE WHEN x = 20_000 THEN 'bad' ELSE ((x % 5)::INT)::VARCHAR END txt_k,
                               ('s' || (x % 5))::SYMBOL s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE lim_b AS (
                        SELECT x::DECIMAL(2,0) k, (x * 10)::INT bv FROM long_sequence(10)
                    )""", context);
            engine.execute("""
                    CREATE TABLE lim_c AS (
                        SELECT x::INT id, ((x % 7)::INT + 1)::DECIMAL(2,0) dec_k, ('s' || (x % 5))::SYMBOL s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String limitJoinOnSql = """
                    SELECT lim_a.id, lim_c.id cid
                    FROM lim_a JOIN lim_b ON (lim_a.v::DECIMAL(2,0) = lim_b.k)
                    SPLICE JOIN lim_c ON (s)
                    LIMIT 3_000""";
            final StringSink limJoinExp = new StringSink();
            limJoinExp.put("id\tcid\n");
            for (int x = 1; x <= 3_000; x++) {
                limJoinExp.put(x).put('\t').put(x).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, limitJoinOnSql, limJoinExp.toString());

            final String limitLeftJoinResidualSql = """
                    SELECT lim_a.id, lim_b.bv, lim_c.id cid
                    FROM lim_a LEFT JOIN lim_b ON (lim_a.v = lim_b.bv AND lim_a.v::DECIMAL(2,0) > 0)
                    SPLICE JOIN lim_c ON (s)
                    LIMIT 3_000""";
            final StringSink limLeftExp = new StringSink();
            limLeftExp.put("id\tbv\tcid\n");
            for (int x = 1; x <= 3_000; x++) {
                limLeftExp.put(x).put("\tnull\t").put(x).put('\n');
            }
            assertBatchMatchesExpected(compiler, context, limitLeftJoinResidualSql, limLeftExp.toString());
        });
    }

    @Test(timeout = 120_000)
    public void testAllColumnTypesSpecialValuesRecordsAndNonMonotonicErrors() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 32);

        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            // 1) All column types & boundary/special values across parallel SpliceStore!
            engine.execute("""
                    CREATE TABLE all_types AS (
                        SELECT
                            x::INT id,
                            ('s' || (x % 7))::SYMBOL sym,
                            CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN -2147483647 ELSE 2147483647 END::INT i_val,
                            CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN -9223372036854775807L ELSE 9223372036854775807L END l_val,
                            (x % 2 = 0) b_val,
                            (x % 127)::BYTE by_val,
                            (x % 32000)::SHORT sh_val,
                            substring('ABCDEFGHIJKLMNOPQRSTUVWXYZ', (x % 26)::INT + 1, 1)::CHAR ch_val,
                            CASE
                                WHEN x % 6 = 0 THEN NULL::FLOAT
                                WHEN x % 6 = 1 THEN -0.0::FLOAT
                                WHEN x % 6 = 2 THEN (1.0 / 0.0)::FLOAT
                                WHEN x % 6 = 3 THEN (-1.0 / 0.0)::FLOAT
                                WHEN x % 6 = 4 THEN (0.0 / 0.0)::FLOAT
                                ELSE (x * 0.25)::FLOAT
                            END flt_val,
                            CASE
                                WHEN x % 6 = 0 THEN NULL::DOUBLE
                                WHEN x % 6 = 1 THEN -0.0
                                WHEN x % 6 = 2 THEN 1.0 / 0.0
                                WHEN x % 6 = 3 THEN -1.0 / 0.0
                                WHEN x % 6 = 4 THEN 0.0 / 0.0
                                ELSE x * 0.125
                            END dbl_val,
                            ('2024-01-01'::DATE + x * 1_000)::DATE dt_val,
                            rnd_uuid4() u_val,
                            cast(x::INT as IPv4) ip_val,
                            rnd_long256() l256_val,
                            rnd_geohash(5) g1,
                            rnd_geohash(15) g2,
                            rnd_geohash(30) g4,
                            rnd_geohash(60) g8,
                            ((x % 9) * 0.1)::DECIMAL(2, 1) d8,
                            ((x % 99) * 0.01)::DECIMAL(4, 2) d16,
                            ((x % 9999) * 0.001)::DECIMAL(9, 3) d32,
                            (x * 0.0001)::DECIMAL(18, 4) d64,
                            (x * 0.000001)::DECIMAL(38, 6) d128,
                            (x * 0.00000001)::DECIMAL(76, 8) d256,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(2_500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String allTypesSql = """
                    SELECT l.id, l.i_val, l.l_val, l.b_val, l.by_val, l.sh_val, l.ch_val, l.flt_val, l.dbl_val,
                           l.dt_val, l.u_val, l.ip_val, l.l256_val, l.g1, l.g2, l.g4, l.g8,
                           l.d8, l.d16, l.d32, l.d64, l.d128, l.d256,
                           r.id rid, r.u_val ru, r.ip_val rip, r.d256 rd256
                    FROM (SELECT * FROM all_types WHERE id % 2 = 0) l
                    SPLICE JOIN (SELECT id + 1 id, sym, u_val, ip_val, d256, ts FROM all_types WHERE id % 3 <> 0) r ON (sym)""";
            assertPlanLine(explainBatch(compiler, context, allTypesSql), "Splice Join", 4);
            final String allTypesActual = assertParallelMatchesSerialTwoPass(engine, compiler, context, allTypesSql);
            // Independently verify the splice (id, rid) pairing of every row against plain-Java SpliceRef.
            final long t2024 = parseMicros("2024-01-01");
            final List<SpliceRow> allTypesL = new ArrayList<>();
            final List<SpliceRow> allTypesR = new ArrayList<>();
            for (int x = 1; x <= 2_500; x++) {
                final long ts = t2024 + x * 1_000_000L;
                final String sym = "s" + (x % 7);
                if (x % 2 == 0) {
                    allTypesL.add(new SpliceRow(x, sym, ts, 0L, null, null, 0));
                }
                if (x % 3 != 0) {
                    allTypesR.add(new SpliceRow(x + 1, sym, ts, 0L, null, null, 0));
                }
            }
            TestUtils.assertEquals("all_types (id, rid) pairing",
                    formatSpliceIdId(allTypesL.toArray(new SpliceRow[0]), allTypesR.toArray(new SpliceRow[0])),
                    keepColumns(allTypesActual, 0, 23));

            // 2) RECORD column (KeptRecords) through BOTH parallel SpliceBuild AND streaming fallback!
            final ObjList<FunctionFactoryDescriptor> recDesc = new ObjList<>();
            recDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.RECORD;
                }

                @Override
                public String getSignature() {
                    return "splice_rec(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final GenericRecordMetadata fields = new GenericRecordMetadata();
                    fields.add(new TableColumnMetadata("v", ColumnType.INT));
                    return new TestRecordFunction(args.getQuick(0), fields);
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("splice_rec", recDesc);
            try {
                final String recSql = """
                        SELECT l.id, l.rec lrec, r.id rid, r.rec rrec
                        FROM (SELECT id, sym, splice_rec(id) rec, ts FROM all_types) l
                        SPLICE JOIN (SELECT id, sym, splice_rec(id * 2) rec, ts FROM all_types) r ON (sym)""";
                final StringSink expectedRecSink = new StringSink();
                expectedRecSink.put("id\tlrec\trid\trrec\n");
                for (int x = 1; x <= 2_500; x++) {
                    expectedRecSink.put(x).put("\t\t").put(x).put("\t\n");
                }
                final String expectedRec = expectedRecSink.toString();
                assertPlanLine(explainBatch(compiler, context, recSql), "Splice Join", 4);
                TestUtils.assertEquals("parallel SpliceStore RECORD", expectedRec, rows(compiler, context, recSql));
                // Also verify streaming fallback with RECORD column via 0-worker execution context on the 4-worker factory,
                // and directly assert the nested RECORD field values on both paths!
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile(recSql, context).getRecordCursorFactory();
                        SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())
                ) {
                    singleCtx.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals("streaming fallback RECORD", expectedRec, rows(factory, singleCtx));
                    for (SqlExecutionContext execCtx : new SqlExecutionContext[]{context, singleCtx}) {
                        try (RecordCursor cursor = factory.getCursor(execCtx)) {
                            int expectedId = 0;
                            final Record rec = cursor.getRecord();
                            while (cursor.hasNext()) {
                                expectedId++;
                                Assert.assertEquals(expectedId, rec.getInt(0));
                                // ColumnBuffer intentionally stores non-BatchRecord computed RECORD functions as NULL (-1).
                                Assert.assertNull(rec.getRecord(1));
                                Assert.assertEquals(expectedId, rec.getInt(2));
                                Assert.assertNull(rec.getRecord(3));
                            }
                            Assert.assertEquals(2_500, expectedId);
                        }
                    }
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("splice_rec");
            }

            // 3) All-NULL timestamp subquery + Long.MIN_VALUE + 1 / Long.MAX_VALUE mixed precision boundaries!
            final String allNullTsSql = """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (((SELECT x::INT id, ('k' || (x % 3))::SYMBOL k, NULL::TIMESTAMP ts FROM long_sequence(1_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (((SELECT x::INT id, ('k' || (x % 3))::SYMBOL k, NULL::TIMESTAMP ts FROM long_sequence(1_000)) ORDER BY ts) TIMESTAMP(ts)) r ON (k)""";
            final StringSink allNullExp = new StringSink();
            allNullExp.put("id\tts\trid\trts\n");
            for (int x = 1; x <= 1_000; x++) {
                allNullExp.put(x).put("\t\t").put(x).put("\t\n");
            }
            assertBatchTwoPass(compiler, context, allNullTsSql, allNullExp.toString());

            // Same-precision extreme bounds (Long.MIN_VALUE + 1 and Long.MAX_VALUE) match independent SpliceRef bit-exact!
            final String extremeSameUnitSql = """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (((SELECT x::INT id,
                                   CASE
                                       WHEN x = 1 THEN (-9223372036854775807L)::TIMESTAMP
                                       WHEN x = 2_000 THEN (9223372036854775807L)::TIMESTAMP
                                       ELSE ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP
                                   END ts
                            FROM long_sequence(2_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (((SELECT x::INT id,
                                          CASE
                                              WHEN x = 1 THEN (-9223372036854775807L)::TIMESTAMP
                                              WHEN x = 2_000 THEN (9223372036854775807L)::TIMESTAMP
                                              ELSE ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP + (x % 3)
                                          END ts
                                   FROM long_sequence(2_000)) ORDER BY ts) TIMESTAMP(ts)) r""";
            final SpliceRow[] extL = new SpliceRow[2_000];
            final SpliceRow[] extR = new SpliceRow[2_000];
            for (int x = 1; x <= 2_000; x++) {
                final long lts = x == 1 ? -9223372036854775807L : x == 2_000 ? 9223372036854775807L : t2024 + x * 1_000L;
                final long rts = x == 1 ? -9223372036854775807L : x == 2_000 ? 9223372036854775807L : t2024 + x * 1_000L + (x % 3);
                extL[x - 1] = new SpliceRow(x, "", lts, lts, null, null, 0);
                extR[x - 1] = new SpliceRow(x, "", rts, rts, null, null, 0);
            }
            assertBatchTwoPass(compiler, context, extremeSameUnitSql, formatSpliceIdTsIdTs(extL, false, extR, false));

            // Mixed precision across the full nanosecond representable range matches independent SpliceRef bit-exact!
            final String validMixedBoundsSql = """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (((SELECT x::INT id,
                                   CASE
                                       WHEN x = 1 THEN (-9223372036854775L)::TIMESTAMP
                                       WHEN x = 2_000 THEN (9223372036854775L)::TIMESTAMP
                                       ELSE ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP
                                   END ts
                            FROM long_sequence(2_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (((SELECT x::INT id,
                                          CASE
                                              WHEN x = 1 THEN (-9223372036854775807L)::TIMESTAMP_NS
                                              WHEN x = 2_000 THEN (9223372036854775807L)::TIMESTAMP_NS
                                              ELSE ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP_NS + (x % 997)
                                          END ts
                                   FROM long_sequence(2_000)) ORDER BY ts) TIMESTAMP(ts)) r""";
            final SpliceRow[] mixL = new SpliceRow[2_000];
            final SpliceRow[] mixR = new SpliceRow[2_000];
            for (int x = 1; x <= 2_000; x++) {
                final long lUs = x == 1 ? -9223372036854775L : x == 2_000 ? 9223372036854775L : t2024 + x * 1_000L;
                final long rNs = x == 1 ? -9223372036854775807L : x == 2_000 ? 9223372036854775807L : (t2024 + x * 1_000L) * 1_000L + (x % 997);
                mixL[x - 1] = new SpliceRow(x, "", lUs * 1_000L, lUs, null, null, 0);
                mixR[x - 1] = new SpliceRow(x, "", rNs, rNs, null, null, 0);
            }
            assertBatchTwoPass(compiler, context, validMixedBoundsSql, formatSpliceIdTsIdTs(mixL, false, mixR, true));

            // Overflowing mixed-precision bounds (micros beyond nano range): batch clamps distinctly from NULL_TIME
            // via clocks.rs; verify 4-worker parallel SpliceStore matches single-thread batch bit-for-bit!
            final String extremeMixedSql = """
                    SELECT l.id, l.ts, r.id rid, r.ts rts
                    FROM (((SELECT x::INT id,
                                   CASE
                                       WHEN x = 1 THEN (-9223372036854775807L)::TIMESTAMP
                                       WHEN x = 2_000 THEN (9223372036854775807L)::TIMESTAMP
                                       ELSE ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP
                                   END ts
                            FROM long_sequence(2_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (((SELECT x::INT id,
                                          CASE
                                              WHEN x = 1 THEN (-9223372036854775807L)::TIMESTAMP_NS
                                              WHEN x = 2_000 THEN (9223372036854775807L)::TIMESTAMP_NS
                                              ELSE ('2024-01-01'::TIMESTAMP + x * 1_000)::TIMESTAMP_NS + (x % 997)
                                          END ts
                                   FROM long_sequence(2_000)) ORDER BY ts) TIMESTAMP(ts)) r""";
            final String expectedExtremeMixed = rows(compiler, context,
                    extremeMixedSql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ "));
            TestUtils.assertEquals("overflowing mixed-precision parallel vs 1T batch",
                    expectedExtremeMixed, rows(compiler, context, extremeMixedSql));

            // 4) Unsorted subquery with TIMESTAMP(ts): QuestDB's batch planner inserts a sort to prove ascending
            //    order; verify parallel SpliceStore and 0-worker streaming fallback both match an explicitly sorted reference!
            final String unsortedSql = """
                    SELECT l.id, r.id rid
                    FROM ((SELECT x::INT id, ('k' || (x % 3))::SYMBOL k,
                                  ('2024-01-01'::TIMESTAMP + (CASE WHEN x = 1_500 THEN 1L ELSE x END) * 1_000_000)::TIMESTAMP ts
                           FROM long_sequence(3_000)) TIMESTAMP(ts)) l
                    SPLICE JOIN (SELECT id, sym k, ts FROM all_types) r ON (k)""";
            final String sortedRefSql = """
                    SELECT l.id, r.id rid
                    FROM (((SELECT x::INT id, ('k' || (x % 3))::SYMBOL k,
                                   ('2024-01-01'::TIMESTAMP + (CASE WHEN x = 1_500 THEN 1L ELSE x END) * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(3_000)) ORDER BY ts) TIMESTAMP(ts)) l
                    SPLICE JOIN (SELECT id, sym k, ts FROM all_types) r ON (k)""";
            final SpliceRow[] unsL = new SpliceRow[3_000];
            for (int x = 1; x <= 3_000; x++) {
                final long ts = t2024 + (x == 1_500 ? 1L : x) * 1_000_000L;
                unsL[x - 1] = new SpliceRow(x, "k" + (x % 3), ts, 0L, null, null, 0);
            }
            Arrays.sort(unsL, Comparator.comparingLong(r -> r.ts));
            final SpliceRow[] unsR = new SpliceRow[2_500];
            for (int x = 1; x <= 2_500; x++) {
                unsR[x - 1] = new SpliceRow(x, "s" + (x % 7), t2024 + x * 1_000_000L, 0L, null, null, 0);
            }
            final String expectedSorted = formatSpliceIdId(unsL, unsR);
            TestUtils.assertEquals("sorted TIMESTAMP(ts) reference", expectedSorted, rows(compiler, context, sortedRefSql));
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = compiler.compile(unsortedSql, context).getRecordCursorFactory();
                    SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())
            ) {
                singleCtx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("unsorted TIMESTAMP(ts) parallel", expectedSorted, rows(factory, context));
                TestUtils.assertEquals("unsorted TIMESTAMP(ts) streaming", expectedSorted, rows(factory, singleCtx));
            }
        });
    }

    @Test(timeout = 120_000)
    public void testWalOooReadModesSmallWorkersSqlContextsExplainAndPgWire() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 64);

        // 1) WAL tables with out-of-order commits + io & direct_io read modes + SQL contexts + EXPLAIN JSON/ANALYZE!
        assertOnWorkers(4, (engine, compiler, context, runtime, workers) -> {
            engine.execute("CREATE TABLE wl (id INT, k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL", context);
            engine.execute("CREATE TABLE wr (id INT, k SYMBOL, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL", context);
            // Insert later timestamps first, then out-of-order earlier timestamps!
            engine.execute("""
                    INSERT INTO wl
                    SELECT (x + 2_000)::INT, ('k' || (x % 11))::SYMBOL, x * 2, ('2024-01-01T01:00:00'::TIMESTAMP + x * 1_000_000)::TIMESTAMP
                    FROM long_sequence(2_000)""", context);
            engine.execute("""
                    INSERT INTO wl
                    SELECT x::INT, ('k' || (x % 11))::SYMBOL, x * 3, ('2024-01-01T00:00:00'::TIMESTAMP + x * 1_000_000)::TIMESTAMP
                    FROM long_sequence(2_000)""", context);
            engine.execute("""
                    INSERT INTO wr
                    SELECT (x + 2_000)::INT, ('k' || ((x + 2) % 11))::SYMBOL, x * 5, ('2024-01-01T01:00:00'::TIMESTAMP + x * 1_000_000)::TIMESTAMP
                    FROM long_sequence(2_000)""", context);
            engine.execute("""
                    INSERT INTO wr
                    SELECT x::INT, ('k' || ((x + 2) % 11))::SYMBOL, x * 7, ('2024-01-01T00:00:00'::TIMESTAMP + x * 1_000_000)::TIMESTAMP
                    FROM long_sequence(2_000)""", context);
            engine.execute("CREATE TABLE wc AS (SELECT x::INT id, ('k' || ((x + 4) % 11))::SYMBOL k, x * 11 w3, ('2024-01-01'::TIMESTAMP + x * 2_000_000)::TIMESTAMP ts FROM long_sequence(2_500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            drainWalQueue(engine);
            engine.execute("ALTER TABLE wl CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01T01'", context);
            drainWalQueue(engine);

            // Build independent plain-Java tables for wl, wr, wc (in timestamp order after OOO WAL commit).
            final long t00 = parseMicros("2024-01-01T00:00:00");
            final long t01 = parseMicros("2024-01-01T01:00:00");
            final SpliceRow[] wlRows = new SpliceRow[4_000];
            final SpliceRow[] wrRows = new SpliceRow[4_000];
            for (int x = 1; x <= 2_000; x++) {
                final String kl = "k" + (x % 11);
                final String kr = "k" + ((x + 2) % 11);
                wlRows[x - 1] = new SpliceRow(x, kl, t00 + x * 1_000_000L, x * 3L + 1L, kl, null, 0);
                wrRows[x - 1] = new SpliceRow(x, kr, t00 + x * 1_000_000L, x * 7L + 1L, kr, null, 0);
                wlRows[2_000 + x - 1] = new SpliceRow(2_000 + x, kl, t01 + x * 1_000_000L, x * 2L + 1L, kl, null, 0);
                wrRows[2_000 + x - 1] = new SpliceRow(2_000 + x, kr, t01 + x * 1_000_000L, x * 5L + 1L, kr, null, 0);
            }
            final SpliceRow[] wcRows = new SpliceRow[2_500];
            for (int x = 1; x <= 2_500; x++) {
                wcRows[x - 1] = new SpliceRow(x, "k" + ((x + 4) % 11), t00 + x * 2_000_000L, x * 11L + 1L, null, null, 0);
            }

            // io and direct-io read modes over WAL + Parquet partitions
            final String walSql = """
                    SELECT l.id, l.k, l.v, r.id rid, r.w
                    FROM (SELECT id, k, v + 1 v, ts FROM wl) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr) r ON (k)""";
            final StringSink walExp = new StringSink();
            walExp.put("id\tk\tv\trid\tw\n");
            runSplice(wlRows, wrRows, (li, ri) -> {
                if (li >= 0) {
                    walExp.put(wlRows[li].id).put('\t').put(wlRows[li].s1).put('\t').put(wlRows[li].val);
                } else {
                    walExp.put(Numbers.INT_NULL).put("\t\t").put(Numbers.LONG_NULL);
                }
                walExp.put('\t');
                if (ri >= 0) {
                    walExp.put(wrRows[ri].id).put('\t').put(wrRows[ri].val);
                } else {
                    walExp.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
                }
                walExp.put('\n');
            });
            final String walExpStr = walExp.toString();
            for (String mode : new String[]{"io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                try {
                    assertBatchTwoPass(compiler, context, walSql, walExpStr);
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                }
            }

            // EXPLAIN FORMAT JSON + EXPLAIN text + EXPLAIN ANALYZE attribution for Splice Build and streaming-fallback note (M4)!
            final String textPlan = explainBatch(compiler, context, walSql);
            TestUtils.assertContains(textPlan, "joins time ranges in parallel");
            final String jsonPlan = rows(compiler, context, "EXPLAIN (FORMAT JSON) " + walSql);
            TestUtils.assertContains(jsonPlan, "\"Node Type\": \"Splice Join\"");
            TestUtils.assertContains(jsonPlan, "\"Node Type\": \"Splice Build\"");
            TestUtils.assertContains(jsonPlan, "\"workers\": 4");
            TestUtils.assertContains(jsonPlan, "\"condition\": \"l.k = r.k\"");

            final String analyzeParallel = rows(compiler, context, "EXPLAIN ANALYZE " + walSql);
            TestUtils.assertContains(analyzeParallel, "Splice Join");
            TestUtils.assertContains(analyzeParallel, "Splice Build");
            TestUtils.assertContains(analyzeParallel, "4,000");

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            try {
                final String analyzeFallback = rows(compiler, context, "EXPLAIN ANALYZE " + walSql);
                TestUtils.assertContains(analyzeFallback, "streamed on one driver within the memory limit");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // All SQL contexts over parallel subquery SPLICE:
            // WINDOW, GROUP BY, LATEST ON, SAMPLE BY, UNION, EXCEPT, INTERSECT, negative LIMIT, 3-way SPLICE
            final String[] contextQueries = {
                    // WINDOW function over subquery SPLICE
                    """
                    SELECT id, gk, rid, row_number() OVER (PARTITION BY gk ORDER BY ts) rn
                    FROM (
                        SELECT l.id, coalesce(l.k, r.k) gk, r.id rid,
                               CASE WHEN l.ts IS NULL THEN r.ts WHEN r.ts IS NULL THEN l.ts WHEN l.ts >= r.ts THEN l.ts ELSE r.ts END ts
                        FROM (SELECT id, k, v + 1 v, ts FROM wl) l
                        SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr) r ON (k)
                    )""",
                    // GROUP BY over subquery SPLICE
                    """
                    SELECT coalesce(l.k, r.k) gk, count() c, sum(l.v) sv, sum(r.w) sw
                    FROM (SELECT id, k, v + 1 v, ts FROM wl) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr) r ON (k)
                    GROUP BY gk ORDER BY gk""",
                    // LATEST ON over subquery SPLICE
                    """
                    SELECT * FROM (
                        SELECT l.id, coalesce(l.k, r.k) gk, r.w,
                               CASE WHEN l.ts IS NULL THEN r.ts WHEN r.ts IS NULL THEN l.ts WHEN l.ts >= r.ts THEN l.ts ELSE r.ts END ts
                        FROM (SELECT id, k, v + 1 v, ts FROM wl) l
                        SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr) r ON (k)
                    ) TIMESTAMP(ts) LATEST ON ts PARTITION BY gk""",
                    // SAMPLE BY over subquery SPLICE
                    """
                    SELECT ts, count() c, sum(v) sv FROM (
                        SELECT l.v,
                               CASE WHEN l.ts IS NULL THEN r.ts WHEN r.ts IS NULL THEN l.ts WHEN l.ts >= r.ts THEN l.ts ELSE r.ts END ts
                        FROM (SELECT id, k, v + 1 v, ts FROM wl) l
                        SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr) r ON (k)
                    ) TIMESTAMP(ts) SAMPLE BY 5m""",
                    // UNION, EXCEPT, INTERSECT
                    """
                    SELECT l.id FROM (SELECT id, k, ts FROM wl WHERE id <= 1_000) l SPLICE JOIN (SELECT id, k, ts FROM wr WHERE id <= 1_000) r ON (k)
                    UNION
                    SELECT l.id FROM (SELECT id, k, ts FROM wl WHERE id BETWEEN 500 AND 1_500) l SPLICE JOIN (SELECT id, k, ts FROM wr WHERE id <= 1_500) r ON (k)
                    ORDER BY id""",
                    """
                    SELECT l.id FROM (SELECT id, k, ts FROM wl WHERE id <= 1_000) l SPLICE JOIN (SELECT id, k, ts FROM wr WHERE id <= 1_000) r ON (k)
                    EXCEPT
                    SELECT l.id FROM (SELECT id, k, ts FROM wl WHERE id <= 500) l SPLICE JOIN (SELECT id, k, ts FROM wr WHERE id <= 500) r ON (k)
                    ORDER BY id""",
                    """
                    SELECT l.id FROM (SELECT id, k, ts FROM wl WHERE id <= 1_000) l SPLICE JOIN (SELECT id, k, ts FROM wr WHERE id <= 1_000) r ON (k)
                    INTERSECT
                    SELECT l.id FROM (SELECT id, k, ts FROM wl WHERE id BETWEEN 500 AND 1_500) l SPLICE JOIN (SELECT id, k, ts FROM wr WHERE id <= 1_500) r ON (k)
                    ORDER BY id""",
                    // Negative LIMIT over subquery SPLICE
                    """
                    SELECT l.id, l.k, r.id rid
                    FROM (SELECT id, k, v + 1 v, ts FROM wl WHERE id <= 2_000) l
                    SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr WHERE id <= 2_000) r ON (k)
                    LIMIT -25""",
                    // 3-way chained subquery SPLICE (a SPLICE b -> TIMESTAMP(ts) -> SPLICE c)
                    """
                    SELECT lr.id, lr.rid, c.id cid
                    FROM ((SELECT l.id, coalesce(l.k, r.k) k, r.id rid,
                                  CASE WHEN l.ts IS NULL THEN r.ts WHEN r.ts IS NULL THEN l.ts WHEN l.ts >= r.ts THEN l.ts ELSE r.ts END ts
                           FROM (SELECT id, k, v + 1 v, ts FROM wl WHERE id <= 1_500) l
                           SPLICE JOIN (SELECT id, k, w + 1 w, ts FROM wr WHERE id <= 1_500) r ON (k)) TIMESTAMP(ts)) lr
                    SPLICE JOIN (SELECT id, k, w3 + 1 w3, ts FROM wc WHERE id <= 1_500) c ON (k)""",
            };
            // Precompute independent plain-Java expectations for all SQL contexts over wl/wr/wc.
            final StringSink q0Win = new StringSink();
            q0Win.put("id\tgk\trid\trn\n");
            final Map<String, Long> rnMap = new HashMap<>();
            final TreeMap<String, long[]> grpMap = new TreeMap<>();
            final TreeMap<Long, long[]> sampleMap = new TreeMap<>();
            final Map<String, String> latestRowByKey = new HashMap<>();
            runSplice(wlRows, wrRows, (li, ri) -> {
                final int lid = li >= 0 ? wlRows[li].id : Numbers.INT_NULL;
                final int rid = ri >= 0 ? wrRows[ri].id : Numbers.INT_NULL;
                final String gk = li >= 0 ? wlRows[li].key : wrRows[ri].key;
                final long lv = li >= 0 ? wlRows[li].val : Numbers.LONG_NULL;
                final long rw = ri >= 0 ? wrRows[ri].val : Numbers.LONG_NULL;
                final long ts = li < 0 ? wrRows[ri].ts : ri < 0 ? wlRows[li].ts : Math.max(wlRows[li].ts, wrRows[ri].ts);
                final long rn = rnMap.merge(gk, 1L, Long::sum);
                q0Win.put(lid).put('\t').put(gk).put('\t').put(rid).put('\t').put(rn).put('\n');

                final long[] g = grpMap.computeIfAbsent(gk, ignored -> new long[5]);
                g[0]++;
                if (lv != Numbers.LONG_NULL) {
                    g[1] += lv;
                    g[3] = 1L;
                }
                if (rw != Numbers.LONG_NULL) {
                    g[2] += rw;
                    g[4] = 1L;
                }
                final long bucket = Math.floorDiv(ts, 300_000_000L) * 300_000_000L;
                final long[] sb = sampleMap.computeIfAbsent(bucket, ignored -> new long[3]);
                sb[0]++;
                if (lv != Numbers.LONG_NULL) {
                    sb[1] += lv;
                    sb[2] = 1L;
                }
                final StringSink lr = new StringSink();
                lr.put(lid).put('\t').put(gk).put('\t').put(rw).put('\t');
                MicrosTimestampDriver.INSTANCE.append(lr, ts);
                latestRowByKey.put(gk, lr.toString());
            });
            final StringSink q1Grp = new StringSink();
            q1Grp.put("gk\tc\tsv\tsw\n");
            for (Map.Entry<String, long[]> entry : grpMap.entrySet()) {
                final long[] g = entry.getValue();
                q1Grp.put(entry.getKey()).put('\t').put(g[0]).put('\t')
                        .put(g[3] != 0 ? g[1] : Numbers.LONG_NULL).put('\t')
                        .put(g[4] != 0 ? g[2] : Numbers.LONG_NULL).put('\n');
            }
            final StringSink q3Sample = new StringSink();
            q3Sample.put("ts\tc\tsv\n");
            for (Map.Entry<Long, long[]> entry : sampleMap.entrySet()) {
                final long[] sb = entry.getValue();
                MicrosTimestampDriver.INSTANCE.append(q3Sample, entry.getKey());
                q3Sample.put('\t').put(sb[0]).put('\t').put(sb[2] != 0 ? sb[1] : Numbers.LONG_NULL).put('\n');
            }
            final TreeSet<Integer> ids1000 = spliceLeftIdSet(Arrays.copyOf(wlRows, 1_000), Arrays.copyOf(wrRows, 1_000));
            final TreeSet<Integer> ids500To1500 = spliceLeftIdSet(Arrays.copyOfRange(wlRows, 499, 1_500), Arrays.copyOf(wrRows, 1_500));
            final TreeSet<Integer> ids500 = spliceLeftIdSet(Arrays.copyOf(wlRows, 500), Arrays.copyOf(wrRows, 500));
            final TreeSet<Integer> unionIds = new TreeSet<>(ids1000);
            unionIds.addAll(ids500To1500);
            final TreeSet<Integer> exceptIds = new TreeSet<>(ids1000);
            exceptIds.removeAll(ids500);
            final TreeSet<Integer> intersectIds = new TreeSet<>(ids1000);
            intersectIds.retainAll(ids500To1500);

            final SpliceRow[] wl2k = Arrays.copyOf(wlRows, 2_000);
            final SpliceRow[] wr2k = Arrays.copyOf(wrRows, 2_000);
            final List<String> negLimRows = new ArrayList<>();
            runSplice(wl2k, wr2k, (li, ri) -> {
                final StringSink row = new StringSink();
                if (li >= 0) {
                    row.put(wl2k[li].id).put('\t').put(wl2k[li].s1);
                } else {
                    row.put(Numbers.INT_NULL).put('\t');
                }
                row.put('\t').put(ri >= 0 ? wr2k[ri].id : Numbers.INT_NULL);
                negLimRows.add(row.toString());
            });
            final StringSink q7NegLim = new StringSink();
            q7NegLim.put("id\tk\trid\n");
            for (int i = Math.max(0, negLimRows.size() - 25); i < negLimRows.size(); i++) {
                q7NegLim.put(negLimRows.get(i)).put('\n');
            }

            final SpliceRow[] wl1500 = Arrays.copyOf(wlRows, 1_500);
            final SpliceRow[] wr1500 = Arrays.copyOf(wrRows, 1_500);
            final List<SpliceRow> lr1500 = new ArrayList<>();
            runSplice(wl1500, wr1500, (li, ri) -> {
                final int lid = li >= 0 ? wl1500[li].id : Numbers.INT_NULL;
                final int rid = ri >= 0 ? wr1500[ri].id : Numbers.INT_NULL;
                final String k = li >= 0 ? wl1500[li].key : wr1500[ri].key;
                final long ts = li < 0 ? wr1500[ri].ts : ri < 0 ? wl1500[li].ts : Math.max(wl1500[li].ts, wr1500[ri].ts);
                lr1500.add(new SpliceRow(lid, k, ts, 0L, null, null, rid));
            });
            final SpliceRow[] lrArr = lr1500.toArray(new SpliceRow[0]);
            final SpliceRow[] wc1500 = Arrays.copyOf(wcRows, 1_500);
            final StringSink q8ThreeWay = new StringSink();
            q8ThreeWay.put("id\trid\tcid\n");
            runSplice(lrArr, wc1500, (li, ri) -> {
                if (li >= 0) {
                    q8ThreeWay.put(lrArr[li].id).put('\t').put(lrArr[li].auxInt);
                } else {
                    q8ThreeWay.put(Numbers.INT_NULL).put('\t').put(Numbers.INT_NULL);
                }
                q8ThreeWay.put('\t').put(ri >= 0 ? wc1500[ri].id : Numbers.INT_NULL).put('\n');
            });

            assertBatchTwoPass(compiler, context, contextQueries[0], q0Win.toString());
            assertBatchTwoPass(compiler, context, contextQueries[1], q1Grp.toString());
            // LATEST ON: verify exact parallel-vs-serial match AND independent latest-row-per-key set match
            final String latestActual = assertParallelMatchesSerialTwoPass(engine, compiler, context, contextQueries[2]);
            final TreeSet<String> latestExpectedSet = new TreeSet<>(latestRowByKey.values());
            final String[] latestLines = latestActual.split("\n");
            Assert.assertEquals("id\tgk\tw\tts", latestLines[0]);
            final TreeSet<String> latestActualSet = new TreeSet<>(Arrays.asList(latestLines).subList(1, latestLines.length));
            Assert.assertEquals("LATEST ON winning rows per key", latestExpectedSet, latestActualSet);
            assertBatchTwoPass(compiler, context, contextQueries[3], q3Sample.toString());
            assertBatchTwoPass(compiler, context, contextQueries[4], formatIdSet(unionIds));
            assertBatchTwoPass(compiler, context, contextQueries[5], formatIdSet(exceptIds));
            assertBatchTwoPass(compiler, context, contextQueries[6], formatIdSet(intersectIds));
            assertBatchTwoPass(compiler, context, contextQueries[7], q7NegLim.toString());
            assertBatchTwoPass(compiler, context, contextQueries[8], q8ThreeWay.toString());
        });

        // 2) Small worker counts (workers = 1 and 2) on chained SPLICE -> SPLICE and (a JOIN b) SPLICE JOIN (c JOIN d)!
        final long t2024Sw = parseMicros("2024-01-01");
        final SpliceRow[] swAAll = new SpliceRow[3_000];
        final List<SpliceRow> swABList = new ArrayList<>();
        for (int x = 1; x <= 3_000; x++) {
            final int j = x % 7;
            final String s = "s" + (x % 5);
            final long ts = t2024Sw + x * 1_000_000L;
            swAAll[x - 1] = new SpliceRow(x, s, ts, 0L, null, null, j);
            if (j >= 1) {
                swABList.add(new SpliceRow(x, s, ts, j * 10L, null, null, j));
            }
        }
        final SpliceRow[] swCAll = new SpliceRow[2_500];
        final List<SpliceRow> swCDList = new ArrayList<>();
        for (int x = 1; x <= 2_500; x++) {
            final int j = x % 7;
            final String s = "s" + ((x + 1) % 5);
            final long ts = t2024Sw + x * 1_200_000L;
            swCAll[x - 1] = new SpliceRow(x, s, ts, 0L, null, null, j);
            if (j >= 1) {
                swCDList.add(new SpliceRow(x, s, ts, j * 20L, null, null, j));
            }
        }
        final String swExp1 = formatSpliceIdValIdVal("id\tbv\tcid\tdv\n",
                swABList.toArray(new SpliceRow[0]), swCDList.toArray(new SpliceRow[0]));
        final List<SpliceRow> swAbSplice = new ArrayList<>();
        runSplice(swAAll, swCAll, (li, ri) -> {
            final int lid = li >= 0 ? swAAll[li].id : Numbers.INT_NULL;
            final int cid = ri >= 0 ? swCAll[ri].id : Numbers.INT_NULL;
            final String s = li >= 0 ? swAAll[li].key : swCAll[ri].key;
            final long ts = li < 0 ? swCAll[ri].ts : ri < 0 ? swAAll[li].ts : Math.max(swAAll[li].ts, swCAll[ri].ts);
            swAbSplice.add(new SpliceRow(lid, s, ts, 0L, null, null, cid));
        });
        final SpliceRow[] swAbArr = swAbSplice.toArray(new SpliceRow[0]);
        final StringSink swExp2Sink = new StringSink();
        swExp2Sink.put("id\tcid\tc2\n");
        runSplice(swAbArr, swCAll, (li, ri) -> {
            if (li >= 0) {
                swExp2Sink.put(swAbArr[li].id).put('\t').put(swAbArr[li].auxInt);
            } else {
                swExp2Sink.put(Numbers.INT_NULL).put('\t').put(Numbers.INT_NULL);
            }
            swExp2Sink.put('\t').put(ri >= 0 ? swCAll[ri].id : Numbers.INT_NULL).put('\n');
        });
        final String swExp2 = swExp2Sink.toString();

        for (int w : new int[]{1, 2}) {
            assertOnWorkers(w, (engine, compiler, context, runtime, workers) -> {
                engine.execute("DROP TABLE IF EXISTS sw_a", context);
                engine.execute("DROP TABLE IF EXISTS sw_b", context);
                engine.execute("DROP TABLE IF EXISTS sw_c", context);
                engine.execute("DROP TABLE IF EXISTS sw_d", context);
                engine.execute("CREATE TABLE sw_a AS (SELECT x::INT id, (x % 7)::INT j, ('s' || (x % 5))::SYMBOL s, ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE sw_b AS (SELECT x::INT j, x * 10 bv FROM long_sequence(7))", context);
                engine.execute("CREATE TABLE sw_c AS (SELECT x::INT id, (x % 7)::INT j, ('s' || ((x + 1) % 5))::SYMBOL s, ('2024-01-01'::TIMESTAMP + x * 1_200_000)::TIMESTAMP ts FROM long_sequence(2_500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE sw_d AS (SELECT x::INT j, x * 20 dv FROM long_sequence(7))", context);

                assertBatchTwoPass(compiler, context, """
                        SELECT sw_a.id, sw_b.bv, cd.id cid, cd.dv
                        FROM sw_a JOIN sw_b ON sw_a.j = sw_b.j
                        SPLICE JOIN (SELECT sw_c.id, sw_c.s, sw_d.dv, sw_c.ts FROM sw_c JOIN sw_d ON sw_c.j = sw_d.j) cd ON (s)""", swExp1);
                assertBatchTwoPass(compiler, context, """
                        SELECT ab.id, ab.cid, sw_c.id c2
                        FROM ((SELECT sw_a.id, coalesce(sw_a.s, sw_c.s) s, sw_c.id cid,
                                      CASE WHEN sw_a.ts IS NULL THEN sw_c.ts WHEN sw_c.ts IS NULL THEN sw_a.ts WHEN sw_a.ts >= sw_c.ts THEN sw_a.ts ELSE sw_c.ts END ts
                               FROM sw_a SPLICE JOIN sw_c ON (s)) TIMESTAMP(ts)) ab
                        SPLICE JOIN sw_c ON (s)""", swExp2);
            });
        }

    }

    @Test
    public void testPgWirePreparedStatementReusedWithChangedBinds() throws Exception {
        // PostgreSQL wire PreparedStatement executed twice with changed bind variables under parallel batch engine!
        final int prevWorkers = sharedQueryWorkerCount;
        sharedQueryWorkerCount = 4;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
                try (Statement st = connection.createStatement()) {
                    st.execute("CREATE TABLE pg_l AS (SELECT x::INT id, ('k' || (x % 9))::SYMBOL k, x * 2 v, ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
                    st.execute("CREATE TABLE pg_r AS (SELECT x::INT id, ('k' || ((x + 2) % 9))::SYMBOL k, x * 3 w, ('2024-01-01'::TIMESTAMP + x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
                }
                final String pgSql = """
                        SELECT count(), sum(l.v), sum(r.w)
                        FROM (SELECT id, k, v + ? v, ts FROM pg_l WHERE id >= ?) l
                        SPLICE JOIN (SELECT id, k, w + ? w, ts FROM pg_r WHERE id >= ?) r ON (k)""";
                try (PreparedStatement ps = connection.prepareStatement(pgSql)) {
                    final long[][] binds = {{10, 100, 20, 150}, {50, 500, 75, 600}};
                    final long[][] results = new long[2][3];
                    for (int pass = 0; pass < 2; pass++) {
                        ps.setLong(1, binds[pass][0]);
                        ps.setInt(2, (int) binds[pass][1]);
                        ps.setLong(3, binds[pass][2]);
                        ps.setInt(4, (int) binds[pass][3]);
                        try (ResultSet rs = ps.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            results[pass][0] = rs.getLong(1);
                            results[pass][1] = rs.getLong(2);
                            results[pass][2] = rs.getLong(3);
                            Assert.assertFalse(rs.next());
                        }
                    }
                    Assert.assertTrue("pass 0 must return rows", results[0][0] > 0);
                    Assert.assertTrue("pass 1 must return fewer rows than pass 0", results[1][0] > 0 && results[1][0] < results[0][0]);
                    Assert.assertNotEquals("sums must reflect updated bind variables", results[0][1], results[1][1]);
                }
            }, () -> setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch"));
        } finally {
            sharedQueryWorkerCount = prevWorkers;
        }
    }

    private static void assertBatchMatchesExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        final String actual = rows(compiler, context, sql);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void assertBatchTwoPass(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink pass1 = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                TestUtils.assertEquals("pass 1: " + sql, expected, pass1);

                cursor.toTop();
                final StringSink pass2 = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                TestUtils.assertEquals("toTop pass 2: " + sql, expected, pass2);
            }
        }
    }

    private static String assertParallelMatchesSerial(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final String expected;
        try (SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
            expected = rows(compiler, singleCtx, sql);
        }
        final String actual = rows(compiler, context, sql);
        TestUtils.assertEquals(sql, expected, actual);
        return actual;
    }

    private static String assertParallelMatchesSerialTwoPass(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final String expected;
        try (SqlExecutionContextImpl singleCtx = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
            expected = rows(compiler, singleCtx, sql);
        }
        assertBatchTwoPass(compiler, context, sql, expected);
        return expected;
    }

    private static String formatIdSet(TreeSet<Integer> ids) {
        final StringSink sink = new StringSink();
        sink.put("id\n");
        for (int id : ids) {
            sink.put(id).put('\n');
        }
        return sink.toString();
    }

    private static String formatSpliceComp(String header, SpliceRow[] left, SpliceRow[] right) {
        final StringSink sink = new StringSink();
        sink.put(header);
        runSplice(left, right, (li, ri) -> {
            if (li >= 0) {
                sink.put(left[li].id).put('\t').put(left[li].s1).put('\t').put(left[li].s2);
            } else {
                sink.put(Numbers.INT_NULL).put("\t\t");
            }
            sink.put('\t');
            if (ri >= 0) {
                sink.put(right[ri].id).put('\t').put(right[ri].val);
            } else {
                sink.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
            }
            sink.put('\n');
        });
        return sink.toString();
    }

    private static String formatSpliceIdId(SpliceRow[] left, SpliceRow[] right) {
        final StringSink sink = new StringSink();
        sink.put("id\trid\n");
        runSplice(left, right, (li, ri) -> sink
                .put(li >= 0 ? left[li].id : Numbers.INT_NULL).put('\t')
                .put(ri >= 0 ? right[ri].id : Numbers.INT_NULL).put('\n'));
        return sink.toString();
    }

    private static String formatSpliceIdStrIdStr(String header, SpliceRow[] left, SpliceRow[] right) {
        final StringSink sink = new StringSink();
        sink.put(header);
        runSplice(left, right, (li, ri) -> {
            if (li >= 0) {
                sink.put(left[li].id).put('\t').put(left[li].s1);
            } else {
                sink.put(Numbers.INT_NULL).put('\t');
            }
            sink.put('\t');
            if (ri >= 0) {
                sink.put(right[ri].id).put('\t').put(right[ri].s1);
            } else {
                sink.put(Numbers.INT_NULL).put('\t');
            }
            sink.put('\n');
        });
        return sink.toString();
    }

    private static String formatSpliceIdStrIdVal(String header, SpliceRow[] left, SpliceRow[] right) {
        final StringSink sink = new StringSink();
        sink.put(header);
        runSplice(left, right, (li, ri) -> {
            if (li >= 0) {
                sink.put(left[li].id).put('\t').put(left[li].s1);
            } else {
                sink.put(Numbers.INT_NULL).put('\t');
            }
            sink.put('\t');
            if (ri >= 0) {
                sink.put(right[ri].id).put('\t').put(right[ri].val);
            } else {
                sink.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
            }
            sink.put('\n');
        });
        return sink.toString();
    }

    private static String formatSpliceIdTsIdTs(SpliceRow[] left, boolean leftNanos, SpliceRow[] right, boolean rightNanos) {
        final StringSink sink = new StringSink();
        sink.put("id\tts\trid\trts\n");
        runSplice(left, right, (li, ri) -> {
            if (li >= 0) {
                sink.put(left[li].id).put('\t');
                if (leftNanos) {
                    NanosTimestampDriver.INSTANCE.append(sink, left[li].val);
                } else {
                    MicrosTimestampDriver.INSTANCE.append(sink, left[li].val);
                }
            } else {
                sink.put(Numbers.INT_NULL).put('\t');
            }
            sink.put('\t');
            if (ri >= 0) {
                sink.put(right[ri].id).put('\t');
                if (rightNanos) {
                    NanosTimestampDriver.INSTANCE.append(sink, right[ri].val);
                } else {
                    MicrosTimestampDriver.INSTANCE.append(sink, right[ri].val);
                }
            } else {
                sink.put(Numbers.INT_NULL).put('\t');
            }
            sink.put('\n');
        });
        return sink.toString();
    }

    private static String formatSpliceIdValIdVal(String header, SpliceRow[] left, SpliceRow[] right) {
        final StringSink sink = new StringSink();
        sink.put(header);
        runSplice(left, right, (li, ri) -> {
            if (li >= 0) {
                sink.put(left[li].id).put('\t').put(left[li].val);
            } else {
                sink.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
            }
            sink.put('\t');
            if (ri >= 0) {
                sink.put(right[ri].id).put('\t').put(right[ri].val);
            } else {
                sink.put(Numbers.INT_NULL).put('\t').put(Numbers.LONG_NULL);
            }
            sink.put('\n');
        });
        return sink.toString();
    }

    private static String formatSpliceTsValTsVal(String header, SpliceRow[] left, SpliceRow[] right) {
        final StringSink sink = new StringSink();
        sink.put(header);
        runSplice(left, right, (li, ri) -> {
            if (li >= 0) {
                MicrosTimestampDriver.INSTANCE.append(sink, left[li].ts);
                sink.put('\t').put(left[li].val);
            } else {
                sink.put('\t').put(Numbers.LONG_NULL);
            }
            sink.put('\t');
            if (ri >= 0) {
                MicrosTimestampDriver.INSTANCE.append(sink, right[ri].ts);
                sink.put('\t').put(right[ri].val);
            } else {
                sink.put('\t').put(Numbers.LONG_NULL);
            }
            sink.put('\n');
        });
        return sink.toString();
    }

    private static String keepColumns(String tsv, int colA, int colB) {
        final StringSink out = new StringSink();
        for (String line : tsv.split("\n")) {
            final String[] parts = line.split("\t", -1);
            out.put(parts[colA]).put('\t').put(parts[colB]).put('\n');
        }
        return out.toString();
    }

    private static long parseMicros(String literal) {
        try {
            return MicrosTimestampDriver.INSTANCE.parseFloorLiteral(literal);
        } catch (NumericException e) {
            throw new AssertionError(e);
        }
    }

    private static String rpad(String s, int len, char pad) {
        if (s.length() >= len) {
            return s.substring(s.length() - len);
        }
        return s + String.valueOf(pad).repeat(len - s.length());
    }

    private static void runSplice(SpliceRow[] left, SpliceRow[] right, SpliceConsumer consumer) {
        final Map<String, Integer> lastL = new HashMap<>();
        final Map<String, Integer> lastR = new HashMap<>();
        final List<Integer> pendingOrder = new ArrayList<>();
        final List<Boolean> consumed = new ArrayList<>();
        final Map<String, ArrayDeque<Integer>> pendingSlotByKey = new HashMap<>();
        int li = 0;
        int ri = 0;
        final int ln = left.length;
        final int rn = right.length;
        while (li < ln || ri < rn) {
            if (li < ln && (ri >= rn || left[li].ts < right[ri].ts)) {
                final String key = left[li].key;
                lastL.put(key, li);
                consumer.accept(li, lastR.getOrDefault(key, -1));
                li++;
            } else if (ri < rn && (li >= ln || right[ri].ts < left[li].ts)) {
                final String key = right[ri].key;
                consumer.accept(lastL.getOrDefault(key, -1), ri);
                lastR.put(key, ri);
                ri++;
            } else {
                final long groupTs = left[li].ts;
                pendingOrder.clear();
                consumed.clear();
                pendingSlotByKey.clear();
                while (li < ln && left[li].ts == groupTs && ri < rn && right[ri].ts == groupTs) {
                    final String rKey = right[ri].key;
                    final ArrayDeque<Integer> q = pendingSlotByKey.get(rKey);
                    if (q != null && !q.isEmpty()) {
                        final int slot = q.pollFirst();
                        consumed.set(slot, Boolean.TRUE);
                        lastR.put(rKey, ri);
                        consumer.accept(pendingOrder.get(slot), ri);
                        ri++;
                    } else {
                        final String lKey = left[li].key;
                        final int curL = li++;
                        lastL.put(lKey, curL);
                        if (lKey.equals(rKey)) {
                            lastR.put(rKey, ri);
                            consumer.accept(curL, ri);
                            ri++;
                        } else {
                            final int slot = pendingOrder.size();
                            pendingOrder.add(curL);
                            consumed.add(Boolean.FALSE);
                            pendingSlotByKey.computeIfAbsent(lKey, ignored -> new ArrayDeque<>()).addLast(slot);
                        }
                    }
                }
                while (ri < rn && right[ri].ts == groupTs) {
                    final String rKey = right[ri].key;
                    final ArrayDeque<Integer> q = pendingSlotByKey.get(rKey);
                    final int pairedL;
                    if (q != null && !q.isEmpty()) {
                        final int slot = q.pollFirst();
                        consumed.set(slot, Boolean.TRUE);
                        pairedL = pendingOrder.get(slot);
                    } else {
                        pairedL = lastL.getOrDefault(rKey, -1);
                    }
                    consumer.accept(pairedL, ri);
                    lastR.put(rKey, ri);
                    ri++;
                }
                for (int slot = 0, n = pendingOrder.size(); slot < n; slot++) {
                    if (!consumed.get(slot)) {
                        final int mIdx = pendingOrder.get(slot);
                        consumer.accept(mIdx, lastR.getOrDefault(left[mIdx].key, -1));
                    }
                }
                while (li < ln && left[li].ts == groupTs) {
                    final String lKey = left[li].key;
                    lastL.put(lKey, li);
                    consumer.accept(li, lastR.getOrDefault(lKey, -1));
                    li++;
                }
            }
        }
    }

    private static TreeSet<Integer> spliceLeftIdSet(SpliceRow[] left, SpliceRow[] right) {
        final TreeSet<Integer> ids = new TreeSet<>();
        runSplice(left, right, (li, ri) -> ids.add(li >= 0 ? left[li].id : Numbers.INT_NULL));
        return ids;
    }

    private static String stripColumns(String tsv, int dropA, int dropB) {
        final StringSink out = new StringSink();
        for (String line : tsv.split("\n")) {
            final String[] parts = line.split("\t", -1);
            boolean first = true;
            for (int c = 0; c < parts.length; c++) {
                if (c == dropA || c == dropB) {
                    continue;
                }
                if (!first) {
                    out.put('\t');
                }
                out.put(parts[c]);
                first = false;
            }
            out.put('\n');
        }
        return out.toString();
    }

    @FunctionalInterface
    private interface SpliceConsumer {
        void accept(int leftIndex, int rightIndex);
    }

    private record SpliceRow(int id, String key, long ts, long val, String s1, String s2, int auxInt) {
    }

    private static final class TestRecordFunction extends RecordFunction implements UnaryFunction, FunctionExtension {
        private final Function arg;
        private final RecordMetadata fields;
        private Record outer;
        private final Record nested = new Record() {
            @Override
            public int getInt(int col) {
                return arg.getInt(outer);
            }
        };

        private TestRecordFunction(Function arg, RecordMetadata fields) {
            this.arg = arg;
            this.fields = fields;
        }

        @Override
        public FunctionExtension extendedOps() {
            return this;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getArrayLength() {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordMetadata getMetadata() {
            return fields;
        }

        @Override
        public Record getRecord(Record rec) {
            outer = rec;
            return nested;
        }

        @Override
        public CharSequence getStrA(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getStrB(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getStrLen(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }
    }

    private static void assertPlanLine(String plan, String operation, int workers) {
        Assert.assertEquals(
                "expected 1 '" + operation + "' with " + workers + " workers in:\n" + plan,
                1,
                countPlanLines(plan, operation, workers)
        );
    }

    private static int countPlanLines(String plan, String operation, int workers) {
        final String suffix = " " + workers + " |";
        int count = 0;
        for (String line : plan.split("\n")) {
            if (line.contains(operation) && line.endsWith(suffix)) {
                count++;
            }
        }
        return count;
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        return rows(compiler, context, "EXPLAIN " + sql);
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private void assertOnWorkers(int workers, WorkerCheck check) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = workers > 0
                    ? new TestWorkerPool("subquery-splice-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST)
                    : null;
            if (pool != null) {
                executeWithPool(pool, (db, compiler, context) ->
                        check.run(db, compiler, context, pool.getFiberRuntime(), workers));
            } else {
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())
                ) {
                    check.run(engine, compiler, ctx, null, 0);
                }
            }
        });
    }

    @FunctionalInterface
    private interface WorkerCheck {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime, int workers) throws Exception;
    }
}
