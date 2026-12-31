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

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests single-stage radix-partitioned GROUP BY + COUNT(DISTINCT) execution (ClickBench Q09/Q10 shapes),
 * including hot-group skew, dense and sparse group keys, high group-count spread merge, NULL semantics,
 * sibling aggregates, FILTER clauses, multi-key grouping, Parquet partitions, and bind reuse.
 */
public class BatchSingleStageDistinctTest extends AbstractCairoTest {

    @Test
    public void testClickBenchQ09AndQ10ShapesWithSkewAndHighCardinality() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // 260K rows: 50% on hot RegionID = 229, NULL RegionIDs, all-NULL UserID group (RegionID = 999),
                // and > 100K unique (RegionID, UserID) pairs to force partitioned distinct activation (> 256 KiB heap).
                engine.execute("""
                        CREATE TABLE hits AS (
                            SELECT
                                CASE
                                    WHEN x % 2 = 0 THEN 229::INT
                                    WHEN x % 503 = 0 THEN NULL::INT
                                    WHEN x % 509 = 0 THEN 999::INT
                                    ELSE ((x * 37) % 1_000)::INT
                                END AS RegionID,
                                CASE
                                    WHEN x % 509 = 0 THEN NULL::LONG
                                    WHEN x % 31 = 0 THEN NULL::LONG
                                    ELSE 5_000_000_000L + abs((x * 2_654_435_761L + 12_345L) % 90_001L)
                                END AS UserID,
                                (x % 7)::SHORT AS AdvEngineID,
                                (800 + (x % 1_200))::SHORT AS ResolutionWidth,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000L) AS EventTime
                            FROM long_sequence(260_000)
                        ) TIMESTAMP(EventTime) PARTITION BY DAY
                        """, context);

                final String q09 = """
                        SELECT RegionID, COUNT(DISTINCT UserID) AS u
                        FROM hits
                        GROUP BY RegionID
                        ORDER BY u DESC, RegionID ASC
                        LIMIT 15
                        """;
                final String q10 = """
                        SELECT RegionID, SUM(AdvEngineID) AS sa, COUNT(*) AS c, AVG(ResolutionWidth) AS aw, COUNT(DISTINCT UserID) AS u
                        FROM hits
                        GROUP BY RegionID
                        ORDER BY c DESC, RegionID ASC
                        LIMIT 15
                        """;

                // Verify single-stage plan (no 2-stage distinct_arg rewrite) and fused Top-N for both Q09 and Q10.
                final String q09Plan = explainBatch(compiler, context, q09);
                TestUtils.assertContains(q09Plan, "fuses partition merge into top-N");
                Assert.assertFalse(q09Plan, q09Plan.contains("distinct_arg"));

                final String q10Plan = explainBatch(compiler, context, q10);
                TestUtils.assertContains(q10Plan, "fuses partition merge into top-N");
                Assert.assertFalse(q10Plan, q10Plan.contains("distinct_arg"));

                final String unlimPlan = explainBatch(compiler, context, "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID");
                TestUtils.assertContains(unlimPlan, "count_distinct(UserID)");
                Assert.assertFalse(unlimPlan, unlimPlan.contains("distinct_arg"));

                // Plain-Java reference model over the 260K deterministic rows of hits.
                final class HitStats {
                    final int regionId;
                    long count;
                    long sumAdv;
                    long sumRes;
                    long filterCount;
                    final Set<Long> users = new HashSet<>();
                    final Set<Long> filterUsers = new HashSet<>();

                    HitStats(int regionId) {
                        this.regionId = regionId;
                    }
                }
                final Map<Integer, HitStats> hitMap = new HashMap<>();
                for (long x = 1; x <= 260_000; x++) {
                    final int regionId;
                    if (x % 2 == 0) {
                        regionId = 229;
                    } else if (x % 503 == 0) {
                        regionId = Numbers.INT_NULL;
                    } else if (x % 509 == 0) {
                        regionId = 999;
                    } else {
                        regionId = (int) ((x * 37L) % 1_000L);
                    }
                    final long userId = (x % 509 == 0 || x % 31 == 0)
                            ? Numbers.LONG_NULL
                            : 5_000_000_000L + Math.abs((x * 2_654_435_761L + 12_345L) % 90_001L);
                    final short adv = (short) (x % 7);
                    final short res = (short) (800 + (x % 1_200));

                    final HitStats st = hitMap.computeIfAbsent(regionId, HitStats::new);
                    st.count++;
                    st.sumAdv += adv;
                    st.sumRes += res;
                    if (userId != Numbers.LONG_NULL) {
                        st.users.add(userId);
                    }
                    if (adv > 2) {
                        st.filterCount++;
                    }
                    if (adv < 4 && userId != Numbers.LONG_NULL) {
                        st.filterUsers.add(userId);
                    }
                }

                final List<HitStats> byU = new ArrayList<>(hitMap.values());
                byU.sort(Comparator.comparingInt((HitStats s) -> s.users.size()).reversed().thenComparingInt(s -> s.regionId));
                final StringSink q09Expected = new StringSink();
                q09Expected.put("RegionID\tu\n");
                for (int i = 0; i < Math.min(15, byU.size()); i++) {
                    final HitStats s = byU.get(i);
                    q09Expected.put(s.regionId).put('\t').put(s.users.size()).put('\n');
                }

                final List<HitStats> byC = new ArrayList<>(hitMap.values());
                byC.sort(Comparator.comparingLong((HitStats s) -> s.count).reversed().thenComparingInt(s -> s.regionId));
                final StringSink q10Expected = new StringSink();
                q10Expected.put("RegionID\tsa\tc\taw\tu\n");
                for (int i = 0; i < Math.min(15, byC.size()); i++) {
                    final HitStats s = byC.get(i);
                    q10Expected.put(s.regionId).put('\t')
                            .put(s.sumAdv).put('\t')
                            .put(s.count).put('\t')
                            .put((double) s.sumRes / (double) s.count).put('\t')
                            .put(s.users.size()).put('\n');
                }

                assertBatch(compiler, context, q09, q09Expected.toString());
                assertBatchToTop(compiler, context, q09, q09Expected.toString());
                assertBatch(compiler, context, q10, q10Expected.toString());
                assertBatchToTop(compiler, context, q10, q10Expected.toString());

                // Verify NULL group key (RegionID IS NULL) and all-NULL distinct group (RegionID = 999)
                // emit COUNT(DISTINCT UserID) = 0 while sibling COUNT(*)/SUM/AVG still count all rows.
                final StringSink q3Expected = new StringSink();
                q3Expected.put("RegionID\tSUM\tCOUNT\tAVG\tcount_distinct\n");
                for (int rid : new int[]{Numbers.INT_NULL, 0, 1, 229, 999}) {
                    final HitStats s = hitMap.get(rid);
                    if (s != null) {
                        q3Expected.put(s.regionId).put('\t')
                                .put(s.sumAdv).put('\t')
                                .put(s.count).put('\t')
                                .put((double) s.sumRes / (double) s.count).put('\t')
                                .put(s.users.size()).put('\n');
                    }
                }
                assertBatch(compiler, context, """
                        SELECT RegionID, SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth), COUNT(DISTINCT UserID)
                        FROM hits
                        WHERE RegionID IS NULL OR RegionID IN (229, 999, 0, 1)
                        GROUP BY RegionID
                        ORDER BY RegionID
                        """, q3Expected.toString());

                // Verify HAVING over distinct count and CTE/subquery wrapping.
                final List<HitStats> byRegion = new ArrayList<>(hitMap.values());
                byRegion.sort(Comparator.comparingInt(s -> s.regionId));
                final StringSink cteExpected = new StringSink();
                cteExpected.put("RegionID\tc\tu\n");
                for (HitStats s : byRegion) {
                    if (s.users.isEmpty() || s.users.size() > 50_000) {
                        cteExpected.put(s.regionId).put('\t').put(s.count).put('\t').put(s.users.size()).put('\n');
                    }
                }
                assertBatch(compiler, context, """
                        WITH agg AS (
                            SELECT RegionID, COUNT(*) AS c, COUNT(DISTINCT UserID) AS u
                            FROM hits
                            GROUP BY RegionID
                        )
                        SELECT RegionID, c, u FROM agg WHERE u = 0 OR u > 50_000 ORDER BY RegionID
                        """, cteExpected.toString());

                // Verify FILTER (WHERE ...) on COUNT(DISTINCT) and sibling aggregates.
                final List<HitStats> byFu = new ArrayList<>(hitMap.values());
                byFu.sort(Comparator.comparingInt((HitStats s) -> s.filterUsers.size()).reversed().thenComparingInt(s -> s.regionId));
                final StringSink filterExpected = new StringSink();
                filterExpected.put("RegionID\tfc\tfu\n");
                for (int i = 0; i < Math.min(20, byFu.size()); i++) {
                    final HitStats s = byFu.get(i);
                    filterExpected.put(s.regionId).put('\t').put(s.filterCount).put('\t').put(s.filterUsers.size()).put('\n');
                }
                assertBatch(compiler, context, """
                        SELECT
                            RegionID,
                            COUNT(*) FILTER (WHERE AdvEngineID > 2) AS fc,
                            COUNT(DISTINCT UserID) FILTER (WHERE AdvEngineID < 4) AS fu
                        FROM hits
                        GROUP BY RegionID
                        ORDER BY fu DESC, RegionID ASC
                        LIMIT 20
                        """, filterExpected.toString());
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testAllFixedTypesSparseKeysAndHighGroupCountSpreadPath() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Exercises:
                // 1) Sparse LONG keys (KeyToGroup::Hash fallback on bits == 0)
                // 2) High group cardinality (80K groups -> bits > 0 -> MergeDistinctToSpread -> Set::of_counted)
                // 3) All fixed-width distinct types: INT, LONG, SHORT, IPv4, DATE, TIMESTAMP, static SYMBOL
                // 4) Composite <= 8B keys (INT, INT) -> Word64 single-stage, and > 8B keys (INT, INT, INT) -> 2-stage fallback
                engine.execute("""
                        CREATE TABLE multi AS (
                            SELECT
                                CASE
                                    WHEN x <= 140_000 THEN (x % 32)::INT
                                    WHEN x % 997 = 0 THEN NULL::INT
                                    ELSE (x % 80_000)::INT
                                END AS k_high,
                                CASE WHEN x % 991 = 0 THEN NULL::LONG ELSE ((x % 256)::LONG * 1_000_000_007L) END AS k_sparse,
                                (x % 16)::INT AS k1,
                                (x % 32)::INT AS k2,
                                (x % 8)::INT AS k3,
                                CASE WHEN x % 23 = 0 THEN NULL::INT ELSE ((x * 13) % 70_000)::INT END AS d_int,
                                CASE WHEN x % 29 = 0 THEN NULL::LONG ELSE 5_000_000_000L + ((x * 17) % 120_000)::LONG END AS d_long,
                                ((x * 7) % 20_000 - 10_000)::SHORT AS d_short,
                                CASE WHEN x % 19 = 0 THEN NULL::IPv4 ELSE ((x % 60_000) + 1)::INT::IPv4 END AS d_ip,
                                CASE WHEN x % 31 = 0 THEN NULL::DATE ELSE ((x % 60_000) * 1_000L)::DATE END AS d_date,
                                CASE WHEN x % 37 = 0 THEN NULL::TIMESTAMP ELSE ((x % 60_000) * 1_000L)::TIMESTAMP END AS d_ts,
                                CASE WHEN x % 41 = 0 THEN NULL::SYMBOL ELSE concat('sym_', x % 5_000)::SYMBOL END AS d_sym,
                                CASE WHEN x % 43 = 0 THEN NULL::VARCHAR ELSE concat('vc_', x % 2_000)::VARCHAR END AS d_vc,
                                (x % 100)::LONG AS v,
                                timestamp_sequence('2024-02-01T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(260_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                // Composite 8B key stays single-stage; 12B key and VARCHAR distinct arg fall back to 2-stage.
                final String comp8Plan = explainBatch(compiler, context, "SELECT k1, k2, COUNT(DISTINCT d_long) FROM multi GROUP BY k1, k2");
                TestUtils.assertContains(comp8Plan, "count_distinct(d_long)");
                Assert.assertFalse(comp8Plan, comp8Plan.contains("distinct_arg"));

                final String comp12Plan = explainBatch(compiler, context, "SELECT k1, k2, k3, COUNT(DISTINCT d_long) FROM multi GROUP BY k1, k2, k3");
                TestUtils.assertContains(comp12Plan, "distinct_arg");

                final String vcPlan = explainBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_vc) FROM multi GROUP BY k1");
                TestUtils.assertContains(vcPlan, "distinct_arg");

                final class HighGroup {
                    final int key;
                    long count;
                    long sumV;
                    final Set<Long> dLong = new HashSet<>();
                    final Set<Integer> dInt = new HashSet<>();

                    HighGroup(int key) {
                        this.key = key;
                    }
                }
                final class SparseGroup {
                    final long key;
                    long sumV;
                    final Set<Long> dLong = new HashSet<>();

                    SparseGroup(long key) {
                        this.key = key;
                    }
                }
                final class CompGroup {
                    final int k1;
                    final int k2;
                    final int k3;
                    long count;
                    long sumV;
                    final Set<Long> dLong = new HashSet<>();

                    CompGroup(int k1, int k2, int k3) {
                        this.k1 = k1;
                        this.k2 = k2;
                        this.k3 = k3;
                    }
                }
                final Map<Integer, HighGroup> highGroups = new HashMap<>(100_000);
                final Map<Long, SparseGroup> sparseGroups = new HashMap<>(512);
                final Map<Long, CompGroup> comp2Groups = new HashMap<>(64);
                final Map<Long, CompGroup> comp3Groups = new HashMap<>(64);
                @SuppressWarnings("unchecked")
                final Set<Integer>[] k1Int = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Long>[] k1Long = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Short>[] k1Short = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Integer>[] k1Ip = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Long>[] k1Date = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Long>[] k1Ts = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Integer>[] k1Sym = new HashSet[16];
                @SuppressWarnings("unchecked")
                final Set<Integer>[] k1Vc = new HashSet[16];
                for (int i = 0; i < 16; i++) {
                    k1Int[i] = new HashSet<>();
                    k1Long[i] = new HashSet<>();
                    k1Short[i] = new HashSet<>();
                    k1Ip[i] = new HashSet<>();
                    k1Date[i] = new HashSet<>();
                    k1Ts[i] = new HashSet<>();
                    k1Sym[i] = new HashSet<>();
                    k1Vc[i] = new HashSet<>();
                }

                for (long x = 1; x <= 260_000; x++) {
                    final int kHigh;
                    if (x <= 140_000) {
                        kHigh = (int) (x % 32);
                    } else if (x % 997 == 0) {
                        kHigh = Numbers.INT_NULL;
                    } else {
                        kHigh = (int) (x % 80_000);
                    }
                    final long kSparse = x % 991 == 0 ? Numbers.LONG_NULL : (x % 256) * 1_000_000_007L;
                    final int k1 = (int) (x % 16);
                    final int k2 = (int) (x % 32);
                    final int k3 = (int) (x % 8);
                    final int dInt = x % 23 == 0 ? Numbers.INT_NULL : (int) ((x * 13L) % 70_000L);
                    final long dLong = x % 29 == 0 ? Numbers.LONG_NULL : 5_000_000_000L + ((x * 17L) % 120_000L);
                    final short dShort = (short) ((x * 7L) % 20_000L - 10_000L);
                    final int dIp = x % 19 == 0 ? Numbers.IPv4_NULL : (int) ((x % 60_000L) + 1);
                    final long dDate = x % 31 == 0 ? Numbers.LONG_NULL : (x % 60_000L) * 1_000L;
                    final long dTs = x % 37 == 0 ? Numbers.LONG_NULL : (x % 60_000L) * 1_000L;
                    final int dSym = x % 41 == 0 ? -1 : (int) (x % 5_000L);
                    final int dVc = x % 43 == 0 ? -1 : (int) (x % 2_000L);
                    final long v = x % 100L;

                    final HighGroup hg = highGroups.computeIfAbsent(kHigh, HighGroup::new);
                    hg.count++;
                    hg.sumV += v;
                    if (dLong != Numbers.LONG_NULL) {
                        hg.dLong.add(dLong);
                    }
                    if (dInt != Numbers.INT_NULL) {
                        hg.dInt.add(dInt);
                    }

                    final SparseGroup sg = sparseGroups.computeIfAbsent(kSparse, SparseGroup::new);
                    sg.sumV += v;
                    if (dLong != Numbers.LONG_NULL) {
                        sg.dLong.add(dLong);
                    }

                    if (dInt != Numbers.INT_NULL) {
                        k1Int[k1].add(dInt);
                    }
                    if (dLong != Numbers.LONG_NULL) {
                        k1Long[k1].add(dLong);
                    }
                    k1Short[k1].add(dShort);
                    if (dIp != Numbers.IPv4_NULL) {
                        k1Ip[k1].add(dIp);
                    }
                    if (dDate != Numbers.LONG_NULL) {
                        k1Date[k1].add(dDate);
                    }
                    if (dTs != Numbers.LONG_NULL) {
                        k1Ts[k1].add(dTs);
                    }
                    if (dSym >= 0) {
                        k1Sym[k1].add(dSym);
                    }
                    if (dVc >= 0) {
                        k1Vc[k1].add(dVc);
                    }

                    final long c2Key = (((long) k1) << 32) | (k2 & 0xFFFF_FFFFL);
                    final CompGroup c2 = comp2Groups.computeIfAbsent(c2Key, key -> new CompGroup(k1, k2, 0));
                    c2.count++;
                    c2.sumV += v;
                    if (dLong != Numbers.LONG_NULL) {
                        c2.dLong.add(dLong);
                    }

                    final long c3Key = (((long) k1) << 16) | (((long) k2) << 8) | k3;
                    final CompGroup c3 = comp3Groups.computeIfAbsent(c3Key, key -> new CompGroup(k1, k2, k3));
                    if (dLong != Numbers.LONG_NULL) {
                        c3.dLong.add(dLong);
                    }
                }

                // High group-count (80K groups) -> bits > 0 MergeDistinctToSpread path (Q09 & Q10 shapes)
                final List<HighGroup> highByLong = new ArrayList<>(highGroups.values());
                highByLong.sort(Comparator.comparingInt((HighGroup g) -> g.dLong.size()).reversed().thenComparingInt(g -> g.key));
                final StringSink qHighLong = new StringSink();
                qHighLong.put("k_high\tu\n");
                for (int i = 0; i < 25; i++) {
                    final HighGroup g = highByLong.get(i);
                    qHighLong.put(g.key).put('\t').put(g.dLong.size()).put('\n');
                }
                assertBatch(compiler, context,
                        "SELECT k_high, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k_high ORDER BY u DESC, k_high ASC LIMIT 25",
                        qHighLong.toString());

                final List<HighGroup> highByInt = new ArrayList<>(highGroups.values());
                highByInt.sort(Comparator.comparingInt((HighGroup g) -> g.dInt.size()).reversed().thenComparingInt(g -> g.key));
                final StringSink qHighInt = new StringSink();
                qHighInt.put("k_high\tSUM\tCOUNT\tu\n");
                for (int i = 0; i < 25; i++) {
                    final HighGroup g = highByInt.get(i);
                    qHighInt.put(g.key).put('\t').put(g.sumV).put('\t').put(g.count).put('\t').put(g.dInt.size()).put('\n');
                }
                assertBatch(compiler, context,
                        "SELECT k_high, SUM(v), COUNT(*), COUNT(DISTINCT d_int) AS u FROM multi GROUP BY k_high ORDER BY u DESC, k_high ASC LIMIT 25",
                        qHighInt.toString());

                // Sparse LONG keys -> KeyToGroup::Hash path
                final List<SparseGroup> sparseList = new ArrayList<>(sparseGroups.values());
                sparseList.sort(Comparator.comparingLong(g -> g.key));
                final StringSink qSparse = new StringSink();
                qSparse.put("k_sparse\tu\tSUM\n");
                for (int i = 0; i < 30; i++) {
                    final SparseGroup g = sparseList.get(i);
                    qSparse.put(g.key).put('\t').put(g.dLong.size()).put('\t').put(g.sumV).put('\n');
                }
                assertBatch(compiler, context,
                        "SELECT k_sparse, COUNT(DISTINCT d_long) AS u, SUM(v) FROM multi GROUP BY k_sparse ORDER BY k_sparse LIMIT 30",
                        qSparse.toString());

                // All fixed-width distinct value kinds + VARCHAR fallback
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_int) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Int));
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Long));
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_short) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Short));
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_ip) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Ip));
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_date) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Date));
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_ts) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Ts));
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_sym) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Sym));

                // Composite <= 8B key (Word64) with sibling aggregates
                final List<CompGroup> c2List = new ArrayList<>(comp2Groups.values());
                c2List.sort(Comparator.comparingInt((CompGroup g) -> g.k1).thenComparingInt(g -> g.k2));
                final StringSink qComp2 = new StringSink();
                qComp2.put("k1\tk2\tc\tsv\tu\n");
                for (int i = 0; i < 30; i++) {
                    final CompGroup g = c2List.get(i);
                    qComp2.put(g.k1).put('\t').put(g.k2).put('\t').put(g.count).put('\t').put(g.sumV).put('\t').put(g.dLong.size()).put('\n');
                }
                assertBatch(compiler, context,
                        "SELECT k1, k2, COUNT(*) AS c, SUM(v) AS sv, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k1, k2 ORDER BY k1, k2 LIMIT 30",
                        qComp2.toString());

                // > 8B key fallback and VARCHAR fallback
                final List<CompGroup> c3List = new ArrayList<>(comp3Groups.values());
                c3List.sort(Comparator.comparingInt((CompGroup g) -> g.k1).thenComparingInt(g -> g.k2).thenComparingInt(g -> g.k3));
                final StringSink qComp3 = new StringSink();
                qComp3.put("k1\tk2\tk3\tu\n");
                for (int i = 0; i < 20; i++) {
                    final CompGroup g = c3List.get(i);
                    qComp3.put(g.k1).put('\t').put(g.k2).put('\t').put(g.k3).put('\t').put(g.dLong.size()).put('\n');
                }
                assertBatch(compiler, context,
                        "SELECT k1, k2, k3, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k1, k2, k3 ORDER BY k1, k2, k3 LIMIT 20",
                        qComp3.toString());
                assertBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_vc) AS u FROM multi GROUP BY k1 ORDER BY k1", formatK1Sets(k1Vc));
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testEmptySingleRowBindReuseAndParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE empty_t (k INT, d LONG, v INT)", context);
                engine.execute("CREATE TABLE one_t (k INT, d LONG, v INT)", context);
                engine.execute("INSERT INTO one_t VALUES (42, NULL, 10)", context);
                engine.execute("CREATE TABLE one_nonnull (k INT, d LONG, v INT)", context);
                engine.execute("INSERT INTO one_nonnull VALUES (NULL, 7, 10)", context);

                assertBatch(compiler, context, "SELECT k, COUNT(DISTINCT d) FROM empty_t GROUP BY k", "k\tcount_distinct\n");
                assertBatch(compiler, context, "SELECT COUNT(DISTINCT d) FROM empty_t", "count_distinct\n0\n");
                assertBatch(compiler, context, "SELECT k, COUNT(*), SUM(v), COUNT(DISTINCT d) FROM one_t GROUP BY k",
                        "k\tCOUNT\tSUM\tcount_distinct\n42\t1\t10\t0\n");
                assertBatch(compiler, context, "SELECT k, COUNT(*), SUM(v), COUNT(DISTINCT d) FROM one_nonnull GROUP BY k",
                        "k\tCOUNT\tSUM\tcount_distinct\nnull\t1\t10\t1\n");

                // Parquet table + bind-variable reuse across executions
                engine.execute("""
                        CREATE TABLE pq AS (
                            SELECT
                                CASE WHEN x % 3 = 0 THEN 229::INT ELSE (x % 300)::INT END AS k,
                                CASE WHEN x % 17 = 0 THEN NULL::LONG ELSE ((x * 29) % 55_000)::LONG END AS d,
                                (x % 10)::INT AS v,
                                timestamp_sequence('2024-03-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(120_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-03-01'", context);

                final String expectedPqAll = computePqExpected(0, 15, true);
                assertBatch(compiler, context, """
                        SELECT k, COUNT(*) AS c, SUM(v) AS sv, COUNT(DISTINCT d) AS u
                        FROM pq
                        GROUP BY k
                        ORDER BY u DESC, k ASC
                        LIMIT 15
                        """, expectedPqAll);

                // Reuse compiled factory with changing bind variables
                final BindVariableServiceImpl bindService = new BindVariableServiceImpl(configuration);
                final SqlExecutionContextImpl bindCtx = new SqlExecutionContextImpl(engine, 4)
                        .with(context.getSecurityContext(), bindService, null, -1, null);
                final String bindSql = """
                        SELECT k, COUNT(*) AS c, COUNT(DISTINCT d) AS u
                        FROM pq
                        WHERE v >= $1
                        GROUP BY k
                        ORDER BY u DESC, k ASC
                        LIMIT 10
                        """;
                final String expected0 = computePqExpected(0, 10, false);
                final String expected5 = computePqExpected(5, 10, false);

                bindCtx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(bindSql, bindCtx).getRecordCursorFactory()) {
                    bindService.setInt(0, 0);
                    Assert.assertEquals(expected0, printFactory(factory, bindCtx));
                    assertZeroTrackedMemory(bindCtx);
                    bindService.setInt(0, 5);
                    Assert.assertEquals(expected5, printFactory(factory, bindCtx));
                    assertZeroTrackedMemory(bindCtx);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSameRowCellErrorTieBreakingNonStaticSymbolAndTimestampNano() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Non-static computed SYMBOL stays single-stage (executed via shared per-execution Dictionary),
                // and TIMESTAMP_NS runs single-stage on the fixed-width partitioned distinct kernel.
                engine.execute("""
                        CREATE TABLE ns_sym AS (
                            SELECT
                                (x % 32)::INT AS k,
                                concat('v_', x % 500)::VARCHAR AS vc,
                                CASE WHEN x % 17 = 0 THEN NULL::TIMESTAMP_NS ELSE (x * 1_000_000L)::TIMESTAMP_NS END AS ts_ns,
                                timestamp_sequence('2024-04-01T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(80_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                @SuppressWarnings("unchecked")
                final Set<Integer>[] vcSets = new HashSet[32];
                final long[] tsNanoCounts = new long[32];
                for (int k = 0; k < 32; k++) {
                    vcSets[k] = new HashSet<>();
                }
                for (long x = 1; x <= 80_000; x++) {
                    final int k = (int) (x % 32);
                    vcSets[k].add((int) (x % 500));
                    if (x % 17 != 0) {
                        tsNanoCounts[k]++;
                    }
                }
                final StringSink vcExpected = new StringSink();
                vcExpected.put("k\tcount_distinct\n");
                final StringSink tsNanoExpected = new StringSink();
                tsNanoExpected.put("k\tcount_distinct\n");
                for (int k = 0; k < 32; k++) {
                    vcExpected.put(k).put('\t').put(vcSets[k].size()).put('\n');
                    tsNanoExpected.put(k).put('\t').put(tsNanoCounts[k]).put('\n');
                }

                final String nonStaticSymPlan = explainBatch(compiler, context, "SELECT k, COUNT(DISTINCT vc::SYMBOL) FROM ns_sym GROUP BY k");
                Assert.assertFalse(nonStaticSymPlan, nonStaticSymPlan.contains("distinct_arg"));
                assertBatch(compiler, context, "SELECT k, COUNT(DISTINCT vc::SYMBOL) FROM ns_sym GROUP BY k ORDER BY k", vcExpected.toString());

                final String tsNanoPlan = explainBatch(compiler, context, "SELECT k, COUNT(DISTINCT ts_ns) FROM ns_sym GROUP BY k");
                TestUtils.assertContains(tsNanoPlan, "count_distinct(ts_ns)");
                Assert.assertFalse(tsNanoPlan, tsNanoPlan.contains("distinct_arg"));
                assertBatch(compiler, context, "SELECT k, COUNT(DISTINCT ts_ns) FROM ns_sym GROUP BY k ORDER BY k", tsNanoExpected.toString());

                // Same-row CellError tie-breaking and empty-FILTER short-circuiting after crossing the
                // 256 KiB partitioned-distinct switch threshold (serial 1 worker for deterministic order).
                // Rows 1..75_000 carry unique LONG values across 32 keys (> 256 KiB distinct heap), while
                // row 80_000 fails CHAR -> INT conversion with 'x' in ca and 'y' in cb.
                engine.execute("""
                        CREATE TABLE ce_t AS (
                            SELECT
                                x AS id,
                                (x % 32)::INT AS k,
                                CASE WHEN x = 80_000 THEN 'x' ELSE '1' END AS ca,
                                CASE WHEN x = 80_000 THEN 'y' ELSE '1' END AS cb,
                                x + 5_000_000_000L AS d,
                                (x % 10)::LONG AS v,
                                timestamp_sequence('2024-05-01T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(85_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                final long[] ceSumV = new long[32];
                final long[] ceDist = new long[32];
                for (long x = 1; x <= 85_000; x++) {
                    final int k = (int) (x % 32);
                    ceSumV[k] += x % 10;
                    if (x <= 75_000) {
                        ceDist[k]++;
                    }
                }
                final StringSink ceExpected = new StringSink();
                ceExpected.put("k\tSUM\tcount_distinct\n");
                for (int k = 0; k < 32; k++) {
                    ceExpected.put(k).put('\t').put(ceSumV[k]).put('\t').put(ceDist[k]).put('\n');
                }

                try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 0)
                        .with(context.getSecurityContext())) {
                    // Rows 1..75_000 activate part_distinct; the later 4_096-row batch holding id = 80_000
                    // has an empty FILTER selection and skips load_input without throwing on cb::INT.
                    assertBatch(compiler, serialCtx, """
                            SELECT k, SUM(v), COUNT(DISTINCT d + (cb::INT)) FILTER (WHERE id <= 75_000)
                            FROM ce_t
                            GROUP BY k
                            ORDER BY k
                            """, ceExpected.toString());

                    // Same row (id = 80_000) fails in both SUM and COUNT(DISTINCT): earlier aggregate wins.
                    final String sumFirstSql = "SELECT k, SUM(d + (ca::INT)), COUNT(DISTINCT d + (cb::INT)) FROM ce_t GROUP BY k";
                    final String distFirstSql = "SELECT k, COUNT(DISTINCT d + (cb::INT)), SUM(d + (ca::INT)) FROM ce_t GROUP BY k";

                    final String actualSumFirst = runExpectingError(compiler, serialCtx, sumFirstSql);
                    TestUtils.assertContains(actualSumFirst, "inconvertible value: x [CHAR -> INT]");
                    assertZeroTrackedMemory(serialCtx);

                    final String actualDistFirst = runExpectingError(compiler, serialCtx, distFirstSql);
                    TestUtils.assertContains(actualDistFirst, "inconvertible value: y [CHAR -> INT]");
                    Assert.assertNotEquals(actualSumFirst, actualDistFirst);
                    assertZeroTrackedMemory(serialCtx);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static String computePqExpected(int minV, int limit, boolean includeSumV) {
        final class PqGroup {
            final int k;
            long count;
            long sumV;
            final Set<Long> distinct = new HashSet<>();

            PqGroup(int k) {
                this.k = k;
            }
        }
        final Map<Integer, PqGroup> groups = new HashMap<>();
        for (long x = 1; x <= 120_000; x++) {
            final int v = (int) (x % 10);
            if (v < minV) {
                continue;
            }
            final int k = x % 3 == 0 ? 229 : (int) (x % 300);
            final long d = x % 17 == 0 ? Numbers.LONG_NULL : (x * 29L) % 55_000L;
            final PqGroup g = groups.computeIfAbsent(k, PqGroup::new);
            g.count++;
            g.sumV += v;
            if (d != Numbers.LONG_NULL) {
                g.distinct.add(d);
            }
        }
        final List<PqGroup> sorted = new ArrayList<>(groups.values());
        sorted.sort(Comparator.comparingInt((PqGroup g) -> g.distinct.size()).reversed().thenComparingInt(g -> g.k));
        final StringSink out = new StringSink();
        out.put(includeSumV ? "k\tc\tsv\tu\n" : "k\tc\tu\n");
        for (int i = 0; i < Math.min(limit, sorted.size()); i++) {
            final PqGroup g = sorted.get(i);
            out.put(g.k).put('\t').put(g.count).put('\t');
            if (includeSumV) {
                out.put(g.sumV).put('\t');
            }
            out.put(g.distinct.size()).put('\n');
        }
        return out.toString();
    }

    private static String formatK1Sets(Set<?>[] sets) {
        final StringSink out = new StringSink();
        out.put("k1\tu\n");
        for (int k1 = 0; k1 < sets.length; k1++) {
            out.put(k1).put('\t').put(sets[k1].size()).put('\n');
        }
        return out.toString();
    }

    private static String runExpectingError(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    // drain until error
                }
            }
        } catch (Exception e) {
            return e.getMessage();
        } finally {
            context.setQueryEngine(prev);
        }
        Assert.fail("expected error for: " + sql);
        return "";
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals(0, tracker.getUsed());
        }
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink out = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, out);
            return out.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String printCursor(RecordCursor cursor, RecordMetadata metadata) {
        final StringSink out = new StringSink();
        CursorPrinter.println(metadata, out);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, out);
        }
        return out.toString();
    }

    private static String printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return printCursor(cursor, factory.getMetadata());
        }
    }

    private void assertBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final String actual = printFactory(factory, context);
                Assert.assertEquals(sql + " (run " + run + ")", expected, actual);
                assertZeroTrackedMemory(context);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private void assertBatchToTop(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(sql + " (pass 1)", expected, printCursor(cursor, metadata));
                cursor.toTop();
                Assert.assertEquals(sql + " (after toTop)", expected, printCursor(cursor, metadata));
            }
            assertZeroTrackedMemory(context);
        } finally {
            context.setQueryEngine(prev);
        }
    }
}
