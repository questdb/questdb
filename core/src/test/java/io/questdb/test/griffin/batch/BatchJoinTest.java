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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Hash joins and joins without an equality at the shapes of data that decide how their build side is laid out: a key that
 * most rows have, no rows at all, an input in time order. Each query runs in the drivers of 4 workers and on the thread of
 * the query, and its rows are checked against independently computed expectations.
 */
public class BatchJoinTest extends AbstractCairoTest {
    // the kinds that return rows of p with rows of b
    private static final String[] JOINS = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};

    @Test
    public void testBuildsThatHoldNoRow() throws Exception {
        // b has no row, no partition that its interval keeps, no row that its filter keeps, or only rows with NULL keys; and
        // the segment that collects it finds nothing to read, or only NULL keys (which match NULL keys in QuestDB)
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 40)::INT END k, x::VARCHAR s, "
                    + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (x % 40)::INT k, x::VARCHAR s, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE none (v LONG, k INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] pUnmatchedDetailArr = new String[3_000];
            final String[] pUnmatchedIdVArr = new String[3_000];
            final String[] pAllIdsArr = new String[3_000];
            for (int id = 1; id <= 3_000; id++) {
                pUnmatchedDetailArr[id - 1] = id + "\t" + id + "\tnull\t";
                pUnmatchedIdVArr[id - 1] = id + "\tnull";
                pAllIdsArr[id - 1] = Integer.toString(id);
            }
            final String pUnmatchedDetail = formatSorted("id\ts\tv\ts1", pUnmatchedDetailArr);
            final String pUnmatchedIdV = formatSorted("id\tv", pUnmatchedIdVArr);
            final String pAllIds = formatSorted("id", pAllIdsArr);
            for (String build : new String[]{"none", "(SELECT * FROM b WHERE ts IN '2030')", "(SELECT * FROM b WHERE v < 0)",
                    "(SELECT v, NULL::INT k, s, ts FROM b)"}) {
                final boolean isEmpty = !build.contains("NULL");
                String nullJoinDetail = null;
                String nullLeftDetail = null;
                if (!isEmpty) {
                    // 600 NULL-key p rows (id = 5, 10, ..., 3000) match all 3_000 NULL-key b rows
                    final String[] joinArr = new String[600 * 3_000];
                    int pos = 0;
                    for (int id = 5; id <= 3_000; id += 5) {
                        final String prefix = id + "\t" + id + "\t";
                        for (int v = 1; v <= 3_000; v++) {
                            joinArr[pos++] = prefix + v + "\t" + v;
                        }
                    }
                    nullJoinDetail = formatSorted("id\ts\tv\ts1", joinArr);
                    final String[] leftArr = Arrays.copyOf(joinArr, joinArr.length + 2_400);
                    for (int id = 1; id <= 3_000; id++) {
                        if (id % 5 != 0) {
                            leftArr[pos++] = id + "\t" + id + "\tnull\t";
                        }
                    }
                    nullLeftDetail = formatSorted("id\ts\tv\ts1", leftArr);
                }
                for (String join : JOINS) {
                    final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                    final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                    final String keyed = "FROM p " + join + " " + build + " b ON p.k = b.k";
                    if (isEmpty) {
                        assertExpected("SELECT p.id, p.s, b.v, b.s " + keyed, isLeft ? pUnmatchedDetail : "id\ts\tv\ts1\n", compiler, context);
                        assertExpected("SELECT count(*) " + keyed, isLeft ? "count\n3000" : "count\n0", compiler, context);
                        assertExpected("SELECT p.id, b.v " + keyed + " AND b.v > p.id", isLeft ? pUnmatchedIdV : "id\tv\n", compiler, context);
                        assertExpected("SELECT b.k, sum(p.id) s, count(b.v) c " + keyed + " GROUP BY b.k",
                                isLeft ? "k\ts\tc\nnull\t4501500\t0" : "k\ts\tc\n", compiler, context);
                        final String keyless = "FROM p " + join + " " + build + " b ON p.id < b.v";
                        assertExpected("SELECT p.id, p.s, b.v, b.s " + keyless, isLeft ? pUnmatchedDetail : "id\ts\tv\ts1\n", compiler, context);
                        assertExpected("SELECT count(*) " + keyless, isLeft ? "count\n3000" : "count\n0", compiler, context);
                    } else {
                        assertExpected("SELECT p.id, p.s, b.v, b.s " + keyed, isLeft ? nullLeftDetail : nullJoinDetail, compiler, context);
                        assertExpected("SELECT count(*) " + keyed, isLeft ? "count\n1802400" : "count\n1800000", compiler, context);
                        final int matchedGt = 898_500;
                        final int extraLeft = isLeft ? 2_401 : 0;
                        final int extraRight = isRight ? 5 : 0;
                        final String[] gtArr = new String[matchedGt + extraLeft + extraRight];
                        int pos = 0;
                        for (int id = 5; id < 3_000; id += 5) {
                            final String prefix = id + "\t";
                            for (int v = id + 1; v <= 3_000; v++) {
                                gtArr[pos++] = prefix + v;
                            }
                        }
                        if (isLeft) {
                            for (int id = 1; id <= 3_000; id++) {
                                if (id % 5 != 0 || id == 3_000) {
                                    gtArr[pos++] = id + "\tnull";
                                }
                            }
                        }
                        if (isRight) {
                            for (int v = 1; v <= 5; v++) {
                                gtArr[pos++] = "null\t" + v;
                            }
                        }
                        assertExpected("SELECT p.id, b.v " + keyed + " AND b.v > p.id", formatSorted("id\tv", gtArr), compiler, context);
                        assertExpected("SELECT b.k, sum(p.id) s, count(b.v) c " + keyed + " GROUP BY b.k",
                                isLeft ? "k\ts\tc\nnull\t2708100000\t1800000" : "k\ts\tc\nnull\t2704500000\t1800000", compiler, context);
                    }
                }
                nullJoinDetail = null;
                nullLeftDetail = null;
                if (isEmpty) {
                    assertExpected("SELECT p.id, b.v FROM p CROSS JOIN " + build + " b", "id\tv\n", compiler, context);
                    assertExpected("SELECT count(*) FROM p CROSS JOIN " + build + " b", "count\n0", compiler, context);
                    assertExpected("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM " + build + " b WHERE b.k = p.k)", "id\n", compiler, context);
                    assertExpected("SELECT p.id FROM p WHERE NOT EXISTS (SELECT 1 FROM " + build + " b WHERE b.k = p.k)", pAllIds, compiler, context);
                    assertExpected("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM " + build + " b WHERE b.v > p.id)", "id\n", compiler, context);
                    assertExpected("SELECT p.id FROM p WHERE NOT EXISTS (SELECT 1 FROM " + build + " b WHERE b.v > p.id)", pAllIds, compiler, context);
                    // no value compares with that of a sub-query that finds none
                    assertExpected("SELECT p.id FROM p WHERE p.id > (SELECT max(v) FROM " + build + " b)", "id\n", compiler, context);
                }
                // the empty side probes, and the other is the build
                String nullRevJoin = null;
                String nullRevRight = null;
                if (!isEmpty) {
                    final String[] revJoinArr = new String[600 * 3_000];
                    int pos = 0;
                    for (int id = 5; id <= 3_000; id += 5) {
                        final String prefix = id + "\t";
                        for (int v = 1; v <= 3_000; v++) {
                            revJoinArr[pos++] = prefix + v;
                        }
                    }
                    nullRevJoin = formatSorted("id\tv", revJoinArr);
                    final String[] revRightArr = Arrays.copyOf(revJoinArr, revJoinArr.length + 2_400);
                    for (int id = 1; id <= 3_000; id++) {
                        if (id % 5 != 0) {
                            revRightArr[pos++] = id + "\tnull";
                        }
                    }
                    nullRevRight = formatSorted("id\tv", revRightArr);
                }
                for (String join : JOINS) {
                    final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                    final String expectedRev = isEmpty
                            ? (isRight ? pUnmatchedIdV : "id\tv\n")
                            : (isRight ? nullRevRight : nullRevJoin);
                    assertExpected("SELECT p.id, b.v FROM " + build + " b " + join + " p ON p.k = b.k", expectedRev, compiler, context);
                }
            }
        });
    }

    @Test
    public void testEitherInputIsBuilt() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 40 = 0 THEN NULL ELSE x % 900 END)::INT k, rnd_varchar(1, 20, 2) t FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 30 = 0 THEN NULL ELSE x % 1_300 END)::INT k, rnd_varchar(1, 20, 2) t FROM long_sequence(7_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT x w, (x * 3 % 1_000)::INT k FROM long_sequence(600))", context);

            final int pN = 5_000;
            final int bN = 7_000;
            final Integer[] pK = new Integer[pN];
            final Utf8String[] pT = new Utf8String[pN];
            scan("SELECT id, k, t FROM p", compiler, context, (rec, meta) -> {
                final int idx = (int) rec.getLong(0) - 1;
                final int k = rec.getInt(1);
                pK[idx] = k == Numbers.INT_NULL ? null : k;
                pT[idx] = Utf8s.toUtf8String(rec.getVarcharA(2));
            });
            final Integer[] bK = new Integer[bN];
            final Utf8String[] bT = new Utf8String[bN];
            scan("SELECT v, k, t FROM b", compiler, context, (rec, meta) -> {
                final int idx = (int) rec.getLong(0) - 1;
                final int k = rec.getInt(1);
                bK[idx] = k == Numbers.INT_NULL ? null : k;
                bT[idx] = Utf8s.toUtf8String(rec.getVarcharA(2));
            });
            final Map<Integer, List<Integer>> bByK = new HashMap<>();
            for (int bi = 0; bi < bN; bi++) {
                bByK.computeIfAbsent(bK[bi], _ -> new ArrayList<>()).add(bi);
            }
            // c.k = (w * 3) % 1_000 for w = 1..600 (all distinct, never null)
            final Map<Integer, Long> cWByK = new HashMap<>();
            for (int w = 1; w <= 600; w++) {
                cWByK.put((w * 3) % 1_000, (long) w);
            }
            // Materialize pc = p JOIN c ON p.k = c.k
            final List<Integer> pcPIdx = new ArrayList<>();
            final List<Long> pcW = new ArrayList<>();
            for (int pi = 0; pi < pN; pi++) {
                if (pK[pi] != null) {
                    final Long cw = cWByK.get(pK[pi]);
                    if (cw != null) {
                        pcPIdx.add(pi);
                        pcW.add(cw);
                    }
                }
            }

            final String[] conditions = {
                    "p.k = b.k",
                    "p.k = b.k AND p.t < b.t",
                    "p.k = b.k AND p.id % 3 = 0",
                    "p.k = b.k AND b.v % 3 = 0",
                    "p.id = b.v * 2 + 1 AND p.t > b.t",
                    "p.id > b.v * 700"
            };
            for (String join : JOINS) {
                final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                for (int ci = 0; ci < conditions.length; ci++) {
                    final String condition = conditions[ci];
                    final boolean[] bMatched = new boolean[bN];
                    final List<String> detail = new ArrayList<>();
                    final Map<Integer, GroupStats> groups = new HashMap<>();
                    long cnt = 0;

                    for (int pi = 0; pi < pN; pi++) {
                        final long pId = pi + 1L;
                        final Integer pk = pK[pi];
                        final Utf8String pt = pT[pi];
                        boolean hasMatch = false;
                        if (ci <= 3) {
                            final List<Integer> candidates = bByK.get(pk);
                            if (candidates != null) {
                                for (int bi : candidates) {
                                    final long bV = bi + 1L;
                                    final boolean ok = switch (ci) {
                                        case 0 -> true;
                                        case 1 -> pt != null && bT[bi] != null && Utf8s.compare(pt, bT[bi]) < 0;
                                        case 2 -> pId % 3 == 0;
                                        default -> bV % 3 == 0;
                                    };
                                    if (ok) {
                                        hasMatch = true;
                                        bMatched[bi] = true;
                                        cnt++;
                                        detail.add(pId + "\t" + utf8OrEmpty(pt) + "\t" + bV + "\t" + utf8OrEmpty(bT[bi]));
                                        groups.computeIfAbsent(pk, _ -> new GroupStats()).add(bV, bT[bi]);
                                    }
                                }
                            }
                        } else if (ci == 4) {
                            if ((pId & 1) == 1 && pId >= 3) {
                                final int bi = (int) ((pId - 1) / 2) - 1;
                                if (bi >= 0 && bi < bN && pt != null && bT[bi] != null && Utf8s.compare(pt, bT[bi]) > 0) {
                                    hasMatch = true;
                                    bMatched[bi] = true;
                                    cnt++;
                                    detail.add(pId + "\t" + utf8OrEmpty(pt) + "\t" + (bi + 1L) + "\t" + utf8OrEmpty(bT[bi]));
                                    groups.computeIfAbsent(pk, _ -> new GroupStats()).add(bi + 1L, bT[bi]);
                                }
                            }
                        } else {
                            // p.id > b.v * 700 -> only b.v in 1..7 can satisfy b.v * 700 < 5_000
                            final int maxBV = (int) ((pId - 1) / 700);
                            for (int bV = 1; bV <= maxBV && bV <= bN; bV++) {
                                final int bi = bV - 1;
                                hasMatch = true;
                                bMatched[bi] = true;
                                cnt++;
                                detail.add(pId + "\t" + utf8OrEmpty(pt) + "\t" + bV + "\t" + utf8OrEmpty(bT[bi]));
                                groups.computeIfAbsent(pk, _ -> new GroupStats()).add(bV, bT[bi]);
                            }
                        }
                        if (!hasMatch && isLeft) {
                            cnt++;
                            detail.add(pId + "\t" + utf8OrEmpty(pt) + "\tnull\t");
                            groups.computeIfAbsent(pk, _ -> new GroupStats()).addNull();
                        }
                    }
                    if (isRight) {
                        for (int bi = 0; bi < bN; bi++) {
                            if (!bMatched[bi]) {
                                final long bV = bi + 1L;
                                cnt++;
                                detail.add("null\t\t" + bV + "\t" + utf8OrEmpty(bT[bi]));
                                groups.computeIfAbsent(null, _ -> new GroupStats()).add(bV, bT[bi]);
                            }
                        }
                    }
                    final String expectedCount = "count\n" + cnt;
                    final String expectedDetail = formatSorted("id\tt\tv\tbt", detail);
                    final List<String> groupLines = new ArrayList<>(groups.size());
                    for (Map.Entry<Integer, GroupStats> e : groups.entrySet()) {
                        final GroupStats g = e.getValue();
                        groupLines.add(nullableInt(e.getKey()) + "\t" + g.count + "\t" + (g.hasSum ? Long.toString(g.sum) : "null") + "\t" + utf8OrEmpty(g.maxText));
                    }
                    final String expectedGroup = formatSorted("k\tc\ts\tm", groupLines);

                    for (String hint : new String[]{"/*+ leading(p b) */ ", "/*+ leading(b p) */ "}) {
                        final String joined = " FROM p " + join + " b ON " + condition;
                        assertExpected("SELECT " + hint + "count(*)" + joined, expectedCount, compiler, context);
                        assertExpected("SELECT " + hint + "p.id, p.t, b.v, b.t bt" + joined, expectedDetail, compiler, context);
                        assertExpected("SELECT " + hint + "p.k, count(*) c, sum(b.v) s, max(b.t) m" + joined + " GROUP BY p.k", expectedGroup, compiler, context);
                    }

                    // 3-way join: (p JOIN c ON p.k = c.k) <join> b ON <condition>
                    final boolean[] bMatched3 = new boolean[bN];
                    long n3 = 0;
                    long sumI = 0;
                    long sumV = 0;
                    long sumW = 0;
                    boolean hasI = false;
                    boolean hasV = false;
                    boolean hasW = false;
                    for (int idx = 0, sz = pcPIdx.size(); idx < sz; idx++) {
                        final int pi = pcPIdx.get(idx);
                        final long pId = pi + 1L;
                        final long cW = pcW.get(idx);
                        final Integer pk = pK[pi];
                        final Utf8String pt = pT[pi];
                        boolean hasMatch = false;
                        if (ci <= 3) {
                            final List<Integer> candidates = bByK.get(pk);
                            if (candidates != null) {
                                for (int bi : candidates) {
                                    final long bV = bi + 1L;
                                    final boolean ok = switch (ci) {
                                        case 0 -> true;
                                        case 1 -> pt != null && bT[bi] != null && Utf8s.compare(pt, bT[bi]) < 0;
                                        case 2 -> pId % 3 == 0;
                                        default -> bV % 3 == 0;
                                    };
                                    if (ok) {
                                        hasMatch = true;
                                        bMatched3[bi] = true;
                                        n3++;
                                        sumI += pId;
                                        sumV += bV;
                                        sumW += cW;
                                        hasI = hasV = hasW = true;
                                    }
                                }
                            }
                        } else if (ci == 4) {
                            if ((pId & 1) == 1 && pId >= 3) {
                                final int bi = (int) ((pId - 1) / 2) - 1;
                                if (bi >= 0 && bi < bN && pt != null && bT[bi] != null && Utf8s.compare(pt, bT[bi]) > 0) {
                                    hasMatch = true;
                                    bMatched3[bi] = true;
                                    n3++;
                                    sumI += pId;
                                    sumV += bi + 1L;
                                    sumW += cW;
                                    hasI = hasV = hasW = true;
                                }
                            }
                        } else {
                            final int maxBV = (int) ((pId - 1) / 700);
                            for (int bV = 1; bV <= maxBV && bV <= bN; bV++) {
                                final int bi = bV - 1;
                                hasMatch = true;
                                bMatched3[bi] = true;
                                n3++;
                                sumI += pId;
                                sumV += bV;
                                sumW += cW;
                                hasI = hasV = hasW = true;
                            }
                        }
                        if (!hasMatch && isLeft) {
                            n3++;
                            sumI += pId;
                            sumW += cW;
                            hasI = hasW = true;
                        }
                    }
                    if (isRight) {
                        for (int bi = 0; bi < bN; bi++) {
                            if (!bMatched3[bi]) {
                                n3++;
                                sumV += bi + 1L;
                                hasV = true;
                            }
                        }
                    }
                    final String expected3 = "n\ti\tv\tw\n" + n3 + "\t"
                            + (hasI ? Long.toString(sumI) : "null") + "\t"
                            + (hasV ? Long.toString(sumV) : "null") + "\t"
                            + (hasW ? Long.toString(sumW) : "null");
                    // the step behind another one builds the joined rows
                    assertExpected("SELECT /*+ leading(c p b) */ count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.k = c.k " + join + " b ON " + condition, expected3, compiler, context);
                    assertExpected("SELECT /*+ leading(b (p c)) */ count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.k = c.k " + join + " b ON " + condition, expected3, compiler, context);
                }
            }
        });
    }

    @Test
    public void testFilterBetweenARightJoinAndTheCrossJoinAfterIt() throws Exception {
        // the CROSS JOIN runs after the RIGHT or FULL one, which reads no row while the CROSS JOIN has none, and the driver
        // of both also evaluates the filter between them, which one thread alone can
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE f AS (SELECT x v, (x % 5)::INT k, (x % 3)::INT j FROM long_sequence(30))", context);
            final String[] filters = {
                    "a.v >= (SELECT avg(v) FROM f)",
                    "a.v >= (SELECT avg(v) FROM f) OR a.v IS NULL",
                    "a.v >= (SELECT avg(v) FROM f) AND b.j = a.j",
                    "a.v > 3 OR c.v > 4"
            };
            for (String join : new String[]{"RIGHT JOIN", "FULL JOIN"}) {
                for (String cross : new String[]{"f", "(SELECT * FROM f WHERE v > 30)"}) {
                    final boolean isCrossEmpty = cross.contains("> 30");
                    final String joined = " FROM f a CROSS JOIN " + cross + " b " + join + " f c ON c.k = a.k WHERE ";
                    for (int fi = 0; fi < filters.length; fi++) {
                        long cnt = 0;
                        long sumA = 0;
                        long sumB = 0;
                        long sumC = 0;
                        boolean hasA = false;
                        boolean hasB = false;
                        boolean hasC = false;
                        final List<String> detail = new ArrayList<>();
                        if (isCrossEmpty) {
                            // a CROSS JOIN b is empty -> all 30 rows of c are unmatched with a = null, b = null
                            for (int cv = 1; cv <= 30; cv++) {
                                final boolean pass = switch (fi) {
                                    case 0, 2 -> false;
                                    case 1 -> true;
                                    default -> cv > 4;
                                };
                                if (pass) {
                                    cnt++;
                                    sumC += cv;
                                    hasC = true;
                                    detail.add("null\tnull\t" + cv);
                                }
                            }
                        } else {
                            // Every k in 0..4 appears in both a and c, so every (a, b) and every c matches
                            for (int av = 1; av <= 30; av++) {
                                for (int bv = 1; bv <= 30; bv++) {
                                    for (int cv = 1; cv <= 30; cv++) {
                                        if (cv % 5 != av % 5) {
                                            continue;
                                        }
                                        // avg(v) of 1..30 is 15.5, so a.v >= 15.5 iff a.v >= 16
                                        final boolean pass = switch (fi) {
                                            case 0, 1 -> av >= 16;
                                            case 2 -> av >= 16 && (bv % 3 == av % 3);
                                            default -> av > 3 || cv > 4;
                                        };
                                        if (pass) {
                                            cnt++;
                                            sumA += av;
                                            sumB += bv;
                                            sumC += cv;
                                            hasA = hasB = hasC = true;
                                            detail.add(av + "\t" + bv + "\t" + cv);
                                        }
                                    }
                                }
                            }
                        }
                        final String expectedAgg = "count\tsum\tsum1\tsum2\n" + cnt + "\t"
                                + (hasA ? Long.toString(sumA) : "null") + "\t"
                                + (hasB ? Long.toString(sumB) : "null") + "\t"
                                + (hasC ? Long.toString(sumC) : "null");
                        assertExpected("SELECT count(*), sum(a.v), sum(b.v), sum(c.v)" + joined + filters[fi], expectedAgg, compiler, context);
                        assertExpected("SELECT a.v, b.v v1, c.v v2" + joined + filters[fi], formatSorted("v\tv1\tv2", detail), compiler, context);
                    }
                }
            }
        });
    }

    @Test
    public void testHeavyKeysMergeInMoreRounds() throws Exception {
        // more than half of 600_000 rows have one key, and a tenth another: a round of their own fills the room that the
        // rounds before made for them
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 100 < 55 THEN 7 WHEN x % 100 < 65 THEN 8 WHEN x % 1_000 = 999 THEN NULL "
                    + "ELSE x % 50_000 END)::INT k FROM long_sequence(600_000))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x = 50 THEN NULL ELSE x END)::INT k FROM long_sequence(100))", context);

            // p has 100 distinct keys: id 1..49 -> k=id, id=50 -> k=NULL, id 51..100 -> k=id.
            // 'the key of ' || k formats INT_NULL as "the key of null", preserving the exact same 1-to-1 matching.
            final long[] bCnt = new long[101];
            final long[] bSum = new long[101];
            final long[] bMin = new long[101];
            final long[] bMax = new long[101];
            Arrays.fill(bMin, Long.MAX_VALUE);
            final long[] modCnt = new long[101];
            final long[] modSum = new long[101];
            long unmatchedBCnt = 0;
            long unmatchedBSum = 0;
            long unmatchedBMin = Long.MAX_VALUE;
            long unmatchedBMax = Long.MIN_VALUE;
            String unmatchedBMinStr = null;
            long totalBSum = 0;
            long matchedModCnt = 0;
            long matchedModSum = 0;

            for (int x = 1; x <= 600_000; x++) {
                totalBSum += x;
                final boolean isNullKey = x % 100 >= 65 && x % 1_000 == 999;
                final int k = x % 100 < 55 ? 7 : x % 100 < 65 ? 8 : x % 50_000;
                final int pIdx;
                if (isNullKey) {
                    pIdx = 50;
                } else if (k >= 1 && k <= 100 && k != 50) {
                    pIdx = k;
                } else {
                    pIdx = -1;
                }
                if (pIdx > 0) {
                    bCnt[pIdx]++;
                    bSum[pIdx] += x;
                    if (x < bMin[pIdx]) {
                        bMin[pIdx] = x;
                    }
                    if (x > bMax[pIdx]) {
                        bMax[pIdx] = x;
                    }
                    if (x % 1_000 == pIdx) {
                        modCnt[pIdx]++;
                        modSum[pIdx] += x;
                        matchedModCnt++;
                        matchedModSum += x;
                    }
                } else {
                    unmatchedBCnt++;
                    unmatchedBSum += x;
                    if (x < unmatchedBMin) {
                        unmatchedBMin = x;
                    }
                    if (x > unmatchedBMax) {
                        unmatchedBMax = x;
                    }
                    final String s = "the key of " + k;
                    if (unmatchedBMinStr == null || s.compareTo(unmatchedBMinStr) < 0) {
                        unmatchedBMinStr = s;
                    }
                }
            }
            final long unmatchedModBCnt = 600_000L - matchedModCnt;
            final long unmatchedModBSum = totalBSum - matchedModSum;
            long matchedTotal = 0;
            long unmatchedP = 0;
            for (int id = 1; id <= 100; id++) {
                matchedTotal += bCnt[id];
                if (bCnt[id] == 0) {
                    unmatchedP++;
                }
            }

            final AtomicInteger rounds = new AtomicInteger();
            engine.getBatchTestHooks().setMergeObserver((_, task, _) -> {
                // each round has a first task
                if (task == 0) {
                    rounds.incrementAndGet();
                }
            });
            try {
                final String textual = "(SELECT v, k, 'the key of ' || k s FROM b)";
                for (String join : JOINS) {
                    final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                    final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                    // the hint keeps b the build of an INNER or FULL join
                    final String hint = "/*+ leading(p b) */ ";
                    final String joined = " FROM p " + join + " b ON p.k = b.k";

                    final List<String> aggLines = new ArrayList<>();
                    final List<String> modLines = new ArrayList<>();
                    final List<String> textLines = new ArrayList<>();
                    for (int id = 1; id <= 100; id++) {
                        if (bCnt[id] > 0) {
                            aggLines.add(id + "\t" + bCnt[id] + "\t" + bSum[id] + "\t" + bMin[id] + "\t" + bMax[id]);
                            textLines.add(id + "\t" + bCnt[id] + "\t" + bSum[id] + "\tthe key of " + (id == 50 ? "null" : id));
                        } else if (isLeft) {
                            aggLines.add(id + "\t1\tnull\tnull\tnull");
                            textLines.add(id + "\t1\tnull\t");
                        }
                        if (modCnt[id] > 0) {
                            modLines.add(id + "\t" + modCnt[id] + "\t" + modSum[id]);
                        } else if (isLeft) {
                            modLines.add(id + "\t1\tnull");
                        }
                    }
                    if (isRight && unmatchedBCnt > 0) {
                        aggLines.add("null\t" + unmatchedBCnt + "\t" + unmatchedBSum + "\t" + unmatchedBMin + "\t" + unmatchedBMax);
                        textLines.add("null\t" + unmatchedBCnt + "\t" + unmatchedBSum + "\t" + unmatchedBMinStr);
                    }
                    if (isRight && unmatchedModBCnt > 0) {
                        modLines.add("null\t" + unmatchedModBCnt + "\t" + unmatchedModBSum);
                    }
                    final long totalCount = matchedTotal + (isLeft ? unmatchedP : 0) + (isRight ? unmatchedBCnt : 0);

                    rounds.set(0);
                    assertExpected("SELECT " + hint + "p.id, count(*) c, sum(b.v) s, min(b.v) lo, max(b.v) hi" + joined + " GROUP BY p.id",
                            formatSorted("id\tc\ts\tlo\thi", aggLines), compiler, context);
                    // of the drivers' run and of the serial one
                    Assert.assertTrue(join + ": " + rounds.get(), rounds.get() >= 4);
                    assertExpected("SELECT " + hint + "count(*)" + joined, "count\n" + totalCount, compiler, context);
                    // each of two rows of p tests the pairs of a heavy key
                    assertExpected("SELECT " + hint + "p.id, count(*) c, sum(b.v) s" + joined + " AND b.v % 1_000 = p.id GROUP BY p.id",
                            formatSorted("id\tc\ts", modLines), compiler, context);
                    assertExpected("SELECT " + hint + "p.id, count(*) c, sum(b.v) s, min(b.s) t FROM p " + join + " " + textual + " b ON 'the key of ' || p.k = b.s GROUP BY p.id",
                            formatSorted("id\tc\ts\tt", textLines), compiler, context);
                }
                final List<String> existsIds = new ArrayList<>();
                final List<String> existsGtIds = new ArrayList<>();
                for (int id = 1; id <= 100; id++) {
                    if (bCnt[id] > 0) {
                        existsIds.add(Integer.toString(id));
                        if (bMax[id] > id * 60_000L) {
                            existsGtIds.add(Integer.toString(id));
                        }
                    }
                }
                assertExpected("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k)", formatSorted("id", existsIds), compiler, context);
                assertExpected("SELECT p.id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.v > p.id * 60_000)", formatSorted("id", existsGtIds), compiler, context);
                assertExpected("SELECT count(*), sum(b.v) FROM b WHERE NOT EXISTS (SELECT 1 FROM p WHERE b.k = p.k)",
                        "count\tsum\n" + unmatchedBCnt + "\t" + (unmatchedBCnt == 0 ? "null" : Long.toString(unmatchedBSum)), compiler, context);
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    /**
     * Others can tell for which pairs the engine calls a function that reads no rows ahead: under a LIMIT for none behind the
     * last row that comes out. Every tenth call passes, so a row takes ten of them, or fewer where it has no match.
     */
    @Test
    public void testLimitEndsTheObservedTestsOfPairs() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT 5 k FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE b AS (SELECT 5 k, x n FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT x n FROM long_sequence(5_000))", context);
            // it reads both sides, so no scan evaluates it
            final String test = "CASE WHEN a.k < b.n + 5 THEN test_latched_counter() ELSE false END";
            try {
                for (String join : JOINS) {
                    for (String key : new String[]{"a.k = b.k AND ", ""}) {
                        // the step behind the join reads one row at a time
                        for (String after : new String[]{"", " JOIN c ON b.n = c.n"}) {
                            for (int limit : new int[]{1, 3, 200}) {
                                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                                    @Override
                                    public boolean onGet(Record rec, int count) {
                                        return count % 10 == 0;
                                    }
                                });
                                final String sql = "SELECT a.k, b.n FROM a " + join + " b ON " + key + test + after + " LIMIT " + limit;
                                Assert.assertEquals(sql, limit + 1, rows(sql, compiler, context).lines().count());
                                final int tested = TestLatchedCounterFunctionFactory.getCount();
                                if (join.startsWith("RIGHT") || join.startsWith("FULL")) {
                                    // a row of b without a match may come out first
                                    Assert.assertTrue(sql + ": " + tested, tested > 0 && tested <= 10 * limit);
                                } else {
                                    Assert.assertEquals(sql, 10 * limit, tested);
                                }
                            }
                        }
                    }
                }
                // keyless LEFT and FULL joins with more probe rows than build rows must stop once unmatched probe rows satisfy LIMIT
                engine.execute("CREATE TABLE p AS (SELECT x k FROM long_sequence(20))", context);
                engine.execute("CREATE TABLE q AS (SELECT x n FROM long_sequence(5))", context);
                for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return false;
                        }
                    });
                    final String sql = "SELECT p.k, q.n FROM p " + join + " q ON p.k > 0 AND q.n > 0 AND test_latched_counter() LIMIT 3";
                    Assert.assertEquals(sql, 4, rows(sql, compiler, context).lines().count());
                    final int tested = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertEquals(sql, 15, tested);
                }
                // keyed LEFT and FULL joins where unmatched probe rows precede matched rows (exercises ProbeDriver::needed_pairs with unpaired > 0)
                engine.execute("CREATE TABLE pm AS (SELECT (CASE WHEN x <= 3 THEN -x ELSE 5 END)::INT k, x id FROM long_sequence(10))", context);
                for (String join : new String[]{"LEFT JOIN", "FULL JOIN"}) {
                    for (int limit : new int[]{2, 4}) {
                        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                            @Override
                            public boolean onGet(Record rec, int count) {
                                return count % 10 == 0;
                            }
                        });
                        final String sql = "SELECT pm.id, b.n FROM pm " + join + " b ON pm.k = b.k AND CASE WHEN pm.id < b.n + 5 THEN test_latched_counter() ELSE false END LIMIT " + limit;
                        Assert.assertEquals(sql, limit + 1, rows(sql, compiler, context).lines().count());
                        final int tested = TestLatchedCounterFunctionFactory.getCount();
                        // first 3 probe rows have no key match (0 residual tests); row 4 needs 10 tests for its first match
                        final int expected = limit <= 3 ? 0 : 10 * (limit - 3);
                        Assert.assertEquals(sql, expected, tested);
                    }
                }
                // GROUP BY feeding keyless LEFT JOIN with observed residual must still stop at LIMIT
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        return false;
                    }
                });
                final String groupedLeft = "SELECT g.k, q.n FROM (SELECT k, count(*) c FROM p GROUP BY k) g LEFT JOIN q ON g.k > 0 AND q.n > 0 AND test_latched_counter() LIMIT 3";
                Assert.assertEquals(groupedLeft, 4, rows(groupedLeft, compiler, context).lines().count());
                Assert.assertEquals(groupedLeft, 15, TestLatchedCounterFunctionFactory.getCount());
                // keyed SEMI (EXISTS) and ANTI (NOT EXISTS) joins with observed residual must stop at LIMIT
                engine.execute("CREATE TABLE qm AS (SELECT (CASE WHEN x <= 5 THEN 1 ELSE 2 END)::INT k, x n FROM long_sequence(10))", context);
                for (String exists : new String[]{"EXISTS", "NOT EXISTS"}) {
                    // the residual reads both inputs and shares a key so decorrelation lifts it onto the Hash Semi/Anti Join step
                    final String sql = "SELECT p.k FROM p WHERE " + exists
                            + " (SELECT 1 FROM qm WHERE qm.k = (p.k % 2 + 1)::INT AND CASE WHEN p.k > 0 AND qm.n > 0 THEN test_latched_counter() ELSE false END) LIMIT 2";
                    final String plan = rows("EXPLAIN " + sql, compiler, context);
                    TestUtils.assertContains(plan, exists.equals("EXISTS") ? "Hash Semi Join" : "Hash Anti Join");
                    TestUtils.assertContains(plan, "test_latched_counter()");
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return exists.equals("EXISTS");
                        }
                    });
                    Assert.assertEquals(sql, 3, rows(sql, compiler, context).lines().count());
                    final int expected = exists.equals("EXISTS") ? 2 : 10;
                    Assert.assertEquals(sql, expected, TestLatchedCounterFunctionFactory.getCount());
                }
                // stateful Hash SEMI/ANTI with leading unmatched probe rows and alternating pass/fail
                engine.execute("CREATE TABLE ps AS (SELECT (CASE WHEN x = 1 THEN 99 ELSE (x % 2 + 1) END)::INT k, x id FROM long_sequence(20))", context);
                {
                    final String semiSql = "SELECT ps.id FROM ps WHERE EXISTS ("
                            + "SELECT 1 FROM qm WHERE qm.k = ps.k AND CASE WHEN ps.id > 0 AND qm.n > 0 THEN test_latched_counter() ELSE false END) LIMIT 1";
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return count == 2;
                        }
                    });
                    Assert.assertEquals(semiSql, "id\n2", rows(semiSql, compiler, context));
                    // row 1 (key=99) skipped with 0 tests; row 2 passes on its 2nd build row -> 2 tests total
                    Assert.assertEquals(semiSql, 2, TestLatchedCounterFunctionFactory.getCount());

                    final String antiSql = "SELECT ps.id FROM ps WHERE NOT EXISTS ("
                            + "SELECT 1 FROM qm WHERE qm.k = ps.k AND CASE WHEN ps.id > 0 AND qm.n > 0 THEN test_latched_counter() ELSE false END) LIMIT 1";
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return false;
                        }
                    });
                    Assert.assertEquals(antiSql, "id\n1", rows(antiSql, compiler, context));
                    // row 1 (key=99) has no key match -> decided with 0 residual tests
                    Assert.assertEquals(antiSql, 0, TestLatchedCounterFunctionFactory.getCount());
                }
                // observed + volatile JOIN ON residual (kept on PhysicalJoinProbe by LEFT JOIN) must still limit tests under LIMIT
                {
                    final String sql = "SELECT a.k, b.n FROM a LEFT JOIN b ON a.k = b.k AND CASE WHEN a.k < b.n + 5 THEN test_latched_counter() AND rnd_int(0, 10, 0) >= 0 ELSE false END LIMIT 2";
                    final String plan = rows("EXPLAIN " + sql, compiler, context);
                    TestUtils.assertContains(plan, "Hash Left Join");
                    TestUtils.assertContains(plan, "test_latched_counter()");
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return count % 5 == 0;
                        }
                    });
                    Assert.assertEquals(sql, 3, rows(sql, compiler, context).lines().count());
                    Assert.assertEquals(sql, 10, TestLatchedCounterFunctionFactory.getCount());
                }
                // observed step driving FULL JOIN (+ OUTER_CROSS) and observed UNNEST driving JOIN must stop at LIMIT
                {
                    engine.execute("CREATE TABLE d AS (SELECT x n FROM long_sequence(50))", context);
                    final String fullChain = "SELECT a.k, b.n, d.n dn FROM a JOIN b ON a.k = b.k AND CASE WHEN a.k < b.n + 5 THEN test_latched_counter() ELSE false END"
                            + " FULL JOIN c ON b.n = c.n LEFT JOIN d ON c.n = d.n LIMIT 2";
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return count % 10 == 0;
                        }
                    });
                    Assert.assertEquals(fullChain, 3, rows(fullChain, compiler, context).lines().count());
                    final int fullTested = TestLatchedCounterFunctionFactory.getCount();
                    Assert.assertTrue(fullChain + ": " + fullTested, fullTested > 0 && fullTested <= 20);

                    final String unnestChain = "SELECT u.v, q.n FROM long_sequence(50) t,"
                            + " UNNEST(CASE WHEN test_latched_counter() THEN ARRAY[t.x::DOUBLE] END) u(v)"
                            + " JOIN q ON u.v::LONG = q.n LIMIT 1";
                    final String unnestPlan = rows("EXPLAIN " + unnestChain, compiler, context);
                    Assert.assertTrue(unnestPlan, unnestPlan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(unnestChain, 2, rows(unnestChain, compiler, context).lines().count());
                    Assert.assertEquals(unnestChain, 1, TestLatchedCounterFunctionFactory.getCount());

                    // BuildSide.SMALLER must not flip an observed driving projection on the smaller left side into a build,
                    // nor let an observed right side be probed in parallel ahead of LIMIT 1
                    final String observedSmallerLeftCross = "SELECT s.k, c.n FROM (SELECT CASE WHEN test_latched_counter() THEN k END k FROM p) s CROSS JOIN c LIMIT 1";
                    final String leftCrossPlan = rows("EXPLAIN " + observedSmallerLeftCross, compiler, context);
                    TestUtils.assertNotContains(leftCrossPlan, "builds the input that reports fewer rows");
                    Assert.assertTrue(leftCrossPlan, leftCrossPlan.lines().anyMatch(line -> line.contains("Cross Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedSmallerLeftCross, 2, rows(observedSmallerLeftCross, compiler, context).lines().count());
                    Assert.assertEquals(observedSmallerLeftCross, 1, TestLatchedCounterFunctionFactory.getCount());

                    final String observedSmallerLeftOuter = "SELECT s.k, c.n FROM (SELECT CASE WHEN test_latched_counter() THEN k END k FROM p) s LEFT JOIN c ON s.k = c.n LIMIT 1";
                    final String leftOuterPlan = rows("EXPLAIN " + observedSmallerLeftOuter, compiler, context);
                    TestUtils.assertNotContains(leftOuterPlan, "builds the input that reports fewer rows");
                    Assert.assertTrue(leftOuterPlan, leftOuterPlan.lines().anyMatch(line -> line.contains("Hash Left Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedSmallerLeftOuter, 2, rows(observedSmallerLeftOuter, compiler, context).lines().count());
                    Assert.assertEquals(observedSmallerLeftOuter, 1, TestLatchedCounterFunctionFactory.getCount());

                    final String observedInnerJoin = "SELECT /*+ leading(s c) */ s.k, c.n FROM (SELECT CASE WHEN test_latched_counter() THEN k END k FROM p) s JOIN c ON s.k = c.n LIMIT 1";
                    final String innerPlan = rows("EXPLAIN " + observedInnerJoin, compiler, context);
                    TestUtils.assertNotContains(innerPlan, "builds the input that reports fewer rows");
                    Assert.assertTrue(innerPlan, innerPlan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedInnerJoin, 2, rows(observedInnerJoin, compiler, context).lines().count());
                    Assert.assertEquals(observedInnerJoin, 1, TestLatchedCounterFunctionFactory.getCount());

                    final String observedLargerRightCross = "SELECT q.n, s.n sn FROM q CROSS JOIN (SELECT CASE WHEN test_latched_counter() THEN n END n FROM d) s LIMIT 1";
                    final String rightCrossPlan = rows("EXPLAIN " + observedLargerRightCross, compiler, context);
                    TestUtils.assertNotContains(rightCrossPlan, "builds the input that reports fewer rows");
                    final String observedLargerRightUnordered = "SELECT count(*) FROM q CROSS JOIN (SELECT CASE WHEN test_latched_counter() THEN n END n FROM d) s";
                    final String rightUnorderedPlan = rows("EXPLAIN " + observedLargerRightUnordered, compiler, context);
                    TestUtils.assertNotContains(rightUnorderedPlan, "builds the input that reports fewer rows");

                    // Observed UNION ALL driving a JOIN must stay serial and stop at LIMIT 1
                    final String observedUnionJoin = "SELECT u.k, q.n FROM ("
                            + "SELECT CASE WHEN test_latched_counter() THEN k END k FROM p "
                            + "UNION ALL "
                            + "SELECT k FROM p"
                            + ") u JOIN q ON u.k = q.n LIMIT 1";
                    final String unionPlan = rows("EXPLAIN " + observedUnionJoin, compiler, context);
                    Assert.assertTrue(unionPlan, unionPlan.lines().anyMatch(line -> line.contains("Hash Join") && line.endsWith(" 1 |")));
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(observedUnionJoin, 2, rows(observedUnionJoin, compiler, context).lines().count());
                    Assert.assertEquals(observedUnionJoin, 1, TestLatchedCounterFunctionFactory.getCount());
                }
                // observed + volatile in projection and UNNEST must stay row-by-row under LIMIT
                for (String sql : new String[]{
                        "SELECT CASE WHEN test_latched_counter() AND rnd_int(0, 10, 0) >= 0 THEN x END v FROM long_sequence(50) LIMIT 1",
                        "SELECT u.v FROM long_sequence(50) t, UNNEST(CASE WHEN test_latched_counter() AND rnd_int(0, 10, 0) >= 0 THEN ARRAY[t.x::DOUBLE] END) u(v) LIMIT 1"
                }) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(sql, 2, rows(sql, compiler, context).lines().count());
                    Assert.assertEquals(sql, 1, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    /**
     * The first row that a LIMIT needs ends the search for pairs: of the 400,000 of a row, one in 10,000 passes, which a driver
     * finds in the batch of pairs with the 10,000th at the latest. The row of a is with one driver; that of b, which a RIGHT or
     * INNER join may read instead, with each of the 5. Java tests the pairs, in a step with a key and without one.
     */
    @Test
    public void testLimitEndsTheTestsOfPairs() throws Exception {
        // the function counts its calls in this mode alone
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT 5 k, 1_000::TIMESTAMP ts FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE b AS (SELECT 5 k, (x % 10_000 = 0)::INT n FROM long_sequence(400_000))", context);
            try {
                for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                    for (String join : new String[]{"LEFT JOIN b ON a.k = b.k AND ", "LEFT JOIN b ON ", "RIGHT JOIN b ON a.k = b.k AND ", "JOIN b ON a.k = b.k AND "}) {
                        final String sql = "SELECT " + hint + "a.k, b.n FROM a " + join + "test_timestamp_counter(a.ts + b.n) > a.ts LIMIT 1";
                        TestTimestampCounterFactory.COUNTER.set(0);
                        // RIGHT JOIN builds the smaller 1-row table a and probes b, so b's first row (n=0) fails the residual and emits (null, 0) immediately
                        final String expected = join.startsWith("RIGHT") ? "k\tn\nnull\t0" : "k\tn\n5\t1";
                        TestUtils.assertEquals(sql, expected, rows(sql, compiler, context));
                        final long tested = TestTimestampCounterFactory.COUNTER.get();
                        LOG.info().$(sql).$(" tested ").$(tested).$();
                        final int drivers = hint.isEmpty() && !join.startsWith("LEFT") ? 5 : 1;
                        Assert.assertTrue(sql + ": " + tested, tested > 0 && tested <= drivers * 12_288);
                    }
                }
            } finally {
                TestTimestampCounterFactory.COUNTER.set(0);
            }
        });
    }

    @Test
    public void testMergeStopsWhenTheQueryIsCancelled() throws Exception {
        // the breaker trips in the first task of each round in turn: the query ends with its error, and the same plan
        // returns its rows afterwards, for keys that lie close together, which have their place in the table, and for
        // others. p has morsels enough that a driver takes one after the last round
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT v, k, k * 1_000_003 far FROM (SELECT x v, CASE WHEN x % 10 < 6 THEN 7 ELSE x % 50_000 END k FROM long_sequence(600_000)))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, x k, x * 1_000_003 far FROM long_sequence(300_000))", context);
            final long[] bCnt = new long[50_000];
            final long[] bSum = new long[50_000];
            for (int x = 1; x <= 600_000; x++) {
                final int bk = x % 10 < 6 ? 7 : x % 50_000;
                bCnt[bk]++;
                bSum[bk] += x;
            }
            final long[] gCnt = new long[10];
            final long[] gSum = new long[10];
            final boolean[] gHasB = new boolean[10];
            for (int id = 1; id <= 300_000; id++) {
                final int g = id % 10;
                final long m = id < 50_000 ? bCnt[id] : 0;
                if (m > 0) {
                    gCnt[g] += m;
                    gSum[g] += bSum[id];
                    gHasB[g] = true;
                } else {
                    gCnt[g]++;
                }
            }
            final List<String> expectedLines = new ArrayList<>(10);
            for (int g = 0; g < 10; g++) {
                expectedLines.add(g + "\t" + gCnt[g] + "\t" + (gHasB[g] ? Long.toString(gSum[g]) : "null"));
            }
            final String expected = formatSorted("g\tc\ts", expectedLines);

            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final AtomicInteger round = new AtomicInteger();
            final AtomicInteger cancelled = new AtomicInteger(-1);
            engine.getBatchTestHooks().setMergeObserver((_, task, _) -> {
                if (task == 0 && round.getAndIncrement() == cancelled.get()) {
                    breaker.cancel();
                }
            });
            ((SqlExecutionContextImpl) context).with(breaker);
            try {
                for (String key : new String[]{"k", "far"}) {
                    // Pin b (600k rows with 60% heavy key 7) as the build side so multi-round merge cancellation is exercised even though p is smaller (300k rows)
                    final String sql = "SELECT /*+ leading(p b) */ p.id % 10 g, count(*) c, sum(b.v) s FROM p LEFT JOIN b ON p.%1$s = b.%1$s GROUP BY g".replace("%1$s", key);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        // the drivers move rows to their partitions while they collect or in a round of its own, so
                        // executions can differ by a round: one that has no round i returns its rows
                        for (int i = 0; ; i++) {
                            round.set(0);
                            cancelled.set(i);
                            try {
                                TestUtils.assertEquals(expected, rows(factory, context));
                                Assert.assertTrue(sql + ": " + i, round.get() <= i && i >= 2);
                                break;
                            } catch (CairoException e) {
                                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                            }
                            breaker.reset();
                            cancelled.set(-1);
                            TestUtils.assertEquals(expected, rows(factory, context));
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    /**
     * A RIGHT join builds its right input, as legacy does. Where a later INNER join gives it its keys, it builds the input
     * that reports fewer rows, if both tell their numbers. Four drivers read either input.
     */
    @Test
    public void testRightJoinBuildsTheSideThatLegacyBuilds() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 30 = 0 THEN NULL ELSE x % 700 END)::INT k FROM long_sequence(3_000))", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 40 = 0 THEN NULL ELSE x % 900 END)::INT k FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT (CASE WHEN x % 100 = 0 THEN NULL ELSE x END)::INT k FROM long_sequence(500))", context);

            final List<LongInt> allB = new ArrayList<>(3_000);
            final List<LongInt> mod3B = new ArrayList<>(1_000);
            for (int v = 1; v <= 3_000; v++) {
                final LongInt row = new LongInt(v, v % 30 == 0 ? null : v % 700);
                allB.add(row);
                if (v % 3 == 0) {
                    mod3B.add(row);
                }
            }
            final List<LongInt> allP = new ArrayList<>(5_000);
            final Map<Integer, Long> maxPByK = new HashMap<>();
            for (int id = 1; id <= 5_000; id++) {
                final Integer k = id % 40 == 0 ? null : id % 900;
                allP.add(new LongInt(id, k));
                maxPByK.put(k, (long) id);
            }
            final List<LongInt> groupedP = new ArrayList<>(maxPByK.size());
            for (Map.Entry<Integer, Long> e : maxPByK.entrySet()) {
                groupedP.add(new LongInt(e.getValue(), e.getKey()));
            }
            final Map<Integer, Integer> cCounts = new HashMap<>();
            for (int x = 1; x <= 500; x++) {
                cCounts.merge(x % 100 == 0 ? null : x, 1, Integer::sum);
            }

            // the inputs, and the tables that the plan reads first and second
            final String[][] joins = {
                    {"b RIGHT JOIN p", "b", "p"},
                    {"p RIGHT JOIN b", "p", "b"},
                    {"(SELECT * FROM b WHERE v % 3 = 0) b RIGHT JOIN p", "b", "p"},
                    {"b RIGHT JOIN (SELECT k, max(id) id FROM p GROUP BY k) p", "b", "p"},
                    {"b RIGHT JOIN (SELECT p.id, p.k FROM p JOIN p c ON p.id = c.id) p", "b", "p"},
            };
            for (int i = 0; i < joins.length; i++) {
                final String[] join = joins[i];
                final List<LongInt> bSide = i == 2 ? mod3B : allB;
                final List<LongInt> pSide = i == 3 ? groupedP : allP;
                final boolean isBLeft = i != 1;
                final Map<Integer, List<Long>> leftByK = new HashMap<>();
                for (LongInt row : isBLeft ? bSide : pSide) {
                    leftByK.computeIfAbsent(row.k, _ -> new ArrayList<>()).add(row.v);
                }
                final List<String> eqRows = new ArrayList<>();
                final List<String> eqLtRows = new ArrayList<>();
                final List<String> threeWayRows = new ArrayList<>();
                long minBV = Long.MAX_VALUE;
                for (LongInt row : bSide) {
                    if (row.v < minBV) {
                        minBV = row.v;
                    }
                }
                long maxPId = Long.MIN_VALUE;
                for (LongInt row : pSide) {
                    if (row.v > maxPId) {
                        maxPId = row.v;
                    }
                }
                final int nullCCount = cCounts.getOrDefault(null, 0);
                for (LongInt right : isBLeft ? pSide : bSide) {
                    final List<Long> lefts = leftByK.get(right.k);
                    final int cMult = cCounts.getOrDefault(right.k, 0);
                    if (lefts == null || lefts.isEmpty()) {
                        final String unmatched = isBLeft ? "null\t" + right.v : right.v + "\tnull";
                        eqRows.add(unmatched);
                        eqLtRows.add(unmatched);
                    } else {
                        boolean hasLtMatch = false;
                        for (long lv : lefts) {
                            final long bv = isBLeft ? lv : right.v;
                            final long pid = isBLeft ? right.v : lv;
                            final String pair = bv + "\t" + pid;
                            eqRows.add(pair);
                            if (bv < pid) {
                                hasLtMatch = true;
                                eqLtRows.add(pair);
                                for (int m = 0; m < cMult; m++) {
                                    threeWayRows.add(pair);
                                }
                            }
                        }
                        if (!hasLtMatch) {
                            eqLtRows.add(isBLeft ? "null\t" + right.v : right.v + "\tnull");
                        }
                    }
                    // Unmatched right row of step 1 (b.v < p.id) survives JOIN c ON c.k = b.k AND c.k = p.k iff right.k is NULL
                    final boolean isUnmatchedStep1 = isBLeft ? right.v <= minBV : right.v >= maxPId;
                    if (isUnmatchedStep1 && right.k == null && nullCCount > 0) {
                        final String unmatched = isBLeft ? "null\t" + right.v : right.v + "\tnull";
                        for (int m = 0; m < nullCCount; m++) {
                            threeWayRows.add(unmatched);
                        }
                    }
                }

                final String sql = "SELECT b.v, p.id FROM " + join[0] + " ON ";
                assertPlan(sql + "b.k = p.k", formatSorted("v\tid", eqRows), "Hash Right Join", join[1], join[2], null, compiler, context);
                assertPlan(sql + "b.k = p.k AND b.v < p.id", formatSorted("v\tid", eqLtRows), "Hash Right Join", join[1], join[2], null, compiler, context);
                assertPlan(sql + "b.v < p.id JOIN c ON c.k = b.k AND c.k = p.k", formatSorted("v\tid", threeWayRows), "Hash Right Join", join[1], join[2],
                        i < 2 ? "builds the input that reports fewer rows" : null, compiler, context);
            }
        });
    }

    @Test
    public void testRowsKeepTheTimeOrderOfTheProbe() throws Exception {
        // builds below a batch of the kernel, of some, and of a row more than a window of it: a row of p meets the rows of
        // d in their order, and the next row of p follows
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, (x % 300)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] joinClauses = {
                    "CROSS JOIN d",
                    "LEFT JOIN d ON p.id < d.v",
                    "LEFT JOIN d ON p.id = d.v + 1_000_000",
                    "JOIN d ON p.id > d.v * 10",
                    "LEFT JOIN d ON p.k = d.k",
                    "LEFT JOIN d ON p.k = d.k AND d.v % 3 = p.id % 3"
            };
            final StringSink tsSink = new StringSink();
            for (int size : new int[]{1, 700, 2_049}) {
                engine.execute("CREATE TABLE d AS (SELECT x v, (x % 400)::INT k FROM long_sequence(" + size + "))", context);
                final Map<Integer, List<Integer>> dByK = new HashMap<>();
                for (int v = 1; v <= size; v++) {
                    dByK.computeIfAbsent(v % 400, _ -> new ArrayList<>()).add(v);
                }
                final int step = size > 700 ? 500 : size > 1 ? 50 : 1;
                final String limit = size > 700 ? " WHERE p.id % 500 = 0" : size > 1 ? " WHERE p.id % 50 = 0" : "";
                for (int ji = 0; ji < joinClauses.length; ji++) {
                    final String sql = "SELECT p.ts, p.id, d.v FROM p " + joinClauses[ji] + limit + " ORDER BY p.ts";
                    final String plan = rows("EXPLAIN " + sql, compiler, context);
                    Assert.assertFalse(plan, plan.contains("Sort"));
                    // rows of one p may come in any order
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final String[] ids = text(factory, context).lines().skip(1).map(row -> row.substring(0, row.lastIndexOf('\t'))).toArray(String[]::new);
                        Assert.assertArrayEquals(sql, Arrays.stream(ids).sorted().toArray(), ids);
                    }
                    final List<String> expectedRows = new ArrayList<>();
                    for (int id = step; id <= 5_000; id += step) {
                        tsSink.clear();
                        MicrosTimestampDriver.INSTANCE.append(tsSink, (id - 1L) * 1_000_000L);
                        final String prefix = tsSink + "\t" + id + "\t";
                        switch (ji) {
                            case 0 -> {
                                for (int v = 1; v <= size; v++) {
                                    expectedRows.add(prefix + v);
                                }
                            }
                            case 1 -> {
                                if (id < size) {
                                    for (int v = id + 1; v <= size; v++) {
                                        expectedRows.add(prefix + v);
                                    }
                                } else {
                                    expectedRows.add(prefix + "null");
                                }
                            }
                            case 2 -> expectedRows.add(prefix + "null");
                            case 3 -> {
                                final int maxV = Math.min(size, (id - 1) / 10);
                                for (int v = 1; v <= maxV; v++) {
                                    expectedRows.add(prefix + v);
                                }
                            }
                            case 4 -> {
                                final List<Integer> ds = dByK.get(id % 300);
                                if (ds == null) {
                                    expectedRows.add(prefix + "null");
                                } else {
                                    for (int v : ds) {
                                        expectedRows.add(prefix + v);
                                    }
                                }
                            }
                            default -> {
                                final List<Integer> ds = dByK.get(id % 300);
                                boolean matched = false;
                                if (ds != null) {
                                    for (int v : ds) {
                                        if (v % 3 == id % 3) {
                                            matched = true;
                                            expectedRows.add(prefix + v);
                                        }
                                    }
                                }
                                if (!matched) {
                                    expectedRows.add(prefix + "null");
                                }
                            }
                        }
                    }
                    assertExpected(sql, formatSorted("ts\tid\tv", expectedRows), compiler, context);
                }
                engine.execute("DROP TABLE d", context);
            }
        });
    }

    @Test
    public void testStepsReadOnlyTheColumnsThatAreUsed() throws Exception {
        // a key, a column of an ON condition or of a later filter that nothing above reads leaves the rows of the join,
        // while the step that needs it still finds it
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x id, (x % 50)::INT k, rnd_symbol('a', 'b', NULL) s, rnd_varchar(1, 20, 2) t, "
                    + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (x % 70)::INT k, rnd_symbol('b', 'c', NULL) s, rnd_varchar(1, 20, 2) t, "
                    + "timestamp_sequence(0, 700_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE c AS (SELECT x w, (x % 90)::INT k, rnd_varchar(1, 20, 2) t FROM long_sequence(200))", context);

            final List<UsedRow> pRows = new ArrayList<>(3_000);
            scan("SELECT id, k, s, t, ts FROM p", compiler, context, (rec, meta) -> {
                final CharSequence sym = rec.getSymA(2);
                pRows.add(new UsedRow(rec.getLong(0), rec.getInt(1), sym == null ? null : sym.toString(), Utf8s.toUtf8String(rec.getVarcharA(3)), rec.getTimestamp(4)));
            });
            final List<UsedRow> bRows = new ArrayList<>(300);
            scan("SELECT v, k, s, t, ts FROM b", compiler, context, (rec, meta) -> {
                final CharSequence sym = rec.getSymA(2);
                bRows.add(new UsedRow(rec.getLong(0), rec.getInt(1), sym == null ? null : sym.toString(), Utf8s.toUtf8String(rec.getVarcharA(3)), rec.getTimestamp(4)));
            });
            final List<UsedRow> cRows = new ArrayList<>(200);
            scan("SELECT w, k, t FROM c", compiler, context, (rec, meta) ->
                    cRows.add(new UsedRow(rec.getLong(0), rec.getInt(1), null, Utf8s.toUtf8String(rec.getVarcharA(2)), 0L)));

            final Map<Integer, List<Integer>> bByK = new HashMap<>();
            for (int bi = 0; bi < bRows.size(); bi++) {
                bByK.computeIfAbsent(bRows.get(bi).k, _ -> new ArrayList<>()).add(bi);
            }
            final Map<Integer, List<Integer>> cByK = new HashMap<>();
            for (int ci = 0; ci < cRows.size(); ci++) {
                cByK.computeIfAbsent(cRows.get(ci).k, _ -> new ArrayList<>()).add(ci);
            }

            for (String join : JOINS) {
                final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");

                // 1, 4, 6, 7: p <join> b ON p.k = b.k
                final boolean[] bMatchEq = new boolean[bRows.size()];
                final List<int[]> abEq = new ArrayList<>();
                final List<String> q4Lines = new ArrayList<>();
                final List<String> q6Lines = new ArrayList<>();
                for (int pi = 0; pi < pRows.size(); pi++) {
                    final UsedRow pr = pRows.get(pi);
                    final List<Integer> bs = bByK.get(pr.k);
                    if (bs != null) {
                        for (int bi : bs) {
                            final UsedRow br = bRows.get(bi);
                            bMatchEq[bi] = true;
                            abEq.add(new int[]{pi, bi});
                            q4Lines.add(utf8OrEmpty(br.t));
                            if (br.v > 200 || br.t == null) {
                                q6Lines.add(Long.toString(pr.v));
                            }
                        }
                    } else if (isLeft) {
                        abEq.add(new int[]{pi, -1});
                        q4Lines.add("");
                        // unmatched p has b.t IS NULL -> passes WHERE b.v > 200 OR b.t IS NULL
                        q6Lines.add(Long.toString(pr.v));
                    }
                }
                if (isRight) {
                    for (int bi = 0; bi < bRows.size(); bi++) {
                        if (!bMatchEq[bi]) {
                            final UsedRow br = bRows.get(bi);
                            abEq.add(new int[]{-1, bi});
                            q4Lines.add(utf8OrEmpty(br.t));
                            if (br.v > 200 || br.t == null) {
                                q6Lines.add("null");
                            }
                        }
                    }
                }
                assertExpected("SELECT count(*) FROM p " + join + " b ON p.k = b.k", "count\n" + abEq.size(), compiler, context);

                // 2: p <join> b ON p.k = b.k AND p.t < b.t
                final boolean[] bMatchLt = new boolean[bRows.size()];
                long q2Cnt = 0;
                for (UsedRow pr : pRows) {
                    final List<Integer> bs = bByK.get(pr.k);
                    boolean matched = false;
                    if (bs != null && pr.t != null) {
                        for (int bi : bs) {
                            final UsedRow br = bRows.get(bi);
                            if (br.t != null && Utf8s.compare(pr.t, br.t) < 0) {
                                matched = true;
                                bMatchLt[bi] = true;
                                q2Cnt++;
                            }
                        }
                    }
                    if (!matched && isLeft) {
                        q2Cnt++;
                    }
                }
                if (isRight) {
                    for (boolean m : bMatchLt) {
                        if (!m) {
                            q2Cnt++;
                        }
                    }
                }
                assertExpected("SELECT count(*) FROM p " + join + " b ON p.k = b.k AND p.t < b.t", "count\n" + q2Cnt, compiler, context);

                // 3: p <join> b ON p.t < b.t AND p.id % 100 = 0
                final boolean[] bMatchQ3 = new boolean[bRows.size()];
                long q3Cnt = 0;
                for (UsedRow pr : pRows) {
                    boolean matched = false;
                    if (pr.v % 100 == 0 && pr.t != null) {
                        for (int bi = 0; bi < bRows.size(); bi++) {
                            final UsedRow br = bRows.get(bi);
                            if (br.t != null && Utf8s.compare(pr.t, br.t) < 0) {
                                matched = true;
                                bMatchQ3[bi] = true;
                                q3Cnt++;
                            }
                        }
                    }
                    if (!matched && isLeft) {
                        q3Cnt++;
                    }
                }
                if (isRight) {
                    for (boolean m : bMatchQ3) {
                        if (!m) {
                            q3Cnt++;
                        }
                    }
                }
                assertExpected("SELECT count(*) FROM p " + join + " b ON p.t < b.t AND p.id % 100 = 0", "count\n" + q3Cnt, compiler, context);

                assertExpected("SELECT b.t FROM p " + join + " b ON p.k = b.k", formatSorted("t", q4Lines), compiler, context);

                // 5: p <join> b ON p.k = b.k AND p.s = b.s
                final boolean[] bMatchSym = new boolean[bRows.size()];
                final List<String> q5Lines = new ArrayList<>();
                for (UsedRow pr : pRows) {
                    final List<Integer> bs = bByK.get(pr.k);
                    boolean matched = false;
                    if (bs != null) {
                        for (int bi : bs) {
                            if (Objects.equals(pr.s, bRows.get(bi).s)) {
                                matched = true;
                                bMatchSym[bi] = true;
                                q5Lines.add(utf8OrEmpty(pr.t));
                            }
                        }
                    }
                    if (!matched && isLeft) {
                        q5Lines.add(utf8OrEmpty(pr.t));
                    }
                }
                if (isRight) {
                    for (boolean m : bMatchSym) {
                        if (!m) {
                            q5Lines.add("");
                        }
                    }
                }
                assertExpected("SELECT p.t FROM p " + join + " b ON p.k = b.k AND p.s = b.s", formatSorted("t", q5Lines), compiler, context);
                assertExpected("SELECT p.id FROM p " + join + " b ON p.k = b.k WHERE b.v > 200 OR b.t IS NULL", formatSorted("id", q6Lines), compiler, context);

                // 7: (p <join> b ON p.k = b.k) <join> c ON b.k = c.k AND c.t > p.t
                final boolean[] cMatchQ7 = new boolean[cRows.size()];
                long q7Cnt = 0;
                for (int[] pair : abEq) {
                    final int pi = pair[0];
                    final int bi = pair[1];
                    boolean matched = false;
                    if (pi >= 0 && bi >= 0 && pRows.get(pi).t != null) {
                        final List<Integer> cs = cByK.get(bRows.get(bi).k);
                        if (cs != null) {
                            final Utf8String pt = pRows.get(pi).t;
                            for (int ci : cs) {
                                final Utf8String ct = cRows.get(ci).t;
                                if (ct != null && Utf8s.compare(ct, pt) > 0) {
                                    matched = true;
                                    cMatchQ7[ci] = true;
                                    q7Cnt++;
                                }
                            }
                        }
                    }
                    if (!matched && isLeft) {
                        q7Cnt++;
                    }
                }
                if (isRight) {
                    for (boolean m : cMatchQ7) {
                        if (!m) {
                            q7Cnt++;
                        }
                    }
                }
                assertExpected("SELECT count(*) FROM p " + join + " b ON p.k = b.k " + join + " c ON b.k = c.k AND c.t > p.t",
                        "count\n" + q7Cnt, compiler, context);

                // 8: (p <join> b ON p.k = b.k AND b.v > p.id) <join> c ON p.k = c.k
                final boolean[] bMatchGt = new boolean[bRows.size()];
                final List<Integer> abGtP = new ArrayList<>();
                for (int pi = 0; pi < pRows.size(); pi++) {
                    final UsedRow pr = pRows.get(pi);
                    final List<Integer> bs = bByK.get(pr.k);
                    boolean matched = false;
                    if (bs != null) {
                        for (int bi : bs) {
                            if (bRows.get(bi).v > pr.v) {
                                matched = true;
                                bMatchGt[bi] = true;
                                abGtP.add(pi);
                            }
                        }
                    }
                    if (!matched && isLeft) {
                        abGtP.add(pi);
                    }
                }
                if (isRight) {
                    for (boolean m : bMatchGt) {
                        if (!m) {
                            abGtP.add(-1);
                        }
                    }
                }
                final boolean[] cMatchQ8 = new boolean[cRows.size()];
                final List<String> q8Lines = new ArrayList<>();
                for (int pi : abGtP) {
                    boolean matched = false;
                    if (pi >= 0) {
                        final List<Integer> cs = cByK.get(pRows.get(pi).k);
                        if (cs != null) {
                            for (int ci : cs) {
                                matched = true;
                                cMatchQ8[ci] = true;
                                q8Lines.add(Long.toString(cRows.get(ci).v));
                            }
                        }
                    }
                    if (!matched && isLeft) {
                        q8Lines.add("null");
                    }
                }
                if (isRight) {
                    for (int ci = 0; ci < cRows.size(); ci++) {
                        if (!cMatchQ8[ci]) {
                            q8Lines.add(Long.toString(cRows.get(ci).v));
                        }
                    }
                }
                assertExpected("SELECT c.w FROM p " + join + " b ON p.k = b.k AND b.v > p.id " + join + " c ON p.k = c.k",
                        formatSorted("w", q8Lines), compiler, context);
            }

            // Precompute ASOF match (latest b with b.ts <= p.ts, keyed on s or keyless) for each p row
            final Long[] asofKeyedV = new Long[pRows.size()];
            final Long[] asofKeylessV = new Long[pRows.size()];
            int bPtr = -1;
            Long lastNullV = null;
            final Map<String, Long> lastSymV = new HashMap<>();
            for (int pi = 0; pi < pRows.size(); pi++) {
                final long pTs = pRows.get(pi).ts;
                while (bPtr + 1 < bRows.size() && bRows.get(bPtr + 1).ts <= pTs) {
                    bPtr++;
                    final UsedRow br = bRows.get(bPtr);
                    if (br.s == null) {
                        lastNullV = br.v;
                    } else {
                        lastSymV.put(br.s, br.v);
                    }
                }
                final String ps = pRows.get(pi).s;
                asofKeyedV[pi] = ps == null ? lastNullV : lastSymV.get(ps);
                asofKeylessV[pi] = bPtr >= 0 ? bRows.get(bPtr).v : null;
            }

            // a temporal step after a relational one, which reads the time and the key of p alone
            long asofCnt = 0;
            long asofSum = 0;
            boolean asofHasSum = false;
            final List<String> asofLeftLines = new ArrayList<>();
            for (int pi = 0; pi < pRows.size(); pi++) {
                final UsedRow pr = pRows.get(pi);
                final List<Integer> cs = cByK.get(pr.k);
                if (cs != null) {
                    asofCnt += cs.size();
                    if (asofKeyedV[pi] != null) {
                        asofSum += asofKeyedV[pi] * cs.size();
                        asofHasSum = true;
                    }
                }
                int leftMatches = 0;
                if (cs != null && pr.t != null) {
                    for (int ci : cs) {
                        final Utf8String ct = cRows.get(ci).t;
                        if (ct != null && Utf8s.compare(ct, pr.t) > 0) {
                            leftMatches++;
                        }
                    }
                }
                final int emitted = Math.max(1, leftMatches);
                final String rowStr = utf8OrEmpty(pr.t) + "\t" + nullableLong(asofKeylessV[pi]);
                for (int m = 0; m < emitted; m++) {
                    asofLeftLines.add(rowStr);
                }
            }
            assertExpected("SELECT count(*), sum(q.v) FROM p JOIN c ON p.k = c.k ASOF JOIN b q ON p.s = q.s",
                    "count\tsum\n" + asofCnt + "\t" + (asofHasSum ? Long.toString(asofSum) : "null"), compiler, context);
            assertExpected("SELECT p.t, q.v FROM p LEFT JOIN c ON p.k = c.k AND c.t > p.t ASOF JOIN b q",
                    formatSorted("t\tv", asofLeftLines), compiler, context);

            // a sub-query that two joins read, each other columns of it
            final List<long[]> qIds = new ArrayList<>();
            final Map<Long, Utf8String> yMaxBt = new HashMap<>();
            for (UsedRow pr : pRows) {
                final List<Integer> bs = bByK.get(pr.k);
                if (bs != null) {
                    for (int bi : bs) {
                        final UsedRow br = bRows.get(bi);
                        qIds.add(new long[]{pr.v, br.v});
                        final Utf8String cur = yMaxBt.get(br.v);
                        if (br.t != null && (cur == null || Utf8s.compare(br.t, cur) > 0)) {
                            yMaxBt.put(br.v, br.t);
                        } else {
                            yMaxBt.putIfAbsent(br.v, null);
                        }
                    }
                }
            }
            long cteCnt = 0;
            long cteSumId = 0;
            boolean cteHasId = false;
            Utf8String cteMaxBt = null;
            for (long[] row : qIds) {
                if (yMaxBt.containsKey(row[1])) {
                    cteCnt++;
                    cteSumId += row[0];
                    cteHasId = true;
                    final Utf8String bt = yMaxBt.get(row[1]);
                    if (bt != null && (cteMaxBt == null || Utf8s.compare(bt, cteMaxBt) > 0)) {
                        cteMaxBt = bt;
                    }
                }
            }
            assertExpected("WITH q AS (SELECT p.id, p.k, p.t, b.v, b.t bt FROM p JOIN b ON p.k = b.k) SELECT count(*), sum(x.id), max(y.bt) FROM q x JOIN (SELECT v, max(bt) bt FROM q GROUP BY v) y ON x.v = y.v",
                    "count\tsum\tmax\n" + cteCnt + "\t" + (cteHasId ? Long.toString(cteSumId) : "null") + "\t" + utf8OrEmpty(cteMaxBt), compiler, context);

            long existsCnt = 0;
            for (UsedRow pr : pRows) {
                if (pr.t == null) {
                    continue;
                }
                final List<Integer> bs = bByK.get(pr.k);
                if (bs != null) {
                    for (int bi : bs) {
                        final Utf8String bt = bRows.get(bi).t;
                        if (bt != null && Utf8s.compare(bt, pr.t) > 0) {
                            existsCnt++;
                            break;
                        }
                    }
                }
            }
            assertExpected("SELECT count(*) FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.t > p.t)",
                    "count\n" + existsCnt, compiler, context);
            assertExpected("SELECT count(*) FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.t > p.t)",
                    "count\n" + (pRows.size() - existsCnt), compiler, context);
        });
    }

    @Test
    public void testStepWithoutKeysBuildsTheSmallerInput() throws Exception {
        // an execution builds the input that reports fewer rows, unless a hint names the input or the consumer reads the
        // order of the rows
        final String note = "builds the input that reports fewer rows";
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE few AS (SELECT x * 1_000 v, (CASE WHEN x = 2 THEN NULL ELSE x END)::INT k, x::VARCHAR t FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE many AS (SELECT x v, (CASE WHEN x % 30 = 0 THEN NULL ELSE x % 4 END)::INT k, x::VARCHAR t FROM long_sequence(5_000))", context);
            engine.execute("CREATE TABLE none (v LONG, k INT, t VARCHAR)", context);
            final String filtered = "(SELECT * FROM many WHERE v % 7 = 0)";

            final List<NoKeyRow> fewRows = new ArrayList<>(3);
            for (int x = 1; x <= 3; x++) {
                fewRows.add(new NoKeyRow(x * 1_000L, x == 2 ? null : x, Integer.toString(x)));
            }
            final List<NoKeyRow> manyRows = new ArrayList<>(5_000);
            final List<NoKeyRow> filteredRows = new ArrayList<>(715);
            for (int x = 1; x <= 5_000; x++) {
                final NoKeyRow row = new NoKeyRow(x, x % 30 == 0 ? null : x % 4, Integer.toString(x));
                manyRows.add(row);
                if (x % 7 == 0) {
                    filteredRows.add(row);
                }
            }
            final List<NoKeyRow> noneRows = Collections.emptyList();
            final Map<String, List<NoKeyRow>> tables = Map.of(
                    "few", fewRows,
                    "many", manyRows,
                    "none", noneRows,
                    filtered, filteredRows
            );

            for (String master : new String[]{"few", "many", "none", filtered}) {
                final List<NoKeyRow> aRows = tables.get(master);
                for (String slave : new String[]{"few", "none", filtered, "many"}) {
                    if (!master.equals("few") && !master.equals("none") && !slave.equals("few") && !slave.equals("none")) {
                        continue;
                    }
                    final List<NoKeyRow> bRows = tables.get(slave);
                    final long crossN = (long) aRows.size() * bRows.size();
                    final String expectedCross;
                    if (crossN == 0) {
                        expectedCross = "n\tx\ty\tt\tu\n0\tnull\tnull\t\t";
                    } else {
                        long sumA = 0;
                        String maxAT = "";
                        for (NoKeyRow a : aRows) {
                            sumA += a.v;
                            if (a.t.compareTo(maxAT) > 0) {
                                maxAT = a.t;
                            }
                        }
                        long sumB = 0;
                        String maxBT = "";
                        for (NoKeyRow b : bRows) {
                            sumB += b.v;
                            if (b.t.compareTo(maxBT) > 0) {
                                maxBT = b.t;
                            }
                        }
                        expectedCross = "n\tx\ty\tt\tu\n" + crossN + "\t" + (sumA * bRows.size()) + "\t" + (sumB * aRows.size()) + "\t" + maxAT + "\t" + maxBT;
                    }
                    final String product = "SELECT count(*) n, sum(a.v) x, sum(b.v) y, max(a.t) t, max(b.t) u FROM " + master + " a CROSS JOIN " + slave + " b";
                    assertExpected(product, expectedCross, compiler, context);

                    for (String join : JOINS) {
                        final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                        final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                        final boolean[] bMatched = new boolean[bRows.size()];
                        long cnt = 0;
                        final Map<IntPair, NoKeyGroup> groups = new HashMap<>();
                        for (NoKeyRow a : aRows) {
                            boolean matched = false;
                            for (int bi = 0; bi < bRows.size(); bi++) {
                                final NoKeyRow b = bRows.get(bi);
                                // In QuestDB, a.k <> b.k is true iff !Objects.equals(a.k, b.k)
                                if (a.v > b.v + 500 && (!Objects.equals(a.k, b.k) || a.t.compareTo(b.t) > 0)) {
                                    matched = true;
                                    bMatched[bi] = true;
                                    cnt++;
                                    groups.computeIfAbsent(new IntPair(a.k, b.k), _ -> new NoKeyGroup()).add(a.v, b.v, a.t, b.t);
                                }
                            }
                            if (!matched && isLeft) {
                                cnt++;
                                groups.computeIfAbsent(new IntPair(a.k, null), _ -> new NoKeyGroup()).add(a.v, null, a.t, null);
                            }
                        }
                        if (isRight) {
                            for (int bi = 0; bi < bRows.size(); bi++) {
                                if (!bMatched[bi]) {
                                    final NoKeyRow b = bRows.get(bi);
                                    cnt++;
                                    groups.computeIfAbsent(new IntPair(null, b.k), _ -> new NoKeyGroup()).add(null, b.v, null, b.t);
                                }
                            }
                        }
                        final List<String> groupLines = new ArrayList<>(groups.size());
                        for (Map.Entry<IntPair, NoKeyGroup> e : groups.entrySet()) {
                            final NoKeyGroup g = e.getValue();
                            groupLines.add(nullableInt(e.getKey().a) + "\t" + nullableInt(e.getKey().b) + "\t" + g.n + "\t"
                                    + (g.hasX ? Long.toString(g.x) : "null") + "\t"
                                    + (g.hasY ? Long.toString(g.y) : "null") + "\t"
                                    + (g.maxT == null ? "" : g.maxT) + "\t"
                                    + (g.maxU == null ? "" : g.maxU));
                        }
                        final String joined = " FROM " + master + " a " + join + " " + slave + " b ON a.v > b.v + 500 AND (a.k <> b.k OR a.t > b.t)";
                        assertExpected("SELECT count(*)" + joined, "count\n" + cnt, compiler, context);
                        assertExpected("SELECT a.k, b.k kb, count(*) n, sum(a.v) x, sum(b.v) y, max(a.t) t, max(b.t) u" + joined + " GROUP BY a.k, b.k",
                                formatSorted("k\tkb\tn\tx\ty\tt\tu", groupLines), compiler, context);
                        TestUtils.assertContains(rows("EXPLAIN SELECT count(*)" + joined, compiler, context), note);
                    }
                }
            }
            for (String sql : new String[]{
                    "SELECT /*+ leading(a b) */ count(*) n, sum(b.v) y FROM few a CROSS JOIN many b",
                    "SELECT /*+ leading(b a) */ count(*) n, sum(b.v) y FROM few a CROSS JOIN many b",
                    "SELECT a.v, b.v FROM few a CROSS JOIN many b",
                    "SELECT a.v, b.v FROM few a JOIN many b ON a.v > b.v LIMIT 10",
                    // the number of the rows is the product of the two sizes
                    "SELECT count(*) FROM few a CROSS JOIN many b"
            }) {
                TestUtils.assertNotContains(rows("EXPLAIN " + sql, compiler, context), note);
            }
        });
    }

    @Test
    public void testSymbolKeysOfTwoTables() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // each table has texts that the other one lacks, in an order of its own, and NULL
            engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 11 = 0 THEN NULL ELSE 'k' || (x * 7 % 40) END)::SYMBOL s, ('t' || x % 5)::SYMBOL t, timestamp_sequence(0, 60_000_000) ts FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, (CASE WHEN x % 13 = 0 THEN NULL ELSE 'k' || (x * 3 % 60) END)::SYMBOL s, ('t' || x % 7)::SYMBOL t FROM long_sequence(90))", context);
            engine.execute("CREATE TABLE c AS (SELECT x w, ('t' || x)::SYMBOL t FROM long_sequence(3))", context);

            final List<Sym2Row> baseP = new ArrayList<>(4_000);
            for (int x = 1; x <= 4_000; x++) {
                baseP.add(new Sym2Row(x, x % 11 == 0 ? null : "k" + (x * 7 % 40), "t" + (x % 5)));
            }
            final List<Sym2Row> baseB = new ArrayList<>(90);
            final Map<String, List<Integer>> bByS = new HashMap<>();
            final Map<String, List<Integer>> bByT = new HashMap<>();
            final Set<String> bSSet = new HashSet<>();
            for (int x = 1; x <= 90; x++) {
                final Sym2Row row = new Sym2Row(x, x % 13 == 0 ? null : "k" + (x * 3 % 60), "t" + (x % 7));
                final int bi = baseB.size();
                baseB.add(row);
                bByS.computeIfAbsent(row.s, _ -> new ArrayList<>()).add(bi);
                bByT.computeIfAbsent(row.t, _ -> new ArrayList<>()).add(bi);
                bSSet.add(row.s);
            }
            final Map<String, Long> cByT = Map.of("t1", 1L, "t2", 2L, "t3", 3L);

            final String[] pSqls = {
                    "p",
                    "(SELECT * FROM p WHERE id % 3 = 0)",
                    "(SELECT t, s, id + 1 id FROM p WHERE id % 3 = 0)",
                    // the key of one table, and that of the other one
                    "(SELECT t s, id, s t FROM p)",
                    // rows of two scans, and keys that the query computes, have no dictionary of a table
                    "(SELECT id, s, t FROM p UNION ALL SELECT v, s, t FROM b)",
                    "(SELECT id, (s || '')::SYMBOL s, t FROM p)",
            };
            final String[] conditions = {
                    "p.s = b.s",
                    "p.s = b.s AND p.t = b.t",
                    "p.t = b.t AND p.s = b.s AND p.id > b.v"
            };
            for (int pi = 0; pi < pSqls.length; pi++) {
                final String p = pSqls[pi];
                final List<Sym2Row> pRows = new ArrayList<>();
                switch (pi) {
                    case 0 -> pRows.addAll(baseP);
                    case 1 -> {
                        for (Sym2Row r : baseP) {
                            if (r.id % 3 == 0) {
                                pRows.add(r);
                            }
                        }
                    }
                    case 2 -> {
                        for (Sym2Row r : baseP) {
                            if (r.id % 3 == 0) {
                                pRows.add(new Sym2Row(r.id + 1, r.s, r.t));
                            }
                        }
                    }
                    case 3 -> {
                        for (Sym2Row r : baseP) {
                            pRows.add(new Sym2Row(r.id, r.t, r.s));
                        }
                    }
                    case 4 -> {
                        pRows.addAll(baseP);
                        pRows.addAll(baseB);
                    }
                    default -> {
                        // In QuestDB, concat ignores NULL text so NULL || '' produces non-null empty string ""
                        for (Sym2Row r : baseP) {
                            pRows.add(new Sym2Row(r.id, r.s == null ? "" : r.s, r.t));
                        }
                    }
                }
                for (String join : JOINS) {
                    final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                    final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                    for (int ci = 0; ci < conditions.length; ci++) {
                        final String condition = conditions[ci];
                        final boolean[] bMatched = new boolean[baseB.size()];
                        long cnt = 0;
                        final List<String> detail = new ArrayList<>();
                        final Map<StrLong, CountSum> groups = new HashMap<>();
                        for (Sym2Row pr : pRows) {
                            final List<Integer> bs = bByS.get(pr.s);
                            boolean matched = false;
                            if (bs != null) {
                                for (int bi : bs) {
                                    final Sym2Row br = baseB.get(bi);
                                    final boolean ok = switch (ci) {
                                        case 0 -> true;
                                        case 1 -> Objects.equals(pr.t, br.t);
                                        default -> Objects.equals(pr.t, br.t) && pr.id > br.id;
                                    };
                                    if (ok) {
                                        matched = true;
                                        bMatched[bi] = true;
                                        cnt++;
                                        detail.add(pr.id + "\t" + nullableStr(pr.s) + "\t" + br.id + "\t" + nullableStr(br.s));
                                        groups.computeIfAbsent(new StrLong(br.s, br.id), _ -> new CountSum()).add(pr.id);
                                    }
                                }
                            }
                            if (!matched && isLeft) {
                                cnt++;
                                detail.add(pr.id + "\t" + nullableStr(pr.s) + "\tnull\t");
                                groups.computeIfAbsent(new StrLong(null, null), _ -> new CountSum()).add(pr.id);
                            }
                        }
                        if (isRight) {
                            for (int bi = 0; bi < baseB.size(); bi++) {
                                if (!bMatched[bi]) {
                                    final Sym2Row br = baseB.get(bi);
                                    cnt++;
                                    detail.add("null\t\t" + br.id + "\t" + nullableStr(br.s));
                                    groups.computeIfAbsent(new StrLong(br.s, br.id), _ -> new CountSum()).addNull();
                                }
                            }
                        }
                        final String expectedCnt = "count\n" + cnt;
                        final String expectedDetail = formatSorted("id\ts\tv\tbs", detail);
                        final List<String> groupLines = new ArrayList<>(groups.size());
                        for (Map.Entry<StrLong, CountSum> e : groups.entrySet()) {
                            final CountSum cs = e.getValue();
                            groupLines.add(nullableStr(e.getKey().s) + "\t" + nullableLong(e.getKey().v) + "\t" + cs.count + "\t" + (cs.hasSum ? Long.toString(cs.sum) : "null"));
                        }
                        final String expectedGroup = formatSorted("s\tv\tc\ti", groupLines);
                        for (String hint : new String[]{"/*+ leading(p b) */ ", "/*+ leading(b p) */ "}) {
                            final String joined = " FROM " + p + " p " + join + " b ON " + condition;
                            assertExpected("SELECT " + hint + "count(*)" + joined, expectedCnt, compiler, context);
                            assertExpected("SELECT " + hint + "p.id, p.s, b.v, b.s bs" + joined, expectedDetail, compiler, context);
                            assertExpected("SELECT " + hint + "b.s, b.v, count(*) c, sum(p.id) i" + joined + " GROUP BY b.s, b.v", expectedGroup, compiler, context);
                        }
                    }
                }
                long exCnt = 0;
                long exSum = 0;
                for (Sym2Row pr : pRows) {
                    if (bSSet.contains(pr.s)) {
                        exCnt++;
                        exSum += pr.id;
                    }
                }
                assertExpected("SELECT count(*) c, sum(p.id) i FROM " + p + " p WHERE EXISTS (SELECT 1 FROM b WHERE b.s = p.s)",
                        "c\ti\n" + exCnt + "\t" + (exCnt == 0 ? "null" : Long.toString(exSum)), compiler, context);
            }
            for (String join : JOINS) {
                final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                for (boolean onS : new boolean[]{true, false}) {
                    final boolean[] bMatched = new boolean[baseB.size()];
                    long n = 0;
                    long sumI = 0;
                    long sumV = 0;
                    long sumW = 0;
                    boolean hasI = false;
                    boolean hasV = false;
                    boolean hasW = false;
                    for (Sym2Row pr : baseP) {
                        final Long cw = cByT.get(pr.t);
                        if (cw == null) {
                            continue;
                        }
                        final List<Integer> bs = onS ? bByS.get(pr.s) : bByT.get(pr.t);
                        if (bs != null) {
                            for (int bi : bs) {
                                bMatched[bi] = true;
                                n++;
                                sumI += pr.id;
                                sumV += baseB.get(bi).id;
                                sumW += cw;
                                hasI = hasV = hasW = true;
                            }
                        } else if (isLeft) {
                            n++;
                            sumI += pr.id;
                            sumW += cw;
                            hasI = hasW = true;
                        }
                    }
                    if (isRight) {
                        for (int bi = 0; bi < baseB.size(); bi++) {
                            if (!bMatched[bi]) {
                                n++;
                                sumV += baseB.get(bi).id;
                                hasV = true;
                            }
                        }
                    }
                    final String expected = "n\ti\tv\tw\n" + n + "\t"
                            + (hasI ? Long.toString(sumI) : "null") + "\t"
                            + (hasV ? Long.toString(sumV) : "null") + "\t"
                            + (hasW ? Long.toString(sumW) : "null");
                    // the drivers that probe read p behind the build of c, or c
                    assertExpected("SELECT count(*) n, sum(p.id) i, sum(b.v) v, sum(c.w) w FROM p JOIN c ON p.t = c.t " + join + " b ON " + (onS ? "p.s = b.s" : "c.t = b.t"),
                            expected, compiler, context);
                }
            }
        });
    }

    @Test
    public void testSymbolKeysThatTablesGetBetweenExecutions() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // room for all keys, as a table that gets more changes the metadata that the plans know
            engine.execute("CREATE TABLE p AS (SELECT x id, 'k' || x % 5 s, timestamp_sequence(0, 60_000_000) ts FROM long_sequence(2_000)), CAST(s AS SYMBOL CAPACITY 1024) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, 'k' || (x + 3) s FROM long_sequence(4)), CAST(s AS SYMBOL CAPACITY 1024)", context);
            final List<SymRow> pRows = new ArrayList<>();
            for (int x = 1; x <= 2_000; x++) {
                pRows.add(new SymRow(x, "k" + (x % 5)));
            }
            final List<SymRow> bRows = new ArrayList<>();
            for (int x = 1; x <= 4; x++) {
                bRows.add(new SymRow(x, "k" + (x + 3)));
            }
            final ObjList<String> queries = new ObjList<>();
            for (String join : JOINS) {
                queries.add("SELECT p.id, p.s, b.v, b.s bs FROM p " + join + " b ON p.s = b.s");
            }
            queries.add("SELECT b.v, count(*) c FROM p JOIN b ON p.s = b.s GROUP BY b.v");
            final ObjList<RecordCursorFactory> factories = new ObjList<>();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0, n = queries.size(); i < n; i++) {
                    factories.add(compiler.compile(queries.getQuick(i), context).getRecordCursorFactory());
                }
                for (int round = 0; round < 4; round++) {
                    final Map<String, List<Integer>> bByS = new HashMap<>();
                    for (int bi = 0; bi < bRows.size(); bi++) {
                        bByS.computeIfAbsent(bRows.get(bi).s, _ -> new ArrayList<>()).add(bi);
                    }
                    final Map<Long, Long> groupCounts = new HashMap<>();
                    for (int ji = 0; ji < JOINS.length; ji++) {
                        final String join = JOINS[ji];
                        final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                        final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                        final boolean[] bMatched = new boolean[bRows.size()];
                        final List<String> lines = new ArrayList<>();
                        for (SymRow pr : pRows) {
                            final List<Integer> bs = bByS.get(pr.s);
                            if (bs != null) {
                                for (int bi : bs) {
                                    final SymRow br = bRows.get(bi);
                                    bMatched[bi] = true;
                                    lines.add(pr.v + "\t" + nullableStr(pr.s) + "\t" + br.v + "\t" + nullableStr(br.s));
                                    if (ji == 0) {
                                        groupCounts.merge(br.v, 1L, Long::sum);
                                    }
                                }
                            } else if (isLeft) {
                                lines.add(pr.v + "\t" + nullableStr(pr.s) + "\tnull\t");
                            }
                        }
                        if (isRight) {
                            for (int bi = 0; bi < bRows.size(); bi++) {
                                if (!bMatched[bi]) {
                                    final SymRow br = bRows.get(bi);
                                    lines.add("null\t\t" + br.v + "\t" + nullableStr(br.s));
                                }
                            }
                        }
                        TestUtils.assertEquals(queries.getQuick(ji), formatSorted("id\ts\tv\tbs", lines), rows(factories.getQuick(ji), context));
                    }
                    final List<String> groupLines = new ArrayList<>(groupCounts.size());
                    for (Map.Entry<Long, Long> e : groupCounts.entrySet()) {
                        groupLines.add(e.getKey() + "\t" + e.getValue());
                    }
                    TestUtils.assertEquals(queries.getQuick(4), formatSorted("v\tc", groupLines), rows(factories.getQuick(4), context));

                    // first the build gets a key that only the probing table has, then both get many, then NULL
                    switch (round) {
                        case 0 -> {
                            engine.execute("INSERT INTO b VALUES (100, 'k0')", context);
                            bRows.add(new SymRow(100, "k0"));
                        }
                        case 1 -> {
                            engine.execute("INSERT INTO p SELECT x, 'n' || x, timestamp_sequence('1970-01-03', 1_000_000) FROM long_sequence(300)", context);
                            engine.execute("INSERT INTO b SELECT x, 'n' || (400 - x) FROM long_sequence(300)", context);
                            for (int x = 1; x <= 300; x++) {
                                pRows.add(new SymRow(x, "n" + x));
                                bRows.add(new SymRow(x, "n" + (400 - x)));
                            }
                        }
                        default -> {
                            engine.execute("INSERT INTO p VALUES (-1, NULL, '1970-01-04')", context);
                            engine.execute("INSERT INTO b VALUES (-1, NULL)", context);
                            pRows.add(new SymRow(-1, null));
                            bRows.add(new SymRow(-1, null));
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
                Misc.freeObjList(factories);
            }
        });
    }

    @Test
    public void testLargeSymbolJoinUsesBackingSymbolMapAcrossJoinKindsAndSides() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // > 4_096 distinct symbols, including empty string, 4-byte UTF-16 surrogates, duplicates, and NULLs
            engine.execute(
                    """
                            CREATE TABLE big_sym AS (
                                SELECT
                                    CASE
                                        WHEN x = 1 THEN ''
                                        WHEN x = 2 THEN '\uD83D\uDE80'
                                        WHEN x = 3 THEN '\uD83D\uDE00_mix'
                                        WHEN x % 500 = 0 THEN NULL
                                        ELSE 'sym_' || x
                                    END::SYMBOL s,
                                    x v
                                FROM long_sequence(5_000)
                            )""",
                    context
            );
            engine.execute(
                    "INSERT INTO big_sym VALUES ('sym_42', 10_042), ('\uD83D\uDE80', 10_002), ('', 10_001), (NULL, 10_000)",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE small_sym AS (
                                SELECT
                                    CASE
                                        WHEN x = 1 THEN ''
                                        WHEN x = 2 THEN '\uD83D\uDE80'
                                        WHEN x = 3 THEN '\uD83D\uDE00_mix'
                                        WHEN x = 4 THEN NULL
                                        WHEN x <= 100 THEN 'sym_' || (x * 40)
                                        ELSE 'only_small_' || x
                                    END::SYMBOL s,
                                    x u
                                FROM long_sequence(150)
                            )""",
                    context
            );

            final List<SymRow> bigRows = new ArrayList<>(5_004);
            for (int x = 1; x <= 5_000; x++) {
                final String s = switch (x) {
                    case 1 -> "";
                    case 2 -> "\uD83D\uDE80";
                    case 3 -> "\uD83D\uDE00_mix";
                    default -> x % 500 == 0 ? null : "sym_" + x;
                };
                bigRows.add(new SymRow(x, s));
            }
            bigRows.add(new SymRow(10_042, "sym_42"));
            bigRows.add(new SymRow(10_002, "\uD83D\uDE80"));
            bigRows.add(new SymRow(10_001, ""));
            bigRows.add(new SymRow(10_000, null));

            final List<SymRow> smallRows = new ArrayList<>(150);
            for (int x = 1; x <= 150; x++) {
                final String s = switch (x) {
                    case 1 -> "";
                    case 2 -> "\uD83D\uDE80";
                    case 3 -> "\uD83D\uDE00_mix";
                    case 4 -> null;
                    default -> x <= 100 ? "sym_" + (x * 40) : "only_small_" + x;
                };
                smallRows.add(new SymRow(x, s));
            }

            // Both table orders exercise BuildSide.SMALLER (building big_sym as master OR slave)
            // across INNER, LEFT, RIGHT, and FULL joins.
            for (String join : JOINS) {
                assertExpected(
                        "SELECT a.s, a.u, b.s, b.v FROM small_sym a " + join + " big_sym b ON a.s = b.s",
                        expectedSymJoin(smallRows, bigRows, join, "s\tu\ts1\tv"),
                        compiler,
                        context
                );
                assertExpected(
                        "SELECT a.s, a.v, b.s, b.u FROM big_sym a " + join + " small_sym b ON a.s = b.s",
                        expectedSymJoin(bigRows, smallRows, join, "s\tv\ts1\tu"),
                        compiler,
                        context
                );
            }

            // > 65_536 distinct symbols: exercise BOTH sides of the `probeInputSize > 2L * symbolCount` flip
            engine.execute(
                    "CREATE TABLE huge_sym AS (SELECT ('h_' || x)::SYMBOL s, x v FROM long_sequence(70_000))",
                    context
            );
            engine.execute(
                    "CREATE TABLE probe_small AS (SELECT ('h_' || (x * 60))::SYMBOL s, x u FROM long_sequence(1_000))",
                    context
            );
            engine.execute(
                    "CREATE TABLE probe_large AS (SELECT ('h_' || ((x % 75_000) + 1))::SYMBOL s, x u FROM long_sequence(150_000))",
                    context
            );
            for (String join : JOINS) {
                final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                assertExpected(
                        "SELECT count(*) c, sum(a.u) su, sum(b.v) sv FROM probe_small a " + join + " huge_sym b ON a.s = b.s",
                        expectedHugeSymJoin(1_000, false, isLeft, isRight),
                        compiler,
                        context
                );
                assertExpected(
                        "SELECT count(*) c, sum(a.u) su, sum(b.v) sv FROM probe_large a " + join + " huge_sym b ON a.s = b.s",
                        expectedHugeSymJoin(150_000, true, isLeft, isRight),
                        compiler,
                        context
                );
            }
        });
    }

    @Test
    public void testWideBuildRowsWithVarlenTypesAcrossKindsAndCursorReuse() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE p_wide AS (
                                SELECT
                                    CASE WHEN x % 17 = 0 THEN NULL ELSE x % 70 END k,
                                    x r,
                                    ('p_' || x)::VARCHAR tag
                                FROM long_sequence(120)
                            )""",
                    context
            );
            // 20 columns (> 128 B build row) covering VARCHAR, STRING, SYMBOL, BINARY, UUID, DECIMAL(38, 2), DOUBLE[], and LONGs
            engine.execute(
                    """
                            CREATE TABLE b_wide AS (
                                SELECT
                                    CASE WHEN x % 19 = 0 THEN NULL ELSE x % 80 END k,
                                    x r,
                                    CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE ('vc_\u03B1\u03B2_' || x) END::VARCHAR v1,
                                    CASE WHEN x % 8 = 0 THEN NULL WHEN x % 13 = 0 THEN '' ELSE ('str_\uD83D\uDE80_' || x) END::STRING s1,
                                    CASE WHEN x % 9 = 0 THEN NULL ELSE ('sym_' || (x % 30)) END::SYMBOL sym,
                                    CASE WHEN x % 6 = 0 THEN NULL ELSE rnd_uuid4() END u,
                                    CASE WHEN x % 5 = 0 THEN NULL ELSE (x * 123)::DECIMAL(38, 2) END d,
                                    CASE WHEN x % 10 = 0 THEN NULL ELSE rnd_bin(1, 16, 0) END bin,
                                    CASE WHEN x % 7 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, (x + 0.5)::DOUBLE] END arr,
                                    x + 1 c1, x + 2 c2, x + 3 c3, x + 4 c4, x + 5 c5,
                                    x + 6 c6, x + 7 c7, x + 8 c8, x + 9 c9, x + 10 c10, x + 11 c11
                                FROM long_sequence(90)
                            )""",
                    context
            );

            final List<WideRow> pRows = new ArrayList<>(120);
            final StringSink rowSink = new StringSink();
            scan("SELECT k, r, tag FROM p_wide", compiler, context, (rec, meta) -> {
                final long k = rec.getLong(0);
                rowSink.clear();
                CursorPrinter.println(rec, meta, rowSink);
                pRows.add(new WideRow(k == Numbers.LONG_NULL ? null : k, rowSink.subSequence(0, rowSink.length() - 1).toString()));
            });
            final List<WideRow> bRows = new ArrayList<>(90);
            final Map<Long, List<Integer>> bByK = new HashMap<>();
            scan("SELECT k bk, v1, s1, sym, u, d, bin, arr, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11 FROM b_wide", compiler, context, (rec, meta) -> {
                final long k = rec.getLong(0);
                final Long key = k == Numbers.LONG_NULL ? null : k;
                rowSink.clear();
                CursorPrinter.println(rec, meta, rowSink);
                final int bi = bRows.size();
                bRows.add(new WideRow(key, rowSink.subSequence(0, rowSink.length() - 1).toString()));
                bByK.computeIfAbsent(key, _ -> new ArrayList<>()).add(bi);
            });
            final String pNull = "null\tnull\t";
            final String bNull = String.join(
                    "\t",
                    "null", "", "", "", "", "", "", "null",
                    "null", "null", "null", "null", "null", "null", "null", "null", "null", "null", "null"
            );
            final String wideHeader = "k\tr\ttag\tbk\tv1\ts1\tsym\tu\td\tbin\tarr\tc1\tc2\tc3\tc4\tc5\tc6\tc7\tc8\tc9\tc10\tc11";

            for (String join : JOINS) {
                final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
                final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
                final boolean[] bMatched = new boolean[bRows.size()];
                final List<String> lines = new ArrayList<>();
                for (WideRow pr : pRows) {
                    final List<Integer> bs = bByK.get(pr.k);
                    if (bs != null) {
                        for (int bi : bs) {
                            bMatched[bi] = true;
                            lines.add(pr.text + "\t" + bRows.get(bi).text);
                        }
                    } else if (isLeft) {
                        lines.add(pr.text + "\t" + bNull);
                    }
                }
                if (isRight) {
                    for (int bi = 0; bi < bRows.size(); bi++) {
                        if (!bMatched[bi]) {
                            lines.add(pNull + "\t" + bRows.get(bi).text);
                        }
                    }
                }
                final String expected = formatSorted(wideHeader, lines);
                final String sql = "SELECT p.k, p.r, p.tag, b.k bk, b.v1, b.s1, b.sym, b.u, b.d, b.bin, b.arr, "
                        + "b.c1, b.c2, b.c3, b.c4, b.c5, b.c6, b.c7, b.c8, b.c9, b.c10, b.c11 "
                        + "FROM p_wide p " + join + " b_wide b ON p.k = b.k";
                assertExpected(sql, expected, compiler, context);

                // Reuse the same compiled factory across two executions AND `cursor.toTop()`.
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals(sql + " pass 1", expected, rows(factory, context));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink sink1 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink1);
                        final String[] p1 = sink1.toString().split("\n", 2);
                        TestUtils.assertEquals(sql + " pass 2", expected, p1[0] + "\n" + p1[1].lines().sorted().collect(Collectors.joining("\n")));
                        cursor.toTop();
                        final StringSink sink2 = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), sink2);
                        final String[] p2 = sink2.toString().split("\n", 2);
                        TestUtils.assertEquals(sql + " toTop", expected, p2[0] + "\n" + p2[1].lines().sorted().collect(Collectors.joining("\n")));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testImpliedKeyOuterJoinVolatileResidualNoDroppedRows() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final String[][] typeSpecs = {
                    {"INT", "null"},
                    {"VARCHAR", "null"},
                    {"BYTE", "0::BYTE"},
                    {"SHORT", "0::SHORT"},
                    {"CHAR", "0::CHAR"},
                    {"BOOLEAN", "false"},
            };
            final String[] joinTypes = {"LEFT", "RIGHT", "FULL"};
            final String[] onPredicates = {"rnd_boolean()", "rnd_int(0, 1, 0) = 1"};

            for (String joinType : joinTypes) {
                final String expectedOp = switch (joinType) {
                    case "LEFT" -> "Hash Left Join";
                    case "RIGHT" -> "Hash Right Join";
                    default -> "Hash Full Join";
                };
                for (String[] spec : typeSpecs) {
                    final String type = spec[0];
                    final String sentinel = spec[1];
                    engine.execute("DROP TABLE IF EXISTS ik_a", context);
                    engine.execute("DROP TABLE IF EXISTS ik_b", context);
                    engine.execute("CREATE TABLE ik_a (id INT, k " + type + ")", context);
                    engine.execute("CREATE TABLE ik_b (id INT, k " + type + ")", context);
                    if (joinType.equals("RIGHT")) {
                        engine.execute("INSERT INTO ik_a VALUES (1, " + sentinel + ")", context);
                        engine.execute("INSERT INTO ik_b SELECT x::INT, " + sentinel + " FROM long_sequence(100)", context);
                    } else {
                        engine.execute("INSERT INTO ik_a SELECT x::INT, " + sentinel + " FROM long_sequence(100)", context);
                        engine.execute("INSERT INTO ik_b VALUES (1, " + sentinel + ")", context);
                    }

                    for (String on : onPredicates) {
                        for (String hint : new String[]{"", "/*+ parallel(1) */ "}) {
                            final String sql = "SELECT " + hint + "count() FROM ik_a a " + joinType + " JOIN ik_b b ON " + on + " WHERE a.k = b.k";
                            final String plan = rows("EXPLAIN " + sql, compiler, context);
                            TestUtils.assertContains(plan, expectedOp);
                            final String out = rows(sql, compiler, context);
                            final long count = Long.parseLong(out.split("\n")[1].trim());
                            if (joinType.equals("FULL")) {
                                Assert.assertTrue(sql + " (" + type + ") dropped rows: " + count, count >= 100L);
                            } else {
                                Assert.assertEquals(sql + " (" + type + ") dropped rows", 100L, count);
                            }
                        }
                    }

                    // Alternating stateful residual: verify strictly 100 evaluations (zero double-evals) and zero dropped rows.
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            return (count & 1) == 0;
                        }
                    });
                    final String counterSql = "SELECT /*+ parallel(1) */ count() FROM ik_a a " + joinType + " JOIN ik_b b ON test_latched_counter() WHERE a.k = b.k";
                    final long counterCount = Long.parseLong(rows(counterSql, compiler, context).split("\n")[1].trim());
                    Assert.assertEquals(counterSql + " (" + type + ") must evaluate each pair strictly once", 100, TestLatchedCounterFunctionFactory.getCount());
                    if (joinType.equals("FULL")) {
                        Assert.assertTrue(counterSql + " (" + type + ") dropped rows: " + counterCount, counterCount >= 100L);
                    } else {
                        Assert.assertEquals(counterSql + " (" + type + ") dropped rows", 100L, counterCount);
                    }
                }
            }
        });
    }

    private static void assertOnWorkers(JoinTest test) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("batch-join", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    // the drivers of a few rows show what those of many do
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    try {
                        test.run(engine, compiler, context);
                    } finally {
                        // a query of the next test would call what this one leaves
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                },
                configuration,
                LOG
        ));
    }

    /**
     * Expects {@code expected} in any order from {@code sql} in the drivers and on one thread.
     */
    private static void assertExpected(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        TestUtils.assertEquals(sql, expected, rows(sql, compiler, context));
        final String serial = sql.contains("/*+ ") ? sql.replace("/*+ ", "/*+ parallel(1) ") : sql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
        TestUtils.assertEquals(serial, expected, rows(serial, compiler, context));
    }

    /**
     * Expects a plan with {@code operation} on four drivers, whose first two scans read {@code first} and {@code second},
     * with {@code note} or none, and {@code expected} rows.
     */
    private static void assertPlan(String sql, String expected, String operation, String first, String second, @Nullable String note, SqlCompiler compiler,
                                   SqlExecutionContext context) throws Exception {
        assertExpected(sql, expected, compiler, context);
        final String plan = rows("EXPLAIN " + sql, compiler, context);
        Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains(operation) && line.endsWith(" 4 |")));
        int scan = -1;
        for (String table : new String[]{first, second}) {
            scan = plan.indexOf("Table Scan", scan + 1);
            Assert.assertTrue(plan, scan >= 0);
            TestUtils.assertContains(plan.substring(scan, plan.indexOf('\n', scan)), "| " + table + " ");
        }
        if (note != null) {
            TestUtils.assertContains(plan, note);
        } else {
            TestUtils.assertNotContains(plan, "builds the input that reports fewer rows");
        }
    }

    private static String expectedHugeSymJoin(int probeSize, boolean isLargeProbe, boolean isLeft, boolean isRight) {
        final boolean[] hugeMatched = new boolean[70_000];
        long c = 0;
        long su = 0;
        long sv = 0;
        boolean hasU = false;
        boolean hasV = false;
        for (int u = 1; u <= probeSize; u++) {
            final int key = isLargeProbe ? (u % 75_000) + 1 : u * 60;
            if (key <= 70_000) {
                hugeMatched[key - 1] = true;
                c++;
                su += u;
                sv += key;
                hasU = hasV = true;
            } else if (isLeft) {
                c++;
                su += u;
                hasU = true;
            }
        }
        if (isRight) {
            for (int v = 1; v <= 70_000; v++) {
                if (!hugeMatched[v - 1]) {
                    c++;
                    sv += v;
                    hasV = true;
                }
            }
        }
        return "c\tsu\tsv\n" + c + "\t" + (hasU ? Long.toString(su) : "null") + "\t" + (hasV ? Long.toString(sv) : "null");
    }

    private static String expectedSymJoin(List<SymRow> left, List<SymRow> right, String join, String header) {
        final boolean isLeft = join.equals("LEFT JOIN") || join.equals("FULL JOIN");
        final boolean isRight = join.equals("RIGHT JOIN") || join.equals("FULL JOIN");
        final Map<String, List<Integer>> rightByS = new HashMap<>();
        for (int ri = 0; ri < right.size(); ri++) {
            rightByS.computeIfAbsent(right.get(ri).s, _ -> new ArrayList<>()).add(ri);
        }
        final boolean[] rightMatched = new boolean[right.size()];
        final List<String> lines = new ArrayList<>();
        for (SymRow a : left) {
            final List<Integer> rs = rightByS.get(a.s);
            if (rs != null) {
                for (int ri : rs) {
                    final SymRow b = right.get(ri);
                    rightMatched[ri] = true;
                    lines.add(nullableStr(a.s) + "\t" + a.v + "\t" + nullableStr(b.s) + "\t" + b.v);
                }
            } else if (isLeft) {
                lines.add(nullableStr(a.s) + "\t" + a.v + "\t\tnull");
            }
        }
        if (isRight) {
            for (int ri = 0; ri < right.size(); ri++) {
                if (!rightMatched[ri]) {
                    final SymRow b = right.get(ri);
                    lines.add("\tnull\t" + nullableStr(b.s) + "\t" + b.v);
                }
            }
        }
        return formatSorted(header, lines);
    }

    private static String formatSorted(String header, List<String> lines) {
        if (lines.isEmpty()) {
            return header + "\n";
        }
        final String[] arr = lines.toArray(new String[0]);
        return formatSorted(header, arr);
    }

    private static String formatSorted(String header, String[] lines) {
        if (lines.length == 0) {
            return header + "\n";
        }
        Arrays.sort(lines);
        int totalLen = header.length() + lines.length;
        for (String line : lines) {
            totalLen += line.length();
        }
        final StringBuilder sb = new StringBuilder(totalLen);
        sb.append(header);
        for (String line : lines) {
            sb.append('\n').append(line);
        }
        return sb.toString();
    }

    private static String nullableInt(@Nullable Integer v) {
        return v == null ? "null" : Integer.toString(v);
    }

    private static String nullableLong(@Nullable Long v) {
        return v == null ? "null" : Long.toString(v);
    }

    private static String nullableStr(@Nullable String s) {
        return s == null ? "" : s;
    }

    /**
     * The rows of {@code sql} under their header, sorted by their text but for the lines of a plan.
     */
    private static String rows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return sql.startsWith("EXPLAIN ") ? text(factory, context) : rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final String[] lines = text(factory, context).split("\n", 2);
        return lines[0] + "\n" + lines[1].lines().sorted().collect(Collectors.joining("\n"));
    }

    private static void scan(String sql, SqlCompiler compiler, SqlExecutionContext context, RowConsumer consumer) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final RecordMetadata meta = factory.getMetadata();
            try (RecordCursor cursor = factory.getCursor(context)) {
                final Record rec = cursor.getRecord();
                while (cursor.hasNext()) {
                    consumer.accept(rec, meta);
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String text(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String utf8OrEmpty(@Nullable Utf8String s) {
        return s == null ? "" : s.toString();
    }

    private static final class CountSum {
        long count;
        boolean hasSum;
        long sum;

        void add(long v) {
            count++;
            sum += v;
            hasSum = true;
        }

        void addNull() {
            count++;
        }
    }

    private static final class GroupStats {
        long count;
        boolean hasSum;
        @Nullable Utf8String maxText;
        long sum;

        void add(long v, @Nullable Utf8String t) {
            count++;
            sum += v;
            hasSum = true;
            if (t != null && (maxText == null || Utf8s.compare(t, maxText) > 0)) {
                maxText = t;
            }
        }

        void addNull() {
            count++;
        }
    }

    private record IntPair(@Nullable Integer a, @Nullable Integer b) {
    }

    @FunctionalInterface
    private interface JoinTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    private record LongInt(long v, @Nullable Integer k) {
    }

    private static final class NoKeyGroup {
        boolean hasX;
        boolean hasY;
        @Nullable String maxT;
        @Nullable String maxU;
        long n;
        long x;
        long y;

        void add(@Nullable Long av, @Nullable Long bv, @Nullable String at, @Nullable String bt) {
            n++;
            if (av != null) {
                x += av;
                hasX = true;
            }
            if (bv != null) {
                y += bv;
                hasY = true;
            }
            if (at != null && (maxT == null || at.compareTo(maxT) > 0)) {
                maxT = at;
            }
            if (bt != null && (maxU == null || bt.compareTo(maxU) > 0)) {
                maxU = bt;
            }
        }
    }

    private record NoKeyRow(long v, @Nullable Integer k, String t) {
    }

    @FunctionalInterface
    private interface RowConsumer {
        void accept(Record rec, RecordMetadata meta);
    }

    private record StrLong(@Nullable String s, @Nullable Long v) {
    }

    private record Sym2Row(long id, @Nullable String s, @Nullable String t) {
    }

    private record SymRow(long v, @Nullable String s) {
    }

    private record UsedRow(long v, int k, @Nullable String s, @Nullable Utf8String t, long ts) {
    }

    private record WideRow(@Nullable Long k, String text) {
    }
}
