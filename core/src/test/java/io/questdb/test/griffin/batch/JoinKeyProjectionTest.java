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

import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The batch engine joins on the values of expressions by a key that an input computes. An independent plain-Java
 * reference model computes the expected rows directly from the generated table data.
 */
public class JoinKeyProjectionTest extends AbstractCairoTest {
    private static final String[] JOINS = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};
    private static final List<RowA> TABLE_A = buildTableA();
    private static final List<RowB> TABLE_B = buildTableB();
    private static final List<RowC> TABLE_C = buildTableC();
    private static final List<RowT> TABLE_TA = buildTableTa();
    private static final List<RowT> TABLE_TB = buildTableTb();

    @Test
    public void testComputedColumnsStayHidden() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String abStarHeader = "id\tx\tk\td\tv\tid1\ty\tk1\te";
            final List<Pair<RowA, RowB>> x2EqY = join(TABLE_A, TABLE_B, "JOIN", (a, b) -> eqInt(intMul(a.x, 2), b.y));
            final List<String> x2EqYRows = new ArrayList<>(x2EqY.size());
            for (Pair<RowA, RowB> p : x2EqY) {
                x2EqYRows.add(formatRowA(p.left) + "\t" + formatRowB(p.right));
            }
            assertKeyed("SELECT * FROM a JOIN b ON a.x * 2 = b.y", "a.x * 2 = b.y", formatResult(abStarHeader, x2EqYRows));

            final List<Pair<RowA, RowB>> x1EqYm1 = join(TABLE_A, TABLE_B, "LEFT JOIN", (a, b) -> eqInt(intAdd(a.x, 1), intSub(b.y, 1)));
            final List<String> leftRows = new ArrayList<>(x1EqYm1.size());
            for (Pair<RowA, RowB> p : x1EqYm1) {
                leftRows.add(formatRowA(p.left) + "\t" + fmtInt(p.right == null ? Numbers.INT_NULL : p.right.y));
            }
            assertKeyed("SELECT a.*, b.y FROM a LEFT JOIN b ON a.x + 1 = b.y - 1", "a.x + 1 = b.y - 1", formatResult("id\tx\tk\td\tv\ty", leftRows));

            final List<String> xGt5Rows = new ArrayList<>();
            for (Pair<RowA, RowB> p : x2EqY) {
                if (p.left.x != Numbers.INT_NULL && p.left.x > 5) {
                    xGt5Rows.add(formatRowA(p.left) + "\t" + formatRowB(p.right));
                }
            }
            assertKeyed("SELECT * FROM (SELECT * FROM a JOIN b ON a.x * 2 = b.y) WHERE x > 5", "a.x * 2 = b.y", formatResult(abStarHeader, xGt5Rows));

            final List<String> unionRows = new ArrayList<>(x2EqYRows);
            for (Pair<RowA, RowB> p : join(TABLE_A, TABLE_B, "JOIN", (a, b) -> eqInt(a.x, intAdd(b.y, 7)))) {
                unionRows.add(formatRowA(p.left) + "\t" + formatRowB(p.right));
            }
            assertKeyed("SELECT * FROM a JOIN b ON a.x * 2 = b.y UNION ALL SELECT * FROM a JOIN b ON a.x = b.y + 7", "a.x = b.y + 7",
                    formatResult(abStarHeader, unionRows));

            assertKeyed("SELECT count() FROM a JOIN b ON a.x * 2 = b.y", "a.x * 2 = b.y", "count\n" + x2EqY.size());

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE copied AS (SELECT * FROM a JOIN b ON a.x * 2 = b.y)");
                execute("INSERT INTO copied SELECT * FROM a JOIN b ON a.x * 2 = b.y");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final List<String> doubledRows = new ArrayList<>(x2EqYRows.size() * 2);
            doubledRows.addAll(x2EqYRows);
            doubledRows.addAll(x2EqYRows);
            TestUtils.assertEquals(formatResult(abStarHeader, doubledRows), batchRows("copied"));
        });
    }

    @Test
    public void testCorrelatedSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] conditions1 = {
                    "b.y = a.x + 1",
                    "a.x + 1 = b.y",
                    "b.y * 2 = a.x + 1",
                    "b.y - 1 = a.x",
                    "b.y::LONG = a.x",
                    "b.y = a.x + 1 AND b.k = a.k",
                    "b.y = a.x + 1 AND b.k + 1 = a.k * 2",
                    "b.y = a.x + 1 AND b.id > a.id",
                    "b.y = a.x + 1 AND b.id + a.id < 150",
                    "b.y = a.x + 1 AND b.k > 3",
                    "concat('v', b.y) = concat('v', a.v)"
            };
            final List<BiPredicate<RowA, RowB>> predicates1 = List.of(
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)),
                    (a, b) -> eqInt(intAdd(a.x, 1), b.y),
                    (a, b) -> eqInt(intMul(b.y, 2), intAdd(a.x, 1)),
                    (a, b) -> eqInt(intSub(b.y, 1), a.x),
                    (a, b) -> eqLong(intToLong(b.y), intToLong(a.x)),
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)) && b.k == a.k,
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)) && b.k + 1 == a.k * 2,
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)) && b.id > a.id,
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)) && b.id + a.id < 150,
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)) && b.k > 3,
                    (a, b) -> concatStrInt("v", b.y).equals(concatStr("v", a.v))
            );
            for (int i = 0; i < conditions1.length; i++) {
                final String condition = conditions1[i];
                final BiPredicate<RowA, RowB> pred = predicates1.get(i);
                final List<String> existsRows = new ArrayList<>();
                final List<String> notExistsRows = new ArrayList<>();
                final List<String> innerRows = new ArrayList<>();
                final List<String> leftRows = new ArrayList<>();
                for (RowA a : TABLE_A) {
                    boolean found = false;
                    for (RowB b : TABLE_B) {
                        if (pred.test(a, b)) {
                            found = true;
                            innerRows.add(a.id + "\t" + b.id);
                            leftRows.add(a.id + "\t" + b.id);
                        }
                    }
                    if (found) {
                        existsRows.add(Integer.toString(a.id));
                    } else {
                        notExistsRows.add(Integer.toString(a.id));
                        leftRows.add(a.id + "\tnull");
                    }
                }
                assertKeyed("SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE " + condition + ")", "Hash Semi Join",
                        formatResult("id", existsRows));
                assertKeyed("SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE " + condition + ")", "Hash Anti Join",
                        formatResult("id", notExistsRows));
                assertKeyed("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM b WHERE " + condition + ") q", "Hash",
                        formatResult("id\tqid", innerRows));
                assertKeyed("SELECT a.id, q.id qid FROM a LEFT JOIN LATERAL (SELECT id FROM b WHERE " + condition + ") q", "Hash",
                        formatResult("id\tqid", leftRows));
            }

            final String[] conditions2 = {
                    "b.y = a.x + 1",
                    "b.y * 2 = a.x + 1",
                    "b.y - 1 = a.x",
                    "b.k + 1 = a.k * 2 AND b.y > 9"
            };
            final List<BiPredicate<RowA, RowB>> predicates2 = List.of(
                    (a, b) -> eqInt(b.y, intAdd(a.x, 1)),
                    (a, b) -> eqInt(intMul(b.y, 2), intAdd(a.x, 1)),
                    (a, b) -> eqInt(intSub(b.y, 1), a.x),
                    (a, b) -> b.k + 1 == a.k * 2 && b.y != Numbers.INT_NULL && b.y > 9
            );
            for (int i = 0; i < conditions2.length; i++) {
                final String condition = conditions2[i];
                final BiPredicate<RowA, RowB> pred = predicates2.get(i);
                final List<String> ltMaxK = new ArrayList<>();
                final List<String> gtCount = new ArrayList<>();
                final List<String> aggRows = new ArrayList<>();
                final List<String> groupKRows = new ArrayList<>();
                final List<String> distinctKRows = new ArrayList<>();
                final List<String> top2Rows = new ArrayList<>();
                final List<String> rowNumRows = new ArrayList<>();
                for (RowA a : TABLE_A) {
                    final List<RowB> matching = new ArrayList<>();
                    for (RowB b : TABLE_B) {
                        if (pred.test(a, b)) {
                            matching.add(b);
                        }
                    }
                    if (!matching.isEmpty()) {
                        int maxK = Integer.MIN_VALUE;
                        long sumId = 0;
                        final Map<Integer, Long> sumByK = new HashMap<>();
                        for (RowB b : matching) {
                            if (b.k > maxK) {
                                maxK = b.k;
                            }
                            sumId += b.id;
                            sumByK.merge(b.k, (long) b.id, Long::sum);
                        }
                        if (a.k < maxK) {
                            ltMaxK.add(Integer.toString(a.id));
                        }
                        aggRows.add(a.id + "\t" + matching.size() + "\t" + sumId);
                        for (Map.Entry<Integer, Long> e : sumByK.entrySet()) {
                            groupKRows.add(a.id + "\t" + e.getKey() + "\t" + e.getValue());
                            distinctKRows.add(a.id + "\t" + e.getKey());
                        }
                        // matching is already sorted by b.id ASC (TABLE_B is ordered by id 1..150)
                        for (int idx = matching.size() - 1, taken = 0; idx >= 0 && taken < 2; idx--, taken++) {
                            top2Rows.add(a.id + "\t" + matching.get(idx).id);
                        }
                        for (int r = 0, n = matching.size(); r < n; r++) {
                            rowNumRows.add(a.id + "\t" + matching.get(r).id + "\t" + (r + 1));
                        }
                    } else {
                        aggRows.add(a.id + "\t0\tnull");
                        groupKRows.add(a.id + "\tnull\tnull");
                    }
                    if (a.k > matching.size()) {
                        gtCount.add(Integer.toString(a.id));
                    }
                }
                assertKeyed("SELECT id FROM a WHERE k < (SELECT max(k) FROM b WHERE " + condition + ")", "Hash",
                        formatResult("id", ltMaxK));
                assertKeyed("SELECT id FROM a WHERE k > (SELECT count() FROM b WHERE " + condition + ")", "Hash",
                        formatResult("id", gtCount));
                assertKeyed("SELECT a.id, q.n, q.s FROM a JOIN LATERAL (SELECT count() n, sum(id) s FROM b WHERE " + condition + ") q", "Hash",
                        formatResult("id\tn\ts", aggRows));
                assertKeyed("SELECT a.id, q.k, q.s FROM a LEFT JOIN LATERAL (SELECT k, sum(id) s FROM b WHERE " + condition + " GROUP BY k) q", "Hash",
                        formatResult("id\tk\ts", groupKRows));
                assertKeyed("SELECT a.id, q.k FROM a JOIN LATERAL (SELECT DISTINCT k FROM b WHERE " + condition + ") q", "Hash",
                        formatResult("id\tk", distinctKRows));
                assertKeyed("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM b WHERE " + condition + " ORDER BY id DESC LIMIT 2) q", "Hash",
                        formatResult("id\tqid", top2Rows));
                assertKeyed("SELECT a.id, q.id qid, q.r FROM a JOIN LATERAL (SELECT id, row_number() OVER (ORDER BY id) r FROM b WHERE " + condition + ") q", "Hash",
                        formatResult("id\tqid\tr", rowNumRows));
            }
        });
    }

    @Test
    public void testCorrelatedSubqueryOfAJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String body = "SELECT b.id FROM b JOIN c ON b.k = c.id WHERE ";
            final List<Pair<RowB, RowC>> bcInner = join(TABLE_B, TABLE_C, "JOIN", (b, c) -> b.k == c.id);
            final String[] conds1 = {
                    "b.y = a.x + 1",
                    "b.y + c.z = a.x + 1",
                    "b.y + 1 = a.x AND c.z = a.k",
                    "c.z + 2 = a.k + 1 AND b.y > a.x"
            };
            final List<BiPredicate<RowA, Pair<RowB, RowC>>> preds1 = List.of(
                    (a, bc) -> eqInt(bc.left.y, intAdd(a.x, 1)),
                    (a, bc) -> eqInt(intAdd(bc.left.y, bc.right.z), intAdd(a.x, 1)),
                    (a, bc) -> eqInt(intAdd(bc.left.y, 1), a.x) && eqInt(bc.right.z, a.k),
                    (a, bc) -> eqInt(intAdd(bc.right.z, 2), a.k + 1) && bc.left.y != Numbers.INT_NULL && a.x != Numbers.INT_NULL && bc.left.y > a.x
            );
            for (int i = 0; i < conds1.length; i++) {
                final String condition = conds1[i];
                final BiPredicate<RowA, Pair<RowB, RowC>> pred = preds1.get(i);
                final List<String> existsRows = new ArrayList<>();
                final List<String> lateralRows = new ArrayList<>();
                for (RowA a : TABLE_A) {
                    boolean found = false;
                    for (Pair<RowB, RowC> bc : bcInner) {
                        if (pred.test(a, bc)) {
                            found = true;
                            lateralRows.add(a.id + "\t" + bc.left.id);
                        }
                    }
                    if (found) {
                        existsRows.add(Integer.toString(a.id));
                    }
                }
                assertRows("SELECT id FROM a WHERE EXISTS (" + body + condition + ")", formatResult("id", existsRows));
                assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (" + body + condition + ") q", formatResult("id\tqid", lateralRows));
            }

            final List<Pair<RowB, RowC>> bcLeft = join(TABLE_B, TABLE_C, "LEFT JOIN", (b, c) -> b.k == c.id);
            final List<String> coalesceRows = new ArrayList<>();
            for (RowA a : TABLE_A) {
                for (Pair<RowB, RowC> bc : bcLeft) {
                    final int cz = bc.right == null ? Numbers.INT_NULL : bc.right.z;
                    if (eqInt(coalesce(cz, 5), intAdd(a.x, 1))) {
                        coalesceRows.add(a.id + "\t" + bc.left.id);
                    }
                }
            }
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT b.id FROM b LEFT JOIN c ON b.k = c.id WHERE coalesce(c.z, 5) = a.x + 1) q",
                    formatResult("id\tqid", coalesceRows));

            // a value of several inputs of the sub-query, whose rows it does not first join with the distinct values of a
            final String[] conds2 = {
                    "b.y + c.z = a.x + 1",
                    "b.y + c.z = a.x",
                    "b.y + c.z = a.x + 1 AND c.z = a.k + 1",
                    "b.k + 1 = a.k AND b.y + c.z = a.x + 1"
            };
            final List<BiPredicate<RowA, Pair<RowB, RowC>>> preds2 = List.of(
                    (a, bc) -> eqInt(intAdd(bc.left == null ? Numbers.INT_NULL : bc.left.y, bc.right == null ? Numbers.INT_NULL : bc.right.z), intAdd(a.x, 1)),
                    (a, bc) -> eqInt(intAdd(bc.left == null ? Numbers.INT_NULL : bc.left.y, bc.right == null ? Numbers.INT_NULL : bc.right.z), a.x),
                    (a, bc) -> eqInt(intAdd(bc.left == null ? Numbers.INT_NULL : bc.left.y, bc.right == null ? Numbers.INT_NULL : bc.right.z), intAdd(a.x, 1))
                            && eqInt(bc.right == null ? Numbers.INT_NULL : bc.right.z, a.k + 1),
                    (a, bc) -> bc.left != null && bc.left.k + 1 == a.k
                            && eqInt(intAdd(bc.left.y, bc.right == null ? Numbers.INT_NULL : bc.right.z), intAdd(a.x, 1))
            );
            for (int i = 0; i < conds2.length; i++) {
                final String condition = conds2[i];
                final BiPredicate<RowA, Pair<RowB, RowC>> pred = preds2.get(i);
                for (String sql : new String[]{
                        "SELECT id FROM a WHERE EXISTS (" + body + condition + ")",
                        "SELECT id FROM a WHERE EXISTS (SELECT b.id FROM b JOIN c ON b.k = c.id AND " + condition + ")",
                        "SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT b.id FROM b LEFT JOIN c ON b.k = c.id WHERE " + condition + ") q",
                }) {
                    final String plan = plan(sql);
                    Assert.assertEquals(plan, 3, plan.split("Table Scan", -1).length - 1);
                }
                for (String joinKind : JOINS) {
                    final List<Pair<RowB, RowC>> bcJoined = join(TABLE_B, TABLE_C, joinKind, (b, c) -> b.k == c.id);
                    final List<String> rows = new ArrayList<>();
                    for (RowA a : TABLE_A) {
                        for (Pair<RowB, RowC> bc : bcJoined) {
                            if (pred.test(a, bc)) {
                                rows.add(a.id + "\t" + fmtInt(bc.left == null ? Numbers.INT_NULL : bc.left.id)
                                        + "\t" + fmtInt(bc.right == null ? Numbers.INT_NULL : bc.right.z));
                            }
                        }
                    }
                    assertRows("SELECT a.id, q.id qid, q.z FROM a JOIN LATERAL (SELECT b.id, c.z FROM b " + joinKind + " c ON b.k = c.id WHERE " + condition + ") q",
                            formatResult("id\tqid\tz", rows));
                }
            }

            // a later step NULL-extends the rows that the condition keeps
            for (String joinKind : new String[]{"RIGHT JOIN", "FULL JOIN"}) {
                final List<String> rows = new ArrayList<>();
                for (RowA a : TABLE_A) {
                    final List<Pair<RowB, RowC>> filtered = new ArrayList<>();
                    for (Pair<RowB, RowC> bc : bcInner) {
                        if (eqInt(intAdd(bc.left.y, bc.right.z), intAdd(a.x, 1))) {
                            filtered.add(bc);
                        }
                    }
                    final List<Pair<Pair<RowB, RowC>, RowC>> joined = join(filtered, TABLE_C, joinKind, (bc, d) -> d.id == bc.left.k);
                    long sumBId = 0;
                    boolean hasBId = false;
                    for (Pair<Pair<RowB, RowC>, RowC> p : joined) {
                        if (p.left != null) {
                            sumBId += p.left.left.id;
                            hasBId = true;
                        }
                    }
                    rows.add(a.id + "\t" + joined.size() + "\t" + (hasBId ? Long.toString(sumBId) : "null"));
                }
                assertRows("SELECT a.id, q.n, q.s FROM a JOIN LATERAL (SELECT count(*) n, sum(b.id) s FROM b JOIN c ON b.k = c.id AND b.y + c.z = a.x + 1 " + joinKind + " c d ON d.id = b.k) q",
                        formatResult("id\tn\ts", rows));
            }

            // a set operation, and a sub-query in the sub-query that reads the outermost row
            final List<String> unionLateral = new ArrayList<>();
            for (RowA a : TABLE_A) {
                for (RowB b : TABLE_B) {
                    if (eqInt(b.y, intAdd(a.x, 1))) {
                        unionLateral.add(a.id + "\t" + b.id);
                    }
                }
                for (RowC c : TABLE_C) {
                    if (eqInt(intMul(c.z, 2), a.x)) {
                        unionLateral.add(a.id + "\t" + c.id);
                    }
                }
            }
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM b WHERE y = a.x + 1 UNION ALL SELECT id FROM c WHERE z * 2 = a.x) q",
                    formatResult("id\tqid", unionLateral));

            final List<String> nestedLateral = new ArrayList<>();
            for (RowA a : TABLE_A) {
                for (RowB b : TABLE_B) {
                    if (eqInt(b.y, intAdd(a.x, 1))) {
                        for (RowC c : TABLE_C) {
                            if (eqInt(c.z, b.k + 1) && c.id == a.k + 2) {
                                nestedLateral.add(a.id + "\t" + b.id);
                            }
                        }
                    }
                }
            }
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT b.id FROM b JOIN LATERAL (SELECT id FROM c WHERE c.z = b.k + 1 AND c.id = a.k + 2) p WHERE b.y = a.x + 1) q",
                    formatResult("id\tqid", nestedLateral));

            // the latest row of each key among those that match
            final List<String> latestLateral = new ArrayList<>();
            for (RowA a : TABLE_A) {
                for (RowT t : TABLE_TB) {
                    if (t.id + 1 == a.k) {
                        latestLateral.add(a.id + "\t" + t.id);
                    }
                }
            }
            assertRows("SELECT a.id, q.id qid FROM a JOIN LATERAL (SELECT id FROM tb WHERE id + 1 = a.k LATEST ON ts PARTITION BY id) q",
                    formatResult("id\tqid", latestLateral));
        });
    }

    @Test
    public void testCorrelationWithSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] conditions = {
                    "c.z = a.x + b.k",
                    "c.z + 1 = a.k + b.k",
                    "c.z = coalesce(b.y, 7)",
                    "c.z = coalesce(a.x, b.y)",
                    "c.z = b.y * 3",
                    "c.z = a.x + b.k AND c.id > b.k",
                    "c.z = a.x + b.k AND c.id = a.k"
            };
            final List<BiPredicate<Pair<RowA, RowB>, RowC>> preds = List.of(
                    (ab, c) -> eqInt(c.z, intAdd(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.k)),
                    (ab, c) -> eqInt(intAdd(c.z, 1), intAdd(ab.left == null ? Numbers.INT_NULL : ab.left.k, ab.right == null ? Numbers.INT_NULL : ab.right.k)),
                    (ab, c) -> eqInt(c.z, coalesce(ab.right == null ? Numbers.INT_NULL : ab.right.y, 7)),
                    (ab, c) -> eqInt(c.z, coalesce(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.y)),
                    (ab, c) -> eqInt(c.z, intMul(ab.right == null ? Numbers.INT_NULL : ab.right.y, 3)),
                    (ab, c) -> ab.right != null && eqInt(c.z, intAdd(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right.k)) && c.id > ab.right.k,
                    (ab, c) -> ab.left != null && eqInt(c.z, intAdd(ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.k)) && c.id == ab.left.k
            );
            for (String joinKind : JOINS) {
                final String from = " FROM a " + joinKind + " b ON a.x = b.y ";
                final List<Pair<RowA, RowB>> abRows = join(TABLE_A, TABLE_B, joinKind, (a, b) -> eqInt(a.x, b.y));
                for (int i = 0; i < conditions.length; i++) {
                    final String condition = conditions[i];
                    final BiPredicate<Pair<RowA, RowB>, RowC> pred = preds.get(i);
                    final List<String> existsRows = new ArrayList<>();
                    final List<String> notExistsRows = new ArrayList<>();
                    final List<String> kGtCountRows = new ArrayList<>();
                    final List<String> lateralRows = new ArrayList<>();
                    for (Pair<RowA, RowB> ab : abRows) {
                        final String abPrefix = fmtInt(ab.left == null ? Numbers.INT_NULL : ab.left.id) + "\t"
                                + fmtInt(ab.right == null ? Numbers.INT_NULL : ab.right.id);
                        int matchCount = 0;
                        for (RowC c : TABLE_C) {
                            if (pred.test(ab, c)) {
                                matchCount++;
                                lateralRows.add(abPrefix + "\t" + c.id);
                            }
                        }
                        if (matchCount > 0) {
                            existsRows.add(abPrefix);
                        } else {
                            notExistsRows.add(abPrefix);
                        }
                        if (ab.left != null && ab.left.k > matchCount) {
                            kGtCountRows.add(abPrefix);
                        }
                    }
                    final String count = "(SELECT count() FROM c WHERE " + condition + ")";
                    assertKeyed("SELECT a.id, b.id bid" + from + "WHERE EXISTS (SELECT 1 FROM c WHERE " + condition + ")", "Hash Semi Join",
                            formatResult("id\tbid", existsRows));
                    assertKeyed("SELECT a.id, b.id bid" + from + "WHERE NOT EXISTS (SELECT 1 FROM c WHERE " + condition + ")", "Hash Anti Join",
                            formatResult("id\tbid", notExistsRows));
                    assertKeyed("SELECT a.id, b.id bid" + from + "WHERE a.k > " + count, "Hash",
                            formatResult("id\tbid", kGtCountRows));
                    assertKeyed("SELECT a.id, b.id bid, q.id qid" + from + "JOIN LATERAL (SELECT id FROM c WHERE " + condition + ") q", "Hash",
                            formatResult("id\tbid\tqid", lateralRows));
                }
            }
            // the rows of the join before the sub-query are read once
            final String plan = plan("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE a.x > (SELECT count() FROM c WHERE c.z = a.x + b.y)");
            Assert.assertEquals(plan, 3, plan.split("Table Scan", -1).length - 1);
            // the step reads the inputs that a hint groups
            final List<Pair<RowA, RowB>> abEqK = join(TABLE_A, TABLE_B, "JOIN", (a, b) -> a.k == b.k);
            final List<Pair<Pair<RowA, RowB>, RowC>> abdRows = join(abEqK, TABLE_C, "JOIN", (ab, d) -> d.id == ab.right.k);
            final List<String> hintedExpected = new ArrayList<>();
            for (Pair<Pair<RowA, RowB>, RowC> abd : abdRows) {
                final int sumXY = intAdd(abd.left.left.x, abd.left.right.y);
                for (RowC c : TABLE_C) {
                    if (eqInt(c.z, sumXY)) {
                        hintedExpected.add(abd.left.left.id + "\t" + abd.left.right.id + "\t" + abd.right.id);
                        break;
                    }
                }
            }
            final String expectedHintedStr = formatResult("id\tbid\tdid", hintedExpected);
            for (String hint : new String[]{"", "/*+ leading(a b d) */ ", "/*+ leading(a (b d)) */ ", "/*+ leading((a b) d) */ ", "/*+ leading(d b a) */ "}) {
                assertKeyed("SELECT " + hint + "a.id, b.id bid, d.id did FROM a JOIN b ON a.k = b.k JOIN c d ON d.id = b.k WHERE EXISTS (SELECT 1 FROM c WHERE c.z = a.x + b.y)",
                        "Hash Semi Join",
                        expectedHintedStr);
            }
            // the sub-query takes the whole group with the input that it reads
            final String grouped = plan("SELECT /*+ leading(a (b d)) */ a.id, b.id, d.id FROM a JOIN b ON a.k = b.k JOIN c d ON d.id = b.k WHERE EXISTS (SELECT 1 FROM c WHERE c.z = a.x + b.y)");
            Assert.assertTrue(grouped, scanDepth(grouped, "b") > scanDepth(grouped, "a") + 1);
        });
    }

    @Test
    public void testCorrelationsThatStay() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String condition : new String[]{
                    // = compares doubles within a tolerance
                    "b.e = a.d * 2",
                    // a value for each pair
                    "b.y = a.x + rnd_int(0, 0, 0)",
                    // it fails for the rows with a value of more digits, which no pair may need
                    "b.y = (a.x * 100)::DECIMAL(3, 0)",
                    // no equality, and a side of both
                    "b.y > a.x + 1", "b.y = a.x + b.k"
            }) {
                TestUtils.assertNotContains(plan("SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE " + condition.replace("0, 0, 0", "0, 1, 0") + ")"), " AS key");
            }
            final String[] conditions = {"b.e = a.d * 2", "b.y > a.x + 80", "b.y = a.x + b.k"};
            final List<BiPredicate<RowA, RowB>> preds = List.of(
                    (a, b) -> b.e == a.d * 2.0,
                    (a, b) -> b.y != Numbers.INT_NULL && a.x != Numbers.INT_NULL && b.y > a.x + 80,
                    (a, b) -> eqInt(b.y, intAdd(a.x, b.k))
            );
            for (int i = 0; i < conditions.length; i++) {
                final BiPredicate<RowA, RowB> pred = preds.get(i);
                final List<String> rows = new ArrayList<>();
                for (RowA a : TABLE_A) {
                    for (RowB b : TABLE_B) {
                        if (pred.test(a, b)) {
                            rows.add(Integer.toString(a.id));
                            break;
                        }
                    }
                }
                assertRows("SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE " + conditions[i] + ")", formatResult("id", rows));
            }
        });
    }

    @Test
    public void testEveryJoinKind() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String joinKind : JOINS) {
                final String from = "SELECT a.id, b.id FROM a " + joinKind + " b ON ";
                assertKeyed(from + "a.x * 2 = b.y", "a.x * 2 = b.y",
                        expectedABIds(joinKind, (a, b) -> eqInt(intMul(a.x, 2), b.y)));
                assertKeyed(from + "b.y = a.x * 2", "a.x * 2 = b.y",
                        expectedABIds(joinKind, (a, b) -> eqInt(b.y, intMul(a.x, 2))));
                assertKeyed(from + "a.x + 3 = b.y - 1", "a.x + 3 = b.y - 1",
                        expectedABIds(joinKind, (a, b) -> eqInt(intAdd(a.x, 3), intSub(b.y, 1))));
                assertKeyed(from + "a.k = b.k AND a.x + 1 = b.y", "a.x + 1 = b.y",
                        expectedABIds(joinKind, (a, b) -> a.k == b.k && eqInt(intAdd(a.x, 1), b.y)));
                assertKeyed(from + "a.x + 1 = b.y AND a.id > b.id", "a.x + 1 = b.y",
                        expectedABIds(joinKind, (a, b) -> eqInt(intAdd(a.x, 1), b.y) && a.id > b.id));
                assertKeyed(from + "a.x::LONG = b.y", "a.x::LONG = b.y::LONG",
                        expectedABIds(joinKind, (a, b) -> eqLong(intToLong(a.x), intToLong(b.y))));
                assertKeyed(from + "a.x::INT = b.y", "a.x = b.y",
                        expectedABIds(joinKind, (a, b) -> eqInt(a.x, b.y)));
                assertKeyed(from + "a.v::INT = b.y", "a.v::INT = b.y",
                        expectedABIds(joinKind, (a, b) -> eqInt(Numbers.parseIntQuiet(a.v), b.y)));
                assertKeyed(from + "a.x + 1 = b.y AND a.k * 2 = b.k + 4", "a.k * 2 = b.k + 4",
                        expectedABIds(joinKind, (a, b) -> eqInt(intAdd(a.x, 1), b.y) && a.k * 2 == b.k + 4));
                assertKeyed(from + "a.x + 1 = b.y AND a.k > 3 AND b.k < 8", "a.x + 1 = b.y",
                        expectedABIds(joinKind, (a, b) -> eqInt(intAdd(a.x, 1), b.y) && a.k > 3 && b.k < 8));
                // an input without rows
                final List<String> emptyBRows = new ArrayList<>();
                if ("LEFT JOIN".equals(joinKind) || "FULL JOIN".equals(joinKind)) {
                    for (RowA a : TABLE_A) {
                        emptyBRows.add(a.id + "\tnull");
                    }
                }
                assertKeyed("SELECT a.id, b.id FROM a " + joinKind + " (SELECT * FROM b WHERE id < 0) b ON a.x * 2 = b.y", "a.x * 2 = b.y",
                        formatResult("id\tid1", emptyBRows));
            }
            assertKeyed("SELECT a.id, b.id FROM a, b WHERE a.x * 2 = b.y AND a.k + 1 > b.k", "a.x * 2 = b.y",
                    expectedABIds("JOIN", (a, b) -> eqInt(intMul(a.x, 2), b.y) && a.k + 1 > b.k));
            assertKeyed("SELECT a.id, b.id FROM a CROSS JOIN b WHERE a.x % 7 = b.y % 7", "a.x % 7 = b.y % 7",
                    expectedABIds("JOIN", (a, b) -> eqInt(intMod(a.x, 7), intMod(b.y, 7))));
        });
    }

    @Test
    public void testExpressionsThatStayWithTheJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String condition : new String[]{
                    // = compares doubles within a tolerance
                    "a.d * 2 = b.e", "a.x::DOUBLE = b.y",
                    // a value for each pair
                    "a.x + rnd_int(0, 1, 0) = b.y",
                    // it fails for the rows with a value of more digits, which no pair may need
                    "(a.x * 100)::DECIMAL(3, 0) = b.y",
                    // no equality, one input, or no input
                    "a.x * 2 > b.y", "a.x * 2 = a.k", "a.x * 2 = 10",
                    // a side of both inputs
                    "a.x - b.y = 5"
            }) {
                TestUtils.assertNotContains(plan("SELECT a.id, b.id FROM a JOIN b ON " + condition), "Hash");
            }
            assertRows("SELECT a.id, b.id FROM a JOIN b ON a.d * 2 = b.e",
                    expectedABIds("JOIN", (a, b) -> a.d * 2.0 == b.e));
            assertRows("SELECT a.id, b.id FROM a LEFT JOIN b ON a.d * 2 = b.e",
                    expectedABIds("LEFT JOIN", (a, b) -> a.d * 2.0 == b.e));
            assertRows("SELECT a.id, b.id FROM a JOIN b ON a.x - b.y = 5",
                    expectedABIds("JOIN", (a, b) -> eqInt(intSub(a.x, b.y), 5)));
        });
    }

    @Test
    public void testFilterAfterOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final List<Pair<RowA, RowB>> abLeft = join(TABLE_A, TABLE_B, "LEFT JOIN", (a, b) -> eqInt(a.x, b.y));
            final List<Pair<RowB, RowA>> baRight = join(TABLE_B, TABLE_A, "RIGHT JOIN", (b, a) -> eqInt(a.x, b.y));
            final List<Pair<RowA, RowB>> abFull = join(TABLE_A, TABLE_B, "FULL JOIN", (a, b) -> eqInt(a.x, b.y));
            // the value of a NULL-extended row is not that of a column of it
            final String[] conditions = {
                    "coalesce(b.y, 0) = c.z",
                    "coalesce(b.y, 0) + 1 = c.z",
                    "CASE WHEN b.y IS NULL THEN 3 ELSE b.y END = c.z",
                    "(b.y IS NULL)::INT = c.z"
            };
            final List<BiPredicate<RowB, RowC>> preds = List.of(
                    (b, c) -> eqInt(coalesce(b == null ? Numbers.INT_NULL : b.y, 0), c.z),
                    (b, c) -> eqInt(coalesce(b == null ? Numbers.INT_NULL : b.y, 0) + 1, c.z),
                    (b, c) -> eqInt((b == null || b.y == Numbers.INT_NULL) ? 3 : b.y, c.z),
                    (b, c) -> eqInt((b == null || b.y == Numbers.INT_NULL) ? 1 : 0, c.z)
            );
            for (int i = 0; i < conditions.length; i++) {
                final String condition = conditions[i];
                final BiPredicate<RowB, RowC> pred = preds.get(i);
                for (String joinKind : JOINS) {
                    assertKeyed("SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.x = b.y " + joinKind + " c ON " + condition, "Hash",
                            formatABCIds(join(abLeft, TABLE_C, joinKind, (ab, c) -> pred.test(ab.right, c))));
                }
                final List<Pair<Pair<RowB, RowA>, RowC>> rightJoined = join(baRight, TABLE_C, "JOIN", (ba, c) -> pred.test(ba.left, c));
                final List<String> rightRows = new ArrayList<>(rightJoined.size());
                for (Pair<Pair<RowB, RowA>, RowC> p : rightJoined) {
                    rightRows.add(fmtInt(p.left.right.id) + "\t" + fmtInt(p.left.left == null ? Numbers.INT_NULL : p.left.left.id) + "\t" + p.right.id);
                }
                assertKeyed("SELECT a.id, b.id, c.id FROM b RIGHT JOIN a ON a.x = b.y JOIN c ON " + condition, "Hash",
                        formatResult("id\tid1\tid2", rightRows));
                assertKeyed("SELECT a.id, b.id, c.id FROM a FULL JOIN b ON a.x = b.y JOIN c ON " + condition, "Hash",
                        formatABCIds(join(abFull, TABLE_C, "JOIN", (ab, c) -> pred.test(ab.right, c))));
                assertKeyed("SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.x = b.y CROSS JOIN c WHERE " + condition, "Hash",
                        formatABCIds(join(abLeft, TABLE_C, "JOIN", (ab, c) -> pred.test(ab.right, c))));
            }
            for (String joinKind : JOINS) {
                final List<Pair<RowA, RowB>> abEq = join(TABLE_A, TABLE_B, joinKind, (a, b) -> eqInt(a.x, b.y));
                final BiPredicate<Pair<RowA, RowB>, RowC> by3EqZ = (ab, c) -> eqInt(intMul(ab.right == null ? Numbers.INT_NULL : ab.right.y, 3), c.z);
                assertKeyed("SELECT a.id, b.id, c.id FROM a " + joinKind + " b ON a.x = b.y JOIN c ON b.y * 3 = c.z", "b.y * 3 = c.z",
                        formatABCIds(join(abEq, TABLE_C, "JOIN", by3EqZ)));
                assertKeyed("SELECT a.id, b.id, c.id FROM a " + joinKind + " b ON a.x = b.y LEFT JOIN c ON b.y * 3 = c.z", "b.y * 3 = c.z",
                        formatABCIds(join(abEq, TABLE_C, "LEFT JOIN", by3EqZ)));
                assertRows("SELECT a.id, b.id, c.id FROM a " + joinKind + " b ON a.x = b.y CROSS JOIN c WHERE b.y * 3 = c.z OR b.y IS NULL",
                        formatABCIds(join(abEq, TABLE_C, "JOIN", (ab, c) -> by3EqZ.test(ab, c) || ab.right == null || ab.right.y == Numbers.INT_NULL)));
                assertRows("SELECT a.id, b.id, c.id FROM a " + joinKind + " b ON a.x = b.y CROSS JOIN c WHERE b.y * 3 = c.z",
                        formatABCIds(join(abEq, TABLE_C, "JOIN", by3EqZ)));

                final List<Pair<RowA, RowB>> abX2 = join(TABLE_A, TABLE_B, joinKind, (a, b) -> eqInt(intMul(a.x, 2), b.y));
                final List<String> kFilterRows = new ArrayList<>();
                final List<String> coalesceFilterRows = new ArrayList<>();
                for (Pair<RowA, RowB> ab : abX2) {
                    if (ab.left != null && ab.right != null && ab.left.k + 1 == ab.right.k) {
                        kFilterRows.add(ab.left.id + "\t" + ab.right.id);
                    }
                    final int byOr4 = coalesce(ab.right == null ? Numbers.INT_NULL : ab.right.y, 4);
                    final int axPlus3 = ab.left == null ? Numbers.INT_NULL : intAdd(ab.left.x, 3);
                    if (eqInt(byOr4, axPlus3)) {
                        coalesceFilterRows.add(fmtInt(ab.left == null ? Numbers.INT_NULL : ab.left.id) + "\t"
                                + fmtInt(ab.right == null ? Numbers.INT_NULL : ab.right.id));
                    }
                }
                assertRows("SELECT a.id, b.id FROM a " + joinKind + " b ON a.x * 2 = b.y WHERE a.k + 1 = b.k",
                        formatResult("id\tid1", kFilterRows));
                assertRows("SELECT a.id, b.id FROM a " + joinKind + " b ON a.x * 2 = b.y WHERE coalesce(b.y, 4) = a.x + 3",
                        formatResult("id\tid1", coalesceFilterRows));
            }
        });
    }

    @Test
    public void testInAndExists() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String rowsOfB = " IN (SELECT y FROM b)";
            final Set<Integer> bYs = new HashSet<>();
            final Set<Integer> bY2s = new HashSet<>();
            for (RowB b : TABLE_B) {
                bYs.add(b.y);
                bY2s.add(intMul(b.y, 2));
            }
            final List<String> x1InY = new ArrayList<>();
            final List<String> x1InY2 = new ArrayList<>();
            final List<String> x1NotInY = new ArrayList<>();
            final List<String> xLongInY = new ArrayList<>();
            final List<String> x1CorrInY = new ArrayList<>();
            final List<String> xLongCorrInY = new ArrayList<>();
            final List<String> modEqCount = new ArrayList<>();
            for (RowA a : TABLE_A) {
                final int x1 = intAdd(a.x, 1);
                if (bYs.contains(x1)) {
                    x1InY.add(Integer.toString(a.id));
                } else {
                    x1NotInY.add(Integer.toString(a.id));
                }
                if (bY2s.contains(x1)) {
                    x1InY2.add(Integer.toString(a.id));
                }
                if (bYs.contains(a.x)) {
                    xLongInY.add(Integer.toString(a.id));
                }
                boolean foundX1Corr = false;
                boolean foundXCorr = false;
                int yEqKCount = 0;
                for (RowB b : TABLE_B) {
                    if (b.k == a.k) {
                        if (eqInt(x1, b.y)) {
                            foundX1Corr = true;
                        }
                        if (eqInt(a.x, b.y)) {
                            foundXCorr = true;
                        }
                    }
                    if (eqInt(b.y, a.k)) {
                        yEqKCount++;
                    }
                }
                if (foundX1Corr) {
                    x1CorrInY.add(Integer.toString(a.id));
                }
                if (foundXCorr) {
                    xLongCorrInY.add(Integer.toString(a.id));
                }
                if (a.x != Numbers.INT_NULL && (a.x % 14) == yEqKCount + 1) {
                    modEqCount.add(Integer.toString(a.id));
                }
            }
            assertKeyed("SELECT id FROM a WHERE x + 1" + rowsOfB, "condition: a.x + 1 = ", formatResult("id", x1InY));
            assertKeyed("SELECT id FROM a WHERE x + 1 IN (SELECT y * 2 FROM b)", "condition: a.x + 1 = ", formatResult("id", x1InY2));
            assertKeyed("SELECT id FROM a WHERE x + 1 NOT" + rowsOfB, "condition: a.x + 1 = ", formatResult("id", x1NotInY));
            assertKeyed("SELECT id FROM a WHERE x::LONG" + rowsOfB, "condition: a.x::LONG = ", formatResult("id", xLongInY));
            // the sub-query reads the row outside
            assertKeyed("SELECT id FROM a WHERE x + 1 IN (SELECT y FROM b WHERE b.k = a.k)", "a.x + 1 = ", formatResult("id", x1CorrInY));
            assertKeyed("SELECT id FROM a WHERE x::LONG IN (SELECT y FROM b WHERE b.k = a.k)", "a.x::LONG = ", formatResult("id", xLongCorrInY));
            assertRows("SELECT id FROM a WHERE x % 14 = (SELECT count() + 1 FROM b WHERE b.y = a.k)", formatResult("id", modEqCount));
        });
    }

    @Test
    public void testPlansOverAKeyedJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String keyed = "a JOIN b ON a.x * 2 = b.y";
            // the inputs that a comma separates join on their own
            final List<Pair<RowB, RowC>> bRightC = join(TABLE_B, TABLE_C, "RIGHT JOIN", (b, c) -> eqInt(c.z, intMul(b.y, 2)));
            final List<String> comma1 = new ArrayList<>(TABLE_A.size() * bRightC.size());
            for (RowA a : TABLE_A) {
                for (Pair<RowB, RowC> bc : bRightC) {
                    comma1.add(fmtInt(a.x) + "\t" + fmtInt(bc.left == null ? Numbers.INT_NULL : bc.left.y) + "\t" + fmtInt(bc.right.z));
                }
            }
            assertRows("SELECT a.x, b.y, c.z FROM a, b RIGHT JOIN c ON c.z = b.y * 2", formatResult("x\ty\tz", comma1));

            final List<Pair<Pair<RowB, RowC>, RowC>> bRightCJoinD = join(bRightC, TABLE_C, "JOIN",
                    (bc, d) -> eqInt(d.z, bc.left == null ? Numbers.INT_NULL : bc.left.y));
            final List<String> comma2 = new ArrayList<>();
            for (RowA a : TABLE_A) {
                if (a.x != Numbers.INT_NULL && a.x < 9) {
                    for (Pair<Pair<RowB, RowC>, RowC> bcd : bRightCJoinD) {
                        comma2.add(fmtInt(a.x) + "\t" + fmtInt(bcd.left.left == null ? Numbers.INT_NULL : bcd.left.left.y)
                                + "\t" + fmtInt(bcd.left.right.z) + "\t" + fmtInt(bcd.right.z));
                    }
                }
            }
            assertRows("SELECT a.x, b.y, c.z, d.z dz FROM a, b RIGHT JOIN c ON c.z = b.y * 2 JOIN c d ON d.z = b.y WHERE a.x < 9",
                    formatResult("x\ty\tz\tdz", comma2));

            final List<Pair<RowA, RowB>> abKeyed = join(TABLE_A, TABLE_B, "JOIN", (a, b) -> eqInt(intMul(a.x, 2), b.y));
            final List<Pair<RowC, Pair<RowA, RowB>>> cLeftAb = join(TABLE_C, abKeyed, "LEFT JOIN", (c, ab) -> eqInt(c.z, ab.left.x));
            final List<String> cLeftAbRows = new ArrayList<>(cLeftAb.size());
            for (Pair<RowC, Pair<RowA, RowB>> p : cLeftAb) {
                cLeftAbRows.add(fmtInt(p.right == null ? Numbers.INT_NULL : p.right.left.x) + "\t"
                        + fmtInt(p.right == null ? Numbers.INT_NULL : p.right.right.y) + "\t" + fmtInt(p.left.z));
            }
            assertKeyed("SELECT a.x, a.y, c.z FROM c LEFT JOIN (SELECT a.x, b.y FROM " + keyed + ") a ON c.z = a.x", "a.x * 2 = b.y",
                    formatResult("x\ty\tz", cLeftAbRows));

            final Map<Integer, Long> countByX = new HashMap<>();
            for (Pair<RowA, RowB> ab : abKeyed) {
                countByX.merge(ab.left.x, 1L, Long::sum);
            }
            final List<String> winSubq = new ArrayList<>(abKeyed.size());
            final List<String> winDirect = new ArrayList<>(abKeyed.size());
            for (Pair<RowA, RowB> ab : abKeyed) {
                final long n = countByX.get(ab.left.x);
                winSubq.add(ab.left.id + "\t" + fmtInt(ab.left.x) + "\t" + fmtInt(ab.right.y) + "\t" + n);
                winDirect.add(ab.left.id + "\t" + fmtInt(ab.right.y) + "\t" + n);
            }
            assertKeyed("SELECT id, x, y, count(*) OVER (PARTITION BY x) n FROM (SELECT a.id, a.x, b.y FROM " + keyed + ")", "a.x * 2 = b.y",
                    formatResult("id\tx\ty\tn", winSubq));
            assertKeyed("SELECT a.id, b.y, count(*) OVER (PARTITION BY a.x) n FROM " + keyed, "a.x * 2 = b.y",
                    formatResult("id\ty\tn", winDirect));

            final List<Pair<RowA, RowB>> abSorted = new ArrayList<>(abKeyed);
            abSorted.sort(Comparator.comparingInt((Pair<RowA, RowB> p) -> p.left.id).thenComparingInt(p -> p.right.id));
            final List<String> top7 = new ArrayList<>(7);
            for (int i = 0, n = Math.min(7, abSorted.size()); i < n; i++) {
                top7.add(abSorted.get(i).left.id + "\t" + abSorted.get(i).right.id);
            }
            assertKeyed("SELECT a.id, b.id bid FROM " + keyed + " ORDER BY a.id, b.id LIMIT 7", "a.x * 2 = b.y",
                    formatResult("id\tbid", top7));

            final Set<String> distinctK = new HashSet<>();
            for (Pair<RowA, RowB> ab : abKeyed) {
                distinctK.add(ab.left.k + "\t" + ab.right.k);
            }
            assertKeyed("SELECT DISTINCT a.k, b.k bk FROM " + keyed, "a.x * 2 = b.y",
                    formatResult("k\tbk", new ArrayList<>(distinctK)));

            final Map<Integer, Integer> maxYByAK = new HashMap<>();
            for (Pair<RowA, RowB> ab : abKeyed) {
                if (ab.left.id + ab.right.id > 9) {
                    maxYByAK.merge(ab.left.k, ab.right.y,
                            (cur, val) -> cur == Numbers.INT_NULL ? val : (val == Numbers.INT_NULL ? cur : Math.max(cur, val)));
                }
            }
            final List<String> groupAK = new ArrayList<>(maxYByAK.size());
            for (Map.Entry<Integer, Integer> e : maxYByAK.entrySet()) {
                groupAK.add(e.getKey() + "\t" + fmtInt(e.getValue()));
            }
            assertKeyed("SELECT a.k, max(b.y) m FROM " + keyed + " WHERE a.id + b.id > 9 GROUP BY a.k", "a.x * 2 = b.y",
                    formatResult("k\tm", groupAK));

            final String window = " WINDOW JOIN tb u RANGE BETWEEN 5 SECONDS PRECEDING AND 5 SECONDS FOLLOWING EXCLUDE PREVAILING";
            // the row outside of a LATERAL sub-query
            for (String joinKind : new String[]{"JOIN", "LEFT JOIN"}) {
                final List<Pair<RowB, RowC>> bJoinC = join(TABLE_B, TABLE_C, joinKind, (b, c) -> eqInt(c.z, intMul(b.y, 2)));
                final List<Pair<Pair<RowB, RowC>, RowC>> bcRightD = join(bJoinC, TABLE_C, "RIGHT JOIN", (bc, d) -> d.id == bc.left.id);
                final List<String> latComma = new ArrayList<>();
                for (RowA a : TABLE_A) {
                    if (a.id < 9) {
                        for (Pair<Pair<RowB, RowC>, RowC> p : bcRightD) {
                            final int bid = p.left == null ? Numbers.INT_NULL : p.left.left.id;
                            final int qid = (p.left == null || p.left.right == null) ? Numbers.INT_NULL : p.left.right.id;
                            latComma.add(a.id + "\t" + fmtInt(bid) + "\t" + fmtInt(qid));
                        }
                    }
                }
                assertRows("SELECT a.id, b.id bid, q.id qid FROM a, b " + joinKind + " LATERAL (SELECT id FROM c WHERE z = b.y * 2) q RIGHT JOIN c d ON d.id = b.id WHERE a.id < 9",
                        formatResult("id\tbid\tqid", latComma));

                final List<Pair<RowT, RowC>> taJoinC = join(TABLE_TA, TABLE_C, joinKind, (t, c) -> eqInt(c.z, t.id * 2));
                final List<String> latWin = new ArrayList<>(taJoinC.size());
                for (Pair<RowT, RowC> tc : taJoinC) {
                    latWin.add(tc.left.id + "\t" + fmtInt(tc.right == null ? Numbers.INT_NULL : tc.right.id) + "\t"
                            + fmtLong(windowSumTbV(tc.left.ts, 5_000_000L)));
                }
                assertKeyed("SELECT t.id, q.id qid, sum(u.v) s FROM ta t " + joinKind + " LATERAL (SELECT id FROM c WHERE z = t.id * 2) q" + window,
                        "t.id * 2 = ", formatResult("id\tqid\ts", latWin));
            }

            final List<Pair<RowT, RowB>> taJoinB = join(TABLE_TA, TABLE_B, "JOIN", (t, b) -> eqInt(t.id * 2, b.y));
            final List<String> win1 = new ArrayList<>(taJoinB.size());
            for (Pair<RowT, RowB> tb : taJoinB) {
                win1.add(tb.left.id + "\t" + tb.right.id + "\t" + fmtLong(windowSumTbV(tb.left.ts, 5_000_000L)));
            }
            assertKeyed("SELECT t.id, b.id bid, sum(u.v) s FROM ta t JOIN b ON t.id * 2 = b.y" + window,
                    "t.id * 2 = b.y", formatResult("id\tbid\ts", win1));

            final List<Pair<RowT, RowB>> taLeftB = join(TABLE_TA, TABLE_B, "LEFT JOIN", (t, b) -> eqInt(t.id * 2, b.y));
            final List<String> win2 = new ArrayList<>(taLeftB.size());
            for (Pair<RowT, RowB> tb : taLeftB) {
                win2.add(tb.left.id + "\t" + fmtInt(tb.right == null ? Numbers.INT_NULL : tb.right.id) + "\t"
                        + fmtLong(windowSumTbV(tb.left.ts, 5_000_000L)) + "\t" + fmtInt(windowMaxTbId(tb.left.ts, 9_000_000L)));
            }
            assertKeyed("SELECT t.id, b.id bid, sum(u.v) s, max(w.id) m FROM ta t LEFT JOIN b ON t.id * 2 = b.y" + window
                            + window.replace("tb u", "tb w").replace("5 S", "9 S"),
                    "t.id * 2 = b.y", formatResult("id\tbid\ts\tm", win2));

            final List<Pair<RowT, RowB>> taBK = join(TABLE_TA, TABLE_B, "JOIN", (t, b) -> t.id == b.k);
            final List<Pair<Pair<RowT, RowB>, RowC>> taBKC = join(taBK, TABLE_C, "JOIN", (tb, c) -> eqInt(intAdd(tb.left.id, tb.right.y), c.z));
            final List<String> win3 = new ArrayList<>(taBKC.size());
            for (Pair<Pair<RowT, RowB>, RowC> tbc : taBKC) {
                win3.add(tbc.left.left.id + "\t" + tbc.left.right.id + "\t" + tbc.right.id + "\t"
                        + fmtLong(windowSumTbV(tbc.left.left.ts, 5_000_000L)));
            }
            assertKeyed("SELECT t.id, b.id bid, c.id cid, sum(u.v) s FROM ta t JOIN b ON t.id = b.k JOIN c ON t.id + b.y = c.z" + window,
                    "t.id + b.y = c.z", formatResult("id\tbid\tcid\ts", win3));

            // a nested join keeps the timestamp that the clause names
            final List<Pair<RowT, RowB>> taRightB = join(TABLE_TA, TABLE_B, "RIGHT JOIN", (t, b) -> eqInt(t.id, b.y));
            final List<Pair<Pair<RowT, RowB>, RowC>> taRightBC = join(taRightB, TABLE_C, "JOIN",
                    (tb, c) -> eqInt(tb.left == null ? 0 : tb.left.id, c.z));
            final List<String> nestedTsRows = new ArrayList<>(taRightBC.size());
            for (Pair<Pair<RowT, RowB>, RowC> p : taRightBC) {
                nestedTsRows.add(fmtInt(p.left.left == null ? Numbers.INT_NULL : p.left.left.id) + "\t" + p.right.id);
            }
            assertRows("SELECT t.id, c.id cid FROM ta t TIMESTAMP(ts) RIGHT JOIN b ON t.id = b.y JOIN c ON coalesce(t.id, 0) = c.z",
                    formatResult("id\tcid", nestedTsRows));
        });
    }

    @Test
    public void testRowsWithoutAValue() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, l LONG, s SYMBOL, v VARCHAR, t STRING, m DECIMAL(10, 2), ts TIMESTAMP)");
            execute("""
                    INSERT INTO a VALUES
                    (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (2, 2147483647, 9223372036854775807, '', '', '', 0.00m, 0),
                    (3, -2147483647, -9223372036854775807, 'Zażółć 😀', 'Zażółć 😀', 'Zażółć 😀', 99999999.99m, -1),
                    (4, 0, 0, 'a', 'a', 'a', -99999999.99m, '2024-02-29T23:59:59.999999Z'),
                    (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (6, 7, 7, 'a text of more than twelve bytes', 'a text of more than twelve bytes', 'a text of more than twelve bytes', 1.50m, '1969-12-31')
                    """);
            final List<NullRow> rows = List.of(
                    new NullRow(1, Numbers.INT_NULL, Numbers.LONG_NULL, null, null, null, null, Numbers.LONG_NULL),
                    new NullRow(2, 2147483647, 9223372036854775807L, "", "", "", new BigDecimal("0.00"), 0L),
                    new NullRow(3, -2147483647, -9223372036854775807L, "Zażółć 😀", "Zażółć 😀", "Zażółć 😀", new BigDecimal("99999999.99"), -1L),
                    new NullRow(4, 0, 0L, "a", "a", "a", new BigDecimal("-99999999.99"), MicrosFormatUtils.parseTimestamp("2024-02-29T23:59:59.999999Z")),
                    new NullRow(5, Numbers.INT_NULL, Numbers.LONG_NULL, null, null, null, null, Numbers.LONG_NULL),
                    new NullRow(6, 7, 7L, "a text of more than twelve bytes", "a text of more than twelve bytes", "a text of more than twelve bytes",
                            new BigDecimal("1.50"), MicrosFormatUtils.parseTimestamp("1969-12-31T00:00:00.000000Z"))
            );
            final BigDecimal decZero = new BigDecimal("0.00");
            final BigDecimal decHalf = new BigDecimal("0.5");
            final BigDecimal decTwo = new BigDecimal("2");
            final String[] conds2 = {
                    "a.x + 0 = b.x",
                    "a.x + 1 = b.x + 1",
                    "a.x * 2 = b.x * 2",
                    "a.l + 0 = b.l",
                    "a.l - 1 = b.l - 1",
                    "a.l + 0 = b.x",
                    "a.x + 0 = b.l",
                    "a.x + 1 = b.l + 1",
                    "upper(a.v) = upper(b.t)",
                    "lower(a.s) = b.s",
                    "concat(a.s, 'x') = concat(b.v, 'x')",
                    "a.v = lower(b.v)",
                    "a.s = lower(b.t)",
                    "a.m + 0.00m = b.m",
                    "a.m * 2 = b.m * 2",
                    "a.m + 0.5m = b.m + 0.50m",
                    "dateadd('d', 1, a.ts) = dateadd('h', 24, b.ts)",
                    "nullif(a.x, 7) = nullif(b.x, 0)",
                    "coalesce(a.x, 0) = b.x",
                    "coalesce(a.x, 0) = coalesce(b.x, 7)"
            };
            final List<BiPredicate<NullRow, NullRow>> preds2 = List.of(
                    (a, b) -> eqInt(intAdd(a.x, 0), b.x),
                    (a, b) -> eqInt(intAdd(a.x, 1), intAdd(b.x, 1)),
                    (a, b) -> eqInt(intMul(a.x, 2), intMul(b.x, 2)),
                    (a, b) -> eqLong(longAdd(a.l, 0L), b.l),
                    (a, b) -> eqLong(longSub(a.l, 1L), longSub(b.l, 1L)),
                    (a, b) -> eqLong(longAdd(a.l, 0L), intToLong(b.x)),
                    (a, b) -> eqLong(intToLong(intAdd(a.x, 0)), b.l),
                    (a, b) -> eqLong(intToLong(intAdd(a.x, 1)), longAdd(b.l, 1L)),
                    (a, b) -> eqStr(toUpper(a.v), toUpper(b.t)),
                    (a, b) -> eqStr(toLower(a.s), b.s),
                    (a, b) -> concatStr(a.s, "x").equals(concatStr(b.v, "x")),
                    (a, b) -> eqStr(a.v, toLower(b.v)),
                    (a, b) -> eqStr(a.s, toLower(b.t)),
                    (a, b) -> eqDec(a.m == null ? null : a.m.add(decZero), b.m),
                    (a, b) -> eqDec(a.m == null ? null : a.m.multiply(decTwo), b.m == null ? null : b.m.multiply(decTwo)),
                    (a, b) -> eqDec(a.m == null ? null : a.m.add(decHalf), b.m == null ? null : b.m.add(decHalf)),
                    (a, b) -> eqLong(dateAddDays(a.ts, 1), dateAddHours(b.ts, 24)),
                    (a, b) -> eqInt(nullIf(a.x, 7), nullIf(b.x, 0)),
                    (a, b) -> eqInt(coalesce(a.x, 0), b.x),
                    (a, b) -> eqInt(coalesce(a.x, 0), coalesce(b.x, 7))
            );
            final String[] conds3 = {
                    "a.x + b.x = c.x * 2",
                    "a.l + b.x = c.l * 2",
                    "coalesce(a.l, b.x) = c.l",
                    "coalesce(b.x, 0) = c.l",
                    "concat(a.v, b.s) = concat(c.v, c.t)",
                    "coalesce(b.v, a.t) = c.s",
                    "a.m + b.m = c.m * 2",
                    "dateadd('d', b.id - a.id, a.ts) = c.ts",
                    "nullif(a.x, b.id) = c.x"
            };
            final List<BiPredicate<Pair<NullRow, NullRow>, NullRow>> preds3 = List.of(
                    (ab, c) -> eqInt(intAdd(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.x), intMul(c.x, 2)),
                    (ab, c) -> eqLong(longAdd(ab.left == null ? Numbers.LONG_NULL : ab.left.l, ab.right == null ? Numbers.LONG_NULL : intToLong(ab.right.x)), longMul(c.l, 2L)),
                    (ab, c) -> eqLong(coalesceLong(ab.left == null ? Numbers.LONG_NULL : ab.left.l,
                            ab.right == null ? Numbers.LONG_NULL : intToLong(ab.right.x)), c.l),
                    (ab, c) -> eqLong(coalesce(ab.right == null ? Numbers.INT_NULL : ab.right.x, 0), c.l),
                    (ab, c) -> concatStr(ab.left == null ? null : ab.left.v, ab.right == null ? null : ab.right.s).equals(concatStr(c.v, c.t)),
                    (ab, c) -> eqStr(coalesceStr(ab.right == null ? null : ab.right.v, ab.left == null ? null : ab.left.t), c.s),
                    (ab, c) -> eqDec(
                            ab.left == null || ab.right == null || ab.left.m == null || ab.right.m == null ? null : ab.left.m.add(ab.right.m),
                            c.m == null ? null : c.m.multiply(decTwo)),
                    (ab, c) -> eqLong(dateAddDays(ab.left == null ? Numbers.LONG_NULL : ab.left.ts,
                            intSub(ab.right == null ? Numbers.INT_NULL : ab.right.id, ab.left == null ? Numbers.INT_NULL : ab.left.id)), c.ts),
                    (ab, c) -> eqInt(nullIf(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.id), c.x)
            );
            for (String joinKind : JOINS) {
                for (int i = 0; i < conds2.length; i++) {
                    final List<Pair<NullRow, NullRow>> joined = join(rows, rows, joinKind, preds2.get(i));
                    final List<String> expected = new ArrayList<>(joined.size());
                    for (Pair<NullRow, NullRow> p : joined) {
                        expected.add(fmtInt(p.left == null ? Numbers.INT_NULL : p.left.id) + "\t"
                                + fmtInt(p.right == null ? Numbers.INT_NULL : p.right.id));
                    }
                    assertRows("SELECT a.id, b.id bid FROM a " + joinKind + " a b ON " + conds2[i], formatResult("id\tbid", expected));
                }
                final List<Pair<NullRow, NullRow>> abSelf = join(rows, rows, joinKind, (a, b) -> a.id == b.id);
                for (int i = 0; i < conds3.length; i++) {
                    final BiPredicate<Pair<NullRow, NullRow>, NullRow> pred = preds3.get(i);
                    final List<Pair<Pair<NullRow, NullRow>, NullRow>> innerC = join(abSelf, rows, "JOIN", pred);
                    final List<Pair<Pair<NullRow, NullRow>, NullRow>> fullC = join(abSelf, rows, "FULL JOIN", pred);
                    final String expectedInner = formatNullRow3(innerC);
                    final String expectedFull = formatNullRow3(fullC);
                    assertRows("SELECT a.id, b.id bid, c.id cid FROM a " + joinKind + " a b ON a.id = b.id JOIN a c ON " + conds3[i], expectedInner);
                    assertRows("SELECT a.id, b.id bid, c.id cid FROM a " + joinKind + " a b ON a.id = b.id FULL JOIN a c ON " + conds3[i], expectedFull);
                    assertRows("SELECT a.id, b.id bid, q.id cid FROM a " + joinKind + " a b ON a.id = b.id JOIN LATERAL (SELECT id FROM a c WHERE " + conds3[i] + ") q",
                            expectedInner);
                }
            }
        });
    }

    @Test
    public void testSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final List<Pair<RowA, RowB>> abX2 = join(TABLE_A, TABLE_B, "JOIN", (a, b) -> eqInt(intMul(a.x, 2), b.y));
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.x * 2 = b.y JOIN c ON a.x + 1 = c.z", "a.x + 1 = c.z",
                    formatABCIds(join(abX2, TABLE_C, "JOIN", (ab, c) -> eqInt(intAdd(ab.left.x, 1), c.z))));
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.x * 2 = b.y JOIN c ON b.y + 1 = c.z", "b.y + 1 = c.z",
                    formatABCIds(join(abX2, TABLE_C, "JOIN", (ab, c) -> eqInt(intAdd(ab.right.y, 1), c.z))));
            assertKeyed("SELECT a.id, b.id, c.id FROM a CROSS JOIN b CROSS JOIN c WHERE a.x * 2 = b.y AND b.y + 1 = c.z", "a.x * 2 = b.y",
                    formatABCIds(join(abX2, TABLE_C, "JOIN", (ab, c) -> eqInt(intAdd(ab.right.y, 1), c.z))));
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.x * 2 = b.y JOIN c ON a.x * 2 = c.z", "a.x * 2 = c.z",
                    formatABCIds(join(abX2, TABLE_C, "JOIN", (ab, c) -> eqInt(intMul(ab.left.x, 2), c.z))));

            final List<Pair<RowA, RowB>> abEqK = join(TABLE_A, TABLE_B, "JOIN", (a, b) -> a.k == b.k);
            assertKeyed("SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON a.x + 1 = c.z AND b.y - 1 = c.z", "a.k = b.k AND a.x + 1 = b.y - 1",
                    formatABCIds(join(abEqK, TABLE_C, "JOIN", (ab, c) -> eqInt(intAdd(ab.left.x, 1), c.z) && eqInt(intSub(ab.right.y, 1), c.z))));

            final List<Pair<RowA, RowB>> abLeftX2 = join(TABLE_A, TABLE_B, "LEFT JOIN", (a, b) -> eqInt(intMul(a.x, 2), b.y));
            assertKeyed("SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.x * 2 = b.y LEFT JOIN c ON a.x + 1 = c.z", "a.x + 1 = c.z",
                    formatABCIds(join(abLeftX2, TABLE_C, "LEFT JOIN", (ab, c) -> eqInt(intAdd(ab.left.x, 1), c.z))));

            final List<Pair<RowA, RowB>> abRightX2 = join(TABLE_A, TABLE_B, "RIGHT JOIN", (a, b) -> eqInt(intMul(a.x, 2), b.y));
            assertKeyed("SELECT a.id, b.id, c.id FROM a RIGHT JOIN b ON a.x * 2 = b.y JOIN c ON b.y + 1 = c.z", "b.y + 1 = c.z",
                    formatABCIds(join(abRightX2, TABLE_C, "JOIN", (ab, c) -> eqInt(intAdd(ab.right.y, 1), c.z))));

            final Map<Integer, long[]> aggByK = new HashMap<>();
            for (Pair<RowA, RowB> ab : abX2) {
                final long[] acc = aggByK.computeIfAbsent(ab.left.k, k -> new long[3]);
                acc[0]++;
                if (ab.right.y != Numbers.INT_NULL) {
                    acc[1] += ab.right.y;
                    acc[2] = 1;
                }
            }
            final List<String> groupRows = new ArrayList<>(aggByK.size());
            for (Map.Entry<Integer, long[]> e : aggByK.entrySet()) {
                final long[] acc = e.getValue();
                groupRows.add(e.getKey() + "\t" + acc[0] + "\t" + (acc[2] != 0 ? Long.toString(acc[1]) : "null"));
            }
            assertKeyed("SELECT a.k, count() n, sum(b.y) s FROM a JOIN b ON a.x * 2 = b.y GROUP BY a.k", "a.x * 2 = b.y",
                    formatResult("k\tn\ts", groupRows));

            final long[] sumXByK = new long[10];
            for (RowA a : TABLE_A) {
                if (a.x != Numbers.INT_NULL) {
                    sumXByK[a.k] += a.x;
                }
            }
            final List<String> subqJoinRows = new ArrayList<>();
            for (int k = 0; k < 10; k++) {
                final long mod = sumXByK[k] % 50L;
                for (RowB b : TABLE_B) {
                    if (b.y != Numbers.INT_NULL && mod == b.y) {
                        subqJoinRows.add(k + "\t" + b.id);
                    }
                }
            }
            assertKeyed("SELECT q.k, b.id FROM (SELECT k, sum(x) s FROM a GROUP BY k) q JOIN b ON q.s % 50 = b.y", "q.s % 50 = b.y",
                    formatResult("k\tid", subqJoinRows));
        });
    }

    @Test
    public void testSideOfSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String first : JOINS) {
                final List<Pair<RowA, RowB>> abRows = join(TABLE_A, TABLE_B, first, (a, b) -> a.k == b.k && a.id > b.id + 40);
                for (String second : JOINS) {
                    final String from = "SELECT a.id, b.id, c.id FROM a " + first + " b ON a.k = b.k AND a.id > b.id + 40 " + second + " c ON ";
                    assertKeyed(from + "a.x + b.y = c.z", "a.x + b.y = c.z",
                            formatABCIds(join(abRows, TABLE_C, second,
                                    (ab, c) -> eqInt(intAdd(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.y), c.z))));
                    assertKeyed(from + "c.z * 2 = a.x - b.y", "a.x - b.y = c.z * 2",
                            formatABCIds(join(abRows, TABLE_C, second,
                                    (ab, c) -> eqInt(intMul(c.z, 2), intSub(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.y)))));
                    assertKeyed(from + "a.x + b.y = c.z AND a.k = c.id", "a.x + b.y = c.z",
                            formatABCIds(join(abRows, TABLE_C, second,
                                    (ab, c) -> ab.left != null && eqInt(intAdd(ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.y), c.z) && ab.left.k == c.id)));
                    assertKeyed(from + "a.x + b.y = c.z AND a.id > c.id", "a.x + b.y = c.z",
                            formatABCIds(join(abRows, TABLE_C, second,
                                    (ab, c) -> ab.left != null && eqInt(intAdd(ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.y), c.z) && ab.left.id > c.id)));
                    assertKeyed(from + "coalesce(a.x, b.y) = c.z", "coalesce(a.x, b.y) = c.z",
                            formatABCIds(join(abRows, TABLE_C, second,
                                    (ab, c) -> eqInt(coalesce(ab.left == null ? Numbers.INT_NULL : ab.left.x,
                                            ab.right == null ? Numbers.INT_NULL : ab.right.y), c.z))));
                }
                // the step after it reads columns of every input
                final List<Pair<Pair<RowA, RowB>, RowC>> abc = join(abRows, TABLE_C, "JOIN",
                        (ab, c) -> eqInt(intAdd(ab.left == null ? Numbers.INT_NULL : ab.left.x, ab.right == null ? Numbers.INT_NULL : ab.right.y), c.z));
                final List<Pair<Pair<Pair<RowA, RowB>, RowC>, RowC>> abcd = join(abc, TABLE_C, "LEFT JOIN",
                        (p, d) -> eqInt(intAdd(p.left.left == null ? Numbers.INT_NULL : p.left.left.k, p.right.z), d.id));
                final List<String> abcdRows = new ArrayList<>(abcd.size());
                for (Pair<Pair<Pair<RowA, RowB>, RowC>, RowC> p : abcd) {
                    abcdRows.add(fmtInt(p.left.left.left == null ? Numbers.INT_NULL : p.left.left.left.id) + "\t"
                            + fmtInt(p.left.left.right == null ? Numbers.INT_NULL : p.left.left.right.id) + "\t"
                            + p.left.right.id + "\t"
                            + fmtInt(p.right == null ? Numbers.INT_NULL : p.right.id));
                }
                assertKeyed("SELECT a.id, b.id, c.id, d.id did FROM a " + first + " b ON a.k = b.k AND a.id > b.id + 40 JOIN c ON a.x + b.y = c.z LEFT JOIN c d ON a.k + c.z = d.id",
                        "a.k + c.z = d.id", formatResult("id\tid1\tid2\tdid", abcdRows));
            }
            final List<Pair<RowA, RowB>> abEqK = join(TABLE_A, TABLE_B, "JOIN", (a, b) -> a.k == b.k);
            final List<Pair<Pair<RowA, RowB>, RowC>> abcAll = join(abEqK, TABLE_C, "JOIN", (ab, c) -> eqInt(intAdd(ab.left.x, ab.right.y), c.z));
            final List<String> abcLt60 = new ArrayList<>();
            final List<String> abcStar = new ArrayList<>(abcAll.size());
            for (Pair<Pair<RowA, RowB>, RowC> p : abcAll) {
                if (p.left.left.id < 60) {
                    abcLt60.add(p.left.left.id + "\t" + p.left.right.id + "\t" + p.right.id);
                }
                abcStar.add(formatRowA(p.left.left) + "\t" + formatRowB(p.left.right) + "\t" + formatRowC(p.right));
            }
            assertKeyed("SELECT a.id, b.id, c.id FROM a, b, c WHERE a.k = b.k AND a.x + b.y = c.z AND a.id < 60", "a.x + b.y = c.z",
                    formatResult("id\tid1\tid2", abcLt60));
            assertKeyed("SELECT count() FROM a JOIN b ON a.k = b.k JOIN c ON a.x + b.y = c.z", "Hash Join", "count\n" + abcAll.size());
            assertKeyed("SELECT * FROM a JOIN b ON a.k = b.k JOIN c ON a.x + b.y = c.z", "a.x + b.y = c.z",
                    formatResult("id\tx\tk\td\tv\tid1\ty\tk1\te\tid2\tz", abcStar));
            final String expectedAbcIds = formatABCIds(abcAll);
            for (String hint : new String[]{"leading(a b c)", "leading(b a c)", "leading(c (a b))", "leading((a b) c)", "leading(a c b)"}) {
                assertRows("SELECT /*+ " + hint + " */ a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON a.x + b.y = c.z", expectedAbcIds);
            }
            // no side that a step may compute before it pairs the rows
            for (String condition : new String[]{"a.d + b.e = c.z", "a.x + b.y + rnd_int(0, 1, 0) = c.z", "(a.x * b.y)::DECIMAL(3, 0) = c.z", "a.x + b.y > c.z"}) {
                TestUtils.assertNotContains(plan("SELECT a.id, b.id, c.id FROM a CROSS JOIN b JOIN c ON " + condition), "Hash");
            }
            assertRows("SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k JOIN c ON a.d + b.e = c.z",
                    formatABCIds(join(abEqK, TABLE_C, "JOIN", (ab, c) -> c.z != Numbers.INT_NULL && (ab.left.d + ab.right.e) == c.z)));
        });
    }

    @Test
    public void testTemporalSteps() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String joinKind : new String[]{"ASOF", "LT"}) {
                final boolean isLt = "LT".equals(joinKind);
                final List<Pair<RowT, RowT>> taTb = new ArrayList<>(TABLE_TA.size());
                for (RowT t : TABLE_TA) {
                    RowT match = null;
                    for (RowT u : TABLE_TB) {
                        if (isLt ? u.ts < t.ts : u.ts <= t.ts) {
                            match = u;
                        }
                    }
                    taTb.add(new Pair<>(t, match));
                }
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + joinKind + " JOIN tb u JOIN b ON t.id * 2 = b.y", "t.id * 2 = b.y",
                        formatTUBIds(join(taTb, TABLE_B, "JOIN", (tu, b) -> eqInt(tu.left.id * 2, b.y))));
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + joinKind + " JOIN tb u JOIN b ON u.id * 2 = b.y", "u.id * 2 = b.y",
                        formatTUBIds(join(taTb, TABLE_B, "JOIN", (tu, b) -> eqInt(intMul(tu.right == null ? Numbers.INT_NULL : tu.right.id, 2), b.y))));
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + joinKind + " JOIN tb u LEFT JOIN b ON u.id * 2 = b.y", "u.id * 2 = b.y",
                        formatTUBIds(join(taTb, TABLE_B, "LEFT JOIN", (tu, b) -> eqInt(intMul(tu.right == null ? Numbers.INT_NULL : tu.right.id, 2), b.y))));
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + joinKind + " JOIN tb u JOIN b ON t.id - u.id = b.y", "t.id - u.id = b.y",
                        formatTUBIds(join(taTb, TABLE_B, "JOIN", (tu, b) -> eqInt(intSub(tu.left.id, tu.right == null ? Numbers.INT_NULL : tu.right.id), b.y))));
                assertKeyed("SELECT t.id, u.id, b.id FROM ta t " + joinKind + " JOIN tb u JOIN b ON coalesce(u.id, 3) = b.y", "coalesce(u.id, 3) = b.y",
                        formatTUBIds(join(taTb, TABLE_B, "JOIN", (tu, b) -> eqInt(tu.right == null ? 3 : tu.right.id, b.y))));
            }
        });
    }

    @Test
    public void testUpdateFrom() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE ub AS (SELECT * FROM ta) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                update("UPDATE ub SET v = b.y FROM b WHERE ub.id * 2 = b.id");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final List<String> expectedRows = new ArrayList<>(TABLE_TA.size());
            final StringSink tsSink = new StringSink();
            for (RowT t : TABLE_TA) {
                final int bId = t.id * 2;
                final long newV;
                if (bId <= TABLE_B.size()) {
                    final int by = TABLE_B.get(bId - 1).y;
                    newV = intToLong(by);
                } else {
                    newV = t.v;
                }
                tsSink.clear();
                MicrosTimestampDriver.INSTANCE.append(tsSink, t.ts);
                expectedRows.add(t.id + "\t" + fmtLong(newV) + "\t" + tsSink);
            }
            TestUtils.assertEquals(formatResult("id\tv\tts", expectedRows), batchRows("ub"));
        });
    }

    private static List<RowA> buildTableA() {
        final List<RowA> rows = new ArrayList<>(200);
        for (int x = 1; x <= 200; x++) {
            final int colX = x % 11 == 0 ? Numbers.INT_NULL : x % 90;
            final String v = x % 20 == 5 ? "five" : Integer.toString(x);
            rows.add(new RowA(x, colX, x % 10, x % 90, v));
        }
        return rows;
    }

    private static List<RowB> buildTableB() {
        final List<RowB> rows = new ArrayList<>(150);
        for (int x = 1; x <= 150; x++) {
            final int colY = x % 13 == 0 ? Numbers.INT_NULL : x % 70;
            rows.add(new RowB(x, colY, x % 12, x % 70));
        }
        return rows;
    }

    private static List<RowC> buildTableC() {
        final List<RowC> rows = new ArrayList<>(40);
        for (int x = 1; x <= 40; x++) {
            final int colZ = x % 7 == 0 ? Numbers.INT_NULL : x - 1;
            rows.add(new RowC(x, colZ));
        }
        return rows;
    }

    private static List<RowT> buildTableTa() {
        final List<RowT> rows = new ArrayList<>(100);
        for (int x = 1; x <= 100; x++) {
            rows.add(new RowT(x, x, x * 1_000_000L));
        }
        return rows;
    }

    private static List<RowT> buildTableTb() {
        final List<RowT> rows = new ArrayList<>(20);
        for (int x = 1; x <= 20; x++) {
            rows.add(new RowT(x, x, x * 3_000_000L - 500_000L));
        }
        return rows;
    }

    private static int coalesce(int a, int b) {
        return a != Numbers.INT_NULL ? a : b;
    }

    private static long coalesceLong(long a, long b) {
        return a != Numbers.LONG_NULL ? a : b;
    }

    private static String coalesceStr(String a, String b) {
        return a != null ? a : b;
    }

    private static String concatStr(String a, String b) {
        return (a != null ? a : "") + (b != null ? b : "");
    }

    private static String concatStrInt(String prefix, int value) {
        return prefix + (value == Numbers.INT_NULL ? "null" : Integer.toString(value));
    }

    private static long dateAddDays(long ts, int days) {
        return ts == Numbers.LONG_NULL || days == Numbers.INT_NULL ? Numbers.LONG_NULL : Micros.addDays(ts, days);
    }

    private static long dateAddHours(long ts, int hours) {
        return ts == Numbers.LONG_NULL || hours == Numbers.INT_NULL ? Numbers.LONG_NULL : Micros.addHours(ts, hours);
    }

    // QuestDB equality and joins treat NULL = NULL as true.
    private static boolean eqDec(BigDecimal a, BigDecimal b) {
        return a == null ? b == null : (b != null && a.compareTo(b) == 0);
    }

    private static boolean eqInt(int a, int b) {
        return a == b;
    }

    private static boolean eqLong(long a, long b) {
        return a == b;
    }

    private static boolean eqStr(String a, String b) {
        return a == null ? b == null : a.equals(b);
    }

    private static String expectedABIds(String joinKind, BiPredicate<RowA, RowB> pred) {
        final List<Pair<RowA, RowB>> joined = join(TABLE_A, TABLE_B, joinKind, pred);
        final List<String> rows = new ArrayList<>(joined.size());
        for (Pair<RowA, RowB> p : joined) {
            rows.add(fmtInt(p.left == null ? Numbers.INT_NULL : p.left.id) + "\t"
                    + fmtInt(p.right == null ? Numbers.INT_NULL : p.right.id));
        }
        return formatResult("id\tid1", rows);
    }

    private static String fmtDouble(double value) {
        if (!Numbers.isFinite(value)) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(value);
        return sink.toString();
    }

    private static String fmtInt(int value) {
        return value == Numbers.INT_NULL ? "null" : Integer.toString(value);
    }

    private static String fmtLong(long value) {
        return value == Numbers.LONG_NULL ? "null" : Long.toString(value);
    }

    private static String fmtStr(String value) {
        return value == null ? "" : value;
    }

    private static String formatABCIds(List<Pair<Pair<RowA, RowB>, RowC>> joined) {
        final List<String> rows = new ArrayList<>(joined.size());
        for (Pair<Pair<RowA, RowB>, RowC> p : joined) {
            final int aid = (p.left == null || p.left.left == null) ? Numbers.INT_NULL : p.left.left.id;
            final int bid = (p.left == null || p.left.right == null) ? Numbers.INT_NULL : p.left.right.id;
            final int cid = p.right == null ? Numbers.INT_NULL : p.right.id;
            rows.add(fmtInt(aid) + "\t" + fmtInt(bid) + "\t" + fmtInt(cid));
        }
        return formatResult("id\tid1\tid2", rows);
    }

    private static String formatNullRow3(List<Pair<Pair<NullRow, NullRow>, NullRow>> joined) {
        final List<String> rows = new ArrayList<>(joined.size());
        for (Pair<Pair<NullRow, NullRow>, NullRow> p : joined) {
            final int aid = (p.left == null || p.left.left == null) ? Numbers.INT_NULL : p.left.left.id;
            final int bid = (p.left == null || p.left.right == null) ? Numbers.INT_NULL : p.left.right.id;
            final int cid = p.right == null ? Numbers.INT_NULL : p.right.id;
            rows.add(fmtInt(aid) + "\t" + fmtInt(bid) + "\t" + fmtInt(cid));
        }
        return formatResult("id\tbid\tcid", rows);
    }

    private static String formatResult(String header, List<String> dataRows) {
        if (dataRows.isEmpty()) {
            return header + "\n";
        }
        final List<String> sorted = new ArrayList<>(dataRows);
        Collections.sort(sorted);
        return header + "\n" + String.join("\n", sorted);
    }

    private static String formatRowA(RowA a) {
        return a == null
                ? "null\tnull\tnull\tnull\t"
                : fmtInt(a.id) + "\t" + fmtInt(a.x) + "\t" + fmtInt(a.k) + "\t" + fmtDouble(a.d) + "\t" + fmtStr(a.v);
    }

    private static String formatRowB(RowB b) {
        return b == null
                ? "null\tnull\tnull\tnull"
                : fmtInt(b.id) + "\t" + fmtInt(b.y) + "\t" + fmtInt(b.k) + "\t" + fmtDouble(b.e);
    }

    private static String formatRowC(RowC c) {
        return c == null
                ? "null\tnull"
                : fmtInt(c.id) + "\t" + fmtInt(c.z);
    }

    private static String formatTUBIds(List<Pair<Pair<RowT, RowT>, RowB>> joined) {
        final List<String> rows = new ArrayList<>(joined.size());
        for (Pair<Pair<RowT, RowT>, RowB> p : joined) {
            final int tid = (p.left == null || p.left.left == null) ? Numbers.INT_NULL : p.left.left.id;
            final int uid = (p.left == null || p.left.right == null) ? Numbers.INT_NULL : p.left.right.id;
            final int bid = p.right == null ? Numbers.INT_NULL : p.right.id;
            rows.add(fmtInt(tid) + "\t" + fmtInt(uid) + "\t" + fmtInt(bid));
        }
        return formatResult("id\tid1\tid2", rows);
    }

    private static int intAdd(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL ? Numbers.INT_NULL : a + b;
    }

    private static int intMod(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL || b == 0 ? Numbers.INT_NULL : a % b;
    }

    private static int intMul(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL ? Numbers.INT_NULL : a * b;
    }

    private static int intSub(int a, int b) {
        return a == Numbers.INT_NULL || b == Numbers.INT_NULL ? Numbers.INT_NULL : a - b;
    }

    private static long intToLong(int a) {
        return a == Numbers.INT_NULL ? Numbers.LONG_NULL : a;
    }

    private static <L, R> List<Pair<L, R>> join(List<L> left, List<R> right, String kind, BiPredicate<L, R> match) {
        final boolean isKeepLeft = "LEFT JOIN".equals(kind) || "FULL JOIN".equals(kind);
        final boolean isKeepRight = "RIGHT JOIN".equals(kind) || "FULL JOIN".equals(kind);
        final boolean[] rightMatched = isKeepRight ? new boolean[right.size()] : null;
        final List<Pair<L, R>> out = new ArrayList<>();
        for (int i = 0, ln = left.size(); i < ln; i++) {
            final L l = left.get(i);
            boolean matched = false;
            for (int j = 0, rn = right.size(); j < rn; j++) {
                final R r = right.get(j);
                if (match.test(l, r)) {
                    out.add(new Pair<>(l, r));
                    matched = true;
                    if (rightMatched != null) {
                        rightMatched[j] = true;
                    }
                }
            }
            if (!matched && isKeepLeft) {
                out.add(new Pair<>(l, null));
            }
        }
        if (rightMatched != null) {
            for (int j = 0, rn = right.size(); j < rn; j++) {
                if (!rightMatched[j]) {
                    out.add(new Pair<>(null, right.get(j)));
                }
            }
        }
        return out;
    }

    private static long longAdd(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL ? Numbers.LONG_NULL : a + b;
    }

    private static long longMul(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL ? Numbers.LONG_NULL : a * b;
    }

    private static long longSub(long a, long b) {
        return a == Numbers.LONG_NULL || b == Numbers.LONG_NULL ? Numbers.LONG_NULL : a - b;
    }

    private static int nullIf(int a, int b) {
        return a == b ? Numbers.INT_NULL : a;
    }

    /**
     * How deep the plan reads the table, in the levels that the operations of the plan are indented by.
     */
    private static int scanDepth(String plan, String table) {
        final Matcher scan = Pattern.compile("([^|]*)Table Scan +\\| " + table + " ").matcher(plan);
        Assert.assertTrue(plan, scan.find());
        return scan.group(1).length() / 2;
    }

    private static String toLower(String s) {
        if (s == null) {
            return null;
        }
        final StringSink sink = new StringSink();
        Chars.toLowerCase(s, sink);
        return sink.toString();
    }

    private static String toUpper(String s) {
        if (s == null) {
            return null;
        }
        final StringSink sink = new StringSink();
        Chars.toUpperCase(s, sink);
        return sink.toString();
    }

    private static int windowMaxTbId(long masterTs, long halfWindowMicros) {
        final long lo = masterTs - halfWindowMicros;
        final long hi = masterTs + halfWindowMicros;
        int max = Numbers.INT_NULL;
        for (RowT u : TABLE_TB) {
            if (u.ts >= lo && u.ts <= hi && (max == Numbers.INT_NULL || u.id > max)) {
                max = u.id;
            }
        }
        return max;
    }

    private static long windowSumTbV(long masterTs, long halfWindowMicros) {
        final long lo = masterTs - halfWindowMicros;
        final long hi = masterTs + halfWindowMicros;
        long sum = 0;
        boolean hasAny = false;
        for (RowT u : TABLE_TB) {
            if (u.ts >= lo && u.ts <= hi) {
                sum += u.v;
                hasAny = true;
            }
        }
        return hasAny ? sum : Numbers.LONG_NULL;
    }

    /**
     * Expects the join of the query to look its rows up by a key of the condition, and to return {@code expected}.
     */
    private void assertKeyed(String sql, String condition, String expected) throws Exception {
        final String plan = plan(sql);
        TestUtils.assertContains(plan, condition);
        TestUtils.assertNotContains(plan, "Nested Loop");
        TestUtils.assertNotContains(plan, "Cross Join");
        assertRows(sql, expected);
    }

    private void assertRows(String sql, String expected) throws Exception {
        TestUtils.assertEquals(sql, expected, batchRows(sql));
    }

    /**
     * The rows of the query under their header, sorted by their text.
     */
    private String batchRows(String sql) throws Exception {
        final StringSink sink = new StringSink();
        printBatch(sql, sink);
        final String[] lines = sink.toString().split("\n", 2);
        return lines[0] + "\n" + lines[1].lines().sorted().collect(Collectors.joining("\n"));
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE a AS (SELECT x::INT id, (CASE WHEN x % 11 = 0 THEN NULL ELSE x % 90 END)::INT x, (x % 10)::INT k, (x % 90)::DOUBLE d, "
                + "(CASE WHEN x % 20 = 5 THEN 'five' ELSE x::STRING END)::VARCHAR v FROM long_sequence(200))");
        execute("CREATE TABLE b AS (SELECT x::INT id, (CASE WHEN x % 13 = 0 THEN NULL ELSE x % 70 END)::INT y, (x % 12)::INT k, (x % 70)::DOUBLE e FROM long_sequence(150))");
        execute("CREATE TABLE c AS (SELECT x::INT id, (CASE WHEN x % 7 = 0 THEN NULL ELSE x - 1 END)::INT z FROM long_sequence(40))");
        execute("CREATE TABLE ta AS (SELECT x::INT id, x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE tb AS (SELECT x::INT id, x v, (x * 3_000_000 - 500_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    private String plan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        printBatch("EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private void printBatch(String sql, StringSink sink) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            printSql(sql, sink);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private record NullRow(int id, int x, long l, String s, String v, String t, BigDecimal m, long ts) {
    }

    private record Pair<L, R>(L left, R right) {
    }

    private record RowA(int id, int x, int k, double d, String v) {
    }

    private record RowB(int id, int y, int k, double e) {
    }

    private record RowC(int id, int z) {
    }

    private record RowT(int id, long v, long ts) {
    }
}
