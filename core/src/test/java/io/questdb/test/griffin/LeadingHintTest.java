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

package io.questdb.test.griffin;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The leading hint, {@code leading(a b c)} in the hint comment of a SELECT, leads the order of a join with the
 * inputs it names, in the order it names them, and the optimiser orders the other inputs after them as it does without
 * the hint. The hint applies to a join only when each name spells one of its inputs, and never where the join
 * semantics forbid the order.
 * <p>
 * The chain tables key ja.k = jb.k, jb.m = jc.m and jc.n = jd.n, and without a hint the optimiser keeps their FROM
 * order. The expected rows come from the data by hand; a NULL INT key matches a NULL key, as QuestDB compares the NULL
 * sentinel as a value:
 * <pre>
 * ja-jb on k: (1, 11), (2, 12), (2, 13), (4, 14)
 * jb-jc on m: (11, 21), (11, 24), (12, 22), (14, 21), (14, 24)
 * jc-jd on n: (21, 31), (21, 32), (24, 33)
 * </pre>
 * jd holds more rows than the other tables, which hold four each, so that operator planning, which may hash the
 * smaller input of a hash join, hashes the later input of each join in the plans below, and the plans show the order
 * as it is.
 */
public class LeadingHintTest extends AbstractBatchPlanTest {
    private static final String CHAIN3 = " a.id aid, b.id bid, c.id cid FROM ja a JOIN jb b ON a.k = b.k JOIN jc c ON b.m = c.m";
    private static final String CHAIN3_ROWS = """
            aid	bid	cid
            1	11	21
            1	11	24
            2	12	22
            4	14	21
            4	14	24
            """;
    private static final String CHAIN4 = " a.id aid, b.id bid, c.id cid, d.id did"
            + " FROM ja a JOIN jb b ON a.k = b.k JOIN jc c ON b.m = c.m JOIN jd d ON c.n = d.n";
    private static final String CHAIN4_ROWS = """
            aid	bid	cid	did
            1	11	21	31
            1	11	21	32
            1	11	24	33
            4	14	21	31
            4	14	21	32
            4	14	24	33
            """;
    private static final String FORBIDDEN = "the joins do not allow this order";
    private static final String NOT_MATCHED = "no join has a different input for each name";
    private static final String SCAN_JA = scan("ja");
    private static final String SCAN_JB = scan("jb");
    private static final String SCAN_JC = scan("jc");
    private static final String SCAN_JD = scan("jd");

    @Test
    public void testAsofStepFollowsHintedInnerInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            // the first input stays first, as the ASOF step reads its timestamp, and the ASOF step joins after the
            // inner inputs the hint names; the asof_linear hint still picks the ASOF algorithm
            final String select = " t.v, q.p, k1.x, k2.y FROM tt t ASOF JOIN tq q ON (k) JOIN tk1 k1 ON t.k = k1.k JOIN tk2 k2 ON t.k = k2.k";
            assertPlan("SELECT /*+ leading(t k2 k1) asof_linear(t q) */" + select, """
                    SelectedRecord
                        AsOf Join Light
                          condition: q.k=t.k
                            Hash Join Light
                              condition: k1.k=t.k
                                Hash Join Light
                                  condition: k2.k=t.k
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tt
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tk2
                                Hash
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tk1
                            PageFrame
                                Row forward scan
                                Frame forward scan on: tq
                    """, """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Projection               |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup |       |       1 |
                    |* 2 |   ├─Hash Join            |       |       1 |
                    |* 3 |   │ ├─Hash Join          |       |       1 |
                    |  4 |   │ │ ├─Table Scan       | tt    |       1 |
                    |  5 |   │ │ └─Hash Build       |       |       1 |
                    |  6 |   │ │   └─Table Scan     | tk2   |       1 |
                    |  7 |   │ └─Hash Build         |       |       1 |
                    |  8 |   │   └─Table Scan       | tk1   |       1 |
                    |  9 |   └─Table Scan           | tq    |       1 |
                    ---------------------------------------------------
                    
                      0 - columns: [t.v, q.p, k1.x, k2.y]
                      1 - condition: t.k = q.k
                      2 - condition: t.k = k1.k
                      3 - condition: t.k = k2.k
                    """);
            final String rows = """
                    v	p	x	y
                    1	100	1000	10000
                    2	200	2000	20000
                    3	101	1000	10000
                    """;
            assertRows("SELECT" + select + " ORDER BY v", rows);
            assertRows("SELECT /*+ leading(t k2 k1) asof_linear(t q) */" + select + " ORDER BY v", rows);
        });
    }

    @Test
    public void testExplainShowsIgnoredHints() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // a statement that ignores a hint runs, and the notes of the batch engine say why
            assertBatchPlan(hinted("x y") + " a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Join      |       |       1 |
                    |  2 |   ├─Table Scan   | ja    |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | jb    |       1 |
                    -------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid]
                      1 - condition: a.k = b.k
                    
                    Note
                      - leading(x y) ignored: no join has a different input for each name
                    """);
            // a SELECT that joins nothing has no order to lead
            assertNotes(hinted("a") + " id FROM ja a", ignoredNote("a", NOT_MATCHED));
            // the hint of the containing SELECT replaces that of the nested one, and orders the nested join
            assertNotes(
                    hinted("c b") + " * FROM (" + hinted("b c") + " b.id bid, c.id cid FROM jb b JOIN jc c ON b.m = c.m)",
                    ignoredNote("b c", "a SELECT around it has the same hint")
            );
            // each hint of the statement has its own line, once also where the statement reads its SELECT twice
            assertNotes(
                    "WITH s AS (" + hinted("x") + " a.id aid, b.id bid FROM ja a JOIN jb b ON a.k = b.k)"
                            + hinted("s2 y") + " s1.aid, s2.bid FROM s s1 JOIN s s2 ON s1.aid = s2.aid",
                    ignoredNote("s2 y", NOT_MATCHED) + ignoredNote("x", NOT_MATCHED)
            );
            // an UPDATE shows the hints of the SELECT it reads
            assertNotes(
                    "UPDATE ja SET m = s.m FROM (" + hinted("x") + " b.k, c.m FROM jb b JOIN jc c ON b.m = c.m) s WHERE ja.k = s.k",
                    ignoredNote("x", NOT_MATCHED)
            );
        });
    }

    @Test
    public void testHintAppliesInViewAndUnionBranch() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // a view keeps the hint of its SELECT
            execute("CREATE VIEW v AS (SELECT /*+ leading(c b a) */" + CHAIN3 + ")");
            drainWalAndViewQueues();
            assertPlan("SELECT * FROM v", reversedChain3Plan("a", "b", "c"), reversedChain3BatchPlan("a", "b", "c"));
            assertRows("SELECT * FROM v ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the hint of a later branch of a UNION orders the join of that branch alone
            final String union = "SELECT" + CHAIN3 + " UNION ALL SELECT /*+ leading(c b a) */" + CHAIN3;
            assertPlan(
                    union,
                    "Union All\n" + indent(chain3Plan(), 4) + indent(reversedChain3Plan("a", "b", "c"), 4),
                    """
                            ------------------------------------------------
                            |  Id | Operation            | Table | Workers |
                            ------------------------------------------------
                            |   0 | Union All            |       |       1 |
                            |   1 | ├─Projection         |       |       1 |
                            |*  2 | │ └─Hash Join        |       |       1 |
                            |*  3 | │   ├─Hash Join      |       |       1 |
                            |   4 | │   │ ├─Table Scan   | ja    |       1 |
                            |   5 | │   │ └─Hash Build   |       |       1 |
                            |   6 | │   │   └─Table Scan | jb    |       1 |
                            |   7 | │   └─Hash Build     |       |       1 |
                            |   8 | │     └─Table Scan   | jc    |       1 |
                            |   9 | └─Projection         |       |       1 |
                            |* 10 |   └─Hash Join        |       |       1 |
                            |* 11 |     ├─Hash Join      |       |       1 |
                            |  12 |     │ ├─Table Scan   | jc    |       1 |
                            |  13 |     │ └─Hash Build   |       |       1 |
                            |  14 |     │   └─Table Scan | jb    |       1 |
                            |  15 |     └─Hash Build     |       |       1 |
                            |  16 |       └─Table Scan   | ja    |       1 |
                            ------------------------------------------------
                            
                               1 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                               2 - condition: b.m = c.m
                               3 - condition: a.k = b.k
                               9 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                              10 - condition: b.k = a.k
                              11 - condition: c.m = b.m
                            """
            );
            assertRows("SELECT * FROM (" + union + ") ORDER BY aid, bid, cid", """
                    aid	bid	cid
                    1	11	21
                    1	11	21
                    1	11	24
                    1	11	24
                    2	12	22
                    2	12	22
                    4	14	21
                    4	14	21
                    4	14	24
                    4	14	24
                    """);
        });
    }

    @Test
    public void testHintCombinesWithWhereGroupByAndSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            assertRows("SELECT /*+ leading(d c b a) */" + CHAIN4 + " WHERE a.id < 4 AND d.id <> 32 ORDER BY aid, bid, cid, did", """
                    aid	bid	cid	did
                    1	11	21	31
                    1	11	24	33
                    """);
            assertQuery("SELECT /*+ leading(c b a) */ c.n, count(), sum(a.id) FROM ja a JOIN jb b ON a.k = b.k JOIN jc c ON b.m = c.m ORDER BY c.n")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            n	count	sum
                            1000	2	5
                            2000	1	2
                            3000	2	5
                            """);
            assertRows("SELECT aid, cid FROM (SELECT /*+ leading(c b a) */" + CHAIN3 + ") WHERE bid = 11 ORDER BY cid", """
                    aid	cid
                    1	21
                    1	24
                    """);
        });
    }

    @Test
    public void testLeadingHintPlacesSourceReadAheadOfTargetStep() throws Exception {
        assertMemoryLeak(() -> {
            // ColumnPruning must preserve columns targeted by a SourceReadPlan even when leading(...) places the
            // decorrelated EXISTS/LATERAL step ahead of its target table and the outer SELECT drops the target column.
            execute("CREATE TABLE sr_a (id INT, k INT, secret INT)");
            execute("CREATE TABLE sr_b (id INT, k INT, lim INT)");
            execute("INSERT INTO sr_a VALUES (1, 10, 100), (2, 20, 5), (3, 30, 50), (4, 10, 2)");
            execute("INSERT INTO sr_b VALUES (11, 10, 10), (12, 20, 10), (13, 30, 10)");

            // Correlated EXISTS with non-equality predicate on a grouped source so SourceReadInlining keeps a live
            // SourceReadPlan targeting a later join step during ColumnPruning, while the outer SELECT omits a.secret.
            final String existsSql = "SELECT /*+ leading(b@sub a) */ a.id FROM"
                    + " (SELECT id, k, max(secret) secret FROM sr_a GROUP BY id, k) a"
                    + " WHERE EXISTS (SELECT /*+ qb_name(sub) */ 1 FROM sr_b b WHERE b.k = a.k AND b.lim < a.secret)"
                    + " ORDER BY a.id";
            assertNotes(existsSql, "");
            final String expectedExists = "id\n1\n3\n";
            TestUtils.assertEquals(existsSql, expectedExists, batchRows(existsSql));
            TestUtils.assertEquals(existsSql, expectedExists, batchRows(withoutHints(existsSql)));

            // Semi-join reduction places a SourceReadPlan targeting the later filtered parquet step f inside the
            // earlier grouped step g (ordered [a, g, f]); SourceReadInlining keeps the SourceReadPlan because parquet
            // is an external source, so ColumnPruning must preserve target columns of f before pruning f.
            execute("CREATE TABLE sr_fact AS (SELECT (x % 4 * 10)::INT k, x::INT v FROM long_sequence(200))");
            execute("CREATE TABLE sr_dim (k INT, w INT, extra INT)");
            execute("INSERT INTO sr_dim VALUES (10, 5, 101), (20, -1, 102), (30, 8, 103)");
            encodeTable("sr_dim", "sr_dim.parquet");
            inputRoot = root;
            final String semiReduceSql = "SELECT /*+ leading(a g f) */ a.id, g.s FROM sr_a a"
                    + " JOIN (SELECT k, sum(v) s FROM sr_fact GROUP BY k) g ON a.k = g.k"
                    + " JOIN (SELECT k, w, extra FROM read_parquet('sr_dim.parquet') WHERE w > 0) f ON f.k = a.k"
                    + " ORDER BY a.id";
            assertNotes(semiReduceSql, "");
            final String expectedSemiReduce = """
                    id\ts
                    1\t4950
                    3\t5050
                    4\t4950
                    """;
            TestUtils.assertEquals(semiReduceSql, expectedSemiReduce, batchRows(semiReduceSql));
            TestUtils.assertEquals(semiReduceSql, expectedSemiReduce, batchRows(withoutHints(semiReduceSql)));
        });
    }

    @Test
    public void testHintIgnoredWhenAnyNameMissesTheJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String[][] hints = {
                    {"leading(c x a)", "c x a"}, // no input is x
                    {"leading(c b c)", "c b c"}, // c twice
                    {"leading(c jb a)", "c jb a"}, // jb is the table of b, not its alias
                    {"leading()", ""}, // no names
                    {"leading", ""}, // no parameter list
                    {"leading c b a", ""}, // four hints without parameters
            };
            for (String[] hint : hints) {
                assertHintIgnored("SELECT /*+ " + hint[0] + " */" + CHAIN3, "SELECT" + CHAIN3, hint[1], NOT_MATCHED);
                assertRows("SELECT /*+ " + hint[0] + " */" + CHAIN3 + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            }
            // an empty quoted name is rejected at hint-parse time
            final String emptyNameSql = "SELECT /*+ leading(\"\" c b a) */" + CHAIN3;
            assertPlanOf(emptyNameSql, "SELECT" + CHAIN3);
            assertNotes(emptyNameSql, "  - leading ignored: unexpected '\"\"' [position=27]\n");
            assertRows(emptyNameSql + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // parentheses around the whole order change nothing
            assertNoneIgnored(hinted("(c b a)") + CHAIN3);
            assertPlanOf(hinted("(c b a)") + CHAIN3, hinted("c b a") + CHAIN3);
        });
    }

    @Test
    public void testHintIgnoredWhenItNamesInputsOfDifferentJoins() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // c is an input of the nested join and s one of the outer join, so neither join takes the hint, though
            // the nested SELECT inherits it
            final String select = " a.id aid, s.bid, s.cid FROM ja a JOIN (SELECT b.id bid, b.k, c.id cid FROM jb b JOIN jc c ON b.m = c.m) s ON a.k = s.k";
            final String plan = """
                    SelectedRecord
                        Hash Join
                          condition: s.k=a.k
                    """ + indent(SCAN_JA, 8) + """
                            Hash
                                SelectedRecord
                                    Hash Join Light
                                      condition: c.m=b.m
                    """ + indent(SCAN_JB, 20) + """
                                        Hash
                    """ + indent(SCAN_JC, 24);
            final String batchPlan = """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |* 1 | └─Hash Join            |       |       1 |
                    |  2 |   ├─Table Scan         | ja    |       1 |
                    |  3 |   └─Hash Build         |       |       1 |
                    |  4 |     └─Projection       |       |       1 |
                    |* 5 |       └─Hash Join      |       |       1 |
                    |  6 |         ├─Table Scan   | jb    |       1 |
                    |  7 |         └─Hash Build   |       |       1 |
                    |  8 |           └─Table Scan | jc    |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [a.id AS aid, s.bid, s.cid]
                      1 - condition: a.k = s.k
                      4 - columns: [b.id AS bid, b.k, c.id AS cid]
                      5 - condition: b.m = c.m
                    """;
            assertPlan("SELECT" + select, plan, batchPlan);
            assertPlan("SELECT /*+ leading(c s) */" + select, plan, batchPlan + "\nNote\n" + ignoredNote("c s", NOT_MATCHED));
            assertNotes("SELECT /*+ leading(c s) */" + select, ignoredNote("c s", NOT_MATCHED));
            assertSizedRows("SELECT /*+ leading(c s) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the inputs of a later comma group with a RIGHT join join as one unnamed input of the outer join, so that
            // group takes a hint that names them, which here gives their written order, and no join takes one that
            // names an input of each
            final String group = " count(), sum(a.id), sum(c.id), sum(d.id) FROM ja a, jc c RIGHT JOIN jd d ON c.n = d.n";
            assertPlanOf(hinted("c d") + group, "SELECT" + group);
            assertPlanOf(hinted("d c") + group, "SELECT" + group);
            assertNoneIgnored(hinted("d c") + group);
            assertHintIgnored(hinted("a d") + group, "SELECT" + group, "a d", NOT_MATCHED);
            // c RIGHT JOIN d: (21, 31), (21, 32), (23, 31), (23, 32), (24, 33), (null, 34), (null, 35), each with the
            // four rows of a
            final String groupRows = """
                    count	sum	sum1	sum2
                    28	70	448	912
                    """;
            assertQuery("SELECT" + group).noLeakCheck().noRandomAccess().expectSize().returns(groupRows);
            assertQuery("SELECT /*+ leading(c d) */" + group).noLeakCheck().noRandomAccess().expectSize().returns(groupRows);
            assertQuery("SELECT /*+ leading(d c) */" + group).noLeakCheck().noRandomAccess().expectSize().returns(groupRows);
        });
    }

    @Test
    public void testHintIgnoredWhereFirstInputMustStayFirst() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            // an ASOF step reads the timestamp of the first input
            final String asof = " t.v, q.p, k1.x FROM tt t ASOF JOIN tq q ON (k) JOIN tk1 k1 ON t.k = k1.k";
            for (String names : new String[]{"k1 t q", "q t k1", "k1"}) {
                assertHintIgnored(hinted(names) + asof, "SELECT" + asof, names, "an ASOF, LT, SPLICE or UNNEST join keeps the first input first");
                assertRows(hinted(names) + asof + " ORDER BY v", """
                        v	p	x
                        1	100	1000
                        2	200	2000
                        3	101	1000
                        """);
            }
            // twap() reads the rows in the order of the designated timestamp, which the first input gives the join:
            // (1 * 1h + 2 * 1h) / 2h
            final String twap = " twap(t.v, t.ts), sum(k1.x) FROM tt t JOIN tk1 k1 ON t.k = k1.k";
            assertHintIgnored(hinted("k1 t") + twap, "SELECT" + twap, "k1 t", "the query needs the designated timestamp of the first input");
            assertQuery("SELECT /*+ leading(k1 t) */" + twap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            twap	sum
                            1.5	4000
                            """);
        });
    }

    @Test
    public void testHintIgnoredWhereInputIsVolatile() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String volatileReason = "an input or a condition may give other values when the join reads it again";
            // a nested loop reads its inner input once per outer row, so the order decides how often rnd_int() runs
            final String input = " a.id aid, b.id bid, c.id cid FROM ja a"
                    + " JOIN (SELECT id, k, m, rnd_int(0, 9, 0) r FROM jb) b ON a.k = b.k JOIN jc c ON b.m = c.m WHERE b.r >= 0";
            assertHintIgnored(hinted("c b a") + input, "SELECT" + input, "c b a", volatileReason);
            assertRows(hinted("c b a") + input + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            final String condition = CHAIN3 + " WHERE a.id + c.id > rnd_int(-9, 0, 0)";
            assertHintIgnored(hinted("c b a") + condition, "SELECT" + condition, "c b a", volatileReason);
            assertRows(hinted("c b a") + condition + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the hint may name the first input first
            assertNoneIgnored(hinted("a c b") + input);
            // no step runs rnd_int() for a column the query does not read
            assertNoneIgnored(hinted("c b a") + " a.id aid, b.id bid, c.id cid FROM ja a"
                    + " JOIN (SELECT id, k, m, rnd_int(0, 9, 0) r FROM jb) b ON a.k = b.k JOIN jc c ON b.m = c.m");
        });
    }

    @Test
    public void testHintIgnoredWhereJoinSemanticsForbidTheOrder() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // a LEFT step joins after the input its key reads, which it builds where the hint names that input right after
            // it, and the batch engine alone does so
            final String left = " a.id aid, b.id bid, c.id cid FROM ja a LEFT JOIN jb b ON a.k = b.k JOIN jc c ON a.m = c.m";
            assertPlanOf(hinted("b a c") + left, "SELECT" + left);
            assertNoneIgnored(hinted("b a c") + left);
            assertHintIgnored(hinted("c b") + left, "SELECT" + left, "c b", FORBIDDEN);
            for (String names : new String[]{"b a c", "c b"}) {
                assertRows(hinted(names) + left + " ORDER BY aid, bid, cid", """
                        aid	bid	cid
                        1	11	21
                        1	11	24
                        2	12	22
                        2	13	22
                        """);
            }
            // an INNER step keyed on a column of a LEFT input joins after that input
            final String leftKey = " a.id aid, b.id bid, c.id cid FROM ja a LEFT JOIN jb b ON a.k = b.k JOIN jc c ON b.m = c.m";
            assertHintIgnored(hinted("a c b") + leftKey, "SELECT" + leftKey, "a c b", FORBIDDEN);
            assertRows("SELECT /*+ leading(a c b) */" + leftKey + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // a RIGHT step joins after every input before it, the one its key reads or another
            final String right = " a.id aid, b.id bid, c.id cid FROM ja a JOIN jb b ON a.k = b.k RIGHT JOIN jc c ON c.m = b.m";
            for (String names : new String[]{"c a b", "b c a"}) {
                assertHintIgnored(hinted(names) + right, "SELECT" + right, names, FORBIDDEN);
                assertRows(hinted(names) + right + " ORDER BY cid, aid, bid", """
                        aid	bid	cid
                        1	11	21
                        4	14	21
                        2	12	22
                        null	null	23
                        1	11	24
                        4	14	24
                        """);
            }
            // an input after a RIGHT or FULL step joins after it, also one without a key that WHERE filters: the step returns
            // its rows without a match once per row of that input
            for (String step : new String[]{"RIGHT", "FULL"}) {
                for (String condition : new String[]{"b.k + 1 = a.k", "b.k > a.k + 100"}) {
                    final String cross = " count(), sum(b.id), sum(c.id) FROM ja a " + step + " JOIN jb b ON " + condition + " CROSS JOIN jc c WHERE c.m = b.m";
                    for (String names : new String[]{"c", "c a", "a c"}) {
                        assertHintIgnored(hinted(names) + cross, "SELECT" + cross, names, FORBIDDEN);
                    }
                }
            }
            // no row of a has a k that is 100 less than one of b: each row of b joins the rows of c with its m once
            assertRows(hinted("c") + " b.id bid, c.id cid FROM ja a RIGHT JOIN jb b ON b.k > a.k + 100 CROSS JOIN jc c WHERE c.m = b.m ORDER BY bid, cid", """
                    bid	cid
                    11	21
                    11	24
                    12	22
                    14	21
                    14	24
                    """);
            // a LATERAL input joins after the input it reads
            final String lateral = " a.id aid, b.id bid, l.id cid FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN LATERAL (SELECT id FROM jc WHERE jc.m = b.m) l";
            assertHintIgnored(hinted("a l b") + lateral, "SELECT" + lateral, "a l b", FORBIDDEN);
            assertRows(hinted("a l b") + lateral + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // UNNEST joins after the input whose array it reads
            execute("CREATE TABLE ua (id INT, k INT)");
            execute("INSERT INTO ua VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE ub (id INT, k INT, arr DOUBLE[])");
            execute("INSERT INTO ub VALUES (11, 10, ARRAY[1.0, 2.0]), (12, 30, ARRAY[3.0])");
            final String unnest = " a.id aid, b.id bid, u.value FROM ua a JOIN ub b ON a.k = b.k, UNNEST(b.arr) u";
            assertHintIgnored(hinted("a u b") + unnest, "SELECT" + unnest, "a u b", FORBIDDEN);
            assertRows("SELECT /*+ leading(a u b) */" + unnest + " ORDER BY aid, bid, value", """
                    aid	bid	value
                    1	11	1.0
                    1	11	2.0
                    """);
            // an INNER step keyed on a column of an ASOF input joins after that input
            createTemporalTables();
            final String asof = " t.v, q.p, k1.x FROM tt t ASOF JOIN tq q ON (k) JOIN tk1 k1 ON q.k = k1.k";
            assertHintIgnored(hinted("t k1 q") + asof, "SELECT" + asof, "t k1 q", FORBIDDEN);
            assertRows("SELECT /*+ leading(t k1 q) */" + asof + " ORDER BY v", """
                    v	p	x
                    1	100	1000
                    2	200	2000
                    3	101	1000
                    """);
        });
    }

    @Test
    public void testHintKeepsHintedCrossInputBeforeRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // without the hint, the optimiser moves the key-less CROSS input a past the RIGHT step, so that the RIGHT
            // step joins each row of b and c once; the hint keeps a where it names it
            final String select = " a.id aid, b.id bid, c.id cid, d.id did FROM jb b JOIN jc c ON b.m = c.m CROSS JOIN ja a RIGHT JOIN jd d ON d.n = c.n";
            assertPlanContaining("SELECT" + select, "Outer Cross Join");
            assertPlan("SELECT /*+ leading(b c a) */" + select, """
                    SelectedRecord
                        Hash Right Outer Join Light
                          condition: d.n=c.n
                            Cross Join
                                Hash Join Light
                                  condition: c.m=b.m
                    """ + indent(SCAN_JB, 16) + """
                                    Hash
                    """ + indent(SCAN_JC, 20) + indent(SCAN_JA, 12) + """
                            Hash
                    """ + indent(SCAN_JD, 12), """
                    ------------------------------------------------
                    |  Id | Operation            | Table | Workers |
                    ------------------------------------------------
                    |   0 | Projection           |       |       1 |
                    |*  1 | └─Hash Right Join    |       |       1 |
                    |   2 |   ├─Cross Join       |       |       1 |
                    |*  3 |   │ ├─Hash Join      |       |       1 |
                    |   4 |   │ │ ├─Table Scan   | jb    |       1 |
                    |   5 |   │ │ └─Hash Build   |       |       1 |
                    |   6 |   │ │   └─Table Scan | jc    |       1 |
                    |   7 |   │ └─Build          |       |       1 |
                    |   8 |   │   └─Table Scan   | ja    |       1 |
                    |   9 |   └─Hash Build       |       |       1 |
                    |  10 |     └─Table Scan     | jd    |       1 |
                    ------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did]
                       1 - condition: c.n = d.n
                       3 - condition: b.m = c.m
                    """);
            // b-c: (11, 21), (11, 24), (12, 22), (14, 21), (14, 24); each pair crosses the four rows of a, and d
            // keeps 34 and 35, which match no c
            final String count = " count(), sum(a.id), sum(d.id) FROM jb b JOIN jc c ON b.m = c.m CROSS JOIN ja a RIGHT JOIN jd d ON d.n = c.n";
            final String rows = """
                    count	sum	sum1
                    26	60	837
                    """;
            assertQuery("SELECT" + count).noLeakCheck().noRandomAccess().expectSize().returns(rows);
            assertQuery("SELECT /*+ leading(b c a) */" + count).noLeakCheck().noRandomAccess().expectSize().returns(rows);
        });
    }

    @Test
    public void testHintLeadsOrderAcrossLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // the INNER step does not read the LEFT input, so it may join before it
            final String left = " a.id aid, b.id bid, c.id cid FROM ja a LEFT JOIN jb b ON a.k = b.k JOIN jc c ON a.m = c.m";
            assertPlan("SELECT /*+ leading(a c b) */" + left, """
                    SelectedRecord
                        Hash Left Outer Join Light
                          condition: b.k=a.k
                            Hash Join Light
                              condition: c.m=a.m
                    """ + indent(SCAN_JA, 12) + """
                                Hash
                    """ + indent(SCAN_JC, 16) + """
                            Hash
                    """ + indent(SCAN_JB, 12), """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Left Join   |       |       1 |
                    |* 2 |   ├─Hash Join      |       |       1 |
                    |  3 |   │ ├─Table Scan   | ja    |       1 |
                    |  4 |   │ └─Hash Build   |       |       1 |
                    |  5 |   │   └─Table Scan | jc    |       1 |
                    |  6 |   └─Hash Build     |       |       1 |
                    |  7 |     └─Table Scan   | jb    |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                      1 - condition: a.k = b.k
                      2 - condition: a.m = c.m
                    """);
            final String rows = """
                    aid	bid	cid
                    1	11	21
                    1	11	24
                    2	12	22
                    2	13	22
                    """;
            // c leads, and a joins it before the LEFT step that reads a
            assertPlan("SELECT /*+ leading(c) */" + left, """
                    SelectedRecord
                        Hash Left Outer Join Light
                          condition: b.k=a.k
                            Hash Join Light
                              condition: a.m=c.m
                    """ + indent(SCAN_JC, 12) + """
                                Hash
                    """ + indent(SCAN_JA, 16) + """
                            Hash
                    """ + indent(SCAN_JB, 12), """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Left Join   |       |       1 |
                    |* 2 |   ├─Hash Join      |       |       1 |
                    |  3 |   │ ├─Table Scan   | jc    |       1 |
                    |  4 |   │ └─Hash Build   |       |       1 |
                    |  5 |   │   └─Table Scan | ja    |       1 |
                    |  6 |   └─Hash Build     |       |       1 |
                    |  7 |     └─Table Scan   | jb    |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                      1 - condition: a.k = b.k
                      2 - condition: c.m = a.m
                    """);
            assertRows("SELECT" + left + " ORDER BY aid, bid, cid", rows);
            assertRows("SELECT /*+ leading(a c b) */" + left + " ORDER BY aid, bid, cid", rows);
            assertRows("SELECT /*+ leading(c) */" + left + " ORDER BY aid, bid, cid", rows);
        });
    }

    @Test
    public void testHintLeadsWithKeylessInput() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // no key ties d to another input, so without the hint it joins last
            final String select = " a.id aid, b.id bid, d.id did FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN jd d";
            assertPlan("SELECT /*+ leading(d a b) */" + select, """
                    SelectedRecord
                        Hash Join Light
                          condition: b.k=a.k
                            Cross Join
                    """ + indent(SCAN_JD, 12) + indent(SCAN_JA, 12) + """
                            Hash
                    """ + indent(SCAN_JB, 12), """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Join        |       |       1 |
                    |  2 |   ├─Cross Join     |       |       1 |
                    |  3 |   │ ├─Table Scan   | jd    |       1 |
                    |  4 |   │ └─Build        |       |       1 |
                    |  5 |   │   └─Table Scan | ja    |       1 |
                    |  6 |   └─Hash Build     |       |       1 |
                    |  7 |     └─Table Scan   | jb    |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, d.id AS did]
                      1 - condition: a.k = b.k
                    """);
            // a-b: (1, 11), (2, 12), (2, 13), (4, 14), each with the five rows of d
            final String count = " count(), sum(a.id), sum(d.id) FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN jd d";
            final String rows = """
                    count	sum	sum1
                    20	45	660
                    """;
            assertQuery("SELECT" + count).noLeakCheck().noRandomAccess().expectSize().returns(rows);
            assertQuery("SELECT /*+ leading(d a b) */" + count).noLeakCheck().noRandomAccess().expectSize().returns(rows);
        });
    }

    @Test
    public void testHintMovesFirstInputOfParquetFiles() throws Exception {
        final AtomicInteger openCount = new AtomicInteger();
        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, ".parquet")) {
                    openCount.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (Utf8s.endsWithAscii(name, ".parquet")) {
                    openCount.incrementAndGet();
                }
                return super.openRONoCache(name);
            }
        };
        assertMemoryLeak(countingFf, () -> {
            createChainTables();
            for (String table : new String[]{"ja", "jb", "jc"}) {
                encodeTable(table, table + ".parquet");
            }
            inputRoot = root;
            final String select = """
                     a.id aid, b.id bid, c.id cid
                    FROM read_parquet('ja.parquet') a JOIN read_parquet('jb.parquet') b ON a.k = b.k JOIN read_parquet('jc.parquet') c ON b.m = c.m
                    """;
            assertPlan(hinted("c b a") + select, """
                    SelectedRecord
                        Hash Join Light
                          condition: a.k=b.k
                            Hash Join Light
                              condition: b.m=c.m
                                parquet page frame scan
                                  columns: id,m
                                Hash
                                    parquet page frame scan
                                      columns: id,k,m
                            Hash
                                parquet page frame scan
                                  columns: id,k
                    """, """
                    -------------------------------------------------------
                    | Id | Operation             | Table        | Workers |
                    -------------------------------------------------------
                    |  0 | Projection            |              |       1 |
                    |* 1 | └─Hash Join           |              |       1 |
                    |* 2 |   ├─Hash Join         |              |       1 |
                    |  3 |   │ ├─Function Scan   | read_parquet |       1 |
                    |  4 |   │ └─Hash Build      |              |       1 |
                    |  5 |   │   └─Function Scan | read_parquet |       1 |
                    |  6 |   └─Hash Build        |              |       1 |
                    |  7 |     └─Function Scan   | read_parquet |       1 |
                    -------------------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                      1 - condition: b.k = a.k
                      2 - condition: c.m = b.m
                      3 - path: 'jc.parquet'
                      5 - path: 'jb.parquet'
                      7 - path: 'ja.parquet'
                    """);
            for (String names : new String[]{"", "a b c", "a c b", "b a c", "b c a", "c a b", "c b a", "c"}) {
                final String sql = (names.isEmpty() ? "SELECT" : hinted(names)) + select;
                assertRows(sql + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                for (QueryEngine queryEngine : QueryEngine.values()) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try {
                        assertNoneIgnored(sql);
                        // a join opens one cursor over each input wherever the order places it, so that a file which
                        // changes between two opens gives the join the same rows
                        try (RecordCursorFactory factory = select(sql)) {
                            engine.getParquetFooterCache().clear();
                            openCount.set(0);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                int rowCount = 0;
                                while (cursor.hasNext()) {
                                    rowCount++;
                                }
                                Assert.assertEquals(5, rowCount);
                            }
                            Assert.assertEquals(sql, 3, openCount.get());
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previous);
                    }
                }
            }
        });
    }

    @Test
    public void testHintMovesFirstInputUnderSubqueryPredicates() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String[][] predicates = {
                    // jd holds the values 1000 and 3000 of c.n, not 2000
                    {"c.n IN (SELECT n FROM jd)", "1	11	21\n1	11	24\n4	14	21\n4	14	24\n"},
                    {"c.n NOT IN (SELECT n FROM jd)", "2	12	22\n"},
                    // each a counts the rows of jb it matches: 1 for id 1, 2 for id 2, 1 for id 4
                    {"a.id <= (SELECT count() FROM jb b2 WHERE b2.k = a.k)", "1	11	21\n1	11	24\n2	12	22\n"},
                    // the least id of jd is 31 for c 21 and 33 for c 24; c 22 matches none
                    {"c.id > (SELECT min(d.id) - 10 FROM jd d WHERE d.n = c.n)", "1	11	24\n4	14	24\n"},
                    // c 21 finds the ids 31 and 32 of jd, c 24 the id 33
                    {"EXISTS (SELECT 1 FROM jd d WHERE d.n = c.n AND d.id > a.id + 30)", "1	11	21\n1	11	24\n"},
                    {"NOT EXISTS (SELECT 1 FROM jd d WHERE d.n = c.n AND d.id > a.id + 30)", "2	12	22\n4	14	21\n4	14	24\n"},
            };
            for (String[] predicate : predicates) {
                // the page frame engine runs the scalar sub-queries alone
                final boolean isBatchOnly = predicate[0].contains("IN (") || predicate[0].contains("EXISTS (");
                final String rows = "aid	bid	cid\n" + predicate[1];
                for (String names : new String[]{"", "a b c", "a c b", "b a c", "b c a", "c a b", "c b a", "c", "b"}) {
                    final String sql = (names.isEmpty() ? "SELECT" : hinted(names)) + CHAIN3 + " WHERE " + predicate[0];
                    assertNoneIgnored(sql);
                    for (QueryEngine queryEngine : QueryEngine.values()) {
                        if (isBatchOnly && queryEngine != QueryEngine.BATCH) {
                            continue;
                        }
                        TestUtils.assertEquals(queryEngine + " " + sql, rows, rows(queryEngine, sql + " ORDER BY aid, bid, cid"));
                    }
                }
            }
        });
    }

    @Test
    public void testHintJoinsSubqueryStepsEarly() throws Exception {
        // The hint does not name the sub-queries of EXISTS and IN. A join that follows it filters the only input such a
        // sub-query reads, or joins the sub-query right after the last input it reads, but not ahead of an input that
        // the query filters: behind it the sub-query probes fewer rows. Without a hint it joins last.
        assertMemoryLeak(() -> {
            createChainTables();
            execute("CREATE TABLE f (m INT, x INT)");
            execute("INSERT INTO f VALUES (100, 1), (500, 2)");
            // b.m is 100 in the rows 11 and 14 of jb
            final String in = CHAIN3 + " WHERE b.m IN (SELECT m FROM f)";
            final String inRows = "1\t11\t21\n1\t11\t24\n4\t14\t21\n4\t14\t24\n";
            assertOperators("SELECT" + in, "Hash Semi Join, Hash Join, Hash Join, ja, jb, jc, f", inRows);
            assertOperators(hinted("x y") + in, "Hash Semi Join, Hash Join, Hash Join, ja, jb, jc, f", inRows);
            assertOperators(hinted("a b c") + in, "Hash Join, Hash Join, ja, Hash Semi Join, jb, f, jc", inRows);
            assertOperators(hinted("c b a") + in, "Hash Join, Hash Join, jc, Hash Semi Join, jb, f, ja", inRows);
            assertBatchPlan(hinted("a b c") + in, """
                    --------------------------------------------------
                    |  Id | Operation              | Table | Workers |
                    --------------------------------------------------
                    |   0 | Projection             |       |       1 |
                    |*  1 | └─Hash Join            |       |       1 |
                    |*  2 |   ├─Hash Join          |       |       1 |
                    |   3 |   │ ├─Table Scan       | ja    |       1 |
                    |   4 |   │ └─Hash Build       |       |       1 |
                    |*  5 |   │   └─Hash Semi Join |       |       1 |
                    |   6 |   │     ├─Table Scan   | jb    |       1 |
                    |   7 |   │     └─Hash Build   |       |       1 |
                    |   8 |   │       └─Table Scan | f     |       1 |
                    |   9 |   └─Hash Build         |       |       1 |
                    |  10 |     └─Table Scan       | jc    |       1 |
                    --------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                       1 - condition: b.m = c.m
                       2 - condition: a.k = b.k
                       5 - condition: b.m = _xQdbA0.m
                    
                    Note
                      - operation 7 keeps the keys of its rows
                    """);
            // the first input, whose rows the join streams
            assertOperators(hinted("b a c") + in, "Hash Join, Hash Join, Hash Semi Join, jb, f, ja, jc", inRows);
            assertOperators(
                    hinted("c b a") + CHAIN3 + " WHERE b.m NOT IN (SELECT m FROM f)",
                    "Hash Join, Hash Join, jc, Hash Anti Join, jb, f, ja",
                    "2\t12\t22\n"
            );
            // both predicates filter jb: the second drops its row 11
            assertOperators(
                    hinted("a b c") + in + " AND b.id NOT IN (SELECT id - 20 FROM jd WHERE id < 33)",
                    "Hash Join, Hash Join, ja, Hash Anti Join, Hash Semi Join, jb, f, jd, jc",
                    "4\t14\t21\n4\t14\t24\n"
            );
            // a condition over two inputs: after both, before the third
            assertOperators(
                    hinted("a b c") + CHAIN3 + " WHERE EXISTS (SELECT * FROM f WHERE f.m = b.m AND f.x <> a.id)",
                    "Hash Join, Hash Semi Join, Hash Join, ja, jb, f, jc",
                    "4\t14\t21\n4\t14\t24\n"
            );
            // substring() fails for a negative length, so the condition decides only the rows the joins find
            assertOperators(
                    hinted("a b c") + CHAIN3 + " WHERE EXISTS (SELECT * FROM f WHERE f.m = b.m AND f.x <> length(substring('abc', 1, b.id)))",
                    "Hash Semi Join, Hash Join, Hash Join, ja, jb, jc, f",
                    inRows
            );
            // the filter of jc keeps the sub-query behind it, before or after jb
            final String filtered = in + " AND c.id < 24";
            final String filteredRows = "1\t11\t21\n4\t14\t21\n";
            assertOperators(hinted("a b c") + filtered, "Hash Semi Join, Hash Join, Hash Join, ja, jb, jc, f", filteredRows);
            assertOperators(hinted("c b a") + filtered, "Hash Join, Hash Semi Join, Hash Join, jc, jb, f, ja", filteredRows);
            // a LEFT JOIN keeps the rows of a, so a predicate over a filters it before; one over b reads the rows the
            // join NULL-extends, as that of a 3, and stays after it
            final String left = " a.id aid, b.id bid, b.m cid FROM ja a LEFT JOIN jb b ON a.k = b.k WHERE ";
            assertOperators(
                    hinted("a b") + left + "a.m NOT IN (SELECT m FROM f)",
                    "Hash Left Join, Hash Anti Join, ja, f, jb",
                    "2\t12\t200\n2\t13\t300\n3\tnull\tnull\n4\t14\t100\n"
            );
            assertOperators(
                    hinted("a b") + left + "b.m NOT IN (SELECT m FROM f)",
                    "Hash Anti Join, Hash Left Join, ja, jb, f",
                    "2\t12\t200\n2\t13\t300\n3\tnull\tnull\n"
            );
            // a RIGHT JOIN NULL-extends b for the c rows it finds no b for: the predicate reads those rows too
            assertOperators(
                    hinted("a b c") + " a.id aid, b.id bid, c.id cid FROM ja a JOIN jb b ON a.k = b.k RIGHT JOIN jc c ON b.m = c.m"
                            + " WHERE b.m NOT IN (SELECT m FROM f)",
                    "Hash Anti Join, Hash Right Join, Hash Join, ja, jb, jc, f",
                    "null\tnull\t23\n2\t12\t22\n"
            );
        });
    }

    @Test
    public void testHintMovesFirstInputUnderLateral() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String joined = " a.id aid, b.id bid, l.x FROM ja a JOIN jb b ON a.k = b.k ";
            assertPlan(hinted("b a l") + " a.id aid, b.id bid, l.id cid FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN LATERAL (SELECT id FROM jc WHERE jc.m = b.m) l", """
                    SelectedRecord
                        Hash Join Light
                          condition: l.__qdb_outer_ref__0_m1=b.m
                            Hash Join Light
                              condition: a.k=b.k
                    """ + indent(SCAN_JB, 12) + """
                                Hash
                    """ + indent(SCAN_JA, 16) + """
                            Hash
                                SelectedRecord
                    """ + indent(SCAN_JC, 16), """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Join        |       |       1 |
                    |* 2 |   ├─Hash Join      |       |       1 |
                    |  3 |   │ ├─Table Scan   | jb    |       1 |
                    |  4 |   │ └─Hash Build   |       |       1 |
                    |  5 |   │   └─Table Scan | ja    |       1 |
                    |  6 |   └─Hash Build     |       |       1 |
                    |  7 |     └─Projection   |       |       1 |
                    |  8 |       └─Table Scan | jc    |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, l.id AS cid]
                      1 - condition: b.m = l.__qdb_outer_ref__0_m1
                      2 - condition: b.k = a.k
                      7 - columns: [id, m AS __qdb_outer_ref__0_m1]
                    """);
            // a-b: (1, 11), (2, 12), (2, 13), (4, 14); b.m holds 100, 200, 300, 100 and jc.m matches 21 and 24, 22,
            // none, 21 and 24
            final String[][] laterals = {
                    {"CROSS JOIN LATERAL (SELECT id x FROM jc WHERE jc.m = b.m) l",
                            "1	11	21\n1	11	24\n2	12	22\n4	14	21\n4	14	24\n"},
                    {"LEFT JOIN LATERAL (SELECT id x FROM jc WHERE jc.m = b.m) l ON true",
                            "1	11	21\n1	11	24\n2	12	22\n2	13	null\n4	14	21\n4	14	24\n"},
                    {"CROSS JOIN LATERAL (SELECT id x FROM jc WHERE jc.m = b.m ORDER BY id DESC LIMIT 1) l",
                            "1	11	24\n2	12	22\n4	14	24\n"},
                    {"LEFT JOIN LATERAL (SELECT sum(id) x FROM jc WHERE jc.m = b.m) l ON true",
                            "1	11	45\n2	12	22\n2	13	null\n4	14	45\n"},
                    {"CROSS JOIN LATERAL (SELECT count() x FROM jc WHERE jc.m = b.m) l",
                            "1	11	2\n2	12	1\n2	13	0\n4	14	2\n"},
                    // reads both inputs: the ids of jc above 20 + a.id
                    {"CROSS JOIN LATERAL (SELECT count() x FROM jc WHERE jc.m = b.m AND jc.id > 20 + a.id) l",
                            "1	11	1\n2	12	0\n2	13	0\n4	14	0\n"},
            };
            for (String[] lateral : laterals) {
                for (String names : new String[]{"", "a b l", "b a l", "b a", "b"}) {
                    final String sql = (names.isEmpty() ? "SELECT" : hinted(names)) + joined + lateral[0];
                    assertNoneIgnored(sql);
                    for (QueryEngine queryEngine : QueryEngine.values()) {
                        TestUtils.assertEquals(queryEngine + " " + sql, "aid	bid	x\n" + lateral[1], rows(queryEngine, sql + " ORDER BY aid, bid, x"));
                    }
                }
            }
        });
    }

    @Test
    public void testHintNamesAliasesIgnoringCase() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String select = """
                     A.id aid, bB.id bid, "Cc".id cid
                    FROM ja A JOIN jb bB ON A.k = bB.k JOIN jc "Cc" ON bB.m = "Cc".m
                    """;
            final String plan = reversedChain3Plan("A", "bB", "Cc");
            final String batchPlan = reversedChain3BatchPlan("A", "bB", "Cc");
            assertPlan("SELECT /*+ leading(cC \"BB\" a) */" + select, plan, batchPlan);
            assertPlan("SELECT /*+ LEADING(CC bb A) */" + select, plan, batchPlan);
            assertRows("SELECT /*+ LEADING(CC bb A) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintNamesCtes() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String select = """
                    WITH bb AS (SELECT id, k, m FROM jb), cc AS (SELECT id, m FROM jc)
                    SELECT /*+ leading(cc bb a) */ a.id aid, bb.id bid, cc.id cid
                    FROM ja a JOIN bb ON a.k = bb.k JOIN cc ON bb.m = cc.m
                    """;
            assertPlan(select, reversedChain3Plan("a", "bb", "cc"), reversedChain3BatchPlan("a", "bb", "cc"));
            assertRows(select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintNamesSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // a named sub-query goes by its alias, an unnamed one by the alias the join assigns it: the unnamed sources
            // of the statement take _xQdbA0, _xQdbA1 and so on, and the first input here goes by its alias a
            final String select = """
                     a.id aid, bid, s.id cid
                    FROM ja a JOIN (SELECT id bid, k bk, m bm FROM jb) ON a.k = bk JOIN (SELECT id, m FROM jc) s ON bm = s.m
                    """;
            assertPlan("SELECT /*+ leading(s _xQdbA0 a) */" + select, """
                    SelectedRecord
                        Hash Join Light
                          condition: a.k=bk
                            Hash Join Light
                              condition: bm=s.m
                    """ + indent(SCAN_JC, 12) + """
                                Hash
                                    SelectedRecord
                    """ + indent(SCAN_JB, 20) + """
                            Hash
                    """ + indent(SCAN_JA, 12), """
                    -----------------------------------------------
                    | Id | Operation            | Table | Workers |
                    -----------------------------------------------
                    |  0 | Projection           |       |       1 |
                    |* 1 | └─Hash Join          |       |       1 |
                    |* 2 |   ├─Hash Join        |       |       1 |
                    |  3 |   │ ├─Table Scan     | jc    |       1 |
                    |  4 |   │ └─Hash Build     |       |       1 |
                    |  5 |   │   └─Projection   |       |       1 |
                    |  6 |   │     └─Table Scan | jb    |       1 |
                    |  7 |   └─Hash Build       |       |       1 |
                    |  8 |     └─Table Scan     | ja    |       1 |
                    -----------------------------------------------
                    
                      0 - columns: [a.id AS aid, _xQdbA0.bid, s.id AS cid]
                      1 - condition: _xQdbA0.bk = a.k
                      2 - condition: s.m = _xQdbA0.bm
                      5 - columns: [id AS bid, k AS bk, m AS bm]
                    """);
            assertRows("SELECT /*+ leading(s _xQdbA0 a) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintNamesTables() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String select = " ja.id aid, jb.id bid, jc.id cid FROM ja JOIN jb ON ja.k = jb.k JOIN jc ON jb.m = jc.m";
            assertPlan("SELECT /*+ leading(jc jb ja) */" + select, reversedChain3Plan("ja", "jb", "jc"), reversedChain3BatchPlan("ja", "jb", "jc"));
            assertRows("SELECT /*+ leading(jc jb ja) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintOrdersTheJoinWhoseInputsItNames() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String outer = " a.id aid, s.bid, s.cid FROM ja a JOIN (SELECT ";
            final String inner = "b.id bid, b.k, c.id cid FROM jb b JOIN jc c ON b.m = c.m) s ON a.k = s.k";
            final String nestedHinted = """
                    SelectedRecord
                        Hash Join
                          condition: s.k=a.k
                    """ + indent(SCAN_JA, 8) + """
                            Hash
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.m=c.m
                    """ + indent(SCAN_JC, 20) + """
                                        Hash
                    """ + indent(SCAN_JB, 24);
            final String nestedHintedBatch = """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |* 1 | └─Hash Join            |       |       1 |
                    |  2 |   ├─Table Scan         | ja    |       1 |
                    |  3 |   └─Hash Build         |       |       1 |
                    |  4 |     └─Projection       |       |       1 |
                    |* 5 |       └─Hash Join      |       |       1 |
                    |  6 |         ├─Table Scan   | jc    |       1 |
                    |  7 |         └─Hash Build   |       |       1 |
                    |  8 |           └─Table Scan | jb    |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [a.id AS aid, s.bid, s.cid]
                      1 - condition: a.k = s.k
                      4 - columns: [b.id AS bid, b.k, c.id AS cid]
                      5 - condition: c.m = b.m
                    """;
            // the hint of the nested SELECT orders the nested join
            assertPlan("SELECT" + outer + "/*+ leading(c b) */ " + inner, nestedHinted, nestedHintedBatch);
            // a nested SELECT inherits the hints of the SELECT around it, as it does every hint, and the hint orders
            // the join whose inputs it names
            assertPlan("SELECT /*+ leading(c b) */" + outer + inner, nestedHinted, nestedHintedBatch);
            assertPlan("SELECT /*+ leading(s a) */" + outer + inner, """
                    SelectedRecord
                        Hash Join Light
                          condition: a.k=s.k
                            SelectedRecord
                                Hash Join Light
                                  condition: c.m=b.m
                    """ + indent(SCAN_JB, 16) + """
                                    Hash
                    """ + indent(SCAN_JC, 20) + """
                            Hash
                    """ + indent(SCAN_JA, 12), """
                    -----------------------------------------------
                    | Id | Operation            | Table | Workers |
                    -----------------------------------------------
                    |  0 | Projection           |       |       1 |
                    |* 1 | └─Hash Join          |       |       1 |
                    |  2 |   ├─Projection       |       |       1 |
                    |* 3 |   │ └─Hash Join      |       |       1 |
                    |  4 |   │   ├─Table Scan   | jb    |       1 |
                    |  5 |   │   └─Hash Build   |       |       1 |
                    |  6 |   │     └─Table Scan | jc    |       1 |
                    |  7 |   └─Hash Build       |       |       1 |
                    |  8 |     └─Table Scan     | ja    |       1 |
                    -----------------------------------------------
                    
                      0 - columns: [a.id AS aid, s.bid, s.cid]
                      1 - condition: s.k = a.k
                      2 - columns: [b.id AS bid, b.k, c.id AS cid]
                      3 - condition: b.m = c.m
                    """);
            assertSizedRows("SELECT" + outer + "/*+ leading(c b) */ " + inner + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            assertRows("SELECT /*+ leading(s a) */" + outer + inner + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintReordersFourInputInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            assertPlan("SELECT" + CHAIN4, """
                    SelectedRecord
                        Hash Join Light
                          condition: d.n=c.n
                            Hash Join Light
                              condition: c.m=b.m
                                Hash Join Light
                                  condition: b.k=a.k
                    """ + indent(SCAN_JA, 16) + """
                                    Hash
                    """ + indent(SCAN_JB, 20) + """
                                Hash
                    """ + indent(SCAN_JC, 16) + """
                            Hash
                    """ + indent(SCAN_JD, 12), """
                    ------------------------------------------------
                    |  Id | Operation            | Table | Workers |
                    ------------------------------------------------
                    |   0 | Projection           |       |       1 |
                    |*  1 | └─Hash Join          |       |       1 |
                    |*  2 |   ├─Hash Join        |       |       1 |
                    |*  3 |   │ ├─Hash Join      |       |       1 |
                    |   4 |   │ │ ├─Table Scan   | ja    |       1 |
                    |   5 |   │ │ └─Hash Build   |       |       1 |
                    |   6 |   │ │   └─Table Scan | jb    |       1 |
                    |   7 |   │ └─Hash Build     |       |       1 |
                    |   8 |   │   └─Table Scan   | jc    |       1 |
                    |   9 |   └─Hash Build       |       |       1 |
                    |  10 |     └─Table Scan     | jd    |       1 |
                    ------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did]
                       1 - condition: c.n = d.n
                       2 - condition: b.m = c.m
                       3 - condition: a.k = b.k
                    """);
            assertPlan("SELECT /*+ leading(d c b a) */" + CHAIN4, """
                    SelectedRecord
                        Hash Join Light
                          condition: a.k=b.k
                            Hash Join Light
                              condition: b.m=c.m
                                Hash Join Light
                                  condition: c.n=d.n
                    """ + indent(SCAN_JD, 16) + """
                                    Hash
                    """ + indent(SCAN_JC, 20) + """
                                Hash
                    """ + indent(SCAN_JB, 16) + """
                            Hash
                    """ + indent(SCAN_JA, 12), """
                    ------------------------------------------------
                    |  Id | Operation            | Table | Workers |
                    ------------------------------------------------
                    |   0 | Projection           |       |       1 |
                    |*  1 | └─Hash Join          |       |       1 |
                    |*  2 |   ├─Hash Join        |       |       1 |
                    |*  3 |   │ ├─Hash Join      |       |       1 |
                    |   4 |   │ │ ├─Table Scan   | jd    |       1 |
                    |   5 |   │ │ └─Hash Build   |       |       1 |
                    |   6 |   │ │   └─Table Scan | jc    |       1 |
                    |   7 |   │ └─Hash Build     |       |       1 |
                    |   8 |   │   └─Table Scan   | jb    |       1 |
                    |   9 |   └─Hash Build       |       |       1 |
                    |  10 |     └─Table Scan     | ja    |       1 |
                    ------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did]
                       1 - condition: b.k = a.k
                       2 - condition: c.m = b.m
                       3 - condition: d.n = c.n
                    """);
            assertRows("SELECT" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
            assertRows("SELECT /*+ leading(d c b a) */" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
        });
    }

    @Test
    public void testHintReordersThreeInputInnerJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            assertPlan("SELECT" + CHAIN3, """
                    SelectedRecord
                        Hash Join Light
                          condition: c.m=b.m
                            Hash Join Light
                              condition: b.k=a.k
                    """ + indent(SCAN_JA, 12) + """
                                Hash
                    """ + indent(SCAN_JB, 16) + """
                            Hash
                    """ + indent(SCAN_JC, 12), """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Join        |       |       1 |
                    |* 2 |   ├─Hash Join      |       |       1 |
                    |  3 |   │ ├─Table Scan   | ja    |       1 |
                    |  4 |   │ └─Hash Build   |       |       1 |
                    |  5 |   │   └─Table Scan | jb    |       1 |
                    |  6 |   └─Hash Build     |       |       1 |
                    |  7 |     └─Table Scan   | jc    |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                      1 - condition: b.m = c.m
                      2 - condition: a.k = b.k
                    """);
            assertPlan("SELECT /*+ leading(c b a) */" + CHAIN3, reversedChain3Plan("a", "b", "c"), reversedChain3BatchPlan("a", "b", "c"));
            assertRows("SELECT" + CHAIN3 + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            assertRows("SELECT /*+ leading(c b a) */" + CHAIN3 + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the batch engine runs the hinted order too
            assertBatchPlan("SELECT /*+ leading(c b a) */" + CHAIN3, """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Join        |       |       1 |
                    |* 2 |   ├─Hash Join      |       |       1 |
                    |  3 |   │ ├─Table Scan   | jc    |       1 |
                    |  4 |   │ └─Hash Build   |       |       1 |
                    |  5 |   │   └─Table Scan | jb    |       1 |
                    |  6 |   └─Hash Build     |       |       1 |
                    |  7 |     └─Table Scan   | ja    |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                      1 - condition: b.k = a.k
                      2 - condition: c.m = b.m
                    """);
        });
    }

    @Test
    public void testPartialHintLeadsWithNamedInputs() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // c leads, then the inputs that keys tie to the inputs before them, lowest first, as the optimiser orders the
            // inputs without a hint
            assertPlan("SELECT /*+ leading(c) */" + CHAIN4, """
                    SelectedRecord
                        Hash Join Light
                          condition: d.n=c.n
                            Hash Join Light
                              condition: a.k=b.k
                                Hash Join Light
                                  condition: b.m=c.m
                    """ + indent(SCAN_JC, 16) + """
                                    Hash
                    """ + indent(SCAN_JB, 20) + """
                                Hash
                    """ + indent(SCAN_JA, 16) + """
                            Hash
                    """ + indent(SCAN_JD, 12), """
                    ------------------------------------------------
                    |  Id | Operation            | Table | Workers |
                    ------------------------------------------------
                    |   0 | Projection           |       |       1 |
                    |*  1 | └─Hash Join          |       |       1 |
                    |*  2 |   ├─Hash Join        |       |       1 |
                    |*  3 |   │ ├─Hash Join      |       |       1 |
                    |   4 |   │ │ ├─Table Scan   | jc    |       1 |
                    |   5 |   │ │ └─Hash Build   |       |       1 |
                    |   6 |   │ │   └─Table Scan | jb    |       1 |
                    |   7 |   │ └─Hash Build     |       |       1 |
                    |   8 |   │   └─Table Scan   | ja    |       1 |
                    |   9 |   └─Hash Build       |       |       1 |
                    |  10 |     └─Table Scan     | jd    |       1 |
                    ------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did]
                       1 - condition: c.n = d.n
                       2 - condition: b.k = a.k
                       3 - condition: c.m = b.m
                    """);
            // d and b lead, and b joins d by no key; c joins last, as a key ties it to b and d, and a to b alone
            assertPlan("SELECT /*+ leading(d b) */" + CHAIN4, """
                    SelectedRecord
                        Hash Join Light
                          condition: c.m=b.m and c.n=d.n
                            Hash Join Light
                              condition: a.k=b.k
                                Cross Join
                    """ + indent(SCAN_JD, 16) + indent(SCAN_JB, 16) + """
                                Hash
                    """ + indent(SCAN_JA, 16) + """
                            Hash
                    """ + indent(SCAN_JC, 12), """
                    ------------------------------------------------
                    |  Id | Operation            | Table | Workers |
                    ------------------------------------------------
                    |   0 | Projection           |       |       1 |
                    |*  1 | └─Hash Join          |       |       1 |
                    |*  2 |   ├─Hash Join        |       |       1 |
                    |   3 |   │ ├─Cross Join     |       |       1 |
                    |   4 |   │ │ ├─Table Scan   | jd    |       1 |
                    |   5 |   │ │ └─Build        |       |       1 |
                    |   6 |   │ │   └─Table Scan | jb    |       1 |
                    |   7 |   │ └─Hash Build     |       |       1 |
                    |   8 |   │   └─Table Scan   | ja    |       1 |
                    |   9 |   └─Hash Build       |       |       1 |
                    |  10 |     └─Table Scan     | jc    |       1 |
                    ------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid, d.id AS did]
                       1 - condition: b.m = c.m AND d.n = c.n
                       2 - condition: b.k = a.k
                    """);
            assertRows("SELECT /*+ leading(c) */" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
            assertRows("SELECT /*+ leading(d b) */" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
        });
    }

    @Test
    public void testSemiAndAntiStepsFollowHintedInputs() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // the batch engine joins a correlated EXISTS and NOT EXISTS as SEMI and ANTI steps, as in TPC-H q21, and
            // they follow the inputs they read; the page frame engine does not run such sub-queries
            final String select = """
                     a.id aid, b.id bid, c.id cid FROM jb b, ja a, jc c
                    WHERE a.k = b.k AND b.m = c.m
                    AND EXISTS (SELECT * FROM jd d WHERE d.n = c.n AND d.id <> a.id)
                    AND NOT EXISTS (SELECT * FROM jd d2 WHERE d2.n = c.n AND d2.id = 33)
                    """;
            assertBatchPlan("SELECT /*+ leading(b c a) */" + select, """
                    --------------------------------------------------
                    |  Id | Operation              | Table | Workers |
                    --------------------------------------------------
                    |   0 | Projection             |       |       1 |
                    |*  1 | └─Hash Anti Join       |       |       1 |
                    |*  2 |   ├─Hash Semi Join     |       |       1 |
                    |*  3 |   │ ├─Hash Join        |       |       1 |
                    |*  4 |   │ │ ├─Hash Join      |       |       1 |
                    |   5 |   │ │ │ ├─Table Scan   | jb    |       1 |
                    |   6 |   │ │ │ └─Hash Build   |       |       1 |
                    |   7 |   │ │ │   └─Table Scan | jc    |       1 |
                    |   8 |   │ │ └─Hash Build     |       |       1 |
                    |   9 |   │ │   └─Table Scan   | ja    |       1 |
                    |  10 |   │ └─Hash Build       |       |       1 |
                    |  11 |   │   └─Projection     |       |       1 |
                    |  12 |   │     └─Table Scan   | jd    |       1 |
                    |  13 |   └─Hash Build         |       |       1 |
                    |  14 |     └─Projection       |       |       1 |
                    |* 15 |       └─Table Scan     | jd    |       1 |
                    --------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                       1 - condition: c.n = _xQdbA1.__qdb_outer_ref__1_n
                       2 - condition: c.n = _xQdbA0.__qdb_outer_ref__0_n
                           filter: _xQdbA0.id != a.id
                       3 - condition: b.k = a.k
                       4 - condition: b.m = c.m
                      11 - columns: [id, n AS __qdb_outer_ref__0_n]
                      14 - columns: [n AS __qdb_outer_ref__1_n]
                      15 - filter: id = 33
                    
                    Note
                      - operation 2 decides the filter from the minimum and the maximum of _xQdbA0.id per key
                      - operation 10 keeps a summary of its rows per key
                      - operation 13 keeps the keys of its rows
                    """);
            // the hint moves the first input too: the steps follow the inputs their conditions read, whichever leads
            assertBatchPlan("SELECT /*+ leading(c b a) */" + select, """
                    --------------------------------------------------
                    |  Id | Operation              | Table | Workers |
                    --------------------------------------------------
                    |   0 | Projection             |       |       1 |
                    |*  1 | └─Hash Anti Join       |       |       1 |
                    |*  2 |   ├─Hash Semi Join     |       |       1 |
                    |*  3 |   │ ├─Hash Join        |       |       1 |
                    |*  4 |   │ │ ├─Hash Join      |       |       1 |
                    |   5 |   │ │ │ ├─Table Scan   | jc    |       1 |
                    |   6 |   │ │ │ └─Hash Build   |       |       1 |
                    |   7 |   │ │ │   └─Table Scan | jb    |       1 |
                    |   8 |   │ │ └─Hash Build     |       |       1 |
                    |   9 |   │ │   └─Table Scan   | ja    |       1 |
                    |  10 |   │ └─Hash Build       |       |       1 |
                    |  11 |   │   └─Projection     |       |       1 |
                    |  12 |   │     └─Table Scan   | jd    |       1 |
                    |  13 |   └─Hash Build         |       |       1 |
                    |  14 |     └─Projection       |       |       1 |
                    |* 15 |       └─Table Scan     | jd    |       1 |
                    --------------------------------------------------
                    
                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                       1 - condition: c.n = _xQdbA1.__qdb_outer_ref__1_n
                       2 - condition: c.n = _xQdbA0.__qdb_outer_ref__0_n
                           filter: _xQdbA0.id != a.id
                       3 - condition: b.k = a.k
                       4 - condition: c.m = b.m
                      11 - columns: [id, n AS __qdb_outer_ref__0_n]
                      14 - columns: [n AS __qdb_outer_ref__1_n]
                      15 - filter: id = 33
                    
                    Note
                      - operation 2 decides the filter from the minimum and the maximum of _xQdbA0.id per key
                      - operation 10 keeps a summary of its rows per key
                      - operation 13 keeps the keys of its rows
                    """);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String rows = """
                        aid	bid	cid
                        1	11	21
                        4	14	21
                        """;
                assertQuery("SELECT" + select + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns(rows);
                assertQuery("SELECT /*+ leading(b c a) */" + select + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns(rows);
                assertQuery("SELECT /*+ leading(c b a) */" + select + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns(rows);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    /**
     * Asserts that the hinted query compiles to the plan of the query without the hint, and that EXPLAIN of the batch
     * engine says why the join ignores the hint.
     */
    private void assertHintIgnored(String hintedSql, String sql, String names, String reason) throws Exception {
        assertPlanOf(hintedSql, sql);
        assertNotes(hintedSql, ignoredNote(names, reason));
    }

    private void assertNoneIgnored(String sql) throws Exception {
        assertNotes(sql, "");
    }

    /**
     * Asserts that the two queries compile to the same plan.
     */
    private static void assertPlanOf(String hintedSql, String sql) throws Exception {
        TestUtils.assertEquals(explain(QueryEngine.LEGACY, sql), explain(QueryEngine.LEGACY, hintedSql));
    }

    /**
     * The plan of {@link #CHAIN3} without a hint, which keeps the FROM order.
     */
    private static String chain3Plan() {
        return "SelectedRecord\n"
                + "    Hash Join Light\n"
                + "      condition: c.m=b.m\n"
                + "        Hash Join Light\n"
                + "          condition: b.k=a.k\n"
                + indent(SCAN_JA, 12)
                + "            Hash\n"
                + indent(SCAN_JB, 16)
                + "        Hash\n"
                + indent(SCAN_JC, 12);
    }

    private static void createChainTables() throws SqlException {
        execute("CREATE TABLE ja (id INT, k INT, m INT)");
        execute("CREATE TABLE jb (id INT, k INT, m INT)");
        execute("CREATE TABLE jc (id INT, m INT, n INT)");
        execute("CREATE TABLE jd (id INT, n INT)");
        execute("INSERT INTO ja VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300), (4, null, null)");
        execute("INSERT INTO jb VALUES (11, 10, 100), (12, 20, 200), (13, 20, 300), (14, null, 100)");
        execute("INSERT INTO jc VALUES (21, 100, 1000), (22, 200, 2000), (23, 400, 1000), (24, 100, 3000)");
        execute("INSERT INTO jd VALUES (31, 1000), (32, 1000), (33, 3000), (34, 4000), (35, 5000)");
    }

    private static void createTemporalTables() throws SqlException {
        execute("CREATE TABLE tt (ts TIMESTAMP, k INT, v INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE tq (ts TIMESTAMP, k INT, p INT) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE tk1 (k INT, x INT)");
        execute("CREATE TABLE tk2 (k INT, y INT)");
        execute("""
                INSERT INTO tt VALUES
                ('2024-01-01T01:00:00.000000Z', 1, 1),
                ('2024-01-01T02:00:00.000000Z', 2, 2),
                ('2024-01-01T03:00:00.000000Z', 1, 3)
                """);
        execute("""
                INSERT INTO tq VALUES
                ('2024-01-01T00:30:00.000000Z', 1, 100),
                ('2024-01-01T01:30:00.000000Z', 2, 200),
                ('2024-01-01T02:30:00.000000Z', 1, 101)
                """);
        execute("INSERT INTO tk1 VALUES (1, 1000), (2, 2000)");
        execute("INSERT INTO tk2 VALUES (1, 10000), (2, 20000)");
    }

    private static String hinted(String names) {
        return "SELECT /*+ leading(" + names + ") */";
    }

    private static String ignoredNote(String names, String reason) {
        return "  - leading(" + names + ") ignored: " + reason + "\n";
    }

    private static String indent(String text, int spaces) {
        final String pad = " ".repeat(spaces);
        final StringBuilder sb = new StringBuilder();
        for (String line : text.split("\n")) {
            sb.append(pad).append(line).append('\n');
        }
        return sb.toString();
    }

    private static String reversedChain3BatchPlan(String a, String b, String c) {
        return """
                ---------------------------------------------
                | Id | Operation          | Table | Workers |
                ---------------------------------------------
                |  0 | Projection         |       |       1 |
                |* 1 | └─Hash Join        |       |       1 |
                |* 2 |   ├─Hash Join      |       |       1 |
                |  3 |   │ ├─Table Scan   | jc    |       1 |
                |  4 |   │ └─Hash Build   |       |       1 |
                |  5 |   │   └─Table Scan | jb    |       1 |
                |  6 |   └─Hash Build     |       |       1 |
                |  7 |     └─Table Scan   | ja    |       1 |
                ---------------------------------------------
                
                  0 - columns: [%s.id AS aid, %s.id AS bid, %s.id AS cid]
                  1 - condition: %s.k = %s.k
                  2 - condition: %s.m = %s.m
                """.formatted(a, b, c, b, a, c, b);
    }

    /**
     * The plan of the chain ja-jb-jc in the order jc, jb, ja, with the aliases the query gives the tables.
     */
    private static String reversedChain3Plan(String a, String b, String c) {
        return "SelectedRecord\n"
                + "    Hash Join Light\n"
                + "      condition: " + a + ".k=" + b + ".k\n"
                + "        Hash Join Light\n"
                + "          condition: " + b + ".m=" + c + ".m\n"
                + indent(SCAN_JC, 12)
                + "            Hash\n"
                + indent(SCAN_JB, 16)
                + "        Hash\n"
                + indent(SCAN_JA, 12);
    }

    private static String scan(String table) {
        return "PageFrame\n"
                + "    Row forward scan\n"
                + "    Frame forward scan on: " + table;
    }

    /**
     * Asserts the lines about ignored hints of the batch engine's plan of the statement, none when empty.
     */
    private void assertNotes(String sql, String expectedNotes) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final StringBuilder notes = new StringBuilder();
        plan.lines().filter(line -> line.contains(" ignored: ")).forEach(line -> notes.append(line).append('\n'));
        Assert.assertEquals(plan, expectedNotes, notes.toString());
    }

    /**
     * Asserts the joins and scanned tables of the query's batch plan from its top, each join before its left and its
     * right input, and the rows ordered by aid, bid and cid.
     */
    private void assertOperators(String sql, String expectedOperators, String expectedRows) throws Exception {
        final String plan = explain(QueryEngine.BATCH, sql);
        final StringJoiner operators = new StringJoiner(", ");
        for (String line : plan.split("\n")) {
            final String[] cells = line.split("\\|");
            final String operator = cells.length == 5 ? cells[2].replaceAll("[└├─│]", "").strip() : "";
            if (operator.endsWith("Join") || operator.endsWith("Scan")) {
                operators.add(operator.endsWith("Scan") ? cells[3].strip() : operator);
            }
        }
        Assert.assertEquals(plan, expectedOperators, operators.toString());
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertQuery(sql + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns("aid\tbid\tcid\n" + expectedRows);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private void assertPlan(String sql, String expectedPlan, String expectedBatchPlan) throws Exception {
        assertQuery(sql).noLeakCheck().withBatchPlan(expectedBatchPlan).assertsPlan(expectedPlan);
    }

    private void assertPlanContaining(String sql, String fragment) throws Exception {
        assertQuery(sql).noLeakCheck().withBatchPlanContaining(fragment).assertsPlanContaining(fragment);
    }

    /**
     * Asserts the rows of an ordered query on the active query engine.
     */
    private void assertRows(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().returns(expected);
    }

    /**
     * Asserts the rows of an ordered query whose cursor knows its size on the active query engine.
     */
    private void assertSizedRows(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().expectSize().returns(expected);
    }
}
