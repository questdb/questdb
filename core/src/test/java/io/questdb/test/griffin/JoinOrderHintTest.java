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

import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * The join_order hint, {@code join_order(a b c)} in the hint comment of a SELECT, leads the order of a join with the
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
public class JoinOrderHintTest extends AbstractCairoTest {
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
            assertPlan("SELECT /*+ join_order(t k2 k1) asof_linear(t q) */" + select, """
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
                    """);
            final String rows = """
                    v	p	x	y
                    1	100	1000	10000
                    2	200	2000	20000
                    3	101	1000	10000
                    """;
            assertRows("SELECT" + select + " ORDER BY v", rows);
            assertRows("SELECT /*+ join_order(t k2 k1) asof_linear(t q) */" + select + " ORDER BY v", rows);
        });
    }

    @Test
    public void testHintAppliesInViewAndUnionBranch() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // a view keeps the hint of its SELECT
            execute("CREATE VIEW v AS (SELECT /*+ join_order(c b a) */" + CHAIN3 + ")");
            drainWalAndViewQueues();
            assertPlan("SELECT * FROM v", reversedChain3Plan("a", "b", "c"));
            assertRows("SELECT * FROM v ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the hint of a later branch of a UNION orders the join of that branch alone
            final String union = "SELECT" + CHAIN3 + " UNION ALL SELECT /*+ join_order(c b a) */" + CHAIN3;
            assertPlan(union, "Union All\n" + indent(chain3Plan(), 4) + indent(reversedChain3Plan("a", "b", "c"), 4));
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
            assertRows("SELECT /*+ join_order(d c b a) */" + CHAIN4 + " WHERE a.id < 4 AND d.id <> 32 ORDER BY aid, bid, cid, did", """
                    aid	bid	cid	did
                    1	11	21	31
                    1	11	24	33
                    """);
            assertQuery("SELECT /*+ join_order(c b a) */ c.n, count(), sum(a.id) FROM ja a JOIN jb b ON a.k = b.k JOIN jc c ON b.m = c.m ORDER BY c.n")
                    .noLeakCheck()
                    .expectSize()
                    .onBothEngines()
                    .returns("""
                            n	count	sum
                            1000	2	5
                            2000	1	2
                            3000	2	5
                            """);
            assertRows("SELECT aid, cid FROM (SELECT /*+ join_order(c b a) */" + CHAIN3 + ") WHERE bid = 11 ORDER BY cid", """
                    aid	cid
                    1	21
                    1	24
                    """);
        });
    }

    @Test
    public void testHintIgnoredWhenAnyNameMissesTheJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            for (String hint : new String[]{
                    "join_order(c x a)", // no input is x
                    "join_order(c b c)", // c twice
                    "join_order(c jb a)", // jb is the table of b, not its alias
                    "join_order(\"\" c b a)", // an empty name
                    "join_order()", // no names
                    "join_order", // no parameter list
                    "join_order c b a", // four hints without parameters
                    "join_order(c b a", // an unterminated list
                    "join_order((c b a))", // a nested list
            }) {
                assertPlanOf("SELECT /*+ " + hint + " */" + CHAIN3, "SELECT" + CHAIN3);
                assertRows("SELECT /*+ " + hint + " */" + CHAIN3 + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            }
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
            assertPlan("SELECT" + select, plan);
            assertPlan("SELECT /*+ join_order(c s) */" + select, plan);
            assertSizedRows("SELECT /*+ join_order(c s) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the inputs of a later comma group with a RIGHT join join as one unnamed input of the outer join, so the
            // outer join ignores a hint that names them
            final String group = " count(), sum(a.id), sum(c.id), sum(d.id) FROM ja a, jc c RIGHT JOIN jd d ON c.n = d.n";
            assertPlanOf("SELECT /*+ join_order(c d) */" + group, "SELECT" + group);
            // c RIGHT JOIN d: (21, 31), (21, 32), (23, 31), (23, 32), (24, 33), (null, 34), (null, 35), each with the
            // four rows of a
            final String groupRows = """
                    count	sum	sum1	sum2
                    28	70	448	912
                    """;
            assertQuery("SELECT" + group).noLeakCheck().noRandomAccess().expectSize().onBothEngines().returns(groupRows);
            assertQuery("SELECT /*+ join_order(c d) */" + group).noLeakCheck().noRandomAccess().expectSize().onBothEngines().returns(groupRows);
        });
    }

    @Test
    public void testHintIgnoredWhereFirstInputMustStayFirst() throws Exception {
        assertMemoryLeak(() -> {
            createTemporalTables();
            // an ASOF step reads the timestamp of the first input
            final String asof = " t.v, q.p, k1.x FROM tt t ASOF JOIN tq q ON (k) JOIN tk1 k1 ON t.k = k1.k";
            for (String hint : new String[]{"join_order(k1 t q)", "join_order(q t k1)", "join_order(k1)"}) {
                assertPlanOf("SELECT /*+ " + hint + " */" + asof, "SELECT" + asof);
                assertRows("SELECT /*+ " + hint + " */" + asof + " ORDER BY v", """
                        v	p	x
                        1	100	1000
                        2	200	2000
                        3	101	1000
                        """);
            }
            // twap() reads the rows in the order of the designated timestamp, which the first input gives the join:
            // (1 * 1h + 2 * 1h) / 2h
            final String twap = " twap(t.v, t.ts), sum(k1.x) FROM tt t JOIN tk1 k1 ON t.k = k1.k";
            assertPlanOf("SELECT /*+ join_order(k1 t) */" + twap, "SELECT" + twap);
            assertQuery("SELECT /*+ join_order(k1 t) */" + twap)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .onBothEngines()
                    .returns("""
                            twap	sum
                            1.5	4000
                            """);
        });
    }

    @Test
    public void testHintIgnoredWhereJoinSemanticsForbidTheOrder() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // a LEFT step joins after the input its key reads, whether the hint names that input after it or not at all
            final String left = " a.id aid, b.id bid, c.id cid FROM ja a LEFT JOIN jb b ON a.k = b.k JOIN jc c ON a.m = c.m";
            for (String hint : new String[]{"join_order(b a c)", "join_order(c b)"}) {
                assertPlanOf("SELECT /*+ " + hint + " */" + left, "SELECT" + left);
                assertRows("SELECT /*+ " + hint + " */" + left + " ORDER BY aid, bid, cid", """
                        aid	bid	cid
                        1	11	21
                        1	11	24
                        2	12	22
                        2	13	22
                        """);
            }
            // an INNER step keyed on a column of a LEFT input joins after that input
            final String leftKey = " a.id aid, b.id bid, c.id cid FROM ja a LEFT JOIN jb b ON a.k = b.k JOIN jc c ON b.m = c.m";
            assertPlanOf("SELECT /*+ join_order(a c b) */" + leftKey, "SELECT" + leftKey);
            assertRows("SELECT /*+ join_order(a c b) */" + leftKey + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // a RIGHT step joins after every input before it, the one its key reads or another
            final String right = " a.id aid, b.id bid, c.id cid FROM ja a JOIN jb b ON a.k = b.k RIGHT JOIN jc c ON c.m = b.m";
            for (String hint : new String[]{"join_order(c a b)", "join_order(b c a)"}) {
                assertPlanOf("SELECT /*+ " + hint + " */" + right, "SELECT" + right);
                assertRows("SELECT /*+ " + hint + " */" + right + " ORDER BY cid, aid, bid", """
                        aid	bid	cid
                        1	11	21
                        4	14	21
                        2	12	22
                        null	null	23
                        1	11	24
                        4	14	24
                        """);
            }
            // a LATERAL input joins after the input it reads, and the first input stays first
            final String lateral = " a.id aid, b.id bid, l.id cid FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN LATERAL (SELECT id FROM jc WHERE jc.m = b.m) l";
            for (String hint : new String[]{"join_order(a l b)", "join_order(b a l)"}) {
                assertPlanOf("SELECT /*+ " + hint + " */" + lateral, "SELECT" + lateral);
                assertRows("SELECT /*+ " + hint + " */" + lateral + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            }
            // UNNEST joins after the input whose array it reads
            execute("CREATE TABLE ua (id INT, k INT)");
            execute("INSERT INTO ua VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE ub (id INT, k INT, arr DOUBLE[])");
            execute("INSERT INTO ub VALUES (11, 10, ARRAY[1.0, 2.0]), (12, 30, ARRAY[3.0])");
            final String unnest = " a.id aid, b.id bid, u.value FROM ua a JOIN ub b ON a.k = b.k, UNNEST(b.arr) u";
            assertPlanOf("SELECT /*+ join_order(a u b) */" + unnest, "SELECT" + unnest);
            assertRows("SELECT /*+ join_order(a u b) */" + unnest + " ORDER BY aid, bid, value", """
                    aid	bid	value
                    1	11	1.0
                    1	11	2.0
                    """);
            // an INNER step keyed on a column of an ASOF input joins after that input
            createTemporalTables();
            final String asof = " t.v, q.p, k1.x FROM tt t ASOF JOIN tq q ON (k) JOIN tk1 k1 ON q.k = k1.k";
            assertPlanOf("SELECT /*+ join_order(t k1 q) */" + asof, "SELECT" + asof);
            assertRows("SELECT /*+ join_order(t k1 q) */" + asof + " ORDER BY v", """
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
            assertPlan("SELECT /*+ join_order(b c a) */" + select, """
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
                    """ + indent(SCAN_JD, 12));
            // b-c: (11, 21), (11, 24), (12, 22), (14, 21), (14, 24); each pair crosses the four rows of a, and d
            // keeps 34 and 35, which match no c
            final String count = " count(), sum(a.id), sum(d.id) FROM jb b JOIN jc c ON b.m = c.m CROSS JOIN ja a RIGHT JOIN jd d ON d.n = c.n";
            final String rows = """
                    count	sum	sum1
                    26	60	837
                    """;
            assertQuery("SELECT" + count).noLeakCheck().noRandomAccess().expectSize().onBothEngines().returns(rows);
            assertQuery("SELECT /*+ join_order(b c a) */" + count).noLeakCheck().noRandomAccess().expectSize().onBothEngines().returns(rows);
        });
    }

    @Test
    public void testHintLeadsOrderAcrossLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // the INNER step does not read the LEFT input, so it may join before it
            final String left = " a.id aid, b.id bid, c.id cid FROM ja a LEFT JOIN jb b ON a.k = b.k JOIN jc c ON a.m = c.m";
            assertPlan("SELECT /*+ join_order(a c b) */" + left, """
                    SelectedRecord
                        Hash Left Outer Join Light
                          condition: b.k=a.k
                            Hash Join Light
                              condition: c.m=a.m
                    """ + indent(SCAN_JA, 12) + """
                                Hash
                    """ + indent(SCAN_JC, 16) + """
                            Hash
                    """ + indent(SCAN_JB, 12));
            final String rows = """
                    aid	bid	cid
                    1	11	21
                    1	11	24
                    2	12	22
                    2	13	22
                    """;
            // c leads, and a joins it before the LEFT step that reads a
            assertPlan("SELECT /*+ join_order(c) */" + left, """
                    SelectedRecord
                        Hash Left Outer Join Light
                          condition: b.k=a.k
                            Hash Join Light
                              condition: a.m=c.m
                    """ + indent(SCAN_JC, 12) + """
                                Hash
                    """ + indent(SCAN_JA, 16) + """
                            Hash
                    """ + indent(SCAN_JB, 12));
            assertRows("SELECT" + left + " ORDER BY aid, bid, cid", rows);
            assertRows("SELECT /*+ join_order(a c b) */" + left + " ORDER BY aid, bid, cid", rows);
            assertRows("SELECT /*+ join_order(c) */" + left + " ORDER BY aid, bid, cid", rows);
        });
    }

    @Test
    public void testHintLeadsWithKeylessInput() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            // no key ties d to another input, so without the hint it joins last
            final String select = " a.id aid, b.id bid, d.id did FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN jd d";
            assertPlan("SELECT /*+ join_order(d a b) */" + select, """
                    SelectedRecord
                        Hash Join Light
                          condition: b.k=a.k
                            Cross Join
                    """ + indent(SCAN_JD, 12) + indent(SCAN_JA, 12) + """
                            Hash
                    """ + indent(SCAN_JB, 12));
            // a-b: (1, 11), (2, 12), (2, 13), (4, 14), each with the five rows of d
            final String count = " count(), sum(a.id), sum(d.id) FROM ja a JOIN jb b ON a.k = b.k CROSS JOIN jd d";
            final String rows = """
                    count	sum	sum1
                    20	45	660
                    """;
            assertQuery("SELECT" + count).noLeakCheck().noRandomAccess().expectSize().onBothEngines().returns(rows);
            assertQuery("SELECT /*+ join_order(d a b) */" + count).noLeakCheck().noRandomAccess().expectSize().onBothEngines().returns(rows);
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
            assertPlan("SELECT /*+ join_order(cC \"BB\" a) */" + select, plan);
            assertPlan("SELECT /*+ JOIN_ORDER(CC bb A) */" + select, plan);
            assertRows("SELECT /*+ JOIN_ORDER(CC bb A) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintNamesCtes() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String select = """
                    WITH bb AS (SELECT id, k, m FROM jb), cc AS (SELECT id, m FROM jc)
                    SELECT /*+ join_order(cc bb a) */ a.id aid, bb.id bid, cc.id cid
                    FROM ja a JOIN bb ON a.k = bb.k JOIN cc ON bb.m = cc.m
                    """;
            assertPlan(select, reversedChain3Plan("a", "bb", "cc"));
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
            assertPlan("SELECT /*+ join_order(s _xQdbA0 a) */" + select, """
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
                    """ + indent(SCAN_JA, 12));
            assertRows("SELECT /*+ join_order(s _xQdbA0 a) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
        });
    }

    @Test
    public void testHintNamesTables() throws Exception {
        assertMemoryLeak(() -> {
            createChainTables();
            final String select = " ja.id aid, jb.id bid, jc.id cid FROM ja JOIN jb ON ja.k = jb.k JOIN jc ON jb.m = jc.m";
            assertPlan("SELECT /*+ join_order(jc jb ja) */" + select, reversedChain3Plan("ja", "jb", "jc"));
            assertRows("SELECT /*+ join_order(jc jb ja) */" + select + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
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
            // the hint of the nested SELECT orders the nested join
            assertPlan("SELECT" + outer + "/*+ join_order(c b) */ " + inner, nestedHinted);
            // a nested SELECT inherits the hints of the SELECT around it, as it does every hint, and the hint orders
            // the join whose inputs it names
            assertPlan("SELECT /*+ join_order(c b) */" + outer + inner, nestedHinted);
            assertPlan("SELECT /*+ join_order(s a) */" + outer + inner, """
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
                    """ + indent(SCAN_JA, 12));
            assertSizedRows("SELECT" + outer + "/*+ join_order(c b) */ " + inner + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            assertRows("SELECT /*+ join_order(s a) */" + outer + inner + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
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
                    """ + indent(SCAN_JD, 12));
            assertPlan("SELECT /*+ join_order(d c b a) */" + CHAIN4, """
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
                    """ + indent(SCAN_JA, 12));
            assertRows("SELECT" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
            assertRows("SELECT /*+ join_order(d c b a) */" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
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
                    """ + indent(SCAN_JC, 12));
            assertPlan("SELECT /*+ join_order(c b a) */" + CHAIN3, reversedChain3Plan("a", "b", "c"));
            assertRows("SELECT" + CHAIN3 + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            assertRows("SELECT /*+ join_order(c b a) */" + CHAIN3 + " ORDER BY aid, bid, cid", CHAIN3_ROWS);
            // the batch engine runs the hinted order too
            assertBatchPlan("SELECT /*+ join_order(c b a) */" + CHAIN3, """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Join      |       |       1 |
                    |* 2 |   ├─Hash Join    |       |       1 |
                    |  3 |   │ ├─Table Scan | jc    |       1 |
                    |  4 |   │ └─Table Scan | jb    |       1 |
                    |  5 |   └─Table Scan   | ja    |       1 |
                    -------------------------------------------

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
            assertPlan("SELECT /*+ join_order(c) */" + CHAIN4, """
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
                    """ + indent(SCAN_JD, 12));
            // d and b lead, and b joins d by no key; c joins last, as a key ties it to b and d, and a to b alone
            assertPlan("SELECT /*+ join_order(d b) */" + CHAIN4, """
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
                    """ + indent(SCAN_JC, 12));
            assertRows("SELECT /*+ join_order(c) */" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
            assertRows("SELECT /*+ join_order(d b) */" + CHAIN4 + " ORDER BY aid, bid, cid, did", CHAIN4_ROWS);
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
            assertBatchPlan("SELECT /*+ join_order(b c a) */" + select, """
                    ------------------------------------------------
                    |  Id | Operation            | Table | Workers |
                    ------------------------------------------------
                    |   0 | Projection           |       |       1 |
                    |*  1 | └─Hash Anti Join     |       |       1 |
                    |*  2 |   ├─Hash Semi Join   |       |       1 |
                    |*  3 |   │ ├─Hash Join      |       |       1 |
                    |*  4 |   │ │ ├─Hash Join    |       |       1 |
                    |   5 |   │ │ │ ├─Table Scan | jb    |       1 |
                    |   6 |   │ │ │ └─Table Scan | jc    |       1 |
                    |   7 |   │ │ └─Table Scan   | ja    |       1 |
                    |   8 |   │ └─Projection     |       |       1 |
                    |   9 |   │   └─Table Scan   | jd    |       1 |
                    |  10 |   └─Projection       |       |       1 |
                    |* 11 |     └─Table Scan     | jd    |       1 |
                    ------------------------------------------------

                       0 - columns: [a.id AS aid, b.id AS bid, c.id AS cid]
                       1 - condition: c.n = _xQdbA1.__qdb_outer_ref__1_n
                       2 - condition: c.n = _xQdbA0.__qdb_outer_ref__0_n
                           filter: _xQdbA0.id != a.id
                       3 - condition: b.k = a.k
                       4 - condition: b.m = c.m
                       8 - columns: [id, n AS __qdb_outer_ref__0_n]
                      10 - columns: [n AS __qdb_outer_ref__1_n]
                      11 - filter: id = 33

                    Note
                      - operation 2 decides the filter from a value of _xQdbA0.id per key and whether another differs
                    """);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // the correlated sub-queries keep the first input first
                assertPlanOf("SELECT /*+ join_order(c b a) */" + select, "SELECT" + select);
                final String rows = """
                        aid	bid	cid
                        1	11	21
                        4	14	21
                        """;
                assertQuery("SELECT" + select + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns(rows);
                assertQuery("SELECT /*+ join_order(b c a) */" + select + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns(rows);
                assertQuery("SELECT /*+ join_order(c b a) */" + select + " ORDER BY aid, bid, cid").noLeakCheck().noRandomAccess().returns(rows);
            } finally {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    /**
     * Asserts that the hinted query compiles to the plan of the query without the hint: the join ignores the hint.
     */
    private static void assertPlanOf(String hintedSql, String sql) throws Exception {
        final StringSink expected = new StringSink();
        printSql("EXPLAIN " + sql, expected);
        final StringSink actual = new StringSink();
        printSql("EXPLAIN " + hintedSql, actual);
        TestUtils.assertEquals(expected, actual);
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

    private static String indent(String text, int spaces) {
        final String pad = " ".repeat(spaces);
        final StringBuilder sb = new StringBuilder();
        for (String line : text.split("\n")) {
            sb.append(pad).append(line).append('\n');
        }
        return sb.toString();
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

    private void assertBatchPlan(String sql, String expectedPlan) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertPlan(sql, expectedPlan);
        } finally {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        }
    }

    private void assertPlan(String sql, String expectedPlan) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlan(expectedPlan);
    }

    private void assertPlanContaining(String sql, String fragment) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlanContaining(fragment);
    }

    /**
     * Asserts the rows of an ordered query on both query engines.
     */
    private void assertRows(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().onBothEngines().returns(expected);
    }

    /**
     * Asserts the rows of an ordered query whose cursor knows its size on both query engines.
     */
    private void assertSizedRows(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().expectSize().onBothEngines().returns(expected);
    }
}
