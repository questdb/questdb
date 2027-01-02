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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.GeneratedQuery;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class PlanOrderTest extends AbstractCairoTest {
    @Test
    public void testDecodedRowsKeepTheirValuesWhenInputOrAnotherRowChanges() {
        final StringSink encoded = new StringSink() {
            @Override
            public String toString() {
                throw new AssertionError("the entire result was copied");
            }
        };
        encoded.put("same\t\t雪\t\nsame\t\t雪\t\n");
        final List<List<String>> rows = PlanOrderOracle.parse(encoded);
        encoded.clear();
        encoded.put("different");
        Assert.assertEquals(List.of(List.of("same", "", "雪"), List.of("same", "", "雪")), rows);
        Assert.assertSame(rows.get(0).get(0), rows.get(1).get(0));
        rows.get(0).set(0, "changed");
        Assert.assertEquals("same", rows.get(1).get(0));
        Assert.assertEquals(List.of(), PlanOrderOracle.parse("\n"));
        Assert.assertThrows(AssertionError.class, () -> PlanOrderOracle.parse("missing tab\n"));
    }

    @Test
    public void testEqualEngineOutputStillChecksAnUnorderedLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table equal_limit (k long)");
            execute("insert into equal_limit values (1), (2)");
            final String sql = "select k, count() from equal_limit group by k limit 1";
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.compare(sql, "1\t1\t\n", "1\t1\t\n");
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(sql, "9\t1\t\n", "9\t1\t\n"));
            final String ordered = "select k from equal_limit order by k";
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(ordered, "bad row", "bad row"));
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(ordered, "1\t\n", "2\t\n"));
        });
    }

    @Test
    public void testPrintedRowsDifferOnlyWhereThePlanLeavesThemOpen() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String groups = "select k,count() c from t group by k";
            // no order: the same groups in any order, each once
            oracle.comparePrinted(groups, "k\tc\nA\t2\nB\t1\nC\t1\n", "k\tc\nC\t1\nA\t2\nB\t1\n");
            assertPrintedDiffer(oracle, groups, "k\tc\nA\t2\nB\t1\nC\t1\n", "k\tc\nC\t1\nA\t2\nC\t1\n");
            assertPrintedDiffer(oracle, groups, "k\tc\nA\t2\nB\t1\nC\t1\n", "k\tc\nC\t1\nA\t2\n");
            assertPrintedDiffer(oracle, groups, "k\tc\nA\t2\nB\t1\nC\t1\n", "k\tn\nA\t2\nB\t1\nC\t1\n");
            // the words alone are no clause
            final String words = "select k,count() c,'order by k' \"order by\" from t /* order by k */ group by k -- order by k";
            oracle.comparePrinted(words, "k\tc\torder by\nA\t2\torder by k\nB\t1\torder by k\n", "k\tc\torder by\nB\t1\torder by k\nA\t2\torder by k\n");
            // an ORDER BY of the statement: the groups of equal keys in any order, the rows of a table in its order
            oracle.comparePrinted(groups + " order by c", "k\tc\nB\t1\nC\t1\nA\t2\n", "k\tc\nC\t1\nB\t1\nA\t2\n");
            assertPrintedDiffer(oracle, groups + " order by c", "k\tc\nB\t1\nC\t1\nA\t2\n", "k\tc\nA\t2\nB\t1\nC\t1\n");
            assertPrintedDiffer(oracle, "select k,v from t order by k", "k\tv\nA\t1\nA\t2\n", "k\tv\nA\t2\nA\t1\n");
            // the order of a table, with and without its timestamp
            assertPrintedDiffer(oracle, "select k,ts from t", "k\tts\nA\t1\nB\t2\n", "k\tts\nB\t2\nA\t1\n");
            assertPrintedDiffer(oracle, "select k from t where v > 0", "k\nA\nB\n", "k\nB\nA\n");
            // a LIMIT keeps any of the groups, as many as it says
            oracle.comparePrinted(groups + " limit 2", "k\tc\nA\t2\nB\t1\n", "k\tc\nC\t1\nA\t2\n");
            assertPrintedDiffer(oracle, groups + " limit 2", "k\tc\nA\t2\nB\t1\n", "k\tc\nC\t1\nC\t1\n");
            assertPrintedDiffer(oracle, groups + " limit 2", "k\tc\nA\t2\nB\t1\n", "k\tc\nA\t2\n");
            assertPrintedDiffer(oracle, "select k,v::int v from t limit 1", "k\tv\nA\t1\n", "k\tv\nB\t2\n");
            // the buckets come in the order of their timestamp, the groups of a bucket in any order
            final String sample = "select ts,k,count() c from t sample by 1h";
            oracle.comparePrinted(sample, "ts\tk\tc\n1\tA\t2\n1\tB\t1\n2\tA\t1\n", "ts\tk\tc\n1\tB\t1\n1\tA\t2\n2\tA\t1\n");
            assertPrintedDiffer(oracle, sample, "ts\tk\tc\n1\tA\t2\n1\tB\t1\n2\tA\t1\n", "ts\tk\tc\n2\tA\t1\n1\tA\t2\n1\tB\t1\n");
        });
    }

    @Test
    public void testPrintedRowsOfAJoinHaveNoOrder() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            execute("create table u(k symbol,w int)");
            execute("insert into u values('A',10),('A',20),('B',30)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String join = "select t.v::int v,u.w from t join u on t.k = u.k";
            final String rows = "v\tw\n1\t20\n1\t10\n2\t30\n3\t20\n3\t10\n";
            oracle.comparePrinted(join, rows, "v\tw\n2\t30\n1\t10\n3\t10\n1\t20\n3\t20\n");
            assertPrintedDiffer(oracle, join, rows, "v\tw\n2\t30\n1\t10\n1\t10\n1\t20\n3\t20\n");
            // a sort orders the rows by its keys alone
            oracle.comparePrinted(join + " order by w", "v\tw\n1\t10\n3\t10\n1\t20\n3\t20\n2\t30\n", "v\tw\n3\t10\n1\t10\n1\t20\n3\t20\n2\t30\n");
            assertPrintedDiffer(oracle, join + " order by w", "v\tw\n1\t10\n3\t10\n1\t20\n3\t20\n2\t30\n", "v\tw\n1\t10\n1\t20\n3\t10\n3\t20\n2\t30\n");
            // a LIMIT keeps any rows of the join, and any of equal keys once the rows are sorted
            oracle.comparePrinted(join + " limit 2", "v\tw\n1\t20\n1\t10\n", "v\tw\n3\t10\n2\t30\n");
            assertPrintedDiffer(oracle, join + " limit 2", "v\tw\n1\t20\n1\t10\n", "v\tw\n3\t10\n2\t20\n");
            oracle.comparePrinted(join + " order by w limit 1", "v\tw\n1\t10\n", "v\tw\n3\t10\n");
            assertPrintedDiffer(oracle, join + " order by w limit 1", "v\tw\n1\t10\n", "v\tw\n1\t20\n");
            // a join that may read either side first gives up the timestamp of its master, which a LEFT join keeps
            final String stamped = "select t.ts::long v,t.ts,u.w from t join u on t.k = u.k";
            final String byTime = "v\tts\tw\n0\t1970-01-01T00:00:00.000000Z\t20\n0\t1970-01-01T00:00:00.000000Z\t10\n1\t1970-01-01T00:00:00.000001Z\t30\n";
            final String bySide = "v\tts\tw\n1\t1970-01-01T00:00:00.000001Z\t30\n0\t1970-01-01T00:00:00.000000Z\t10\n0\t1970-01-01T00:00:00.000000Z\t20\n";
            oracle.comparePrinted(stamped, byTime, bySide);
            assertPrintedDiffer(oracle, stamped.replace("join", "left join"), byTime, bySide);
            // the rows of a time join come in the order of its master
            final String asof = "select t.v::int v,w.v::int w from t asof join t w";
            assertPrintedDiffer(oracle, asof, "v\tw\n1\t1\n2\t2\n", "v\tw\n2\t2\n1\t1\n");
        });
    }

    @Test
    public void testPrintedRowsOfAJoinByTimeOverAJoinTieOnTheTimeOfTheMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table m(id int,k int,ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into m values(1,1,1),(2,2,2)");
            execute("create table s(k int,tag int)");
            execute("insert into s values(1,10),(1,11),(2,20)");
            execute("create table q(price int,ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into q values(5,0),(6,2)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            // the master row 1 joins two rows, of one time, which read the same quote
            final String head = "ts\tid\ttag\tprice\n";
            final String t1 = "1970-01-01T00:00:00.000001Z\t1\t";
            final String t2 = "1970-01-01T00:00:00.000002Z\t2\t20\t";
            for (String[] join : new String[][]{{"asof", "6\n"}, {"lt", "5\n"}}) {
                final String sql = "select m.ts,m.id,s.tag,q.price from m join s on m.k = s.k " + join[0] + " join q";
                final String expected = head + t1 + "10\t5\n" + t1 + "11\t5\n" + t2 + join[1];
                oracle.comparePrinted(sql, expected, head + t1 + "11\t5\n" + t1 + "10\t5\n" + t2 + join[1]);
                // another quote, a row twice, and rows out of the order of their time
                assertPrintedDiffer(oracle, sql, expected, head + t1 + "10\t5\n" + t1 + "11\t6\n" + t2 + join[1]);
                assertPrintedDiffer(oracle, sql, expected, head + t1 + "10\t5\n" + t1 + "10\t5\n" + t2 + join[1]);
                assertPrintedDiffer(oracle, sql, expected, head + t1 + "10\t5\n" + t2 + join[1] + t1 + "11\t5\n");
            }
        });
    }

    @Test
    public void testPrintedRowsOfALimitedJoinComeFromTheWholeJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table m(id int,k int,ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into m values(1,1,1),(2,2,2),(3,1,3),(4,3,4)");
            execute("create table s(k int,tag int)");
            execute("insert into s values(1,10),(1,11),(2,20)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            // the join without the LIMIT has the rows (2,20), (3,10) and (3,11): legacy reads the last master rows alone
            // to find the last joined ones, and with them it would find no row for the master row 4
            final String join = "select m.id,s.tag from m join s on m.k = s.k where m.id > 1";
            for (String limit : new String[]{" limit -1", " limit 1"}) {
                for (String row : new String[]{"2\t20\n", "3\t10\n", "3\t11\n"}) {
                    oracle.comparePrinted(join + limit, "id\ttag\n3\t10\n", "id\ttag\n" + row);
                }
                // a row the filter excludes, a row the join has not, and a row too many
                assertPrintedDiffer(oracle, join + limit, "id\ttag\n3\t10\n", "id\ttag\n1\t10\n");
                assertPrintedDiffer(oracle, join + limit, "id\ttag\n3\t10\n", "id\ttag\n3\t20\n");
                assertPrintedDiffer(oracle, join + limit, "id\ttag\n3\t10\n", "id\ttag\n3\t10\n3\t11\n");
            }
            // each row counts as often as the join has it
            assertPrintedDiffer(oracle, join + " limit -2", "id\ttag\n3\t10\n3\t11\n", "id\ttag\n3\t11\n3\t11\n");
            // the count reaches the filter over a join too
            final String filtered = "select m.id,s.tag from m left join s on m.k = s.k where s.tag > 10 or m.id = 4 limit 1";
            for (String row : new String[]{"1\t11\n", "2\t20\n", "3\t11\n", "4\tnull\n"}) {
                oracle.comparePrinted(filtered, "id\ttag\n1\t11\n", "id\ttag\n" + row);
            }
            assertPrintedDiffer(oracle, filtered, "id\ttag\n1\t11\n", "id\ttag\n3\t10\n");
        });
    }

    @Test
    public void testPrintedRowsTieOnKeysTheOutputLeavesOut() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table m(id int,k int,ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into m values(1,1,1),(2,2,2),(3,1,3)");
            execute("create table s(k int,tag int)");
            execute("insert into s values(1,10),(1,11),(2,20)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            // each master row joins the rows of its key, which tie on the timestamp the select list leaves out
            final String join = "select m.id,s.tag from m join s on m.k = s.k order by m.ts desc";
            oracle.comparePrinted(join, "id\ttag\n3\t10\n3\t11\n2\t20\n1\t10\n1\t11\n", "id\ttag\n3\t11\n3\t10\n2\t20\n1\t10\n1\t11\n");
            assertPrintedDiffer(oracle, join, "id\ttag\n3\t10\n3\t11\n2\t20\n1\t10\n1\t11\n", "id\ttag\n3\t10\n2\t20\n3\t11\n1\t10\n1\t11\n");
            oracle.comparePrinted(join + " limit 1", "id\ttag\n3\t10\n", "id\ttag\n3\t11\n");
            assertPrintedDiffer(oracle, join + " limit 1", "id\ttag\n3\t10\n", "id\ttag\n2\t20\n");
            oracle.comparePrinted(join + " limit -1", "id\ttag\n1\t11\n", "id\ttag\n1\t10\n");
            assertPrintedDiffer(oracle, join + " limit -1", "id\ttag\n1\t11\n", "id\ttag\n3\t10\n");
            assertPrintedDiffer(oracle, join + " limit -2", "id\ttag\n1\t10\n1\t11\n", "id\ttag\n1\t10\n1\t10\n");
            // the rows of a table keep their place among equal keys
            execute("insert into m values(4,1,3)");
            final String table = "select id from m order by ts desc";
            assertPrintedDiffer(oracle, table, "id\n4\n3\n2\n1\n", "id\n3\n4\n1\n2\n");
        });
    }

    @Test
    public void testPrintedSumsDifferInTheirLastDigits() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String sums = "select k,sum(v) s,max(v) m from t group by k";
            final String expected = "k\ts\tm\nA\t10.0\t0.3\nB\t0.3\t0.3\n";
            // the groups pair up by the values that have one text
            oracle.comparePrinted(sums, expected, "k\ts\tm\nB\t0.30000000000000004\t0.3\nA\t9.999999999999998\t0.3\n");
            assertPrintedDiffer(oracle, sums, expected, "k\ts\tm\nA\t10.0\t0.30000000000000004\nB\t0.3\t0.3\n");
            assertPrintedDiffer(oracle, sums, expected, "k\ts\tm\nA\t10.00000001\t0.3\nB\t0.3\t0.3\n");
            assertPrintedDiffer(oracle, sums, expected, "k\ts\tm\nA\tnull\t0.3\nB\t0.3\t0.3\n");
            // an ORDER BY keeps the tolerance, an expression over the columns of a table has none
            oracle.comparePrinted(sums + " order by k", expected, "k\ts\tm\nA\t9.999999999999998\t0.3\nB\t0.3\t0.3\n");
            assertPrintedDiffer(oracle, "select v * 0.1 d from t", "d\n0.3\n", "d\n0.30000000000000004\n");
            // an expression over a sum has that of the sum, unless its values are no floating point ones
            final String ratio = "select sum(v) / count() r, sum(v)::string s, max(v) * 2 m from t";
            oracle.comparePrinted(ratio, "r\ts\tm\n0.3\t0.3\t0.3\n", "r\ts\tm\n0.30000000000000004\t0.3\t0.3\n");
            assertPrintedDiffer(oracle, ratio, "r\ts\tm\n0.3\t0.3\t0.3\n", "r\ts\tm\n0.30000001\t0.3\t0.3\n");
            assertPrintedDiffer(oracle, ratio, "r\ts\tm\n0.3\t0.3\t0.3\n", "r\ts\tm\n0.3\t0.30000000000000004\t0.3\n");
            assertPrintedDiffer(oracle, ratio, "r\ts\tm\n0.3\t0.3\t0.3\n", "r\ts\tm\n0.3\t0.3\t0.30000000000000004\n");
        });
    }

    @Test
    public void testBoundsAndEqualKeys() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String groups = "select k,count() c from t group by k";
            final List<String> a = List.of("A", "2");
            final List<String> b = List.of("B", "1");
            final List<String> c = List.of("C", "1");
            oracle.verify(groups + " order by k desc", (query, rows) -> {
                Assert.assertEquals(c, rows.getFirst());
                Assert.assertThrows(AssertionError.class, () -> query.compare(rows.reversed()));
                Assert.assertThrows(AssertionError.class, query.order::requireUnordered);
            });
            oracle.verify(groups + " order by c desc", (query, rows) -> {
                query.compare(List.of(a, b, c));
                query.compare(List.of(a, c, b));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(b, a, c)));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(a, c, c)));
            });
            oracle.verify(groups + " order by c desc limit 2", (query, rows) -> {
                Assert.assertTrue(query.hasChoice());
                query.compare(List.of(a, b));
                query.compare(List.of(a, c));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(b, a)));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(a, List.of("D", "1"))));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(a, a)));
            });
            oracle.verify(groups + " order by c desc limit 2,1", (query, rows) -> {
                query.compare(List.of(b));
                query.compare(List.of(c));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(a)));
            });
            oracle.verify(groups + " order by c desc limit -2", (query, rows) -> {
                Assert.assertFalse(query.hasChoice());
                query.compare(List.of(c, b));
            });
            oracle.verify("select 'tag',k,k from (select k,count() from t group by k limit 50)", (query, rows) -> {
                Assert.assertFalse(query.hasChoice());
                query.compare(List.of(List.of("tag", "C", "C"), List.of("tag", "A", "A"), List.of("tag", "B", "B")));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(
                        List.of("tag", "C", "C"), List.of("tag", "C", "C"), List.of("tag", "B", "B"))));
            });
            oracle.verify("select * from t", (query, rows) -> Assert.assertThrows(AssertionError.class, query.order::requireUnordered));
        });
    }

    @Test
    public void testCutReplaysColumnsNoTableColumnCanHold() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table n(v varchar,c2 date,ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into n values('x',1,1),('y',2,1),('z',3,2)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            // the cut holds a NULL-typed column and a column named 'a-b', which no table column can be named
            oracle.verify("select null,'a-b',upper(v) from n latest on ts partition by c2 order by ts desc limit 2", (query, rows) -> {
                Assert.assertEquals(PlanOrder.Mode.CUT, query.order.mode);
                Assert.assertTrue(query.hasChoice());
                final List<List<String>> xFirst = List.of(List.of("null", "a-b", "Z"), List.of("null", "a-b", "X"));
                final List<List<String>> yFirst = List.of(List.of("null", "a-b", "Z"), List.of("null", "a-b", "Y"));
                // the replay table holds the NULL-typed column as a NULL of another type
                query.replay(QueryEngine.BATCH, "(null,'a-b','Z',2),(null,'a-b','X',1),(null,'a-b','Y',1)", xFirst);
                query.replay(QueryEngine.LEGACY, "(null,'a-b','Z',2),(null,'a-b','Y',1),(null,'a-b','X',1)", yFirst);
                Assert.assertThrows(AssertionError.class,
                        () -> query.replay(QueryEngine.BATCH, "(null,'a-b','Z',2),(null,'a-b','X',1),(null,'a-b','Y',1)", yFirst));
                Assert.assertThrows(AssertionError.class,
                        () -> query.replay(QueryEngine.BATCH, "(null,'a-b','Z',2),(null,'a-b','X',1),(null,'a-b','W',1)", xFirst));
            });
        });
    }

    @Test
    public void testCutUpperComparedByItsOwnOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table g(c1 long)");
            execute("insert into g values(1),(2),(3),(4)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            // last() over the unordered groups cuts; above the cut a keyed aggregate emits its groups in map order and
            // the sort ties on every row, so the LIMIT may keep any two of the four groups
            final String sql = "select abs(cnt-k) e0, last(-842212.63::decimal(38,2)) a0 from (select c1 k, count() cnt from g) t0"
                    + " order by a0, 2 limit 2";
            final String groups = "(1,1),(2,1),(3,1),(4,1)";
            oracle.verify(sql, (query, rows) -> {
                Assert.assertEquals(PlanOrder.Mode.CUT, query.order.mode);
                final String a0 = "-842212.63";
                query.replay(QueryEngine.BATCH, groups, List.of(List.of("0", a0), List.of("1", a0)));
                query.replay(QueryEngine.BATCH, groups, List.of(List.of("3", a0), List.of("2", a0)));
                query.replay(QueryEngine.LEGACY, groups, List.of(List.of("2", a0), List.of("0", a0)));
                Assert.assertThrows(AssertionError.class,
                        () -> query.replay(QueryEngine.BATCH, groups, List.of(List.of("0", a0), List.of("4", a0))));
                Assert.assertThrows(AssertionError.class,
                        () -> query.replay(QueryEngine.BATCH, groups, List.of(List.of("1", a0), List.of("1", a0))));
                Assert.assertThrows(AssertionError.class,
                        () -> query.replay(QueryEngine.BATCH, groups, List.of(List.of("1", a0))));
            });
        });
    }

    @Test
    public void testCutsReplayEachEnginesOwnInput() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String filtered = "select * from (select k,count() c from t group by k order by c desc limit 2) where k='B'";
            final List<List<String>> selected = List.of(List.of("B", "1"));
            oracle.verify(filtered, (query, rows) -> {
                Assert.assertEquals(PlanOrder.Mode.CUT, query.order.mode);
                Assert.assertTrue(query.hasChoice());
                query.replay(QueryEngine.LEGACY, "('A',2),('B',1)", selected);
                query.replay(QueryEngine.BATCH, "('A',2),('C',1)", List.of());
                Assert.assertThrows(AssertionError.class, () -> query.replay(QueryEngine.BATCH, "('A',2),('B',1)", List.of()));
            });
            oracle.verify("select k,row_number() over() n from (select k,count() from t group by k)", (query, rows) -> {
                Assert.assertEquals(PlanOrder.Mode.CUT, query.order.mode);
                final List<List<String>> numbered = List.of(List.of("A", "1"), List.of("C", "2"), List.of("B", "3"));
                query.replay(QueryEngine.BATCH, "('A'),('C'),('B')", numbered);
                Assert.assertThrows(AssertionError.class, () -> query.replay(QueryEngine.BATCH, "('C'),('A'),('B')", numbered));
            });
            oracle.verify("select k from (select k,count() n from t group by k order by n desc)", (query, rows) -> {
                final String counts = "('A',2),('B',1),('C',1)";
                final var a = List.of("A");
                final var b = List.of("B");
                final var c = List.of("C");
                query.replay(QueryEngine.BATCH, counts, List.of(a, b, c));
                query.replay(QueryEngine.BATCH, counts, List.of(a, c, b));
                Assert.assertThrows(AssertionError.class, () -> query.replay(QueryEngine.BATCH, counts, List.of(b, a, c)));
            });
            execute("insert into t values('A',4,5),('B',5,6)");
            oracle.verify(filtered, (query, rows) -> {
                Assert.assertFalse(query.hasChoice());
                Assert.assertEquals(List.of(List.of("B", "2")), rows);
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of()));
            });
        });
    }

    @Test
    public void testComparesAnInputOrderAggregateWithLegacysSerialPlan() throws Exception {
        assertMemoryLeak(() -> {
            // mode() breaks the tie of 1 and 2 by the slot order of the map its values built, which legacy's parallel
            // plan builds from the maps of its workers: the batch rows compare with legacy's serial plan, which takes one
            // of the two, and a value outside the tie fails
            execute("create table m(v long, ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into m values(1,1),(2,2),(2,3),(1,4),(3,5)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String sql = "select mode(v) m from m";
            int matches = 0;
            for (String value : new String[]{"1", "2", "3"}) {
                try {
                    Assert.assertTrue(oracle.compareSerially(sql, value + "\t\n"));
                    Assert.assertNotEquals("3", value);
                    matches++;
                } catch (AssertionError e) {
                    TestUtils.assertContains(e.getMessage(), "row 0");
                }
            }
            Assert.assertEquals(1, matches);
            // no other order-dependent aggregate leaves its result to legacy's serial plan
            Assert.assertFalse(oracle.compareSerially("select count() c, first(v) f from m", "5\t1\t\n"));
        });
    }

    @Test
    public void testDiscretePercentileRequiresBothZeroSignsAtTheRequestedRank() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table zero_ranks (v double)");
            execute("insert into zero_ranks values (-2), (cast('-0.0' as double)), (0.0), (7), (null)");
            final String sql = "select percentile_disc(v,0.5) from zero_ranks";
            final var median = new GeneratedQuery.MomentInputs("select v,0.5d from zero_ranks", 2, GeneratedQuery.ScalarCheck.DISCRETE_PERCENTILE);
            final var last = new GeneratedQuery.MomentInputs("select v,1.0d from zero_ranks", 2, GeneratedQuery.ScalarCheck.DISCRETE_PERCENTILE);
            final var oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String pos = "0.0\t\n", neg = "-0.0\t\n";
            oracle.compareMoment(sql, median, pos, neg);
            oracle.compareMoment(sql, median, neg, pos);
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, last, pos, neg));
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, median, pos, "1.0E-30\t\n"));
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, median, pos, neg + neg));
            execute("truncate table zero_ranks");
            execute("insert into zero_ranks values (0.0),(0.0)");
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, median, pos, neg));
        });
    }

    @Test
    public void testScalarSlopeChecksEachResultAgainstTheExactPairs() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table slopes (y double, x double)");
            execute("insert into slopes values (3,1),(5,2),(7,3),(null,99),(400,null)");
            final String sql = "select regr_slope(y,x) from slopes limit 45";
            final var inputs = new GeneratedQuery.MomentInputs("select y,x from slopes", 2, GeneratedQuery.ScalarCheck.SLOPE);
            final String low = "1.9999999999986\t\n";
            final String high = "2.0000000000014\t\n";
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(sql, low, high));
            oracle.compareMoment(sql, inputs, low, high);
            for (String wrong : List.of("2.00000000003\t\n", "0.5\t\n", "null\t\n", high + high, "")) {
                Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, inputs, low, wrong));
            }
            execute("truncate table slopes");
            execute("insert into slopes values (3,1),(5,1)");
            oracle.compareMoment(sql, inputs, "null\t\n", "null\t\n");
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, inputs, low, "null\t\n"));
        });
    }

    @Test
    public void testCovarianceCancellationUsesTheActualPairsInEachGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table c (k symbol, x double, y double, ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into c values ('C',9,0,1),('C',15,8,2),('C',3,8,3),('C',null,400,4),"
                    + "('D',0,0,5),('D',2,2e-20,6),('E',null,1,7)");
            final String sql = "select k, covar_pop(x,y) v from c";
            final var operands = new GeneratedQuery.MomentInputs("select k, x, y from c", 2);
            final String rounded = "C\t-1.1842378929335002E-15\t\nD\t1.0E-20\t\nE\tnull\t\n";
            final String exact = "D\t1.0E-20\t\nC\t0.0\t\nE\tnull\t\n";
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.compareMoment(sql, operands, rounded, exact);
            oracle.compareMoment(sql, operands, exact, rounded);
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, operands, rounded, exact.replace("1.0E-20", "0.0")));
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, operands, rounded.replace("1.1842", "2.1842"), exact));
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, operands, rounded, exact.replace("C\t", "D\t")));
            Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, operands, rounded, exact.replace("null", "0.0")));
        });
    }

    @Test
    public void testCutsAnInputOrderAggregateOverAKeyPerFrameIndexRead() throws Exception {
        assertMemoryLeak(() -> {
            // an aggregate without keys over a read of several keys of an index lets the read deliver its rows key by key
            // within each page frame, the keys by their values descending; string_agg() and string_distinct_agg() follow
            // the order of their input, which the statement leaves open, so the plan cuts at the aggregate
            execute("create table i(s symbol index, ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into i values('b',1),('a',2),('c',3),('a',4)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.verify("select string_distinct_agg(s, ',') g, string_agg(s, ',') a from i where s != 'z'", (query, rows) -> {
                Assert.assertEquals(PlanOrder.Mode.CUT, query.order.mode);
                final List<List<String>> tableOrder = List.of(List.of("b,a,c", "b,a,c,a"));
                final List<List<String>> keyOrder = List.of(List.of("c,b,a", "c,b,a,a"));
                query.replay(QueryEngine.BATCH, "('b'),('a'),('c'),('a')", tableOrder);
                query.replay(QueryEngine.LEGACY, "('c'),('b'),('a'),('a')", keyOrder);
                Assert.assertThrows(AssertionError.class, () -> query.replay(QueryEngine.BATCH, "('b'),('a'),('c'),('a')", keyOrder));
                Assert.assertThrows(AssertionError.class, () -> query.replay(QueryEngine.BATCH, "('b'),('a'),('c')", List.of(List.of("b,a,c", "b,a,c"))));
            });
            // a read of the table delivers the table order, which first() reads, and so does a read of one key
            oracle.verify("select string_agg(s, ',') a from i", (query, rows) -> Assert.assertEquals(PlanOrder.Mode.SEQUENCE, query.order.mode));
            oracle.verify("select string_agg(s, ',') a from i where s = 'a'", (query, rows) -> Assert.assertEquals(PlanOrder.Mode.SEQUENCE, query.order.mode));
            oracle.verify("select first(s) f, string_agg(s, ',') a from i where s != 'z'", (query, rows) -> {
                Assert.assertEquals(PlanOrder.Mode.SEQUENCE, query.order.mode);
                Assert.assertEquals(List.of(List.of("b", "b,a,c,a")), rows);
            });
        });
    }

    @Test
    public void testFloatingAggregateKeyAndBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            execute("create table fp(k symbol,v double)");
            execute("insert into fp values('A',1.0),('A',1e-16),('A',1e-16),('B',1e-16),('B',1e-16),('B',1.0)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.verify("select k,sum(v) c from fp group by k order by c desc limit 1", (query, rows) -> {
                Assert.assertTrue(query.hasChoice());
                Assert.assertEquals(2, query.reference.size());
                Assert.assertNotEquals(query.reference.getFirst().get(1), query.reference.getLast().get(1));
                for (List<String> row : query.reference) {
                    query.compare(List.of(row));
                }
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of("A", "0.999"))));
            });
            oracle.verify("select * from (select * from t order by ts desc limit 100) order by k", (query, rows) -> {
                // over a backward scan equal keys follow the frames each plan's scan cuts: a multiset per run (doc 03)
                Assert.assertEquals(PlanOrder.Mode.KEYS, query.order.mode);
                Assert.assertEquals("A", rows.get(0).get(0));
                Assert.assertEquals("A", rows.get(1).get(0));
                Assert.assertTrue(rows.get(0).get(2).compareTo(rows.get(1).get(2)) < 0);
                final List<List<String>> swapped = new ArrayList<>(rows);
                Collections.swap(swapped, 0, 1);
                query.compare(swapped);
                Collections.swap(swapped, 0, 2);
                Assert.assertThrows(AssertionError.class, () -> query.compare(swapped));
            });
        });
    }

    @Test
    public void testSetOperationsKeepTheOrderOfUnionAllOnly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE so (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO so VALUES (1, '2024-01-01'), (2, '2024-01-02'), (3, '2024-01-03')");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final String[][] operations = {
                    {"UNION ALL", "k < 0"}, {"UNION", "k < 0"}, {"EXCEPT", "k < 0"}, {"EXCEPT ALL", "k < 0"}, {"INTERSECT", "k > 0"}, {"INTERSECT ALL", "k > 0"}
            };
            for (String[] operation : operations) {
                final String set = "(SELECT k FROM so " + operation[0] + " SELECT k FROM so WHERE " + operation[1] + ")";
                final boolean isOrdered = operation[0].equals("UNION ALL");
                oracle.verify("SELECT * FROM " + set, (query, rows) -> {
                    Assert.assertEquals(3, rows.size());
                    if (isOrdered) {
                        Assert.assertThrows(AssertionError.class, () -> query.compare(rows.reversed()));
                    } else {
                        query.compare(rows.reversed());
                    }
                    Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(rows.get(0), rows.get(0), rows.get(1))));
                });
                // flexible INNER hash joins over subqueries may build either side and leave designation open,
                // while LEFT JOIN leaves designation open only over a keyed set operation (not UNION ALL)
                Assert.assertTrue(oracle.hasOpenDesignation("SELECT so.ts, u.k FROM so JOIN " + set + " u ON u.k = so.k"));
                Assert.assertEquals(!isOrdered, oracle.hasOpenDesignation("SELECT so.ts, u.k FROM so LEFT JOIN " + set + " u ON u.k = so.k"));
                Assert.assertFalse(oracle.hasOpenDesignation("SELECT * FROM " + set));
            }
            Assert.assertFalse(oracle.hasOpenDesignation("SELECT a.ts, b.k FROM so a JOIN so b ON a.k = b.k"));
        });
    }

    @Test
    public void testTolerantSortKeyLeavesTheOrderOfLaterKeysOpen() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table ip(k ipv4,v double)");
            // the NULL key's five values add up, one after another, to five times their value rounded up by an ulp:
            // 0.925096 * 5 / 5 = 0.9250960000000001, while the single values of the other keys average to themselves
            execute("insert into ip values(null,0.925096),('2.2.2.2',0.925096),(null,0.925096),(null,0.925096),"
                    + "('1.1.1.1',0.925096),(null,0.925096),(null,0.925096)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final List<String> one = List.of("1.1.1.1", "0.925096");
            final List<String> two = List.of("2.2.2.2", "0.925096");
            oracle.verify("select k,avg(v) a from ip order by a,k", (query, rows) -> {
                Assert.assertEquals(List.of(one, two, List.of("", "0.9250960000000001")), rows);
                // an engine that adds the NULL key's values in another order, as split partial sums do, computes their
                // mean exactly and sorts the NULL key first: the averages tie within the tolerance, so their order
                // does not decide the order of the keys after them
                query.compare(List.of(List.of("", "0.925096"), one, two));
                query.compare(List.of(one, List.of("", "0.925096"), two));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of("", "0.925096"), one, one)));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of("", "0.925196"), one, two)));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of("0.0.0.1", "0.925096"), one, two)));
            });
            // averages beyond the tolerance still order the rows
            execute("insert into ip values('3.3.3.3',0.5)");
            oracle.verify("select k,avg(v) a from ip order by a,k", (query, rows) -> {
                Assert.assertEquals(List.of("3.3.3.3", "0.5"), rows.getFirst());
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(one, List.of("3.3.3.3", "0.5"), two,
                        List.of("", "0.9250960000000001"))));
            });
        });
    }

    @Test
    public void testTolerantRunMatchesRowsByTheirExactColumns() throws Exception {
        assertMemoryLeak(() -> {
            // every group averages to the same value, so the result is one run of rows that tie on the tolerant sort
            // key, in which the exact key column alone tells the rows apart
            execute("create table tie(k int,v double)");
            execute("insert into tie select x::int, 0.1 from long_sequence(2_000)");
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.verify("select k,avg(v) a from tie order by a", (query, rows) -> {
                Assert.assertEquals(2_000, rows.size());
                final List<List<String>> reversed = new ArrayList<>(rows);
                Collections.reverse(reversed);
                query.compare(reversed);
                // a row listed twice in place of another
                final List<List<String>> repeated = new ArrayList<>(reversed);
                repeated.set(0, reversed.get(1));
                Assert.assertThrows(AssertionError.class, () -> query.compare(repeated));
                // a key no reference row has
                final List<List<String>> foreign = new ArrayList<>(reversed);
                foreign.set(0, List.of("2001", reversed.getFirst().get(1)));
                Assert.assertThrows(AssertionError.class, () -> query.compare(foreign));
                // an average beyond the tolerance under a key the reference has
                final List<List<String>> shifted = new ArrayList<>(reversed);
                shifted.set(0, List.of(reversed.getFirst().getFirst(), "0.2"));
                Assert.assertThrows(AssertionError.class, () -> query.compare(shifted));
            });
        });
    }

    @Test
    public void testSkewnessCancellationUnderLimitUsesTheActualGroup() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table s(k int, x double, ts timestamp) timestamp(ts) partition by day bypass wal");
            execute("insert into s values(1,22,1),(1,24,2),(1,21,3),(1,25,4),(2,22,5),(2,24,6),(2,21,7),"
                    + "(2,25.000000000000004,8),(3,1,9)");
            final String sql = "select k, skewness_pop(x) v from s order by k limit 2";
            final var inputs = new GeneratedQuery.MomentInputs("select k, x from s", 1);
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.verify(sql, (query, rows) -> {
                final String asymmetric = rows.get(1).get(1);
                Assert.assertNotEquals(0.0, Double.parseDouble(asymmetric), 0);
                final String zero = "1\t0.0\t\n2\t" + asymmetric + "\t\n";
                final String rounded = zero.replace("1\t0.0", "1\t-4.493866839778175E-16");
                oracle.compareMoment(sql, inputs, zero, rounded);
                Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, inputs, zero, rounded.replace(asymmetric, "0.0")));
                Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, inputs, zero, rounded.replace("-4.493866839778175E-16", "1e-8")));
                Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, inputs, zero, rounded.replace("1\t-", "3\t-")));
                Assert.assertThrows(AssertionError.class, () -> oracle.compareMoment(sql, inputs, zero, rounded.replace("-4.493866839778175E-16", "null")));
            });
        });
    }

    @Test
    public void testToleranceCoversTheLogarithmsGeomeanAddsUp() throws Exception {
        // geomean() adds up the logarithms of its values, so a plan that adds them in another order, as legacy's parallel
        // workers merge their partial sums, may round the mean differently in its last bits
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.verify("select geomean(v) g from t", (query, rows) -> {
                final double value = Double.parseDouble(rows.getFirst().getFirst());
                query.compare(List.of(List.of(Double.toString(Math.nextUp(value)))));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of(Double.toString(value + .01)))));
            });
        });
    }

    @Test
    public void testToleranceTracksTheAggregateThroughProjections() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            oracle.verify("select count() n, stddev(v) s from t order by n", (query, rows) -> {
                final double value = Double.parseDouble(rows.getFirst().get(1));
                query.compare(List.of(List.of("4", Double.toString(Math.nextUp(value)))));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of("4", Double.toString(value + .01)))));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of("5", Double.toString(value)))));
            });
            oracle.verify("select max(v) v from t", (query, rows) -> {
                final String changed = Double.toString(Math.nextUp(Double.parseDouble(rows.getFirst().getFirst())));
                Assert.assertThrows(AssertionError.class, () -> query.compare(List.of(List.of(changed))));
            });
            oracle.verify("select v from t order by v", (query, rows) -> {
                final List<List<String>> changed = new ArrayList<>(rows);
                changed.set(0, List.of(Double.toString(Math.nextUp(Double.parseDouble(rows.getFirst().getFirst())))));
                Assert.assertThrows(AssertionError.class, () -> query.compare(changed));
            });
        });
    }

    @Test
    public void testSetOperationHiddenKeyCutAndOracleCaptureWithMixedTemporalIntersect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t1 (k INT, c1 INT, c4 BYTE, c6 INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t0 VALUES
                        (1, '2024-01-01T00:00:00.000000Z'),
                        (2, '2024-01-01T01:00:00.000000Z'),
                        (3, '2024-01-01T02:00:00.000000Z'),
                        (1, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO t1 VALUES
                        (1, 5, 10, 2, '2024-01-01T00:00:00.000000Z'),
                        (1, 1, 100, 9, '2024-01-01T00:00:00.000000Z'),
                        (2, 1, 100, 9, '2024-01-01T01:00:00.000000Z'),
                        (3, 5, 10, 2, '2024-01-01T02:00:00.000000Z'),
                        (4, 5, 10, 2, '2024-01-01T04:00:00.000000Z')
                    """);

            final String joinedSql = """
                    SELECT u.v, u.id, x.ts
                    FROM (
                        SELECT ts v, k id FROM t1
                        INTERSECT
                        SELECT ts::DATE v1, k id1 FROM t1 WHERE (86::BYTE > c4 OR c1 > c6)
                        INTERSECT ALL
                        SELECT ts::TIMESTAMP_NS v2, k id2 FROM t0
                    ) u
                    JOIN t0 x ON u.id = x.k AND NOT (u.v IS NULL)
                    """;

            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                // 1. Non-temporal joins absorb hidden-key projection cuts produced by Stream Group By
                //    under a type-widening set-operation cast, so capture() returns null and both engines match.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                     RecordCursorFactory ignored = compiler.compile(joinedSql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(PlanOrder.Mode.UNORDERED, PlanOrder.of(compiler.getPlanForTesting()).mode);
                    Assert.assertNull(oracle.capture(joinedSql, compiler));
                }

                // 2. When a standalone cast projection above a lowered INTERSECT produces a BATCH-only
                //    hidden-key cut while LEGACY is UNORDERED, capture() returns null instead of walking
                //    BATCH's path into LEGACY's SetOperationPlan left branch.
                final String castOnlySql = """
                        SELECT u.v::TIMESTAMP_NS v_ns, u.id
                        FROM (
                            SELECT ts v, k id FROM t1
                            INTERSECT
                            SELECT ts::DATE v1, k id1 FROM t1 WHERE (86::BYTE > c4 OR c1 > c6)
                        ) u
                        """;
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                     RecordCursorFactory ignored = compiler.compile(castOnlySql, sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertNull(oracle.capture(castOnlySql, compiler));
                }

                // 3. Verify LEGACY and BATCH agree on both queries.
                final String expectedJoined = """
                        v\tid\tts
                        2024-01-01T00:00:00.000000000Z\t1\t2024-01-01T00:00:00.000000Z
                        2024-01-01T00:00:00.000000000Z\t1\t2024-01-01T03:00:00.000000Z
                        2024-01-01T02:00:00.000000000Z\t3\t2024-01-01T02:00:00.000000Z
                        """;
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    final StringSink actual = new StringSink();
                    printSql(joinedSql, actual);
                    oracle.comparePrinted(joinedSql, expectedJoined, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testCompareEncodedCompactPaths() throws Exception {
        assertMemoryLeak(() -> {
            createGroups();
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, sqlExecutionContext);

            // SEQUENCE: signed zero equivalence, empty result, row mismatch, and row-count mismatch.
            final String seqSql = "SELECT k, v FROM t";
            oracle.compare(seqSql, "", "");
            oracle.compare(seqSql, "A\t0.0\t\nB\t2.0\t\n", "A\t-0.0\t\nB\t2.0\t\n");
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(seqSql, "A\t1.0\t\nB\t2.0\t\n", "B\t2.0\t\nA\t1.0\t\n"));
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(seqSql, "A\t1.0\t\n", "A\t1.0\t\nB\t2.0\t\n"));

            // UNORDERED with zero tolerance: reordered rows, duplicates, signed zero normalization, and mismatch rejection.
            final String unorderedExactSql = "SELECT a.k, a.v FROM t a JOIN t b ON a.k = b.k";
            oracle.compare(
                    unorderedExactSql,
                    "A\t-0.0\t\nB\t2.0\t\nA\t0.0\t\n",
                    "B\t2.0\t\nA\t0.0\t\nA\t-0.0\t\n"
            );
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(
                    unorderedExactSql,
                    "A\t0.0\t\nA\t0.0\t\nB\t2.0\t\n",
                    "A\t0.0\t\nB\t2.0\t\nB\t2.0\t\n"
            ));

            // UNORDERED with non-zero floating-point tolerance: reordered rows within tolerance and out-of-tolerance rejection.
            final String unorderedTolSql = "SELECT k, sum(v) s FROM t GROUP BY k";
            final double sumA = 4.0;
            oracle.compare(
                    unorderedTolSql,
                    "A\t" + sumA + "\t\nB\t0.0\t\nC\tnull\t\n",
                    "C\tnull\t\nB\t-0.0\t\nA\t" + Math.nextUp(sumA) + "\t\n"
            );
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(
                    unorderedTolSql,
                    "A\t4.0\t\nB\t2.0\t\n",
                    "B\t2.0\t\nA\t4.5\t\n"
            ));

            // KEYS: ties within a sort key group over an unordered input may reorder, cross-group swap must fail.
            final String keysSql = "SELECT a.k, a.v FROM t a JOIN t b ON a.k = b.k ORDER BY a.v";
            oracle.compare(
                    keysSql,
                    "A\t1.0\t\nB\t0.0\t\nC\t-0.0\t\nD\t3.0\t\n",
                    "A\t1.0\t\nC\t0.0\t\nB\t-0.0\t\nD\t3.0\t\n"
            );
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(
                    keysSql,
                    "A\t1.0\t\nB\t2.0\t\nC\t2.0\t\n",
                    "B\t2.0\t\nA\t1.0\t\nC\t2.0\t\n"
            ));

            // KEYS with tolerant sort key: rows tying within tolerance may reorder.
            final String keysTolSql = "SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s";
            oracle.compare(
                    keysTolSql,
                    "A\t1.0\t\nB\t2.0\t\nC\t" + Math.nextUp(2.0) + "\t\n",
                    "A\t1.0\t\nC\t" + Math.nextUp(2.0) + "\t\nB\t2.0\t\n"
            );
            Assert.assertThrows(AssertionError.class, () -> oracle.compare(
                    keysTolSql,
                    "A\t1.0\t\nB\t2.0\t\n",
                    "B\t2.0\t\nA\t1.0\t\n"
            ));
        });
    }

    private static void assertPrintedDiffer(PlanOrderOracle oracle, String sql, String expected, String actual) {
        final AssertionError e = Assert.assertThrows(AssertionError.class, () -> oracle.comparePrinted(sql, expected, actual));
        TestUtils.assertContains(e.getMessage(), actual);
    }

    private static void createGroups() throws Exception {
        execute("create table t(k symbol,v double,ts timestamp) timestamp(ts) partition by day bypass wal");
        execute("insert into t values('A',1,1),('B',2,2),('A',3,3),('C',2,4)");
    }
}
