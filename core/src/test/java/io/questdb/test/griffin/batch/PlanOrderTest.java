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

import io.questdb.griffin.QueryEngine;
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

    private static void createGroups() throws Exception {
        execute("create table t(k symbol,v double,ts timestamp) timestamp(ts) partition by day bypass wal");
        execute("insert into t values('A',1,1),('B',2,2),('A',3,3),('C',2,4)");
    }
}
