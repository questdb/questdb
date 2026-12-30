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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.ListedSymbolKeyFunction;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class SymbolIndexTest extends AbstractCairoTest {
    @Test
    public void testEqualityValuesAndOperandOrder() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final ObjList<String> predicates = new ObjList<>("s='A'", "'A'=s", "s=null", "s=''", "s=''''", "s=null::CHAR", "s='A'::CHAR");
            final ObjList<String> predicatesRows = new ObjList<>("id\n1\n4\n5\n", "id\n1\n4\n5\n", "id\n3\n", "id\n7\n", "id\n6\n", "id\n3\n", "id\n1\n4\n5\n");
            for (int i = 0; i < predicates.size(); i++) {
                assertIndex(
                        "SELECT id FROM lp_index WHERE " + predicates.getQuick(i),
                        "Index forward scan",
                        "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index",
                        predicatesRows.getQuick(i)
                );
            }
            assertRows("SELECT id FROM lp_index WHERE s='A'", "id\n1\n4\n5\n");
            assertRows("SELECT id FROM lp_index WHERE s=null::CHAR", "id\n3\n");
            assertRows("SELECT id FROM lp_index WHERE s=''''", "id\n6\n");
        });
    }

    @Test
    public void testLargeInListMinusLargeNotInList() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE indexed AS (SELECT ('s' || x)::SYMBOL sym, x FROM long_sequence(10_000)), INDEX(sym)");
            execute("CREATE TABLE plain AS (SELECT ('s' || x)::SYMBOL sym, x FROM long_sequence(10_000))");
            final StringBuilder in = new StringBuilder();
            for (int i = 1; i <= 8_000; i++) {
                in.append(i > 1 ? ", " : "").append("'s").append(i).append('\'');
            }
            final StringBuilder evens = new StringBuilder("'absent'");
            final StringBuilder all = new StringBuilder("'absent'");
            for (int i = 1; i <= 10_000; i++) {
                if (i % 2 == 0) {
                    evens.append(", 's").append(i).append('\'');
                }
                all.append(", 's").append(i).append('\'');
            }
            for (String table : new String[]{"indexed", "plain"}) {
                assertQuery("SELECT count(), sum(x) FROM " + table + " WHERE sym IN (" + in + ") AND sym NOT IN (" + evens + ")")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                4000\t16000000
                                """);
                assertQuery("SELECT count(), sum(x) FROM " + table + " WHERE sym IN (" + in + ") AND sym NOT IN (" + evens + ") AND sym != 's1' AND sym != 's3'")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                3998\t15999996
                                """);
                assertQuery("SELECT count(), sum(x) FROM " + table + " WHERE sym IN (" + in + ") AND sym NOT IN (" + all + ")")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                0\tnull
                                """);
                assertQuery("SELECT x FROM " + table + " WHERE sym IN ('s5', 's1', 's4', 's2', 's3') AND sym NOT IN ('s4', 's9', 's1') ORDER BY x")
                        .returns("""
                                x
                                2
                                3
                                5
                                """);
            }
        });
    }

    @Test
    public void testListedSymbolKeyFunctionReadsItsKey() {
        final CharSequenceHashSet values = new CharSequenceHashSet();
        values.add("A");
        final Function key = new ListedSymbolKeyFunction(StrConstant.newInstance("key"), values);
        TestUtils.assertEquals("key", key.getStrA(null));
        TestUtils.assertEquals("key", key.getStrB(null));
        Assert.assertEquals(3, key.getStrLen(null));
    }

    @Test
    public void testLongExclusionChainAfterInList() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE indexed AS (SELECT ('s' || x)::SYMBOL sym, x FROM long_sequence(200)), INDEX(sym)");
            execute("CREATE TABLE plain AS (SELECT ('s' || x)::SYMBOL sym, x FROM long_sequence(200))");
            final StringBuilder in = new StringBuilder("sym IN (");
            for (int i = 1; i <= 20_000; i++) {
                in.append(i > 1 ? ", " : "").append("'s").append(i).append('\'');
            }
            in.append(')');
            final ObjList<String> notEquals = new ObjList<>();
            final ObjList<String> mixed = new ObjList<>();
            for (int i = 2; i <= 20_000; i += 2) {
                notEquals.add("sym != 's" + i + "'");
                mixed.add(i % 4 == 0 ? "sym NOT IN ('s" + i + "')" : "sym != 's" + i + "'");
            }
            notEquals.add("sym != 'absent'");
            notEquals.add("sym != 's2'");
            final ObjList<String> all = new ObjList<>();
            for (int i = 1; i <= 20_000; i++) {
                all.add(i % 2 == 0 ? "sym != 's" + i + "'" : "sym NOT IN ('s" + i + "')");
            }
            for (String table : new String[]{"indexed", "plain"}) {
                // the extractor reads the IN list last and removes the value of each exclusion conjunct from it
                final String query = "SELECT count(), sum(x) FROM " + table + " WHERE " + in + " AND ";
                assertQuery(query + conjunction(notEquals, 0, notEquals.size()))
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                100\t10000
                                """);
                assertQuery(query + conjunction(mixed, 0, mixed.size()))
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                100\t10000
                                """);
                assertQuery(query + conjunction(all, 0, all.size()))
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count\tsum
                                0\tnull
                                """);
            }
        });
    }

    @Test
    public void testResidualsKeepNativeIndexFiltering() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final ObjList<String> residuals = new ObjList<>("id>1", "length(v)>0", "upper(v)='FOUR'", "true");
            final ObjList<String> residualsRows = new ObjList<>("id\n4\n5\n", "id\n1\n4\n5\n", "id\n4\n", "id\n1\n4\n5\n");
            final String[] shapes = {"SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index"};
            for (int i = 0; i < residuals.size(); i++) {
                assertIndex(
                        "SELECT id FROM lp_index WHERE s='A' AND " + residuals.getQuick(i),
                        "Index forward scan",
                        shapes[i],
                        residualsRows.getQuick(i)
                );
            }
            assertIndexExactPlan("SELECT id FROM lp_index WHERE s='A' AND false", "Empty table", "Empty table\n", "id\n");
            bindVariableService.setBoolean(0, true);
            final String sql = "SELECT id FROM lp_index WHERE s='A' AND $1";
            assertIndex(
                    sql,
                    "Index forward scan",
                    "SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index",
                    """
                            id
                            1
                            4
                            5
                            """
            );
            try (RecordCursorFactory factory = select(sql)) {
                assertRowsOnly(factory, "id\n1\n4\n5\n");
                bindVariableService.setBoolean(0, false);
                assertRowsOnly(factory, "id\n");
                bindVariableService.setBoolean(0, true);
                assertRowsOnly(factory, "id\n1\n4\n5\n");
            }
        });
    }

    @Test
    public void testNoTimestampAndDeletedColumnLayouts() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            execute("CREATE TABLE lp_unordered(unused INT,id INT,s SYMBOL INDEX,v VARCHAR)");
            execute("INSERT INTO lp_unordered SELECT unused,id,s,v FROM lp_index");
            execute("ALTER TABLE lp_unordered DROP COLUMN unused");
            assertIndex(
                    "SELECT id FROM lp_unordered WHERE s='A'",
                    "Index forward scan",
                    "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_unordered",
                    """
                            id
                            1
                            4
                            5
                            """
            );
            assertIndexExactPlan(
                    "SELECT s AS key,id FROM lp_unordered WHERE s='A' AND length(v)>0 ORDER BY id",
                    "Index forward scan",
                    """
                            SelectedRecord
                                Encode sort light
                                  keys: [id]
                                    SelectedRecord
                                        PageFrame
                                            Index forward scan on: s deferred: true
                                              symbolFilter: s='A'
                                              filter: 0<length(v)
                                            Frame forward scan on: lp_unordered
                            """,
                    """
                            key	id
                            A	1
                            A	4
                            A	5
                            """
            );
            assertRows("SELECT id FROM lp_unordered WHERE s='A' AND id>1", "id\n4\n5\n");
        });
    }

    @Test
    public void testIntervalsAndOrderAdvice() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final ObjList<String> orders = new ObjList<>("ts", "ts DESC", "s", "s DESC", "s,ts", "s DESC,ts DESC");
            final ObjList<String> ordersRows = new ObjList<>("id\n1\n4\n5\n", "id\n5\n4\n1\n", "id\n1\n4\n5\n", "id\n1\n4\n5\n", "id\n1\n4\n5\n", "id\n5\n4\n1\n");
            final ObjList<String> ordersRows2 = new ObjList<>("id\n4\n5\n", "id\n5\n4\n", "id\n4\n5\n", "id\n4\n5\n", "id\n4\n5\n", "id\n5\n4\n");
            final String[] shapes3 = {"SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Interval forward scan on: lp_index", "SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index backward scan on: s deferred: true > Interval backward scan on: lp_index", "SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Interval forward scan on: lp_index", "SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Interval forward scan on: lp_index", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Interval forward scan on: lp_index", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index backward scan on: s deferred: true > Interval backward scan on: lp_index"};
            // s='A' pins s, so the rows of A in the order of ts are in the order of (s, ts) and need no sort
            final String[] shapes2 = {"SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index backward scan on: s deferred: true > Frame backward scan on: lp_index", "SelectedRecord > Encode sort light > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > Encode sort light > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index", "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index backward scan on: s deferred: true > Frame backward scan on: lp_index"};
            for (int i = 0; i < orders.size(); i++) {
                assertIndex(
                        "SELECT id FROM lp_index WHERE s='A' ORDER BY " + orders.getQuick(i),
                        "Index ",
                        shapes2[i],
                        ordersRows.getQuick(i)
                );
                assertIndex(
                        "SELECT id FROM lp_index WHERE s='A' AND ts>='2020-01-02T00:00:00.000000Z' AND ts<'2020-01-03T00:00:00.000000Z' ORDER BY " + orders.getQuick(i),
                        "Index ",
                        shapes3[i],
                        ordersRows2.getQuick(i)
                );
            }
            bindVariableService.setTimestamp(0, 1_577_923_200_000_000L);
            assertIndex(
                    "SELECT id FROM lp_index WHERE s='A' AND ts>=$1 ORDER BY ts DESC",
                    "Index backward scan",
                    "SelectedRecord > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index backward scan on: s deferred: true > Interval backward scan on: lp_index",
                    """
                            id
                            5
                            4
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_index WHERE s='A' AND ts>'2020-01-03' AND ts<'2020-01-01'",
                    "Index ",
                    "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Interval forward scan on: lp_index",
                    "id\n"
            );
        });
    }

    @Test
    public void testCandidateSelectionKeepsCountCapacityAndTraversalOrder() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            assertIndex(
                    "SELECT id FROM lp_index WHERE s='A' AND t='Y'",
                    "on: s",
                    "SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index",
                    """
                            id
                            4
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_index WHERE t='Y' AND s='A'",
                    "on: s",
                    "SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index",
                    """
                            id
                            4
                            """
            );
            execute("CREATE TABLE lp_capacity(id INT,s SYMBOL CAPACITY 16 INDEX,t SYMBOL CAPACITY 128 INDEX)");
            execute("INSERT INTO lp_capacity VALUES(1,'A','X'),(2,'B','Y'),(3,'A','Y')");
            assertIndex(
                    "SELECT id FROM lp_capacity WHERE s='A' AND t='X'",
                    "on: t",
                    "SelectedRecord > PageFrame > Index forward scan on: t deferred: true > Frame forward scan on: lp_capacity",
                    """
                            id
                            1
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_capacity WHERE t='X' AND s='A'",
                    "on: t",
                    "SelectedRecord > PageFrame > Index forward scan on: t deferred: true > Frame forward scan on: lp_capacity",
                    """
                            id
                            1
                            """
            );
            execute("CREATE TABLE lp_tie(id INT,s SYMBOL CAPACITY 128 INDEX,t SYMBOL CAPACITY 128 INDEX)");
            execute("INSERT INTO lp_tie VALUES(1,'A','X'),(2,'B','Y'),(3,'A','Y')");
            assertIndex(
                    "SELECT id FROM lp_tie WHERE s='A' AND t='X'",
                    "on: t",
                    "SelectedRecord > PageFrame > Index forward scan on: t deferred: true > Frame forward scan on: lp_tie",
                    """
                            id
                            1
                            """
            );
            assertIndex(
                    "SELECT id FROM lp_tie WHERE t='X' AND s='A'",
                    "on: s",
                    "SelectedRecord > PageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_tie",
                    """
                            id
                            1
                            """
            );
        });
    }

    @Test
    public void testCoveringResidualLimitAndOrder() throws Exception {
        assertMemoryLeak(() -> {
            createRows(true);
            assertIndex(
                    "SELECT id FROM lp_index WHERE s='A'",
                    "CoveringIndex",
                    "SelectedRecord > CoveringIndex on: s with: id",
                    """
                            id
                            1
                            4
                            5
                            """
            );
            final boolean wasParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int previousMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setParallelFilterEnabled(true);
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try {
                final String sql = "SELECT id FROM lp_index WHERE s='A' AND length(v)>0";
                assertIndex(
                        sql,
                        "Async Filter",
                        "SelectedRecord > Async Filter workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                4
                                5
                                """
                );
                assertIndex(
                        sql + " LIMIT 2",
                        "Async Filter",
                        "SelectedRecord > Async Filter workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                4
                                """
                );
                assertIndex(
                        sql + " LIMIT -2",
                        "Async Filter",
                        "SelectedRecord > Async Filter workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                4
                                5
                                """
                );
                assertIndexExactPlan(
                        sql + " ORDER BY ts LIMIT 2",
                        "Async Filter",
                        """
                                SelectedRecord
                                    SelectedRecord
                                        Async Filter workers: 1
                                          limit: 2
                                          filter: 0<length(v)
                                            CoveringIndex on: s with: id, v, ts
                                              filter: s='A'
                                """,
                        """
                                id
                                1
                                4
                                """
                );
                assertIndexExactPlan(
                        sql + " ORDER BY ts DESC LIMIT 2",
                        "Async Top K",
                        """
                                SelectedRecord
                                    SelectedRecord
                                        Async Top K lo: 2 workers: 1
                                          filter: 0<length(v)
                                          keys: [ts desc]
                                            CoveringIndex on: s with: id, v, ts
                                              filter: s='A'
                                """,
                        """
                                id
                                5
                                4
                                """
                );
                assertIndex(
                        sql + " ORDER BY id DESC LIMIT 2",
                        "CoveringIndex",
                        "SelectedRecord > Async Top K lo: 2 workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                5
                                4
                                """
                );
                bindVariableService.setLong(0, 2);
                final String limited = sql + " LIMIT $1";
                assertIndex(
                        limited,
                        "Async Filter",
                        "SelectedRecord > Async Filter workers: 1 > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                4
                                """
                );
                try (RecordCursorFactory factory = select(limited)) {
                    assertRowsOnly(factory, "id\n1\n4\n");
                    bindVariableService.setLong(0, -2);
                    assertRowsOnly(factory, "id\n4\n5\n");
                }
                sqlExecutionContext.setParallelFilterEnabled(false);
                assertIndex(
                        sql,
                        "Filter",
                        "SelectedRecord > Filter filter: 0<length(v) > CoveringIndex on: s with: id, v",
                        """
                                id
                                1
                                4
                                5
                                """
                );
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(wasParallel);
                sqlExecutionContext.setJitMode(previousMode);
            }
        });
    }

    @Test
    public void testCoveringNullColumnTopAndDeferredKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_top(id INT,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO lp_top VALUES(1,'2020-01-01T00:00:01'),(2,'2020-01-01T00:00:02')");
            execute("ALTER TABLE lp_top ADD COLUMN s SYMBOL");
            execute("INSERT INTO lp_top VALUES(3,'2020-01-01T00:00:03','A'),(4,'2020-01-02T00:00:01','A')");
            execute("ALTER TABLE lp_top ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE(id,ts)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            assertCoveringBackup(
                    "SELECT id FROM lp_top WHERE s=null AND id>1",
                    "SelectedRecord > Filter filter: 1<id > CoveringIndex backup: true on: s with: id",
                    """
                            id
                            2
                            """
            );
            bindVariableService.setStr(0, "A");
            final String sql = "SELECT id FROM lp_top WHERE s=$1 AND id>1 LIMIT 2";
            assertCoveringBackup(
                    sql,
                    "Limit value: 2 > SelectedRecord > Filter filter: 1<id > CoveringIndex backup: true on: s with: id",
                    """
                            id
                            3
                            4
                            """
            );
            try (RecordCursorFactory factory = select(sql)) {
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess()
                        .skipRandomAccessProbe().sizeMayVary().returns("id\n3\n4\n");
                bindVariableService.setStr(0, null);
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess()
                        .skipRandomAccessProbe().sizeMayVary().returns("id\n2\n");
                bindVariableService.setStr(0, "missing");
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess()
                        .skipRandomAccessProbe().sizeMayVary().returns("id\n");
            }
        });
    }

    @Test
    public void testRetainedFactoriesSeeRebindingAndNewSymbols() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            bindVariableService.setStr(0, "A");
            final RecordCursorFactory retained;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                retained = compiler.compile("SELECT id FROM lp_index WHERE s=$1 AND id>1", sqlExecutionContext).getRecordCursorFactory();
                try {
                    try (RecordCursorFactory ignored = compiler.compile("SELECT id FROM lp_index WHERE s='B'", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(ignored);
                    }
                    compiler.clear();
                } catch (Throwable th) {
                    retained.close();
                    throw th;
                }
            }
            try (RecordCursorFactory factory = retained) {
                assertRowsOnly(factory, "id\n4\n5\n");
                bindVariableService.setStr(0, null);
                assertRowsOnly(factory, "id\n3\n");
                bindVariableService.setStr(0, "new");
                assertRowsOnly(factory, "id\n");
                execute("INSERT INTO lp_index VALUES(98,8,'new','X','eight','2020-01-03')");
                assertRowsOnly(factory, "id\n8\n");
            }
            final String missing = "SELECT id FROM lp_index WHERE s='later'";
            assertIndex(
                    missing,
                    "deferred: true",
                    "SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index",
                    "id\n"
            );
            try (RecordCursorFactory factory = select(missing)) {
                assertRowsOnly(factory, "id\n");
                execute("INSERT INTO lp_index VALUES(99,9,'later','Y','nine','2020-01-03T00:00:01')");
                assertRowsOnly(factory, "id\n9\n");
            }
        });
    }

    @Test
    public void testEqualityIsTheKeyBesideList() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final String list = "s IN ('A','B')";
            for (String predicate : new String[]{
                    "s=$1 AND (id>1 AND " + list + ")",
                    "s=$1 AND id>1 AND " + list,
                    list + " AND (id>1 AND s=$1)",
                    list + " AND id>1 AND s=$1",
            }) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "A");
                final String sql = "SELECT id FROM lp_index WHERE " + predicate;
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("key filter: s = $1\n", "id > 1", "s IN ('A', 'B')")
                        .assertsPlanContaining("Index forward scan on: s deferred: true\n          symbolFilter: s=$0::string");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertBinds(new ObjList<>(
                                BindVarTuple.ok("first of the list", "id\n4\n5\n", s -> s.setStr(0, "A")),
                                BindVarTuple.ok("second of the list", "id\n2\n", s -> s.setStr(0, "B")),
                                BindVarTuple.ok("not in the list", "id\n", s -> s.setStr(0, "'")),
                                BindVarTuple.ok("unknown", "id\n", s -> s.setStr(0, "C")),
                                BindVarTuple.ok("NULL", "id\n", s -> s.setStr(0, null))
                        ));
                final String latestSql = sql + " LATEST ON ts PARTITION BY s";
                bindVariableService.clear();
                bindVariableService.setStr(0, "A");
                assertQuery(latestSql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Index Scan", "keys: s = $1\n", "order: ts desc")
                        .assertsPlanContaining("Index backward scan on: s\n", "symbolFilter: s=$0::string");
                assertQuery(latestSql)
                        .noLeakCheck()
                        .assertBinds(new ObjList<>(
                                BindVarTuple.ok("first of the list", "id\n5\n", s -> s.setStr(0, "A")),
                                BindVarTuple.ok("not in the list", "id\n", s -> s.setStr(0, "'"))
                        ));
            }
            // the filter keeps the sub-query, whose keys the equality narrows to one
            assertQuery("SELECT id FROM lp_index WHERE s='A' AND (id>1 AND " + list + ')')
                    .noLeakCheck()
                    .withPlanContaining("symbolFilter: s='A'\n          filter: 1<id\n")
                    .withBatchPlanContaining("key filter: s = 'A'\n", "filter: id > 1\n")
                    .returns("id\n4\n5\n");
            for (String predicate : new String[]{"s='A' AND s IN (SELECT s FROM lp_index WHERE id<3)", "s IN (SELECT s FROM lp_index WHERE id<3) AND s='A'"}) {
                assertQuery("SELECT id FROM lp_index WHERE " + predicate)
                        .noLeakCheck()
                        .withPlanContaining("symbolFilter: s='A'\n")
                        .withPlanNotContaining("FilterOnSubQuery")
                        .withBatchPlanContaining("key filter: s = 'A'\n")
                        .returns("id\n1\n4\n5\n");
                assertQuery("SELECT id FROM lp_index WHERE " + predicate + " LATEST ON ts PARTITION BY s")
                        .noLeakCheck()
                        .withPlanContaining("Index backward scan on: s\n", "symbolFilter: s='A'\n")
                        .withBatchPlanContaining("Index Scan", "keys: s = 'A'\n", "order: ts desc")
                        .returns("id\n5\n");
            }
            assertQuery("SELECT id FROM lp_index WHERE s='A' AND t IN (SELECT t FROM lp_index WHERE id<3)")
                    .noLeakCheck()
                    .withPlanContaining("symbolFilter: s='A'\n")
                    .withBatchPlanContaining("key filter: s = 'A'\n")
                    .returns("id\n1\n4\n");
            // without an equality, the sub-query is the key
            assertQuery("SELECT id FROM lp_index WHERE s IN (SELECT s FROM lp_index WHERE id<3) AND id>1")
                    .noLeakCheck()
                    .withPlanContaining("FilterOnSubQuery")
                    .withBatchPlanContaining("keys: s IN (subquery #1)")
                    .returns("id\n2\n4\n5\n");
            assertQuery("SELECT id FROM lp_index WHERE s IN (SELECT s FROM lp_index WHERE id<3) LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\n2\n5\n");
            assertQuery("SELECT id FROM lp_index WHERE s='A' AND s='A'::CHAR AND id>1")
                    .noLeakCheck()
                    .withPlanContaining("symbolFilter: s='A'\n          filter: 1<id\n")
                    .withBatchPlanContaining("Index Scan", "keys: s = 'A'\n", "filter: id > 1\n")
                    .returns("id\n4\n5\n");
            assertQuery("SELECT id FROM lp_index WHERE s='A' AND s='B'")
                    .noLeakCheck()
                    .withPlanContaining("Empty table")
                    .withBatchPlanContaining("Empty Scan")
                    .returns("id\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "A");
            assertQuery("SELECT id FROM lp_index WHERE s='A' AND s=$1")
                    .noLeakCheck()
                    .assertBinds(new ObjList<>(
                            BindVarTuple.ok("same key", "id\n1\n4\n5\n", s -> s.setStr(0, "A")),
                            BindVarTuple.ok("another key", "id\n", s -> s.setStr(0, "B"))
                    ));
            assertQuery("SELECT id FROM lp_index WHERE s='A' AND s IN (SELECT s FROM lp_index WHERE id=2)")
                    .noLeakCheck()
                    .returns("id\n");
            bindVariableService.clear();
            bindVariableService.setStr(0, "A");
            final String boundSql = "SELECT id FROM lp_index WHERE s IN (SELECT s FROM lp_index WHERE id<3) AND s=$1";
            assertQuery(boundSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("key filter: s = $1\n", "filter: s IN (subquery #1)\n")
                    .assertsPlanContaining("symbolFilter: s=$0::string\n");
            assertQuery(boundSql)
                    .noLeakCheck()
                    .assertBinds(new ObjList<>(
                            BindVarTuple.ok("in the sub-query", "id\n1\n4\n5\n", s -> s.setStr(0, "A")),
                            BindVarTuple.ok("not in the sub-query", "id\n", s -> s.setStr(0, "'")),
                            BindVarTuple.ok("NULL", "id\n", s -> s.setStr(0, null))
                    ));
        });
    }

    @Test
    public void testBoundKeyOutsideListReadsNoRows() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isCovering : new boolean[]{false, true}) {
                createRows(isCovering);
                execute("INSERT INTO lp_index VALUES (98,8,'42','Z','eight','2020-01-02T00:00:05')");
                final String list = "s=$1 AND s IN ('A','B')";
                assertRowsReadOfKey(list, "A", "id\n1\n4\n5\n", "id\n5\n");
                assertRowsReadOfKey(list, "B", "id\n2\n", "id\n2\n");
                assertRowsReadOfKey(list, "'", "id\n", "id\n");
                assertRowsReadOfKey(list, "", "id\n", "id\n");
                assertRowsReadOfKey(list, "missing", "id\n", "id\n");
                assertRowsReadOfKey(list, null, "id\n", "id\n");
                final String nullList = "s IN (NULL,'B') AND s=$1";
                assertRowsReadOfKey(nullList, null, "id\n3\n", "id\n3\n");
                assertRowsReadOfKey(nullList, "", "id\n", "id\n");
                assertRowsReadOfKey(nullList, "A", "id\n", "id\n");
                final String charList = "s=$1 AND s IN ('A'::CHAR,'''')";
                assertRowsReadOfKey(charList, "A", "id\n1\n4\n5\n", "id\n5\n");
                assertRowsReadOfKey(charList, "'", "id\n6\n", "id\n6\n");
                assertRowsReadOfKey(charList, "B", "id\n", "id\n");
                final String twoLists = "s IN ('A','B') AND s=$1 AND s IN ('B','''')";
                assertRowsReadOfKey(twoLists, "B", "id\n2\n", "id\n2\n");
                assertRowsReadOfKey(twoLists, "A", "id\n", "id\n");
                assertRowsReadOfKey(twoLists, "'", "id\n", "id\n");
                assertRowsReadOfKey(twoLists, null, "id\n", "id\n");
                // neither an exclusion nor a list of another column holds the values of the key
                assertRowsReadOfKey("s=$1 AND s NOT IN ('B','42')", "A", "id\n1\n4\n5\n", "id\n5\n");
                assertRowsReadOfKey("s=$1 AND t IN ('X','Y')", "A", "id\n1\n4\n", "id\n4\n");
                assertRowsReadOfKey("s=$1 AND s IN ('A','B') AND t IN ('X','Y')", "'", "id\n", "id\n");
                final String numbers = "s=$1 AND s IN ('42','B')";
                assertRowsReadOfKey(numbers, 42L, "id\n8\n", "id\n8\n");
                assertRowsReadOfKey(numbers, 43L, "id\n", "id\n");
                assertRowsReadOfKey("s=$1 AND s IN ('43','B')", 42L, "id\n", "id\n");
                execute("DROP TABLE lp_index");
            }
        });
    }

    @Test
    public void testFilterAndLimitBoundariesRemainObservable() throws Exception {
        assertMemoryLeak(() -> {
            createRows(false);
            final String sql = "SELECT id FROM (SELECT id,s FROM lp_index LIMIT 3) WHERE s='A'";
            assertIndex(
                    sql,
                    "Limit",
                    "SelectedRecord > Filter filter: s='A' > Limit value: 3 > PageFrame > Row forward scan > Frame forward scan on: lp_index",
                    """
                            id
                            1
                            """
            );
            assertIndex(
                    "SELECT id FROM (SELECT id,s FROM lp_index WHERE s='A' LIMIT 2) WHERE id>1",
                    "Limit",
                    "Filter filter: 1<id > Limit value: 2 > SelectedRecord > DeferredSingleSymbolFilterPageFrame > Index forward scan on: s deferred: true > Frame forward scan on: lp_index",
                    """
                            id
                            4
                            """
            );
        });
    }

    @Test
    public void testLongExclusionChainKeepsIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTelemetry();
            final StringBuilder sql = new StringBuilder("SELECT * FROM telemetry WHERE s != 'ex0'");
            for (int i = 1; i < 2_048; i++) {
                sql.append(" AND s != 'ex").append(i).append('\'');
            }
            sql.append(" AND s != 'b'::VARCHAR");
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining("FilterOnExcludedValues")
                    .withBatchPlanContaining("Index Scan", "keys: s NOT IN ('ex0',")
                    .inferTimestamp()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            	3	2020-01-01T02:00:00.000000Z
                            é	4	2020-01-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testGroupByReadsExcludedKeysInTableOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT ('k' || (x % 5))::SYMBOL s, x v, x::TIMESTAMP ts FROM long_sequence(1_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(64, 64);
            assertQuery("SELECT s, count(), sum(v) FROM t WHERE s NOT IN ('k0', 'k2', 'k4') AND v > 10 GROUP BY s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            GroupBy vectorized: false
                              keys: [s]
                              values: [count(*),sum(v)]
                                FilterOnExcludedValues
                                  symbolFilter: s not in ['k0','k2','k4']
                                    Table-order scan
                                      filter: 10<v
                                        Index forward scan on: s
                                          filter: s=1
                                        Index forward scan on: s
                                          filter: s=3
                                    Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Frame Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [s]
                                  values: [count(), sum(v)]
                              1 - key filter: s NOT IN ('k0', 'k2', 'k4')
                                  filter: v > 10
                                  selectivity: at least 200 of 1000 sampled rows, threshold 1/20
                            """)
                    .returns("""
                            s\tcount\tsum
                            k3\t198\t100089
                            k1\t198\t99693
                            """);
            assertQuery("SELECT s, count(), sum(v) FROM t WHERE s NOT IN ('k0', 'k2', 'k4') AND v > 10")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Table-order scan")
                    .withBatchPlanContaining("Group By", "Frame Scan", "key filter: s NOT IN ('k0', 'k2', 'k4')", "filter: v > 10", "selectivity:")
                    .returns("""
                            s\tcount\tsum
                            k3\t198\t100089
                            k1\t198\t99693
                            """);
            assertQuery("SELECT count(), sum(v) FROM t WHERE s NOT IN ('k0', 'k2', 'k4') AND v > 10")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlanContaining("FilterOnExcludedValues symbolOrder: desc", "Cursor-order scan")
                    .withBatchPlanContaining("Group By", "Frame Scan", "key filter: s NOT IN ('k0', 'k2', 'k4')", "filter: v > 10", "selectivity:")
                    .returns("""
                            count\tsum
                            396\t199782
                            """);
            assertQuery("SELECT DISTINCT s FROM t WHERE s NOT IN ('k0', 'k2')")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Table-order scan")
                    .withBatchPlanContaining("Group By", "Frame Scan", "filter: s NOT IN ('k0', 'k2')", "selectivity:")
                    .returns("""
                            s
                            k3
                            k4
                            k1
                            """);
        });
    }

    @Test
    public void testVarcharConstantKeysUseIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTelemetry();
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s = 'device_42'::VARCHAR",
                    """
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: s deferred: true
                                  filter: s='device_42'
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s = 'device_42'
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s = null::VARCHAR",
                    """
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: s deferred: true
                                  filter: s=null
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s = null
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            	3	2020-01-01T02:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s = 'é'::VARCHAR",
                    """
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: s deferred: true
                                  filter: s='é'
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s = 'é'
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            é	4	2020-01-01T03:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s != 'device_42'::VARCHAR",
                    """
                            FilterOnExcludedValues
                              symbolFilter: s not in ['device_42']
                                Table-order scan
                                    Index forward scan on: s
                                      filter: s=2
                                    Index forward scan on: s
                                      filter: s=3
                                    Index forward scan on: s
                                      filter: s=0
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s != 'device_42'
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Frame Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - filter: s != 'device_42'
                                  selectivity: at least 1 of 4 sampled rows, threshold 1/20
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            b	2	2020-01-01T01:00:00.000000Z
                            	3	2020-01-01T02:00:00.000000Z
                            é	4	2020-01-01T03:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s IN ('device_42'::VARCHAR, 'é'::VARCHAR)",
                    """
                            FilterOnValues
                                Table-order scan
                                    Index forward scan on: s deferred: true
                                      filter: s='é'
                                    Index forward scan on: s deferred: true
                                      filter: s='device_42'
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s IN ('device_42', 'é')
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Frame Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - filter: s IN ('device_42', 'é')
                                  selectivity: at least 1 of 4 sampled rows, threshold 1/20
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            é	4	2020-01-01T03:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s NOT IN ('device_42'::VARCHAR, null::VARCHAR)",
                    """
                            FilterOnExcludedValues
                              symbolFilter: s not in ['device_42',null]
                                Table-order scan
                                    Index forward scan on: s
                                      filter: s=2
                                    Index forward scan on: s
                                      filter: s=3
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s NOT IN ('device_42', null)
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Frame Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - filter: s NOT IN ('device_42', null)
                                  selectivity: at least 1 of 4 sampled rows, threshold 1/20
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            b	2	2020-01-01T01:00:00.000000Z
                            é	4	2020-01-01T03:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s IN ('device_42'::VARCHAR, 'b') AND s != 'b'::VARCHAR",
                    """
                            DeferredSingleSymbolFilterPageFrame
                                Index forward scan on: s deferred: true
                                  filter: s='device_42'
                                Frame forward scan on: telemetry
                            """,
                    """
                            -----------------------------------------
                            | Id | Operation  | Table     | Workers |
                            -----------------------------------------
                            |* 0 | Index Scan | telemetry |       1 |
                            -----------------------------------------
                            
                              0 - keys: s = 'device_42'
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s = 'device_42'::VARCHAR LATEST ON ts PARTITION BY s",
                    """
                            PageFrame
                                Index backward scan on: s deferred: true
                                  filter: s='device_42'
                                Frame backward scan on: telemetry
                            """,
                    """
                            -------------------------------------------
                            | Id | Operation    | Table     | Workers |
                            -------------------------------------------
                            |  0 | Latest By    |           |       1 |
                            |* 1 | └─Index Scan | telemetry |       1 |
                            -------------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts
                              1 - keys: s = 'device_42'
                                  order: ts desc
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s IN ('device_42'::VARCHAR, 'é'::VARCHAR) LATEST ON ts PARTITION BY s",
                    """
                            Index backward scan on: s
                              symbolFilter: s in ['device_42','é']
                                Frame backward scan on: telemetry
                            """,
                    """
                            -------------------------------------------
                            | Id | Operation    | Table     | Workers |
                            -------------------------------------------
                            |  0 | Latest By    |           |       1 |
                            |* 1 | └─Index Scan | telemetry |       1 |
                            -------------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts
                              1 - keys: s IN ('device_42', 'é')
                                  order: ts desc
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            é	4	2020-01-01T03:00:00.000000Z
                            """
            );
            assertTelemetry(
                    "SELECT * FROM telemetry WHERE s NOT IN ('b'::VARCHAR, null::VARCHAR) LATEST ON ts PARTITION BY s",
                    """
                            LatestByDeferredListValuesFiltered
                              excludedSymbols: ['b',null]
                                Frame backward scan on: telemetry
                            """,
                    """
                            -------------------------------------------
                            | Id | Operation    | Table     | Workers |
                            -------------------------------------------
                            |* 0 | Latest By    |           |       1 |
                            |  1 | └─Table Scan | telemetry |       1 |
                            -------------------------------------------
                            
                              0 - keys: [s]
                                  timestamp: ts
                                  filter: s NOT IN ('b', null)
                              1 - order: ts desc
                            
                            Note
                              - output ordered by ts
                            """,
                    """
                            s	v	ts
                            device_42	1	2020-01-01T00:00:00.000000Z
                            é	4	2020-01-01T03:00:00.000000Z
                            """
            );
        });
    }

    // a balanced AND tree of the conjuncts lo to hi, whose depth grows with the logarithm of their count
    private static String conjunction(ObjList<String> conjuncts, int lo, int hi) {
        if (hi - lo == 1) {
            return conjuncts.getQuick(lo);
        }
        final int mid = (lo + hi) >>> 1;
        return "(" + conjunction(conjuncts, lo, mid) + " AND " + conjunction(conjuncts, mid, hi) + ")";
    }

    private void assertTelemetry(String varcharSql, String plan, String batchPlan, String expected) throws Exception {
        assertTelemetry(varcharSql, plan, batchPlan, batchPlan, expected);
    }

    private void assertTelemetry(String varcharSql, String plan, String varcharBatchPlan, String plainBatchPlan, String expected) throws Exception {
        assertTelemetryPlan(varcharSql, plan, varcharBatchPlan, expected);
        assertTelemetryPlan(varcharSql.replace("::VARCHAR", ""), plan, plainBatchPlan, expected);
    }

    private void assertTelemetryPlan(String sql, String plan, String batchPlan, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .withPlan(plan)
                .withBatchPlan(batchPlan)
                .inferTimestamp()
                .inferRandomAccess()
                .sizeMayVary()
                .returns(expected);
    }

    private void createTelemetry() throws SqlException {
        execute("CREATE TABLE telemetry(s SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO telemetry VALUES
                ('device_42',1,'2020-01-01'),
                ('b',2,'2020-01-01T01'),
                (null,3,'2020-01-01T02'),
                ('é',4,'2020-01-01T03')
                """);
    }

    private void assertIndex(String sql, String specialization, String shape, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            final TextPlanSink sink = new TextPlanSink();
            sink.of(factory, sqlExecutionContext);
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH uses Index Scan (with keys/covering index) or adaptive Frame Scan (with selectivity:) instead of LEGACY DeferredSingleSymbolFilterPageFrame/CoveringIndex.
                assertBatchIndexPlan(sql, sink.getSink().toString(), specialization, shape);
            } else {
                TestUtils.assertContains(sink.getSink(), specialization);
                TestUtils.assertEquals(shape, PlanShape.of(factory, sqlExecutionContext));
            }
            assertRowsOnly(factory, expected);
        }
    }

    private void assertIndexExactPlan(String sql, String specialization, String plan, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            final TextPlanSink sink = new TextPlanSink();
            sink.of(factory, sqlExecutionContext);
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH uses Empty Scan / Index Scan / Frame Scan / Top K / Sort instead of LEGACY plan factory names.
                assertBatchIndexPlan(sql, sink.getSink().toString(), specialization, plan);
            } else {
                TestUtils.assertContains(sink.getSink(), specialization);
                TestUtils.assertEquals(plan, planText(factory));
            }
            assertRowsOnly(factory, expected);
        }
    }

    private static void assertBatchIndexPlan(String sql, String plan, String specialization, String legacyReference) {
        if ("Empty table".equals(specialization) || legacyReference.contains("Empty table")) {
            TestUtils.assertContains(plan, "Empty Scan");
            return;
        }
        final String indexCol;
        if (specialization.startsWith("on: ")) {
            indexCol = specialization.substring("on: ".length());
        } else if (legacyReference.contains("on: t")) {
            indexCol = "t";
        } else {
            indexCol = "s";
        }
        final boolean isNonIndexScan = !legacyReference.contains("CoveringIndex")
                && (legacyReference.contains("FilterOnExcludedValues")
                || legacyReference.contains("Async Filter")
                || ("Limit".equals(specialization) && !legacyReference.contains("Index ")));
        if (legacyReference.contains("CoveringIndex")) {
            TestUtils.assertContains(plan, "Index Scan");
            TestUtils.assertContains(plan, "covering index: " + indexCol);
        } else if (isNonIndexScan) {
            // BATCH uses Index Scan for some excluded-value predicates (e.g. s NOT IN (...)) and Table Scan for others.
            if (plan.contains("Index Scan")) {
                TestUtils.assertContains(plan, "keys: " + indexCol);
            } else {
                TestUtils.assertContains(plan, "Table Scan");
                TestUtils.assertContains(plan, "filter: " + indexCol + " ");
            }
        } else if (plan.contains("Index Scan")) {
            TestUtils.assertContains(plan, "keys: " + indexCol);
        } else if (plan.contains("Empty Scan")) {
            // Contradictory timestamp bounds (e.g., ts > '2020-01-03' AND ts < '2020-01-01') collapse to Empty Scan in BATCH.
            Assert.assertTrue(plan, legacyReference.contains("Interval"));
        } else {
            TestUtils.assertContains(plan, "Frame Scan");
            TestUtils.assertContains(plan, "selectivity:");
            Assert.assertTrue(
                    "expected index column '" + indexCol + "' in Frame Scan filter/key filter:\n" + plan,
                    plan.contains("filter: " + indexCol + " ")
                            || plan.contains("key filter: " + indexCol + " ")
                            || plan.contains("AND " + indexCol + " ")
                            || plan.contains("keys: " + indexCol)
            );
        }
        if ("Limit".equals(specialization)) {
            TestUtils.assertContains(plan, "Limit");
        }
        if (legacyReference.contains("Async Top K")) {
            // BATCH streams backward ts-ordered Index Scan directly into Limit without a Top K heap when ORDER BY ts DESC.
            Assert.assertTrue(
                    "expected Top K or ts-ordered Limit in BATCH plan:\n" + plan,
                    plan.contains("Top K") || (plan.contains("Limit") && plan.contains("order: ts desc"))
            );
        } else if (legacyReference.contains("Encode sort") && sql.contains("ORDER BY id")) {
            // BATCH elides Sort for ts/pinned-key orders and fuses ORDER BY id ... LIMIT into Top K.
            Assert.assertTrue(
                    "expected Sort or Top K in BATCH plan:\n" + plan,
                    plan.contains("Sort") || plan.contains("Top K")
            );
        }
        if (legacyReference.contains("backward scan") && !plan.contains("Empty Scan")) {
            Assert.assertTrue(
                    "expected backward order in BATCH plan:\n" + plan,
                    plan.contains("order: ts desc")
                            || plan.contains("order: " + indexCol + ", ts desc")
                            || plan.contains("order: " + indexCol + " desc, ts desc")
            );
        }
    }

    private void assertRows(String sql, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            assertRowsOnly(factory, expected);
        }
    }

    private void assertCoveringBackup(String sql, String shape, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // BATCH reports covering index usage via `covering index: s` rather than LEGACY's `CoveringIndex backup: true`.
                final TextPlanSink sink = new TextPlanSink();
                sink.of(factory, sqlExecutionContext);
                TestUtils.assertContains(sink.getSink(), "covering index: s");
            } else {
                TestUtils.assertEquals(shape, PlanShape.of(factory, sqlExecutionContext));
            }
        }
        assertQuery(sql)
                .noLeakCheck()
                .withPlanContaining("backup: true")
                .withBatchPlanContaining("Index Scan", "covering index: s", "filter: id > 1")
                .inferTimestamp()
                .noRandomAccess()
                .skipRandomAccessProbe()
                .sizeMayVary()
                .returns(expected);
    }

    /**
     * Asserts the rows that the predicate keeps when {@code $1} is the key, those of its LATEST ON, and that a query
     * without rows reads none, as its first conjunct counts them.
     */
    private void assertRowsReadOfKey(String predicate, Object key, String expected, String expectedLatest) throws Exception {
        final String sql = "SELECT id FROM lp_index WHERE test_latched_counter() AND " + predicate;
        for (String query : new String[]{sql, sql + " LATEST ON ts PARTITION BY s"}) {
            bindVariableService.clear();
            if (key instanceof Long value) {
                bindVariableService.setLong(0, value);
            } else {
                bindVariableService.setStr(0, (CharSequence) key);
            }
            TestLatchedCounterFunctionFactory.reset(null);
            try (RecordCursorFactory factory = select(query)) {
                assertRowsOnly(factory, query.equals(sql) ? expected : expectedLatest);
            }
            final int count = TestLatchedCounterFunctionFactory.getCount();
            Assert.assertTrue(query + ", key=" + key + ", rows read=" + count, expected.equals("id\n") == (count == 0));
        }
    }

    private void createRows(boolean isCovering) throws SqlException {
        execute("CREATE TABLE lp_index(unused INT,id INT,s SYMBOL" + (isCovering ? "" : " INDEX")
                + ",t SYMBOL INDEX,v VARCHAR,ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("""
                INSERT INTO lp_index VALUES
                (91,1,'A','X','one','2020-01-01T23:59:58'),
                (92,2,'B','Y','two','2020-01-01T23:59:59'),
                (93,3,null,'X','three','2020-01-02T00:00:00'),
                (94,4,'A','Y','four','2020-01-02T00:00:01'),
                (95,5,'A','Z','five','2020-01-02T00:00:02'),
                (96,6,'''','Z','six','2020-01-02T00:00:03'),
                (97,7,'','X','seven','2020-01-02T00:00:04')
                """);
        if (isCovering) {
            execute("ALTER TABLE lp_index ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE(id,v,ts)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
        }
    }
}
