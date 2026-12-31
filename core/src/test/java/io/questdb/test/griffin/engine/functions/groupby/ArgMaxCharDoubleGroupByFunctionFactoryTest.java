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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.PropertyKey;
import io.questdb.mp.WorkerPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * Tests for arg_max(char, double) - returns char value at max double key.
 */
public class ArgMaxCharDoubleGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testArgMaxAllNull() throws Exception {
        execute("create table tab (value char, key double)");
        execute("insert into tab values (null, null)");
        execute("insert into tab values (null, null)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxEmptyTable() throws Exception {
        execute("create table tab (value char, key double)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxMixedNullValueAndNullKey() throws Exception {
        execute("create table tab (value char, key double)");
        execute("insert into tab values (null, 5.0)");
        execute("insert into tab values ('X', null)");
        execute("insert into tab values ('Y', 3.0)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxParallelAllNullKeys() throws Exception {
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, cast(null as double) key from long_sequence(100000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "select sym, arg_max(value, key) from tab group by sym order by sym";
                assertQuery(sql)
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .returns("sym\targ_max\nA\t\nB\t\nC\t\nD\t\nE\t\n");
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelChunky() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, rnd_double() key from long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "select sym, arg_max(value, key) from tab group by sym order by sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelMergeNullDestValidSrc() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, case when x <= 10_000 then cast(null as double) else rnd_double() end key from long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "select sym, arg_max(value, key) from tab group by sym order by sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelWithNullKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, case when x % 2 = 0 then cast(null as double) else rnd_double() end key from long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "select sym, arg_max(value, key) from tab group by sym order by sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxSimple() throws Exception {
        execute("create table tab (value char, key double)");
        execute("insert into tab values ('X', 1.0)");
        execute("insert into tab values ('Y', 3.0)");
        execute("insert into tab values ('Z', 2.0)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\nY\n");
    }

    @Test
    public void testArgMaxTieBreaking() throws Exception {
        execute("create table tab (value char, key double)");
        execute("insert into tab values ('X', 3.0)");
        execute("insert into tab values ('Y', 3.0)");
        execute("insert into tab values ('Z', 1.0)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\nX\n");
    }

    @Test
    public void testArgMaxWithGroupBy() throws Exception {
        execute("create table tab (sym symbol, value char, key double)");
        execute("insert into tab values ('A', 'X', 1.0)");
        execute("insert into tab values ('A', 'Y', 3.0)");
        execute("insert into tab values ('B', 'P', 5.0)");
        execute("insert into tab values ('B', 'Q', 4.0)");
        assertQuery("select sym, arg_max(value, key) from tab order by sym")
                .noLeakCheck()
                .expectSize()
                .returns("sym\targ_max\nA\tY\nB\tP\n");
    }

    @Test
    public void testArgMaxWithNullKey() throws Exception {
        execute("create table tab (value char, key double)");
        execute("insert into tab values ('X', null)");
        execute("insert into tab values ('Y', 3.0)");
        execute("insert into tab values ('Z', 2.0)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\nY\n");
    }

    @Test
    public void testArgMaxWithNullValue() throws Exception {
        execute("create table tab (value char, key double)");
        execute("insert into tab values (null, 5.0)");
        execute("insert into tab values ('Y', 3.0)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }
}
