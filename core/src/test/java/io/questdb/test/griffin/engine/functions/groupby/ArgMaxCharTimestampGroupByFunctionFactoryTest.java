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
 * Tests for arg_max(char, timestamp) - returns char value at max timestamp key.
 */
public class ArgMaxCharTimestampGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testArgMaxAllNull() throws Exception {
        execute("create table tab (value char, key timestamp)");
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
        execute("create table tab (value char, key timestamp)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxMixedNullValueAndNullKey() throws Exception {
        execute("create table tab (value char, key timestamp)");
        execute("insert into tab values (null, '2023-01-05T00:00:00.000000Z')");
        execute("insert into tab values ('X', null)");
        execute("insert into tab values ('Y', '2023-01-03T00:00:00.000000Z')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxParallelAllNullKeys() throws Exception {
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, cast(null as timestamp) key from long_sequence(100000))");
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
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, timestamp_sequence(0, 1000) key from long_sequence(20_000))");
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
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, case when x <= 10_000 then cast(null as timestamp) else timestamp_sequence(0, 1000) end key from long_sequence(20_000))");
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
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, rnd_char() value, case when x % 2 = 0 then cast(null as timestamp) else timestamp_sequence(0, 1000) end key from long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "select sym, arg_max(value, key) from tab group by sym order by sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxSimple() throws Exception {
        execute("create table tab (value char, key timestamp)");
        execute("insert into tab values ('X', '2023-01-01T00:00:00.000000Z')");
        execute("insert into tab values ('Y', '2023-01-03T00:00:00.000000Z')");
        execute("insert into tab values ('Z', '2023-01-02T00:00:00.000000Z')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\nY\n");
    }

    @Test
    public void testArgMaxTieBreaking() throws Exception {
        execute("create table tab (value char, key timestamp)");
        execute("insert into tab values ('X', '2023-01-03T00:00:00.000000Z')");
        execute("insert into tab values ('Y', '2023-01-03T00:00:00.000000Z')");
        execute("insert into tab values ('Z', '2023-01-01T00:00:00.000000Z')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\nX\n");
    }

    @Test
    public void testArgMaxWithGroupBy() throws Exception {
        execute("create table tab (sym symbol, value char, key timestamp)");
        execute("insert into tab values ('A', 'X', '2023-01-01T00:00:00.000000Z')");
        execute("insert into tab values ('A', 'Y', '2023-01-03T00:00:00.000000Z')");
        execute("insert into tab values ('B', 'P', '2023-01-05T00:00:00.000000Z')");
        execute("insert into tab values ('B', 'Q', '2023-01-04T00:00:00.000000Z')");
        assertQuery("select sym, arg_max(value, key) from tab order by sym")
                .noLeakCheck()
                .expectSize()
                .returns("sym\targ_max\nA\tY\nB\tP\n");
    }

    @Test
    public void testArgMaxWithNullKey() throws Exception {
        execute("create table tab (value char, key timestamp)");
        execute("insert into tab values ('X', null)");
        execute("insert into tab values ('Y', '2023-01-03T00:00:00.000000Z')");
        execute("insert into tab values ('Z', '2023-01-02T00:00:00.000000Z')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\nY\n");
    }

    @Test
    public void testArgMaxWithNullValue() throws Exception {
        execute("create table tab (value char, key timestamp)");
        execute("insert into tab values (null, '2023-01-05T00:00:00.000000Z')");
        execute("insert into tab values ('Y', '2023-01-03T00:00:00.000000Z')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }
}
