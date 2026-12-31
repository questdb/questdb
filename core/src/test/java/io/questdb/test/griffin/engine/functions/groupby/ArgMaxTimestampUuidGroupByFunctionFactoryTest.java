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
 * Tests for arg_max(timestamp, uuid) - returns timestamp value at max uuid key.
 */
public class ArgMaxTimestampUuidGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testArgMaxAllNull() throws Exception {
        execute("create table tab (value timestamp, key uuid)");
        execute("insert into tab values (null, null)");
        execute("insert into tab values (null, null)");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxParallelAllNullKeys() throws Exception {
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, timestamp_sequence(0, 1000) value, cast(null as uuid) key from long_sequence(100000))");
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
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, timestamp_sequence(0, 1000) value, rnd_uuid4() key from long_sequence(20_000))");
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
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, timestamp_sequence(0, 1000) value, case when x <= 10_000 then cast(null as uuid) else rnd_uuid4() end key from long_sequence(20_000))");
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
        execute("create table tab as (select rnd_symbol('A','B','C','D','E') sym, timestamp_sequence(0, 1000) value, case when x % 2 = 0 then cast(null as uuid) else rnd_uuid4() end key from long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "select sym, arg_max(value, key) from tab group by sym order by sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxIntValueConvertsToTimestamp() throws Exception {
        execute("create table tab (value int, key uuid)");
        execute("""
                insert into tab values
                (1, '11111111-1111-1111-1111-111111111111'),
                (3, '33333333-3333-3333-3333-333333333333'),
                (2, '22222222-2222-2222-2222-222222222222')
                """);
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        arg_max
                        1970-01-01T00:00:00.000003Z
                        """);
    }

    @Test
    public void testArgMaxSimple() throws Exception {
        execute("create table tab (value timestamp, key uuid)");
        execute("insert into tab values ('2023-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111')");
        execute("insert into tab values ('2023-01-03T00:00:00.000000Z', 'ffffffff-ffff-ffff-ffff-ffffffffffff')");
        execute("insert into tab values ('2023-01-02T00:00:00.000000Z', '22222222-2222-2222-2222-222222222222')");
        // ffffffff-ffff-ffff-ffff-ffffffffffff is max uuid
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n2023-01-03T00:00:00.000000Z\n");
    }

    @Test
    public void testArgMaxWithGroupBy() throws Exception {
        execute("create table tab (sym symbol, value timestamp, key uuid)");
        execute("insert into tab values ('A', '2023-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111')");
        execute("insert into tab values ('A', '2023-01-03T00:00:00.000000Z', 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')");
        execute("insert into tab values ('B', '2023-01-05T00:00:00.000000Z', 'ffffffff-ffff-ffff-ffff-ffffffffffff')");
        execute("insert into tab values ('B', '2023-01-04T00:00:00.000000Z', '22222222-2222-2222-2222-222222222222')");
        assertQuery("select sym, arg_max(value, key) from tab order by sym")
                .noLeakCheck()
                .expectSize()
                .returns("sym\targ_max\nA\t2023-01-03T00:00:00.000000Z\nB\t2023-01-05T00:00:00.000000Z\n");
    }

    @Test
    public void testArgMaxWithNullKey() throws Exception {
        execute("create table tab (value timestamp, key uuid)");
        execute("insert into tab values ('2023-01-01T00:00:00.000000Z', null)");
        execute("insert into tab values ('2023-01-03T00:00:00.000000Z', 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')");
        execute("insert into tab values ('2023-01-02T00:00:00.000000Z', '22222222-2222-2222-2222-222222222222')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n2023-01-03T00:00:00.000000Z\n");
    }

    @Test
    public void testArgMaxWithNullValue() throws Exception {
        execute("create table tab (value timestamp, key uuid)");
        execute("insert into tab values (null, 'ffffffff-ffff-ffff-ffff-ffffffffffff')");
        execute("insert into tab values ('2023-01-03T00:00:00.000000Z', '22222222-2222-2222-2222-222222222222')");
        assertQuery("select arg_max(value, key) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxNanoTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (value timestamp_ns, key uuid)");
            execute("""
                    INSERT INTO tab VALUES
                    ('2023-01-01T00:00:00.123456789Z', '11111111-1111-1111-1111-111111111111'),
                    ('2023-01-03T12:34:56.987654321Z', 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
                    ('2023-01-02T05:43:21.111222333Z', '22222222-2222-2222-2222-222222222222')""");
            // ffffffff-... is max
            assertQuery("select arg_max(value, key) from tab")
                    .noLeakCheck()
                    .ddl(null)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            arg_max
                            2023-01-03T12:34:56.987654321Z
                            """);
        });
    }

    @Test
    public void testArgMaxNanoTimestampReturnsNanoType() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (value timestamp_ns, key uuid)");
            execute("INSERT INTO tab VALUES ('2024-06-15T10:00:00.123456789Z', '11111111-1111-1111-1111-111111111111')");
            assertQuery("select typeOf(arg_max(value, key)) AS column_type from tab")
                    .noLeakCheck()
                    .ddl(null)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            column_type
                            TIMESTAMP_NS
                            """);
        });
    }

    @Test
    public void testArgMaxNanoTimestampWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab (sym symbol, value timestamp_ns, key uuid)");
            execute("""
                    INSERT INTO tab VALUES
                    ('A', '2023-01-01T00:00:00.111111111Z', '11111111-1111-1111-1111-111111111111'),
                    ('A', '2023-01-03T00:00:00.333333333Z', 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'),
                    ('B', '2023-01-05T00:00:00.555555555Z', 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
                    ('B', '2023-01-04T00:00:00.444444444Z', '22222222-2222-2222-2222-222222222222')""");
            assertQuery("select sym, arg_max(value, key) from tab order by sym")
                    .noLeakCheck()
                    .ddl(null)
                    .expectSize()
                    .returns("""
                            sym\targ_max
                            A\t2023-01-03T00:00:00.333333333Z
                            B\t2023-01-05T00:00:00.555555555Z
                            """);
        });
    }
}
