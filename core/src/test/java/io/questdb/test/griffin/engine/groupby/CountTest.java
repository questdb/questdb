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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class CountTest extends AbstractCairoTest {

    @Test
    public void testColumnAlias() throws Exception {
        assertQuery("select count() cnt from x")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " abs(rnd_int()) d," +
                        " rnd_byte(2, 50) e," +
                        " abs(rnd_short()) f," +
                        " abs(rnd_long()) g," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " abs(rnd_int()) d," +
                        " rnd_byte(2, 50) e," +
                        " abs(rnd_short()) f," +
                        " abs(rnd_long()) g," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        cnt
                        20
                        """, """
                        cnt
                        25
                        """);
    }

    @Test
    public void testCountDecimal() throws Exception {
        assertQuery("select id%20 key, count(d8) c8, count(d16) c16, count(d32) c32, " +
                "count(d64) c64, count(d128) c128, count(d256) c256 " +
                "from x " +
                "order by key desc")
                .ddl("create table x as (" +
                        "select" +
                        " x id," +
                        " rnd_decimal(2,0,2) d8," +
                        " rnd_decimal(4,1,2) d16," +
                        " rnd_decimal(7,1,2) d32," +
                        " rnd_decimal(15,2,2) d64," +
                        " rnd_decimal(32,3,2) d128," +
                        " rnd_decimal(70,5,2) d256," +
                        " timestamp_sequence(0, 1000) ts" +
                        " from long_sequence(10000)" +
                        ") timestamp(ts) partition by NONE")
                .expectSize()
                .returns("""
                        key\tc8\tc16\tc32\tc64\tc128\tc256
                        19\t412\t412\t418\t413\t411\t423
                        18\t414\t409\t414\t410\t429\t417
                        17\t405\t424\t423\t416\t418\t419
                        16\t411\t412\t425\t411\t415\t415
                        15\t420\t423\t414\t409\t404\t423
                        14\t416\t421\t401\t422\t413\t419
                        13\t414\t406\t418\t424\t415\t410
                        12\t414\t416\t410\t404\t415\t408
                        11\t419\t426\t410\t408\t407\t415
                        10\t426\t402\t410\t437\t421\t414
                        9\t422\t424\t428\t420\t404\t414
                        8\t405\t417\t421\t420\t408\t423
                        7\t411\t418\t421\t425\t434\t423
                        6\t413\t412\t432\t410\t420\t421
                        5\t423\t403\t387\t413\t438\t412
                        4\t418\t425\t415\t421\t429\t430
                        3\t402\t410\t429\t416\t422\t435
                        2\t415\t402\t411\t418\t414\t432
                        1\t432\t424\t421\t404\t406\t418
                        0\t406\t424\t411\t404\t425\t410
                        """);
    }

    @Test
    public void testCountLong256() throws Exception {
        // first() and last() keep all 256 bits; they used to bind to their LONG overloads and return the low 64 bits.
        assertQuery("select count(l256), first(l256), last(l256) from x where id % 2 = 0")
                .ddl("create table x as (" +
                        "select" +
                        " x id," +
                        " rnd_long256() l256," +
                        " timestamp_sequence(0, 1000) ts" +
                        " from long_sequence(10000)" +
                        ") timestamp(ts) partition by NONE")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count\tfirst\tlast
                        5000\t0xb5b2159a23565217965d4c984f0ffa8a7bcd48d8c77aa65572a215ba0462ad15\t0x743e7dbf13663d6983a17c3fe164255e9d31c3f1c126b48f5ebace6a7307f491
                        """);
    }

    @Test
    public void testCountOverCursorThrows() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertQuery("count(select distinct s from x where right(s, 1)='/')")
                        .noLeakCheck()
                        .ddl("create table x (s string, ts timestamp) timestamp(ts) partition by day")
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                cnt_1\tcnt_42
                                20\t20
                                """);
                Assert.fail();
            } catch (SqlException ignore) {
            }
        });
    }

    @Test
    public void testCountOverKeyedGroupBySubqueryWithHavingFilter() throws Exception {
        // https://github.com/questdb/questdb/issues/7201
        // count()/size over a keyed GROUP BY subquery, filtered on the aggregate alias
        // (a HAVING-style predicate), must keep the grouping keys. The top-down column
        // pruning used to drop the unreferenced keys, collapsing the keyed group by into
        // a scalar count() and producing phantom "duplicate" groups.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP, s SYMBOL INDEX) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, s)");
            execute("INSERT INTO tab " +
                    "SELECT '2020-02-27T12:00:00.000000Z'::TIMESTAMP, ('sym' || (x - 1)) " +
                    "FROM long_sequence(12)");
            drainWalQueue();

            // the keyed group by must survive in the plan (not collapse into a bare Count)
            assertQuery("SELECT count() dups FROM (SELECT ts, s, count() c FROM tab) WHERE c > 1")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Group By            |       |       1 |
                            |* 1 | └─Filter            |       |       1 |
                            |  2 |   └─Stream Group By |       |       1 |
                            |  3 |     └─Table Scan    | tab   |       1 |
                            ----------------------------------------------
                            
                              0 - values: [count() AS dups]
                              1 - filter: c > 1
                              2 - keys: [ts, s]
                                  values: [count() AS c]
                            """)
                    .assertsPlan("""
                            Count
                                Filter filter: 1<c
                                    Async Stream Group By workers: 1
                                      segmentKey: ts
                                      keys: [ts,s]
                                      values: [count(*)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);

            // all 12 (ts,s) pairs are unique, so no group has count > 1
            assertQuery("SELECT count() dups FROM (SELECT ts, s, count() c FROM tab) WHERE c > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("dups\n0\n");
            // the projection over the same subquery agrees: it is empty
            assertQuery("SELECT ts, s, c FROM (SELECT ts, s, count() c FROM tab) WHERE c > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ts\ts\tc\n");
            // without the predicate, count() over the subquery counts the 12 groups
            assertQuery("SELECT count() FROM (SELECT ts, s, count() c FROM tab)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n12\n");
            // a single-key subquery behaves the same way
            assertQuery("SELECT count() FROM (SELECT s, count() c FROM tab) WHERE c > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");

            // genuine duplicates are still reported: 3 symbols, each repeated 4 times
            execute("CREATE TABLE dup (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO dup " +
                    "SELECT ('2020-02-27T12:00:00.000000Z'::TIMESTAMP + x), ('sym' || (x % 3)) " +
                    "FROM long_sequence(12)");
            assertQuery("SELECT count() dups FROM (SELECT s, count() c FROM dup) WHERE c > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("dups\n3\n");
            // a non-count outer aggregate over the filtered subquery is also correct: 3 groups of 4
            assertQuery("SELECT sum(c) FROM (SELECT s, count() c FROM dup) WHERE c > 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("sum\n12\n");
        });
    }

    @Test
    public void testCountUuid() throws Exception {
        assertQuery("select count(uuid), first(uuid), last(uuid) from x where id % 2 = 0")
                .ddl("create table x as (" +
                        "select" +
                        " x id," +
                        " rnd_uuid4() uuid," +
                        " timestamp_sequence(0, 1000) ts" +
                        " from long_sequence(10000)" +
                        ") timestamp(ts) partition by NONE")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count\tfirst\tlast
                        5000\t9f9b2131-d49f-4d1d-ab81-39815c50d341\te0b69f12-4df8-4e24-b321-f0a37ccbad0a
                        """);
    }

    @Test
    public void testCountUuidWithHighHalfEqualToNullSentinel() throws Exception {
        // Regression test: CountUuidGroupByFunction previously read getLong128Hi twice
        // instead of reading hi and lo separately. A UUID whose high 64 bits equal
        // Numbers.LONG_NULL (Long.MIN_VALUE, hex 0x8000_0000_0000_0000) but whose low
        // 64 bits are non-null is a valid, non-NULL UUID. Under the bug, Uuid.isNull(hi, hi)
        // returned true for these rows and count(uuid) silently excluded them.
        execute("CREATE TABLE x (k INT, u UUID)");
        execute(
                """
                        INSERT INTO x VALUES
                        (1, '80000000-0000-0000-0000-000000000001'::UUID),
                        (1, '80000000-0000-0000-1234-567890abcdef'::UUID),
                        (1, '80000000-0000-0000-0000-000000000002'::UUID),
                        (1, CAST(NULL AS UUID)),
                        (2, '00000000-0000-0000-0000-000000000001'::UUID),
                        (2, '80000000-0000-0000-ffff-ffffffffffff'::UUID),
                        (2, CAST(NULL AS UUID))"""
        );

        // Non-keyed count: total of 5 valid UUIDs (3 + 2 non-nulls).
        assertQuery("SELECT count(u) FROM x")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n5\n");

        // Keyed count: exercises CountUuidGroupByFunction.computeKeyedBatch.
        assertQuery("SELECT k, count(u) FROM x ORDER BY k")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        k\tcount
                        1\t3
                        2\t2
                        """);
    }

    @Test
    public void testInterpolation() throws Exception {
        execute("create table x (ts timestamp, d double, f float, ip ipv4, i int, l256 long256, l long, s string, sym symbol, vch varchar) timestamp(ts);");
        execute("insert into x values " +
                "('2000-01-01T00:00', 1, 1, '192.168.1.1', 1, '0x42', 1, 'foo', 'foo', 'foo'), " +
                "('2000-01-01T04:30', 2, 2, '192.168.1.2', 2, '0x43', 2, 'bar', 'bar', 'bar'), " +
                "('2000-01-01T05:30', 2, 2, '192.168.1.2', 2, '0x43', 2, 'bar', 'bar', 'bar'), " +
                "('2000-01-03T00:00', 1, 1, '192.168.1.1', 1, '0x42', 1, 'foo', 'foo', 'foo');"
        );

        String expected = """
                ts\tcount
                2000-01-01T00:00:00.000000Z\t3
                2000-01-02T00:00:00.000000Z\t2
                2000-01-03T00:00:00.000000Z\t1
                """;

        // double
        assertQuery("select ts, count(d) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // float
        assertQuery("select ts, count(f) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // ipv4
        assertQuery("select ts, count(ip) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // int
        assertQuery("select ts, count(i) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // long256
        assertQuery("select ts, count(l256) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // long
        assertQuery("select ts, count(l) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // string
        assertQuery("select ts, count(s) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // symbol
        assertQuery("select ts, count(sym) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);

        // varchar
        assertQuery("select ts, count(vch) from x sample by 1d fill(linear)")
                .timestamp("ts")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testKnownSize() throws Exception {
        assertQuery("select count() from x")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " abs(rnd_int()) d," +
                        " rnd_byte(2, 50) e," +
                        " abs(rnd_short()) f," +
                        " abs(rnd_long()) g," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " abs(rnd_int()) d," +
                        " rnd_byte(2, 50) e," +
                        " abs(rnd_short()) f," +
                        " abs(rnd_long()) g," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count
                        20
                        """, """
                        count
                        25
                        """);
    }

    @Test
    public void testLongConst() throws Exception {
        assertQuery("select count(1) cnt_1, count(42) cnt_42 from x")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        cnt_1\tcnt_42
                        20\t20
                        """, """
                        cnt_1\tcnt_42
                        25\t25
                        """);
    }

    @Test
    public void testUnknownSize() throws Exception {
        assertQuery("select count() from x where g > 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " abs(rnd_int()) d," +
                        " rnd_byte(2, 50) e," +
                        " abs(rnd_short()) f," +
                        " rnd_long() g," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(10000)" +
                        ") timestamp(k) partition by NONE")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_float(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 c," +
                        " abs(rnd_int()) d," +
                        " rnd_byte(2, 50) e," +
                        " abs(rnd_short()) f," +
                        " rnd_long() g," +
                        " timestamp_sequence(0, 0) k" +
                        " from" +
                        " long_sequence(800)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count
                        4919
                        """, """
                        count
                        5319
                        """);
    }
}
