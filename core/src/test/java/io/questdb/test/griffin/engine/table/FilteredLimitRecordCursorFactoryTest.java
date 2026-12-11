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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.FaultInjectedException;
import io.questdb.test.tools.FaultInjectingConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A WHERE on a function that returns another value when evaluated again (rnd_*(), the clocks) with a possibly
 * negative single-argument LIMIT reads the page frames from the end once and keeps the last matching rows
 * (FilteredLimitRecordCursorFactory). A Limit over the Filter would count the rows with one evaluation of the WHERE
 * and return those of another.
 * <p>
 * Table t holds x = 1..10_000, sym 'A' for x % 3 = 0, 'B' for x % 3 = 1 and 'C' otherwise, and ts = (x - 1) seconds,
 * in three HOUR partitions: x = 1..3_600, 3_601..7_200 and 7_201..10_000. Table ci holds the same rows with a covering
 * index on sym that includes x.
 * <p>
 * The tests that draw random numbers seed the context's generator and model the draws in plain Java: one draw per row
 * the WHERE evaluates, from the newest row down for a negative LIMIT and from the oldest row up otherwise. The seeds
 * appear in every assertion message.
 */
public class FilteredLimitRecordCursorFactoryTest extends AbstractCairoTest {
    private static final int ROW_COUNT = 10_000;
    private static final int SEED_COUNT = 20;

    @Test
    public void testBindVariableLimitSignsShareOneFactory() throws Exception {
        // One compiled factory reads every value the bind variable takes: a negative one as the last rows, a positive
        // one as the first, NULL as no limit, and Long.MIN_VALUE + 1 as the last 2^63 - 1 rows, every row of the 20.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t20 AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY HOUR");
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT x FROM t20 WHERE rnd_double() < 2 LIMIT $1")) {
                // the compiler defined $1 as a LONG without a value, which reads as NULL
                assertRows("unset", factory, rangeOf(1, 20));
                bindVariableService.setLong(0, -3);
                assertRows("-3", factory, rangeOf(18, 20));
                TestUtils.assertEquals("""
                        Filter
                          limit: 3
                          filter: rnd_double()<2
                            PageFrame
                                Row backward scan
                                Frame backward scan on: t20
                        """, planOf(factory, sqlExecutionContext));
                bindVariableService.setLong(0, 3);
                assertRows("3", factory, rangeOf(1, 3));
                // a rewind reads the first three rows again
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(rangeOf(1, 3), readLongs(cursor));
                    cursor.toTop();
                    Assert.assertEquals(rangeOf(1, 3), readLongs(cursor));
                }
                bindVariableService.setLong(0, 0);
                assertRows("0", factory, new LongList());
                bindVariableService.setLong(0, Numbers.LONG_NULL);
                assertRows("NULL", factory, rangeOf(1, 20));
                bindVariableService.setLong(0, -3);
                assertRows("-3 after NULL", factory, rangeOf(18, 20));
                bindVariableService.setLong(0, Long.MIN_VALUE + 1);
                assertRows("Long.MIN_VALUE + 1", factory, rangeOf(1, 20));
                bindVariableService.setLong(0, Long.MAX_VALUE);
                assertRows("Long.MAX_VALUE", factory, rangeOf(1, 20));
                bindVariableService.setInt(0, -3);
                assertRows("INT -3", factory, rangeOf(18, 20));
            }
        });
    }

    @Test
    public void testBindVariableFailuresFreeCursors() throws Exception {
        // The filter's bind variable is undefined when a cursor opens: the open fails after the tail read or the forward
        // read took the frames or the cursor of the base, frees them, and the factory reads again once the variable is
        // back. The plan of a LIMIT whose value is undefined shows no limit and the scan in its own direction.
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            bindVariableService.setDouble(1, 2.0);
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < $2 LIMIT $1")) {
                assertRows("defined", factory, rangeOf(9_998, ROW_COUNT));
                for (long limit : new long[]{-3, 3}) {
                    bindVariableService.clear();
                    bindVariableService.setLong(0, limit);
                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected the undefined bind variable to fail the open");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "undefined bind variable");
                    }
                }
                bindVariableService.clear();
                final String plan = planOf(factory, sqlExecutionContext);
                Assert.assertFalse(plan, plan.contains("limit: "));
                TestUtils.assertContains(plan, "Row forward scan");
                bindVariableService.setLong(0, -3);
                bindVariableService.setDouble(1, 2.0);
                assertRows("defined again", factory, rangeOf(9_998, ROW_COUNT));
            }
        });
    }

    @Test
    public void testCancellation() throws Exception {
        // The tail read checks the circuit breaker once per page frame with the check that does not wait for the
        // throttle, so a query cancelled before it reads, or while it reads, fails with the cancellation and leaves the
        // table to answer the next query.
        final SqlExecutionCircuitBreakerConfiguration breakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
            @Override
            public int getCircuitBreakerThrottle() {
                return 2_000_000;
            }
        };
        assertMemoryLeak(() -> {
            createTable();
            final AtomicLong clockReads = new AtomicLong();
            final AtomicBoolean isTicking = new AtomicBoolean();
            try (NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine, breakerConfiguration) {
                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            }) {
                // the fifth read of the clock, which the filter makes for the fifth row it visits, cancels the query
                testMicrosClock = () -> {
                    if (isTicking.get() && clockReads.incrementAndGet() == 5) {
                        breaker.cancel();
                    }
                    return 10_000_000_000L;
                };
                try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                    context.with(breaker);
                    breaker.resetTimer();
                    breaker.setTimeout(Long.MAX_VALUE);
                    final String query = "SELECT x FROM t WHERE ts > systimestamp() LIMIT -3";
                    try (RecordCursorFactory factory = select(query, context)) {
                        TestUtils.assertContains(planOf(factory, context), "limit: 3");
                        // one row per page frame, so the read crosses a frame after each row
                        context.changePageFrameSizes(1, 1);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            breaker.cancel();
                            assertCancelled(cursor);
                        }
                        breaker.resetTimer();
                        final long progressReads = countQueryProgressClockReads(context, clockReads, isTicking);
                        breaker.resetTimer();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            clockReads.set(0);
                            isTicking.set(true);
                            try {
                                assertCancelled(cursor);
                            } finally {
                                isTicking.set(false);
                            }
                        }
                        // the frame after the fifth row stops the read
                        Assert.assertEquals(5 + progressReads, clockReads.get());
                        breaker.resetTimer();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    assertQuery("SELECT count() FROM t")
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n10000\n");
                }
            } finally {
                testMicrosClock = defaultMicrosecondClock;
            }
        });
    }

    @Test
    public void testColumnFileFaultDuringTailRead() throws Exception {
        // A column file of the newest partition fails to open while the tail read opens it: the read fails, frees what
        // it holds, and the same factory reads the table once the file opens again.
        final AtomicBoolean isFaulty = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isFaulty.get() && Utf8s.containsAscii(name, "1970-01-01T02") && Utf8s.endsWithAscii(name, "x.d")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createTable();
            engine.releaseAllReaders();
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < 2 LIMIT -3")) {
                isFaulty.set(true);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    readLongs(cursor);
                    Assert.fail("expected the column file to fail to open");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "x.d");
                } finally {
                    isFaulty.set(false);
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(rangeOf(9_998, ROW_COUNT), readLongs(cursor));
                }
            }
        });
    }

    @Test
    public void testConstantLimitsKeepFilterLimit() throws Exception {
        // A LIMIT that cannot be negative, a LIMIT with two arguments, a LATEST ON and a stable WHERE keep the Limit
        // over the Filter: only a WHERE that evaluates differently on a rewind under a single LIMIT that may be
        // negative reads the tail.
        assertMemoryLeak(() -> {
            createTable();
            final String filter = "SELECT x FROM t WHERE rnd_double() < 0.5 ";
            final String scan = """
                        Filter filter: rnd_double()<0.5
                            PageFrame
                                Row forward scan
                                Frame forward scan on: t
                    """;
            assertQuery(filter + "LIMIT 3").noLeakCheck().assertsPlan("Limit value: 3 skip-rows-max: 0 take-rows-max: 3\n" + scan);
            assertQuery(filter + "LIMIT 0").noLeakCheck().assertsPlan("Limit value: 0 skip-rows-max: 0 take-rows-max: 0\n" + scan);
            assertQuery(filter + "LIMIT null::long").noLeakCheck().assertsPlan("Limit value: nullL\n" + scan);
            assertQuery(filter + "LIMIT null::int").noLeakCheck().assertsPlan("Limit value: null\n" + scan);
            // the two-argument forms count the rows with one evaluation and return those of another, at the PR base
            // as well: bug-negative-limit-rewind-unstable-filter
            assertQuery(filter + "LIMIT -5, -2").noLeakCheck().assertsPlan("Limit left: -5 right: -2 skip-rows: baseRows-5 take-rows-max: 3\n" + scan);
            assertQuery(filter + "LIMIT 2, -2").noLeakCheck().assertsPlan("Limit left: 2 right: -2 skip-rows-max: 2 take-rows: baseRows-4\n" + scan);
            assertQuery("SELECT x, sym FROM t WHERE rnd_double() < 0.5 LATEST ON ts PARTITION BY sym LIMIT -3")
                    .noLeakCheck()
                    .assertsPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                LatestByDeferredListValuesFiltered
                                  filter: rnd_double()<0.5
                                    Frame backward scan on: t
                            """);

            final long s0 = 41;
            final long s1 = 43;
            sqlExecutionContext.setRandom(new Rnd(s0, s1));
            try {
                Assert.assertEquals(
                        "seeds " + s0 + ", " + s1,
                        headModel(s0, s1, rangeOf(1, ROW_COUNT), 0.5, 3),
                        readLongs(filter + "LIMIT 3")
                );
                assertQuery(filter + "LIMIT 0")
                        .noLeakCheck()
                        .expectSize()
                        .returns("x\n");
            } finally {
                sqlExecutionContext.setRandom(null);
            }

            // a stable WHERE keeps the Limit with parallel filters off
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertQuery("SELECT x FROM t WHERE x > 0 LIMIT -3")
                        .noLeakCheck()
                        .expectSize()
                        .withPlan("""
                                Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                    Filter filter: 0<x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                """)
                        .returns("x\n9998\n9999\n10000\n");
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testDataShapes() throws Exception {
        assertMemoryLeak(() -> {
            // an empty table
            execute("CREATE TABLE empty (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            assertQuery("SELECT x FROM empty WHERE rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n");

            // one row that matches and one that does not
            execute("CREATE TABLE one AS (SELECT 1L x, 0::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertQuery("SELECT x FROM one WHERE rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n1\n");
            assertQuery("SELECT x FROM one WHERE rnd_double() < 0 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n");

            // a column of NULLs: NULL matches IS NULL, and a comparison with NULL keeps no row
            execute("CREATE TABLE nulls AS (SELECT x, NULL::INT v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertQuery("SELECT x FROM nulls WHERE v IS NULL AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n9998\n9999\n10000\n");
            assertQuery("SELECT x FROM nulls WHERE rnd_double() < v LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n");

            // a column added after data: the rows before it read NULL from the column top of the last partition
            createTable();
            execute("ALTER TABLE t ADD COLUMN v2 INT");
            execute("""
                    INSERT INTO t (x, sym, ts, v2) VALUES
                        (10_001, 'C', 10_000_000_000, 1),
                        (10_002, 'A', 10_001_000_000, 2),
                        (10_003, 'B', 10_002_000_000, 3),
                        (10_004, 'C', 10_003_000_000, 4),
                        (10_005, 'A', 10_004_000_000, 5)""");
            assertQuery("SELECT x FROM t WHERE v2 IS NULL AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n9998\n9999\n10000\n");
            assertQuery("SELECT x, v2 FROM t WHERE v2 > 0 AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\tv2\n10003\t3\n10004\t4\n10005\t5\n");

            // a table without partitions, read 100 rows a frame
            execute("CREATE TABLE np AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY NONE");
            sqlExecutionContext.changePageFrameSizes(100, 100);
            try {
                for (long n : new long[]{3, 101, 1_429}) {
                    assertQuery("SELECT x FROM np WHERE x % 7 = 3 AND rnd_double() < 2 LIMIT -" + n)
                            .noLeakCheck()
                            .expectSize()
                            .withPlanContaining("limit: " + n)
                            .returns(xRows(tailOf(everySeventhFromThree(ROW_COUNT), n)));
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testEveryColumnTypeThroughTail() throws Exception {
        // The rows of the tail read come through its own page frame records, so every column type must read the same
        // value there as through a scan of the table.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE all_types AS (
                        SELECT
                            rnd_boolean() a_boolean,
                            rnd_byte() a_byte,
                            rnd_short() a_short,
                            rnd_char() a_char,
                            rnd_int(-1_000, 1_000, 2) an_int,
                            rnd_long(-1_000, 1_000, 2) a_long,
                            rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) a_date,
                            rnd_timestamp('2022-01-01'::TIMESTAMP, '2022-01-03'::TIMESTAMP, 2) a_timestamp,
                            rnd_timestamp('2022-01-01'::TIMESTAMP, '2022-01-03'::TIMESTAMP, 2)::TIMESTAMP_NS a_timestamp_ns,
                            rnd_float(2) a_float,
                            rnd_double(2) a_double,
                            rnd_str(3, 8, 2) a_string,
                            rnd_varchar(3, 8, 2) a_varchar,
                            rnd_symbol(4, 3, 6, 2) a_symbol,
                            rnd_long256() a_long256,
                            rnd_geohash(1) a_geo_b,
                            rnd_geohash(10) a_geo_2c,
                            rnd_geohash(35) a_geo_7c,
                            rnd_geohash(60) a_geo_12c,
                            rnd_uuid4() a_uuid,
                            rnd_ipv4() an_ipv4,
                            rnd_bin(4, 8, 2) a_binary,
                            rnd_decimal(2, 1, 2) a_decimal8,
                            rnd_decimal(4, 2, 2) a_decimal16,
                            rnd_decimal(9, 3, 2) a_decimal32,
                            rnd_decimal(18, 4, 2) a_decimal64,
                            rnd_decimal(38, 5, 2) a_decimal128,
                            rnd_decimal(76, 6, 2) a_decimal256,
                            rnd_double_array(1, 1) a_double_array,
                            rnd_double_array(2, 1) a_double_array2,
                            timestamp_sequence(0, 1_000_000_000) ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String query = "SELECT * FROM all_types WHERE rnd_double() < 2 LIMIT -5";
            final String reference = "SELECT * FROM all_types LIMIT -5";
            assertSqlCursors(reference, query);
            final StringSink expected = new StringSink();
            printSql(reference, expected);
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanContaining("limit: 5")
                    .returns(expected);
        });
    }

    @Test
    public void testFactoryReportsScanOfBase() throws Exception {
        // The rows come in the scan order of the base, with the designated timestamp of its rows, and the factory takes
        // the LIMIT, so a consumer above reads the base's direction and timestamp off it.
        assertMemoryLeak(() -> {
            createTable();
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE rnd_double() < 2 LIMIT -3")) {
                TestUtils.assertContains(planOf(factory, sqlExecutionContext), "limit: 3");
                Assert.assertTrue(factory.implementsLimit());
                Assert.assertTrue(factory.hasTableScanTimestamp());
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, factory.getScanDirection());
                Assert.assertEquals("t", factory.getTableToken().getTableName());
                Assert.assertTrue(factory.recordCursorSupportsRandomAccess());
                Assert.assertFalse(factory.supportsPageFrameCursor());
                Assert.assertTrue(factory.isNonDeterministic());
                Assert.assertFalse(factory.isStableWithinExecution());
            }
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE rnd_double() < 2 ORDER BY ts DESC LIMIT -3")) {
                TestUtils.assertContains(planOf(factory, sqlExecutionContext), "limit: 3");
                Assert.assertTrue(factory.hasTableScanTimestamp());
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, factory.getScanDirection());
            }
        });
    }

    @Test
    public void testFilterFreedWithFactory() throws Exception {
        // The factory owns the filter once it is built, so closing the factory frees it, whether its cursors read the
        // tail or the head. alloc_ts() holds native memory, so a leak of the filter shows. x::TIMESTAMP is at most
        // 10_000 micros, before 2024, so the WHERE keeps every row.
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < 2 AND x::TIMESTAMP < alloc_ts('2024-01-01T00:00:00.000000Z'::TIMESTAMP) LIMIT $1")) {
                bindVariableService.setLong(0, -3);
                TestUtils.assertEquals("""
                        Filter
                          limit: 3
                          filter: (rnd_double()<2 and x::timestamp<alloc_ts(1704067200000000))
                            PageFrame
                                Row backward scan
                                Frame backward scan on: t
                        """, planOf(factory, sqlExecutionContext));
                assertRows("-3", factory, rangeOf(9_998, ROW_COUNT));
                bindVariableService.setLong(0, 3);
                assertRows("3", factory, rangeOf(1, 3));
            }
        });
    }

    @Test
    public void testLimitFunctionFreedOnConstructorFault() throws Exception {
        // The generator owns the LIMIT function until the factory is built, and frees it, with the filter and the scan,
        // when the build fails: here at the first configuration getter the constructor reads, the capacity of its row
        // id list. alloc_ts() holds native memory, so a leak of the LIMIT function shows.
        final FaultInjectingConfiguration faultConfiguration = new FaultInjectingConfiguration(
                configuration,
                FaultInjectingConfiguration.FaultMethod.PAGE_FRAME_REDUCE_ROW_ID_LIST_CAPACITY,
                null,
                false
        );
        TestUtils.assertMemoryLeak(() -> {
            try (
                    CairoEngine faultEngine = new CairoEngine(faultConfiguration);
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(faultEngine, 1)
            ) {
                faultEngine.execute("CREATE TABLE tf AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                final String query = "SELECT x FROM tf WHERE rnd_double() < 2 LIMIT alloc_ts('2024-01-01T00:00:00.000000Z'::TIMESTAMP)::LONG";
                faultConfiguration.setArmed(true);
                try (RecordCursorFactory ignored = faultEngine.select(query, context)) {
                    Assert.fail("expected the injected fault");
                } catch (FaultInjectedException expected) {
                    // the generator freed the LIMIT function, the filter and the scan on the way out
                } finally {
                    faultConfiguration.setArmed(false);
                }
                try (RecordCursorFactory factory = faultEngine.select(query, context)) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals(rangeOf(1, 100), readLongs(cursor));
                    }
                }
            }
        });
    }

    @Test
    public void testLimitFunctionFreedOnCoveringConstructorFault() throws Exception {
        // The fault of testLimitFunctionFreedOnConstructorFault over a single-key covering scan, whose residual WHERE
        // gets the factory from wrapCoveringWithFilter(): the generator frees the LIMIT function, the filter and the
        // covering scan when the constructor fails, and alloc_ts() makes a leak of the LIMIT function show. Once the
        // fault is off, the LIMIT, the micros of 2024-01-01, keeps every row of A.
        final FaultInjectingConfiguration faultConfiguration = new FaultInjectingConfiguration(
                configuration,
                FaultInjectingConfiguration.FaultMethod.PAGE_FRAME_REDUCE_ROW_ID_LIST_CAPACITY,
                null,
                false
        );
        TestUtils.assertMemoryLeak(() -> {
            try (
                    CairoEngine faultEngine = new CairoEngine(faultConfiguration);
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(faultEngine, 1)
            ) {
                faultEngine.execute("CREATE TABLE ci (x LONG, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (x), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
                faultEngine.execute("""
                        INSERT INTO ci
                            SELECT
                                x,
                                CASE WHEN x % 3 = 0 THEN 'A' WHEN x % 3 = 1 THEN 'B' ELSE 'C' END,
                                timestamp_sequence(0, 1_000_000)
                            FROM long_sequence(10_000)""", context);
                final String query = "SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 2 LIMIT alloc_ts('2024-01-01T00:00:00.000000Z'::TIMESTAMP)::LONG";
                faultConfiguration.setArmed(true);
                try (RecordCursorFactory ignored = faultEngine.select(query, context)) {
                    Assert.fail("expected the injected fault");
                } catch (FaultInjectedException expected) {
                    // the generator freed the LIMIT function, the filter and the covering scan on the way out
                } finally {
                    faultConfiguration.setArmed(false);
                }
                try (RecordCursorFactory factory = faultEngine.select(query, context)) {
                    TestUtils.assertEquals("""
                            SelectedRecord
                                Filter
                                  limit: 1704067200000000
                                  filter: rnd_double()<2
                                    CoveringIndex on: sym with: x
                                      filter: sym='A'
                            """, planOf(factory, context));
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertEquals(rangeOf(3, ROW_COUNT, 3), readLongs(cursor));
                    }
                }
            }
        });
    }

    @Test
    public void testLimitFunctionFreedWithFactory() throws Exception {
        // The factory owns the LIMIT function once it is built, so closing the factory frees it. alloc_ts() holds native
        // memory, so a leak of the LIMIT function shows; its value, the micros of 2024-01-01, is a positive LIMIT that
        // keeps every row.
        assertMemoryLeak(() -> {
            createTable();
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < 2 LIMIT alloc_ts('2024-01-01T00:00:00.000000Z'::TIMESTAMP)::LONG")) {
                TestUtils.assertContains(planOf(factory, sqlExecutionContext), "limit: 1704067200000000");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(rangeOf(1, ROW_COUNT), readLongs(cursor));
                }
            }
        });
    }

    @Test
    public void testMemoryLimitStopsLongTail() throws Exception {
        // The tail read collects the row ids of its matches in a list charged to the query, which grows with the
        // LIMIT: 100_000 rows take 800_000 bytes, past a 128 KiB limit per query.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            try (RecordCursorFactory factory = select("SELECT x FROM big WHERE rnd_double() < 2 LIMIT -100_000")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    readLongs(cursor);
                    Assert.fail("expected the per-query memory limit to stop the read");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
            }
            assertQuery("SELECT x FROM big WHERE rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n199998\n199999\n200000\n");
        });
    }

    @Test
    public void testNegativeLimitClockFilterKeepsNewestRows() throws Exception {
        // While the cursor reads, the clock starts at 10_000 s, just past the newest row (ts = 9_999 s), and moves 1 ms
        // per read. The bound of the last minute then stays in [9_940 s, 9_940.02 s), so the rows from x = 9_942 match
        // at every read, and the ten newest rows are the last ten matches. The tail read visits those ten rows only,
        // and reads the clock once per row it visits.
        assertMemoryLeak(() -> {
            createTable();
            final AtomicLong clockReads = new AtomicLong();
            final AtomicBoolean isTicking = new AtomicBoolean();
            testMicrosClock = () -> isTicking.get() ? 10_000_000_000L + clockReads.getAndIncrement() * 1_000L : defaultMicrosecondClock.getTicks();
            try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 1)) {
                final long progressReads = countQueryProgressClockReads(context, clockReads, isTicking);
                for (String filter : new String[]{
                        "ts > dateadd('s', -60, systimestamp())",
                        "ts > dateadd('s', -60, sysdate())",
                        "ts > dateadd('s', -60, systimestamp_ns())",
                        "ts <= systimestamp()"
                }) {
                    final String query = "SELECT x FROM t WHERE " + filter + " LIMIT -10";
                    try (RecordCursorFactory factory = select(query, context)) {
                        TestUtils.assertContains(query, planOf(factory, context), "limit: 10");
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            clockReads.set(0);
                            isTicking.set(true);
                            final LongList rows;
                            try {
                                rows = readLongs(cursor);
                            } finally {
                                isTicking.set(false);
                            }
                            Assert.assertEquals(query, rangeOf(9_991, ROW_COUNT), rows);
                            Assert.assertEquals(query, 10 + progressReads, clockReads.get());
                        }
                    }
                }
            } finally {
                testMicrosClock = defaultMicrosecondClock;
            }
        });
    }

    @Test
    public void testNegativeLimitKeepsLastRowsOfOneRandomEvaluation() throws Exception {
        // LIMIT -3 returns the last three rows of one evaluation of the WHERE, with parallel filters on and off and with
        // the JIT on and off: the rows from x = 10_000 down for which the draw is below 0.5, the first three of them.
        assertMemoryLeak(() -> {
            createTable();
            final String query = "SELECT x FROM t WHERE rnd_double() < 0.5 LIMIT -3";
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);
                        sqlExecutionContext.setJitMode(mode);
                        assertQuery(query).noLeakCheck().assertsPlan("""
                                Filter
                                  limit: 3
                                  filter: rnd_double()<0.5
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                                """);
                        for (int seed = 0; seed < SEED_COUNT; seed++) {
                            final long s0 = seed * 31L + 1;
                            final long s1 = seed * 17L + 3;
                            Assert.assertEquals(
                                    "parallel " + isParallel + ", jit " + mode + ", seeds " + s0 + ", " + s1,
                                    tailModel(s0, s1, rangeOf(1, ROW_COUNT), 0.5, 3),
                                    readLongs(query, s0, s1)
                            );
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
                sqlExecutionContext.setJitMode(jitMode);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testNegativeLimitMatchesArithmeticTail() throws Exception {
        // x % 7 = 3 holds for x = 3 + 7k, k = 0..1_428: 1_429 rows, the newest of them x = 9_999. LIMIT -n returns the
        // last min(n, 1_429) of them. Frames of one row and of 100 rows stop the read inside a frame, at its end and
        // across partitions; the LIMITs past 1_429 read every row, and past cairo.sql.max.negative.limit too.
        assertMemoryLeak(() -> {
            createTable();
            final LongList matches = everySeventhFromThree(ROW_COUNT);
            final long[] limits = {1, 3, 99, 100, 101, 1_429, 1_430, 10_001, Long.MAX_VALUE};
            final int[][] frameSizes = {{1, 1}, {100, 100}, {0, 0}};
            try {
                for (int[] frameSize : frameSizes) {
                    if (frameSize[0] > 0) {
                        sqlExecutionContext.changePageFrameSizes(frameSize[0], frameSize[1]);
                    } else {
                        sqlExecutionContext.restoreToDefaultPageFrameSizes();
                    }
                    for (long n : limits) {
                        assertQuery("SELECT x FROM t WHERE x % 7 = 3 AND rnd_double() < 2 LIMIT -" + n)
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining("limit: " + n)
                                .returns(xRows(tailOf(matches, n)));
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testNegativeLimitOverCoveringIndex() throws Exception {
        // A single-key covering scan reads its frames backward, so its residual WHERE reads the tail. The scan visits
        // the rows of A only (x = 3, 6, .., 9_999), and the residual draws for those.
        assertMemoryLeak(() -> {
            createTable();
            createCoveringTable();
            // the factory reports the random access of its base, the covering scan, which has none, though the rows
            // of the tail read come from page frames of its own and serve reads by row id
            assertQuery("SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .skipRandomAccessProbe()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Filter
                                  limit: 3
                                  filter: rnd_double()<2
                                    CoveringIndex on: sym with: x
                                      filter: sym='A'
                            """)
                    .returns("x\n9993\n9996\n9999\n");
            final LongList rowsOfA = rangeOf(3, ROW_COUNT, 3);
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    Assert.assertEquals(
                            "seeds " + s0 + ", " + s1,
                            tailModel(s0, s1, rowsOfA, 0.5, 3),
                            readLongs("SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 0.5 LIMIT -3", s0, s1)
                    );
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }

            // a LIMIT that cannot be negative, and no LIMIT, keep the serial filter; the covering scan offers no random
            // access, and neither the Filter nor a positive LIMIT over it knows its size
            assertQuery("SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 2 LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                SelectedRecord
                                    Filter filter: rnd_double()<2
                                        CoveringIndex on: sym with: x
                                          filter: sym='A'
                            """)
                    .returns("x\n3\n6\n9\n");
            assertQuery("SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Filter filter: rnd_double()<2
                                    CoveringIndex on: sym with: x
                                      filter: sym='A'
                            """)
                    .returns(xRows(rowsOfA));
            // the multi-key scan merges its keys forward only, so it keeps the Limit; it counts the rows with one
            // evaluation and returns those of another, at the PR base as well: bug-negative-limit-rewind-unstable-filter
            assertQuery("SELECT x FROM ci WHERE sym IN ('A', 'B') AND rnd_double() < 0.5 LIMIT -3")
                    .noLeakCheck()
                    .assertsPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Filter filter: rnd_double()<0.5
                                        CoveringIndex on: sym with: x
                                          filter: sym IN ['A','B']
                            """);
            // an ORDER BY that sorts after the scan takes the LIMIT itself
            assertQuery("SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 2 ORDER BY x LIMIT -3")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("limit: ")
                    .returns("x\n9993\n9996\n9999\n");
            assertQuery("SELECT x FROM ci WHERE sym = 'A' AND rnd_double() < 2 ORDER BY ts DESC LIMIT -3")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("limit: ")
                    .returns("x\n9\n6\n3\n");
        });
    }

    @Test
    public void testNegativeLimitOverDescendingScan() throws Exception {
        // ORDER BY ts DESC scans backward, so the last rows of its order are the oldest: the tail read reads the frames
        // forward, from x = 1 up, and returns its matches newest first.
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT x FROM t WHERE rnd_double() < 2 ORDER BY ts DESC LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Filter
                                  limit: 3
                                  filter: rnd_double()<2
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("x\n3\n2\n1\n");
            // the last 3_601 rows of the descending order fill the first partition and take one row of the second
            final LongList oldest = rangeOf(1, 3_601);
            oldest.reverse();
            assertQuery("SELECT x FROM t WHERE rnd_double() < 2 ORDER BY ts DESC LIMIT -3_601")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3601", "Row forward scan")
                    .returns(xRows(oldest));
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    final LongList expected = headModel(s0, s1, rangeOf(1, ROW_COUNT), 0.5, 3);
                    expected.reverse();
                    Assert.assertEquals(
                            "seeds " + s0 + ", " + s1,
                            expected,
                            readLongs("SELECT x FROM t WHERE rnd_double() < 0.5 ORDER BY ts DESC LIMIT -3", s0, s1)
                    );
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testNegativeLimitOverIntervalScan() throws Exception {
        // The interval of the second hour holds x = 3_601..7_200; the tail read reads it backward.
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT x FROM t WHERE ts IN '1970-01-01T01' AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Filter
                                  limit: 3
                                  filter: rnd_double()<2
                                    PageFrame
                                        Row backward scan
                                        Interval backward scan on: t
                                          intervals: [("1970-01-01T01:00:00.000000Z","1970-01-01T01:59:59.999999Z")]
                            """)
                    .returns("x\n7198\n7199\n7200\n");
            assertQuery("SELECT x FROM t WHERE ts IN '1971' AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n");
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    Assert.assertEquals(
                            "seeds " + s0 + ", " + s1,
                            tailModel(s0, s1, rangeOf(3_601, 7_200), 0.5, 3),
                            readLongs("SELECT x FROM t WHERE ts IN '1970-01-01T01' AND rnd_double() < 0.5 LIMIT -3", s0, s1)
                    );
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testNegativeLimitOverSymbolPattern() throws Exception {
        // A symbol pattern over an indexed column declines a LIMIT that may be negative, so its WHERE reads the tail
        // of a plain scan. The pattern evaluates first and draws only for the rows of A.
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE tp (x LONG, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO tp SELECT x, sym, ts FROM t");
            assertQuery("SELECT x FROM tp WHERE sym LIKE 'A%' AND rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Filter
                                  limit: 3
                                  filter: (sym like A% and rnd_double()<2)
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: tp
                            """)
                    .returns("x\n9993\n9996\n9999\n");
            final LongList rowsOfA = rangeOf(3, ROW_COUNT, 3);
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    Assert.assertEquals(
                            "seeds " + s0 + ", " + s1,
                            tailModel(s0, s1, rowsOfA, 0.5, 3),
                            readLongs("SELECT x FROM tp WHERE sym LIKE 'A%' AND rnd_double() < 0.5 LIMIT -3", s0, s1)
                    );
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
            // the self-filtering pattern scan offers no page frames to read backward, so it keeps the Limit; it counts
            // the rows with one evaluation and returns those of another, at the PR base as well:
            // bug-negative-limit-rewind-unstable-filter
            assertQuery("SELECT * FROM (SELECT * FROM tp WHERE sym ~ 'A') WHERE rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("Limit value: -3", "AdaptiveSymbolPattern")
                    .returns("""
                            x\tsym\tts
                            9993\tA\t1970-01-01T02:46:32.000000Z
                            9996\tA\t1970-01-01T02:46:35.000000Z
                            9999\tA\t1970-01-01T02:46:38.000000Z
                            """);
        });
    }

    @Test
    public void testNegativeLimitRewindReplaysRows() throws Exception {
        // A rewind returns the rows the first read kept, without evaluating the WHERE again: the size, the count, a
        // skip and the rows by row id all agree with them.
        assertMemoryLeak(() -> {
            createTable();
            final String query = "SELECT x FROM t WHERE rnd_double() < 0.5 LIMIT -3";
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    final String seeds = "seeds " + s0 + ", " + s1;
                    final LongList expected = tailModel(s0, s1, rangeOf(1, ROW_COUNT), 0.5, 3);
                    sqlExecutionContext.setRandom(new Rnd(s0, s1));
                    try (
                            RecordCursorFactory factory = select(query);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final Record record = cursor.getRecord();
                        Assert.assertTrue(seeds, cursor.hasNext());
                        Assert.assertEquals(seeds, 3, cursor.size());
                        final LongList first = new LongList();
                        final LongList rowIds = new LongList();
                        do {
                            first.add(record.getLong(0));
                            rowIds.add(record.getRowId());
                        } while (cursor.hasNext());
                        Assert.assertEquals(seeds, expected, first);
                        cursor.toTop();
                        Assert.assertEquals(seeds, expected, readLongs(cursor));
                        cursor.toTop();
                        Assert.assertEquals(seeds, expected, readLongs(cursor));

                        cursor.toTop();
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(seeds, 3, counter.get());
                        cursor.toTop();
                        counter.set(2);
                        cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                        Assert.assertEquals(seeds, 0, counter.get());
                        Assert.assertTrue(seeds, cursor.hasNext());
                        Assert.assertEquals(seeds, expected.getQuick(2), record.getLong(0));
                        Assert.assertFalse(seeds, cursor.hasNext());

                        final Record recordB = cursor.getRecordB();
                        for (int i = 0; i < 3; i++) {
                            cursor.recordAt(recordB, rowIds.getQuick(i));
                            Assert.assertEquals(seeds, expected.getQuick(i), recordB.getLong(0));
                        }
                    }
                    sqlExecutionContext.setRandom(new Rnd(s0, s1));
                    assertQuery("SELECT count() FROM (" + query + ")")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n3\n");
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testNullLimitReadsClockOnce() throws Exception {
        // A NULL LIMIT is no limit: the WHERE reads the clock once per row, 10_000 times, where counting the rows first
        // read it twice per row. The clock stays past the newest row, so every row matches.
        assertMemoryLeak(() -> {
            createTable();
            final AtomicLong clockReads = new AtomicLong();
            final AtomicBoolean isTicking = new AtomicBoolean();
            testMicrosClock = () -> isTicking.get() ? 10_000_000_000L + clockReads.getAndIncrement() * 1_000L : defaultMicrosecondClock.getTicks();
            try (SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, bindVariableService, 1)) {
                final long progressReads = countQueryProgressClockReads(context, clockReads, isTicking);
                bindVariableService.clear();
                bindVariableService.setLong("lim", Numbers.LONG_NULL);
                for (String limit : new String[]{"null::LONG", ":lim"}) {
                    final String query = "SELECT x FROM t WHERE ts <= systimestamp() LIMIT " + limit;
                    try (RecordCursorFactory factory = select(query, context)) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            clockReads.set(0);
                            isTicking.set(true);
                            final LongList rows;
                            try {
                                rows = readLongs(cursor);
                            } finally {
                                isTicking.set(false);
                            }
                            Assert.assertEquals(query, rangeOf(1, ROW_COUNT), rows);
                            Assert.assertEquals(query, ROW_COUNT + progressReads, clockReads.get());
                        }
                    }
                }
            } finally {
                testMicrosClock = defaultMicrosecondClock;
            }
        });
    }

    @Test
    public void testNullLimitReadsUnstableFilterOnce() throws Exception {
        // A NULL LIMIT, constant or bound, returns every match of one evaluation of the WHERE: the rows from x = 1 up
        // for which the draw is below 0.5. Its size stays unknown.
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.clear();
            bindVariableService.setLong("lim", Numbers.LONG_NULL);
            assertQuery("SELECT x FROM t WHERE rnd_double() < 0.5 LIMIT null::LONG").noLeakCheck().assertsPlan("""
                    Limit value: nullL
                        Filter filter: rnd_double()<0.5
                            PageFrame
                                Row forward scan
                                Frame forward scan on: t
                    """);
            assertQuery("SELECT x FROM t WHERE rnd_double() < 0.5 LIMIT :lim").noLeakCheck().assertsPlan("""
                    Filter
                      filter: rnd_double()<0.5
                        PageFrame
                            Row forward scan
                            Frame forward scan on: t
                    """);
            try {
                for (String limit : new String[]{"null::LONG", ":lim"}) {
                    final String query = "SELECT x FROM t WHERE rnd_double() < 0.5 LIMIT " + limit;
                    for (int seed = 0; seed < SEED_COUNT; seed++) {
                        final long s0 = seed * 31L + 1;
                        final long s1 = seed * 17L + 3;
                        sqlExecutionContext.setRandom(new Rnd(s0, s1));
                        try (
                                RecordCursorFactory factory = select(query);
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            Assert.assertEquals(
                                    query + ", seeds " + s0 + ", " + s1,
                                    headModel(s0, s1, rangeOf(1, ROW_COUNT), 0.5, Long.MAX_VALUE),
                                    readLongs(cursor)
                            );
                            Assert.assertEquals(query, -1, cursor.size());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testOrderDefinedFilterKeepsFilterLimit() throws Exception {
        // timestamp_sequence() returns start + k * step on its k-th call since the cursor opened or rewound, so a
        // forward read of t matches ts = timestamp_sequence(0, 1_000_000) on every row. Read from the newest row it
        // would match none, so a WHERE with it keeps the Limit over the Filter, whose rewind resets the sequence,
        // also nested in a function of several arguments.
        assertMemoryLeak(() -> {
            createTable();
            createCoveringTable();
            final String[] filters = {
                    "ts = timestamp_sequence(0, 1_000_000)",
                    "ts = timestamp_sequence(x - x, 1_000_000)",
                    "ts = coalesce(timestamp_sequence(0, 1_000_000), 0::TIMESTAMP, 0::TIMESTAMP)",
                    "ts IN (timestamp_sequence(0, 1_000_000), '2000-01-01')",
                    "CASE WHEN x > 0 THEN ts = timestamp_sequence(0, 1_000_000) ELSE false END",
                    "rnd_double() < 2 AND ts = timestamp_sequence(0, 1_000_000)",
                    "rnd_double() < 2 AND geo_distance_meters(0.0, 0.0, (ts::LONG - timestamp_sequence(0, 1_000_000)::LONG)::DOUBLE, 0.0) = 0",
                    "rnd_double() < 2 AND geo_distance_meters((x - x)::DOUBLE, 0.0, (ts::LONG - timestamp_sequence(0, 1_000_000)::LONG)::DOUBLE, 0.0) = 0",
            };
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    for (String filter : filters) {
                        assertQuery("SELECT x FROM t WHERE " + filter + " LIMIT -3")
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining("Limit value: -3", "Filter filter: ")
                                .withPlanNotContaining("limit: 3")
                                .returns("x\n9998\n9999\n10000\n");
                    }
                    assertQuery("SELECT count() FROM t WHERE ts = timestamp_sequence(0, 1_000_000)")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n10000\n");

                    bindVariableService.clear();
                    bindVariableService.setLong("lim", -3);
                    try (RecordCursorFactory factory = select("SELECT x FROM t WHERE ts = timestamp_sequence(0, 1_000_000) LIMIT :lim")) {
                        TestUtils.assertContains(planOf(factory, sqlExecutionContext), "Limit value: :lim::long");
                        assertRows("-3", factory, rangeOf(9_998, ROW_COUNT));
                        bindVariableService.setLong("lim", 3);
                        assertRows("3", factory, rangeOf(1, 3));
                        bindVariableService.setLong("lim", Numbers.LONG_NULL);
                        assertRows("NULL", factory, rangeOf(1, ROW_COUNT));
                    }

                    // the k-th row of A in scan order, k = 0, 1, .., has ts = (3k + 2) s
                    assertQuery("SELECT x FROM ci WHERE sym = 'A' AND ts = timestamp_sequence(2_000_000, 3_000_000) LIMIT -3")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Limit value: -3", "Filter filter: ts=timestamp_sequence(2000000,3000000)", "CoveringIndex")
                            .returns("x\n9993\n9996\n9999\n");

                    // with an unstable function as well, neither read is one evaluation of the WHERE, at the PR base
                    // either: bug-negative-limit-rewind-unstable-filter
                    assertQuery("SELECT x FROM t WHERE rnd_double() < 0.5 AND ts = timestamp_sequence(0, 1_000_000) LIMIT -3")
                            .noLeakCheck()
                            .assertsPlan("""
                                    Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                        SelectedRecord
                                            Filter filter: (rnd_double()<0.5 and ts=timestamp_sequence(0,1000000))
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                    """);
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testOuterJoinsReadTailByRowId() throws Exception {
        // A FULL or RIGHT JOIN reads the rows of its right-hand side that no left-hand row matched by row id in its last
        // pass; the tail read serves them from its own page frames.
        assertMemoryLeak(() -> {
            createTable();
            final String[] joins = {
                    "SELECT a.x ax, b.x bx FROM (SELECT x FROM t WHERE x <= 2) a FULL JOIN %s b ON a.x = b.x",
                    "SELECT a.x ax, b.x bx FROM (SELECT x FROM t WHERE x <= 2) a RIGHT JOIN %s b ON a.x = b.x",
                    "SELECT a.x ax, b.x bx FROM %s a RIGHT JOIN (SELECT x FROM t WHERE x >= 9_999) b ON a.x = b.x",
                    "SELECT a.x ax, b.x bx FROM %s a FULL JOIN (SELECT x FROM t WHERE x <= 2) b ON a.x = b.x",
            };
            final String tail = "(SELECT x FROM t WHERE rnd_double() < 2 LIMIT -3)";
            final String reference = "(SELECT x FROM t LIMIT -3)";
            for (String join : joins) {
                assertQuery(join.formatted(tail)).noLeakCheck().assertsPlanContaining("limit: 3");
                assertSqlCursors(join.formatted(reference), join.formatted(tail));
            }
            // the joins return the unmatched right-hand rows in the order of their hash table, so the rows are sorted
            assertQuery("SELECT * FROM (" + joins[0].formatted(tail) + ") ORDER BY ax, bx")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            ax\tbx
                            null\t9998
                            null\t9999
                            null\t10000
                            1\tnull
                            2\tnull
                            """);
            assertQuery("SELECT * FROM (" + joins[1].formatted(tail) + ") ORDER BY bx")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            ax\tbx
                            null\t9998
                            null\t9999
                            null\t10000
                            """);
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        // The first two hours are Parquet partitions; the last, the active one, stays native and holds 400 rows with
        // x % 7 = 3. The tail read decodes the Parquet frames it reaches on the query thread.
        assertMemoryLeak(() -> {
            createTable();
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T02'");
            final LongList matches = everySeventhFromThree(ROW_COUNT);
            for (long n : new long[]{400, 401, 1_429}) {
                assertQuery("SELECT x FROM t WHERE x % 7 = 3 AND rnd_double() < 2 LIMIT -" + n)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("limit: " + n)
                        .returns(xRows(tailOf(matches, n)));
            }
        });
    }

    @Test
    public void testReadParquetKeepsFilterLimit() throws Exception {
        // read_parquet() serves its row groups forward only, directly and behind the runtime-constant gate or a
        // projection, so a WHERE over it keeps the Limit over the Filter, with parallel filters on and off.
        inputRoot = root;
        assertMemoryLeak(() -> {
            writeParquetFile();
            final String expected = "id\n4998\n4999\n5000\n";
            final String[] queries = {
                    "SELECT id FROM (SELECT * FROM read_parquet('x.parquet') WHERE rnd_double() < 2 LIMIT -3)",
                    "SELECT id FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM read_parquet('x.parquet') ORDER BY ts) WHERE now() > '1970-01-01') WHERE rnd_double() < 2 LIMIT -3)",
                    "SELECT id FROM (SELECT * FROM (SELECT * FROM read_parquet('x.parquet') WHERE now() > '1970-01-01') WHERE rnd_double() < 2 LIMIT -3)",
                    "SELECT i id FROM (SELECT * FROM (SELECT id i, ts FROM read_parquet('x.parquet') WHERE now() > '1970-01-01') WHERE rnd_double() < 2 LIMIT -3)",
            };
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelFilterEnabled(isParallel);
                    for (String query : queries) {
                        assertQuery(query)
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining("Limit value: -3", "Filter filter: rnd_double()<2", "parquet page frame scan")
                                .returns(expected);
                    }
                    assertQuery("SELECT * FROM (SELECT * FROM (SELECT * FROM read_parquet('x.parquet') ORDER BY ts) WHERE now() > '1970-01-01') WHERE rnd_double() < 2 LIMIT -3")
                            .noLeakCheck()
                            .assertsPlan("""
                                    Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                        Filter filter: rnd_double()<2
                                            Filter filter: 1970-01-01T00:00:00.000000Z<now()
                                                parquet page frame scan
                                                  columns: id,ts
                                    """);
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testReuseAfterTruncateAlterDrop() throws Exception {
        // One compiled factory opens the table again on every read: it sees a truncate and new rows, asks for a new
        // compile after a column change, and fails once the table is gone.
        assertMemoryLeak(() -> {
            createTable();
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < 2 LIMIT -3")) {
                assertRows("before truncate", factory, rangeOf(9_998, ROW_COUNT));
                execute("TRUNCATE TABLE t");
                assertRows("after truncate", factory, new LongList());
                execute("INSERT INTO t (x, sym, ts) VALUES (1, 'A', 0), (2, 'A', 1_000_000), (3, 'A', 2_000_000), (4, 'A', 3_000_000), (5, 'A', 4_000_000)");
                assertRows("after insert", factory, rangeOf(3, 5));
                execute("ALTER TABLE t ADD COLUMN v INT");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected the factory to ask for a new compile");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cached query plan cannot be used because table schema has changed");
                }
            }
            try (RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < 2 LIMIT -3")) {
                assertRows("after recompile", factory, rangeOf(3, 5));
                execute("DROP TABLE t");
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected the dropped table to fail the read");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "does not exist");
                }
            }
        });
    }

    @Test
    public void testRowIdJoinOperandKeepsCopy() throws Exception {
        // A covering-index side of a SPLICE or single-threaded HORIZON JOIN has no random access of its own, so its
        // unstable WHERE keeps the copy of the rows the filter passes, under the Limit, and reads them by row id there.
        assertMemoryLeak(() -> {
            createJoinTables();
            final String side = "(SELECT * FROM %s WHERE sym = 'A' AND rnd_double() < 2 LIMIT -3)";
            final String reference = "(SELECT * FROM trades WHERE sym = 'A' LIMIT -3)";
            final String splice = "SELECT * FROM %s w SPLICE JOIN quotes q ON (w.sym = q.sym)";
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab FROM %s w "
                    + "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            // the copy sits right above the filter: under the Limit of the SPLICE JOIN side, and under the projection the
            // HORIZON JOIN puts above its left-hand side
            final String copy = """
                    Materialize
                        Filter filter: rnd_double()<2
                    """;
            try {
                for (boolean isParallelHorizon : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizon);
                    for (String join : new String[]{splice, horizon}) {
                        final String query = join.formatted(side.formatted("ci"));
                        assertQuery(query)
                                .noLeakCheck()
                                .assertsPlanContaining("Limit value: -3", copy.indent(join == splice ? 12 : 16), "CoveringIndex on: sym");
                        assertSqlCursors(join.formatted(reference), query);
                    }
                }
            } finally {
                sqlExecutionContext.setParallelHorizonJoinEnabled(configuration.isSqlParallelHorizonJoinEnabled());
            }
            // a scan of a table without row ids offers page frames but no random access too
            final String noRowIds = splice.formatted("(SELECT * FROM '*!*trades' WHERE rnd_double() < 2 LIMIT -3)");
            assertQuery(noRowIds)
                    .noLeakCheck()
                    .assertsPlanContaining("Limit value: -3", copy.indent(12));
            assertSqlCursors(splice.formatted("(SELECT * FROM trades LIMIT -3)"), noRowIds);
        });
    }

    @Test
    public void testRowIdJoinsReadTailByRowId() throws Exception {
        // A SPLICE JOIN and the single-threaded HORIZON JOIN read their left-hand rows by row id. Over a table scan the
        // tail read serves them from its own page frames, so nothing copies the rows; the parallel HORIZON JOIN cannot
        // read page frames from it and takes the single-threaded join.
        assertMemoryLeak(() -> {
            createJoinTables();
            final String tail = "(SELECT * FROM trades WHERE rnd_double() < 2 LIMIT -3)";
            final String reference = "(SELECT * FROM trades LIMIT -3)";
            final String splice = "SELECT * FROM %s w SPLICE JOIN quotes q ON (w.sym = q.sym)";
            final String horizon = "SELECT h.offset, w.sym, count() c, sum(w.price) sp, avg(q.bid) ab FROM %s w "
                    + "HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h ORDER BY 1, 2";
            // the SPLICE JOIN reads the tail read directly, the HORIZON JOIN through the projection of its left-hand side
            final String tailPlan = """
                    Filter
                      limit: 3
                      filter: rnd_double()<2
                        PageFrame
                            Row backward scan
                            Frame backward scan on: trades
                    """;
            try {
                for (boolean isParallelHorizon : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelHorizonJoinEnabled(isParallelHorizon);
                    for (String join : new String[]{splice, horizon}) {
                        final String query = join.formatted(tail);
                        assertQuery(query)
                                .noLeakCheck()
                                .assertsPlanContaining(join == splice ? "Splice Join" : "Horizon Join", tailPlan.indent(join == splice ? 8 : 12));
                        assertQuery(query)
                                .noLeakCheck()
                                .assertsPlanNotContaining("Materialize");
                        assertSqlCursors(join.formatted(reference), query);
                    }
                }
            } finally {
                sqlExecutionContext.setParallelHorizonJoinEnabled(configuration.isSqlParallelHorizonJoinEnabled());
            }
        });
    }

    @Test
    public void testRssLimitStopsUncappedTail() throws Exception {
        // At the default per-query limit, none, the RSS limit is what bounds the row id list of a LIMIT as large as
        // 2^63 - 1: 2_000_000 matches take 16 MB, past 4 MiB above the memory in use.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x, timestamp_sequence(0, 100_000) ts FROM long_sequence(2_000_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertQuery("SELECT count(), sum(x) FROM big")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tsum\n2000000\t2000001000000\n");
            try (RecordCursorFactory factory = select("SELECT x FROM big WHERE rnd_double() < 2 LIMIT -9_223_372_036_854_775_807")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 4 * 1024 * 1024);
                    try {
                        readLongs(cursor);
                        Assert.fail("expected the RSS limit to stop the read");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "global RSS memory limit exceeded");
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                }
            }
            assertQuery("SELECT x FROM big WHERE rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("limit: 3")
                    .returns("x\n1999998\n1999999\n2000000\n");
        });
    }

    @Test
    public void testSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE VIEW v AS SELECT * FROM t");
            final String tail = "(SELECT x FROM t WHERE rnd_double() < 2 LIMIT -3)";

            assertTail("WITH c AS (SELECT x FROM t WHERE rnd_double() < 2 LIMIT -3) SELECT * FROM c", "x\n9998\n9999\n10000\n");
            assertTail("SELECT * FROM " + tail + " WHERE x % 2 = 0", "x\n9998\n10000\n");
            assertTail("SELECT * FROM " + tail + " LIMIT 2", "x\n9998\n9999\n");
            assertTail("SELECT x FROM v WHERE rnd_double() < 2 LIMIT -3", "x\n9998\n9999\n10000\n");
            assertTail("SELECT count(), sum(x) FROM (SELECT x FROM t WHERE rnd_double() < 2 LIMIT -100)", "count\tsum\n100\t995050\n", "limit: 100");
            assertTail("SELECT x, row_number() OVER () rn FROM " + tail, "x\trn\n9998\t1\n9999\t2\n10000\t3\n");
            assertTail(tail + " UNION ALL (SELECT x FROM t LIMIT 3)", "x\n9998\n9999\n10000\n1\n2\n3\n");
            assertTail(tail + " EXCEPT (SELECT x FROM t WHERE x = 9_999)", "x\n9998\n10000\n");
            assertTail(tail + " INTERSECT (SELECT x FROM t WHERE x = 9_999)", "x\n9999\n");
            assertTail("SELECT x FROM t WHERE rnd_double() < 2 AND x IN (1, 2, 9_999, 10_000) LIMIT -3", "x\n2\n9999\n10000\n");

            // the last 100 rows, x = 9_901..10_000, cover ts = 9_900..9_999 s: 60 rows in minute 165, 40 in minute 166
            assertQuery("SELECT ts, count() FROM (SELECT * FROM t WHERE rnd_double() < 2 LIMIT -100) SAMPLE BY 1m")
                    .noLeakCheck()
                    .timestamp("ts")
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("limit: 100")
                    .returns("""
                            ts\tcount
                            1970-01-01T02:45:00.000000Z\t60
                            1970-01-01T02:46:00.000000Z\t40
                            """);

            // joins, with the tail read on either side
            assertTail(
                    "SELECT a.x ax, b.x bx FROM (SELECT x FROM t WHERE x <= 2) a CROSS JOIN " + tail + " b",
                    "ax\tbx\n1\t9998\n1\t9999\n1\t10000\n2\t9998\n2\t9999\n2\t10000\n"
            );
            assertTail(
                    "SELECT a.x ax, b.x bx FROM " + tail + " a CROSS JOIN (SELECT x FROM t WHERE x <= 2) b",
                    "ax\tbx\n9998\t1\n9998\t2\n9999\t1\n9999\t2\n10000\t1\n10000\t2\n"
            );
            assertTail(
                    "SELECT a.x ax, b.x bx FROM " + tail + " a JOIN (SELECT x FROM t WHERE x >= 9_999) b ON a.x = b.x",
                    "ax\tbx\n9999\t9999\n10000\t10000\n"
            );
            assertTail(
                    "SELECT a.x ax, b.x bx FROM (SELECT x FROM t WHERE x >= 9_999) a JOIN " + tail + " b ON a.x = b.x",
                    "ax\tbx\n9999\t9999\n10000\t10000\n"
            );
            assertTail(
                    "SELECT a.x ax, b.x bx FROM " + tail + " a LEFT JOIN (SELECT x FROM t WHERE x >= 9_999) b ON a.x = b.x",
                    "ax\tbx\n9998\tnull\n9999\t9999\n10000\t10000\n"
            );
            assertTail(
                    "SELECT a.x ax, b.x bx FROM (SELECT x FROM t WHERE x >= 9_997) a LEFT JOIN " + tail + " b ON a.x = b.x",
                    "ax\tbx\n9997\tnull\n9998\t9998\n9999\t9999\n10000\t10000\n"
            );
            // the rows of x = 1, 9_999 and 10_000 look up the tail rows at or before their own timestamps
            assertTail(
                    "SELECT a.x ax, b.x bx FROM (SELECT x, ts FROM t WHERE x IN (1, 9_999, 10_000)) a "
                            + "ASOF JOIN (SELECT x, ts FROM t WHERE rnd_double() < 2 LIMIT -3) b",
                    "ax\tbx\n1\tnull\n9999\t9999\n10000\t10000\n"
            );

            // bases behind a runtime-constant WHERE and a projection read their frames backward through them
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    final LongList expected = tailModel(s0, s1, rangeOf(1, ROW_COUNT), 0.5, 3);
                    Assert.assertEquals(
                            "gate, seeds " + s0 + ", " + s1,
                            expected,
                            readLongs("SELECT x FROM (SELECT * FROM (SELECT * FROM t WHERE now() > '1970-01-01') WHERE rnd_double() < 0.5 LIMIT -3)", s0, s1)
                    );
                    Assert.assertEquals(
                            "projection, seeds " + s0 + ", " + s1,
                            expected,
                            readLongs("SELECT y FROM (SELECT * FROM (SELECT x y, ts FROM t WHERE now() > '1970-01-01') WHERE rnd_double() < 0.5 LIMIT -3)", s0, s1)
                    );
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
            assertQuery("SELECT * FROM (SELECT * FROM t WHERE now() > '1970-01-01') WHERE rnd_double() < 0.5 LIMIT -3").noLeakCheck().assertsPlan("""
                    Filter
                      limit: 3
                      filter: rnd_double()<0.5
                        Filter filter: 1970-01-01T00:00:00.000000Z<now()
                            PageFrame
                                Row backward scan
                                Frame backward scan on: t
                    """);
            assertQuery("SELECT * FROM (SELECT x y, ts FROM t WHERE now() > '1970-01-01') WHERE rnd_double() < 0.5 LIMIT -3").noLeakCheck().assertsPlan("""
                    Filter
                      limit: 3
                      filter: rnd_double()<0.5
                        SelectedRecord
                            Filter filter: 1970-01-01T00:00:00.000000Z<now()
                                PageFrame
                                    Row backward scan
                                    Frame backward scan on: t
                    """);
            assertQuery("SELECT * FROM (SELECT * FROM t WHERE now() < '1970-01-01') WHERE rnd_double() < 2 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlanContaining("limit: 3", "Filter filter: now()<1970-01-01T00:00:00.000000Z")
                    .returns("x\tsym\tts\n");
        });
    }

    @Test
    public void testTimestampShuffleFilterTakesTail() throws Exception {
        // timestamp_shuffle() draws a random timestamp from the context's generator on every call, as rnd_*() do, so
        // the tail read takes it: one draw of start + nextPositiveLong() % (end - start) per row it visits, from the
        // newest row down, keeping the row when its ts is past the draw. A rewind replays the rows.
        assertMemoryLeak(() -> {
            createTable();
            final String query = "SELECT x FROM t WHERE ts > timestamp_shuffle(0, 20_000_000_000) LIMIT -3";
            assertQuery(query).noLeakCheck().assertsPlan("""
                    SelectedRecord
                        Filter
                          limit: 3
                          filter: timestamp_shuffle(0,20000000000)<ts
                            PageFrame
                                Row backward scan
                                Frame backward scan on: t
                    """);
            try {
                for (int seed = 0; seed < SEED_COUNT; seed++) {
                    final long s0 = seed * 31L + 1;
                    final long s1 = seed * 17L + 3;
                    final Rnd model = new Rnd(s0, s1);
                    final LongList expected = new LongList();
                    for (long x = ROW_COUNT; x > 0 && expected.size() < 3; x--) {
                        final long draw = model.nextPositiveLong() % 20_000_000_000L;
                        if ((x - 1) * 1_000_000L > draw) {
                            expected.add(x);
                        }
                    }
                    expected.reverse();
                    final String seeds = "seeds " + s0 + ", " + s1;
                    sqlExecutionContext.setRandom(new Rnd(s0, s1));
                    try (
                            RecordCursorFactory factory = select(query);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        Assert.assertEquals(seeds, expected, readLongs(cursor));
                        cursor.toTop();
                        Assert.assertEquals(seeds, expected, readLongs(cursor));
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWalAndOutOfOrder() throws Exception {
        // A WAL table whose second insert lands out of order in every partition reads the same tail as one written in
        // order.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tw (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("INSERT INTO tw SELECT x, ((x - 1) * 1_000_000)::TIMESTAMP FROM long_sequence(10_000) WHERE x % 2 = 0");
            drainWalQueue();
            execute("INSERT INTO tw SELECT x, ((x - 1) * 1_000_000)::TIMESTAMP FROM long_sequence(10_000) WHERE x % 2 = 1");
            drainWalQueue();
            final LongList matches = everySeventhFromThree(ROW_COUNT);
            for (long n : new long[]{3, 101, 1_429}) {
                assertQuery("SELECT x FROM tw WHERE x % 7 = 3 AND rnd_double() < 2 LIMIT -" + n)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("limit: " + n)
                        .returns(xRows(tailOf(matches, n)));
            }
        });
    }

    private static void assertCancelled(RecordCursor cursor) {
        try {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.fail("expected the cancellation to stop the read");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
            Assert.assertTrue(e.isCancellation());
        }
    }

    private static void assertRows(String what, RecordCursorFactory factory, LongList expected) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(what, expected, readLongs(cursor));
        }
    }

    // QueryProgress reads the clock as well, when the rows of a query run out, so the reads of a filter are the reads of
    // its query less those of a query whose filter reads no clock.
    private static long countQueryProgressClockReads(SqlExecutionContext context, AtomicLong clockReads, AtomicBoolean isTicking) throws SqlException {
        try (
                RecordCursorFactory factory = select("SELECT x FROM t WHERE rnd_double() < 2 LIMIT -10", context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            clockReads.set(0);
            isTicking.set(true);
            try {
                Assert.assertEquals(rangeOf(9_991, ROW_COUNT), readLongs(cursor));
            } finally {
                isTicking.set(false);
            }
            return clockReads.get();
        }
    }

    private static void createCoveringTable() throws SqlException {
        execute("CREATE TABLE ci (x LONG, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (x), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
        execute("INSERT INTO ci SELECT x, sym, ts FROM t");
    }

    private static void createJoinTables() throws SqlException {
        execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE ci (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (price), price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        final String trades = """
                ('2024-01-01T08:00:00.000000Z', 'B', 2.0),
                ('2024-01-01T08:00:05.000000Z', 'B', 4.0),
                ('2024-01-01T09:00:00.000000Z', 'A', 1.0),
                ('2024-01-01T09:00:10.000000Z', 'A', 3.0),
                ('2024-01-01T09:00:20.000000Z', 'B', 6.0),
                ('2024-01-02T09:00:00.000000Z', 'A', 5.0)""";
        execute("INSERT INTO trades VALUES " + trades);
        execute("INSERT INTO ci VALUES " + trades);
        execute("""
                INSERT INTO quotes VALUES
                    ('2024-01-01T08:00:00.000000Z', 'B', 200.0),
                    ('2024-01-01T08:00:01.000000Z', 'B', 201.0),
                    ('2024-01-01T08:00:05.000000Z', 'B', 202.0),
                    ('2024-01-01T08:00:06.000000Z', 'B', 203.0),
                    ('2024-01-01T09:00:00.000000Z', 'A', 100.0),
                    ('2024-01-01T09:00:01.000000Z', 'A', 101.0),
                    ('2024-01-01T09:00:10.000000Z', 'A', 102.0),
                    ('2024-01-01T09:00:11.000000Z', 'A', 103.0),
                    ('2024-01-01T09:00:20.000000Z', 'B', 204.0),
                    ('2024-01-02T09:00:00.000000Z', 'A', 104.0),
                    ('2024-01-02T09:00:01.000000Z', 'A', 105.0)""");
    }

    private static void createTable() throws SqlException {
        execute("""
                CREATE TABLE t AS (
                    SELECT
                        x,
                        CASE WHEN x % 3 = 0 THEN 'A' WHEN x % 3 = 1 THEN 'B' ELSE 'C' END::SYMBOL sym,
                        timestamp_sequence(0, 1_000_000) ts
                    FROM long_sequence(10_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""");
    }

    // 3, 10, 17, ...: the values of x = 1..rowCount with x % 7 = 3.
    private static LongList everySeventhFromThree(long rowCount) {
        return rangeOf(3, rowCount, 7);
    }

    // One forward evaluation of rnd_double() < p over the candidates, in their order, from a generator seeded with
    // (s0, s1): one draw per candidate, the first n matches.
    private static LongList headModel(long s0, long s1, LongList candidates, double p, long n) {
        final Rnd rnd = new Rnd(s0, s1);
        final LongList matches = new LongList();
        for (int i = 0, k = candidates.size(); i < k && matches.size() < n; i++) {
            if (rnd.nextDouble() < p) {
                matches.add(candidates.getQuick(i));
            }
        }
        return matches;
    }

    private static String planOf(RecordCursorFactory factory, SqlExecutionContext context) {
        final TextPlanSink planSink = new TextPlanSink();
        planSink.of(factory, context);
        final StringBuilder plan = new StringBuilder();
        for (int i = 1, n = planSink.getLineCount(); i <= n; i++) {
            plan.append(planSink.getLine(i)).append('\n');
        }
        return plan.toString();
    }

    private static LongList rangeOf(long lo, long hi) {
        return rangeOf(lo, hi, 1);
    }

    private static LongList rangeOf(long lo, long hi, long step) {
        final LongList values = new LongList();
        for (long v = lo; v <= hi; v += step) {
            values.add(v);
        }
        return values;
    }

    private static LongList readLongs(RecordCursor cursor) {
        final LongList values = new LongList();
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            values.add(record.getLong(0));
        }
        return values;
    }

    private static LongList readLongs(String query) throws SqlException {
        try (
                RecordCursorFactory factory = select(query);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            return readLongs(cursor);
        }
    }

    // Runs the query with the context's generator seeded with (s0, s1) and returns the first column of its rows.
    private static LongList readLongs(String query, long s0, long s1) throws SqlException {
        sqlExecutionContext.setRandom(new Rnd(s0, s1));
        return readLongs(query);
    }

    private static LongList tailOf(LongList values, long n) {
        final LongList tail = new LongList();
        for (int i = (int) Math.max(0, values.size() - Math.min(n, values.size())), k = values.size(); i < k; i++) {
            tail.add(values.getQuick(i));
        }
        return tail;
    }

    // One backward evaluation of rnd_double() < p over the candidates, from the last to the first, from a generator
    // seeded with (s0, s1): one draw per visited candidate until n of them matched, the matches in candidate order.
    private static LongList tailModel(long s0, long s1, LongList candidates, double p, int n) {
        final Rnd rnd = new Rnd(s0, s1);
        final LongList matches = new LongList();
        for (int i = candidates.size() - 1; i >= 0 && matches.size() < n; i--) {
            if (rnd.nextDouble() < p) {
                matches.add(candidates.getQuick(i));
            }
        }
        matches.reverse();
        return matches;
    }

    private static void writeParquetFile() throws Exception {
        execute("CREATE TABLE px AS (SELECT x id, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY NONE");
        try (
                Path path = new Path();
                PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader("px")
        ) {
            path.of(root).concat("x.parquet");
            PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    partitionDescriptor,
                    path,
                    ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true,
                    false,
                    1_000,
                    0,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private static String xRows(LongList values) {
        final StringBuilder rows = new StringBuilder("x\n");
        for (int i = 0, n = values.size(); i < n; i++) {
            rows.append(values.getQuick(i)).append('\n');
        }
        return rows.toString();
    }

    // Asserts the rows of a query that reads the tail of t in one of many SQL contexts: the plan carries the tail read
    // and no Limit of its own above the WHERE, and the battery's rewinds, skips and reads by row id return the same
    // rows. The contexts differ in random access and size, so the battery takes those from each factory.
    private void assertTail(String query, String expected) throws Exception {
        assertTail(query, expected, "limit: 3");
    }

    private void assertTail(String query, String expected, String limitLine) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .inferRandomAccess()
                .sizeMayVary()
                .withPlanContaining(limitLine)
                .withPlanNotContaining("Limit value: -")
                .returns(expected);
    }
}
