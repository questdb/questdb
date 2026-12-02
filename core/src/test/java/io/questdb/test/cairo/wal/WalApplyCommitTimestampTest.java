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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that {@link io.questdb.cairo.wal.ApplyWal2TableJob} fixes SQL execution {@code now}
 * using the sequencer's microsecond {@code commitTimestamp} tagged as
 * {@link io.questdb.cairo.ColumnType#TIMESTAMP_MICRO} for both {@code TIMESTAMP} and
 * {@code TIMESTAMP_NS} WAL tables, keeping {@code now()}, {@code now_ns()}, {@code today()},
 * {@code systimestamp()}, {@code systimestamp_ns()}, and TICK date variables ({@code $today},
 * {@code $now}, {@code $yesterday}, {@code $tomorrow}) aligned with non-WAL execution.
 */
public class WalApplyCommitTimestampTest extends AbstractCairoTest {

    @Test
    public void testAlterTablePartitionOperationsWhereNowOnTimestampNs() throws Exception {
        assertMemoryLeak(() -> {
            try {
                // 2026-12-02T12:00:00Z = 1_796_212_800_000_000 micros; if mistakenly tagged as
                // TIMESTAMP_NANO, it resolves to 1970-01-21T18:56:52.800000000Z.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z"));

                execute("CREATE TABLE drop_lt (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO drop_lt VALUES
                        ('2026-11-30T12:00:00.000000000Z', 1),
                        ('2026-12-02T12:00:00.000000000Z', 2)
                        """);
                drainWalQueue();
                execute("ALTER TABLE drop_lt DROP PARTITION WHERE ts < dateadd('d', -1, now())");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("drop_lt")));
                assertQuery("SELECT ts, v FROM drop_lt ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                2026-12-02T12:00:00.000000000Z\t2
                                """);

                execute("CREATE TABLE drop_gt (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO drop_gt VALUES
                        ('2026-11-29T12:00:00.000000000Z', 1),
                        ('2026-11-30T12:00:00.000000000Z', 2),
                        ('2026-12-02T12:00:00.000000000Z', 3)
                        """);
                drainWalQueue();
                execute("ALTER TABLE drop_gt DROP PARTITION WHERE ts > dateadd('d', -1, now())");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("drop_gt")));
                assertQuery("SELECT ts, v FROM drop_gt ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                2026-11-29T12:00:00.000000000Z\t1
                                2026-11-30T12:00:00.000000000Z\t2
                                """);

                execute("CREATE TABLE drop_today (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO drop_today VALUES
                        ('1970-01-21T12:00:00.000000000Z', 1),
                        ('2026-11-30T12:00:00.000000000Z', 2),
                        ('2026-12-02T12:00:00.000000000Z', 3)
                        """);
                drainWalQueue();
                execute("ALTER TABLE drop_today DROP PARTITION WHERE ts IN '$today'");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("drop_today")));
                assertQuery("SELECT ts, v FROM drop_today ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                1970-01-21T12:00:00.000000000Z\t1
                                2026-11-30T12:00:00.000000000Z\t2
                                """);

                execute("CREATE TABLE detach_lt (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO detach_lt VALUES
                        ('2026-11-30T12:00:00.000000000Z', 1),
                        ('2026-12-02T12:00:00.000000000Z', 2)
                        """);
                drainWalQueue();
                execute("ALTER TABLE detach_lt DETACH PARTITION WHERE ts < dateadd('d', -1, now())");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("detach_lt")));
                assertQuery("SELECT ts, v FROM detach_lt ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                2026-12-02T12:00:00.000000000Z\t2
                                """);

                execute("CREATE TABLE conv_lt (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO conv_lt VALUES
                        ('2026-11-30T12:00:00.000000000Z', 1),
                        ('2026-12-02T12:00:00.000000000Z', 2)
                        """);
                drainWalQueue();
                execute("ALTER TABLE conv_lt CONVERT PARTITION TO PARQUET WHERE ts < dateadd('d', -1, now())");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("conv_lt")));
                assertQuery("SELECT name, isParquet FROM table_partitions('conv_lt') ORDER BY name")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                name\tisParquet
                                2026-11-30\ttrue
                                2026-12-02\tfalse
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBoundaryCommitTimestampsOnTimestampNsWalUpdate() throws Exception {
        assertMemoryLeak(() -> {
            try {
                // Epoch day commitTimestamp (1970-01-01T12:00:00Z), pre-epoch negative commitTimestamp
                // on a non-designated TIMESTAMP_NS column, and upper-bound year 2261
                // (NanosTimestampDriver.MAX_NANO_YEAR) verify zero scaling drift or overflow.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("1970-01-01T12:00:00.000000Z"));
                execute("CREATE TABLE ns_bounds (ts TIMESTAMP_NS, ts_pre TIMESTAMP_NS, v INT, ts_now TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO ns_bounds VALUES
                        ('1970-01-01T08:00:00.000000000Z', '1969-12-31T08:00:00.000000000Z', 1, NULL),
                        ('1970-01-02T08:00:00.000000000Z', '1970-01-01T08:00:00.000000000Z', 1, NULL),
                        ('2261-12-31T08:00:00.000000000Z', '2261-12-31T08:00:00.000000000Z', 1, NULL)
                        """);
                drainWalQueue();

                update("UPDATE ns_bounds SET v = 10, ts_now = now_ns() WHERE ts IN '$today'");
                drainWalQueue();
                assertQuery("SELECT ts, v, ts_now FROM ns_bounds ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv\tts_now
                                1970-01-01T08:00:00.000000000Z\t10\t1970-01-01T12:00:00.000000000Z
                                1970-01-02T08:00:00.000000000Z\t1\t
                                2261-12-31T08:00:00.000000000Z\t1\t
                                """);

                // Pre-epoch negative commitTimestamp (-12h in micros) matched against non-designated TIMESTAMP_NS.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("1969-12-31T12:00:00.000000Z"));
                update("UPDATE ns_bounds SET v = 11, ts_now = now_ns() WHERE ts_pre IN '$today'");
                drainWalQueue();

                // Upper-bound commitTimestamp in MAX_NANO_YEAR (2261-12-31T12:00:00Z).
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2261-12-31T12:00:00.000000Z"));
                update("UPDATE ns_bounds SET v = 20, ts_now = now_ns() WHERE ts IN '$today'");
                drainWalQueue();

                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("ns_bounds")));
                assertQuery("SELECT ts, v, ts_now FROM ns_bounds ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv\tts_now
                                1970-01-01T08:00:00.000000000Z\t11\t1969-12-31T12:00:00.000000000Z
                                1970-01-02T08:00:00.000000000Z\t1\t
                                2261-12-31T08:00:00.000000000Z\t20\t2261-12-31T12:00:00.000000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMixedTimestampColumnsAndScalarSubqueryAcrossWalTables() throws Exception {
        assertMemoryLeak(() -> {
            try {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z"));

                // TIMESTAMP_NS WAL table with a non-designated TIMESTAMP (micros) column
                execute("CREATE TABLE ns_with_us (ts TIMESTAMP_NS, ts_us TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO ns_with_us VALUES
                        ('1970-01-21T12:00:00.000000000Z', '1970-01-21T12:00:00.000000Z', 1),
                        ('2026-12-01T12:00:00.000000000Z', '2026-12-02T10:00:00.000000Z', 1),
                        ('2026-12-02T12:00:00.000000000Z', '2026-12-01T10:00:00.000000Z', 1)
                        """);

                // TIMESTAMP (micros) WAL table with a non-designated TIMESTAMP_NS column
                execute("CREATE TABLE us_with_ns (ts TIMESTAMP, ts_ns TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO us_with_ns VALUES
                        ('1970-01-21T12:00:00.000000Z', '1970-01-21T12:00:00.000000000Z', 1),
                        ('2026-12-01T12:00:00.000000Z', '2026-12-02T10:00:00.000000000Z', 1),
                        ('2026-12-02T12:00:00.000000Z', '2026-12-01T10:00:00.000000000Z', 1)
                        """);
                drainWalQueue();

                // Queue updates on both tables so the same ApplyWal2TableJob / OperationExecutor
                // alternates between TIMESTAMP_NS and TIMESTAMP tables in a single drain,
                // including self-referencing scalar subqueries on the mixed-precision column.
                update("UPDATE ns_with_us SET v = 10 WHERE ts_us IN '$today'");
                update("UPDATE us_with_ns SET v = 20 WHERE ts_ns IN '$today'");
                update("UPDATE ns_with_us SET v = v + 100 WHERE ts IN '$today' AND 1 = (SELECT count() FROM ns_with_us WHERE ts_us IN '$today')");
                update("UPDATE us_with_ns SET v = v + 200 WHERE ts IN '$today' AND 1 = (SELECT count() FROM us_with_ns WHERE ts_ns IN '$today')");
                drainWalQueue();

                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("ns_with_us")));
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("us_with_ns")));

                assertQuery("SELECT ts, ts_us, v FROM ns_with_us ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tts_us\tv
                                1970-01-21T12:00:00.000000000Z\t1970-01-21T12:00:00.000000Z\t1
                                2026-12-01T12:00:00.000000000Z\t2026-12-02T10:00:00.000000Z\t10
                                2026-12-02T12:00:00.000000000Z\t2026-12-01T10:00:00.000000Z\t101
                                """);

                assertQuery("SELECT ts, ts_ns, v FROM us_with_ns ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tts_ns\tv
                                1970-01-21T12:00:00.000000Z\t1970-01-21T12:00:00.000000000Z\t1
                                2026-12-01T12:00:00.000000Z\t2026-12-02T10:00:00.000000000Z\t20
                                2026-12-02T12:00:00.000000Z\t2026-12-01T10:00:00.000000000Z\t201
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testParallelWalApplyAndJitModesOnTimestampNsUpdate() throws Exception {
        assertMemoryLeak(() -> {
            try {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z"));
                int idx = 0;
                for (String parallel : new String[]{"false", "true"}) {
                    for (String jit : new String[]{"off", "on"}) {
                        setProperty(PropertyKey.CAIRO_WAL_APPLY_PARALLEL_SQL_ENABLED, parallel);
                        setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, jit);
                        final String table = "ns_mode_" + (idx++);
                        execute("CREATE TABLE " + table + " (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        execute("INSERT INTO " + table + " VALUES "
                                + "('1970-01-21T12:00:00.000000000Z', '1970-01-21T12:00:00.000000000Z', 1), "
                                + "('2026-12-01T12:00:00.000000000Z', '2026-12-02T09:00:00.000000000Z', 1), "
                                + "('2026-12-02T11:30:00.000000000Z', '2026-12-01T09:00:00.000000000Z', 1)");
                        drainWalQueue();

                        // Designated interval scan, monotonic TICK inversion (date_trunc),
                        // and non-designated row filter (JIT CompiledFilterTickBounds when enabled).
                        update("UPDATE " + table + " SET v = v + 10 WHERE ts IN '$today'");
                        update("UPDATE " + table + " SET v = v + 100 WHERE date_trunc('day', ts) IN '$today'");
                        update("UPDATE " + table + " SET v = v + 1000 WHERE ts2 IN '$today'");
                        drainWalQueue();

                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(table)));
                        assertQuery("SELECT ts, v FROM " + table + " ORDER BY ts")
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .returns("""
                                        ts\tv
                                        1970-01-21T12:00:00.000000000Z\t1
                                        2026-12-01T12:00:00.000000000Z\t1001
                                        2026-12-02T11:30:00.000000000Z\t111
                                        """);
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampNsWalUpdateDateVariablesResolveAtCommitTime() throws Exception {
        assertMemoryLeak(() -> {
            try {
                final long commitDay = MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z");
                final long nextDay = MicrosFormatUtils.parseTimestamp("2026-12-03T03:00:00.000000Z");
                setCurrentMicros(commitDay);

                execute("CREATE TABLE ns_tick (ts TIMESTAMP_NS, v_today INT, v_now INT, v_not_today INT, v_yest INT, v_tom INT, v_bind INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO ns_tick VALUES
                        ('1970-01-21T18:30:00.000000000Z', 1, 1, 1, 1, 1, 1),
                        ('2026-12-01T12:00:00.000000000Z', 1, 1, 1, 1, 1, 1),
                        ('2026-12-02T08:00:00.000000000Z', 1, 1, 1, 1, 1, 1),
                        ('2026-12-02T11:30:00.000000000Z', 1, 1, 1, 1, 1, 1),
                        ('2026-12-03T08:00:00.000000000Z', 1, 1, 1, 1, 1, 1)
                        """);
                drainWalQueue();

                // Queue all updates on 2026-12-02T12:00:00Z.
                update("UPDATE ns_tick SET v_today = 2 WHERE ts IN '$today'");
                update("UPDATE ns_tick SET v_now = 2 WHERE ts IN '$now - 1h..$now'");
                update("UPDATE ns_tick SET v_not_today = 2 WHERE ts NOT IN '$today'");
                update("UPDATE ns_tick SET v_yest = 2 WHERE ts IN '$yesterday'");
                update("UPDATE ns_tick SET v_tom = 2 WHERE ts IN '$tomorrow'");
                bindVariableService.clear();
                bindVariableService.setStr(0, "$now - 1h..$now");
                try {
                    update("UPDATE ns_tick SET v_bind = 2 WHERE ts IN $1");
                } finally {
                    bindVariableService.clear();
                }

                // Advance clock to the next day before WAL apply runs: every update must
                // still resolve against its 2026-12-02T12:00:00Z commitTimestamp.
                setCurrentMicros(nextDay);
                drainWalQueue();

                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("ns_tick")));
                assertQuery("SELECT ts, v_today, v_now, v_not_today, v_yest, v_tom, v_bind FROM ns_tick ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv_today\tv_now\tv_not_today\tv_yest\tv_tom\tv_bind
                                1970-01-21T18:30:00.000000000Z\t1\t1\t2\t1\t1\t1
                                2026-12-01T12:00:00.000000000Z\t1\t1\t2\t2\t1\t1
                                2026-12-02T08:00:00.000000000Z\t2\t1\t1\t1\t1\t1
                                2026-12-02T11:30:00.000000000Z\t2\t2\t1\t1\t1\t2
                                2026-12-03T08:00:00.000000000Z\t1\t1\t2\t1\t2\t1
                                """);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampNsWalUpdateExplainPlans() throws Exception {
        // Verify the compiled WAL-apply execution plans on a TIMESTAMP_NS WAL table when the clock
        // is fixed with microsecond commitTimestamp and ColumnType.TIMESTAMP_MICRO:
        //  1) interval scans resolve to 2026-12-02 nanosecond bounds (not 1970-01-21);
        //  2) now() retains TIMESTAMP (microsecond) type in VirtualRecord (matching BYPASS WAL).
        assertMemoryLeak(() -> {
            final long commitMicros = MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z");
            setCurrentMicros(commitMicros);
            sqlExecutionContext.initNow();
            try {
                final String cols = "(ts TIMESTAMP_NS, v INT, u_now TIMESTAMP, u_now_ns TIMESTAMP_NS, now_as_long LONG) TIMESTAMP(ts) PARTITION BY DAY ";
                execute("CREATE TABLE w_ns_plan " + cols + "WAL");
                execute("CREATE TABLE nw_ns_plan " + cols + "BYPASS WAL");
                drainWalQueue();

                try (SqlExecutionContextImpl walApplyCtx = new SqlExecutionContextImpl(engine, 1) {
                    @Override
                    public boolean isWalApplication() {
                        return true;
                    }
                }) {
                    walApplyCtx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null);
                    walApplyCtx.setParallelFilterEnabled(false);
                    walApplyCtx.setNowAndFixClock(commitMicros, ColumnType.TIMESTAMP_MICRO);

                    assertQuery("UPDATE w_ns_plan SET v = 2 WHERE ts IN '$today'")
                            .noLeakCheck()
                            .withContext(walApplyCtx)
                            .assertsPlan("""
                                    Update table: w_ns_plan
                                        VirtualRecord
                                          functions: [2]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: w_ns_plan
                                                  intervals: [("2026-12-02T00:00:00.000000000Z","2026-12-02T23:59:59.999999999Z")]
                                    """);

                    assertQuery("UPDATE w_ns_plan SET v = 2 WHERE ts IN '$now - 1h..$now'")
                            .noLeakCheck()
                            .withContext(walApplyCtx)
                            .assertsPlan("""
                                    Update table: w_ns_plan
                                        VirtualRecord
                                          functions: [2]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: w_ns_plan
                                                  intervals: [("2026-12-02T11:00:00.000000000Z","2026-12-02T12:00:00.000000000Z")]
                                    """);

                    assertQuery("UPDATE w_ns_plan SET v = 2 WHERE ts IN today()")
                            .noLeakCheck()
                            .withContext(walApplyCtx)
                            .assertsPlan("""
                                    Update table: w_ns_plan
                                        VirtualRecord
                                          functions: [2]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: w_ns_plan
                                                  intervals: [("2026-12-02T00:00:00.000000000Z","2026-12-02T23:59:59.999999999Z")]
                                    """);

                    assertQuery("UPDATE w_ns_plan SET u_now = now(), u_now_ns = now_ns(), now_as_long = cast(now() as long) WHERE ts IN '$today'")
                            .noLeakCheck()
                            .withContext(walApplyCtx)
                            .assertsPlan("""
                                    Update table: w_ns_plan
                                        VirtualRecord
                                          functions: [now(),now_ns(),now()::long]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: w_ns_plan
                                                  intervals: [("2026-12-02T00:00:00.000000000Z","2026-12-02T23:59:59.999999999Z")]
                                    """);

                    // BYPASS WAL produces the identical VirtualRecord functions and nanosecond interval.
                    assertQuery("UPDATE nw_ns_plan SET u_now = now(), u_now_ns = now_ns(), now_as_long = cast(now() as long) WHERE ts IN '$today'")
                            .noLeakCheck()
                            .assertsPlan("""
                                    Update table: nw_ns_plan
                                        VirtualRecord
                                          functions: [now(),now_ns(),now()::long]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: nw_ns_plan
                                                  intervals: [("2026-12-02T00:00:00.000000000Z","2026-12-02T23:59:59.999999999Z")]
                                    """);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampNsWalUpdateNowAndTodayParityWithNonWal() throws Exception {
        assertMemoryLeak(() -> {
            try {
                // 2026-12-02T12:00:00.000000Z = 1_796_212_800_000_000 micros.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z"));
                final String expected = """
                        ts\tv_today\tv_today_tz\tv_now_ns\tv_now_arith\tts_now\tts_now_ns\tts_sys\tts_sys_ns\tts_ns_from_now\tts_us_from_now_ns\tnow_as_long
                        1970-01-21T18:56:52.800000000Z\t1\t1\t2\t2\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t1796212800000000
                        2026-12-02T04:30:00.000000000Z\t2\t1\t2\t2\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t1796212800000000
                        2026-12-02T11:58:00.000000000Z\t2\t2\t2\t2\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t1796212800000000
                        2026-12-02T11:59:30.000000000Z\t2\t2\t2\t1\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t1796212800000000
                        2026-12-02T12:01:00.000000000Z\t2\t2\t1\t1\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000000Z\t2026-12-02T12:00:00.000000Z\t1796212800000000
                        """;

                for (boolean wal : new boolean[]{false, true}) {
                    final String table = wal ? "ns_wal_funcs" : "ns_nonwal_funcs";
                    execute("CREATE TABLE " + table
                            + " (ts TIMESTAMP_NS, v_today INT, v_today_tz INT, v_now_ns INT, v_now_arith INT,"
                            + " ts_now TIMESTAMP, ts_now_ns TIMESTAMP_NS, ts_sys TIMESTAMP, ts_sys_ns TIMESTAMP_NS,"
                            + " ts_ns_from_now TIMESTAMP_NS, ts_us_from_now_ns TIMESTAMP, now_as_long LONG)"
                            + " TIMESTAMP(ts) PARTITION BY DAY" + (wal ? " WAL" : " BYPASS WAL"));
                    execute("INSERT INTO " + table + " VALUES "
                            // Sentinel at 1970-01-21
                            + "('1970-01-21T18:56:52.800000000Z', 1, 1, 1, 1, NULL, NULL, NULL, NULL, NULL, NULL, 0), "
                            // 2026-12-02 UTC, still 2026-12-01 in America/New_York (UTC-5)
                            + "('2026-12-02T04:30:00.000000000Z', 1, 1, 1, 1, NULL, NULL, NULL, NULL, NULL, NULL, 0), "
                            // 2 minutes before now (matches ts < now() - 60_000_000)
                            + "('2026-12-02T11:58:00.000000000Z', 1, 1, 1, 1, NULL, NULL, NULL, NULL, NULL, NULL, 0), "
                            // 30 seconds before now (must NOT match ts < now() - 60_000_000; catches TIMESTAMP_NANO now() regression)
                            + "('2026-12-02T11:59:30.000000000Z', 1, 1, 1, 1, NULL, NULL, NULL, NULL, NULL, NULL, 0), "
                            // 1 minute after now (must NOT match ts <= now_ns())
                            + "('2026-12-02T12:01:00.000000000Z', 1, 1, 1, 1, NULL, NULL, NULL, NULL, NULL, NULL, 0)");
                    if (wal) {
                        drainWalQueue();
                    }

                    update("UPDATE " + table + " SET v_today = 2 WHERE ts IN today()");
                    update("UPDATE " + table + " SET v_today_tz = 2 WHERE ts IN today('America/New_York')");
                    update("UPDATE " + table + " SET v_now_ns = 2 WHERE ts <= now_ns()");
                    update("UPDATE " + table + " SET v_now_arith = 2 WHERE ts < now() - 60_000_000");
                    update("UPDATE " + table
                            + " SET ts_now = now(), ts_now_ns = now_ns(), ts_sys = systimestamp(), ts_sys_ns = systimestamp_ns(),"
                            + " ts_ns_from_now = now(), ts_us_from_now_ns = now_ns(), now_as_long = now()::LONG");
                    if (wal) {
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(table)));
                    }

                    assertQuery("SELECT ts, v_today, v_today_tz, v_now_ns, v_now_arith,"
                            + " ts_now, ts_now_ns, ts_sys, ts_sys_ns, ts_ns_from_now, ts_us_from_now_ns, now_as_long"
                            + " FROM " + table + " ORDER BY ts")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns(expected);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampNsWalUpdatePreservesCommitTimestampAcrossRename() throws Exception {
        assertMemoryLeak(() -> {
            try {
                final long commitDay = MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z");
                final long nextDay = MicrosFormatUtils.parseTimestamp("2026-12-03T12:00:00.000000Z");
                setCurrentMicros(commitDay);

                execute("CREATE TABLE ns_orig (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO ns_orig VALUES
                        ('1970-01-21T12:00:00.000000000Z', 1),
                        ('2026-12-02T10:00:00.000000000Z', 1),
                        ('2026-12-03T10:00:00.000000000Z', 1)
                        """);
                drainWalQueue();

                // Queue UPDATE on day 1, then rename the table on day 2 before WAL apply runs.
                update("UPDATE ns_orig SET v = 99 WHERE ts IN '$today'");
                setCurrentMicros(nextDay);
                execute("RENAME TABLE ns_orig TO ns_renamed");
                drainWalQueue();

                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("ns_renamed")));
                assertQuery("SELECT ts, v FROM ns_renamed ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                1970-01-21T12:00:00.000000000Z\t1
                                2026-12-02T10:00:00.000000000Z\t99
                                2026-12-03T10:00:00.000000000Z\t1
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }
}
