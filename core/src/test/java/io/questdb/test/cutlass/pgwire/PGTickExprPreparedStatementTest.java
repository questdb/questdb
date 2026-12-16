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

package io.questdb.test.cutlass.pgwire;

import io.questdb.DefaultFactoryProvider;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.jit.JitUtil;
import io.questdb.std.Chars;
import io.questdb.std.LongList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * The extended protocol compiles a statement at Parse using the "now" of Parse, and sets "now"
 * again at the Execute that runs it. A tick expression whose date variables resolve against an
 * earlier Parse-time "now" fails nothing as the statement compiles, and the statement runs against
 * the "now" of each Execute.
 */
public class PGTickExprPreparedStatementTest extends BasePGTest {
    private static final long NOW_0300 = MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z");
    private static final long NOW_1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");

    @Test
    public void testAlterPartitionReversedNotInOnReadOnlyPartition() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            setCurrentMicros(NOW_1200);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t_pg_ro (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("INSERT INTO t_pg_ro VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
            }
            drainWalQueue();
            try (TableWriter w = getWriter("t_pg_ro")) {
                w.getTxWriter().setPartitionReadOnly(0, true);
                w.bumpPartitionTableVersion();
                w.commit();
            }

            final String bracketLit = "ALTER TABLE t_pg_ro DETACH PARTITION WHERE ts NOT IN '[$tomorrow..$yesterday]T[00..01]:00'";
            final String runtimeConst = "ALTER TABLE t_pg_ro DETACH PARTITION WHERE ts NOT IN concat('[$tomorrow..$yesterday]', left(to_str(now(), 'yyyy'), 0))";
            final String validNotIn = "ALTER TABLE t_pg_ro DETACH PARTITION WHERE ts NOT IN '2024-01-02'";

            final Object[][] cases = {
                    {bracketLit, "Invalid date range: start is after end", bracketLit.indexOf('\'') + 1},
                    {runtimeConst, "Invalid date range: start is after end", runtimeConst.indexOf("concat") + 1},
                    {validNotIn, "cannot detach partition, partition is read-only [table=t_pg_ro, partition=2024-01-01]", validNotIn.indexOf("ts NOT IN") + 1}
            };
            for (Object[] c : cases) {
                final String sql = (String) c[0];
                final String expectedMsg = (String) c[1];
                final int expectedPos = (Integer) c[2];
                try (Statement st = connection.createStatement()) {
                    st.execute(sql);
                    Assert.fail("Simple query must fail: " + sql);
                } catch (PSQLException e) {
                    Assert.assertNotNull(e.getServerErrorMessage());
                    TestUtils.assertEquals(expectedMsg, e.getServerErrorMessage().getMessage());
                    Assert.assertEquals(expectedPos, e.getServerErrorMessage().getPosition());
                }
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    ps.execute();
                    Assert.fail("Prepared statement must fail: " + sql);
                } catch (PSQLException e) {
                    Assert.assertNotNull(e.getServerErrorMessage());
                    TestUtils.assertEquals(expectedMsg, e.getServerErrorMessage().getMessage());
                    Assert.assertEquals(expectedPos, e.getServerErrorMessage().getPosition());
                }
            }
        });
    }

    @Test
    public void testAlterPartitionDeferredBindFailsClosedAtWalApply() throws Exception {
        // Deferred PGWire extended-protocol binds on WAL ALTER TABLE ... DROP/DETACH/CONVERT
        // PARTITION WHERE pass Parse while $1 is null and reach WAL apply with the bound value.
        // Malformed, empty, and invalid-timezone values fail closed at WAL apply (suspending the
        // table with every partition intact) rather than turning NOT IN into match-all. Over-limit
        // and overflow values and reversed date-variable ranges at 03:00 fail closed as
        // WAL-recoverable without suspending, and valid ranges execute at 12:00.
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            setCurrentMicros(NOW_1200);
            final String[][] badCases = {
                    {"pg_b1_drop_mal", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN ?", "not-a-timestamp"},
                    {"pg_b1_drop_empty", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN ?", ""},
                    {"pg_b1_drop_tz", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN ?", "2024-01-02@Invalid/Zone"},
                    {"pg_b1_drop_notp", "TIMESTAMP", "DROP PARTITION WHERE NOT (ts IN ?)", "not-a-timestamp"},
                    {"pg_b1_detach_mal", "TIMESTAMP", "DETACH PARTITION WHERE ts NOT IN ?", "not-a-timestamp"},
                    {"pg_b1_conv_mal", "TIMESTAMP", "CONVERT PARTITION TO PARQUET WHERE ts NOT IN ?", "not-a-timestamp"},
                    {"pg_b1_pos_mal", "TIMESTAMP", "DROP PARTITION WHERE ts IN ?", "not-a-timestamp"},
                    {"pg_b1_ns_mal", "TIMESTAMP_NS", "DROP PARTITION WHERE ts NOT IN ?", "not-a-timestamp"}
            };
            final String[][] limitCases = {
                    {"pg_b1_drop_lim", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN ?", "[$today..$today + 2000d]T09:00"},
                    {"pg_b1_drop_lim_in", "TIMESTAMP", "DROP PARTITION WHERE ts IN ?", "[$today..$today + 2000d]T09:00"},
                    {"pg_b1_detach_lim", "TIMESTAMP", "DETACH PARTITION WHERE ts NOT IN ?", "[$today..$today + 2000d]T09:00"},
                    {"pg_b1_conv_lim", "TIMESTAMP", "CONVERT PARTITION TO PARQUET WHERE ts NOT IN ?", "[$today..$today + 2000d]T09:00"},
                    {"pg_b1_drop_ovf", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN ?", "2025-01-10T09:00;292222y"},
                    {"pg_b1_drop_rep", "TIMESTAMP", "DROP PARTITION WHERE ts IN ?", "2024-01-01;1h;1s;5000000"},
                    {"pg_b1_ns_lim", "TIMESTAMP_NS", "DROP PARTITION WHERE ts NOT IN ?", "2262-04-10T09:00;2d"}
            };

            try (Statement st = connection.createStatement()) {
                for (String[] c : badCases) {
                    createHourlyWalTable(st, c[0], c[1]);
                }
                for (String[] c : limitCases) {
                    createHourlyWalTable(st, c[0], c[1]);
                }
                createHourlyWalTable(st, "pg_b1_rev_bind", "TIMESTAMP");
                createHourlyWalTable(st, "pg_b1_not_in_lit", "TIMESTAMP");
            }
            drainWalQueue();

            for (String[] c : badCases) {
                try (PreparedStatement ps = connection.prepareStatement("ALTER TABLE " + c[0] + " " + c[2])) {
                    Assert.assertNotNull(ps.getParameterMetaData());
                    ps.setString(1, c[3]);
                    ps.execute();
                }
            }
            for (String[] c : limitCases) {
                try (PreparedStatement ps = connection.prepareStatement("ALTER TABLE " + c[0] + " " + c[2])) {
                    Assert.assertNotNull(ps.getParameterMetaData());
                    ps.setString(1, c[3]);
                    ps.execute();
                }
            }
            drainWalQueue();

            for (String[] c : badCases) {
                final TableToken token = engine.verifyTableName(c[0]);
                Assert.assertTrue(c[0] + " must suspend on bad deferred bind", engine.getTableSequencerAPI().isSuspended(token));
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals(c[0] + " partitions intact", 4, reader.getPartitionCount());
                    Assert.assertEquals(c[0] + " rows intact", 4L, reader.size());
                    for (int i = 0; i < 4; i++) {
                        Assert.assertFalse(c[0] + " must not convert to parquet", reader.getTxFile().isPartitionParquet(i));
                    }
                }
            }
            for (String[] c : limitCases) {
                final TableToken token = engine.verifyTableName(c[0]);
                Assert.assertFalse(c[0] + " must not suspend on over-limit deferred bind", engine.getTableSequencerAPI().isSuspended(token));
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
                Assert.assertEquals(c[0] + " writerTxn must catch up to sequencerTxn", seqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals(c[0] + " partitions intact", 4, reader.getPartitionCount());
                    Assert.assertEquals(c[0] + " rows intact", 4L, reader.size());
                    for (int i = 0; i < 4; i++) {
                        Assert.assertFalse(c[0] + " must not convert to parquet", reader.getTxFile().isPartitionParquet(i));
                    }
                }
                try (Statement st = connection.createStatement()) {
                    st.execute("INSERT INTO " + c[0] + " VALUES ('2024-01-02T14:00:00.000000Z', 5)");
                }
            }
            drainWalQueue();
            for (String[] c : limitCases) {
                Assert.assertFalse(c[0] + " must stay unsuspended after follow-up insert", engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(c[0])));
                assertTableVs(connection, c[0], "v[INTEGER]\n1\n2\n3\n4\n5\n");
            }

            // Reversed date-variable range in a deferred bind at 03:00 drops nothing and keeps the
            // table unsuspended; re-executing at 12:00 drops only the partitions outside 09:30..12:00.
            final TableToken revToken = engine.verifyTableName("pg_b1_rev_bind");
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE pg_b1_rev_bind DROP PARTITION WHERE ts NOT IN ?"
            )) {
                currentMicros = NOW_0300;
                Assert.assertNotNull(ps.getParameterMetaData());
                ps.setString(1, "$today + 570m..$now");
                ps.execute();
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(revToken));
                assertTableVs(connection, "pg_b1_rev_bind", "v[INTEGER]\n1\n2\n3\n4\n");

                currentMicros = NOW_1200;
                ps.setString(1, "$today + 570m..$now");
                ps.execute();
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(revToken));
                assertTableVs(connection, "pg_b1_rev_bind", "v[INTEGER]\n2\n3\n");
            }

            // Prepared NOT IN literal parsed at 03:00 and executed at 12:00 drops only partitions
            // outside 09:30..12:00 (08:00 and 13:00), keeping 10:00 and 11:00.
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE pg_b1_not_in_lit DROP PARTITION WHERE ts NOT IN '$today + 570m..$now'"
            )) {
                describeParameterAt0300ThenAdvanceTo1200(ps);
                ps.execute();
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("pg_b1_not_in_lit")));
            assertTableVs(connection, "pg_b1_not_in_lit", "v[INTEGER]\n2\n3\n");
        });
    }

    @Test
    public void testAlterPartitionPreparedBeforeRangeStartRunsAfterIt() throws Exception {
        // WAL ALTER TABLE ... DROP/CONVERT/DETACH PARTITION WHERE compiles at PG Parse using the
        // Parse-time clock (03:00). It must not fail Parse when the range starts after 03:00, and
        // Execute must apply the WAL alter against the 12:00 clock.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            setCurrentMicros(NOW_1200);
            try (Statement st = connection.createStatement()) {
                for (String name : new String[]{
                        "t_pg_drop", "t_pg_conv", "t_pg_det", "t_pg_max",
                        "t_raw_drop", "t_raw_conv", "t_raw_det", "t_raw_max"
                }) {
                    createHourlyWalTable(st, name, "TIMESTAMP");
                }
                createHourlyWalTable(st, "t_pg_drop_ns", "TIMESTAMP_NS");
            }
            drainWalQueue();

            // 1. pgjdbc extended protocol: Parse + Describe at 03:00, Execute at 12:00.
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE t_pg_drop DROP PARTITION WHERE ts IN '$today + 570m..$now'"
            )) {
                describeParameterAt0300ThenAdvanceTo1200(ps);
                ps.execute();
            }
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE t_pg_drop_ns DROP PARTITION WHERE ts IN '$today + 570m..$now'"
            )) {
                describeParameterAt0300ThenAdvanceTo1200(ps);
                ps.execute();
            }
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE t_pg_conv CONVERT PARTITION TO PARQUET WHERE ts IN '$today + 570m..$now'"
            )) {
                describeParameterAt0300ThenAdvanceTo1200(ps);
                ps.execute();
            }
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE t_pg_det DETACH PARTITION WHERE ts IN '$today + 570m..$now'"
            )) {
                describeParameterAt0300ThenAdvanceTo1200(ps);
                ps.execute();
            }
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE t_pg_max DROP PARTITION WHERE ts IN '[$now..$today + 1024d]T09:00'"
            )) {
                ps.execute();
            }
            drainWalQueue();

            assertTableVs(connection, "t_pg_drop", "v[INTEGER]\n1\n4\n");
            assertTableVs(connection, "t_pg_drop_ns", "v[INTEGER]\n1\n4\n");
            assertTableVs(connection, "t_pg_det", "v[INTEGER]\n1\n4\n");
            assertTableVs(connection, "t_pg_max", "v[INTEGER]\n1\n2\n3\n4\n");
            assertPartitionParquetFlags(
                    connection,
                    "t_pg_conv",
                    """
                            name[VARCHAR],isParquet[BIT]
                            2024-01-02T08,false
                            2024-01-02T10,true
                            2024-01-02T11,true
                            2024-01-02T13,false
                            """
            );

            // Convert back to native with Parse at 03:00 and Execute at 12:00.
            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE t_pg_conv CONVERT PARTITION TO NATIVE WHERE ts IN '$today + 570m..$now'"
            )) {
                describeParameterAt0300ThenAdvanceTo1200(ps);
                ps.execute();
            }
            drainWalQueue();
            assertPartitionParquetFlags(
                    connection,
                    "t_pg_conv",
                    """
                            name[VARCHAR],isParquet[BIT]
                            2024-01-02T08,false
                            2024-01-02T10,false
                            2024-01-02T11,false
                            2024-01-02T13,false
                            """
            );

            // Malformed literal still fails at Parse time (03:00).
            currentMicros = NOW_0300;
            final String badSql = "ALTER TABLE t_pg_max DROP PARTITION WHERE ts IN '$today;1x'";
            try (PreparedStatement ps = connection.prepareStatement(badSql)) {
                ps.getParameterMetaData();
                Assert.fail("malformed literal must fail");
            } catch (PSQLException e) {
                Assert.assertNotNull(e.getServerErrorMessage());
                TestUtils.assertEquals("Invalid duration unit: x", e.getServerErrorMessage().getMessage());
                Assert.assertEquals(badSql.indexOf('\'') + 1, e.getServerErrorMessage().getPosition());
            }

            // 2. Raw PG v3 two-phase extended protocol: Parse at 03:00, Bind + Execute at 12:00.
            try (
                    RawPGClient rawDrop = new RawPGClient(port);
                    RawPGClient rawConv = new RawPGClient(port);
                    RawPGClient rawDet = new RawPGClient(port);
                    RawPGClient rawMax = new RawPGClient(port)
            ) {
                currentMicros = NOW_0300;
                rawDrop.parseOrFail("s_drop", "ALTER TABLE t_raw_drop DROP PARTITION WHERE ts IN '$today + 570m..$now'");
                rawConv.parseOrFail("s_conv", "ALTER TABLE t_raw_conv CONVERT PARTITION TO PARQUET WHERE ts IN '$today + 570m..$now'");
                rawDet.parseOrFail("s_det", "ALTER TABLE t_raw_det DETACH PARTITION WHERE ts IN '$today + 570m..$now'");

                currentMicros = NOW_1200;
                rawDrop.bindExecuteOrFail("s_drop");
                rawConv.bindExecuteOrFail("s_conv");
                rawDet.bindExecuteOrFail("s_det");
                rawMax.query("ALTER TABLE t_raw_max DROP PARTITION WHERE ts IN '[$now..$today + 1024d]T09:00'");
            }
            drainWalQueue();

            assertTableVs(connection, "t_raw_drop", "v[INTEGER]\n1\n4\n");
            assertTableVs(connection, "t_raw_det", "v[INTEGER]\n1\n4\n");
            assertTableVs(connection, "t_raw_max", "v[INTEGER]\n1\n2\n3\n4\n");
            assertPartitionParquetFlags(
                    connection,
                    "t_raw_conv",
                    """
                            name[VARCHAR],isParquet[BIT]
                            2024-01-02T08,false
                            2024-01-02T10,true
                            2024-01-02T11,true
                            2024-01-02T13,false
                            """
            );
        });
    }

    @Test
    public void testAlterPartitionPreparedParseOnEvalCrossesLimitsAtWalApply() throws Exception {
        // Reusing a PGWire named prepared ALTER TABLE ... PARTITION WHERE statement across clock
        // boundaries (T1 -> T2) without recompiling must not suspend the WAL table when a
        // parse-on-evaluation TICK literal crosses the 1,024 interval cap or TIMESTAMP_NS bounds.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long mar01At12 = MicrosFormatUtils.parseTimestamp("2025-03-01T12:00:00.000000Z");
            final long mar01At08 = MicrosFormatUtils.parseTimestamp("2025-03-01T08:00:00.000000Z");
            final long apr01At12 = MicrosFormatUtils.parseTimestamp("2025-04-01T12:00:00.000000Z");
            final long dec10_2026 = MicrosFormatUtils.parseTimestamp("2026-12-10T12:00:00.000000Z");
            final long dec09_2026 = MicrosFormatUtils.parseTimestamp("2026-12-09T12:00:00.000000Z");

            final String numBracket = "[$today - 1M..$today]T[00..16]:[00,30]:00;1m";
            final String slotTz = "[$now..$today + 512d]T[09:00@+00:00,11:00@+01:00]";
            final String nsDayLo = "$today - 127548dT[00..01]:00";
            final String nsDurHi = "$today + 85953dT[00..01]:00;2d";

            final Object[][] cases = {
                    {"pg_b2_drop_in", "TIMESTAMP", "DROP PARTITION WHERE ts IN '" + numBracket + "'", mar01At12, apr01At12},
                    {"pg_b2_drop_not_in", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN '" + numBracket + "'", mar01At12, apr01At12},
                    {"pg_b2_detach", "TIMESTAMP", "DETACH PARTITION WHERE ts IN '" + numBracket + "'", mar01At12, apr01At12},
                    {"pg_b2_conv", "TIMESTAMP", "CONVERT PARTITION TO PARQUET WHERE ts IN '" + numBracket + "'", mar01At12, apr01At12},
                    {"pg_b2_slot_tz", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN '" + slotTz + "'", mar01At12, mar01At08},
                    {"pg_b2_ns_lo", "TIMESTAMP_NS", "DROP PARTITION WHERE ts NOT IN '" + nsDayLo + "'", dec10_2026, dec09_2026},
                    {"pg_b2_ns_hi", "TIMESTAMP_NS", "DROP PARTITION WHERE ts NOT IN '" + nsDurHi + "'", dec09_2026, dec10_2026}
            };

            setCurrentMicros(mar01At12);
            try (Statement st = connection.createStatement()) {
                for (Object[] c : cases) {
                    final String name = (String) c[0];
                    final String tsType = (String) c[1];
                    st.execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    st.execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                }
            }
            drainWalQueue();

            // Parse once at T1, execute at T1 (within bounds), then reuse the same named
            // statement at T2 (crossing interval cap or TIMESTAMP_NS bounds).
            try (RawPGClient raw = new RawPGClient(port)) {
                for (int i = 0; i < cases.length; i++) {
                    final Object[] c = cases[i];
                    final String name = (String) c[0];
                    final String alter = (String) c[2];
                    final long t1 = (Long) c[3];
                    final long t2 = (Long) c[4];
                    final String stmtName = "s_b2_" + i;

                    currentMicros = t1;
                    raw.parseOrFail(stmtName, "ALTER TABLE " + name + " " + alter);
                    if (!alter.contains("NOT IN")) {
                        // Positive IN matches nothing in 2024-01-01..03 at T1; verifies T1 execution too.
                        raw.bindExecuteOrFail(stmtName);
                        drainWalQueue();
                    }

                    currentMicros = t2;
                    raw.bindExecuteOrFail(stmtName);
                }
            }
            drainWalQueue();

            for (Object[] c : cases) {
                final String name = (String) c[0];
                final TableToken token = engine.verifyTableName(name);
                Assert.assertFalse(name + " must not suspend", engine.getTableSequencerAPI().isSuspended(token));
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
                Assert.assertEquals(name + " writerTxn must catch up to sequencerTxn", seqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals(name + " partitions intact", 3, reader.getPartitionCount());
                    Assert.assertEquals(name + " rows intact", 3L, reader.size());
                    for (int p = 0; p < 3; p++) {
                        Assert.assertFalse(name + " must not convert to parquet", reader.getTxFile().isPartitionParquet(p));
                    }
                }
                try (Statement st = connection.createStatement()) {
                    st.execute("INSERT INTO " + name + " VALUES ('2024-01-04T12:00:00.000000Z', 4)");
                }
            }
            drainWalQueue();

            for (Object[] c : cases) {
                final String name = (String) c[0];
                final TableToken token = engine.verifyTableName(name);
                Assert.assertFalse(name + " must stay unsuspended after insert", engine.getTableSequencerAPI().isSuspended(token));
                assertTableVs(connection, name, "v[INTEGER]\n1\n2\n3\n4\n");
            }
        });
    }

    @Test
    public void testAlterPartitionPreparedRuntimeConstCrossesLimitsAtWalApply() throws Exception {
        // Reusing a PGWire named prepared ALTER TABLE ... PARTITION WHERE statement with a
        // runtime-constant TICK expression (concat(..., to_str(now(), ...))) across 1-us UTC
        // midnight boundaries without recompiling must fail closed without suspending the WAL table.
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, binary, mode, port) -> {
            final long overflowT1 = MicrosFormatUtils.parseTimestamp("2025-01-09T23:59:59.999999Z");
            final long overflowT2 = MicrosFormatUtils.parseTimestamp("2025-01-10T00:00:00.000000Z");
            final long nsT1 = MicrosFormatUtils.parseTimestamp("2026-12-09T23:59:59.999999Z");
            final long nsT2 = MicrosFormatUtils.parseTimestamp("2026-12-10T00:00:00.000000Z");
            final long capT1 = MicrosFormatUtils.parseTimestamp("2025-03-30T23:59:59.999999Z");
            final long capT2 = MicrosFormatUtils.parseTimestamp("2025-03-31T00:00:00.000000Z");
            final long repT1 = MicrosFormatUtils.parseTimestamp("2025-01-04T23:59:59.999999Z");
            final long repT2 = MicrosFormatUtils.parseTimestamp("2025-01-05T00:00:00.000000Z");

            final String overflowConcat = "concat('$todayT09:00;292222y', left(to_str(now(), 'yyyy'), 0))";
            final String staticOverflowConcat = "concat('2025-01-', to_str(now(), 'dd'), 'T09:00;292222y')";
            final String nsDurConcat = "concat('$today + 85953dT09:00;2d', left(to_str(now(), 'yyyy'), 0))";
            final String nsDayConcat = "concat('$today + 85954dT09:00', left(to_str(now(), 'yyyy'), 0))";
            final String capConcat = "concat('[$today - 1M..$today]T[00..10]:[00,20,40]:00;1m', left(to_str(now(), 'yyyy'), 0))";
            final String repeatConcat = "concat('2025-06-01;1h;1s;', to_str(now(), 'dd'), '000000')";

            final Object[][] cases = {
                    {"pg_rc_drop_in", "TIMESTAMP", "DROP PARTITION WHERE ts IN " + overflowConcat, overflowT1, overflowT2},
                    {"pg_rc_drop_notin", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN " + overflowConcat, overflowT1, overflowT2},
                    {"pg_rc_detach", "TIMESTAMP", "DETACH PARTITION WHERE ts IN " + overflowConcat, overflowT1, overflowT2},
                    {"pg_rc_conv", "TIMESTAMP", "CONVERT PARTITION TO PARQUET WHERE ts IN " + overflowConcat, overflowT1, overflowT2},
                    {"pg_rc_static_ovf", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN " + staticOverflowConcat, overflowT1, overflowT2},
                    {"pg_rc_ns_dur", "TIMESTAMP_NS", "DROP PARTITION WHERE ts NOT IN " + nsDurConcat, nsT1, nsT2},
                    {"pg_rc_ns_day", "TIMESTAMP_NS", "DROP PARTITION WHERE ts NOT IN " + nsDayConcat, nsT1, nsT2},
                    {"pg_rc_cap", "TIMESTAMP", "DROP PARTITION WHERE ts NOT IN " + capConcat, capT1, capT2},
                    {"pg_rc_repeat", "TIMESTAMP", "DROP PARTITION WHERE ts IN " + repeatConcat, repT1, repT2}
            };

            setCurrentMicros(overflowT1);
            try (Statement st = connection.createStatement()) {
                for (Object[] c : cases) {
                    final String name = (String) c[0];
                    final String tsType = (String) c[1];
                    st.execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    st.execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                }
            }
            drainWalQueue();

            try (RawPGClient raw = new RawPGClient(port)) {
                for (int i = 0; i < cases.length; i++) {
                    final Object[] c = cases[i];
                    final String name = (String) c[0];
                    final String alter = (String) c[2];
                    final long t1 = (Long) c[3];
                    final long t2 = (Long) c[4];
                    final String stmtName = "s_rc_" + i;

                    currentMicros = t1;
                    raw.parseOrFail(stmtName, "ALTER TABLE " + name + " " + alter);
                    if (!alter.contains("NOT IN")) {
                        raw.bindExecuteOrFail(stmtName);
                        drainWalQueue();
                    }
                    currentMicros = t2;
                    raw.bindExecuteOrFail(stmtName);
                }
            }
            drainWalQueue();

            for (Object[] c : cases) {
                final String name = (String) c[0];
                final TableToken token = engine.verifyTableName(name);
                Assert.assertFalse(name + " must not suspend", engine.getTableSequencerAPI().isSuspended(token));
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
                Assert.assertEquals(name + " writerTxn must catch up to sequencerTxn", seqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals(name + " partitions intact", 3, reader.getPartitionCount());
                    Assert.assertEquals(name + " rows intact", 3L, reader.size());
                    for (int p = 0; p < 3; p++) {
                        Assert.assertFalse(name + " must not convert to parquet", reader.getTxFile().isPartitionParquet(p));
                    }
                }
                try (Statement st = connection.createStatement()) {
                    st.execute("INSERT INTO " + name + " VALUES ('2024-01-04T12:00:00.000000Z', 4)");
                }
            }
            drainWalQueue();

            for (Object[] c : cases) {
                final String name = (String) c[0];
                Assert.assertFalse(name + " must stay unsuspended after insert", engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(name)));
                assertTableVs(connection, name, "v[INTEGER]\n1\n2\n3\n4\n");
            }
        });
    }

    @Test
    public void testMultiKeyOrderByLimitPreparedBeforeRangeStartRunsAfterIt() throws Exception {
        // An unfiltered multi-key ORDER BY ts DESC query probes its LIMIT expression in
        // SqlOptimiser.pushLimitFromChooseToNone(). Parsing at 03:00 must succeed while execution
        // still enforces strict TICK range and interval-limit checks.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            setCurrentMicros(NOW_1200);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t_lim (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("""
                        INSERT INTO t_lim
                        SELECT timestamp_sequence('2024-01-02T00:00:00.000000Z', 60_000_000L), x::int
                        FROM long_sequence(15)
                        """);
            }
            drainWalQueue();

            final String sql1 = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 570m..$now' THEN 10 ELSE 5 END";
            final String sql2 = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 60m..$now - 6h' THEN 10 ELSE 5 END";
            final String sql3 = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '[$now..$today + 1024d]T09:00' THEN 10 ELSE 5 END";
            final String sqlSignFlip = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN '$today + 570m..$now' THEN -5 ELSE 10 END";
            final String sqlDynStr = "SELECT ts, v FROM t_lim ORDER BY ts DESC, v ASC LIMIT CASE WHEN now() IN concat('$today + 570m..', CASE WHEN now() > 0 THEN '$now' ELSE '$now' END) THEN 10 ELSE 5 END";

            final String expectedTop10 = """
                    ts[TIMESTAMP],v[INTEGER]
                    2024-01-02 00:14:00.0,15
                    2024-01-02 00:13:00.0,14
                    2024-01-02 00:12:00.0,13
                    2024-01-02 00:11:00.0,12
                    2024-01-02 00:10:00.0,11
                    2024-01-02 00:09:00.0,10
                    2024-01-02 00:08:00.0,9
                    2024-01-02 00:07:00.0,8
                    2024-01-02 00:06:00.0,7
                    2024-01-02 00:05:00.0,6
                    """;
            final String expectedTop5 = """
                    ts[TIMESTAMP],v[INTEGER]
                    2024-01-02 00:14:00.0,15
                    2024-01-02 00:13:00.0,14
                    2024-01-02 00:12:00.0,13
                    2024-01-02 00:11:00.0,12
                    2024-01-02 00:10:00.0,11
                    """;
            final String expectedBottom5 = """
                    ts[TIMESTAMP],v[INTEGER]
                    2024-01-02 00:04:00.0,5
                    2024-01-02 00:03:00.0,4
                    2024-01-02 00:02:00.0,3
                    2024-01-02 00:01:00.0,2
                    2024-01-02 00:00:00.0,1
                    """;

            // 1. pgjdbc extended protocol: Parse + Describe at 03:00, Execute at 12:00.
            try (PreparedStatement ps1 = connection.prepareStatement(sql1)) {
                describeAt0300ThenAdvanceTo1200(ps1);
                for (int i = 0; i < 2; i++) {
                    assertRows(ps1, expectedTop10);
                }
                currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z");
                assertFails(ps1, "Invalid date range: start is after end", sql1.indexOf('\'') + 1);
                currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z");
                assertRows(ps1, expectedTop10);
            }

            try (PreparedStatement ps2 = connection.prepareStatement(sql2)) {
                describeAt0300ThenAdvanceTo1200(ps2);
                assertRows(ps2, expectedTop5);
            }

            currentMicros = NOW_1200;
            try (PreparedStatement ps3 = connection.prepareStatement(sql3)) {
                assertRows(ps3, expectedTop5);
                currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z");
                assertFails(ps3, "Date range expansion produces too many intervals (max 1024)", sql3.indexOf('\'') + 1);
            }

            try (PreparedStatement psSign = connection.prepareStatement(sqlSignFlip)) {
                describeAt0300ThenAdvanceTo1200(psSign);
                assertRows(psSign, expectedBottom5);
            }

            try (PreparedStatement psDyn = connection.prepareStatement(sqlDynStr)) {
                describeAt0300ThenAdvanceTo1200(psDyn);
                assertRows(psDyn, expectedTop10);
                currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z");
                assertFails(psDyn, "Invalid date range: start is after end", sqlDynStr.indexOf("concat") + 1);
            }

            // 2. Raw PG v3 two-phase extended protocol: Parse at 03:00, Bind + Execute at 12:00.
            try (
                    RawPGClient raw1 = new RawPGClient(port);
                    RawPGClient raw2 = new RawPGClient(port);
                    RawPGClient raw3 = new RawPGClient(port);
                    RawPGClient rawSign = new RawPGClient(port)
            ) {
                currentMicros = NOW_0300;
                raw1.parseOrFail("s_lim1", sql1);
                raw2.parseOrFail("s_lim2", sql2);
                rawSign.parseOrFail("s_sign", sqlSignFlip);

                currentMicros = NOW_1200;
                Assert.assertEquals(10, raw1.bindExecuteOrFail("s_lim1").size());
                Assert.assertEquals(5, raw2.bindExecuteOrFail("s_lim2").size());
                Assert.assertEquals(5, rawSign.bindExecuteOrFail("s_sign").size());
                Assert.assertEquals(5, raw3.query(sql3).size());
            }
        });
    }

    @Test
    public void testPivotInSubqueryDateVarTickRangesRefreshNow() throws Exception {
        // Reused and pooled connections whose prior statement or connect-time SET ran at 03:00
        // refresh "now" at Parse so dynamic PIVOT IN subqueries with time-of-day-reversible
        // ('$today + 570m..$now') and 1024-vs-1025 ('[$now..$today + 1024d]T09:00') TICK ranges
        // evaluate against 12:00 instead of failing on stale 03:00 or leaking wrong columns.
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(NOW_1200);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t_pivot (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                statement.execute("""
                        INSERT INTO t_pivot VALUES
                        ('2024-01-02T08:00:00.000000Z', 'early', 10),
                        ('2024-01-02T09:00:00.000000Z', 'd0_09', 15),
                        ('2024-01-02T10:00:00.000000Z', 'midday', 25),
                        ('2024-01-02T13:00:00.000000Z', 'late', 20),
                        ('2024-01-03T09:00:00.000000Z', 'd1_09', 30)
                        """);
            }
            drainWalQueue();

            final String notInSubSql = "SELECT * FROM (SELECT ts, sym, v FROM t_pivot) PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts NOT IN '$today + 570m..$now'))";
            final String notInDirectSql = "SELECT * FROM t_pivot PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts NOT IN '$today + 570m..$now'))";
            final String bareInSql = "SELECT * FROM (SELECT ts, sym, v FROM t_pivot) PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts IN '$today + 570m..$now'))";
            final String limitRangeSql = "SELECT * FROM (SELECT ts, sym, v FROM t_pivot) PIVOT (sum(v) FOR sym IN (SELECT sym FROM t_pivot WHERE ts IN '[$now..$today + 1024d]T09:00'))";

            final String expectedNotIn = "early[BIGINT],d0_09[BIGINT],late[BIGINT],d1_09[BIGINT]\n10,15,20,30\n";
            final String expectedBareIn = "midday[BIGINT]\n25\n";
            final String expectedLimit = "d1_09[BIGINT]\n30\n";

            // Default pgjdbc connection opened before 09:30 (no user query at 03:00), running
            // Statement.executeQuery() at 12:00.
            currentMicros = NOW_0300;
            Properties defaultProps = new Properties();
            defaultProps.setProperty("user", "admin");
            defaultProps.setProperty("password", "quest");
            defaultProps.setProperty("sslmode", "disable");
            try (Connection pooled = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + port + "/qdb", defaultProps)) {
                currentMicros = NOW_1200;
                try (Statement st = pooled.createStatement(); ResultSet rs = st.executeQuery(notInDirectSql)) {
                    sink.clear();
                    assertResultSet(expectedNotIn, sink, rs);
                }
            }

            // Reused connection last used at 03:00 across Statement and PreparedStatement.
            runSelect1At0300(connection);
            try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery(notInSubSql)) {
                sink.clear();
                assertResultSet(expectedNotIn, sink, rs);
            }

            runSelect1At0300(connection);
            try (PreparedStatement ps = connection.prepareStatement(bareInSql)) {
                assertRows(ps, expectedBareIn);
            }

            runSelect1At0300(connection);
            try (PreparedStatement ps = connection.prepareStatement(limitRangeSql)) {
                assertRows(ps, expectedLimit);
            }

            // At wall clock 03:00, both PIVOT queries genuinely fail and the connection keeps answering.
            currentMicros = NOW_0300;
            try (PreparedStatement ps = connection.prepareStatement(notInSubSql)) {
                assertFails(ps, "Invalid date range: start is after end", notInSubSql.indexOf('\'') + 1);
            }
            try (PreparedStatement ps = connection.prepareStatement(limitRangeSql)) {
                assertFails(ps, "Date range expansion produces too many intervals (max 1024)", limitRangeSql.indexOf('\'') + 1);
            }
            currentMicros = NOW_1200;
            try (PreparedStatement ps = connection.prepareStatement(notInSubSql)) {
                assertRows(ps, expectedNotIn);
            }
        });
    }

    @Test
    public void testPreparedAndCachedOverflowingShiftAcrossEmptyCompileDay() throws Exception {
        // Across both PG extended prepared statements (reused PreparedStatement and fresh
        // statements hitting the PG select cache) and PG simple-protocol cached selects,
        // overflowing monotonic shifts compiled on a day where the TICK literal is empty
        // ($today#Sat on Friday, $today#workday / $today#XNYS on Sunday) must keep their
        // residual filter and succeed on the next matching day.
        final long friday = MicrosFormatUtils.parseTimestamp("2026-04-10T12:00:00.000000Z");
        final long saturday = MicrosFormatUtils.parseTimestamp("2026-04-11T12:00:00.000000Z");
        final long sunday = MicrosFormatUtils.parseTimestamp("2026-04-12T12:00:00.000000Z");
        final long monday = MicrosFormatUtils.parseTimestamp("2026-04-13T12:00:00.000000Z");
        final LongList xnys2026 = new LongList();
        xnys2026.add(
                MicrosFormatUtils.parseTimestamp("2026-04-13T13:30:00.000000Z"),
                MicrosFormatUtils.parseTimestamp("2026-04-13T19:59:59.999999Z")
        );
        final TickCalendarService calendar = exchange -> Chars.equalsIgnoreCase("XNYS", exchange) ? xnys2026 : null;

        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(friday);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("INSERT INTO t_ns VALUES ('2026-04-10T12:00:00.000000000Z', 1), ('2026-04-13T15:00:00.000000000Z', 2)");
            }
            drainWalQueue();

            // 1. Reused PreparedStatement: $today#Sat compiled on Friday -> reused on Saturday
            final String sqlSat = "SELECT count() FROM t_ns WHERE dateadd('d', -87000, ts) IN '$today#Sat'";
            try (PreparedStatement ps = connection.prepareStatement(sqlSat)) {
                currentMicros = friday;
                assertRows(ps, "count[BIGINT]\n0\n");
                currentMicros = saturday;
                assertRows(ps, "count[BIGINT]\n0\n");
            }

            // 2. Fresh PreparedStatement hitting PG select cache (tasCache): $today#workday Sunday -> Monday
            final String sqlWorkday = "SELECT count() FROM t_ns WHERE dateadd('d', -86200, ts) IN '$today#workday'";
            currentMicros = sunday;
            try (PreparedStatement ps1 = connection.prepareStatement(sqlWorkday)) {
                assertRows(ps1, "count[BIGINT]\n0\n");
            }
            currentMicros = monday;
            try (PreparedStatement ps2 = connection.prepareStatement(sqlWorkday)) {
                assertRows(ps2, "count[BIGINT]\n0\n");
            }

            // 3. Reused PreparedStatement: $today#XNYS compiled on Sunday -> reused on Monday
            final String sqlXnys = "SELECT count() FROM t_ns WHERE dateadd('d', -86200, ts) IN '$today#XNYS'";
            try (PreparedStatement ps = connection.prepareStatement(sqlXnys)) {
                currentMicros = sunday;
                assertRows(ps, "count[BIGINT]\n0\n");
                currentMicros = monday;
                assertRows(ps, "count[BIGINT]\n0\n");
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> calendar;
            }
        });
    }

    @Test
    public void testPreparedAndSimpleMonotonicChainFollowsDayChangeAndRejectsMalformed() throws Exception {
        // Across both PG extended prepared statements and the PG simple-protocol select cache,
        // monotonic g(ts) IN parser-accepted date-variable literals (.000Z, Z, +01:00, #XNYS)
        // follow each run's day instead of freezing Friday's rows for Monday, while rejected
        // date-variable literals such as '$now - 1h ', trailing empty time-list slots, and
        // shadowed invalid timezones fail at compile time instead of falling back to static parse.
        final long friday = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
        final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
        final String[][] dynamicCases = {
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n"
                },
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00.000Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n"
                },
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00+01:00;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 13:00:00.0,2025-01-24 13:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 13:00:00.0,2025-01-27 13:59:00.0\n"
                },
                {
                        "dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-24 14:00:00.0,2025-01-24 15:00:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-27 14:00:00.0,2025-01-27 15:00:00.0\n"
                },
                {
                        "ts + 3600000000L IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n"
                },
                {
                        "timestamp_floor('m', ts) IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 15:00:00.0,2025-01-24 15:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 15:00:00.0,2025-01-27 15:59:00.0\n"
                },
                {
                        "to_timezone(ts, 'UTC') IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 15:00:00.0,2025-01-24 15:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 15:00:00.0,2025-01-27 15:59:00.0\n"
                },
                {
                        "ts::timestamp_ns IN '$todayT15:00:00Z;1h'",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 15:00:00.0,2025-01-24 15:59:00.0\n",
                        "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 15:00:00.0,2025-01-27 15:59:00.0\n"
                }
        };
        final String[][] malformedCases = {
                {"dateadd('h', 1, ts)", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"ts + 3600000000L", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"timestamp_floor('m', ts)", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"to_timezone(ts, 'UTC')", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"ts::timestamp_ns", "$now - 1h ", "Unexpected characters after unit", "10"},
                {"dateadd('h', 1, ts)", "$todayT[15:00,];1h", "Empty element in time list", "1"},
                {"dateadd('h', 1, ts)", "$todayT[15:00@UTC]@Bogus;1h", "invalid timezone: Bogus", "1"}
        };
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(friday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L), 1 FROM long_sequence(5_760)");
            }
            drainWalQueue();
            for (String[] tc : dynamicCases) {
                final String sql = "SELECT count(), min(ts), max(ts) FROM base WHERE " + tc[0];
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    for (int i = 0; i < 2; i++) {
                        currentMicros = friday;
                        assertRows(ps, tc[1]);
                        currentMicros = monday;
                        assertRows(ps, tc[2]);
                    }
                }
            }
            currentMicros = friday;
            for (String[] tc : malformedCases) {
                final String sql = "SELECT count(), min(ts), max(ts) FROM base WHERE " + tc[0] + " IN '" + tc[1] + "'";
                final int errorPos = sql.indexOf("'$") + Integer.parseInt(tc[3]);
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    assertFails(ps, tc[2], errorPos);
                }
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testPreparedBareDateVariableTickCalendarDurationFollowsNowOfEachRun() throws Exception {
        // A statement prepared once with a bind variable that holds a bare date variable expression
        // with a tick calendar and a duration selects, on the day of each run, the minutes at 15:00
        // and 16:00, each an hour longer: the 121 minutes from 15:00 to 17:00 on Friday 2025-01-24
        // and on Monday 2025-01-27, which XNYS trades on from 14:30 to 21:00Z. Each mode of the server
        // sets the engine up anew, with the test tick calendars.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long friday = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            setCurrentMicros(friday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // a row every minute of the four days from 2025-01-24 to 2025-01-27
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L), 1 FROM long_sequence(5_760)");
            }
            drainWalQueue();
            try (
                    PreparedStatement bind = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE ts IN ?");
                    PreparedStatement isoZ = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'");
                    PreparedStatement repeating = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT15:00;1h;1d;1'")
            ) {
                bind.setString(1, "$todayT[15:00,16:00]#XNYS;1h");
                for (int i = 0; i < 2; i++) {
                    currentMicros = friday;
                    assertRows(bind, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n121,2025-01-24 15:00:00.0,2025-01-24 17:00:00.0\n");
                    assertRows(isoZ, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-24 14:00:00.0,2025-01-24 15:00:00.0\n");
                    assertRows(repeating, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-24 14:00:00.0,2025-01-24 14:59:00.0\n");
                    currentMicros = monday;
                    assertRows(bind, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n121,2025-01-27 15:00:00.0,2025-01-27 17:00:00.0\n");
                    assertRows(isoZ, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n61,2025-01-27 14:00:00.0,2025-01-27 15:00:00.0\n");
                    assertRows(repeating, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n60,2025-01-27 14:00:00.0,2025-01-27 14:59:00.0\n");
                }
            }
            // Malformed bare date-variable literals fail instead of freezing a cached plan
            final String trailingEmptySql = "SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT[15:00,];1h'";
            try (PreparedStatement malformed = connection.prepareStatement(trailingEmptySql)) {
                assertFails(malformed, "Empty element in time list", trailingEmptySql.indexOf("'$") + 1);
            }
            final String shadowedBogusSql = "SELECT count(), min(ts), max(ts) FROM base WHERE dateadd('h', 1, ts) IN '$todayT[15:00@UTC]@Bogus;1h'";
            try (PreparedStatement malformed = connection.prepareStatement(shadowedBogusSql)) {
                assertFails(malformed, "invalid timezone: Bogus", shadowedBogusSql.indexOf("'$") + 1);
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testPreparedMonotonicChainFollowsClockChangeOfEachRun() throws Exception {
        // A statement prepared once with a function of the designated timestamp IN a date variable
        // literal, which the interval scan selects the rows of without a row filter, selects the rows
        // of the day of each run in London: the 24 hours from 23:00Z the day before on Saturday
        // 2024-10-26, and the 25 hours from 23:00Z on Sunday 2024-10-27, when the clocks go back from
        // 02:00 BST to 01:00 GMT. timestamp_floor() selects the rows of the UTC day. A row every ten
        // minutes.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long saturday = MicrosFormatUtils.parseTimestamp("2024-10-26T12:00:00.000000Z");
            final long sunday = MicrosFormatUtils.parseTimestamp("2024-10-27T12:00:00.000000Z");
            setCurrentMicros(saturday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // the four days from 2024-10-25 to 2024-10-28
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2024-10-25T00:00:00.000000Z', 600_000_000L), 1 FROM long_sequence(576)");
            }
            drainWalQueue();
            try (
                    PreparedStatement zone = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE to_timezone(ts, 'Europe/London') IN '$today'");
                    PreparedStatement floor = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE timestamp_floor('h', ts) IN '$today'")
            ) {
                for (int i = 0; i < 2; i++) {
                    currentMicros = saturday;
                    assertRows(zone, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n144,2024-10-25 23:00:00.0,2024-10-26 22:50:00.0\n");
                    assertRows(floor, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n144,2024-10-26 00:00:00.0,2024-10-26 23:50:00.0\n");
                    currentMicros = sunday;
                    assertRows(zone, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n150,2024-10-26 23:00:00.0,2024-10-27 23:50:00.0\n");
                    assertRows(floor, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n144,2024-10-27 00:00:00.0,2024-10-27 23:50:00.0\n");
                }
            }
        });
    }

    @Test
    public void testPreparedPointInTimeRangeElementSuffixFollowsNowOfEachRun() throws Exception {
        // A statement prepared once applies the day filter of the element of a range between two
        // points in time on the day of each run, with the literal and with a bind variable: #Mon
        // holds no row on Sunday 2025-01-19, and the rows from 10:00 to 12:00 on Monday. A timezone
        // of the element before its day filter is an offset: 10:00 to 12:00 at UTC+05 is 05:00 to
        // 07:00Z.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long sunday = MicrosFormatUtils.parseTimestamp("2025-01-19T12:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-20T12:00:00.000000Z");
            setCurrentMicros(sunday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                statement.execute("""
                        INSERT INTO base VALUES
                        ('2025-01-19T05:00:00.000000Z', 1),
                        ('2025-01-19T06:00:00.000000Z', 1),
                        ('2025-01-19T11:00:00.000000Z', 1),
                        ('2025-01-20T11:00:00.000000Z', 1)
                        """);
            }
            drainWalQueue();
            final String none = "ts[TIMESTAMP],v[INTEGER]\n";
            final String mondayRow = "ts[TIMESTAMP],v[INTEGER]\n2025-01-20 11:00:00.0,1\n";
            try (
                    PreparedStatement literal = connection.prepareStatement("SELECT ts, v FROM base WHERE ts IN '[$now - 2h..$now#Mon]'");
                    PreparedStatement bind = connection.prepareStatement("SELECT ts, v FROM base WHERE ts IN ?")
            ) {
                bind.setString(1, "[$now - 2h..$now#Mon]");
                for (int i = 0; i < 2; i++) {
                    currentMicros = sunday;
                    assertRows(literal, none);
                    assertRows(bind, none);
                    currentMicros = monday;
                    assertRows(literal, mondayRow);
                    assertRows(bind, mondayRow);
                }
                currentMicros = sunday;
                bind.setString(1, "[$now - 2h..$now@UTC+05#Sun]");
                for (int i = 0; i < 2; i++) {
                    assertRows(bind, "ts[TIMESTAMP],v[INTEGER]\n2025-01-19 05:00:00.0,1\n2025-01-19 06:00:00.0,1\n");
                }
            }
        });
    }

    @Test
    public void testPreparedReadOfExpiringViewFollowsNowOfEachRun() throws Exception {
        // A read of a materialized view evaluates its EXPIRE ROWS policy, which the reader cannot
        // change. Statements prepared once read the views at 03:00, when the range of the policies
        // starts after it ends and expires no row, and at 12:00, when it expires the rows from midnight
        // to 06:00, twice each. A value of a row that does not parse acts as null in the policy of mvs.
        // The range that a statement writes itself still fails at 03:00, at its literal, and the
        // connection keeps answering.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
                setCurrentMicros(NOW_1200);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    statement.execute("""
                            INSERT INTO base VALUES
                            ('2024-01-02T01:00:00.000000Z', 1, '$today..$now - 6h'),
                            ('2024-01-02T05:00:00.000000Z', 2, 'garbage'),
                            ('2024-01-02T10:00:00.000000Z', 3, '$today..$now - 6h')
                            """);
                }
                drainWalQueue();
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN '$today..$now - 6h' AND v > 0");
                    statement.execute("CREATE MATERIALIZED VIEW mvs AS (SELECT * FROM base) EXPIRE ROWS WHEN ts IN s");
                }
                drainWalAndMatViewQueues();
                final String rangeSql = "SELECT v FROM mv WHERE ts IN '$today + 570m..$now'";
                try (
                        PreparedStatement read = connection.prepareStatement("SELECT v FROM mv");
                        PreparedStatement readValues = connection.prepareStatement("SELECT v FROM mvs");
                        PreparedStatement range = connection.prepareStatement(rangeSql)
                ) {
                    for (int i = 0; i < 2; i++) {
                        currentMicros = NOW_0300;
                        assertRows(read, "v[INTEGER]\n1\n2\n3\n");
                        assertRows(readValues, "v[INTEGER]\n1\n2\n3\n");
                        assertFails(range, "Invalid date range: start is after end", rangeSql.indexOf('\'') + 1);
                        currentMicros = NOW_1200;
                        assertRows(read, "v[INTEGER]\n3\n");
                        assertRows(readValues, "v[INTEGER]\n2\n3\n");
                        assertRows(range, "v[INTEGER]\n3\n");
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    @Test
    public void testPreparedReadOfWindowExpiringViewMonotonicTickAcrossOverflow() throws Exception {
        // Reusing a PGWire prepared statement or cached select over a window EXPIRE ROWS MV
        // whose self-subquery filters on g(ts) IN '<date-var>' must keep succeeding after the
        // clock crosses into an uninvertible monotonic boundary instead of throwing with an
        // internal windowSql position.
        final long t1 = MicrosFormatUtils.parseTimestamp("2026-04-09T12:00:00.000000Z");
        final long t2 = MicrosFormatUtils.parseTimestamp("2026-04-10T12:00:00.000000Z");
        final long t3 = MicrosFormatUtils.parseTimestamp("2030-01-01T12:00:00.000000Z");
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            setCurrentMicros(t1);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE base_ns (k SYMBOL, v INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("""
                        INSERT INTO base_ns VALUES
                        ('a', 1, '2026-04-01T00:00:00.000000000Z'),
                        ('a', 2, '2026-04-02T00:00:00.000000000Z'),
                        ('b', 3, '2026-04-03T00:00:00.000000000Z')
                        """);
                st.execute("CREATE MATERIALIZED VIEW mv_tz AS (SELECT * FROM base_ns)");
                st.execute("CREATE MATERIALIZED VIEW mv_da AS (SELECT * FROM base_ns)");
            }
            drainWalAndMatViewQueues();
            try (Statement st = connection.createStatement()) {
                st.execute("ALTER MATERIALIZED VIEW mv_tz SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM mv_tz WHERE to_timezone(ts, 'Europe/London') IN '$today + 236y')");
                st.execute("ALTER MATERIALIZED VIEW mv_da SET EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)"
                        + " AND k IN (SELECT k FROM mv_da WHERE dateadd('d', -86198, ts) IN '$today')");
            }
            drainWalAndMatViewQueues();

            final String expected = "v[INTEGER]\n1\n2\n3\n";
            // 1. Reused PreparedStatement across T1 -> T2 (and T3 for dateadd).
            try (
                    PreparedStatement psTz = connection.prepareStatement("SELECT v FROM mv_tz ORDER BY v");
                    PreparedStatement psDa = connection.prepareStatement("SELECT v FROM mv_da ORDER BY v")
            ) {
                currentMicros = t1;
                assertRows(psTz, expected);
                assertRows(psDa, expected);
                currentMicros = t2;
                assertRows(psTz, expected);
                assertRows(psDa, expected);
                currentMicros = t3;
                assertRows(psDa, expected);
            }

            // 2. Fresh PreparedStatement hitting PG select cache (tasCache) across T1 -> T2.
            currentMicros = t1;
            try (PreparedStatement ps1 = connection.prepareStatement("SELECT v FROM mv_tz ORDER BY v")) {
                assertRows(ps1, expected);
            }
            currentMicros = t2;
            try (PreparedStatement ps2 = connection.prepareStatement("SELECT v FROM mv_tz ORDER BY v")) {
                assertRows(ps2, expected);
            }
        });
    }

    @Test
    public void testPreparedStaticDateTickCalendarDurationFollowsNowOfEachRun() throws Exception {
        // A statement prepared once with a literal with a fixed date, a date variable, a tick calendar
        // and a duration selects, on the day of each run, the session of the fixed date, Friday
        // 2025-01-24, and of the day of the run, from 14:30 to 21:00Z each, an hour longer: 900 minutes on
        // Monday 2025-01-27 and on Tuesday 2025-01-28. A fixed date whose own extents alone exceed the
        // interval limit, the 1,440 seconds at the minutes of the Monday, parses as its bind variable on
        // each run: today holds them on the Monday, which selects the 391 minutes from 14:30 to 21:00, and
        // nothing holds them on the Tuesday, which fails at the literal. Each mode of the server sets the
        // engine up anew, with the test tick calendars.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            final long tuesday = MicrosFormatUtils.parseTimestamp("2025-01-28T12:00:00.000000Z");
            setCurrentMicros(monday);
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                // a row every minute of the five days from 2025-01-24 to 2025-01-28
                statement.execute("INSERT INTO base SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L), 1 FROM long_sequence(7_200)");
            }
            drainWalQueue();
            try (PreparedStatement literal = connection.prepareStatement("SELECT count(), min(ts), max(ts) FROM base WHERE ts IN '[$today, 2025-01-24]#XNYS;1h'")) {
                for (int i = 0; i < 2; i++) {
                    currentMicros = monday;
                    assertRows(literal, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n900,2025-01-24 14:30:00.0,2025-01-27 21:59:00.0\n");
                    currentMicros = tuesday;
                    assertRows(literal, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n900,2025-01-24 14:30:00.0,2025-01-28 21:59:00.0\n");
                }
            }
            currentMicros = monday;
            final String overflowSql = "SELECT count(), min(ts), max(ts) FROM base WHERE ts IN '[$today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m'";
            try (PreparedStatement overflow = connection.prepareStatement(overflowSql)) {
                for (int i = 0; i < 2; i++) {
                    currentMicros = monday;
                    assertRows(overflow, "count[BIGINT],min[TIMESTAMP],max[TIMESTAMP]\n391,2025-01-27 14:30:00.0,2025-01-27 21:00:00.0\n");
                    currentMicros = tuesday;
                    assertFails(overflow, "Bracket expansion produces too many intervals (max 1024)", overflowSql.indexOf('\'') + 1);
                }
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testRangeOrderErrorPositionConsistentAcrossLiteralFormsAndBind() throws Exception {
        // PGWire reports 1-based error positions. Reversed date-variable ranges in IR literals,
        // parse-first literals, bound-only slot-timezone literals, and parse-on-evaluation
        // per-element-timezone literals (first or later element) all report the opening quote,
        // constant-folded concat() reports concat, and bind parameters report '?'.
        final long mondayNoon = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
        final String rangeError = "Invalid date range: start is after end";
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            setCurrentMicros(mondayNoon);
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                st.execute("INSERT INTO t VALUES ('2025-01-27T12:00:00.000000Z', '2025-01-27T12:00:00.000000Z')");
            }
            drainWalQueue();

            final String[] literalExprs = {
                    "$today..$now-13h#XNYS;1m",
                    "[$today..$now-13h, $today, 2025-01-24]#XNYS;1h",
                    "[$today..$now-13h, $today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m",
                    "[$today..$now-13h, $today]T[15:00@UTC]#XNYS;1m",
                    "[$today, $today..$now-13h@UTC]"
            };
            for (String col : new String[]{"ts", "ts2"}) {
                for (String expr : literalExprs) {
                    final String sql = "SELECT * FROM t WHERE " + col + " IN '" + expr + "'";
                    try (PreparedStatement ps = connection.prepareStatement(sql)) {
                        assertFails(ps, rangeError, sql.indexOf('\'') + 1);
                    }
                }
                final String foldSql = "SELECT * FROM t WHERE " + col + " IN concat('[$today+', lpad('1d', 52, '00'), '..$today@UTC]')";
                try (PreparedStatement ps = connection.prepareStatement(foldSql)) {
                    assertFails(ps, rangeError, foldSql.indexOf("concat") + 1);
                }
                final String bindSql = "SELECT * FROM t WHERE " + col + " IN ?";
                try (PreparedStatement ps = connection.prepareStatement(bindSql)) {
                    for (String val : new String[]{
                            "[$today..$now-13h, $today, 2025-01-24]#XNYS;1h",
                            "[$today..$now-13h, $today]T[15:00@UTC]#XNYS;1m",
                            "[$today+10000d..$today]"
                    }) {
                        ps.setString(1, val);
                        assertFails(ps, rangeError, bindSql.indexOf('?') + 1);
                    }
                }
            }
        }, () -> factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        });
    }

    @Test
    public void testStatementPreparedBeforeRangeStartRunsAfterIt() throws Exception {
        // At 03:00 the range from 09:30 to "now" starts after it ends, and from "now" to 1024 days
        // after today, 09:00 comes 1025 times, one more than the limit. Parsing and describing the
        // reversed-range statement and its EXPLAIN at 03:00 triggers the JIT compile probe at 03:00
        // without failing, and the statements then run at 12:00 every time. Preparing the limit
        // statement at 12:00 runs at 12:00, and both fail when run at 03:00 on the next day while
        // the connection keeps answering.
        sharedQueryWorkerCount = 2;
        try {
            assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
                setCurrentMicros(NOW_0300);
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE TABLE base (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    statement.execute("""
                            INSERT INTO base VALUES
                            ('2024-01-02T08:00:00.000000Z', 1),
                            ('2024-01-02T10:00:00.000000Z', 1),
                            ('2024-01-03T09:00:00.000000Z', 1),
                            ('2024-01-03T10:00:00.000000Z', 1)
                            """);
                }
                drainWalQueue();
                final String rangeSql = "SELECT ts, v FROM base WHERE ts IN '$today + 570m..$now' AND v > 0";
                final String limitSql = "SELECT count() FROM base WHERE ts IN '[$now..$today + 1024d]T09:00' AND v > 0";

                try (PreparedStatement range = connection.prepareStatement(rangeSql)) {
                    describeAt0300ThenAdvanceTo1200(range);
                    for (int i = 0; i < 2; i++) {
                        assertRows(range, "ts[TIMESTAMP],v[INTEGER]\n2024-01-02 10:00:00.0,1\n");
                    }
                    try (PreparedStatement limit = connection.prepareStatement(limitSql)) {
                        // 09:00 on 2024-01-03
                        for (int i = 0; i < 2; i++) {
                            assertRows(limit, "count[BIGINT]\n1\n");
                        }

                        currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z");
                        assertFails(range, "Invalid date range: start is after end", rangeSql.indexOf('\'') + 1);
                        assertFails(limit, "Date range expansion produces too many intervals (max 1024)", limitSql.indexOf('\'') + 1);
                    }
                    currentMicros = MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z");
                    assertRows(range, "ts[TIMESTAMP],v[INTEGER]\n2024-01-03 10:00:00.0,1\n");
                }

                try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + rangeSql)) {
                    describeAt0300ThenAdvanceTo1200(explain);
                    try (ResultSet rs = explain.executeQuery()) {
                        final StringSink plan = new StringSink();
                        while (rs.next()) {
                            plan.put(rs.getString(1)).put('\n');
                        }
                        TestUtils.assertContains(plan, JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter");
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = 0;
        }
    }

    @Test
    public void testPreparedSelectFloorBucketBoundaryOverflow() throws Exception {
        // Reusing a PGWire named prepared statement across a timestamp_floor('y', ...) bucket
        // boundary must return the matching row on the first post-boundary execution instead of
        // throwing TICK interval out of range.
        final long dec31 = MicrosFormatUtils.parseTimestamp("2025-12-31T23:59:59.000000Z");
        final long jan01 = MicrosFormatUtils.parseTimestamp("2026-01-01T00:00:00.000000Z");
        final String sql = "SELECT v FROM t_pg_floor_ns WHERE timestamp_floor('y', ts - 7_444_742_400_000_000_000L) IN '[$today-2d, $today]'";

        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, binary, mode, port) -> {
            currentMicros = dec31;
            try (Statement st = connection.createStatement()) {
                st.execute("CREATE TABLE t_pg_floor_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY YEAR");
                st.execute("INSERT INTO t_pg_floor_ns VALUES ('2261-12-01T00:00:00.000000000Z', 42)");
            }
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                ps.unwrap(org.postgresql.PGStatement.class).setPrepareThreshold(1);
                // First two calls prepare and cache the server-side named statement on Dec 31.
                assertRows(ps, "v[INTEGER]\n");
                assertRows(ps, "v[INTEGER]\n");

                // Crossing into Jan 1 reuses the cached factory and must succeed on the first call.
                currentMicros = jan01;
                assertRows(ps, "v[INTEGER]\n42\n");
            }
        });
    }

    private static void assertFails(PreparedStatement statement, String error, int position) throws SQLException {
        try (ResultSet ignore = statement.executeQuery()) {
            Assert.fail("the query should fail");
        } catch (PSQLException e) {
            Assert.assertNotNull(e.getServerErrorMessage());
            TestUtils.assertEquals(error, e.getServerErrorMessage().getMessage());
            Assert.assertEquals(position, e.getServerErrorMessage().getPosition());
        }
    }

    private static void assertPartitionParquetFlags(Connection connection, String table, String expected) throws SQLException {
        try (
                Statement st = connection.createStatement();
                ResultSet rs = st.executeQuery("SELECT name, isParquet FROM table_partitions('" + table + "') ORDER BY name")
        ) {
            sink.clear();
            assertResultSet(expected, sink, rs);
        }
    }

    private static void assertRows(PreparedStatement statement, String expected) throws SQLException {
        try (ResultSet rs = statement.executeQuery()) {
            sink.clear();
            assertResultSet(expected, sink, rs);
        }
    }

    private static void assertTableVs(Connection connection, String table, String expected) throws SQLException {
        try (
                Statement st = connection.createStatement();
                ResultSet rs = st.executeQuery("SELECT v FROM " + table + " ORDER BY ts")
        ) {
            sink.clear();
            assertResultSet(expected, sink, rs);
        }
    }

    private static void createHourlyWalTable(Statement st, String name, String tsType) throws SQLException {
        st.execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY HOUR WAL");
        st.execute("INSERT INTO " + name + " VALUES " +
                "('2024-01-02T08:00:00.000000Z', 1), " +
                "('2024-01-02T10:00:00.000000Z', 2), " +
                "('2024-01-02T11:00:00.000000Z', 3), " +
                "('2024-01-02T13:00:00.000000Z', 4)");
    }

    /**
     * Triggers Parse + Describe at 03:00 so the compiler probes the statement at 03:00, then moves
     * the clock to 12:00 for Execute.
     */
    private static void describeAt0300ThenAdvanceTo1200(PreparedStatement statement) throws SQLException {
        currentMicros = NOW_0300;
        Assert.assertNotNull(statement.getMetaData());
        currentMicros = NOW_1200;
    }

    /**
     * Triggers Parse + Describe on a DDL statement at 03:00 via getParameterMetaData(), then moves
     * the clock to 12:00 for Execute.
     */
    private static void describeParameterAt0300ThenAdvanceTo1200(PreparedStatement statement) throws SQLException {
        currentMicros = NOW_0300;
        Assert.assertNotNull(statement.getParameterMetaData());
        currentMicros = NOW_1200;
    }

    private static void runSelect1At0300(Connection connection) throws SQLException {
        currentMicros = NOW_0300;
        try (Statement statement = connection.createStatement()) {
            statement.execute("SELECT 1");
        }
        currentMicros = NOW_1200;
    }
}
