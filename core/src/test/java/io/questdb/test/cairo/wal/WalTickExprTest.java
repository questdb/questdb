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

import io.questdb.DefaultFactoryProvider;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTickCalendarService;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;

/**
 * WAL apply runs an UPDATE, or an ALTER with a WHERE clause, after the client was told it
 * succeeded, against the commit time of the transaction. A tick expression must not fail there:
 * the table would stay suspended, as the same statement fails the same way on every RESUME WAL.
 * <ul>
 *     <li>a literal that does not parse, or that has too many intervals, fails when the statement
 *     compiles, before the client sees it succeed;</li>
 *     <li>a range that starts after it ends at the commit time adds no interval;</li>
 *     <li>a bind variable or a value of a row that does not parse acts as a null value, which IN
 *     matches no row with and NOT IN every row, as a row filter computes NOT IN as the negation
 *     of IN;</li>
 *     <li>date variables in a bind variable or in a value of a row resolve against the commit
 *     time, as they do in a literal, so every replay and every node computes the same rows.</li>
 * </ul>
 * A statement that a user runs directly keeps failing on all of these.
 */
public class WalTickExprTest extends AbstractCairoTest {
    private static final String BAD_ZONE = "2024-01-02T08:00@Bogus/Zone";
    private static final String COLUMNS = "(ts TIMESTAMP, ts2 TIMESTAMP, v INT, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY";
    private static final String INVERTED_AT_0300 = "$today + 570m..$now";
    // five rows: a valid point in time, a value that does not parse, a valid day, a row on the next
    // day, and a row with null values
    private static final String ROWS = """
            ('2024-01-02T08:00:00.000000Z', '2024-01-02T08:00:00.000000Z', 1, '2024-01-02T08:00', '2024-01-02T08:00'),
            ('2024-01-02T09:00:00.000000Z', '2024-01-02T09:00:00.000000Z', 1, 'garbage', 'garbage'),
            ('2024-01-02T10:00:00.000000Z', '2024-01-02T10:00:00.000000Z', 1, '2024-01-02', '2024-01-02'),
            ('2024-01-03T09:00:00.000000Z', '2024-01-03T09:00:00.000000Z', 1, '2024-01-03T09:00', '2024-01-03T09:00'),
            ('2024-01-04T09:00:00.000000Z', NULL, 1, NULL, NULL)
            """;
    private static final String[] TIMESTAMPS = {
            "2024-01-02T08:00:00.000000Z",
            "2024-01-02T09:00:00.000000Z",
            "2024-01-02T10:00:00.000000Z",
            "2024-01-03T09:00:00.000000Z",
            "2024-01-04T09:00:00.000000Z"
    };
    private int tableCount;

    @Test
    public void testAlterPartitionReversedNotInReportsRangeOrderOverLayoutError() throws Exception {
        // Under TICK_EVAL_DEFER_RANGE_ORDER (WAL client compile and /api/v1/sql/validate), a
        // reversed date-variable range emits 0 intervals, which would turn NOT IN into match-all
        // inside rejectPartitionChange() and report a misleading read-only/delta-active partition
        // error. Re-probing strictly when rejectPartitionChange() is about to refuse reports the
        // range-order error instead, while keeping legitimate layout rejections and positive IN
        // deferral intact.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final String suffix = tsType.toLowerCase();
                    final String walRo = "w_d5_ro_" + suffix;
                    final String walDeltaNat = "w_d5_dnat_" + suffix;
                    final String walDeltaPq = "w_d5_dpq_" + suffix;
                    final String nonWalRo = "nw_d5_ro_" + suffix;

                    for (String name : new String[]{walRo, walDeltaNat, walDeltaPq}) {
                        execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        execute("INSERT INTO " + name + " VALUES "
                                + "('2024-01-01T12:00:00.000000Z', 1), "
                                + "('2024-01-02T12:00:00.000000Z', 2), "
                                + "('2024-01-03T12:00:00.000000Z', 3)");
                        drainWalQueue();
                    }
                    execute("CREATE TABLE " + nonWalRo + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    execute("INSERT INTO " + nonWalRo + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");

                    execute("ALTER TABLE " + walRo + " CONVERT PARTITION TO PARQUET LIST '2024-01-03'");
                    execute("ALTER TABLE " + walDeltaPq + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    drainWalQueue();

                    final long jan1 = tsType.equals("TIMESTAMP_NS")
                            ? NanosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01")
                            : MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
                    try (TableWriter w = getWriter(walRo)) {
                        TxWriter tx = w.getTxWriter();
                        tx.setPartitionReadOnly(0, true);
                        tx.setPartitionReadOnly(2, true);
                        w.bumpPartitionTableVersion();
                        w.commit();
                    }
                    try (TableWriter w = getWriter(walDeltaNat)) {
                        w.getTxWriter().setPartitionDeltaActiveByTimestamp(jan1);
                        w.bumpPartitionTableVersion();
                        w.commit();
                    }
                    try (TableWriter w = getWriter(walDeltaPq)) {
                        w.getTxWriter().setPartitionDeltaActiveByTimestamp(jan1);
                        w.bumpPartitionTableVersion();
                        w.commit();
                    }
                    try (TableWriter w = getWriter(nonWalRo)) {
                        w.getTxWriter().setPartitionReadOnly(0, true);
                        w.bumpPartitionTableVersion();
                        w.commit();
                    }

                    final TableToken walRoToken = engine.verifyTableName(walRo);
                    final TableToken walDeltaNatToken = engine.verifyTableName(walDeltaNat);
                    final TableToken walDeltaPqToken = engine.verifyTableName(walDeltaPq);
                    final long walRoSeq = engine.getTableSequencerAPI().lastTxn(walRoToken);
                    final long walDeltaNatSeq = engine.getTableSequencerAPI().lastTxn(walDeltaNatToken);
                    final long walDeltaPqSeq = engine.getTableSequencerAPI().lastTxn(walDeltaPqToken);

                    final String[][] targets = {
                            {walRo, "DETACH PARTITION", "cannot detach partition, partition is read-only [table=" + walRo + ", partition=2024-01-01]"},
                            {walRo, "CONVERT PARTITION TO NATIVE", "cannot convert parquet partition to native, partition is read-only [table=" + walRo + ", partition=2024-01-03]"},
                            {walDeltaNat, "DETACH PARTITION", "cannot detach partition, partition is delta-active [table=" + walDeltaNat + ", partition=2024-01-01]"},
                            {walDeltaNat, "CONVERT PARTITION TO PARQUET", "cannot convert partition to parquet, partition is delta-active [table=" + walDeltaNat + ", partition=2024-01-01]"},
                            {walDeltaPq, "CONVERT PARTITION TO NATIVE", "cannot convert parquet partition to native, partition is delta-active [table=" + walDeltaPq + ", partition=2024-01-01]"},
                            {nonWalRo, "DETACH PARTITION", "cannot detach partition, partition is read-only [table=" + nonWalRo + ", partition=2024-01-01]"}
                    };

                    final String[][] reversedCases = {
                            {"ts NOT IN '[$tomorrow..$yesterday]T[00..01]:00'", "'", null, null},
                            {"ts NOT IN '[$tomorrow..$yesterday]'", "'", null, null},
                            {"NOT (ts IN '[$tomorrow..$yesterday]T[00..01]:00')", "'", null, null},
                            {"ts >= '2024-01-01' AND ts NOT IN '[$tomorrow..$yesterday]'", "'[$", null, null},
                            {"ts NOT IN concat('[$tomorrow..$yesterday]', left(to_str(now(), 'yyyy'), 0))", "concat", null, null},
                            {"ts NOT IN concat('[$tomorrow..$yesterday]', left(ts::STRING, 0))", "concat", null, null},
                            {"ts NOT IN $1", "$1", "str", "[$tomorrow..$yesterday]"},
                            {"ts NOT IN $1", "$1", "vc", "[$tomorrow..$yesterday]"}
                    };

                    for (boolean validationOnly : new boolean[]{false, true}) {
                        for (String[] target : targets) {
                            final String table = target[0];
                            final String action = target[1];
                            final String layoutErr = target[2];

                            for (String[] c : reversedCases) {
                                final String sql = "ALTER TABLE " + table + " " + action + " WHERE " + c[0];
                                final int expectedPos = sql.indexOf(c[1]);
                                bindVariableService.clear();
                                if ("str".equals(c[2])) {
                                    bindVariableService.setStr(0, c[3]);
                                } else if ("vc".equals(c[2])) {
                                    bindVariableService.setVarchar(0, new Utf8String(c[3]));
                                }
                                ((SqlExecutionContextImpl) sqlExecutionContext).setValidationOnly(validationOnly);
                                try {
                                    assertExceptionNoLeakCheck(sql, expectedPos, "Invalid date range: start is after end");
                                    Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                                } finally {
                                    ((SqlExecutionContextImpl) sqlExecutionContext).setValidationOnly(false);
                                    bindVariableService.clear();
                                }
                            }

                            // Legitimate predicates targeting the refused partition still report the layout error.
                            final String validNotIn = "ALTER TABLE " + table + " " + action + " WHERE ts NOT IN '2024-01-02'";
                            final String shortCircuitOr = "ALTER TABLE " + table + " " + action
                                    + " WHERE ts = '2024-01-01' OR ts = '2024-01-03' OR ts NOT IN concat('[$tomorrow..$yesterday]', left(ts::STRING, 0))";
                            ((SqlExecutionContextImpl) sqlExecutionContext).setValidationOnly(validationOnly);
                            try {
                                assertExceptionNoLeakCheck(validNotIn, validNotIn.indexOf("ts NOT IN"), layoutErr);
                                assertExceptionNoLeakCheck(shortCircuitOr, shortCircuitOr.indexOf("ts ="), layoutErr);
                                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                            } finally {
                                ((SqlExecutionContextImpl) sqlExecutionContext).setValidationOnly(false);
                            }
                        }
                    }

                    // LIST layout checks stay unaffected, and nested tickEvaluationMode survives strict re-probe.
                    final String listSql = "ALTER TABLE " + walRo + " DETACH PARTITION LIST '2024-01-01'";
                    assertExceptionNoLeakCheck(listSql, listSql.indexOf('\''), "cannot detach partition, partition is read-only [table=" + walRo + ", partition=2024-01-01]");

                    sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                    try {
                        final String nestedSql = "ALTER TABLE " + walRo + " DETACH PARTITION WHERE ts NOT IN '[$tomorrow..$yesterday]T[00..01]:00'";
                        assertExceptionNoLeakCheck(nestedSql, nestedSql.indexOf('\''), "Invalid date range: start is after end");
                        Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, sqlExecutionContext.getTickEvaluationMode());
                    } finally {
                        sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                    }

                    // None of the rejected statements entered WAL.
                    Assert.assertEquals(walRoSeq, engine.getTableSequencerAPI().lastTxn(walRoToken));
                    Assert.assertEquals(walDeltaNatSeq, engine.getTableSequencerAPI().lastTxn(walDeltaNatToken));
                    Assert.assertEquals(walDeltaPqSeq, engine.getTableSequencerAPI().lastTxn(walDeltaPqToken));

                    // Positive IN with a reversed range still defers on WAL tables and fails closed at WAL apply.
                    execute("ALTER TABLE " + walRo + " DETACH PARTITION WHERE ts IN '[$tomorrow..$yesterday]T[00..01]:00'");
                    execute("ALTER TABLE " + walRo + " CONVERT PARTITION TO NATIVE WHERE ts IN concat('[$tomorrow..$yesterday]', left(to_str(now(), 'yyyy'), 0))");
                    execute("ALTER TABLE " + walDeltaNat + " CONVERT PARTITION TO PARQUET WHERE ts IN '[$tomorrow..$yesterday]T[00..01]:00'");
                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(walRoToken));
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(walDeltaNatToken));
                    assertPartitionState(walRoToken, 3, 1, 3);
                    assertPartitionState(walDeltaNatToken, 3, 0, 3);
                }
            } finally {
                bindVariableService.clear();
                ((SqlExecutionContextImpl) sqlExecutionContext).setValidationOnly(false);
                sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAlterPartitionWhereAt0300WalLenientAndNonWalStrict() throws Exception {
        // At 03:00 the range from 09:30 to "now" starts after it ends. A WAL ALTER compiles cleanly
        // (deferring only range-order) and fails closed as WAL-recoverable at commit time so neither
        // IN nor NOT IN drops, converts, or detaches any partition or suspends the table, while a
        // non-WAL ALTER stays strict and fails synchronously at compile time.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken walToken = createTable(true);
            final TableToken nonWalToken = createTable(false);
            final String walName = walToken.getTableName();
            final String nonWalName = nonWalToken.getTableName();

            // WAL DROP, CONVERT TO PARQUET, and DETACH compile cleanly and leave all partitions
            // untouched at 03:00 for both IN and NOT IN (no full-table wipeout on NOT IN).
            for (String op : new String[]{"IN", "NOT IN"}) {
                execute("ALTER TABLE " + walName + " DROP PARTITION WHERE ts " + op + " '" + INVERTED_AT_0300 + "'");
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                execute("ALTER TABLE " + walName + " CONVERT PARTITION TO PARQUET WHERE ts " + op + " '" + INVERTED_AT_0300 + "'");
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
                execute("ALTER TABLE " + walName + " DETACH PARTITION WHERE ts " + op + " '" + INVERTED_AT_0300 + "'");
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());
            }
            assertApplied(walToken, "11111");
            try (TableReader reader = engine.getReader(walToken)) {
                for (int i = 0, n = reader.getPartitionCount(); i < n; i++) {
                    Assert.assertFalse("partition must not convert to parquet", reader.getTxFile().isPartitionParquet(i));
                }
            }

            // A failing function.init() (invalid discrete timestamp bind variable) still fails in
            // parsePartitionFilter() and restores tickEvaluationMode and isCompileProbe.
            bindVariableService.clear();
            bindVariableService.setStr(0, "not-a-timestamp");
            bindVariableService.setStr(1, "2024-01-02T00:00:00.000000Z");
            final String badInitSql = "ALTER TABLE " + walName + " DROP PARTITION WHERE ts IN ($1, $2)";
            try {
                assertExceptionNoLeakCheck(badInitSql, badInitSql.indexOf(')'), "Invalid timestamp: not-a-timestamp");
                Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
                Assert.assertFalse(sqlExecutionContext.isCompileProbe());

                // Nested compile probe and tickEvaluationMode survive normal and throwing compiles.
                sqlExecutionContext.setCompileProbe(true);
                sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_STRICT);
                try {
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        compiler.compile("ALTER TABLE " + walName + " DROP PARTITION WHERE ts IN '" + INVERTED_AT_0300 + "'", sqlExecutionContext);
                        Assert.assertTrue(sqlExecutionContext.isCompileProbe());
                        Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, sqlExecutionContext.getTickEvaluationMode());
                        try {
                            compiler.compile(badInitSql, sqlExecutionContext);
                            Assert.fail("invalid timestamp bind must fail in function.init()");
                        } catch (Exception expected) {
                            Assert.assertTrue(sqlExecutionContext.isCompileProbe());
                            Assert.assertEquals(IntervalUtils.TICK_EVAL_STRICT, sqlExecutionContext.getTickEvaluationMode());
                        }
                    }
                } finally {
                    sqlExecutionContext.setTickEvaluationMode(IntervalUtils.TICK_EVAL_DEFAULT);
                    sqlExecutionContext.setCompileProbe(false);
                }
            } finally {
                bindVariableService.clear();
            }

            // Non-WAL ALTER stays strict at 03:00: neither IN nor NOT IN may drop any partition.
            final String nonWalIn = "ALTER TABLE " + nonWalName + " DROP PARTITION WHERE ts IN '" + INVERTED_AT_0300 + "'";
            assertExceptionNoLeakCheck(nonWalIn, nonWalIn.indexOf('\''), "Invalid date range: start is after end");
            Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
            Assert.assertFalse(sqlExecutionContext.isCompileProbe());
            final String nonWalNotIn = "ALTER TABLE " + nonWalName + " DROP PARTITION WHERE ts NOT IN '" + INVERTED_AT_0300 + "'";
            assertExceptionNoLeakCheck(nonWalNotIn, nonWalNotIn.indexOf('\''), "Invalid date range: start is after end");
            Assert.assertEquals(IntervalUtils.TICK_EVAL_DEFAULT, sqlExecutionContext.getTickEvaluationMode());
            Assert.assertFalse(sqlExecutionContext.isCompileProbe());
            assertRows(nonWalName, "11111");
        });
    }

    @Test
    public void testAlterPartitionWhereMalformedAndClockShiftedPredicatesFailClosed() throws Exception {
        // Malformed, empty, invalid-timezone, and over-limit runtime-constant partition filters
        // fail synchronously at WAL client compile before entering the WAL, while clock-shifted
        // reversed ranges, commit-clock overflows, row-varying parse errors, and legacy malformed
        // WAL ALTERs fail closed at WAL apply without dropping, detaching, or converting partitions.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-04T12:00:00.000000Z"));
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final String name = "w_b1_" + tsType.toLowerCase();
                    execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                    drainWalQueue();
                    final TableToken token = engine.verifyTableName(name);
                    final long seqBefore = engine.getTableSequencerAPI().lastTxn(token);

                    for (String action : new String[]{"DROP PARTITION", "DETACH PARTITION", "CONVERT PARTITION TO PARQUET"}) {
                        // 1. Pure-SQL runtime constants: malformed, NOT (...), bad tz, over-limit, positive IN
                        final String[][] pureCases = {
                                {"ts NOT IN to_str(now(), 'yyyy/MM/dd')", "to_str", "Invalid date: 2024/01/04"},
                                {"NOT (ts IN to_str(now(), 'yyyy/MM/dd'))", "to_str", "Invalid date: 2024/01/04"},
                                {"ts NOT IN concat(to_str(now(), 'yyyy-MM-dd'), '@Invalid/Zone')", "concat", "invalid timezone: Invalid/Zone"},
                                {"ts NOT IN concat('[$today..$today + ', to_str(now(), 'yyyy'), 'd]T09:00')", "concat", "Date range expansion produces too many intervals (max 1024)"},
                                {"ts IN to_str(now(), 'yyyy/MM/dd')", "to_str", "Invalid date: 2024/01/04"}
                        };
                        for (String[] c : pureCases) {
                            final String sql = "ALTER TABLE " + name + " " + action + " WHERE " + c[0];
                            assertExceptionNoLeakCheck(sql, sql.indexOf(c[1]), c[2]);
                        }

                        // 2. Pre-bound $1, ($1), NOT (ts IN $1), positive IN, STRING & VARCHAR
                        final String[][] bindCases = {
                                {"", "Invalid date: "},
                                {"not-a-timestamp", "Invalid date: not-a-timestamp"},
                                {"2024-01-02@Invalid/Zone", "invalid timezone: Invalid/Zone"},
                                {"[$today..$today + 2000d]T09:00", "Date range expansion produces too many intervals (max 1024)"}
                        };
                        for (String[] c : bindCases) {
                            for (boolean isVarchar : new boolean[]{false, true}) {
                                bindVariableService.clear();
                                if (isVarchar) {
                                    bindVariableService.setVarchar(0, new Utf8String(c[0]));
                                } else {
                                    bindVariableService.setStr(0, c[0]);
                                }
                                try {
                                    for (String pred : new String[]{"ts NOT IN $1", "ts NOT IN ($1)", "NOT (ts IN $1)", "ts IN $1"}) {
                                        final String sql = "ALTER TABLE " + name + " " + action + " WHERE " + pred;
                                        assertExceptionNoLeakCheck(sql, sql.indexOf("$1"), c[1]);
                                    }
                                } finally {
                                    bindVariableService.clear();
                                }
                            }
                        }
                    }

                    drainWalQueue();
                    Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(token));
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
                    assertPartitionState(token, 3, 0, 3);
                }

                // 3. Valid reversed runtime-const and row-varying ranges at 03:00 fail closed as
                // WAL-recoverable (0 partitions dropped, table stays unsuspended).
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-04T03:00:00.000000Z"));
                execute("CREATE TABLE w_b1_rev (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_b1_rev VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2), ('2024-01-03T12:00:00.000000Z', 3)");
                drainWalQueue();
                final TableToken revToken = engine.verifyTableName("w_b1_rev");

                bindVariableService.clear();
                bindVariableService.setStr(0, INVERTED_AT_0300);
                try {
                    execute("ALTER TABLE w_b1_rev DROP PARTITION WHERE ts NOT IN $1");
                    execute("ALTER TABLE w_b1_rev DROP PARTITION WHERE ts IN $1");
                } finally {
                    bindVariableService.clear();
                }
                execute("ALTER TABLE w_b1_rev DROP PARTITION WHERE ts NOT IN concat('$today + 570m..', CASE WHEN now() > 0 THEN '$now' ELSE '$now' END)");
                // Row-varying EqTimestampStrFunction reversed range at 03:00
                execute("ALTER TABLE w_b1_rev DROP PARTITION WHERE ts NOT IN concat('$today + 570m..', CASE WHEN ts > 0 THEN '$now' ELSE '$now' END)");
                // Parse-on-eval and parse-first literals with reversed range at 03:00
                execute("ALTER TABLE w_b1_rev DROP PARTITION WHERE ts NOT IN '[$today + 570m..$now@+00:00, 2024-01-03]T[09:00,10:00]'");
                execute("ALTER TABLE w_b1_rev DROP PARTITION WHERE ts NOT IN '[$today + 570m..$now, 2025-01-24]#XNYS;1h'");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(revToken));
                assertPartitionState(revToken, 3, 0, 3);

                // 4. Row-varying malformed EqTimestampStrFunction fails closed as WAL-recoverable
                // at WAL apply (0 partitions dropped, table stays unsuspended, writes keep applying).
                execute("CREATE TABLE w_b1_rowbad (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_b1_rowbad VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2), ('2024-01-03T12:00:00.000000Z', 3)");
                drainWalQueue();
                final TableToken rowBadToken = engine.verifyTableName("w_b1_rowbad");
                execute("ALTER TABLE w_b1_rowbad DROP PARTITION WHERE ts NOT IN to_str(ts, 'yyyy/MM/dd')");
                drainWalQueue();
                assertWalHealthyAndWritesApply(rowBadToken, "w_b1_rowbad", 3, 0, 3, "2024-01-04T12:00:00.000000Z");

                // 5. Commit-clock TIMESTAMP_NS overflow under NOT IN drops 0 partitions and does not suspend.
                final long dec10 = MicrosFormatUtils.parseTimestamp("2026-12-10T12:00:00.000000Z");
                final long dec2 = MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z");
                setCurrentMicros(dec10);
                execute("CREATE TABLE w_b1_nsover (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_b1_nsover VALUES ('2026-12-01T12:00:00.000000000Z', 1), ('2026-12-02T12:00:00.000000000Z', 2), ('2026-12-03T12:00:00.000000000Z', 3)");
                drainWalQueue();
                final TableToken nsOverToken = engine.verifyTableName("w_b1_nsover");
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile(
                            "ALTER TABLE w_b1_nsover DROP PARTITION WHERE ts NOT IN '$today - 127540dT03:15@Australia/Sydney;-7d'",
                            sqlExecutionContext
                    );
                    setCurrentMicros(dec2);
                    try (OperationFuture fut = cq.execute(null)) {
                        fut.await();
                    }
                }
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(nsOverToken));
                assertPartitionState(nsOverToken, 3, 0, 3);

                // 6. Legacy malformed literal written directly to WAL fails closed (0 partitions dropped).
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-04T12:00:00.000000Z"));
                execute("CREATE TABLE w_b1_legacy (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_b1_legacy VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2), ('2024-01-03T12:00:00.000000Z', 3)");
                drainWalQueue();
                final TableToken legacyToken = engine.verifyTableName("w_b1_legacy");
                writeLegacyAlterDropPartition(legacyToken, "ALTER TABLE w_b1_legacy DROP PARTITION WHERE ts NOT IN '$today;1x'");
                drainWalQueue();
                Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(legacyToken));
                assertPartitionState(legacyToken, 3, 0, 3);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAlterPartitionWhereNonConstantTickErrorsFailClosedWithoutSuspending() throws Exception {
        // Non-constant, non-runtime-constant STRING/VARCHAR TICK expressions (EqTimestampStrFunction)
        // in WAL ALTER TABLE ... PARTITION WHERE compile without evaluating the RHS while reader == null,
        // so clients receive OK. At WAL apply, every TICK parse/evaluation error must fail closed via
        // partitionManipulationRecoverable() with 0 partitions changed and without suspending the table,
        // while non-WAL ALTERs stay synchronous and WAL UPDATEs stay lenient.
        assertMemoryLeak(() -> {
            final long noon = MicrosFormatUtils.parseTimestamp("2024-01-04T12:00:00.000000Z");
            setCurrentMicros(noon);
            try {
                int tableIdx = 0;
                final String[] actions = {"DROP PARTITION", "DETACH PARTITION", "CONVERT PARTITION TO PARQUET"};
                final String[] predicates = {
                        "ts IN to_str(systimestamp(), 'yyyy/MM/dd')",
                        "ts NOT IN to_str(systimestamp(), 'yyyy/MM/dd')",
                        "NOT (ts IN to_str(systimestamp(), 'yyyy/MM/dd'))",
                        "ts IN to_str(systimestamp(), 'yyyy/MM/dd')::VARCHAR",
                        "ts IN to_str(sysdate(), 'yyyy/MM/dd')",
                        "ts IN concat(ts::STRING, 'x')",
                        "ts NOT IN concat(ts::VARCHAR, 'x')",
                        "ts IN to_str(ts, 'yyyy/MM/dd')",
                        "ts IN concat(to_str(systimestamp(), 'yyyy-MM-dd'), '@Invalid/Zone')",
                        "ts IN CASE WHEN ts > 0 THEN '' ELSE '' END",
                        "ts IN CASE WHEN ts > 0 THEN '[;;;T0]T09:00;1h' ELSE '' END",
                        "ts IN CASE WHEN ts > 0 THEN '[$today..$today + 2000d]T09:00' ELSE '' END",
                        "ts IN CASE WHEN ts > 0 THEN '$today + 100000y' ELSE '' END",
                        "ts IN CASE WHEN ts = '2024-01-01T00:00:00.000000Z' THEN '2024-01-01' ELSE 'bad' END",
                        "ts IN '2024-01-01' OR ts IN to_str(systimestamp(), 'yyyy/MM/dd')",
                        "ts = '2024-01-01T00:00:00.000000Z' AND ts IN to_str(systimestamp(), 'yyyy/MM/dd')"
                };

                // 1. DROP, DETACH, and CONVERT TO PARQUET on TIMESTAMP and TIMESTAMP_NS tables.
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    for (String action : actions) {
                        final String name = "w_b3_" + (++tableIdx);
                        execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        execute("INSERT INTO " + name + " VALUES "
                                + "('2024-01-01T12:00:00.000000Z', 1), "
                                + "('2024-01-02T12:00:00.000000Z', 2)");
                        drainWalQueue();
                        final TableToken token = engine.verifyTableName(name);

                        for (String pred : predicates) {
                            execute("ALTER TABLE " + name + " " + action + " WHERE " + pred);
                        }
                        drainWalQueue();
                        assertWalHealthyAndWritesApply(token, name, 2, 0, 2, "2024-01-03T12:00:00.000000Z");
                    }
                }

                // 2. CONVERT PARTITION TO NATIVE on parquet partitions preserves both partitions without suspending.
                execute("CREATE TABLE w_b3_native (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_b3_native VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
                drainWalQueue();
                execute("ALTER TABLE w_b3_native CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
                drainWalQueue();
                final TableToken nativeToken = engine.verifyTableName("w_b3_native");
                assertPartitionState(nativeToken, 2, 2, 2);
                execute("ALTER TABLE w_b3_native CONVERT PARTITION TO NATIVE WHERE ts IN to_str(systimestamp(), 'yyyy/MM/dd')");
                execute("ALTER TABLE w_b3_native CONVERT PARTITION TO NATIVE WHERE ts NOT IN concat(ts::STRING, 'x')");
                drainWalQueue();
                assertWalHealthyAndWritesApply(nativeToken, "w_b3_native", 2, 2, 2, "2024-01-03T12:00:00.000000Z");

                // 3. Empty WAL table stays unsuspended and accepts follow-up inserts.
                execute("CREATE TABLE w_b3_empty (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                drainWalQueue();
                final TableToken emptyToken = engine.verifyTableName("w_b3_empty");
                execute("ALTER TABLE w_b3_empty DROP PARTITION WHERE ts IN to_str(systimestamp(), 'yyyy/MM/dd')");
                execute("ALTER TABLE w_b3_empty DROP PARTITION WHERE ts NOT IN to_str(systimestamp(), 'yyyy/MM/dd')");
                drainWalQueue();
                assertWalHealthyAndWritesApply(emptyToken, "w_b3_empty", 0, 0, 0, "2024-01-03T12:00:00.000000Z");

                // 4. Non-WAL table stays synchronous and preserves all partitions on both IN and NOT IN.
                execute("CREATE TABLE nw_b3 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO nw_b3 VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
                final String nwIn = "ALTER TABLE nw_b3 DROP PARTITION WHERE ts IN to_str(systimestamp(), 'yyyy/MM/dd')";
                assertExceptionNoLeakCheck(nwIn, nwIn.indexOf("to_str"), "Invalid date: 2024/01/04");
                final String nwNotIn = "ALTER TABLE nw_b3 DROP PARTITION WHERE ts NOT IN to_str(ts, 'yyyy/MM/dd')";
                assertExceptionNoLeakCheck(nwNotIn, nwNotIn.indexOf("to_str"), "Invalid date: 2024/01/01");
                assertPartitionState(engine.verifyTableName("nw_b3"), 2, 0, 2);

                // 5. WAL UPDATE stays lenient on the same non-constant TICK predicate (acts as NULL).
                final TableToken updInToken = createTable(true);
                update("UPDATE " + updInToken.getTableName() + " SET v = 2 WHERE ts IN to_str(systimestamp(), 'yyyy/MM/dd')");
                assertApplied(updInToken, "11111");
                final TableToken updNotInToken = createTable(true);
                update("UPDATE " + updNotInToken.getTableName() + " SET v = 2 WHERE ts NOT IN to_str(systimestamp(), 'yyyy/MM/dd')");
                assertApplied(updNotInToken, "22222");

                // 6. Restart survival: a reopened engine running CheckWalTransactionsJob sees the table
                // healthy with the ALTER skipped and subsequent inserts applied.
                final File dbDir = temp.newFolder("w_b3_restart_db");
                final DefaultCairoConfiguration restartConf = new DefaultCairoConfiguration(dbDir.getAbsolutePath()) {
                    @Override
                    public MicrosecondClock getMicrosecondClock() {
                        return () -> noon;
                    }
                };
                try (
                        CairoEngine eng1 = new CairoEngine(restartConf);
                        SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(eng1, 1);
                        ApplyWal2TableJob apply1 = new ApplyWal2TableJob(eng1, 1)
                ) {
                    ctx1.with(AllowAllSecurityContext.INSTANCE);
                    eng1.execute("CREATE TABLE w_b3_restart (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx1);
                    eng1.execute("INSERT INTO w_b3_restart VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)", ctx1);
                    apply1.drain(0);
                    eng1.execute("ALTER TABLE w_b3_restart DROP PARTITION WHERE ts IN to_str(systimestamp(), 'yyyy/MM/dd')", ctx1);
                    eng1.execute("ALTER TABLE w_b3_restart DROP PARTITION WHERE ts NOT IN concat(ts::STRING, 'x')", ctx1);
                    eng1.execute("INSERT INTO w_b3_restart VALUES ('2024-01-03T12:00:00.000000Z', 3)", ctx1);
                    apply1.drain(0);
                    final TableToken tok1 = eng1.verifyTableName("w_b3_restart");
                    Assert.assertFalse(eng1.getTableSequencerAPI().isSuspended(tok1));
                    Assert.assertEquals(4L, eng1.getTableSequencerAPI().getTxnTracker(tok1).getWriterTxn());
                }
                try (
                        CairoEngine eng2 = new CairoEngine(restartConf);
                        SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(eng2, 1);
                        CheckWalTransactionsJob check2 = new CheckWalTransactionsJob(eng2);
                        ApplyWal2TableJob apply2 = new ApplyWal2TableJob(eng2, 1)
                ) {
                    ctx2.with(AllowAllSecurityContext.INSTANCE);
                    check2.run();
                    apply2.drain(0);
                    final TableToken tok2 = eng2.verifyTableName("w_b3_restart");
                    Assert.assertFalse(eng2.getTableSequencerAPI().isSuspended(tok2));
                    Assert.assertEquals(4L, eng2.getTableSequencerAPI().getTxnTracker(tok2).getWriterTxn());
                    assertQuery("SELECT ts, v FROM w_b3_restart ORDER BY ts")
                            .withEngine(eng2)
                            .withContext(ctx2)
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2024-01-01T12:00:00.000000Z\t1
                                    2024-01-02T12:00:00.000000Z\t2
                                    2024-01-03T12:00:00.000000Z\t3
                                    """);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAlterPartitionWhereParseOnEvalCrossesLimitsFailsClosedWithoutSuspending() throws Exception {
        // Parse-on-evaluation and parseFirst TICK literals in WAL ALTER TABLE ... PARTITION WHERE
        // must fail closed as WAL-recoverable without suspending when the commit clock crosses
        // the interval cap, expanded-leaves budget, or TIMESTAMP/TIMESTAMP_NS range bounds, while
        // malformed legacy parse-on-eval literals still suspend and non-WAL ALTERs stay synchronous.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            try {
                final long mar01At12 = MicrosFormatUtils.parseTimestamp("2025-03-01T12:00:00.000000Z");
                final long mar01At08 = MicrosFormatUtils.parseTimestamp("2025-03-01T08:00:00.000000Z");
                final long apr01At12 = MicrosFormatUtils.parseTimestamp("2025-04-01T12:00:00.000000Z");
                final long jan24At12 = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
                final long jan27At12 = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
                final long dec10_2026 = MicrosFormatUtils.parseTimestamp("2026-12-10T12:00:00.000000Z");
                final long dec09_2026 = MicrosFormatUtils.parseTimestamp("2026-12-09T12:00:00.000000Z");
                final long dec11_2026 = MicrosFormatUtils.parseTimestamp("2026-12-11T12:00:00.000000Z");

                // 1. All 4 ALTER PARTITION actions and both IN / NOT IN on a parse-on-eval numeric
                // time bracket crossing the 1,024 interval cap (Mar 1: 29*34 = 986 <= 1024;
                // Apr 1: 32*34 = 1088 > 1024).
                final String numBracket = "[$today - 1M..$today]T[00..16]:[00,30]:00;1m";
                assertParsedOnEvaluation(MicrosTimestampDriver.INSTANCE, numBracket);
                setCurrentMicros(mar01At12);
                execute("CREATE TABLE w_b2_actions (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_b2_actions VALUES "
                        + "('2024-01-01T12:00:00.000000Z', 1), "
                        + "('2024-01-02T12:00:00.000000Z', 2), "
                        + "('2024-01-03T12:00:00.000000Z', 3)");
                execute("ALTER TABLE w_b2_actions CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                drainWalQueue();
                final TableToken actionsToken = engine.verifyTableName("w_b2_actions");
                assertPartitionState(actionsToken, 3, 1, 3);

                for (String op : new String[]{"IN", "NOT IN"}) {
                    for (String action : new String[]{
                            "DROP PARTITION",
                            "DETACH PARTITION",
                            "CONVERT PARTITION TO PARQUET",
                            "CONVERT PARTITION TO NATIVE"
                    }) {
                        compileAtT1ExecuteAtT2(
                                "ALTER TABLE w_b2_actions " + action + " WHERE ts " + op + " '" + numBracket + "'",
                                mar01At12,
                                apr01At12
                        );
                    }
                }
                drainWalQueue();
                assertWalHealthyAndWritesApply(actionsToken, "w_b2_actions", 3, 1, 3, "2024-01-04T12:00:00.000000Z");

                // 2. Remaining parse-on-eval shapes + parseFirst() + compiled per-slot @tz range
                // crossing the default 1,024 cap: static+time-list, ISO Z, per-slot @tz range
                // (compiled IR and parse-on-eval suffix-bracket), repeating suffix, and parseFirst().
                final Object[][] capCases = {
                        {"w_b2_static_tl", "[2024-01-02T09:00, $now..$today + 511d]T[09:00,10:00]", mar01At12, mar01At08, Boolean.TRUE},
                        {"w_b2_iso_z", "[$now..$today + 1024d]T09:00:00Z;1h", mar01At12, mar01At08, Boolean.TRUE},
                        {"w_b2_slot_tz", "[$now..$today + 512d]T[09:00@+00:00,11:00@+01:00]", mar01At12, mar01At08, Boolean.FALSE},
                        {"w_b2_slot_tz_parse", "[$now..$today + 512d]T[09:00@+00:00,11:00@+01:00]:[00]", mar01At12, mar01At08, Boolean.TRUE},
                        {"w_b2_repeat", "[$now..$today + 1d]T09:00;1m;1d;1024", mar01At12, mar01At08, Boolean.TRUE},
                        {
                                "w_b2_parse_first",
                                "[$today - 2d..$today, 2025-01-22T[00..23]:[00..59]:00, 2025-01-23T[00..23]:[00..59]:00, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m",
                                jan24At12,
                                jan27At12,
                                Boolean.TRUE
                        }
                };
                for (Object[] c : capCases) {
                    final String name = (String) c[0];
                    final String literal = (String) c[1];
                    final long t1 = (Long) c[2];
                    final long t2 = (Long) c[3];
                    final boolean expectedParsedOnEval = (Boolean) c[4];
                    if (expectedParsedOnEval) {
                        assertParsedOnEvaluation(MicrosTimestampDriver.INSTANCE, literal);
                    } else {
                        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                                MicrosTimestampDriver.INSTANCE, configuration, literal, 0, literal.length(), 0)) {
                            Assert.assertFalse("expected compiled IR for " + literal, compiled.isParsedOnEvaluation());
                        }
                    }
                    setCurrentMicros(t1);
                    execute("CREATE TABLE " + name + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                    drainWalQueue();
                    final TableToken token = engine.verifyTableName(name);
                    for (String op : new String[]{"IN", "NOT IN"}) {
                        compileAtT1ExecuteAtT2(
                                "ALTER TABLE " + name + " DROP PARTITION WHERE ts " + op + " '" + literal + "'",
                                t1,
                                t2
                        );
                    }
                    drainWalQueue();
                    assertWalHealthyAndWritesApply(token, name, 3, 0, 3, "2024-01-04T12:00:00.000000Z");
                }

                // 3. TIMESTAMP_NS and TIMESTAMP full-day, date-var, and duration overflows on
                // parse-on-eval literals across lower (1677) and upper (2262 / 294247) bounds.
                final Object[][] overflowCases = {
                        // Lower TIMESTAMP_NS timestamp bound (1677-09-22 -> 1677-09-21T00:00 < min)
                        {"w_b2_ns_ts_lo", "TIMESTAMP_NS", "$today - 127548dT[00..01]:00", dec10_2026, dec09_2026},
                        // Lower TIMESTAMP_NS mixed-range full-day start bound (1677-09-21T12:00)
                        {"w_b2_ns_mix_lo", "TIMESTAMP_NS", "[$now - 127548d..$today - 127547d]T[00..01]:00", dec10_2026, dec09_2026},
                        // Upper TIMESTAMP_NS single-var full-day bound (2262-04-10 -> 2262-04-11)
                        {"w_b2_ns_day_hi", "TIMESTAMP_NS", "$today + 85954dT[00..01]:00", dec09_2026, dec10_2026},
                        // Upper TIMESTAMP_NS range startDay full-day bound (2262-04-11..2262-04-11)
                        {"w_b2_ns_rng_slo", "TIMESTAMP_NS", "[$today + 85954d..$today + 85954d]T[00..01]:00", dec09_2026, dec10_2026},
                        // Upper TIMESTAMP_NS range endDay full-day bound (2262-04-10..2262-04-11)
                        {"w_b2_ns_rng_ehi", "TIMESTAMP_NS", "[$today + 85953d..$today + 85954d]T[00..01]:00", dec09_2026, dec10_2026},
                        // Upper TIMESTAMP_NS mixed-range endDay full-day bound (2262-04-11T12:00)
                        {"w_b2_ns_mix_hi", "TIMESTAMP_NS", "[$today + 85953d..$now + 85954d]T[00..01]:00", dec09_2026, dec10_2026},
                        // Upper TIMESTAMP_NS timestamp bound (2262-04-10 -> 2262-04-12)
                        {"w_b2_ns_ts_hi", "TIMESTAMP_NS", "$today + 85954dT[00..01]:00", dec09_2026, dec11_2026},
                        // Upper TIMESTAMP_NS duration overflow (2262-04-09T01:00 + 2d -> 2262-04-10T01:00 + 2d)
                        {"w_b2_ns_dur_hi", "TIMESTAMP_NS", "$today + 85953dT[00..01]:00;2d", dec09_2026, dec10_2026},
                        // Upper TIMESTAMP (micros) duration overflow (2025-01-01 + 292222y -> 2025-01-15 + 292222y)
                        {"w_b2_us_ts_hi", "TIMESTAMP", "$todayT[00..01]:00;292222y", MicrosFormatUtils.parseTimestamp("2025-01-01T12:00:00.000000Z"), MicrosFormatUtils.parseTimestamp("2025-01-15T12:00:00.000000Z")}
                };
                for (Object[] c : overflowCases) {
                    final String name = (String) c[0];
                    final String tsType = (String) c[1];
                    final String literal = (String) c[2];
                    final long t1 = (Long) c[3];
                    final long t2 = (Long) c[4];
                    final TimestampDriver driver = "TIMESTAMP_NS".equals(tsType)
                            ? NanosTimestampDriver.INSTANCE
                            : MicrosTimestampDriver.INSTANCE;
                    assertParsedOnEvaluation(driver, literal);
                    setCurrentMicros(t1);
                    execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                    drainWalQueue();
                    final TableToken token = engine.verifyTableName(name);
                    for (String op : new String[]{"IN", "NOT IN"}) {
                        compileAtT1ExecuteAtT2(
                                "ALTER TABLE " + name + " DROP PARTITION WHERE ts " + op + " '" + literal + "'",
                                t1,
                                t2
                        );
                    }
                    drainWalQueue();
                    assertWalHealthyAndWritesApply(token, name, 3, 0, 3, "2024-01-04T12:00:00.000000Z");
                }

                // 4. Expanded-leaves budget (checkWorkUnit and checkAdditionalWorkUnits) crossing
                // a configured limit on parse-on-eval literals fails closed without suspending.
                setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_EXPANDED_LEAVES, 1520);
                final Object[][] leafCases = {
                        // 29*48 = 1,392 <= 1,520 at Mar 1; 32*48 = 1,536 > 1,520 at Apr 1 (merges to 29/32 intervals)
                        {"w_b2_leaves_wu", "[$today - 1M..$today]T[00..23]:[00,30];1h", mar01At12, apr01At12},
                        // 29*50 = 1,450 <= 1,520 at Mar 1; 32*50 = 1,600 > 1,520 at Apr 1 (hits checkAdditionalWorkUnits on day 31)
                        {"w_b2_leaves_rep", "[$today - 1M..$today]T09:00;25h;1d;50", mar01At12, apr01At12}
                };
                for (Object[] c : leafCases) {
                    final String name = (String) c[0];
                    final String literal = (String) c[1];
                    final long t1 = (Long) c[2];
                    final long t2 = (Long) c[3];
                    assertParsedOnEvaluation(MicrosTimestampDriver.INSTANCE, literal);
                    setCurrentMicros(t1);
                    execute("CREATE TABLE " + name + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                    drainWalQueue();
                    final TableToken token = engine.verifyTableName(name);
                    compileAtT1ExecuteAtT2(
                            "ALTER TABLE " + name + " DROP PARTITION WHERE ts NOT IN '" + literal + "'",
                            t1,
                            t2
                    );
                    drainWalQueue();
                    assertWalHealthyAndWritesApply(token, name, 3, 0, 3, "2024-01-04T12:00:00.000000Z");
                }

                // 5. Malformed legacy parse-on-eval WAL ALTERs must still suspend the table with 0
                // partitions dropped.
                setCurrentMicros(mar01At12);
                final String[][] legacyBad = {
                        {"w_b2_bad_unit", "$now - 1H"},
                        {"w_b2_bad_tz", "[$today@Bogus/Zone]T[00..01]:00"},
                        {"w_b2_bad_time", "[$today]T[25:00]"},
                        {"w_b2_bad_dur", "[2025-01-01..$today]T[00..01]:00;bad"}
                };
                for (String[] c : legacyBad) {
                    execute("CREATE TABLE " + c[0] + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + c[0] + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                    drainWalQueue();
                    final TableToken token = engine.verifyTableName(c[0]);
                    writeLegacyAlterDropPartition(token, "ALTER TABLE " + c[0] + " DROP PARTITION WHERE ts NOT IN '" + c[1] + "'");
                    drainWalQueue();
                    Assert.assertTrue(c[0] + " must suspend on malformed literal", engine.getTableSequencerAPI().isSuspended(token));
                    assertPartitionState(token, 3, 0, 3);
                }

                // 6. Non-WAL ALTER with parse-on-eval over-limit / overflow stays synchronous.
                setCurrentMicros(apr01At12);
                execute("CREATE TABLE nw_b2 (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO nw_b2 VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
                final String nwCapSql = "ALTER TABLE nw_b2 DROP PARTITION WHERE ts NOT IN '" + numBracket + "'";
                assertExceptionNoLeakCheck(nwCapSql, nwCapSql.indexOf('\''), "Bracket expansion produces too many intervals (max 1024)");
                final String nwLeafSql = "ALTER TABLE nw_b2 DROP PARTITION WHERE ts NOT IN '[$today - 1M..$today]T[00..23]:[00,30];1h'";
                assertExceptionNoLeakCheck(nwLeafSql, nwLeafSql.indexOf('\''), "Interval expansion exceeds maximum leaf count (max 1520)");
                assertPartitionState(engine.verifyTableName("nw_b2"), 2, 0, 2);

                setCurrentMicros(dec09_2026);
                execute("CREATE TABLE nw_b2_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO nw_b2_ns VALUES ('2024-01-01T12:00:00.000000000Z', 1), ('2024-01-02T12:00:00.000000000Z', 2)");
                final String nwNsTsSql = "ALTER TABLE nw_b2_ns DROP PARTITION WHERE ts NOT IN '$today - 127548dT[00..01]:00'";
                assertExceptionNoLeakCheck(
                        nwNsTsSql,
                        nwNsTsSql.indexOf('\''),
                        "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]"
                );
                setCurrentMicros(dec10_2026);
                final String nwNsDaySql = "ALTER TABLE nw_b2_ns DROP PARTITION WHERE ts NOT IN '$today + 85954dT[00..01]:00'";
                assertExceptionNoLeakCheck(
                        nwNsDaySql,
                        nwNsDaySql.indexOf('\''),
                        "Date expression day is outside valid full-day TIMESTAMP_NS range [1677-09-22, 2262-04-10]"
                );
                assertPartitionState(engine.verifyTableName("nw_b2_ns"), 2, 0, 2);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAlterPartitionWhereRuntimeConstLimitsFailClosedWithoutSuspending() throws Exception {
        // Runtime-constant TICK predicates ($1 binds and concat(..., now())) crossing any
        // isTickEvalLimit bound between compile time t1 and WAL commit time t2 must fail closed
        // as WAL-recoverable with 0 partitions modified and without suspending the table, across
        // all partition actions, IN/NOT IN/compound predicates, TIMESTAMP and TIMESTAMP_NS, and
        // STRING/VARCHAR binds, while non-WAL ALTERs stay synchronous and WAL UPDATEs stay lenient.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            try {
                final long overflowT1 = MicrosFormatUtils.parseTimestamp("2025-01-09T23:59:59.999999Z");
                final long overflowT2 = MicrosFormatUtils.parseTimestamp("2025-01-10T00:00:00.000000Z");
                final long leavesT1 = MicrosFormatUtils.parseTimestamp("2025-04-29T23:59:59.999999Z");
                final long leavesT2 = MicrosFormatUtils.parseTimestamp("2025-04-30T00:00:00.000000Z");
                final long nsT1 = MicrosFormatUtils.parseTimestamp("2026-12-09T23:59:59.999999Z");
                final long nsT2 = MicrosFormatUtils.parseTimestamp("2026-12-10T00:00:00.000000Z");
                final long capT1 = MicrosFormatUtils.parseTimestamp("2025-03-30T23:59:59.999999Z");
                final long capT2 = MicrosFormatUtils.parseTimestamp("2025-03-31T00:00:00.000000Z");
                final long repT1 = MicrosFormatUtils.parseTimestamp("2025-01-04T23:59:59.999999Z");
                final long repT2 = MicrosFormatUtils.parseTimestamp("2025-01-05T00:00:00.000000Z");

                final String overflowExpr = "$todayT09:00;292222y";
                final String leavesExpr = "[$today - 2M..$today]T[00..18]:[00..59]:[00..59];2d";
                final String nsDurExpr = "$today + 85953dT09:00;2d";
                final String nsDayExpr = "$today + 85954dT09:00";
                final String nsLoExpr = "$today - 127548dT09:00";
                final String capExpr = "[$today - 1M..$today]T[00..10]:[00,20,40]:00;1m";

                // 1. All 4 partition actions, IN/NOT IN/NOT(...)/compound predicates, STRING & VARCHAR
                // $1 binds, and concat(...) crossing a 1-us UTC midnight TIMESTAMP duration overflow.
                setCurrentMicros(overflowT1);
                execute("CREATE TABLE w_rc_actions (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_rc_actions VALUES "
                        + "('2024-01-01T12:00:00.000000Z', 1), "
                        + "('2024-01-02T12:00:00.000000Z', 2), "
                        + "('2024-01-03T12:00:00.000000Z', 3)");
                execute("ALTER TABLE w_rc_actions CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                drainWalQueue();
                final TableToken actionsToken = engine.verifyTableName("w_rc_actions");
                assertPartitionState(actionsToken, 3, 1, 3);

                final String[] actions = {
                        "DROP PARTITION",
                        "DETACH PARTITION",
                        "CONVERT PARTITION TO PARQUET",
                        "CONVERT PARTITION TO NATIVE"
                };
                for (String action : actions) {
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        bindVariableService.clear();
                        if (isVarchar) {
                            bindVariableService.setVarchar(0, new Utf8String(overflowExpr));
                        } else {
                            bindVariableService.setStr(0, overflowExpr);
                        }
                        try {
                            for (String pred : new String[]{
                                    "ts IN $1",
                                    "ts NOT IN $1",
                                    "ts NOT IN ($1)",
                                    "NOT (ts IN $1)",
                                    "ts IN '2024-01-01' OR ts IN $1",
                                    "ts = '2024-01-01T00:00:00.000000Z' AND ts NOT IN $1"
                            }) {
                                compileAtT1ExecuteAtT2("ALTER TABLE w_rc_actions " + action + " WHERE " + pred, overflowT1, overflowT2);
                            }
                        } finally {
                            bindVariableService.clear();
                        }
                    }
                    for (String op : new String[]{"IN", "NOT IN"}) {
                        // Date-variable runtime constant and static-date addDuration overflow via concat(..., now()).
                        compileAtT1ExecuteAtT2(
                                "ALTER TABLE w_rc_actions " + action + " WHERE ts " + op + " concat('" + overflowExpr + "', left(to_str(now(), 'yyyy'), 0))",
                                overflowT1,
                                overflowT2
                        );
                        compileAtT1ExecuteAtT2(
                                "ALTER TABLE w_rc_actions " + action + " WHERE ts " + op + " concat('2025-01-', to_str(now(), 'dd'), 'T09:00;292222y')",
                                overflowT1,
                                overflowT2
                        );
                    }
                }
                drainWalQueue();
                assertWalHealthyAndWritesApply(actionsToken, "w_rc_actions", 3, 1, 3, "2024-01-04T12:00:00.000000Z");

                // 2. Default 4,194,304 expanded leaves, TIMESTAMP_NS upper/lower bounds, 1,024 cap,
                // and bare encoded repeat leaf cap crossing 1-us UTC midnight boundaries.
                final Object[][] limitCrossingCases = {
                        {"w_rc_leaves", "TIMESTAMP", leavesExpr, "concat('" + leavesExpr + "', left(to_str(now(), 'yyyy'), 0))", leavesT1, leavesT2},
                        {"w_rc_ns_dur", "TIMESTAMP_NS", nsDurExpr, "concat('" + nsDurExpr + "', left(to_str(now(), 'yyyy'), 0))", nsT1, nsT2},
                        {"w_rc_ns_day", "TIMESTAMP_NS", nsDayExpr, "concat('" + nsDayExpr + "', left(to_str(now(), 'yyyy'), 0))", nsT1, nsT2},
                        {"w_rc_ns_lo", "TIMESTAMP_NS", nsLoExpr, "concat('" + nsLoExpr + "', left(to_str(now(), 'yyyy'), 0))", nsT2, nsT1},
                        {"w_rc_cap", "TIMESTAMP", capExpr, "concat('" + capExpr + "', left(to_str(now(), 'yyyy'), 0))", capT1, capT2},
                        {"w_rc_repeat", "TIMESTAMP", null, "concat('2025-06-01;1h;1s;', to_str(now(), 'dd'), '000000')", repT1, repT2}
                };
                for (Object[] c : limitCrossingCases) {
                    final String name = (String) c[0];
                    final String tsType = (String) c[1];
                    final String bindVal = (String) c[2];
                    final String concatExpr = (String) c[3];
                    final long t1 = (Long) c[4];
                    final long t2 = (Long) c[5];

                    setCurrentMicros(t1);
                    execute("CREATE TABLE " + name + " (ts " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + name + " VALUES "
                            + "('2024-01-01T12:00:00.000000Z', 1), "
                            + "('2024-01-02T12:00:00.000000Z', 2), "
                            + "('2024-01-03T12:00:00.000000Z', 3)");
                    drainWalQueue();
                    final TableToken token = engine.verifyTableName(name);

                    for (String op : new String[]{"IN", "NOT IN"}) {
                        if (bindVal != null) {
                            bindVariableService.clear();
                            bindVariableService.setStr(0, bindVal);
                            try {
                                compileAtT1ExecuteAtT2("ALTER TABLE " + name + " DROP PARTITION WHERE ts " + op + " $1", t1, t2);
                            } finally {
                                bindVariableService.clear();
                            }
                        }
                        compileAtT1ExecuteAtT2("ALTER TABLE " + name + " DROP PARTITION WHERE ts " + op + " " + concatExpr, t1, t2);
                    }
                    drainWalQueue();
                    assertWalHealthyAndWritesApply(token, name, 3, 0, 3, "2024-01-04T12:00:00.000000Z");
                }

                // 3. Bare tick-calendar duration leaf budgets (applyDurationToIntervals and
                // ParsedIntervalSuffix.recordVariableStep with mergeRange == null) crossing a
                // lowered leaf cap via concat(..., now()).
                setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_EXPANDED_LEAVES, 2_000);
                final String bigDur = "1M1d".repeat(820);
                setCurrentMicros(repT1);
                execute("CREATE TABLE w_rc_cal (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO w_rc_cal VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
                drainWalQueue();
                final TableToken calToken = engine.verifyTableName("w_rc_cal");
                // XHKG has 2 sessions/day on 2025-01-24: 2 * 1,640 = 3,280 > 2,000; single 1d fits at t1.
                compileAtT1ExecuteAtT2(
                        "ALTER TABLE w_rc_cal DROP PARTITION WHERE ts NOT IN concat('2025-01-24#XHKG;', CASE WHEN now() < '2025-01-05' THEN '1d' ELSE '" + bigDur + "' END)",
                        repT1,
                        repT2
                );
                // XNYS with 2,400 variable steps > 2,000 hits ParsedIntervalSuffix.recordVariableStep.
                final String xnysBigDur = "1M1d".repeat(1200);
                compileAtT1ExecuteAtT2(
                        "ALTER TABLE w_rc_cal DROP PARTITION WHERE ts NOT IN concat('2025-01-24#XNYS;', CASE WHEN now() < '2025-01-05' THEN '1d' ELSE '" + xnysBigDur + "' END)",
                        repT1,
                        repT2
                );
                drainWalQueue();
                assertWalHealthyAndWritesApply(calToken, "w_rc_cal", 2, 0, 2, "2024-01-03T12:00:00.000000Z");

                // 4. Non-WAL ALTER with runtime-constant over-limit / overflow stays synchronous.
                setCurrentMicros(overflowT2);
                execute("CREATE TABLE nw_rc (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO nw_rc VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)");
                final String nwConcat = "ALTER TABLE nw_rc DROP PARTITION WHERE ts NOT IN concat('2025-01-', to_str(now(), 'dd'), 'T09:00;292222y')";
                assertExceptionNoLeakCheck(
                        nwConcat,
                        nwConcat.indexOf("concat"),
                        "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]"
                );
                final String nwRep = "ALTER TABLE nw_rc DROP PARTITION WHERE ts IN concat('2025-06-01;1h;1s;', to_str(now(), 'dd'), '000000')";
                assertExceptionNoLeakCheck(nwRep, nwRep.indexOf("concat"), "Interval expansion exceeds maximum leaf count (max 2000)");
                assertPartitionState(engine.verifyTableName("nw_rc"), 2, 0, 2);

                // 5. WAL UPDATE stays lenient on the same runtime-constant expressions (acts as NULL).
                final TableToken updInToken = createTable(true);
                compileAtT1ExecuteAtT2(
                        "UPDATE " + updInToken.getTableName() + " SET v = 2 WHERE ts IN concat('2025-01-', to_str(now(), 'dd'), 'T09:00;292222y')",
                        overflowT1,
                        overflowT2
                );
                assertApplied(updInToken, "11111");
                final TableToken updNotInToken = createTable(true);
                compileAtT1ExecuteAtT2(
                        "UPDATE " + updNotInToken.getTableName() + " SET v = 2 WHERE ts NOT IN concat('2025-01-', to_str(now(), 'dd'), 'T09:00;292222y')",
                        overflowT1,
                        overflowT2
                );
                assertApplied(updNotInToken, "22222");

                // 6. Restart survival: a reopened engine sees the table unsuspended with the
                // runtime-constant ALTER skipped and subsequent inserts applied.
                final File dbDir = temp.newFolder("w_rc_restart_db");
                final long[] clockRef = {overflowT1};
                final DefaultCairoConfiguration restartConf = new DefaultCairoConfiguration(dbDir.getAbsolutePath()) {
                    @Override
                    public MicrosecondClock getMicrosecondClock() {
                        return () -> clockRef[0];
                    }
                };
                try (
                        CairoEngine eng1 = new CairoEngine(restartConf);
                        SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(eng1, 1);
                        ApplyWal2TableJob apply1 = new ApplyWal2TableJob(eng1, 1)
                ) {
                    ctx1.with(AllowAllSecurityContext.INSTANCE);
                    eng1.execute("CREATE TABLE w_rc_restart (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx1);
                    eng1.execute("INSERT INTO w_rc_restart VALUES ('2024-01-01T12:00:00.000000Z', 1), ('2024-01-02T12:00:00.000000Z', 2)", ctx1);
                    apply1.drain(0);
                    try (SqlCompiler compiler = eng1.getSqlCompiler()) {
                        clockRef[0] = overflowT1;
                        final CompiledQuery cq = compiler.compile(
                                "ALTER TABLE w_rc_restart DROP PARTITION WHERE ts NOT IN concat('2025-01-', to_str(now(), 'dd'), 'T09:00;292222y')",
                                ctx1
                        );
                        clockRef[0] = overflowT2;
                        try (OperationFuture fut = cq.execute(null)) {
                            fut.await();
                        }
                    }
                    eng1.execute("INSERT INTO w_rc_restart VALUES ('2024-01-03T12:00:00.000000Z', 3)", ctx1);
                    apply1.drain(0);
                    final TableToken tok1 = eng1.verifyTableName("w_rc_restart");
                    Assert.assertFalse(eng1.getTableSequencerAPI().isSuspended(tok1));
                    Assert.assertEquals(3L, eng1.getTableSequencerAPI().getTxnTracker(tok1).getWriterTxn());
                }
                try (
                        CairoEngine eng2 = new CairoEngine(restartConf);
                        SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(eng2, 1);
                        CheckWalTransactionsJob check2 = new CheckWalTransactionsJob(eng2);
                        ApplyWal2TableJob apply2 = new ApplyWal2TableJob(eng2, 1)
                ) {
                    ctx2.with(AllowAllSecurityContext.INSTANCE);
                    check2.run();
                    apply2.drain(0);
                    final TableToken tok2 = eng2.verifyTableName("w_rc_restart");
                    Assert.assertFalse(eng2.getTableSequencerAPI().isSuspended(tok2));
                    Assert.assertEquals(3L, eng2.getTableSequencerAPI().getTxnTracker(tok2).getWriterTxn());
                    assertQuery("SELECT ts, v FROM w_rc_restart ORDER BY ts")
                            .withEngine(eng2)
                            .withContext(ctx2)
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    ts\tv
                                    2024-01-01T12:00:00.000000Z\t1
                                    2024-01-02T12:00:00.000000Z\t2
                                    2024-01-03T12:00:00.000000Z\t3
                                    """);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAlterWherePastRangeOrderAtCommitTimeKeepsTableApplying() throws Exception {
        // The client compiles the ALTER at 12:00, when the range is valid, and the WAL commits it the
        // next day at 03:00, when the range starts after it ends. Both IN and NOT IN fail closed as
        // WAL-recoverable: 0 partitions dropped, table stays unsuspended.
        assertMemoryLeak(() -> {
            for (String op : new String[]{"IN", "NOT IN"}) {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z"));
                final TableToken token = createTable(true);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile(
                            "ALTER TABLE " + token.getTableName() + " DROP PARTITION WHERE ts " + op + " '" + INVERTED_AT_0300 + "'",
                            sqlExecutionContext
                    );
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-04T03:00:00.000000Z"));
                    try (OperationFuture fut = cq.execute(null)) {
                        fut.await();
                    }
                }
                assertApplied(token, "11111");
            }
        });
    }

    @Test
    public void testBareDateVariableTickCalendarDurationInUpdate() throws Exception {
        // An UPDATE with a bare date variable expression with a tick calendar and a duration updates
        // what the tick calendar keeps of each time slot, extended by the duration once, as a query
        // selects it, applied from the WAL and run directly. On Friday 2025-01-24, XNYS trades from
        // 14:30 to 21:00Z: the minutes at 15:00 and 16:00, an hour longer, hold the 121 minutes from
        // 15:00 to 17:00, and the minute at 15:00 the 61 minutes from 15:00 to 16:00, which
        // dateadd('h', 1, ts) selects an hour earlier.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
            try {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String name = isWal ? "w" : "nw";
                    execute("CREATE TABLE " + name + " AS ("
                            + "SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts, 1 v FROM long_sequence(2_880)"
                            + ") TIMESTAMP(ts) PARTITION BY DAY" + (isWal ? " WAL" : " BYPASS WAL"));
                    drainWalQueue();
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "$todayT[15:00,16:00]#XNYS;1h");
                    try {
                        update("UPDATE " + name + " SET v = 2 WHERE ts IN $1");
                    } finally {
                        bindVariableService.clear();
                    }
                    drainWalQueue();
                    assertRowsWithValue(name, 2, "121\t2025-01-24T15:00:00.000000Z\t2025-01-24T17:00:00.000000Z");
                    update("UPDATE " + name + " SET v = 3 WHERE dateadd('h', 1, ts) IN '$todayT[15:00@UTC]#XNYS;1h'");
                    drainWalQueue();
                    assertRowsWithValue(name, 3, "61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z");
                }

                // dateadd('h', 1, ts) IN a parser-accepted ISO 'Z' literal parses on every
                // evaluation with single-duration semantics on both non-WAL and WAL tables.
                // Malformed literals such as a trailing empty slot or a shadowed invalid timezone
                // fail cleanly at compile time on both tables without advancing the WAL sequencer.
                for (String name : new String[]{"nw", "w"}) {
                    update("UPDATE " + name + " SET v = 4 WHERE dateadd('h', 1, ts) IN '$todayT15:00:00Z#XNYS;1h'");
                    drainWalQueue();
                    assertRowsWithValue(name, 4, "61\t2025-01-24T14:00:00.000000Z\t2025-01-24T15:00:00.000000Z");
                }
                final TableToken walToken = engine.verifyTableName("w");
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(walToken);
                for (String name : new String[]{"nw", "w"}) {
                    final String trailing = "UPDATE " + name + " SET v = 4 WHERE dateadd('h', 1, ts) IN '$todayT[15:00,]#XNYS;1h'";
                    assertExceptionNoLeakCheck(trailing, trailing.indexOf("'$"), "Empty element in time list");
                    final String bogus = "UPDATE " + name + " SET v = 4 WHERE dateadd('h', 1, ts) IN '$todayT[15:00@UTC]@Bogus#XNYS;1h'";
                    assertExceptionNoLeakCheck(bogus, bogus.indexOf("'$"), "invalid timezone: Bogus");
                }
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(walToken));

                // a duration that does not parse in a bind variable acts as a null value in the apply
                bindVariableService.clear();
                bindVariableService.setStr(0, "$today#XNYS;1x");
                try {
                    update("UPDATE w SET v = 5 WHERE ts IN $1");
                } finally {
                    bindVariableService.clear();
                }
                update("UPDATE w SET v = 6 WHERE ts = '2025-01-25T00:00:00.000000Z'");
                drainWalQueue();
                Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(walToken));
                assertRowsWithValue("w", 5, "0\t\t");
                assertRowsWithValue("w", 6, "1\t2025-01-25T00:00:00.000000Z\t2025-01-25T00:00:00.000000Z");
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBindVariableDateVariablesResolveAtCommitTime() throws Exception {
        // the UPDATE commits at 12:00 and applies at 03:00 the next day: a date variable in a bind
        // variable resolves against the commit time, as one in a literal does, and not against the
        // clock at the time of the apply, which differs on every replay and on every node
        assertMemoryLeak(() -> {
            final long noon = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
            final long nextDay = MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z");
            // 09:30 to 12:00 on the day of the commit
            assertBindUpdateAppliedLater("ts IN $1", INVERTED_AT_0300, noon, nextDay, "11211");
            assertLiteralUpdateAppliedLater("ts IN '" + INVERTED_AT_0300 + "'", noon, nextDay, "11211");
            // the day of the commit
            assertBindUpdateAppliedLater("ts IN $1", "$today", noon, nextDay, "22211");
            assertBindUpdateAppliedLater("ts2 IN $1", "$today", noon, nextDay, "22211");
            assertBindUpdateAppliedLater("ts NOT IN $1", "$today", noon, nextDay, "11122");
            assertLiteralUpdateAppliedLater("ts IN '$today'", noon, nextDay, "22211");
        });
    }

    @Test
    public void testBindVariableInvertedRangeIsEmpty() throws Exception {
        // at 03:00 the range starts at 09:30 and ends at 03:00: it adds no interval, the same as the
        // literal, so IN matches nothing and NOT IN matches every row
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            assertBindUpdateApplied("ts IN $1", INVERTED_AT_0300, "11111");
            assertBindUpdateApplied("ts NOT IN $1", INVERTED_AT_0300, "22222");
            assertBindUpdateApplied("ts2 IN $1", INVERTED_AT_0300, "11111");
            assertBindUpdateApplied("ts2 NOT IN $1", INVERTED_AT_0300, "22222");
            // a list keeps its other elements
            assertBindUpdateApplied("ts IN $1", "[" + INVERTED_AT_0300 + ", $tomorrow]T09:00", "11121");
        });
    }

    @Test
    public void testBindVariableOverIntervalLimitIsNull() throws Exception {
        // nothing checked the value of a bind variable before the apply, so the interval limit holds
        // there, and a value over it acts as a null value
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final String overLimit = "[$today..$today + 2000d]T09:00";
            for (String bindValue : new String[]{overLimit, null}) {
                assertBindUpdateApplied("ts IN $1", bindValue, "11111");
                assertBindUpdateApplied("ts NOT IN $1", bindValue, "22222");
                assertBindUpdateApplied("ts2 IN $1", bindValue, "11111");
                assertBindUpdateApplied("ts2 NOT IN $1", bindValue, "22222");
            }
        });
    }

    @Test
    public void testBindVariableThatDoesNotParseIsNull() throws Exception {
        // the value acts as null, in the interval scan and in the row filter alike, so the UPDATE
        // matches the same rows as with a null bind variable
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            // a range between two points in time ignores its duration, which still has to parse:
            // from 03:00 to 10:00 it would hold the rows of the first day. A range that starts
            // after it ends needs a timezone of its element that parses too: $today would hold
            // the rows of the first day. A point in time ignores the time part of the list, which
            // still has to parse: 08:00 would hold the first row.
            for (String bindValue : new String[]{
                    BAD_ZONE, null, "$now..$now + 7h;1h#Tue", "[$tomorrow..$today@Bogus/Zone, $today]", "[$today + 8h]T[25:00]"
            }) {
                for (boolean isVarchar : new boolean[]{false, true}) {
                    // the interval scan
                    assertBindUpdateApplied("ts IN $1", bindValue, isVarchar, "11111");
                    assertBindUpdateApplied("ts NOT IN $1", bindValue, isVarchar, "22222");
                    assertBindUpdateApplied("ts NOT IN $1 AND ts < '2024-01-03'", bindValue, isVarchar, "22211");
                    // the row filter, null timestamp included
                    assertBindUpdateApplied("ts2 IN $1", bindValue, isVarchar, "11111");
                    assertBindUpdateApplied("ts2 NOT IN $1", bindValue, isVarchar, "22222");
                    // the other side of an OR still decides
                    assertBindUpdateApplied("ts IN $1 OR ts = '2024-01-03T09:00:00.000000Z'", bindValue, isVarchar, "11121");
                    assertBindUpdateApplied("ts2 IN $1 OR v = 3", bindValue, isVarchar, "11111");
                }
            }
        });
    }

    @Test
    public void testBusinessDayRangeWithoutDayWithMalformedElementSuffixFails() throws Exception {
        // On Saturday 2024-01-06 the range of business days of the day holds none, and adds no
        // interval. A timezone or day filter of its element that does not parse fails the UPDATE
        // as it compiles all the same, before the client sees it succeed: the apply would run it
        // as a null value, so NOT IN would update every row. With a timezone that parses, NOT IN
        // updates every row, and IN none.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-06T10:00:00.000000Z"));
            final TableToken token = createTable(true);
            assertUpdateRejected(token, "ts NOT IN '[$today..$today + 0bd@Bogus/Zone]'", "invalid timezone: Bogus/Zone");
            assertUpdateRejected(token, "ts2 NOT IN '[$today..$today + 0bd@Bogus/Zone]'", "invalid timezone: Bogus/Zone");
            assertUpdateRejected(token, "ts IN '[$today..$today + 0bd#Xyz]'", "Invalid day name: Xyz");
            assertApplied(token, "11111");
            assertUpdateApplied("ts NOT IN '[$today..$today + 0bd@+00:00]'", "22222");
            assertUpdateApplied("ts IN '[$today..$today + 0bd@+00:00]'", "11111");
        });
    }

    @Test
    public void testInvertedRangeIsEmptyAtCommitTime() throws Exception {
        // at 03:00 the literal range starts at 09:30 and ends at 03:00. The client compiles it,
        // since whether it starts after it ends depends on the time the statement runs, and the
        // apply runs it at the commit time, where it adds no interval.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            assertUpdateApplied("ts IN '" + INVERTED_AT_0300 + "'", "11111");
            assertUpdateApplied("ts NOT IN '" + INVERTED_AT_0300 + "'", "22222");
            assertUpdateApplied("ts2 IN '" + INVERTED_AT_0300 + "'", "11111");
            assertUpdateApplied("ts2 NOT IN '" + INVERTED_AT_0300 + "'", "22222");
            assertUpdateApplied("dateadd('h', 1, ts) IN '" + INVERTED_AT_0300 + "'", "11111");
            // a range that starts after it ends whenever it runs
            assertUpdateApplied("ts IN '[$tomorrow..$today]'", "11111");
            // an expression that SQL parses on every evaluation keeps its other elements
            assertUpdateApplied("ts IN '[$tomorrow..$today, 2024-01-03]T[09:00,10:00]'", "11121");
            assertUpdateApplied("ts IN '[" + INVERTED_AT_0300 + ", $tomorrow]T09:00'", "11121");
            // a query that a user runs still fails on the range
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM wt1 WHERE ts IN '" + INVERTED_AT_0300 + "'",
                    36,
                    "Invalid date range: start is after end"
            );
        });
    }

    @Test
    public void testLegacyLiteralWithElementTimePartUnderListTimeAppliesAsNull() throws Exception {
        // A WAL that an older build wrote can hold an UPDATE with a literal that SQL now parses on
        // every evaluation and rejects as it compiles: a static element with a time part of its own
        // that starts with a bracket, under a time of the list. The apply keeps the table applying,
        // and runs it as a null value. The literal selected 09:00 on every day of January, and of
        // $today.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"));
            assertLegacyLiteralAppliesAsNull("[2024-01T[09:00,10:00], $today]T09:00");
        });
    }

    @Test
    public void testLegacyLiteralWithMalformedTimeOfPointInTimeAppliesAsNull() throws Exception {
        // A WAL that an older build wrote can hold an UPDATE with a literal that SQL now parses on
        // every evaluation and rejects as it compiles: an element that keeps its own time, under a
        // time part of the list that does not parse. The apply keeps the table applying, and runs it
        // as a null value. The literals selected the row at 09:00 on the day of the commit.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"));
            for (String tickExpr : new String[]{"[$today + 9h@+00:00]T[25:00]", "[$now + 6h..$now + 6h@+00:00]T25:00"}) {
                assertLegacyLiteralAppliesAsNull(tickExpr);
            }
        });
    }

    @Test
    public void testLenientContiguousTimeSuffixOverDiscardLimitInWalUpdate() throws Exception {
        // Under the default interval cap (max=1,024, lenient cap 8 * max = 8,192), a contiguous
        // or coalescing ignored time suffix with more than 8,192 raw leaves merges within the cap
        // at compile time and must apply identically during lenient WAL apply and COMPILE VIEW
        // rather than tripping a raw-leaf cap and applying as NULL (which turns NOT IN into
        // match-all and IN into match-none).
        assertMemoryLeak(() -> {
            final long t1200 = MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z");
            final String ascending10800 = "[$now]T[00..02]:[00..59]:[00..59]";
            final String descending10800 = "[$now]T[02,01,00]:[00..59]:[00..59]";
            final String interleaved9600 = "[$now]T00:[00..15]:[00..59].[0,2,4,6,8,1,3,5,7,9]";
            final String pointRange10800 = "[$now - 1h..$now]T[00..02]:[00..59]:[00..59]";

            for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                final String suffix = "TIMESTAMP_NS".equals(tsType) ? "000Z" : "Z";
                final String expectedExcludeNow = "ts\tv\n"
                        + "2025-01-24T11:00:00.000000" + suffix + "\t2\n"
                        + "2025-01-24T12:00:00.000000" + suffix + "\t1\n"
                        + "2025-01-24T13:00:00.000000" + suffix + "\t2\n";
                final String expectedOnlyNow = "ts\tv\n"
                        + "2025-01-24T11:00:00.000000" + suffix + "\t1\n"
                        + "2025-01-24T12:00:00.000000" + suffix + "\t3\n"
                        + "2025-01-24T13:00:00.000000" + suffix + "\t1\n";
                final String expectedExcludeNowNonDesig = "ts\tv\n"
                        + "2025-01-24T11:00:00.000000" + suffix + "\t4\n"
                        + "2025-01-24T12:00:00.000000" + suffix + "\t1\n"
                        + "2025-01-24T13:00:00.000000" + suffix + "\t4\n";
                final String expectedExcludeRange = "ts\tv\n"
                        + "2025-01-24T11:00:00.000000" + suffix + "\t1\n"
                        + "2025-01-24T12:00:00.000000" + suffix + "\t1\n"
                        + "2025-01-24T13:00:00.000000" + suffix + "\t5\n";

                setCurrentMicros(t1200);
                for (boolean isWal : new boolean[]{true, false}) {
                    final String tbl = (isWal ? "wt_contig_" : "nwt_contig_") + tsType.toLowerCase();
                    execute("CREATE TABLE " + tbl + " (ts " + tsType + ", ts2 " + tsType + ", k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY"
                            + (isWal ? " WAL" : " BYPASS WAL"));
                    execute("""
                            INSERT INTO %s VALUES
                            ('2025-01-24T11:00:00.000000Z', '2025-01-24T11:00:00.000000Z', 'a', 1),
                            ('2025-01-24T12:00:00.000000Z', '2025-01-24T12:00:00.000000Z', 'a', 1),
                            ('2025-01-24T13:00:00.000000Z', '2025-01-24T13:00:00.000000Z', 'a', 1)
                            """.formatted(tbl));
                    if (isWal) {
                        drainWalQueue();
                    }

                    // 1. Designated ts NOT IN ascending, descending, and interleaved > 8,192-leaf suffixes
                    for (String expr : new String[]{ascending10800, descending10800, interleaved9600}) {
                        update("UPDATE " + tbl + " SET v = 1");
                        if (isWal) {
                            drainWalQueue();
                        }
                        update("UPDATE " + tbl + " SET v = 2 WHERE ts NOT IN '" + expr + "'");
                        if (isWal) {
                            final long callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
                            drainWalQueue();
                            Assert.assertEquals(expr, 1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
                            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tbl)));
                        }
                        Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
                        assertQuery("SELECT ts, v FROM " + tbl + " ORDER BY ts")
                                .noLeakCheck()
                                .timestamp("ts")
                                .expectSize()
                                .returns(expectedExcludeNow);
                    }

                    // 2. Designated ts IN 10,800-leaf contiguous suffix updates only the $now row
                    update("UPDATE " + tbl + " SET v = 1");
                    if (isWal) {
                        drainWalQueue();
                    }
                    update("UPDATE " + tbl + " SET v = 3 WHERE ts IN '" + ascending10800 + "'");
                    if (isWal) {
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tbl)));
                    }
                    assertQuery("SELECT ts, v FROM " + tbl + " ORDER BY ts")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expectedOnlyNow);

                    // 3. Non-designated ts2 NOT IN 10,800-leaf contiguous suffix
                    update("UPDATE " + tbl + " SET v = 1");
                    if (isWal) {
                        drainWalQueue();
                    }
                    update("UPDATE " + tbl + " SET v = 4 WHERE ts2 NOT IN '" + ascending10800 + "'");
                    if (isWal) {
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tbl)));
                    }
                    assertQuery("SELECT ts, v FROM " + tbl + " ORDER BY ts")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expectedExcludeNowNonDesig);

                    // 4. Point-in-time range [$now - 1h..$now] with 10,800-leaf contiguous suffix
                    update("UPDATE " + tbl + " SET v = 1");
                    if (isWal) {
                        drainWalQueue();
                    }
                    update("UPDATE " + tbl + " SET v = 5 WHERE ts NOT IN '" + pointRange10800 + "'");
                    if (isWal) {
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tbl)));
                    }
                    assertQuery("SELECT ts, v FROM " + tbl + " ORDER BY ts")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(expectedExcludeRange);
                }
            }

            // 5. Empty day-range fallback compiled when active (22:59:50Z) and applied when empty (23:00:10Z),
            //    plus COMPILE VIEW over a 10,800-leaf contiguous suffix under default max=1,024.
            final long t225950 = MicrosFormatUtils.parseTimestamp("2025-01-24T22:59:50.000000Z");
            final long t230010 = MicrosFormatUtils.parseTimestamp("2025-01-24T23:00:10.000000Z");
            final String fallbackExpr = "[$now, $now + 1h..$today]T[00..02]:[00..59]:[00..59]";
            setCurrentMicros(t225950);
            execute("CREATE TABLE wt_contig_fb (ts TIMESTAMP, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO wt_contig_fb VALUES
                    ('2025-01-24T22:59:50.000000Z', 'a', 1),
                    ('2025-01-24T23:00:10.000000Z', 'a', 1)
                    """);
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                setCurrentMicros(t225950);
                sqlExecutionContext.initNow();
                final CompiledQuery cq = compiler.compile("UPDATE wt_contig_fb SET v = 2 WHERE ts NOT IN '" + fallbackExpr + "'", sqlExecutionContext);
                setCurrentMicros(t230010);
                sqlExecutionContext.initNow();
                try (OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            long callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            drainWalQueue();
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wt_contig_fb")));
            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
            assertQuery("SELECT ts, v FROM wt_contig_fb ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2025-01-24T22:59:50.000000Z\t2
                            2025-01-24T23:00:10.000000Z\t1
                            """);

            setCurrentMicros(t225950);
            execute("CREATE VIEW wt_contig_v AS (SELECT * FROM wt_contig_fb PIVOT (sum(v) FOR k IN (SELECT DISTINCT k FROM wt_contig_fb WHERE ts NOT IN '" + ascending10800 + "')))");
            setCurrentMicros(t230010);
            callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            execute("COMPILE VIEW wt_contig_v");
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
        });
    }

    @Test
    public void testLenientTimeSuffixValidationAvoidsQuadraticMerges() throws Exception {
        // When a date list pairs $now with a range that clips to <= max intervals at compile time
        // (22:59:50Z) but turns empty at commit/recompile time (23:00:10Z), lenient WAL apply and
        // COMPILE VIEW paths invoke validateTimeSuffix() under TICK_CHECK_LENIENT_INTERVAL_LIMIT
        // with unionAppendedIntervals() + mergeWorkDebt amortization (linear merge ops, bounded
        // scratch after exit), matching strict high-cap ALTER and SELECT. Raise max intervals to
        // 200,000 so the 172,800-leaf suffix stays within both the compile-time dropped-interval
        // cap and the lenient WAL safety cap.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 200_000);
            final String expr = "[$now, $now + 1h..$today]T[00..23]:[00..59]:[00..59].[5,0]";
            final long t225950 = MicrosFormatUtils.parseTimestamp("2025-01-24T22:59:50.000000Z");
            final long t230010 = MicrosFormatUtils.parseTimestamp("2025-01-24T23:00:10.000000Z");

            setCurrentMicros(t225950);
            execute("CREATE TABLE wal_suffix_t (ts TIMESTAMP, ts2 TIMESTAMP, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO wal_suffix_t VALUES
                    ('2025-01-24T22:59:50.000000Z', '2025-01-24T22:59:50.000000Z', 'a', 1),
                    ('2025-01-24T23:00:10.000000Z', '2025-01-24T23:00:10.000000Z', 'a', 1)
                    """);
            drainWalQueue();

            // 1. WAL UPDATE on designated timestamp column: compiled at 22:59:50Z, committed at 23:00:10Z
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                setCurrentMicros(t225950);
                sqlExecutionContext.initNow();
                final CompiledQuery cq = compiler.compile("UPDATE wal_suffix_t SET v = 2 WHERE ts IN '" + expr + "'", sqlExecutionContext);
                setCurrentMicros(t230010);
                sqlExecutionContext.initNow();
                try (OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            long callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            long mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
            drainWalQueue();
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            final long walTsMergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
            Assert.assertTrue("expected linear merge ops in lenient WAL UPDATE, got " + walTsMergeOps, walTsMergeOps <= 400_000L);
            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wal_suffix_t")));
            assertQuery("SELECT ts, v FROM wal_suffix_t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2025-01-24T22:59:50.000000Z\t1
                            2025-01-24T23:00:10.000000Z\t2
                            """);

            // 2. WAL UPDATE on non-designated timestamp column (InTimestampTimestampFunctionFactory)
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                setCurrentMicros(t225950);
                sqlExecutionContext.initNow();
                final CompiledQuery cq = compiler.compile("UPDATE wal_suffix_t SET v = 3 WHERE ts2 IN '" + expr + "'", sqlExecutionContext);
                setCurrentMicros(t230010);
                sqlExecutionContext.initNow();
                try (OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
            drainWalQueue();
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            final long walTs2MergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
            Assert.assertTrue("expected linear merge ops in lenient WAL UPDATE ts2, got " + walTs2MergeOps, walTs2MergeOps <= 400_000L);
            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
            assertQuery("SELECT ts, v FROM wal_suffix_t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2025-01-24T22:59:50.000000Z\t1
                            2025-01-24T23:00:10.000000Z\t3
                            """);

            // 3. WAL ALTER TABLE DROP PARTITION evaluates partition predicates strictly at apply
            // time, so the reversed range at 23:00:10Z fails closed as WAL-recoverable before
            // reaching validateTimeSuffix() (0 calls, 0 merges, table stays unsuspended, no
            // partitions dropped). A non-reversed point-in-time list still validates its suffix
            // linearly under strict checks.
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                setCurrentMicros(t225950);
                sqlExecutionContext.initNow();
                final CompiledQuery cq = compiler.compile("ALTER TABLE wal_suffix_t DROP PARTITION WHERE ts IN '" + expr + "'", sqlExecutionContext);
                setCurrentMicros(t230010);
                sqlExecutionContext.initNow();
                try (OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
            drainWalQueue();
            Assert.assertEquals(0L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            Assert.assertEquals(0L, IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wal_suffix_t")));

            execute("ALTER TABLE wal_suffix_t DROP PARTITION WHERE ts IN '[$now]T[00..23]:[00..59]:[00..59].[5,0]'");
            callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
            drainWalQueue();
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            final long alterStrictMergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
            Assert.assertTrue("expected linear merge ops in strict WAL ALTER, got " + alterStrictMergeOps, alterStrictMergeOps <= 400_000L);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wal_suffix_t")));

            // 4. CREATE VIEW at 22:59:50Z + COMPILE VIEW at 23:00:10Z (ViewCompilerExecutionContext)
            setCurrentMicros(t225950);
            execute("CREATE VIEW wal_suffix_v AS (SELECT * FROM wal_suffix_t PIVOT (sum(v) FOR k IN (SELECT DISTINCT k FROM wal_suffix_t WHERE ts IN '" + expr + "')))");
            setCurrentMicros(t230010);
            callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
            execute("COMPILE VIEW wal_suffix_v");
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            final long compileViewMergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
            Assert.assertTrue("expected linear merge ops in COMPILE VIEW, got " + compileViewMergeOps, compileViewMergeOps <= 400_000L);
            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);

            // 5. Strict SELECT with max >> threshold stays linear in merge ops
            callsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
            mergesBefore = IntervalUtils.getUnionRangeMergeIntervalCountForTesting();
            assertQuery("SELECT count() FROM wal_suffix_t WHERE ts IN '[2025-01-24T15:00]T[00..23]:[00..59]:[00..59].[5,0]'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
            Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - callsBefore);
            final long strictMergeOps = IntervalUtils.getUnionRangeMergeIntervalCountForTesting() - mergesBefore;
            Assert.assertTrue("expected linear merge ops under high cap, got " + strictMergeOps, strictMergeOps <= 400_000L);
            Assert.assertTrue(IntervalUtils.getTimeSuffixIntervalsCapacityForTesting() <= 4_096);
        });
    }

    @Test
    public void testLegacyLiteralWithUnknownDurationUnitAppliesAsNull() throws Exception {
        // A WAL that an older build wrote can hold an UPDATE with a literal that SQL now rejects as
        // it compiles, such as one with a duration unit that the timestamp drivers do not add. The
        // apply keeps the table applying, and runs it as a null value, as it runs
        // [$today@+00:00];1x, a literal without IR that does not parse. The literal selected every
        // row before $today, and the rows with a NULL ts2. A range between two points in time
        // ignores its duration, which still has to parse: it selected the rows of the first day.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"));
            for (String tickExpr : new String[]{"$today;1x", "[$today@+00:00];1x", "$now - 1d..$now;1x"}) {
                assertLegacyLiteralAppliesAsNull(tickExpr);
            }
        });
    }

    @Test
    public void testLegacyLiteralWithUnknownOffsetUnitAppliesAsNull() throws Exception {
        // A WAL that an older build wrote can hold an UPDATE with a literal that SQL now rejects as
        // it compiles, such as one with a date variable offset unit that the timestamp drivers do not
        // add. The apply keeps the table applying, and runs it as a null value, as it runs
        // [$now - 1H@+00:00], a literal without IR that does not parse. Previously, the literal
        // evaluated to [LONG_NULL, LONG_NULL] and matched the row with a NULL ts2.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"));
            for (String tickExpr : new String[]{"$now - 1H", "[$now - 1H@+00:00]", "$today..$today + 1x"}) {
                assertLegacyLiteralAppliesAsNull(tickExpr);
            }
        });
    }

    @Test
    public void testLiteralOverIntervalLimitFailsBeforeUpdateIsAcknowledged() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(true);
            // the compiled form
            assertUpdateRejected(token, "ts IN '[$today..$today + 2000d]T09:00'", "Date range expansion produces too many intervals (max 1024)");
            assertUpdateRejected(token, "ts NOT IN '[$today..$today + 2000d]T09:00'", "Date range expansion produces too many intervals (max 1024)");
            assertUpdateRejected(token, "ts2 IN '[$today..$today + 2000d]T09:00'", "Date range expansion produces too many intervals (max 1024)");
            // the form that SQL parses on every evaluation
            assertUpdateRejected(token, "ts IN '[$today..$today + 600d, 2024-01-01]T[09:00,10:00]'", "produces too many intervals (max 1024)");
            assertApplied(token, "11111");
        });
    }

    @Test
    public void testLiteralThatDoesNotParseFailsBeforeUpdateIsAcknowledged() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(true);
            // forms that SQL parses on every evaluation
            assertUpdateRejected(token, "ts IN '[$today,garbage]T[09:00,10:00]'", "Invalid date");
            assertUpdateRejected(token, "ts NOT IN '[$today,garbage]T[09:00,10:00]'", "Invalid date");
            assertUpdateRejected(token, "ts2 IN '[$today,garbage]T[09:00,10:00]'", "Invalid date");
            assertUpdateRejected(token, "ts IN '$todayT[09,14]:[00,99]'", "Invalid date: 2024-01-02T09:99");
            assertUpdateRejected(token, "ts IN '[$today]T[09,14]:[00,99]'", "Invalid date: 2024-01-02T09:99");
            // a duration unit that the timestamp drivers do not add
            assertUpdateRejected(token, "ts IN '$today;1x'", "Invalid duration unit: x");
            assertUpdateRejected(token, "ts NOT IN '$now;1H'", "Invalid duration unit: H");
            assertUpdateRejected(token, "ts2 IN '$today;2D'", "Invalid duration unit: D");
            // a function of the designated timestamp, and an ALTER that drops partitions
            final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
            for (String[] sql : new String[][]{
                    {"UPDATE " + token.getTableName() + " SET v = 2 WHERE dateadd('h', 1, ts) IN '$today;1x'", "x"},
                    {"ALTER TABLE " + token.getTableName() + " DROP PARTITION WHERE ts IN '$today;1D'", "D"}
            }) {
                assertExceptionNoLeakCheck(sql[0], sql[0].indexOf("'$today"), "Invalid duration unit: " + sql[1]);
            }
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
            // an offset unit that the timestamp drivers do not add
            assertUpdateRejected(token, "ts IN '$now - 1H'", 8, "Invalid time unit: H");
            assertUpdateRejected(token, "ts NOT IN '$today + 1Y'", 10, "Invalid time unit: Y");
            assertUpdateRejected(token, "ts2 IN '$now - 1H'", 8, "Invalid time unit: H");
            assertUpdateRejected(token, "ts2 NOT IN '$now - 1H'", 8, "Invalid time unit: H");
            for (String[] sql : new String[][]{
                    {
                            "UPDATE " + token.getTableName() + " SET v = 2 WHERE dateadd('h', 1, ts) IN '$now - 1H'",
                            "H",
                            "8"
                    },
                    {"ALTER TABLE " + token.getTableName() + " DROP PARTITION WHERE ts IN '$today + 1x'", "x", "10"}
            }) {
                final int pos = sql[0].lastIndexOf("'$") + Integer.parseInt(sql[2]);
                assertExceptionNoLeakCheck(sql[0], pos, "Invalid time unit: " + sql[1]);
            }
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
            // a range between two points in time ignores its duration, which still has to parse
            assertUpdateRejected(token, "ts IN '$now - 1h..$now;1x'", "Invalid duration unit: x");
            assertUpdateRejected(token, "ts NOT IN '[$now - 1h..$now@+00:00];1h#Tue'", "Expected number before unit '#'");
            assertUpdateRejected(token, "ts2 IN '$now - 1h..$now;1H'", "Invalid duration unit: H");
            for (String[] sql : new String[][]{
                    {"UPDATE " + token.getTableName() + " SET v = 2 WHERE dateadd('h', 1, ts) IN '$now - 1h..$now;1h#Tue'", "Expected number before unit '#'"},
                    {"ALTER TABLE " + token.getTableName() + " DROP PARTITION WHERE ts IN '$now - 1d..$now;1x'", "Invalid duration unit: x"}
            }) {
                assertExceptionNoLeakCheck(sql[0], sql[0].indexOf("'$now"), sql[1]);
            }
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
            // a static element with a time part of its own that starts with a bracket, under a time
            // of the list: the literal selected 09:00 on every day of January
            final String elementTimePart = "'[2024-01T[09:00,10:00], $today]T09:00'";
            assertUpdateRejected(token, "ts IN " + elementTimePart, "Invalid date: 2024-01-01T09:00T09:00");
            assertUpdateRejected(token, "ts NOT IN " + elementTimePart, "Invalid date: 2024-01-01T09:00T09:00");
            assertUpdateRejected(token, "ts2 IN " + elementTimePart, "Invalid date: 2024-01-01T09:00T09:00");
            // a range that starts after it ends at 03:00, with a timezone or day filter of its
            // element that does not parse: the apply would run it as a range that adds no
            // interval, so NOT IN would update every row
            assertUpdateRejected(token, "ts NOT IN '[$tomorrow..$today@Invalid/Zone]'", "invalid timezone: Invalid/Zone");
            assertUpdateRejected(token, "ts IN '[$tomorrow..$today#Xyz]T[09..10]:30'", "Invalid day name: Xyz");
            assertUpdateRejected(token, "ts2 NOT IN '[" + INVERTED_AT_0300 + "@Invalid/Zone]T[09..10]:30'", "invalid timezone: Invalid/Zone");
            // an element that keeps its own time, under a time part of the list that does not parse:
            // the literal selected the row at 08:00, or every other row
            assertUpdateRejected(token, "ts IN '[$today + 8h@+00:00]T[25:00]'", "Invalid date: 2024-01-02T25:00");
            assertUpdateRejected(token, "ts NOT IN '[$now + 5h..$now + 5h@+00:00]T25:00'", "Invalid date: 2024-01-02T25:00");
            assertUpdateRejected(token, "ts2 IN '[$now + 5h]T[08..09]:99'", "Invalid date: 2024-01-02T08:99");
            assertUpdateRejected(token, "ts NOT IN '[$today..$now - 4h#Xyz]'", "Invalid day name: Xyz");
            assertUpdateRejected(token, "ts NOT IN '[$tomorrow..$today@+02:00@UTC]'", "Invalid date: 2024-01-03@+02:00");
            for (String sql : new String[]{
                    "UPDATE " + token.getTableName() + " SET v = 2 WHERE dateadd('h', 1, ts) IN '[$tomorrow..$today@Invalid/Zone]'",
                    "ALTER TABLE " + token.getTableName() + " DROP PARTITION WHERE ts IN '[$tomorrow..$today@Invalid/Zone]'"
            }) {
                assertExceptionNoLeakCheck(sql, sql.indexOf("'[$tomorrow"), "invalid timezone: Invalid/Zone");
            }
            Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
            assertApplied(token, "11111");
        });
    }

    @Test
    public void testLiteralUnderIntervalLimitAtCompileTimeAppliesInFull() throws Exception {
        // A month has a different number of days on the day the UPDATE compiles and on the day it
        // commits: it compiles with 30 intervals, under the limit of 31, and the apply runs it with
        // 32. The limit held when the client could still see an error, so the apply runs it in full.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 8);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 31);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wm (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO wm VALUES
                    ('2024-02-01T09:00:00.000000Z', 1),
                    ('2024-02-29T09:00:00.000000Z', 1),
                    ('2024-03-01T09:00:00.000000Z', 1),
                    ('2024-03-31T09:00:00.000000Z', 1),
                    ('2024-04-01T09:00:00.000000Z', 1),
                    ('2024-04-02T09:00:00.000000Z', 1)
                    """);
            drainWalQueue();
            final String tickExpr = "'[$today..$today + 1M]T09:00'";
            // 2024-02-01 to 2024-03-01, 30 days
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-02-01T12:00:00.000000Z"));
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("UPDATE wm SET v = 2 WHERE ts IN " + tickExpr, sqlExecutionContext);
                // 2024-03-01 to 2024-04-01, 32 days
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-01T12:00:00.000000Z"));
                try (UpdateOperation ignore = cq.getUpdateOperation(); OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wm")));
            assertQuery("SELECT ts, v FROM wm")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-02-01T09:00:00.000000Z\t1
                            2024-02-29T09:00:00.000000Z\t1
                            2024-03-01T09:00:00.000000Z\t2
                            2024-03-31T09:00:00.000000Z\t2
                            2024-04-01T09:00:00.000000Z\t2
                            2024-04-02T09:00:00.000000Z\t1
                            """);
            // a query that a user runs on that day fails on the limit
            assertExceptionNoLeakCheck(
                    "SELECT count() FROM wm WHERE ts IN " + tickExpr,
                    35,
                    "Date range expansion produces too many intervals (max 31)"
            );
        });
    }

    @Test
    public void testNonIrLiteralDriftAndLenientCapInWalUpdate() throws Exception {
        // A non-IR literal (numeric bracket in time suffix) that compiles within max=31 in February
        // (30 days) and commits in March (32 days <= 8 * 31) applies in full for both IN and NOT IN.
        // A runaway legacy non-IR literal exceeding 8 * 31 = 248 intervals evaluates as empty
        // without suspending the WAL table.
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_INCREMENTAL_MERGE_THRESHOLD, 8);
        setProperty(PropertyKey.CAIRO_SQL_INTERVAL_MAX_INTERVALS_AFTER_MERGE, 31);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wn_in (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wn_not_in (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String rows = """
                    ('2024-02-01T09:00:00.000000Z', 1),
                    ('2024-03-01T09:00:00.000000Z', 1),
                    ('2024-03-31T09:00:00.000000Z', 1),
                    ('2024-04-01T09:00:00.000000Z', 1),
                    ('2024-04-02T09:00:00.000000Z', 1)
                    """;
            execute("INSERT INTO wn_in VALUES " + rows);
            execute("INSERT INTO wn_not_in VALUES " + rows);
            drainWalQueue();

            final String nonIrExpr = "'[$today..$today + 1M]T[09..09]:00'";
            final long feb1 = MicrosFormatUtils.parseTimestamp("2024-02-01T12:00:00.000000Z");
            final long mar1 = MicrosFormatUtils.parseTimestamp("2024-03-01T12:00:00.000000Z");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                setCurrentMicros(feb1);
                final CompiledQuery cqIn = compiler.compile("UPDATE wn_in SET v = 2 WHERE ts IN " + nonIrExpr, sqlExecutionContext);
                setCurrentMicros(mar1);
                try (UpdateOperation ignore = cqIn.getUpdateOperation(); OperationFuture fut = cqIn.execute(null)) {
                    fut.await();
                }

                setCurrentMicros(feb1);
                final CompiledQuery cqNotIn = compiler.compile("UPDATE wn_not_in SET v = 2 WHERE ts NOT IN " + nonIrExpr, sqlExecutionContext);
                setCurrentMicros(mar1);
                try (UpdateOperation ignore = cqNotIn.getUpdateOperation(); OperationFuture fut = cqNotIn.execute(null)) {
                    fut.await();
                }
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wn_in")));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wn_not_in")));

            assertQuery("SELECT ts, v FROM wn_in")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-02-01T09:00:00.000000Z\t1
                            2024-03-01T09:00:00.000000Z\t2
                            2024-03-31T09:00:00.000000Z\t2
                            2024-04-01T09:00:00.000000Z\t2
                            2024-04-02T09:00:00.000000Z\t1
                            """);
            assertQuery("SELECT ts, v FROM wn_not_in")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-02-01T09:00:00.000000Z\t2
                            2024-03-01T09:00:00.000000Z\t1
                            2024-03-31T09:00:00.000000Z\t1
                            2024-04-01T09:00:00.000000Z\t1
                            2024-04-02T09:00:00.000000Z\t2
                            """);

            // Runaway legacy non-IR WAL UPDATE exceeding 8 * 31 = 248 intervals evaluates as empty
            // without suspending the table (even though 2024-01-02T09:00 and 2024-01-03T09:00 fall
            // inside the 501-day range).
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            final TableToken token = createTable(true);
            writeLegacyUpdate(token, "UPDATE " + token.getTableName() + " SET v = 2 WHERE ts IN '[$today..$today + 500d]T[09..09]:00'", "v");
            assertApplied(token, "11111");
        });
    }

    @Test
    public void testLiteralWithLaterDaysFirstAppliesInFull() throws Exception {
        // 200 later days, then the 401 days before them: from the 256th interval on, each day merges
        // into the intervals so far, in front of the 200 later ones. The apply evaluates the literal
        // without the interval limit, and updates the row at 09:30 of each of the 601 days, from
        // 2023-12-21 to 2025-08-12.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wr (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY MONTH WAL");
            // a row at 09:30 and one at 10:30 of each day from 2023-12-11 to 2025-08-22
            execute("""
                    INSERT INTO wr
                    SELECT dateadd('h', ((x - 1) % 2)::INT, dateadd('d', ((x - 1) / 2)::INT, '2023-12-11T09:30:00.000000Z'::TIMESTAMP)), 1
                    FROM long_sequence(1_242)
                    """);
            drainWalQueue();
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-24T12:00:00.000000Z"));
            try {
                update("UPDATE wr SET v = 2 WHERE ts IN '[$today+1d..$today+200d, $today-400d..$today]T09:00;1h'");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wr")));
                assertQuery("SELECT v, count(), min(ts), max(ts) FROM wr ORDER BY v")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v\tcount\tmin\tmax
                                1\t641\t2023-12-11T09:30:00.000000Z\t2025-08-22T10:30:00.000000Z
                                2\t601\t2023-12-21T09:30:00.000000Z\t2025-08-12T09:30:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNonWalUpdateFailsOnTickExpression() throws Exception {
        // an UPDATE that runs when the client sends it keeps failing, as a query does
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(false);
            final String name = token.getTableName();
            bindVariableService.clear();
            bindVariableService.setStr(0, BAD_ZONE);
            try {
                // the UPDATE reports the error of the interval scan inside its own, without a position
                assertExceptionNoLeakCheck("UPDATE " + name + " SET v = 2 WHERE ts IN $1", -1, "invalid timezone: Bogus/Zone");
                assertExceptionNoLeakCheck("UPDATE " + name + " SET v = 2 WHERE ts NOT IN $1", -1, "invalid timezone: Bogus/Zone");
                assertExceptionNoLeakCheck("UPDATE " + name + " SET v = 2 WHERE ts2 IN $1", -1, "invalid timezone: Bogus/Zone");
            } finally {
                bindVariableService.clear();
            }
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts IN s", " s", "Invalid date: garbage");
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts IN '" + INVERTED_AT_0300 + "'", "'", "Invalid date range: start is after end");
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts2 IN '" + INVERTED_AT_0300 + "'", "'", "Invalid date range: start is after end");
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts IN '$today;1x'", "'", "Invalid duration unit: x");
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts IN '$now - 1h..$now;1x'", "'", "Invalid duration unit: x");
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts IN '$now - 1H'", "1H'", "Invalid time unit: H");
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts2 IN '$now - 1H'", "1H'", "Invalid time unit: H");
            assertUpdateFails(
                    "UPDATE " + name + " SET v = 2 WHERE ts2 NOT IN '$now - 1H'",
                    "1H'",
                    "Invalid time unit: H"
            );
            // a timezone of the element of a range that starts after it ends fails the statement
            // as it compiles, before the order of the range when it runs
            assertUpdateFails("UPDATE " + name + " SET v = 2 WHERE ts IN '[$tomorrow..$today@Bogus/Zone]'", "'", "invalid timezone: Bogus/Zone");
            assertRows(name, "11111");
        });
    }

    @Test
    public void testPointInTimeRangeElementSuffixAppliesAtCommitTime() throws Exception {
        // The apply runs a range between two points in time with a day filter of its element, and
        // with a timezone of its element before it, against the commit time, as a literal and as a
        // bind variable, in the interval scan and in the row filter. 2024-01-02 is a Tuesday: at
        // 10:00 the range from 07:00 holds the rows of that morning with #Tue, and none with #Wed;
        // at 15:00, 13:00 to 15:00 at UTC+05 is 08:00 to 10:00Z.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            assertUpdateApplied("ts IN '[$now - 3h..$now#Tue]'", "22211");
            assertUpdateApplied("ts IN '[$now - 3h..$now#Wed]'", "11111");
            assertUpdateApplied("ts NOT IN '[$now - 3h..$now#Wed]'", "22222");
            assertUpdateApplied("ts2 IN '[$now - 3h..$now#Tue]'", "22211");
            assertUpdateApplied("ts2 IN '[$now - 3h..$now#Wed]'", "11111");
            assertBindUpdateApplied("ts IN $1", "[$now - 3h..$now#Wed]", "11111");
            assertBindUpdateApplied("ts2 IN $1", "[$now - 3h..$now#Tue]", "22211");
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T15:00:00.000000Z"));
            assertUpdateApplied("ts IN '[$now - 2h..$now@UTC+05#Tue]'", "22211");
            assertUpdateApplied("ts2 IN '[$now - 2h..$now@UTC+05#Tue]'", "22211");
            assertBindUpdateApplied("ts IN $1", "[$now - 2h..$now@UTC+05#Tue]", "22211");
        });
    }

    @Test
    public void testPointInTimeRangeElementUnknownDayFilterFailsOrActsAsNull() throws Exception {
        // A day filter of the element of a range between two points in time that does not parse
        // fails a literal as the UPDATE compiles, before the client sees it succeed. The apply runs
        // a bind variable with it as a null value, and so a literal that an older build wrote to
        // the WAL, and the table keeps applying. At 10:00 the range holds the rows from 08:00.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T10:00:00.000000Z"));
            final String tickExpr = "[$now - 2h..$now#Xyz]";
            final TableToken token = createTable(true);
            assertUpdateRejected(token, "ts IN '" + tickExpr + "'", "Invalid day name: Xyz");
            assertUpdateRejected(token, "ts NOT IN '" + tickExpr + "'", "Invalid day name: Xyz");
            assertUpdateRejected(token, "ts2 IN '" + tickExpr + "'", "Invalid day name: Xyz");
            assertUpdateRejected(token, "ts IN '[$now - 2h..$now@UTC+05#Xyz]'", "Invalid day name: Xyz");
            assertApplied(token, "11111");
            for (boolean isVarchar : new boolean[]{false, true}) {
                assertBindUpdateApplied("ts IN $1", tickExpr, isVarchar, "11111");
                assertBindUpdateApplied("ts NOT IN $1", tickExpr, isVarchar, "22222");
                assertBindUpdateApplied("ts2 IN $1", tickExpr, isVarchar, "11111");
                assertBindUpdateApplied("ts2 NOT IN $1", tickExpr, isVarchar, "22222");
            }
            assertLegacyLiteralAppliesAsNull(tickExpr);
        });
    }

    @Test
    public void testPreparedUpdateCompilesWhileRangeStartsAfterItEnds() throws Exception {
        // The UPDATE compiles at 03:00, when the range starts after it ends, and runs at 12:00, when
        // it does not: compiling checks only what does not depend on the time the statement runs.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(true);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "UPDATE " + token.getTableName() + " SET v = 2 WHERE ts IN '" + INVERTED_AT_0300 + "'",
                        sqlExecutionContext
                );
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
                try (UpdateOperation ignore = cq.getUpdateOperation(); OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            // 09:30 to 12:00
            assertApplied(token, "11211");
        });
    }

    @Test
    public void testPreparedUpdateWithMalformedDurationFailsWhileRangeStartsAfterItEnds() throws Exception {
        // The UPDATE compiles at 03:00, when the range from 09:30 to now starts after it ends, which
        // SQL lets through, as whether it does depends on the time the statement runs. A duration
        // that does not parse fails it as it compiles all the same, before the client sees it
        // succeed: the apply would run it at the commit time as a null value, so NOT IN would
        // update every row.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(true);
            assertUpdateRejected(token, "ts NOT IN '[" + INVERTED_AT_0300 + "];1x'", "Invalid duration unit: x");
            assertUpdateRejected(token, "ts IN '[" + INVERTED_AT_0300 + "];1x'", "Invalid duration unit: x");
            assertUpdateRejected(token, "ts2 NOT IN '[" + INVERTED_AT_0300 + "];1x'", "Invalid duration unit: x");
            // forms that SQL parses on every evaluation
            assertUpdateRejected(token, "ts NOT IN '[$today + 570m..$now@+00:00];1h#Tue'", "Expected number before unit '#'");
            assertUpdateRejected(token, "ts NOT IN '[$today + 570m..$now@+00:00];1h;1d'", "Invalid interval format: ;1h;1d");
            assertApplied(token, "11111");

            // The repeating interval of the parser, a duration, a period and a count, repeats
            // nothing after the range, which the UPDATE runs at 12:00, from 09:30 to 12:00
            final TableToken repeating = createTable(true);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile(
                        "UPDATE " + repeating.getTableName() + " SET v = 2 WHERE ts NOT IN '[$today + 570m..$now@+00:00];1h;1d;3'",
                        sqlExecutionContext
                );
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
                try (UpdateOperation ignore = cq.getUpdateOperation(); OperationFuture fut = cq.execute(null)) {
                    fut.await();
                }
            }
            assertApplied(repeating, "22122");
        });
    }

    @Test
    public void testPreparedUpdateWithTickCalendarMalformedDurationFailsOnNonTradingDay() throws Exception {
        // A prepared WAL UPDATE or ALTER compiled on a non-trading day (Saturday or holiday) or
        // off-hours must reject malformed and repeating durations under a tick calendar at compile
        // time across TIMESTAMP and TIMESTAMP_NS tables, instead of letting the statement pass
        // validation and swallow the error as NULL during WAL apply on a trading day.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            final long saturday = MicrosFormatUtils.parseTimestamp("2025-01-25T12:00:00.000000Z");
            final long holiday = MicrosFormatUtils.parseTimestamp("2025-01-20T12:00:00.000000Z");
            final long monday0300 = MicrosFormatUtils.parseTimestamp("2025-01-27T03:00:00.000000Z");
            final long monday = MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z");
            try {
                for (String tsType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final String walName = "wt_cal_" + tsType.toLowerCase();
                    final String nonWalName = "nwt_cal_" + tsType.toLowerCase();
                    setCurrentMicros(saturday);
                    for (String name : new String[]{walName, nonWalName}) {
                        final boolean isWal = name.equals(walName);
                        execute("CREATE TABLE " + name + " (ts " + tsType + ", ts2 " + tsType + ", v INT) TIMESTAMP(ts) PARTITION BY DAY"
                                + (isWal ? " WAL" : " BYPASS WAL"));
                        execute("""
                                INSERT INTO %s VALUES
                                ('2025-01-27T08:00:00.000000Z', '2025-01-27T08:00:00.000000Z', 1),
                                ('2025-01-27T15:00:00.000000Z', '2025-01-27T15:00:00.000000Z', 1),
                                ('2025-01-27T16:00:00.000000Z', '2025-01-27T16:00:00.000000Z', 1),
                                ('2025-01-28T15:00:00.000000Z', NULL, 1)
                                """.formatted(name));
                    }
                    drainWalQueue();
                    final TableToken walToken = engine.verifyTableName(walName);
                    final long seqBefore = engine.getTableSequencerAPI().lastTxn(walToken);

                    final String[][] rejectedCases = {
                            {"[$today#XNYS];1h-", "Missing unit at end of duration"},
                            {"[$today#XNYS];1h#Tue", "Expected number before unit '#'"},
                            {"[$today#XNYS];1x", "Invalid duration unit: x"},
                            {"[$today#XNYS];1h;1d;3", "Expected number before unit ';'"},
                            {"[$now#XNYS];1h-", "Missing unit at end of duration"},
                            {"[$today..$today#XNYS];1h-", "Missing unit at end of duration"},
                            {"[$today..$today + 0bd#XNYS];1h;1d;3", "Expected number before unit ';'"},
                            {"[$today]T[08..09]:00#XNYS;1h-", "Missing unit at end of duration"},
                            {"[$today]T[15..16]:00#XNYS;1h-", "Missing unit at end of duration"},
                            {"[$today]T[15:00@UTC,16:00]#XNYS;1h-", "Missing unit at end of duration"},
                            {"[$today]#XNYS;1h-;1d;2", "Duration not a number: -"},
                            {"[$today]#XNYS;1h;1d;3", "Expected number before unit ';'"},
                            {"[$today]#XNYS;1x", "Invalid duration unit: x"},
                            {"[$now - 1h..$now#XNYS];1h;1d;3", "Expected number before unit ';'"},
                            {"$todayT15:00#XNYS;1h;1d;2", "Expected number before unit ';'"},
                            {"[2025-01-25, $today#XNYS];1h;1d;3", "Expected number before unit ';'"}
                    };

                    for (long compileNow : new long[]{saturday, holiday}) {
                        setCurrentMicros(compileNow);
                        for (String[] tc : rejectedCases) {
                            for (String pred : new String[]{
                                    "ts NOT IN '" + tc[0] + "'",
                                    "ts IN '" + tc[0] + "'",
                                    "ts2 NOT IN '" + tc[0] + "'",
                                    "dateadd('h', 1, ts) IN '" + tc[0] + "'"
                            }) {
                                final String lit = "'" + tc[0] + "'";
                                final String walSql = "UPDATE " + walName + " SET v = 2 WHERE " + pred;
                                assertExceptionNoLeakCheck(walSql, walSql.indexOf(lit), tc[1]);
                                final String nonWalSql = "UPDATE " + nonWalName + " SET v = 2 WHERE " + pred;
                                assertExceptionNoLeakCheck(nonWalSql, nonWalSql.indexOf(lit), tc[1]);
                            }
                            final String alterSql = "ALTER TABLE " + walName + " DROP PARTITION WHERE ts NOT IN '" + tc[0] + "'";
                            assertExceptionNoLeakCheck(alterSql, alterSql.indexOf('\''), tc[1]);
                        }
                    }
                    // Off-hours on a trading day (03:00Z) also rejects [$now#XNYS];1h- and [$now - 1h..$now#XNYS];1h;1d;3
                    setCurrentMicros(monday0300);
                    final String offHoursNow = "UPDATE " + walName + " SET v = 2 WHERE ts NOT IN '[$now#XNYS];1h-'";
                    assertExceptionNoLeakCheck(offHoursNow, offHoursNow.indexOf('\''), "Missing unit at end of duration");
                    final String offHoursPit = "UPDATE " + walName + " SET v = 2 WHERE ts NOT IN '[$now - 1h..$now#XNYS];1h;1d;3'";
                    assertExceptionNoLeakCheck(offHoursPit, offHoursPit.indexOf('\''), "Expected number before unit ';'");

                    Assert.assertEquals(seqBefore, engine.getTableSequencerAPI().lastTxn(walToken));
                    Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(walToken));

                    // Controls: well-formed calendar UPDATEs prepared on Saturday apply cleanly on Monday
                    // (15:00 and 16:00 fall inside Monday's 14:30-21:00Z XNYS session, so NOT IN updates
                    // 08:00 and next-day 15:00 while keeping 15:00 and 16:00 at v = 1).
                    setCurrentMicros(saturday);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery cq = compiler.compile(
                                "UPDATE " + walName + " SET v = 2 WHERE ts NOT IN '[$today#XNYS];1h'",
                                sqlExecutionContext
                        );
                        setCurrentMicros(monday);
                        try (UpdateOperation ignore = cq.getUpdateOperation(); OperationFuture fut = cq.execute(null)) {
                            fut.await();
                        }
                    }
                    setCurrentMicros(saturday);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        final CompiledQuery cq = compiler.compile(
                                "UPDATE " + walName + " SET v = 3 WHERE ts IN '[$today]T[15..16]:00#XNYS;1h'",
                                sqlExecutionContext
                        );
                        setCurrentMicros(monday);
                        try (UpdateOperation ignore = cq.getUpdateOperation(); OperationFuture fut = cq.execute(null)) {
                            fut.await();
                        }
                    }
                    // Valid huge duration on non-trading Saturday compiles cleanly and matches no rows
                    setCurrentMicros(saturday);
                    update("UPDATE " + walName + " SET v = 9 WHERE ts IN '[$today#XNYS];2147483647y'");
                    drainWalQueueWithWorkers(2);
                    Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(walToken));
                    assertQuery("SELECT v FROM " + walName + " ORDER BY ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    v
                                    2
                                    3
                                    3
                                    2
                                    """);

                    // Legacy WAL segments written by older builds with malformed calendar literals still
                    // apply leniently as NULL on trading Monday without suspending the table.
                    setCurrentMicros(monday);
                    writeLegacyUpdate(walToken, "UPDATE " + walName + " SET v = 4 WHERE ts IN '[$today#XNYS];1h-'", "v");
                    writeLegacyUpdate(walToken, "UPDATE " + walName + " SET v = 5 WHERE ts NOT IN '[$today]T[15..16]:00#XNYS;1h-'", "v");
                    drainWalQueueWithWorkers(2);
                    Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(walToken));
                    assertQuery("SELECT v FROM " + walName + " ORDER BY ts")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    v
                                    5
                                    5
                                    5
                                    5
                                    """);

                    // Bind variables with malformed calendar durations still apply leniently in WAL UPDATE
                    // while SELECT fails loudly on Saturday.
                    setCurrentMicros(saturday);
                    for (boolean isVarchar : new boolean[]{false, true}) {
                        bindVariableService.clear();
                        if (isVarchar) {
                            bindVariableService.setVarchar(0, new Utf8String("[$today#XNYS];1h-"));
                        } else {
                            bindVariableService.setStr(0, "[$today#XNYS];1h-");
                        }
                        try {
                            assertExceptionNoLeakCheck(
                                    "SELECT count() FROM " + walName + " WHERE ts IN $1",
                                    ("SELECT count() FROM " + walName + " WHERE ts IN ").length(),
                                    "Missing unit at end of duration"
                            );
                            update("UPDATE " + walName + " SET v = 6 WHERE ts IN $1");
                        } finally {
                            bindVariableService.clear();
                        }
                    }
                    execute("INSERT INTO " + walName + " VALUES ('2025-01-29T15:00:00.000000Z', NULL, 7)");
                    drainWalQueueWithWorkers(2);
                    Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(walToken));
                    assertQuery("SELECT count() FROM " + walName + " WHERE v = 7")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    count
                                    1
                                    """);
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testPreparedUpdateWithMalformedElementSuffixFailsWhileRangeStartsAfterItEnds() throws Exception {
        // The UPDATE compiles at 03:00, when the range starts after it ends, which SQL lets
        // through, as whether it does depends on the time the statement runs. A timezone or day
        // filter of its element that does not parse fails it as it compiles all the same, before
        // the client sees it succeed: the apply would run it as a range that adds no interval, or,
        // at a commit time when the range does not start after it ends, as a null value, so NOT IN
        // would update every row. With a timezone that parses, the UPDATE runs at 12:00: the range
        // from 09:30 to "now" holds the row at 10:00, and the one from the start of the day to 4
        // hours before "now" the row at 08:00.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(true);
            assertUpdateRejected(token, "ts NOT IN '[" + INVERTED_AT_0300 + "@Bogus/Zone]'", "invalid timezone: Bogus/Zone");
            assertUpdateRejected(token, "ts NOT IN '[$today..$now - 4h@Bogus/Zone]'", "invalid timezone: Bogus/Zone");
            assertUpdateRejected(token, "ts NOT IN '[$today..$now - 4h#Xyz]'", "Invalid day name: Xyz");
            assertApplied(token, "11111");

            for (String[] tickExpr : new String[][]{{"[" + INVERTED_AT_0300 + "@+00:00]", "11211"}, {"[$today..$now - 4h@+00:00]", "21111"}}) {
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
                final TableToken prepared = createTable(true);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile(
                            "UPDATE " + prepared.getTableName() + " SET v = 2 WHERE ts IN '" + tickExpr[0] + "'",
                            sqlExecutionContext
                    );
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
                    try (UpdateOperation ignore = cq.getUpdateOperation(); OperationFuture fut = cq.execute(null)) {
                        fut.await();
                    }
                }
                assertApplied(prepared, tickExpr[1]);
            }
        });
    }

    @Test
    public void testRepeatingDropAllowanceInWalUpdateAndAlter() throws Exception {
        // Repeating TICK expressions whose DST-gap or $now-clip drops stay within the 12x allowance
        // must evaluate cleanly under WAL apply instead of throwing a spurious cap error that
        // lenient WAL UPDATE would swallow as NULL (turning NOT IN into match-all).
        assertMemoryLeak(() -> {
            try {
                // 1. WAL and non-WAL UPDATE ... WHERE ts NOT IN $1 / IN $1 with $today..$now clip before 17:04 UTC.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-10T10:00:00.000000Z"));
                for (boolean isWal : new boolean[]{true, false}) {
                    final String name = isWal ? "w_clip_not_in" : "nw_clip_not_in";
                    execute("CREATE TABLE " + name + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY" + (isWal ? " WAL" : " BYPASS WAL"));
                    execute("INSERT INTO " + name + " VALUES "
                            + "('2024-03-09T12:00:00.000000Z', 1), "
                            + "('2024-03-10T00:00:10.000000Z', 1), "
                            + "('2024-03-10T05:00:10.000000Z', 1), "
                            + "('2024-03-10T12:00:00.000000Z', 1)");
                    if (isWal) {
                        drainWalQueue();
                    }
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "[$today..$now]T00:00:00;30s;1m;1440");
                    try {
                        update("UPDATE " + name + " SET v = 2 WHERE ts NOT IN $1");
                    } finally {
                        bindVariableService.clear();
                    }
                    if (isWal) {
                        drainWalQueue();
                        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(name)));
                    }
                    assertQuery("SELECT ts, v FROM " + name)
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tv
                                    2024-03-09T12:00:00.000000Z\t2
                                    2024-03-10T00:00:10.000000Z\t1
                                    2024-03-10T05:00:10.000000Z\t1
                                    2024-03-10T12:00:00.000000Z\t2
                                    """);
                }

                execute("CREATE TABLE w_clip_in (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO w_clip_in VALUES
                            ('2024-03-10T00:00:10.000000Z', 1),
                            ('2024-03-10T12:00:00.000000Z', 1)
                        """);
                drainWalQueue();
                bindVariableService.clear();
                bindVariableService.setStr(0, "[$today..$now]T00:00:00;30s;1m;1440");
                try {
                    update("UPDATE w_clip_in SET v = 2 WHERE ts IN $1");
                } finally {
                    bindVariableService.clear();
                }
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("w_clip_in")));
                assertQuery("SELECT ts, v FROM w_clip_in")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tv
                                2024-03-10T00:00:10.000000Z\t2
                                2024-03-10T12:00:00.000000Z\t1
                                """);

                // 2. WAL UPDATE ... WHERE ts NOT IN $1 matches literal on DST-gap count=1280 and bare count=1500.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-11T12:00:00.000000Z"));
                for (String[] dstCase : new String[][]{
                        {"w_dst_1280_bind", "[$today, 2024-03-10T01:59:58;1s;2s;1280]@America/New_York", "2\n1\n1\n"},
                        {"w_dst_1500_bare", "2024-03-10T01:59:58@America/New_York;1s;2s;1500", "2\n1\n2\n"}
                }) {
                    execute("CREATE TABLE " + dstCase[0] + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + dstCase[0] + " VALUES "
                            + "('2024-03-09T12:00:00.000000Z', 1), "
                            + "('2024-03-10T06:59:58.000000Z', 1), "
                            + "('2024-03-11T12:00:00.000000Z', 1)");
                    drainWalQueue();
                    bindVariableService.clear();
                    bindVariableService.setStr(0, dstCase[1]);
                    try {
                        update("UPDATE " + dstCase[0] + " SET v = 2 WHERE ts NOT IN $1");
                    } finally {
                        bindVariableService.clear();
                    }
                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(dstCase[0])));
                    assertQuery("SELECT v FROM " + dstCase[0])
                            .noLeakCheck()
                            .expectSize()
                            .returns("v\n" + dstCase[2]);
                }

                // 3. WAL UPDATE ... WHERE ts NOT IN col (string column) preserves matching rows.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-10T10:00:00.000000Z"));
                execute("CREATE TABLE w_col_not_in (ts TIMESTAMP, v INT, expr STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO w_col_not_in VALUES
                            ('2024-03-09T12:00:00.000000Z', 1, '[$today..$now]T00:00:00;30s;1m;1440'),
                            ('2024-03-10T00:00:10.000000Z', 1, '[$today..$now]T00:00:00;30s;1m;1440'),
                            ('2024-03-10T06:59:58.000000Z', 1, '2024-03-10T01:59:58@America/New_York;1s;2s;1500')
                        """);
                drainWalQueue();
                update("UPDATE w_col_not_in SET v = 2 WHERE ts NOT IN expr");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("w_col_not_in")));
                assertQuery("SELECT v FROM w_col_not_in")
                        .noLeakCheck()
                        .expectSize()
                        .returns("v\n2\n1\n1\n");

                // 4. WAL ALTER TABLE ... DROP PARTITION compiled at 10:00Z (601 intervals) and committed
                //    at 17:04Z (1,025 intervals) fails closed as WAL-recoverable without suspending.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-10T10:00:00.000000Z"));
                execute("CREATE TABLE w_alter_clip (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO w_alter_clip VALUES
                            ('2024-03-09T12:00:00.000000Z', 1),
                            ('2024-03-10T00:00:10.000000Z', 1)
                        """);
                drainWalQueue();
                final TableToken alterToken = engine.verifyTableName("w_alter_clip");
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile(
                            "ALTER TABLE w_alter_clip DROP PARTITION WHERE ts NOT IN '$today..$nowT00:00:00;30s;1m;1440'",
                            sqlExecutionContext
                    );
                    setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-03-10T17:04:00.000000Z"));
                    try (OperationFuture fut = cq.execute(null)) {
                        fut.await();
                    }
                }
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(alterToken));
                assertQuery("SELECT ts, v FROM w_alter_clip")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tv
                                2024-03-09T12:00:00.000000Z\t1
                                2024-03-10T00:00:10.000000Z\t1
                                """);
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testRowValueDateVariablesResolveAtCommitTime() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            final TableToken token = createTable(true);
            final String name = token.getTableName();
            update("UPDATE " + name + " SET s = '$today', vc = '$today'");
            drainWalQueue();
            update("UPDATE " + name + " SET v = 2 WHERE ts IN s");
            update("UPDATE " + name + " SET v = v + 10 WHERE ts IN vc");
            // apply the next day
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T03:00:00.000000Z"));
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT ts, v FROM " + name)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-01-02T08:00:00.000000Z\t12
                            2024-01-02T09:00:00.000000Z\t12
                            2024-01-02T10:00:00.000000Z\t12
                            2024-01-03T09:00:00.000000Z\t1
                            2024-01-04T09:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testRowValueThatDoesNotParseIsNull() throws Exception {
        // the value of the second row acts as null, as the value of the fifth row is
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            for (String column : new String[]{"s", "vc"}) {
                assertUpdateApplied("ts IN " + column, "21221");
                assertUpdateApplied("ts NOT IN " + column, "12112");
                assertUpdateApplied("ts IN " + column + " OR v = 3", "21221");
            }
            // a query that a user runs still fails on the value
            assertExceptionNoLeakCheck("SELECT count() FROM wt1 WHERE ts IN s", 36, "Invalid date: garbage");

            // A range between two points in time ignores its duration, which still has to parse.
            // At 12:00 the range of the second row holds its 09:00.
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
            for (String column : new String[]{"s", "vc"}) {
                assertUpdateAppliedWithSecondRowValue("$now - 4h..$now;1h#Tue", "ts IN " + column, "21221");
                assertUpdateAppliedWithSecondRowValue("$now - 4h..$now;1h#Tue", "ts NOT IN " + column, "12112");
                // a range that starts after it ends needs a timezone of its element that parses
                // too: $today would hold the 09:00 of the second row
                assertUpdateAppliedWithSecondRowValue("[$tomorrow..$today@Bogus/Zone, $today]", "ts IN " + column, "21221");
                assertUpdateAppliedWithSecondRowValue("[$tomorrow..$today@Bogus/Zone, $today]", "ts NOT IN " + column, "12112");
                // Malformed date-list prefixes with three semicolons before T<digit> must throw
                // SqlException (not AssertionError) so WAL apply stays lenient without suspending.
                for (String badExpr : new String[]{
                        "[2024-01-01;1h;1d;2T10:00]T09:00;1h",
                        "[2024-01-01;1h;1d;2 2024-01-05T10:00]T09:00;1h",
                        "[2024-01-01;1h;1d;2T10:00]T[09:00,10:00];1h",
                        "[;;;T0]T09:00;1h"
                }) {
                    assertUpdateAppliedWithSecondRowValue(badExpr, "ts IN " + column, "21221");
                    assertUpdateAppliedWithSecondRowValue(badExpr, "ts NOT IN " + column, "12112");
                }
            }
            assertUpdateApplied("ts IN CASE WHEN ts > 0 THEN '[;;;T0]T09:00;1h' ELSE '' END", "11111");
            assertUpdateApplied("ts NOT IN CASE WHEN ts > 0 THEN '[;;;T0]T09:00;1h' ELSE '' END", "22222");
        });
    }

    @Test
    public void testRowValuesWithMalformedRangeZoneKeepNoPooledObjects() throws Exception {
        // A slot of a time list with a timezone of its own converts the clip of its range of days,
        // which "now" clips, with the timezone of the range first, which does not parse here. WAL
        // apply parses the value of each row and treats each one that fails as null, and each
        // failed parse returns the pooled objects that it took, so the apply keeps none of them,
        // however many rows hold such a value.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final String malformed = "[$now..$tomorrow@Bogus/Zone]T[09:00@UTC]";
            final int inUseCount = IntervalUtils.getPooledObjectsInUseCountForTesting();
            for (String column : new String[]{"s", "vc"}) {
                // with a timezone that parses, London on UTC in January, the value of the second
                // row holds its 09:00
                assertUpdateAppliedWithSecondRowValue("[$now..$tomorrow@Europe/London]T[09:00@UTC]", "ts IN " + column, "22221");
                assertUpdateAppliedWithSecondRowValue(malformed, "ts IN " + column, "21221");
                assertUpdateAppliedWithSecondRowValue(malformed, "ts NOT IN " + column, "12112");
            }
            Assert.assertEquals(inUseCount, IntervalUtils.getPooledObjectsInUseCountForTesting());

            // every row of the table holds the value
            execute("CREATE TABLE every_row (ts TIMESTAMP, s STRING, vc VARCHAR, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO every_row SELECT timestamp_sequence('2024-01-02', 60_000_000L), '" + malformed + "', '"
                    + malformed + "', 1 FROM long_sequence(1_000)");
            drainWalQueue();
            update("UPDATE every_row SET v = 2 WHERE ts IN s OR ts IN vc");
            update("UPDATE every_row SET v = v + 10 WHERE ts NOT IN s AND ts NOT IN vc");
            drainWalQueue();
            Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("every_row")));
            assertQuery("SELECT v, count() FROM every_row ORDER BY v")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tcount
                            11\t1000
                            """);
            Assert.assertEquals(inUseCount, IntervalUtils.getPooledObjectsInUseCountForTesting());

            // a query that a user runs fails on the value, and keeps no pooled object either
            for (String column : new String[]{"s", "vc"}) {
                final String sql = "SELECT count() FROM every_row WHERE ts IN " + column;
                assertExceptionNoLeakCheck(sql, sql.length() - column.length(), "invalid timezone: Bogus/Zone");
            }
            Assert.assertEquals(inUseCount, IntervalUtils.getPooledObjectsInUseCountForTesting());
        });
    }

    @Test
    public void testStaticDateTickCalendarDurationInUpdate() throws Exception {
        // An UPDATE with a literal with a fixed date, a date variable, a tick calendar and a duration
        // updates what the tick calendar keeps of the own extent of the fixed date, extended by the
        // duration once, as a query selects it, applied from the WAL and run directly: on Monday
        // 2025-01-27, the sessions of Friday 2025-01-24 and of the Monday, from 14:30 to 21:00Z, each an
        // hour longer, 900 minutes. A fixed date whose own extents alone exceed the interval limit, the
        // 1,440 seconds at the minutes of 2025-01-24, which nothing else in the list holds, fails the
        // UPDATE of the WAL table as it compiles, before the client sees it succeed, and the table keeps
        // applying.
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2025-01-27T12:00:00.000000Z"));
            try {
                for (boolean isWal : new boolean[]{true, false}) {
                    final String name = isWal ? "w" : "nw";
                    execute("CREATE TABLE " + name + " AS ("
                            + "SELECT timestamp_sequence('2025-01-24T00:00:00.000000Z', 60_000_000L) ts, 1 v FROM long_sequence(5_760)"
                            + ") TIMESTAMP(ts) PARTITION BY DAY" + (isWal ? " WAL" : " BYPASS WAL"));
                    drainWalQueue();
                    update("UPDATE " + name + " SET v = 2 WHERE ts IN '[$today, 2025-01-24]#XNYS;1h'");
                    drainWalQueue();
                    assertRowsWithValue(name, 2, "900\t2025-01-24T14:30:00.000000Z\t2025-01-27T21:59:00.000000Z");
                }

                final TableToken walToken = engine.verifyTableName("w");
                final String rejected = "UPDATE w SET v = 3 WHERE ts IN '[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m'";
                final long seqTxn = engine.getTableSequencerAPI().lastTxn(walToken);
                assertExceptionNoLeakCheck(rejected, rejected.indexOf('\''), "Bracket expansion produces too many intervals (max 1024)");
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(walToken));
                update("UPDATE w SET v = 4 WHERE ts = '2025-01-25T00:00:00.000000Z'");
                drainWalQueue();
                Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(walToken));
                assertRowsWithValue("w", 3, "0\t\t");
                assertRowsWithValue("w", 4, "1\t2025-01-25T00:00:00.000000Z\t2025-01-25T00:00:00.000000Z");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTableKeepsApplyingAfterUpdate() throws Exception {
        // the shapes that suspended the table before this fix, followed by an INSERT, all apply
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
            final TableToken token = createTable(true);
            final String name = token.getTableName();
            bindVariableService.clear();
            bindVariableService.setStr(0, BAD_ZONE);
            update("UPDATE " + name + " SET v = 2 WHERE ts IN $1");
            update("UPDATE " + name + " SET v = 3 WHERE ts2 IN $1");
            bindVariableService.clear();
            update("UPDATE " + name + " SET v = 4 WHERE ts IN s");
            update("UPDATE " + name + " SET v = 5 WHERE ts IN '" + INVERTED_AT_0300 + "'");
            execute("INSERT INTO " + name + " VALUES ('2024-01-05T00:00:00.000000Z', NULL, 7, NULL, NULL)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT writerTxn = sequencerTxn applied, suspended FROM wal_tables() WHERE name = '" + name + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            applied\tsuspended
                            true\tfalse
                            """);
            assertQuery("SELECT ts, v FROM " + name)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-01-02T08:00:00.000000Z\t4
                            2024-01-02T09:00:00.000000Z\t1
                            2024-01-02T10:00:00.000000Z\t4
                            2024-01-03T09:00:00.000000Z\t4
                            2024-01-04T09:00:00.000000Z\t1
                            2024-01-05T00:00:00.000000Z\t7
                            """);
        });
    }

    @Test
    public void testWholeDayMidnightCrossingDstUpdateDoesNotSuspend() throws Exception {
        // America/St_Johns fell back across midnight on 2010-11-07 from 00:01 NDT (-02:30) to
        // 23:01 NST (-03:30), splitting the day into [02:30:00Z, 02:30:59.999999Z] and
        // [03:30:00Z, 03:29:59.999999Z+1d]. Whole-day date-variable TICK literals in JIT-filtered
        // WAL UPDATEs must not fail with an interval bound mismatch or suspend the table, whether
        // on non-designated columns, mixed OR predicates, or LATEST ON subqueries with parallel
        // WAL apply disabled.
        assertMemoryLeak(() -> {
            setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-11-07T12:00:00.000000Z"));
            try {
                execute("CREATE TABLE wt_dst (s SYMBOL, ts TIMESTAMP, col TIMESTAMP, col_ns TIMESTAMP_NS, col_d DATE, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO wt_dst VALUES
                        ('a', '2010-11-07T02:30:30.000000Z', '2010-11-07T02:30:30.000000Z', '2010-11-07T02:30:30.000000000Z', '2010-11-07T02:30:30.000Z', 10),
                        ('b', '2010-11-07T03:00:00.000000Z', '2010-11-07T03:00:00.000000Z', '2010-11-07T03:00:00.000000000Z', '2010-11-07T03:00:00.000Z', 20),
                        ('a', '2010-11-07T04:00:00.000000Z', '2010-11-07T04:00:00.000000Z', '2010-11-07T04:00:00.000000000Z', '2010-11-07T04:00:00.000Z', 30)
                        """);
                drainWalQueue();
                final TableToken token = engine.verifyTableName("wt_dst");

                update("UPDATE wt_dst SET v = 1 WHERE col IN '$today - 16y@America/St_Johns'");
                update("UPDATE wt_dst SET v = 2 WHERE col_ns IN '$today - 16y@America/St_Johns'");
                update("UPDATE wt_dst SET v = 3 WHERE col_d IN '$today - 16y@America/St_Johns'");
                // 2026-12-01 minus 5868 days is 2010-11-07: reaches the split day on any day of the year.
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2026-12-01T12:00:00.000000Z"));
                update("UPDATE wt_dst SET v = 4 WHERE ts IN '$today - 5868d@America/St_Johns' OR v = 0");
                execute("INSERT INTO wt_dst VALUES ('c', '2026-12-01T12:00:00.000000Z', '2026-12-01T12:00:00.000000Z', '2026-12-01T12:00:00.000000000Z', '2026-12-01T12:00:00.000Z', 40)");
                drainWalQueue();

                Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(token));
                assertQuery("SELECT ts, v FROM wt_dst")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                2010-11-07T02:30:30.000000Z\t4
                                2010-11-07T03:00:00.000000Z\t20
                                2010-11-07T04:00:00.000000Z\t4
                                2026-12-01T12:00:00.000000Z\t40
                                """);

                // Even with parallel WAL SQL disabled, a self-referencing LATEST ON subquery uses
                // LatestByCompiledFilter (JIT) and must apply cleanly without suspending the table.
                setProperty(PropertyKey.CAIRO_WAL_APPLY_PARALLEL_SQL_ENABLED, "false");
                update("UPDATE wt_dst SET v = 99 WHERE v = (SELECT max(v) FROM (SELECT v FROM wt_dst WHERE col IN '$today - 5868d@America/St_Johns' LATEST ON ts PARTITION BY s))");
                drainWalQueue();

                Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(token));
                assertQuery("SELECT ts, v FROM wt_dst")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\tv
                                2010-11-07T02:30:30.000000Z\t99
                                2010-11-07T03:00:00.000000Z\t20
                                2010-11-07T04:00:00.000000Z\t99
                                2026-12-01T12:00:00.000000Z\t40
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private static String expectedRows(String values) {
        Assert.assertEquals(TIMESTAMPS.length, values.length());
        final StringBuilder sb = new StringBuilder("ts\tv\n");
        for (int i = 0; i < TIMESTAMPS.length; i++) {
            sb.append(TIMESTAMPS[i]).append('\t').append(values.charAt(i)).append('\n');
        }
        return sb.toString();
    }

    @Test
    public void testParallelWalApplyDurationOverflowAndNumericOffsetClampNeverSuspends() throws Exception {
        // When WAL apply runs with sharedQueryWorkerCount > 0 (as in ServerMain), UPDATE compiles
        // JIT filters. Overflowing durations must fail at client compile time before WAL commit,
        // and any already-sequenced / clock-shifted WAL UPDATE (including legacy segments and
        // boundary numeric timezone ranges) must apply cleanly without suspending the WAL table.
        assertMemoryLeak(() -> {
            final long dec2 = MicrosFormatUtils.parseTimestamp("2026-12-02T12:00:00.000000Z");
            final long dec10 = MicrosFormatUtils.parseTimestamp("2026-12-10T12:00:00.000000Z");
            final String expectedNsErr = "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";

            try {
                setCurrentMicros(dec2);
                execute("CREATE TABLE wt_ns_empty (ts TIMESTAMP, tn TIMESTAMP_NS, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                drainWalQueueWithWorkers(2);
                final TableToken emptyToken = engine.verifyTableName("wt_ns_empty");
                final long emptyTxnBefore = engine.getTableSequencerAPI().lastTxn(emptyToken);

                // 1. Fresh client UPDATEs with overflowing durations fail before WAL commit
                //    (including weekend-empty business-day ranges).
                for (String expr : new String[]{
                        "$today - 127540dT03:15@Australia/Sydney;-7d",
                        "$today - 349yT03:15@Australia/Sydney;-78d",
                        "[$today - 127540d]T[03:15@Australia/Sydney,04:00@UTC];-7d",
                        "$todayT00:30@America/New_York;3000M-3000M-3470M3470M"
                }) {
                    final String sql = "UPDATE wt_ns_empty SET k = 1 WHERE tn IN '" + expr + "'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf("'$"), expectedNsErr);
                }
                final long saturday = MicrosFormatUtils.parseTimestamp("2026-12-05T12:00:00.000000Z");
                setCurrentMicros(saturday);
                for (String expr : new String[]{
                        "[$today..$today + 0bd];1000y",
                        "[$today..$today + 0bd]T10:00;1000y",
                        "[$today..$today + 0bd, $now - 1h..$now];1000y"
                }) {
                    final String sql = "UPDATE wt_ns_empty SET k = 1 WHERE tn IN '" + expr + "'";
                    assertExceptionNoLeakCheck(sql, sql.indexOf("'["), expectedNsErr);
                }
                setCurrentMicros(dec2);
                Assert.assertEquals(emptyTxnBefore, engine.getTableSequencerAPI().lastTxn(emptyToken));
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(emptyToken));

                // 2. Legacy / pre-sequenced WAL UPDATEs with overflowing durations (empty and
                //    non-empty tables, IN and NOT IN, single-part wrap, bound-only, cancelling M,
                //    and weekend-empty 0bd ranges) apply cleanly under parallel JIT WAL apply
                //    without suspending the table.
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 1 WHERE tn IN '$today - 127540dT03:15@Australia/Sydney;-7d'", "k");
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 2 WHERE tn IN '[$today - 127540d]T[03:15@Australia/Sydney,04:00@UTC];-7d'", "k");
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 3 WHERE tn IN '$todayT00:30@America/New_York;3000M-3000M-3470M3470M'", "k");
                setCurrentMicros(saturday);
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 4 WHERE tn IN '[$today..$today + 0bd];1000y'", "k");
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 5 WHERE tn IN '[$today..$today + 0bd]T10:00;1000y'", "k");
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 6 WHERE tn IN '[$today..$today + 0bd, $now - 1h..$now];1000y'", "k");
                drainWalQueueWithWorkers(2);
                setCurrentMicros(MicrosFormatUtils.parseTimestamp("2262-04-05T12:00:00.000000Z"));
                writeLegacyUpdate(emptyToken, "UPDATE wt_ns_empty SET k = 7 WHERE tn IN '[$today..$today + 0bd]T[09:00,23:50];6d'", "k");
                drainWalQueueWithWorkers(2);
                setCurrentMicros(dec2);
                Assert.assertFalse("empty table suspended", engine.getTableSequencerAPI().isSuspended(emptyToken));
                Assert.assertEquals(
                        engine.getTableSequencerAPI().lastTxn(emptyToken),
                        engine.getTableSequencerAPI().getTxnTracker(emptyToken).getWriterTxn()
                );

                // 3. Non-empty table: prepared UPDATE compiled when valid (Dec 10) and committed
                //    at a clock where duration overflows (Dec 2) must evaluate leniently to empty
                //    (IN updates 0 rows, NOT IN updates all non-NULL rows) without suspending.
                execute("CREATE TABLE wt_ns_rows (ts TIMESTAMP, tn TIMESTAMP_NS, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO wt_ns_rows VALUES ('2026-12-02T00:00:00.000000Z', '2026-12-02T00:00:00.000000000Z', 1)");
                execute("INSERT INTO wt_ns_rows VALUES ('2026-12-02T00:00:01.000000Z', NULL, 1)");
                drainWalQueueWithWorkers(2);
                final TableToken rowsToken = engine.verifyTableName("wt_ns_rows");

                setCurrentMicros(dec10);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cqIn = compiler.compile(
                            "UPDATE wt_ns_rows SET k = 9 WHERE tn IN '$today - 127540dT03:15@Australia/Sydney;-7d'",
                            sqlExecutionContext
                    );
                    final CompiledQuery cqNotIn = compiler.compile(
                            "UPDATE wt_ns_rows SET k = 5 WHERE tn NOT IN '$today - 127540dT03:15@Australia/Sydney;-7d'",
                            sqlExecutionContext
                    );
                    setCurrentMicros(dec2);
                    try (OperationFuture fut = cqIn.execute(null)) {
                        fut.await();
                    }
                    try (OperationFuture fut = cqNotIn.execute(null)) {
                        fut.await();
                    }
                }
                drainWalQueueWithWorkers(2);
                Assert.assertFalse("rows table suspended", engine.getTableSequencerAPI().isSuspended(rowsToken));
                assertQuery("SELECT k FROM wt_ns_rows ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k
                                5
                                5
                                """);

                // 4. Contiguous numeric-offset range near TIMESTAMP min on a WAL table applies
                //    cleanly with parallel JIT workers and updates the boundary row.
                setCurrentMicros(dec2);
                execute("CREATE TABLE wt_us_tz (ts TIMESTAMP, tm TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO wt_us_tz VALUES ('2026-12-02T00:00:00.000000Z', -9223372036854775807L::TIMESTAMP, 1)");
                execute("INSERT INTO wt_us_tz VALUES ('2026-12-02T00:00:01.000000Z', '2026-12-02T00:00:00.000000Z', 1)");
                drainWalQueueWithWorkers(2);
                final TableToken tzToken = engine.verifyTableName("wt_us_tz");

                final long dayMicros = Micros.DAY_MICROS;
                final long maxDayStart = (Long.MAX_VALUE / dayMicros) * dayMicros;
                final long daysToMinFull = (Micros.floorDD(dec2) / dayMicros) - (-maxDayStart / dayMicros);
                update("UPDATE wt_us_tz SET k = 7 WHERE tm IN '$today - " + daysToMinFull + "d..$today - " + (daysToMinFull - 1) + "d@+05:00'");
                drainWalQueueWithWorkers(2);
                Assert.assertFalse("tz table suspended", engine.getTableSequencerAPI().isSuspended(tzToken));
                assertQuery("SELECT k FROM wt_us_tz ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k
                                7
                                1
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private void drainWalQueueWithWorkers(int sharedQueryWorkerCount) {
        try (ApplyWal2TableJob walApplyJob = new ApplyWal2TableJob(engine, sharedQueryWorkerCount)) {
            while (walApplyJob.run()) {
                // drain all
            }
        }
    }

    private void writeLegacyAlterDropPartition(TableToken token, String sql) throws Exception {
        final AlterOperationBuilder builder = new AlterOperationBuilder();
        try (
                TableRecordMetadata metadata = sqlExecutionContext.getMetadataForWrite(token);
                WalWriter writer = engine.getWalWriter(token);
                AlterOperation operation = builder.ofDropPartition(0, token, metadata.getTableId()).build()
        ) {
            operation.withSqlStatement(sql);
            operation.withContext(sqlExecutionContext);
            writer.apply(operation, true);
        }
    }

    private void assertParsedOnEvaluation(TimestampDriver driver, String literal) throws Exception {
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, literal, 0, literal.length(), 0)) {
            Assert.assertTrue("expected parse-on-evaluation or parseFirst for " + literal, compiled.isParsedOnEvaluation());
        }
    }

    private void assertPartitionState(TableToken token, int expectedParts, int expectedParquet, long expectedRows) {
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals(expectedParts, reader.getPartitionCount());
            Assert.assertEquals(expectedRows, reader.size());
            int parquetCount = 0;
            for (int i = 0; i < expectedParts; i++) {
                if (reader.getTxFile().isPartitionParquet(i)) {
                    parquetCount++;
                }
            }
            Assert.assertEquals(expectedParquet, parquetCount);
        }
    }

    private void assertWalHealthyAndWritesApply(
            TableToken token,
            String tableName,
            int expectedParts,
            int expectedParquet,
            long expectedRows,
            String followUpTs
    ) throws Exception {
        Assert.assertFalse(tableName + " must not suspend", engine.getTableSequencerAPI().isSuspended(token));
        final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
        assertPartitionState(token, expectedParts, expectedParquet, expectedRows);

        // Subsequent writes must apply cleanly without manual intervention.
        execute("INSERT INTO " + tableName + " VALUES ('" + followUpTs + "', 99)");
        drainWalQueue();
        Assert.assertFalse(tableName + " must stay unsuspended after insert", engine.getTableSequencerAPI().isSuspended(token));
        Assert.assertEquals(seqTxn + 1, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
        assertPartitionState(token, expectedParts + 1, expectedParquet, expectedRows + 1);
    }

    private void compileAtT1ExecuteAtT2(String sql, long t1, long t2) throws Exception {
        setCurrentMicros(t1);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            setCurrentMicros(t2);
            try (OperationFuture fut = cq.execute(null)) {
                fut.await();
            }
        }
    }

    private void writeLegacyUpdate(TableToken token, String sql, String updatedColumn) {
        try (
                TableRecordMetadata metadata = sqlExecutionContext.getMetadataForWrite(token);
                WalWriter writer = engine.getWalWriter(token);
                UpdateOperation operation = new UpdateOperation(
                        token,
                        metadata.getTableId(),
                        metadata.getMetadataVersion(),
                        0,
                        new ObjList<>(updatedColumn)
                )
        ) {
            operation.withSqlStatement(sql);
            operation.withContext(sqlExecutionContext);
            writer.apply(operation);
        }
    }

    private void assertApplied(TableToken token, String values) throws Exception {
        drainWalQueue();
        Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(token));
        assertRows(token.getTableName(), values);
        // the table keeps applying what comes after
        execute("INSERT INTO " + token.getTableName() + " VALUES ('2024-01-05T00:00:00.000000Z', NULL, 7, NULL, NULL)");
        drainWalQueue();
        Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(token));
        assertQuery("SELECT count() FROM " + token.getTableName() + " WHERE v = 7")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count
                        1
                        """);
    }

    private void assertBindUpdateApplied(String predicate, String bindValue, String values) throws Exception {
        assertBindUpdateApplied(predicate, bindValue, false, values);
    }

    private void assertBindUpdateApplied(String predicate, String bindValue, boolean isVarchar, String values) throws Exception {
        final TableToken token = createTable(true);
        bindVariableService.clear();
        if (isVarchar) {
            bindVariableService.setVarchar(0, bindValue == null ? null : new Utf8String(bindValue));
        } else {
            bindVariableService.setStr(0, bindValue);
        }
        try {
            update("UPDATE " + token.getTableName() + " SET v = 2 WHERE " + predicate);
        } finally {
            bindVariableService.clear();
        }
        assertApplied(token, values);
    }

    private void assertBindUpdateAppliedLater(String predicate, String bindValue, long commitTime, long applyTime, String values) throws Exception {
        setCurrentMicros(commitTime);
        final TableToken token = createTable(true);
        bindVariableService.clear();
        bindVariableService.setStr(0, bindValue);
        try {
            update("UPDATE " + token.getTableName() + " SET v = 2 WHERE " + predicate);
        } finally {
            bindVariableService.clear();
        }
        setCurrentMicros(applyTime);
        assertApplied(token, values);
    }

    /**
     * Asserts that the apply of UPDATEs with the literal, which an older build wrote to the WAL,
     * runs it as a null value: IN matches no row, NOT IN every row, and the other side of an OR
     * still decides.
     */
    private void assertLegacyLiteralAppliesAsNull(String tickExpr) throws Exception {
        assertLegacyUpdateApplied("ts IN '" + tickExpr + "'", "11111");
        assertLegacyUpdateApplied("ts NOT IN '" + tickExpr + "'", "22222");
        assertLegacyUpdateApplied("ts2 IN '" + tickExpr + "'", "11111");
        assertLegacyUpdateApplied("ts2 NOT IN '" + tickExpr + "'", "22222");
        assertLegacyUpdateApplied("dateadd('h', 1, ts) IN '" + tickExpr + "'", "11111");
        // the other side of an OR still decides
        assertLegacyUpdateApplied("ts IN '" + tickExpr + "' OR ts = '2024-01-03T09:00:00.000000Z'", "11121");
    }

    /**
     * Writes the UPDATE to the WAL of a new table without compiling it, as an older build that did
     * not reject its tick expression did, and asserts that the apply updates the rows.
     */
    private void assertLegacyUpdateApplied(String predicate, String values) throws Exception {
        final TableToken token = createTable(true);
        try (
                TableRecordMetadata metadata = sqlExecutionContext.getMetadataForWrite(token);
                WalWriter writer = engine.getWalWriter(token);
                UpdateOperation operation = new UpdateOperation(
                        token,
                        metadata.getTableId(),
                        metadata.getMetadataVersion(),
                        0,
                        new ObjList<>("v")
                )
        ) {
            operation.withSqlStatement("UPDATE " + token.getTableName() + " SET v = 2 WHERE " + predicate);
            operation.withContext(sqlExecutionContext);
            writer.apply(operation);
        }
        assertApplied(token, values);
    }

    private void assertLiteralUpdateAppliedLater(String predicate, long commitTime, long applyTime, String values) throws Exception {
        setCurrentMicros(commitTime);
        final TableToken token = createTable(true);
        update("UPDATE " + token.getTableName() + " SET v = 2 WHERE " + predicate);
        setCurrentMicros(applyTime);
        assertApplied(token, values);
    }

    private void assertRows(String tableName, String values) throws Exception {
        assertQuery("SELECT ts, v FROM " + tableName)
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(expectedRows(values));
    }

    /**
     * Asserts the count, first and last timestamp of the rows of the table whose v is the value.
     */
    private void assertRowsWithValue(String tableName, int value, String expectedRow) throws Exception {
        assertQuery("SELECT count(), min(ts), max(ts) FROM " + tableName + " WHERE v = " + value)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\tmin\tmax\n" + expectedRow + "\n");
    }

    private void assertUpdateApplied(String predicate, String values) throws Exception {
        final TableToken token = createTable(true);
        update("UPDATE " + token.getTableName() + " SET v = 2 WHERE " + predicate);
        assertApplied(token, values);
    }

    /**
     * Sets s and vc of the second row of a new table to the value, and asserts that the apply of
     * the UPDATE updates the rows.
     */
    private void assertUpdateAppliedWithSecondRowValue(String rowValue, String predicate, String values) throws Exception {
        final TableToken token = createTable(true);
        final String name = token.getTableName();
        update("UPDATE " + name + " SET s = '" + rowValue + "', vc = '" + rowValue + "' WHERE ts = '" + TIMESTAMPS[1] + "'");
        drainWalQueue();
        update("UPDATE " + name + " SET v = 2 WHERE " + predicate);
        assertApplied(token, values);
    }

    /**
     * Asserts that the statement fails with the error at the position of {@code operand}, the first
     * occurrence of it after WHERE, without the space that an operand can start with to tell it
     * from the column names.
     */
    private void assertUpdateFails(String sql, String operand, String error) throws Exception {
        final int position = sql.indexOf(operand, sql.indexOf(" WHERE ")) + (operand.charAt(0) == ' ' ? 1 : 0);
        Assert.assertTrue(position > 0);
        assertExceptionNoLeakCheck(sql, position, error);
    }

    private void assertUpdateRejected(TableToken token, String predicate, String error) throws Exception {
        assertUpdateRejected(token, predicate, 0, error);
    }

    private void assertUpdateRejected(
            TableToken token,
            String predicate,
            int literalErrorOffset,
            String error
    ) throws Exception {
        final String sql = "UPDATE " + token.getTableName() + " SET v = 2 WHERE " + predicate;
        final long seqTxn = engine.getTableSequencerAPI().lastTxn(token);
        assertExceptionNoLeakCheck(sql, sql.indexOf('\'') + literalErrorOffset, error);
        // the client saw the error, and the WAL has nothing to apply
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(token));
    }

    private TableToken createTable(boolean isWal) throws Exception {
        final String name = "wt" + (++tableCount);
        execute("CREATE TABLE " + name + ' ' + COLUMNS + (isWal ? " WAL" : " BYPASS WAL"));
        execute("INSERT INTO " + name + " VALUES " + ROWS);
        if (isWal) {
            drainWalQueue();
        }
        return engine.verifyTableName(name);
    }
}
