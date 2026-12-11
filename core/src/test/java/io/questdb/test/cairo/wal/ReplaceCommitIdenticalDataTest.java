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
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.log.LogFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * A REPLACE RANGE commit leaves a partition as it is when its rows equal the rows it replaces, which
 * {@code FrameAlgebra.isColumnReplaceIdentical()} decides column by column. A commit found identical by
 * mistake loses its rows, and a comparison that reads past the column data crashes the JVM.
 * <p>
 * Each scenario commits rows that it builds from the table's own rows, then checks:
 * <ul>
 * <li>the table against an independent oracle: the rows outside the range, as they were before the
 * commit, and the committed rows;</li>
 * <li>the partitions the check found identical. An identical commit must keep its partition, which also
 * shows that the other commits of the same shape reach the check.</li>
 * </ul>
 * The scenarios run on a table whose column {@code c} has a column top, as ALTER TABLE ADD COLUMN leaves it
 * after two rows a day, and on a table that has {@code c} from the start; and with the committed rows in
 * timestamp order and in reverse order, which the apply job sorts. The check runs on the native O3 merge
 * path only, which the production default {@code cairo.o3.partition.merge.append.enabled=false} selects.
 * <p>
 * Each scenario has days of its own. A day holds {@code (00:00, 1)} and {@code (01:00, 2)} below the column
 * top, NULL in {@code c} of the table without one, then {@code (02:00, 3, a)}, {@code (03:00, 4, b)},
 * {@code (04:00, 5, x)} and {@code (05:00, 6, y)}.
 */
@RunWith(Parameterized.class)
public class ReplaceCommitIdenticalDataTest extends AbstractCairoTest {
    private static final String IDENTICAL_LOG = "replace commit resulted in identical data [table=";
    // {t} is the table as it is before the commit, {d1} and {d2} are the scenario's days
    private static final Scenario[] SCENARIOS = {
            new Scenario(
                    "identical commit",
                    1,
                    "{d1}T02:00",
                    "{d1}T04:00",
                    "SELECT * FROM {t} WHERE ts >= '{d1}T02:00' AND ts < '{d1}T04:00'",
                    true
            ),
            // With a column top of two rows, data rows 0 and 1 hold the values of 02:00 and 03:00, and data rows
            // 2 and 3 those of 04:00 and 05:00. A check that reads the data at the partition rows of 02:00 and
            // 03:00 compares the commit with the values of 04:00 and 05:00.
            new Scenario(
                    "values of the rows two hours later",
                    1,
                    "{d1}T02:00",
                    "{d1}T04:00",
                    "SELECT dateadd('h', -2, ts) ts, v - 2 v, c FROM {t} WHERE ts >= '{d1}T04:00' AND ts < '{d1}T06:00'",
                    false
            ),
            new Scenario(
                    "first row changed",
                    1,
                    "{d1}T02:00",
                    "{d1}T04:00",
                    """
                            SELECT dateadd('h', -2, ts) ts, v - 2 v, c FROM {t} WHERE ts = '{d1}T04:00'
                            UNION ALL
                            SELECT * FROM {t} WHERE ts = '{d1}T03:00'
                            """,
                    false
            ),
            new Scenario(
                    "last row changed",
                    1,
                    "{d1}T02:00",
                    "{d1}T04:00",
                    """
                            SELECT * FROM {t} WHERE ts = '{d1}T02:00'
                            UNION ALL
                            SELECT dateadd('h', -1, ts) ts, v - 1 v, c FROM {t} WHERE ts = '{d1}T04:00'
                            """,
                    false
            ),
            // 02:00 takes the NULL of 00:00
            new Scenario(
                    "NULL over a value",
                    1,
                    "{d1}T02:00",
                    "{d1}T04:00",
                    """
                            SELECT dateadd('h', 2, ts) ts, v + 2 v, c FROM {t} WHERE ts = '{d1}T00:00'
                            UNION ALL
                            SELECT * FROM {t} WHERE ts = '{d1}T03:00'
                            """,
                    false
            ),
            // 01:00 lies below the column top
            new Scenario(
                    "identical commit straddling the column top",
                    1,
                    "{d1}T01:00",
                    "{d1}T04:00",
                    "SELECT * FROM {t} WHERE ts >= '{d1}T01:00' AND ts < '{d1}T04:00'",
                    true
            ),
            new Scenario(
                    "values of the rows two hours later, straddling the column top",
                    1,
                    "{d1}T01:00",
                    "{d1}T04:00",
                    """
                            SELECT * FROM {t} WHERE ts = '{d1}T01:00'
                            UNION ALL
                            SELECT dateadd('h', -2, ts) ts, v - 2 v, c FROM {t} WHERE ts >= '{d1}T04:00' AND ts < '{d1}T06:00'
                            """,
                    false
            ),
            new Scenario(
                    "a value below the column top, straddling it",
                    1,
                    "{d1}T01:00",
                    "{d1}T04:00",
                    """
                            SELECT dateadd('h', -1, ts) ts, v - 1 v, c FROM {t} WHERE ts = '{d1}T02:00'
                            UNION ALL
                            SELECT * FROM {t} WHERE ts >= '{d1}T02:00' AND ts < '{d1}T04:00'
                            """,
                    false
            ),
            // the whole range lies below the column top
            new Scenario(
                    "identical commit below the column top",
                    1,
                    "{d1}T00:00",
                    "{d1}T02:00",
                    "SELECT * FROM {t} WHERE ts >= '{d1}T00:00' AND ts < '{d1}T02:00'",
                    true
            ),
            new Scenario(
                    "a value below the column top",
                    1,
                    "{d1}T00:00",
                    "{d1}T02:00",
                    """
                            SELECT * FROM {t} WHERE ts = '{d1}T00:00'
                            UNION ALL
                            SELECT dateadd('h', -1, ts) ts, v - 1 v, c FROM {t} WHERE ts = '{d1}T02:00'
                            """,
                    false
            ),
            // an empty value is not NULL; runs for the types that have an empty value only
            new Scenario(
                    "an empty value below the column top",
                    1,
                    "{d1}T00:00",
                    "{d1}T02:00",
                    """
                            SELECT ts, v, {empty} c FROM {t} WHERE ts = '{d1}T00:00'
                            UNION ALL
                            SELECT * FROM {t} WHERE ts = '{d1}T01:00'
                            """,
                    false
            ),
            // the rows of the first day stay as they are, the second day gets a value below its column top
            new Scenario(
                    "two partitions",
                    2,
                    "{d1}T02:00",
                    "{d2}T02:00",
                    """
                            SELECT * FROM {t} WHERE ts >= '{d1}T02:00' AND ts < '{d2}'
                            UNION ALL
                            SELECT * FROM {t} WHERE ts = '{d2}T00:00'
                            UNION ALL
                            SELECT dateadd('h', -1, ts) ts, v - 1 v, c FROM {t} WHERE ts = '{d2}T02:00'
                            """,
                    true
            )
    };
    private final ColumnKind kind;
    private int tableCount;

    public ReplaceCommitIdenticalDataTest(ColumnKind kind) {
        this.kind = kind;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> testParams() {
        final List<Object[]> params = new ArrayList<>();
        for (ColumnKind kind : new ColumnKind[]{
                // BOOLEAN has two values only: a = b and x = y still make (a, b) and (x, y) differ
                new ColumnKind("BOOLEAN", "BOOLEAN", "true", "true", "false", "false", null),
                new ColumnKind("BYTE", "BYTE", "11", "12", "15", "16", null),
                new ColumnKind("SHORT", "SHORT", "1001", "1002", "1005", "1006", null),
                new ColumnKind("CHAR", "CHAR", "'a'", "'b'", "'x'", "'y'", null),
                new ColumnKind("INT", "INT", "10", "20", "50", "60", null),
                new ColumnKind("LONG", "LONG", "10", "20", "50", "60", null),
                new ColumnKind("FLOAT", "FLOAT", "1.5", "2.5", "5.5", "6.5", null),
                new ColumnKind("DOUBLE", "DOUBLE", "1.5", "2.5", "5.5", "6.5", null),
                new ColumnKind(
                        "DATE",
                        "DATE",
                        "'2020-01-01T00:00:00.001Z'::DATE",
                        "'2020-01-01T00:00:00.002Z'::DATE",
                        "'2020-01-01T00:00:00.005Z'::DATE",
                        "'2020-01-01T00:00:00.006Z'::DATE",
                        null
                ),
                new ColumnKind(
                        "TIMESTAMP",
                        "TIMESTAMP",
                        "'2020-01-01T00:00:00.000001Z'::TIMESTAMP",
                        "'2020-01-01T00:00:00.000002Z'::TIMESTAMP",
                        "'2020-01-01T00:00:00.000005Z'::TIMESTAMP",
                        "'2020-01-01T00:00:00.000006Z'::TIMESTAMP",
                        null
                ),
                new ColumnKind(
                        "TIMESTAMP_NS",
                        "TIMESTAMP_NS",
                        "'2020-01-01T00:00:00.000000001Z'::TIMESTAMP_NS",
                        "'2020-01-01T00:00:00.000000002Z'::TIMESTAMP_NS",
                        "'2020-01-01T00:00:00.000000005Z'::TIMESTAMP_NS",
                        "'2020-01-01T00:00:00.000000006Z'::TIMESTAMP_NS",
                        null
                ),
                new ColumnKind("SYMBOL", "SYMBOL", "'sym-a'", "'sym-b'", "'sym-x'", "'sym-y'", null),
                new ColumnKind("SYMBOL_INDEXED", "SYMBOL INDEX", "'sym-a'", "'sym-b'", "'sym-x'", "'sym-y'", null),
                new ColumnKind(
                        "IPv4",
                        "IPv4",
                        "'10.0.0.1'::IPv4",
                        "'10.0.0.2'::IPv4",
                        "'10.0.0.5'::IPv4",
                        "'10.0.0.6'::IPv4",
                        null
                ),
                new ColumnKind("GEOBYTE", "GEOHASH(1c)", "#u", "#v", "#w", "#x", null),
                new ColumnKind("GEOSHORT", "GEOHASH(3c)", "#u33", "#u34", "#u35", "#u36", null),
                new ColumnKind("GEOINT", "GEOHASH(6c)", "#u33d8b", "#u33d8c", "#u33d8d", "#u33d8e", null),
                new ColumnKind(
                        "GEOLONG",
                        "GEOHASH(12c)",
                        "#u33d8b121234",
                        "#u33d8b121235",
                        "#u33d8b121236",
                        "#u33d8b121237",
                        null
                ),
                new ColumnKind(
                        "UUID",
                        "UUID",
                        "'11111111-1111-1111-1111-111111111111'::UUID",
                        "'22222222-2222-2222-2222-222222222222'::UUID",
                        "'55555555-5555-5555-5555-555555555555'::UUID",
                        "'66666666-6666-6666-6666-666666666666'::UUID",
                        null
                ),
                new ColumnKind(
                        "LONG256",
                        "LONG256",
                        "0x1000000000000000200000000000000030000000000000004000000000000001",
                        "0x1000000000000000200000000000000030000000000000004000000000000002",
                        "0x1000000000000000200000000000000030000000000000004000000000000005",
                        "0x1000000000000000200000000000000030000000000000004000000000000006",
                        null
                ),
                new ColumnKind("DECIMAL8", "DECIMAL(2,0)", "11m", "12m", "15m", "16m", null),
                new ColumnKind("DECIMAL16", "DECIMAL(4,1)", "101.1m", "101.2m", "101.5m", "101.6m", null),
                new ColumnKind(
                        "DECIMAL32",
                        "DECIMAL(9,2)",
                        "1234567.01m",
                        "1234567.02m",
                        "1234567.05m",
                        "1234567.06m",
                        null
                ),
                new ColumnKind(
                        "DECIMAL64",
                        "DECIMAL(18,3)",
                        "123456789012345.001m",
                        "123456789012345.002m",
                        "123456789012345.005m",
                        "123456789012345.006m",
                        null
                ),
                new ColumnKind(
                        "DECIMAL128",
                        "DECIMAL(38,4)",
                        "1234567890123456789012345678901234.0001m",
                        "1234567890123456789012345678901234.0002m",
                        "1234567890123456789012345678901234.0005m",
                        "1234567890123456789012345678901234.0006m",
                        null
                ),
                new ColumnKind(
                        "DECIMAL256",
                        "DECIMAL(76,5)",
                        "12345678901234567890123456789012345678901234567890123456789012345678901.00001m",
                        "12345678901234567890123456789012345678901234567890123456789012345678901.00002m",
                        "12345678901234567890123456789012345678901234567890123456789012345678901.00005m",
                        "12345678901234567890123456789012345678901234567890123456789012345678901.00006m",
                        null
                ),
                // no value fits inline: each differs from the others only past its inlined prefix
                new ColumnKind(
                        "STRING",
                        "STRING",
                        "'string-value-a-0123456789'",
                        "'string-value-b-0123456789'",
                        "'string-value-x-0123456789'",
                        "'string-value-y-0123456789'",
                        "''::STRING"
                ),
                new ColumnKind(
                        "VARCHAR",
                        "VARCHAR",
                        "'varchar-value-a-0123456789'",
                        "'varchar-value-b-0123456789'",
                        "'varchar-value-x-0123456789'",
                        "'varchar-value-y-0123456789'",
                        "''::VARCHAR"
                ),
                // every value fits in the aux entry
                new ColumnKind("VARCHAR_INLINED", "VARCHAR", "'v-a'", "'v-b'", "'v-x'", "'v-y'", "''::VARCHAR"),
                // 2-byte and 4-byte UTF-8 characters, the same byte length for all values
                new ColumnKind(
                        "VARCHAR_UTF8",
                        "VARCHAR",
                        "'żółć-a-\uD83D\uDE00-0123456789'",
                        "'żółć-b-\uD83D\uDE00-0123456789'",
                        "'żółć-x-\uD83D\uDE00-0123456789'",
                        "'żółć-y-\uD83D\uDE00-0123456789'",
                        null
                ),
                // rnd_bin() draws the values from a seeded Rnd, see createTable()
                new ColumnKind(
                        "BINARY",
                        "BINARY",
                        "rnd_bin(16, 16, 0)",
                        "rnd_bin(16, 16, 0)",
                        "rnd_bin(16, 16, 0)",
                        "rnd_bin(16, 16, 0)",
                        null
                ),
                // the same shape for all values, so the data of each row has the same size
                new ColumnKind(
                        "DOUBLE_ARRAY",
                        "DOUBLE[]",
                        "ARRAY[1.0, 2.0]",
                        "ARRAY[3.0, 4.0]",
                        "ARRAY[5.0, 6.0]",
                        "ARRAY[7.0, 8.0]",
                        "ARRAY[]::DOUBLE[]"
                ),
                new ColumnKind(
                        "DOUBLE_ARRAY_2D",
                        "DOUBLE[][]",
                        "ARRAY[[1.0, 2.0], [3.0, 4.0]]",
                        "ARRAY[[5.0, 6.0], [7.0, 8.0]]",
                        "ARRAY[[9.0, 10.0], [11.0, 12.0]]",
                        "ARRAY[[13.0, 14.0], [15.0, 16.0]]",
                        null
                )
        }) {
            params.add(new Object[]{kind});
        }
        return params;
    }

    @Override
    public void setUp() {
        // The logger drops an INFO record when its queue is full, and the test would then take an identical
        // commit for one that rewrote its partition.
        LogFactory.enableGuaranteedLogging(O3PartitionJob.class);
        super.setUp();
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
    }

    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            LogFactory.disableGuaranteedLogging(O3PartitionJob.class);
        }
    }

    @Test
    public void testReplaceCommit() throws Exception {
        int dayCount = 0;
        for (Scenario scenario : SCENARIOS) {
            dayCount += scenario.dayCount;
        }
        final int tableDayCount = dayCount;
        assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                for (boolean hasColumnTop : new boolean[]{true, false}) {
                    for (boolean isCommitOrdered : new boolean[]{true, false}) {
                        final String table = createTable(hasColumnTop, tableDayCount);
                        int day = 0;
                        for (Scenario scenario : SCENARIOS) {
                            if (kind.empty != null || !scenario.commitSql.contains("{empty}")) {
                                final String context = kind + ", "
                                        + (hasColumnTop ? "column top" : "no column top") + ", "
                                        + (isCommitOrdered ? "ordered" : "reversed") + " commit, "
                                        + scenario.name;
                                assertReplace(capture, context, table, day, scenario, isCommitOrdered);
                            }
                            day += scenario.dayCount;
                        }
                    }
                }
            } finally {
                capture.stop();
            }
        });
    }

    private static void assertColumnTops(String table, int dayCount, long expectedColumnTop) {
        try (TableReader reader = engine.getReader(table)) {
            Assert.assertEquals(dayCount, reader.getPartitionCount());
            for (int i = 0; i < dayCount; i++) {
                Assert.assertEquals(
                        table + " column top of c",
                        expectedColumnTop,
                        reader.getColumnVersionReader().getColumnTop(reader.getPartitionTimestampByIndex(i), 2)
                );
            }
        }
    }

    private static void commitReplaceRange(String table, String rowsSql, String lo, String hi) throws Exception {
        final TableToken token = engine.verifyTableName(table);
        try (
                RecordCursorFactory factory = select(rowsSql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                WalWriter walWriter = engine.getWalWriter(token)
        ) {
            final EntityColumnFilter columnFilter = new EntityColumnFilter();
            columnFilter.of(factory.getMetadata().getColumnCount());
            final RecordToRowCopier copier = RecordToRowCopierUtils.generateCopier(
                    new BytecodeAssembler(),
                    factory.getMetadata(),
                    walWriter.getMetadata(),
                    columnFilter,
                    configuration
            );
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                final TableWriter.Row row = walWriter.newRow(record.getTimestamp(0));
                copier.copy(sqlExecutionContext, record, row);
                row.append();
            }
            walWriter.commitWithParams(MicrosTimestampDriver.floor(lo), MicrosTimestampDriver.floor(hi), WAL_DEDUP_MODE_REPLACE_RANGE);
        }
        drainWalQueue();
        Assert.assertFalse(table + " is suspended", engine.getTableSequencerAPI().isSuspended(token));
    }

    private static String day(int day) {
        return LocalDate.of(2024, 1, 1).plusDays(day).toString();
    }

    /**
     * Commits the scenario's rows to its days of the table, and checks the rows and the partitions the commit
     * kept.
     */
    private void assertReplace(
            LogCapture capture,
            String context,
            String table,
            int day,
            Scenario scenario,
            boolean isCommitOrdered
    ) throws Exception {
        final String lo = scenario.lo.replace("{d1}", day(day)).replace("{d2}", day(day + 1));
        final String hi = scenario.hi.replace("{d1}", day(day)).replace("{d2}", day(day + 1));
        final String commitRowsSql = scenario.commitSql
                .replace("{t}", table)
                .replace("{d1}", day(day))
                .replace("{d2}", day(day + 1))
                .replace("{empty}", String.valueOf(kind.empty));
        // the oracle: the rows outside the range and the committed rows, read before the commit
        final String expectedRows = printRows(
                "SELECT * FROM (SELECT * FROM " + table + " WHERE ts < '" + lo + "' OR ts >= '" + hi + "'"
                        + " UNION ALL " + commitRowsSql + ") ORDER BY ts"
        );
        commitReplaceRange(
                table,
                isCommitOrdered ? commitRowsSql : "SELECT * FROM (" + commitRowsSql + ") ORDER BY ts DESC",
                lo,
                hi
        );
        TestUtils.assertEquals(context, expectedRows, printRows(table));

        // A logging worker blocked on stdout can hold records back for seconds, past the default drain deadline.
        capture.drain(LogCapture.STOP_DRAIN_TIMEOUT_MS);
        final StringSink tableSink = new StringSink();
        engine.verifyTableName(table).toSink(tableSink);
        for (int i = 0; i < scenario.dayCount; i++) {
            final String message = IDENTICAL_LOG + tableSink + ", partitionTimestamp=" + day(day + i) + "T00:00:00.000000Z";
            final boolean isIdenticalExpected = i == 0 && scenario.isFirstDayIdentical;
            try {
                if (isIdenticalExpected) {
                    capture.assertLogged(message);
                } else {
                    capture.assertNotLogged(message);
                }
            } catch (AssertionError e) {
                throw new AssertionError(context + ": expected identical=" + isIdenticalExpected + " for partition " + day(day + i), e);
            }
        }
    }

    private String createTable(boolean hasColumnTop, int dayCount) throws Exception {
        final String table = "t" + tableCount++;
        execute("CREATE TABLE " + table + " (ts TIMESTAMP, v LONG" + (hasColumnTop ? "" : ", c " + kind.sqlType) + ")"
                + " TIMESTAMP(ts) PARTITION BY DAY WAL");
        final StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append("(ts, v) VALUES ");
        for (int i = 0; i < dayCount; i++) {
            sql.append(i > 0 ? ", " : "")
                    .append("('").append(day(i)).append("T00:00', 1), ")
                    .append("('").append(day(i)).append("T01:00', 2)");
        }
        execute(sql);
        if (hasColumnTop) {
            execute("ALTER TABLE " + table + " ADD COLUMN c " + kind.sqlType);
        }
        sql.setLength(0);
        sql.append("INSERT INTO ").append(table).append("(ts, v, c) VALUES ");
        for (int i = 0; i < dayCount; i++) {
            sql.append(i > 0 ? ", " : "")
                    .append("('").append(day(i)).append("T02:00', 3, ").append(kind.a).append("), ")
                    .append("('").append(day(i)).append("T03:00', 4, ").append(kind.b).append("), ")
                    .append("('").append(day(i)).append("T04:00', 5, ").append(kind.x).append("), ")
                    .append("('").append(day(i)).append("T05:00', 6, ").append(kind.y).append(')');
        }
        // seeds rnd_bin(), the BINARY values
        sqlExecutionContext.setRandom(new Rnd(42, 1042));
        execute(sql);
        drainWalQueue();
        assertColumnTops(table, dayCount, hasColumnTop ? 2 : 0);
        return table;
    }

    private String printRows(String sql) throws Exception {
        final StringSink rows = new StringSink();
        if (kind.sqlType.endsWith("[]")) {
            printSql(sql, rows);
        } else {
            // NULL and the empty value of some types print the same
            printSql("SELECT ts, v, c, c IS NULL c_is_null FROM (" + sql + ")", rows);
        }
        return rows.toString();
    }

    /**
     * A column type and four of its values: a, b, x and y, and its empty value, if it has one.
     */
    public record ColumnKind(String name, String sqlType, String a, String b, String x, String y, String empty) {
        @Override
        public String toString() {
            return name;
        }
    }

    /**
     * A REPLACE RANGE commit of the rows that commitSql selects over [lo, hi), on dayCount days of its own.
     */
    private record Scenario(String name, int dayCount, String lo, String hi, String commitSql,
                            boolean isFirstDayIdentical) {
    }
}
