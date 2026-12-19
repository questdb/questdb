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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * A full-fat ASOF or LT join reads a right-side key column from its join map, which stores the
 * column in the key type of its key pair. Each test reads a key column whose key type differs from
 * the column type, and expects the rows of the same join over the table, which reads the column
 * from the table. A join over a UNION ALL is full-fat without forcing full-fat joins.
 */
public class FullFatJoinConvertedKeyTest extends AbstractCairoTest {
    private static final String STRING_OVER_VARCHAR_ROWS = """
            ts\tk\tk1\tlen\tis_e\tts1
            1970-01-01T00:00:01.000000Z\tx\tx\t1\tfalse\t1970-01-01T00:00:00.000000Z
            1970-01-01T00:00:03.000000Z\té\té\t1\ttrue\t1970-01-01T00:00:02.000000Z
            1970-01-01T00:00:05.000000Z\t\t\t-1\tfalse\t1970-01-01T00:00:04.000000Z
            1970-01-01T00:00:07.000000Z\t\uD834\uDD1E clef\t\uD834\uDD1E clef\t7\tfalse\t1970-01-01T00:00:06.000000Z
            1970-01-01T00:00:09.000000Z\ty\t\t-1\tfalse\t
            """;
    // the rows at 7s and 9s disagree on sy and v, so the join keeps them with a NULL right side;
    // sy_is_k reads k through getSymB(), as an equality reads its right operand
    private static final String SYMBOL_OVER_SYMBOL_AND_VARCHAR_ROWS = """
            ts\tsy\tv\tk\tlen\tis_e\tsy_is_k\tj\tts1
            1970-01-01T00:00:01.000000Z\tx\tx\tx\t1\tfalse\ttrue\t1\t1970-01-01T00:00:00.000000Z
            1970-01-01T00:00:03.000000Z\té\té\té\t1\ttrue\ttrue\t2\t1970-01-01T00:00:02.000000Z
            1970-01-01T00:00:05.000000Z\t\t\t\t-1\tfalse\ttrue\t3\t1970-01-01T00:00:04.000000Z
            1970-01-01T00:00:07.000000Z\tx\ty\t\t-1\tfalse\tfalse\tnull\t
            1970-01-01T00:00:09.000000Z\tx\t\t\t-1\tfalse\tfalse\tnull\t
            1970-01-01T00:00:11.000000Z\tx\tx\tx\t1\tfalse\ttrue\t4\t1970-01-01T00:00:06.000000Z
            1970-01-01T00:00:13.000000Z\ty\ty\t\t-1\tfalse\tfalse\tnull\t
            """;
    // the NULL key at 7s matches the NULL key at 6s and reads it back as NULL, and the 1970-01-01 key
    // at 9s matches no key
    private static final String TIMESTAMP_OVER_NANOS_ROWS = """
            ts\tk\tk1\tk_micros\tts1
            1970-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.000001000Z\t2024-01-01T00:00:00.000001Z\t1704067200000001\t1970-01-01T00:00:00.000000Z
            1970-01-01T00:00:03.000000Z\t1969-12-31T23:59:59.999999000Z\t1969-12-31T23:59:59.999999Z\t-1\t1970-01-01T00:00:02.000000Z
            1970-01-01T00:00:05.000000Z\t2024-01-03T00:00:00.000000000Z\t\tnull\t
            1970-01-01T00:00:07.000000Z\t\t\tnull\t1970-01-01T00:00:06.000000Z
            1970-01-01T00:00:09.000000Z\t1970-01-01T00:00:00.000000000Z\t\tnull\t
            """;

    @Test
    public void testAsOfAndLtJoinReadSlaveKeysThatShareMasterColumn() throws Exception {
        // two slave columns of different types compared with one master column, which the query reads back both
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, sy SYMBOL, st STRING, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                        (1, 'é', 'é', 'é', '1970-01-01T00:00:01.000000Z'),
                        (2, 'B', 'B', 'B', '1970-01-01T00:00:02.000000Z'),
                        (3, '', '', '', '1970-01-01T00:00:03.000000Z'),
                        (4, NULL, NULL, NULL, '1970-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE sl (id INT, sy SYMBOL, st STRING, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO sl VALUES
                        (10, 'é', 'é', 'é', '1970-01-01T00:00:00.000000Z'),
                        (11, 'B', 'C', 'D', '1970-01-01T00:00:00.000001Z'),
                        (12, 'C', 'B', 'C', '1970-01-01T00:00:00.000002Z'),
                        (15, 'D', 'D', 'B', '1970-01-01T00:00:00.000002Z'),
                        (13, '', '', '', '1970-01-01T00:00:00.000003Z'),
                        (14, NULL, NULL, NULL, '1970-01-01T00:00:00.000004Z')
                    """);
            final String expected = """
                    id\tid1\tk1\tk2\tl1\tl2
                    1\t10\té\té\t1\t1
                    2\tnull\t\t\t-1\t-1
                    3\t13\t\t\t0\t0
                    4\t14\t\t\t-1\t-1
                    """;
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String masterKey : new String[]{"sy", "st", "v"}) {
                    for (String[] keys : new String[][]{{"sy", "v"}, {"v", "sy"}, {"st", "v"}, {"v", "st"}, {"sy", "st"}, {"st", "sy"}}) {
                        // the full-fat join keeps a STRING or VARCHAR column only as a key
                        final String query = "SELECT m.id, s.id, s.k1, s.k2, length(s.k1) l1, length(s.k2) l2 FROM m " + join
                                + " JOIN (SELECT id, " + keys[0] + " AS k1, " + keys[1] + " AS k2, ts FROM sl) s ON s.k1 = m." + masterKey + " AND s.k2 = m." + masterKey;
                        assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns(expected);
                        assertQuery(query).noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(expected);
                    }
                }
            }
        });
    }

    @Test
    public void testAsOfAndLtJoinToleranceReadsStringKeyAfterEvacuationAndRewind() throws Exception {
        // a threshold decides at which master row the join map moves into the other map, and so which of the
        // two maps the first pass ends on, while the second pass starts on the first one again
        assertMemoryLeak(() -> {
            createStringOverVarcharTables();
            for (int threshold = 1; threshold < 5; threshold++) {
                setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, threshold);
                for (String join : new String[]{"ASOF", "LT"}) {
                    final String select = "SELECT a0.ts, a0.k, a1.k, length(a1.k) len, a1.k = 'é' is_e, a1.ts FROM m a0 " + join + " JOIN ";
                    final String on = " a1 ON a1.k = a0.k TOLERANCE 3s";
                    assertConvertedKeyJoin(STRING_OVER_VARCHAR_ROWS, select + "s" + on, select + unionOf("s") + on);
                }
            }
        });
    }

    @Test
    public void testAsOfJoinReadsStringKeyComparedWithVarchar() throws Exception {
        assertStringKeyComparedWithVarchar("ASOF");
    }

    @Test
    public void testAsOfJoinReadsSymbolKeyComparedWithSymbolAndVarchar() throws Exception {
        assertSymbolKeyComparedWithSymbolAndVarchar("ASOF");
    }

    @Test
    public void testAsOfJoinReadsSymbolKeyOfSelfJoin() throws Exception {
        assertSymbolKeyOfSelfJoin(
                "ASOF",
                """
                        ts\ts\ts1\tts1
                        1970-01-01T00:00:01.000000Z\tx\tx\t1970-01-01T00:00:01.000000Z
                        1970-01-01T00:00:02.000000Z\té\té\t1970-01-01T00:00:02.000000Z
                        1970-01-01T00:00:03.000000Z\t\t\t1970-01-01T00:00:03.000000Z
                        1970-01-01T00:00:04.000000Z\tx\tx\t1970-01-01T00:00:04.000000Z
                        """
        );
    }

    @Test
    public void testAsOfJoinReadsTimestampKeyComparedWithNanos() throws Exception {
        assertTimestampKeyComparedWithNanos("ASOF");
    }

    @Test
    public void testAsOfJoinReadsTimestampNanosKeyComparedWithMicros() throws Exception {
        assertTimestampNanosKeyComparedWithMicros("ASOF");
    }

    @Test
    public void testAsOfJoinToleranceReadsStringKeyAfterEvacuation() throws Exception {
        // with a threshold of 1, every master row evacuates the join map into the other map
        setProperty(PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD, "1");
        assertMemoryLeak(() -> {
            createStringOverVarcharTables();
            final String on = " a1 ON a1.k = a0.k TOLERANCE 3s";
            assertConvertedKeyJoin(
                    STRING_OVER_VARCHAR_ROWS,
                    "SELECT a0.ts, a0.k, a1.k, length(a1.k) len, a1.k = 'é' is_e, a1.ts FROM m a0 ASOF JOIN s" + on,
                    "SELECT a0.ts, a0.k, a1.k, length(a1.k) len, a1.k = 'é' is_e, a1.ts FROM m a0 ASOF JOIN " + unionOf("s") + on
            );
        });
    }

    @Test
    public void testFilterAboveAsOfJoinReadsStringKeyComparedWithVarchar() throws Exception {
        // a2.v ties a1.c and a1.s, so the filter a1.s = a1.c runs above the ASOF join and reads a1.c,
        // a STRING key compared with VARCHAR a0.v. The row at 0s matches itself, but its s differs
        // from c, so the result is the row at 1s, which matches no row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t2 (c STRING, v VARCHAR, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t1 (s SYMBOL, v SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t2 VALUES
                        ('b', 'b', 'b', '1970-01-01T00:00:00Z'),
                        ('a', NULL, NULL, '1970-01-01T00:00:01Z'),
                        (NULL, 'a', 'a', '1970-01-01T00:00:02Z')
                    """);
            execute("INSERT INTO t1 VALUES ('a', NULL, '1970-01-01T00:00:00Z')");
            final String query = """
                    SELECT a1.c, a1.v
                    FROM t2 a0
                    ASOF JOIN #RIGHT# a1 ON a1.v = a0.c AND a1.c = a0.v
                    JOIN t1 a2 ON a2.s = a0.c AND a2.v = a1.c AND a2.v = a1.s
                    """;
            final String expected = """
                    c\tv
                    \t
                    """;
            assertQuery(query.replace("#RIGHT#", "t2")).noLeakCheck().noRandomAccess().returns(expected);
            assertQuery(query.replace("#RIGHT#", unionOf("t2"))).noLeakCheck().noRandomAccess().returns(expected);
        });
    }

    @Test
    public void testLtJoinReadsStringKeyComparedWithVarchar() throws Exception {
        assertStringKeyComparedWithVarchar("LT");
    }

    @Test
    public void testLtJoinReadsSymbolKeyComparedWithSymbolAndVarchar() throws Exception {
        assertSymbolKeyComparedWithSymbolAndVarchar("LT");
    }

    @Test
    public void testLtJoinReadsSymbolKeyOfSelfJoin() throws Exception {
        assertSymbolKeyOfSelfJoin(
                "LT",
                """
                        ts\ts\ts1\tts1
                        1970-01-01T00:00:01.000000Z\tx\t\t
                        1970-01-01T00:00:02.000000Z\té\t\t
                        1970-01-01T00:00:03.000000Z\t\t\t
                        1970-01-01T00:00:04.000000Z\tx\tx\t1970-01-01T00:00:01.000000Z
                        """
        );
    }

    @Test
    public void testLtJoinReadsTimestampKeyComparedWithNanos() throws Exception {
        assertTimestampKeyComparedWithNanos("LT");
    }

    @Test
    public void testLtJoinReadsTimestampNanosKeyComparedWithMicros() throws Exception {
        assertTimestampNanosKeyComparedWithMicros("LT");
    }

    @Test
    public void testProjectionAboveAsOfJoinReadsStringKeyComparedWithVarchar() throws Exception {
        // a1.v is a STRING key compared with VARCHAR a0.c. The row at 2s matches the row at 0s, whose
        // s equals c, and joins t1, so the result projects a1.v of a matched row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t2 (c VARCHAR, v STRING, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t1 (s STRING, v STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t2 VALUES
                        ('b', 'a', 'b', '1970-01-01T00:00:00Z'),
                        (NULL, 'b', NULL, '1970-01-01T00:00:01Z'),
                        ('a', 'b', 'a', '1970-01-01T00:00:02Z')
                    """);
            execute("""
                    INSERT INTO t1 VALUES
                        ('a', 'b', '1970-01-01T00:00:00Z'),
                        (NULL, NULL, '1970-01-01T00:00:01Z'),
                        (NULL, 'b', '1970-01-01T00:00:02Z')
                    """);
            final String query = """
                    SELECT a1.c, a1.v
                    FROM t2 a0
                    ASOF JOIN #RIGHT# a1 ON a1.v = a0.c AND a1.c = a0.v
                    JOIN t1 a2 ON a2.s = a0.c AND a2.v = a1.c AND a2.v = a1.s
                    ORDER BY a1.c, a1.v
                    """;
            final String expected = """
                    c\tv
                    \t
                    b\ta
                    """;
            assertQuery(query.replace("#RIGHT#", "t2")).noLeakCheck().returns(expected);
            assertQuery(query.replace("#RIGHT#", unionOf("t2"))).noLeakCheck().returns(expected);
        });
    }

    @Test
    public void testRecordReadsSymbolKeyOfSelfJoinWithEitherAccessor() throws Exception {
        // A consumer may read a SYMBOL column through getSymA() or getSymB(), as an equality of two SYMBOL
        // columns reads its right operand through getSymB(). Both read the symbol that the join map resolves
        // for the key of the self-join, see testAsOfJoinReadsSymbolKeyOfSelfJoin() and
        // testLtJoinReadsSymbolKeyOfSelfJoin(): a1.s of each row of a0, NULL for a row that matches none.
        assertMemoryLeak(() -> {
            createSelfJoinTable();
            assertSymbolKeyReads("ASOF", "x", "é", null, "x");
            assertSymbolKeyReads("LT", null, null, null, "x");
        });
    }

    @Test
    public void testRecordReadsTimestampKeyComparedWithNanosWithEitherAccessor() throws Exception {
        // A record reads a TIMESTAMP column alike through getLong() and getTimestamp(), in microseconds, when
        // the join map stores it as a canonical 8-byte microsecond key as well, see
        // assertTimestampKeyComparedWithNanos(): a1.k of the rows at 1s and 3s, and NULL for the rows at 5s, 7s and 9s.
        assertMemoryLeak(() -> {
            createTimestampOverNanosTables();
            for (String join : new String[]{"ASOF", "LT"}) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.setFullFatJoins(true);
                    try (
                            RecordCursorFactory factory = select(compiler, "SELECT a0.ts, a1.k FROM m a0 " + join + " JOIN s a1 ON a1.k = a0.k", sqlExecutionContext);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final long[] expected = {1_704_067_200_000_001L, -1L, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL};
                        final Record record = cursor.getRecord();
                        int row = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(join + " row " + row, expected[row], record.getTimestamp(1));
                            Assert.assertEquals(join + " row " + row, expected[row], record.getLong(1));
                            row++;
                        }
                        Assert.assertEquals(expected.length, row);
                    }
                }
            }
        });
    }

    @Test
    public void testRecordReadsTimestampNanosKeyComparedWithMicrosWithEitherAccessor() throws Exception {
        // A record reads a TIMESTAMP_NS column alike through getLong() and getTimestamp(), in nanoseconds,
        // when the join map stores it as a canonical 8-byte microsecond key (Unordered8Map for 1 key).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('2024-01-01T00:00:00.000001Z', '1970-01-01T00:00:01Z'),
                        ('1969-12-31T23:59:59.999999Z', '1970-01-01T00:00:03Z'),
                        (2305843009213693952::TIMESTAMP, '1970-01-01T00:00:05Z'),
                        (9223372036854775806::TIMESTAMP, '1970-01-01T00:00:07Z'),
                        (9223372036854775807::TIMESTAMP, '1970-01-01T00:00:09Z'),
                        ((-9223372036854775)::TIMESTAMP, '1970-01-01T00:00:11Z'),
                        (9223372036854775::TIMESTAMP, '1970-01-01T00:00:13Z'),
                        (NULL, '1970-01-01T00:00:15Z')
                    """);
            execute("""
                    INSERT INTO s VALUES
                        ('2024-01-01T00:00:00.000001000Z', '1970-01-01T00:00:00Z'),
                        ('1969-12-31T23:59:59.999999000Z', '1970-01-01T00:00:02Z'),
                        (0::TIMESTAMP_NS, '1970-01-01T00:00:04Z'),
                        (1::TIMESTAMP_NS, '1970-01-01T00:00:06Z'),
                        (9223372036854775807::TIMESTAMP_NS, '1970-01-01T00:00:08Z'),
                        ((-9223372036854775000)::TIMESTAMP_NS, '1970-01-01T00:00:10Z'),
                        (9223372036854775000::TIMESTAMP_NS, '1970-01-01T00:00:12Z'),
                        (NULL, '1970-01-01T00:00:14Z')
                    """);
            for (String join : new String[]{"ASOF", "LT"}) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    compiler.setFullFatJoins(true);
                    try (
                            RecordCursorFactory factory = select(compiler, "SELECT a0.ts, a1.k FROM m a0 " + join + " JOIN s a1 ON a1.k = a0.k", sqlExecutionContext);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final long[] expected = {
                                1_704_067_200_000_001_000L,
                                -1000L,
                                Numbers.LONG_NULL,
                                Numbers.LONG_NULL,
                                Numbers.LONG_NULL,
                                -9_223_372_036_854_775_000L,
                                9_223_372_036_854_775_000L,
                                Numbers.LONG_NULL
                        };
                        final Record record = cursor.getRecord();
                        int row = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(join + " row " + row, expected[row], record.getTimestamp(1));
                            Assert.assertEquals(join + " row " + row, expected[row], record.getLong(1));
                            row++;
                        }
                        Assert.assertEquals(expected.length, row);
                    }
                }
            }
        });
    }

    private static String unionOf(String table) {
        return "((SELECT * FROM " + table + " UNION ALL SELECT * FROM " + table + " WHERE 1 = 0) TIMESTAMP(ts))";
    }

    private void assertConvertedKeyJoin(String expected, String tableJoin, String unionJoin) throws Exception {
        // the join over the table reads the right-side key column from the table
        assertQuery(tableJoin).noLeakCheck().noRandomAccess().timestamp("ts").expectSize().returns(expected);
        // the forced full-fat join and the join over a UNION ALL read it from the join map
        assertQuery(tableJoin).noLeakCheck().noRandomAccess().timestamp("ts").expectSize().fullFatJoins().returns(expected);
        assertQuery(unionJoin).noLeakCheck().noRandomAccess().timestamp("ts").expectSize().returns(expected);
    }

    private void assertStringKeyComparedWithVarchar(String join) throws Exception {
        assertMemoryLeak(() -> {
            createStringOverVarcharTables();
            // one key pair keys an UnorderedVarcharMap, two key pairs key an OrderedMap
            for (String on : new String[]{" a1 ON a1.k = a0.k", " a1 ON a1.k = a0.k AND a1.j = a0.j"}) {
                final String select = "SELECT a0.ts, a0.k, a1.k, length(a1.k) len, a1.k = 'é' is_e, a1.ts FROM m a0 " + join + " JOIN ";
                assertConvertedKeyJoin(STRING_OVER_VARCHAR_ROWS, select + "s" + on, select + unionOf("s") + on);
            }
        });
    }

    private void assertSymbolKeyComparedWithSymbolAndVarchar(String join) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (sy SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k SYMBOL, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('x', 'x', '1970-01-01T00:00:01Z'),
                        ('é', 'é', '1970-01-01T00:00:03Z'),
                        (NULL, NULL, '1970-01-01T00:00:05Z'),
                        ('x', 'y', '1970-01-01T00:00:07Z'),
                        ('x', NULL, '1970-01-01T00:00:09Z'),
                        ('x', 'x', '1970-01-01T00:00:11Z'),
                        ('y', 'y', '1970-01-01T00:00:13Z')
                    """);
            execute("""
                    INSERT INTO s VALUES
                        ('x', 1, '1970-01-01T00:00:00Z'),
                        ('é', 2, '1970-01-01T00:00:02Z'),
                        (NULL, 3, '1970-01-01T00:00:04Z'),
                        ('x', 4, '1970-01-01T00:00:06Z'),
                        ('z', 5, '1970-01-01T00:00:08Z')
                    """);
            // a1.k is compared with SYMBOL a0.sy and VARCHAR a0.v, so the join map stores its key as VARCHAR.
            // Every join returns a1.k as SYMBOL, the type the query binds it at, in both orders of the
            // equalities: the full-fat join casts the text it reads back from the map.
            final String[] ons = {" a1 ON a0.sy = a1.k AND a0.v = a1.k", " a1 ON a0.v = a1.k AND a0.sy = a1.k"};
            final String select = "SELECT a0.ts, a0.sy, a0.v, a1.k, length(a1.k) len, a1.k = 'é' is_e, a0.sy = a1.k sy_is_k, a1.j, a1.ts FROM m a0 " + join + " JOIN ";
            for (String on : ons) {
                final String tableJoin = select + "s" + on;
                // the join over the table reads a1.k from the table
                assertQuery(tableJoin).noLeakCheck().noRandomAccess().timestamp("ts").expectSize()
                        .columnType(3, ColumnType.SYMBOL).returns(SYMBOL_OVER_SYMBOL_AND_VARCHAR_ROWS);
                // the forced full-fat join and the join over a UNION ALL read it from the join map
                assertQuery(tableJoin).noLeakCheck().noRandomAccess().timestamp("ts").expectSize().fullFatJoins()
                        .columnType(3, ColumnType.SYMBOL).returns(SYMBOL_OVER_SYMBOL_AND_VARCHAR_ROWS);
                assertQuery(select + unionOf("s") + on).noLeakCheck().noRandomAccess().timestamp("ts").expectSize()
                        .columnType(3, ColumnType.SYMBOL).returns(SYMBOL_OVER_SYMBOL_AND_VARCHAR_ROWS);
            }
        });
    }

    private void assertSymbolKeyOfSelfJoin(String join, String expected) throws Exception {
        assertMemoryLeak(() -> {
            createSelfJoinTable();
            for (String on : new String[]{" a1 ON a0.s = a1.s", " a1 ON a0.s = a1.s AND a0.j = a1.j"}) {
                final String query = "SELECT a0.ts, a0.s, a1.s, a1.ts FROM t a0 " + join + " JOIN t" + on;
                assertQuery(query).noLeakCheck().noRandomAccess().timestamp("ts").expectSize().returns(expected);
                // only a self-join keys the map on the symbol key, and a self-join over the table
                // itself is full-fat only when full-fat joins are forced
                assertQuery(query).noLeakCheck().noRandomAccess().timestamp("ts").expectSize().fullFatJoins().returns(expected);
            }
        });
    }

    private void assertSymbolKeyReads(String join, String... expected) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(true);
            try (
                    RecordCursorFactory factory = select(compiler, "SELECT a0.ts, a1.s FROM t a0 " + join + " JOIN t a1 ON a0.s = a1.s", sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                int row = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals(join + " row " + row, expected[row], Chars.toString(record.getSymA(1)));
                    Assert.assertEquals(join + " row " + row, expected[row], Chars.toString(record.getSymB(1)));
                    row++;
                }
                Assert.assertEquals(expected.length, row);
            }
        }
    }

    private void assertTimestampKeyComparedWithNanos(String join) throws Exception {
        assertMemoryLeak(() -> {
            createTimestampOverNanosTables();
            for (String on : new String[]{" a1 ON a1.k = a0.k", " a1 ON a1.k = a0.k AND a1.j = a0.j"}) {
                final String select = "SELECT a0.ts, a0.k, a1.k, a1.k::LONG k_micros, a1.ts FROM m a0 " + join + " JOIN ";
                assertConvertedKeyJoin(TIMESTAMP_OVER_NANOS_ROWS, select + "s" + on, select + unionOf("s") + on);
            }
        });
    }

    private void assertTimestampNanosKeyComparedWithMicros(String join) throws Exception {
        // Right side holds TIMESTAMP_NS while left side holds TIMESTAMP, including out-of-range
        // TIMESTAMP values (2^61, 2^60, 9999-12-31) that must not wrap to match 0, NULL, or 1816.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k TIMESTAMP, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k TIMESTAMP_NS, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                        ('2024-01-01T00:00:00.000001Z', 1, '1970-01-01T00:00:01Z'),
                        ('1969-12-31T23:59:59.999999Z', 1, '1970-01-01T00:00:03Z'),
                        (2305843009213693952::TIMESTAMP, 1, '1970-01-01T00:00:05Z'),
                        (1152921504606846976::TIMESTAMP, 1, '1970-01-01T00:00:07Z'),
                        ('9999-12-31T23:59:59.999999Z', 1, '1970-01-01T00:00:09Z'),
                        (NULL, 1, '1970-01-01T00:00:11Z'),
                        (0::TIMESTAMP, 1, '1970-01-01T00:00:13Z')
                    """);
            execute("""
                    INSERT INTO s VALUES
                        ('2024-01-01T00:00:00.000001000Z', 1, '1970-01-01T00:00:00Z'),
                        ('1969-12-31T23:59:59.999999000Z', 1, '1970-01-01T00:00:02Z'),
                        (0::TIMESTAMP_NS, 1, '1970-01-01T00:00:04Z'),
                        (NULL, 1, '1970-01-01T00:00:06Z'),
                        ((-4852116231933723624)::TIMESTAMP_NS, 1, '1970-01-01T00:00:08Z')
                    """);
            final String expected = """
                    ts\tk\tk1\tk_nanos\tts1
                    1970-01-01T00:00:01.000000Z\t2024-01-01T00:00:00.000001Z\t2024-01-01T00:00:00.000001000Z\t1704067200000001000\t1970-01-01T00:00:00.000000Z
                    1970-01-01T00:00:03.000000Z\t1969-12-31T23:59:59.999999Z\t1969-12-31T23:59:59.999999000Z\t-1000\t1970-01-01T00:00:02.000000Z
                    1970-01-01T00:00:05.000000Z\t75039-04-04T19:00:13.693952Z\t\tnull\t
                    1970-01-01T00:00:07.000000Z\t38504-08-17T21:30:06.846976Z\t\tnull\t
                    1970-01-01T00:00:09.000000Z\t9999-12-31T23:59:59.999999Z\t\tnull\t
                    1970-01-01T00:00:11.000000Z\t\t\tnull\t1970-01-01T00:00:06.000000Z
                    1970-01-01T00:00:13.000000Z\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000000Z\t0\t1970-01-01T00:00:04.000000Z
                    """;
            for (String on : new String[]{" a1 ON a1.k = a0.k", " a1 ON a1.k = a0.k AND a1.j = a0.j"}) {
                final String select = "SELECT a0.ts, a0.k, a1.k, a1.k::LONG k_nanos, a1.ts FROM m a0 " + join + " JOIN ";
                assertConvertedKeyJoin(expected, select + "s" + on, select + unionOf("s") + on);
            }
        });
    }

    private void createSelfJoinTable() throws Exception {
        execute("CREATE TABLE t (s SYMBOL, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    ('x', 1, '1970-01-01T00:00:01Z'),
                    ('é', 1, '1970-01-01T00:00:02Z'),
                    (NULL, 1, '1970-01-01T00:00:03Z'),
                    ('x', 1, '1970-01-01T00:00:04Z')
                """);
    }

    private void createStringOverVarcharTables() throws Exception {
        execute("CREATE TABLE m (k VARCHAR, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE s (k STRING, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO m VALUES
                    ('x', 1, '1970-01-01T00:00:01Z'),
                    ('é', 1, '1970-01-01T00:00:03Z'),
                    (NULL, 1, '1970-01-01T00:00:05Z'),
                    ('\uD834\uDD1E clef', 1, '1970-01-01T00:00:07Z'),
                    ('y', 1, '1970-01-01T00:00:09Z')
                """);
        execute("""
                INSERT INTO s VALUES
                    ('x', 1, '1970-01-01T00:00:00Z'),
                    ('é', 1, '1970-01-01T00:00:02Z'),
                    (NULL, 1, '1970-01-01T00:00:04Z'),
                    ('\uD834\uDD1E clef', 1, '1970-01-01T00:00:06Z'),
                    ('z', 1, '1970-01-01T00:00:08Z')
                """);
    }

    private void createTimestampOverNanosTables() throws Exception {
        execute("CREATE TABLE m (k TIMESTAMP_NS, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE s (k TIMESTAMP, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO m VALUES
                    ('2024-01-01T00:00:00.000001Z', 1, '1970-01-01T00:00:01Z'),
                    ('1969-12-31T23:59:59.999999Z', 1, '1970-01-01T00:00:03Z'),
                    ('2024-01-03T00:00:00Z', 1, '1970-01-01T00:00:05Z'),
                    (NULL, 1, '1970-01-01T00:00:07Z'),
                    ('1970-01-01T00:00:00Z', 1, '1970-01-01T00:00:09Z')
                """);
        execute("""
                INSERT INTO s VALUES
                    ('2024-01-01T00:00:00.000001Z', 1, '1970-01-01T00:00:00Z'),
                    ('1969-12-31T23:59:59.999999Z', 1, '1970-01-01T00:00:02Z'),
                    ('2024-01-04T00:00:00Z', 1, '1970-01-01T00:00:04Z'),
                    (NULL, 1, '1970-01-01T00:00:06Z')
                """);
    }
}
