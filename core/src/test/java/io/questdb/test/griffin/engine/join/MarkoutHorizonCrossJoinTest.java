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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

public class MarkoutHorizonCrossJoinTest extends AbstractCairoTest {

    @Test
    public void testAggregation() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE prices (
                        price_ts TIMESTAMP,
                        sym SYMBOL,
                        price DOUBLE)
                    TIMESTAMP(price_ts) PARTITION BY HOUR
                    """);
            execute("""
                    INSERT INTO prices VALUES
                        (0_000_000, 'AX', 2),
                        (1_100_000, 'AX', 4),
                        (3_100_000, 'AX', 8)
                    """);

            execute("""
                    CREATE TABLE orders (
                        order_ts TIMESTAMP,
                        sym SYMBOL
                    ) TIMESTAMP(order_ts)
                    """);
            execute("""
                    INSERT INTO orders VALUES
                        (0_000_000, 'AX'),
                        (1_000_000, 'AX'),
                        (2_000_000, 'AX')
                    """);

            String sql = """
                    WITH
                    offsets AS (
                        SELECT x-1 AS sec_offs, 1_000_000 * (x-1) AS usec_offs
                        FROM long_sequence(3)
                    ),
                    horizon AS (SELECT * FROM (
                        SELECT /*+ markout_horizon(orders offsets) */ sec_offs, sym, order_ts + usec_offs AS horizon_ts
                        FROM orders CROSS JOIN offsets
                        ORDER BY order_ts + usec_offs
                    ) TIMESTAMP(horizon_ts)),
                    priced_orders AS (
                        SELECT * FROM horizon l ASOF JOIN prices p ON (l.sym = p.sym)
                    )
                    SELECT sec_offs, avg(price) FROM priced_orders ORDER BY sec_offs;
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sec_offs	avg
                            0	2.6666666666666665
                            1	3.3333333333333335
                            2	5.333333333333333
                            """);
        });
    }

    @Test
    public void testDuplicateTimestampsInMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, 0::TIMESTAMP),
                        (2, 0::TIMESTAMP),
                        (3, 0::TIMESTAMP)
                    """);

            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) AS usec_offs
                        FROM long_sequence(2)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.000000Z
                            3\t1970-01-01T00:00:00.000000Z
                            1\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:01.000000Z
                            3\t1970-01-01T00:00:01.000000Z
                            """);
        });
    }

    @Test
    public void testEligibleQueriesDetected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            assertHintUsedAndResultSameAsWithoutHint("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(3)) offsets
                    ORDER BY order_ts + usec_offs
                    """);
            assertHintUsedAndResultSameAsWithoutHint("""
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """);
            assertHintUsedAndResultSameAsWithoutHint("""
                    WITH offsets AS (
                        SELECT x AS offs, 1_000_000 * (x-1) AS usec_offs FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """);
            assertHintUsedAndResultSameAsWithoutHint("""
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY usec_offs + order_ts
                    """);
        });
    }

    @Test
    public void testEmptyMasterCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            // Insert nothing

            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("id\tts\n");
        });
    }

    @Test
    public void testEmptySlaveCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, '1970-01-01T00:00:00.000000Z')");

            String sql = """
                    WITH offsets AS (SELECT x AS usec_offs FROM long_sequence(0))
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("id\tts\n");
        });
    }

    @Test
    public void testIneligibleQueriesRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE orders (
                        id INT,
                        order_ts TIMESTAMP
                    ) TIMESTAMP(order_ts)
                    """);
            execute("CREATE TABLE offsets (usec_offs LONG)");

            // rootFac is not LongSequence
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs""");

            // masterMetadata.getTimestampIndex() == -1
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM (SELECT id, '2025-01-01'::TIMESTAMP order_ts FROM orders) orders
                    CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs""");

            // no ORDER BY
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    """);

            // too much ORDER BY
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs, id""");

            // ORDER BY DESC
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs DESC""");

            // ORDER BY not an expression
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    ORDER BY usec_offs""");

            // ORDER BY expression not an addition
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    ORDER BY order_ts - usec_offs""");

            // ORDER BY addition operands not literals
            assertMarkoutHorizonJoinNotUsed("""
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT x usec_offs from long_sequence(2)) offsets
                    ORDER BY order_ts + usec_offs + 1""");
        });
    }

    @Test
    public void testLargeJoin() throws Exception {
        // This test exercises the different code paths around iterator block allocation in MarkoutHorizonRecordCursor.
        // It's set up so that first, lots of iterators are active at the same time. They also churn,
        // iterators being discarded as new ones are created. This creates a pattern where iterator blocks
        // are constantly being allocated and freed.
        //
        // Then a gap in the master table's timestamps occurs. All iterators get discarded. This triggers
        // the code path where the very last iterator block is kept around. Then it gets reused as
        // iterator blocks are needed again in the second "burst" in the master table.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders SELECT x, (x * 1_000)::TIMESTAMP FROM long_sequence(10_000)");
            execute("INSERT INTO orders SELECT x, (20_000_000 + x * 1_000)::TIMESTAMP FROM long_sequence(10_000)");

            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(5)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery("SELECT count(*) FROM (" + sql + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            100000
                            """);
        });
    }

    @Test
    public void testMasterWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:05.000000Z'),
                        (3, '1970-01-01T00:00:10.000000Z')
                    """);

            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(2)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    WHERE id != 2
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            1\t1970-01-01T00:00:01.000000Z
                            3\t1970-01-01T00:00:10.000000Z
                            3\t1970-01-01T00:00:11.000000Z
                            """);
        });
    }

    @Test
    public void testMultipleMasterRowsHighlyInterleaved() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            // Master rows close together (100ms apart)
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:00.100000Z'),
                        (3, '1970-01-01T00:00:00.200000Z')
                    """);

            // Time offsets 1 second apart. All three master rows start within the first offset interval.
            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.100000Z
                            3\t1970-01-01T00:00:00.200000Z
                            1\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:01.100000Z
                            3\t1970-01-01T00:00:01.200000Z
                            1\t1970-01-01T00:00:02.000000Z
                            2\t1970-01-01T00:00:02.100000Z
                            3\t1970-01-01T00:00:02.200000Z
                            """);
        });
    }

    @Test
    public void testMultipleMasterRowsInterleaved() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:01.000000Z'),
                        (3, '1970-01-01T00:00:02.000000Z')
                    """);

            // With 5-second offsets (0, 1, 2, 3, 4), the sequences interleave
            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(5)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            1\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:01.000000Z
                            1\t1970-01-01T00:00:02.000000Z
                            2\t1970-01-01T00:00:02.000000Z
                            3\t1970-01-01T00:00:02.000000Z
                            1\t1970-01-01T00:00:03.000000Z
                            2\t1970-01-01T00:00:03.000000Z
                            3\t1970-01-01T00:00:03.000000Z
                            1\t1970-01-01T00:00:04.000000Z
                            2\t1970-01-01T00:00:04.000000Z
                            3\t1970-01-01T00:00:04.000000Z
                            2\t1970-01-01T00:00:05.000000Z
                            3\t1970-01-01T00:00:05.000000Z
                            3\t1970-01-01T00:00:06.000000Z
                            """);
        });
    }

    @Test
    public void testMultipleMasterRowsNonOverlapping() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:01:00.000000Z'),
                        (3, '1970-01-01T00:02:00.000000Z')
                    """);

            // With 3-second offsets (0, 1, 2), the sequences don't overlap
            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            1\t1970-01-01T00:00:01.000000Z
                            1\t1970-01-01T00:00:02.000000Z
                            2\t1970-01-01T00:01:00.000000Z
                            2\t1970-01-01T00:01:01.000000Z
                            2\t1970-01-01T00:01:02.000000Z
                            3\t1970-01-01T00:02:00.000000Z
                            3\t1970-01-01T00:02:01.000000Z
                            3\t1970-01-01T00:02:02.000000Z
                            """);
        });
    }

    @Test
    public void testMultipleOrderByColumnsRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            String query = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs, id desc;
                    """;
            assertMarkoutHorizonJoinNotUsed(query);
        });
    }

    @Test
    public void testNegativeOffsets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, '1970-01-01T00:00:05.000000Z')");

            assertQuery("""
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-3) usec_offs
                        FROM long_sequence(5)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:03.000000Z
                            1\t1970-01-01T00:00:04.000000Z
                            1\t1970-01-01T00:00:05.000000Z
                            1\t1970-01-01T00:00:06.000000Z
                            1\t1970-01-01T00:00:07.000000Z
                            """);
        });
    }

    @Test
    public void testNestedHorizonOverUnorderedOffsets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:10.000000Z'),
                        (2, '1970-01-01T00:00:10.500000Z'),
                        (3, '1970-01-01T00:00:11.000000Z')
                    """);
            execute("CREATE TABLE offs (usec_offs LONG)");
            execute("INSERT INTO offs VALUES (-1_000_000), (-3_000_000), (-2_000_000)");

            final String sql = """
                    WITH h AS (
                        SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                        FROM orders CROSS JOIN (SELECT 1_000_000 * x AS usec_offs FROM long_sequence(3)) offsets
                        ORDER BY order_ts + usec_offs
                    )
                    SELECT /*+ markout_horizon(h offs) */ ts + usec_offs AS ts2
                    FROM h CROSS JOIN offs
                    ORDER BY ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertHintUsedAndResultSameAsWithoutHint(sql + "LIMIT 4");
            assertQuery(sql + "LIMIT 4")
                    .noLeakCheck()
                    .timestamp("ts2")
                    .expectSize()
                    .returns("""
                            ts2
                            1970-01-01T00:00:08.000000Z
                            1970-01-01T00:00:08.500000Z
                            1970-01-01T00:00:09.000000Z
                            1970-01-01T00:00:09.000000Z
                            """);
        });
    }

    @Test
    public void testOrderByExpressionInPlainSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE orders (
                        id INT,
                        ts TIMESTAMP,
                        other_ts TIMESTAMP
                    ) TIMESTAMP(ts)
                    """);
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:01', '1970-01-01T00:00:03'),
                        (2, '1970-01-01T00:00:02', '1970-01-01T00:00:02'),
                        (3, '1970-01-01T00:00:03', '1970-01-01T00:00:01')""");
            assertQuery("SELECT id, the_ts FROM (SELECT id, other_ts + 0 AS the_ts FROM orders ORDER BY other_ts + 0)")
                    .noLeakCheck()
                    .timestamp("the_ts")
                    .expectSize()
                    .returns("""
                            id\tthe_ts
                            3\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:02.000000Z
                            1\t1970-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testReexecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:01.000000Z')
                    """);

            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs""";

            String expected = """
                    id\tts
                    1\t1970-01-01T00:00:00.000000Z
                    1\t1970-01-01T00:00:01.000000Z
                    2\t1970-01-01T00:00:01.000000Z
                    1\t1970-01-01T00:00:02.000000Z
                    2\t1970-01-01T00:00:02.000000Z
                    2\t1970-01-01T00:00:03.000000Z
                    """;

            // Execute multiple times to test any cursor reuse
            assertQuery(sql)
                    .noLeakCheck()
                    .ddl(null)
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery(sql)
                    .noLeakCheck()
                    .ddl(null)
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery(sql)
                    .noLeakCheck()
                    .ddl(null)
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testSensorReadingInterpolation() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sensor_readings (
                        sensor_id INT,
                        temperature DOUBLE,
                        reading_ts TIMESTAMP
                    ) TIMESTAMP(reading_ts)
                    """);

            execute("""
                    INSERT INTO sensor_readings VALUES
                        (101, 20.5, '2024-01-01T00:00:00.000000Z'),
                        (102, 21.3, '2024-01-01T00:00:30.000000Z'),
                        (103, 19.8, '2024-01-01T00:01:00.000000Z')
                    """);

            // Simulate generating interpolated timestamps every 10 seconds for each reading
            String sql = """
                    WITH time_offsets AS (
                        SELECT (x-1) * 10_000_000 AS usec_offs
                        FROM long_sequence(6)
                    )
                    SELECT /*+ markout_horizon(sensor_readings time_offsets) */ sensor_id, temperature, reading_ts + usec_offs AS ts
                    FROM sensor_readings CROSS JOIN time_offsets
                    ORDER BY reading_ts + usec_offs
                    """;
            assertHintUsedAndResultSameAsWithoutHint(sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .ddl(null)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            sensor_id	temperature	ts
                            101	20.5	2024-01-01T00:00:00.000000Z
                            101	20.5	2024-01-01T00:00:10.000000Z
                            101	20.5	2024-01-01T00:00:20.000000Z
                            101	20.5	2024-01-01T00:00:30.000000Z
                            102	21.3	2024-01-01T00:00:30.000000Z
                            101	20.5	2024-01-01T00:00:40.000000Z
                            102	21.3	2024-01-01T00:00:40.000000Z
                            101	20.5	2024-01-01T00:00:50.000000Z
                            102	21.3	2024-01-01T00:00:50.000000Z
                            102	21.3	2024-01-01T00:01:00.000000Z
                            103	19.8	2024-01-01T00:01:00.000000Z
                            102	21.3	2024-01-01T00:01:10.000000Z
                            103	19.8	2024-01-01T00:01:10.000000Z
                            102	21.3	2024-01-01T00:01:20.000000Z
                            103	19.8	2024-01-01T00:01:20.000000Z
                            103	19.8	2024-01-01T00:01:30.000000Z
                            103	19.8	2024-01-01T00:01:40.000000Z
                            103	19.8	2024-01-01T00:01:50.000000Z
                            """);
        });
    }

    @Test
    public void testSingleMasterRowLargeSequence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, '1970-01-01T00:10:00.000000Z')");

            // Test the real-world markout offset sequence: 1201 offsets centered on zero
            String sql = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-601) AS usec_offs
                        FROM long_sequence(1201)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """;

            assertQuery("SELECT count(*) FROM (" + sql + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1201
                            """);

            // Verify timestamps are in sorted order
            assertQuery("SELECT /*+ markout_horizon(orders offsets) */ id, ts FROM (" + sql + ") LIMIT 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            """);

            assertQuery("SELECT /*+ markout_horizon(orders offsets) */ id, ts FROM (" + sql + ") LIMIT -1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:20:00.000000Z
                            """);
        });
    }

    @Test
    public void testSingleMasterRowSmallSequence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("INSERT INTO orders VALUES (1, '1970-01-01T00:00:00.000000Z')");

            String query = """
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) AS usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs""";

            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            1\t1970-01-01T00:00:01.000000Z
                            1\t1970-01-01T00:00:02.000000Z
                            """);

            assertHintUsedAndResultSameAsWithoutHint(query);
        });
    }

    @Test
    public void testSingleSlaveCursorRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:05.000000Z'),
                        (3, '1970-01-01T00:00:10.000000Z')
                    """);

            assertQuery("""
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(1)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:05.000000Z
                            3\t1970-01-01T00:00:10.000000Z
                            """);
        });
    }

    @Test
    public void testStreamGroupByMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tr (ts TIMESTAMP, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tr VALUES (0, 1), (500_000, 3), (1_500_000, 5), (2_000_000, 7)");
            final String expected = """
                    a\th
                    2.0\t1970-01-01T00:00:00.000000Z
                    2.0\t1970-01-01T00:00:00.250000Z
                    5.0\t1970-01-01T00:00:01.000000Z
                    5.0\t1970-01-01T00:00:01.250000Z
                    7.0\t1970-01-01T00:00:02.000000Z
                    7.0\t1970-01-01T00:00:02.250000Z
                    """;
            for (String master : new String[]{
                    "((SELECT ts, avg(px) a FROM tr SAMPLE BY 1s) TIMESTAMP(ts))",
                    "(SELECT ts, avg(px) a FROM tr SAMPLE BY 1s ORDER BY ts LIMIT 10)"
            }) {
                final String sql = "WITH offsets AS (SELECT 250_000 * (x - 1) offs FROM long_sequence(2)) "
                        + "SELECT /*+ markout_horizon(b offsets) */ a, ts + offs h FROM " + master + " b CROSS JOIN offsets ORDER BY ts + offs";
                assertHintUsedAndResultSameAsWithoutHint(sql);
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testVeryCloseTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            // Timestamps 1 microsecond apart
            execute("""
                    INSERT INTO orders VALUES
                        (1, 0),
                        (2, 1),
                        (3, 2)
                    """);

            assertQuery("""
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(2)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tts
                            1\t1970-01-01T00:00:00.000000Z
                            2\t1970-01-01T00:00:00.000001Z
                            3\t1970-01-01T00:00:00.000002Z
                            1\t1970-01-01T00:00:01.000000Z
                            2\t1970-01-01T00:00:01.000001Z
                            3\t1970-01-01T00:00:01.000002Z
                            """);
        });
    }

    @Test
    public void testWithAdditionalColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, customer STRING, amount DOUBLE, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                     (1, 'Alice', 100.50, '1970-01-01T00:00:00.000000Z'),
                     (2, 'Bob', 250.75, '1970-01-01T00:00:05.000000Z')
                    """);

            assertQuery("""
                    WITH offsets AS (
                        SELECT 1_000_000 * (x-1) usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, customer, amount, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tcustomer\tamount\tts
                            1\tAlice\t100.5\t1970-01-01T00:00:00.000000Z
                            1\tAlice\t100.5\t1970-01-01T00:00:01.000000Z
                            1\tAlice\t100.5\t1970-01-01T00:00:02.000000Z
                            2\tBob\t250.75\t1970-01-01T00:00:05.000000Z
                            2\tBob\t250.75\t1970-01-01T00:00:06.000000Z
                            2\tBob\t250.75\t1970-01-01T00:00:07.000000Z
                            """);
        });
    }

    @Test
    public void testWithSlaveColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            execute("""
                    INSERT INTO orders VALUES
                        (1, '1970-01-01T00:00:00.000000Z'),
                        (2, '1970-01-01T00:00:05.000000Z')
                    """);

            assertQuery("""
                    WITH offsets AS (
                        SELECT x-1 AS sec_offs, 1_000_000 * (x-1) AS usec_offs
                        FROM long_sequence(3)
                    )
                    SELECT /*+ markout_horizon(orders offsets) */ id, sec_offs, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN offsets
                    ORDER BY order_ts + usec_offs
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\tsec_offs\tts
                            1\t0\t1970-01-01T00:00:00.000000Z
                            1\t1\t1970-01-01T00:00:01.000000Z
                            1\t2\t1970-01-01T00:00:02.000000Z
                            2\t0\t1970-01-01T00:00:05.000000Z
                            2\t1\t1970-01-01T00:00:06.000000Z
                            2\t2\t1970-01-01T00:00:07.000000Z
                            """);
        });
    }

    private void assertHintUsedAndResultSameAsWithoutHint(String sqlWithHint) throws Exception {
        assertMarkoutHorizonJoinUsed(sqlWithHint);
        final StringSink resultWithHint = new StringSink();
        final StringSink resultWithoutHint = new StringSink();
        printSql(sqlWithHint, resultWithHint);
        printSql(sqlWithHint.replace("markout_horizon", "XXX"), resultWithoutHint);
        TestUtils.assertEquals(resultWithoutHint, resultWithHint);
    }

    private void assertMarkoutHorizonJoinNotUsed(String query) throws Exception {
        assertMarkoutHorizonJoinUsage(query, false);
    }

    private void assertMarkoutHorizonJoinUsage(String query, boolean expectUsage) throws Exception {
        // Get the execution plan
        try (RecordCursorFactory factory = select("EXPLAIN " + query)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                // Convert cursor to string
                sink.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                // Check that it contains our optimization
                if (expectUsage) {
                    TestUtils.assertContains(sink, "Markout Horizon Join");
                } else {
                    TestUtils.assertNotContains(sink, "Markout Horizon Join");
                }
            }
        }
    }

    private void assertMarkoutHorizonJoinUsed(String query) throws Exception {
        assertMarkoutHorizonJoinUsage(query, true);
    }
}
