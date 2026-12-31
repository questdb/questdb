/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tests covering posting-index single-row last-cursor reads and {@code LatestOn} direct listed-order
 * execution across index encodings, multi-partition spans, partial/missing/null keys, predicates,
 * column tops, concurrent drivers, and repeated executions across DDL/DML.
 */
public class LatestOnDirectListedTest extends AbstractCairoTest {

    @Test
    public void testCoveringPostingEncodingsAndMultiPartitionDirectListed() throws Exception {
        for (String indexType : new String[]{"POSTING", "POSTING_DELTA", "POSTING_EF"}) {
            assertMemoryLeak(() -> {
                execute("DROP TABLE IF EXISTS t");
                execute("CREATE TABLE t ("
                        + "ts TIMESTAMP, "
                        + "sym SYMBOL CAPACITY 256 INDEX TYPE " + indexType + " INCLUDE (price, qty, ts, tag, flag, b, sh, u), "
                        + "price DOUBLE, "
                        + "qty LONG, "
                        + "id INT, "
                        + "tag VARCHAR, "
                        + "flag BOOLEAN, "
                        + "b BYTE, "
                        + "sh SHORT, "
                        + "u UUID"
                        + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

                // Partition 0 (day 1): keys s0..s19 with multiple rows each (exercises multi-element blocks)
                // plus unique single-row keys solo0..solo3 (exercises bitWidth=0 delta blocks) and NULL sym.
                execute("""
                        INSERT INTO t
                        SELECT
                            ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP,
                            CASE
                                WHEN x = 5 THEN NULL
                                WHEN x BETWEEN 10 AND 13 THEN 'solo' || (x - 10)
                                ELSE 's' || (x % 20)
                            END,
                            (x % 500) * 1.25,
                            x * 10L,
                            x::INT,
                            'tag_' || (x % 37),
                            (x % 2) = 0,
                            (x % 127)::BYTE,
                            (x % 30_000)::SHORT,
                            rnd_uuid4()
                        FROM long_sequence(1_200)
                        """);
                // Partition 1 (day 2): only a subset of keys (s0..s9) appear, forcing multi-partition merge.
                execute("""
                        INSERT INTO t
                        SELECT
                            ('2024-01-02'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP,
                            's' || (x % 10),
                            (x % 200) * 2.5,
                            x * 100L,
                            (10_000 + x)::INT,
                            'p2_' || (x % 17),
                            (x % 3) = 0,
                            (x % 100)::BYTE,
                            (x % 1_000)::SHORT,
                            rnd_uuid4()
                        FROM long_sequence(250)
                        """);
                // Partition 2 (day 3): single row for s17 alone (mirrors cov.sql partition 10).
                execute("INSERT INTO t VALUES ('2024-01-03T00:00:00.000000Z', 's17', 999.5, 777_777L, 99_999, 'p3_only', true, 7, 77, '11111111-2222-3333-4444-555555555555')");

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    assertAllCoveringQueries(compiler, sqlExecutionContext);
                }
            });
        }
    }

    @Test
    public void testDirectListedParallelDriversAndSmallDataShared() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("direct-listed", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t ("
                    + "ts TIMESTAMP, "
                    + "sym SYMBOL CAPACITY 256 INDEX TYPE POSTING_DELTA INCLUDE (price, qty, ts), "
                    + "price DOUBLE, "
                    + "qty LONG, "
                    + "id INT"
                    + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            // 6 partitions so parallel drivers claim different partitions concurrently and test
            // directWinToken ordering (newer partition must always beat older partition).
            for (int day = 1; day <= 6; day++) {
                final int mod = day == 6 ? 3 : (day == 5 ? 11 : 40);
                engine.execute("INSERT INTO t "
                        + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + x * 100_000L)::TIMESTAMP, "
                        + "'s' || ((x + " + (day * 7) + ") % " + mod + "), "
                        + "(" + day + " * 1000.0 + x), "
                        + "(x + " + (day * 100_000L) + "), "
                        + "(x::INT + " + (day * 10_000) + ") "
                        + "FROM long_sequence(500)", context);
            }
            // Also insert NULL rows in an early partition.
            engine.execute("INSERT INTO t VALUES ('2024-01-07T00:00:00.000000Z', 's39', 7777.0, 7777L, 7777)", context);

            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final List<ParallelRow> rows = buildParallelRows();
                final List<String> in35Keys = new ArrayList<>();
                final StringBuilder in35 = new StringBuilder();
                for (int i = 34; i >= 0; i--) {
                    if (in35.length() > 0) {
                        in35.append(", ");
                    }
                    final String key = "s" + i;
                    in35Keys.add(key);
                    in35.append('\'').append(key).append('\'');
                }
                final String[][] queryExpectations = {
                        {
                                "SELECT sym, ts, price, qty FROM t WHERE sym IN ('s0') LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, List.of("s0"), Double.NEGATIVE_INFINITY, true, false, false),
                        },
                        {
                                "SELECT sym, ts, price, qty FROM t WHERE sym = 's39' LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, List.of("s39"), Double.NEGATIVE_INFINITY, true, false, false),
                        },
                        {
                                "SELECT sym, ts, price, qty FROM t WHERE sym IN (" + in35 + ") LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, in35Keys, Double.NEGATIVE_INFINITY, true, false, false),
                        },
                        {
                                "SELECT sym, ts, price, qty FROM t WHERE sym IN ('s39', 's0', 'missing1', 's17', 's39', 'missing2', 's5') LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, List.of("s39", "s0", "missing1", "s17", "s39", "missing2", "s5"), Double.NEGATIVE_INFINITY, true, false, false),
                        },
                        {
                                "SELECT price FROM t WHERE sym IN (" + in35 + ") LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, in35Keys, Double.NEGATIVE_INFINITY, true, true, false),
                        },
                        {
                                "SELECT sym, ts, price, qty FROM t WHERE sym IN ('s0', 's1', 's2', 's3', 's39') AND price > 2500.0 LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, List.of("s0", "s1", "s2", "s3", "s39"), 2500.0, true, false, false),
                        },
                        {
                                "SELECT sym, id FROM t WHERE sym IN (" + in35 + ") LATEST ON ts PARTITION BY sym",
                                expectedParallel(rows, in35Keys, Double.NEGATIVE_INFINITY, false, false, true),
                        },
                };
                for (String[] qe : queryExpectations) {
                    assertBatchMatchesExpected(compiler, context, qe[0], qe[1]);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDirectListedColumnTopNullKeyEmptyTableAndFactoryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t ("
                    + "ts TIMESTAMP, "
                    + "sym SYMBOL CAPACITY 64 INDEX TYPE POSTING INCLUDE (price, ts), "
                    + "price DOUBLE"
                    + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // Empty table: must return 0 rows cleanly.
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, price FROM t WHERE sym IN ('s0', 's1') LATEST ON ts PARTITION BY sym",
                        "sym\tts\tprice\n");
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, price FROM t WHERE sym = 's0' LATEST ON ts PARTITION BY sym",
                        "sym\tts\tprice\n");

                // Populate partition 1, then add a new column so partition 1 has columnTop / LAYOUT_ABSENT.
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-01T01:00:00.000000Z', 's0', 10.0),
                            ('2024-01-01T02:00:00.000000Z', 's1', 20.0),
                            ('2024-01-01T03:00:00.000000Z', NULL, 30.0)
                        """);
                execute("ALTER TABLE t ADD COLUMN extra LONG");
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-02T01:00:00.000000Z', 's0', 100.0, 42L),
                            ('2024-01-02T02:00:00.000000Z', 's2', 200.0, 99L)
                        """);

                // Reuse the same compiled factory across inserts and truncate, including selecting
                // the newly added `extra` column (exercises `directSrcAbsent` across old partitions).
                // Selecting non-covered `extra` orders winners by timestamp ascending.
                final String reusedSql = "SELECT sym, ts, price, extra FROM t WHERE sym IN ('s2', 's0', 's1', 'absent') LATEST ON ts PARTITION BY sym";
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(reusedSql, sqlExecutionContext).getRecordCursorFactory()) {
                    assertFactoryMatchesExpected(factory, reusedSql, """
                            sym\tts\tprice\textra
                            s1\t2024-01-01T02:00:00.000000Z\t20.0\tnull
                            s0\t2024-01-02T01:00:00.000000Z\t100.0\t42
                            s2\t2024-01-02T02:00:00.000000Z\t200.0\t99
                            """, sqlExecutionContext);

                    // Insert a newer partition updating s1 and introducing s3.
                    execute("""
                            INSERT INTO t VALUES
                                ('2024-01-03T01:00:00.000000Z', 's1', 999.0, 123L),
                                ('2024-01-03T02:00:00.000000Z', 's3', 888.0, 456L)
                            """);
                    assertFactoryMatchesExpected(factory, reusedSql, """
                            sym\tts\tprice\textra
                            s0\t2024-01-02T01:00:00.000000Z\t100.0\t42
                            s2\t2024-01-02T02:00:00.000000Z\t200.0\t99
                            s1\t2024-01-03T01:00:00.000000Z\t999.0\t123
                            """, sqlExecutionContext);

                    // Truncate table and re-execute the same factory: must return 0 rows.
                    execute("TRUNCATE TABLE t");
                    assertFactoryMatchesExpected(factory, reusedSql, "sym\tts\tprice\textra\n", sqlExecutionContext);

                    // Re-insert data and re-execute again.
                    execute("INSERT INTO t VALUES ('2024-01-04T01:00:00.000000Z', 's0', 55.5, 7L)");
                    assertFactoryMatchesExpected(factory, reusedSql, """
                            sym\tts\tprice\textra
                            s0\t2024-01-04T01:00:00.000000Z\t55.5\t7
                            """, sqlExecutionContext);
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }

                // Test NULL key + columnTop table (added indexed symbol column after data exists).
                // With NULL in the IN list and a columnTop partition, requiresNullKeyBackup clears listedOrder
                // so winners emit in timestamp ascending order.
                execute("CREATE TABLE t_top (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t_top VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T01:00:00.000000Z', 2)");
                execute("ALTER TABLE t_top ADD COLUMN sym SYMBOL CAPACITY 32");
                execute("ALTER TABLE t_top ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (v, ts)");
                execute("INSERT INTO t_top VALUES ('2024-01-02T00:00:00.000000Z', 3, 'a'), ('2024-01-02T01:00:00.000000Z', 4, 'b')");
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, v FROM t_top WHERE sym IN ('a', NULL, 'b') LATEST ON ts PARTITION BY sym",
                        """
                                sym\tts\tv
                                \t2024-01-01T01:00:00.000000Z\t2
                                a\t2024-01-02T00:00:00.000000Z\t3
                                b\t2024-01-02T01:00:00.000000Z\t4
                                """);
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, v FROM t_top WHERE sym IN ('a', 'b') LATEST ON ts PARTITION BY sym",
                        """
                                sym\tts\tv
                                a\t2024-01-02T00:00:00.000000Z\t3
                                b\t2024-01-02T01:00:00.000000Z\t4
                                """);
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, v FROM t_top WHERE sym IS NULL LATEST ON ts PARTITION BY sym",
                        """
                                sym\tts\tv
                                \t2024-01-01T01:00:00.000000Z\t2
                                """);
            }
        });
    }

    /**
     * Covers {@code BatchDelivery} ({@code consumerResidual != null} with non-deterministic filter
     * over multi-partition parallel pool) so {@code CoveredIndexRows} / {@code LatestSelection}
     * never corrupts buffered {@code BatchLease}s or violates morsel row ordering.
     */
    @Test
    public void testCoveredLatestWithBatchDeliveryResidualFilterParallel() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covered-delivery", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t_deliv (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 256 INDEX TYPE POSTING_DELTA INCLUDE (price, qty, ts),
                        price DOUBLE,
                        qty LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            for (int day = 1; day <= 8; day++) {
                engine.execute("INSERT INTO t_deliv "
                        + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + x * 10_000L)::TIMESTAMP, "
                        + "'s' || ((x + " + (day * 3) + ") % 45), "
                        + "(" + day + " * 100.0 + x), "
                        + "(x + " + (day * 1_000L) + ") "
                        + "FROM long_sequence(200)", context);
            }
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final List<String> in30Keys = new ArrayList<>();
                final StringBuilder in30 = new StringBuilder();
                for (int i = 29; i >= 0; i--) {
                    if (in30.length() > 0) {
                        in30.append(", ");
                    }
                    final String key = "s" + i;
                    in30Keys.add(key);
                    in30.append('\'').append(key).append('\'');
                }
                final Map<String, DelivRow> latestByKey = buildDelivLatest();
                final String expectedListed = formatDeliv(latestByKey, in30Keys, true, false);
                final List<String> sortedKeys = new ArrayList<>(in30Keys);
                sortedKeys.sort(Comparator.naturalOrder());
                final String expectedSorted = formatDeliv(latestByKey, sortedKeys, false, true);
                // Non-deterministic consumer residual (rnd_double() >= 0.0 is always true, cannot push
                // into BatchLatestPredicate) and arithmetic residual force multi-batch delivery across partitions.
                assertBatchMatchesExpected(compiler, context,
                        "SELECT sym, ts, price, qty FROM t_deliv WHERE sym IN (" + in30 + ") AND rnd_double() >= 0.0 LATEST ON ts PARTITION BY sym",
                        expectedListed);
                assertBatchMatchesExpected(compiler, context,
                        "SELECT sym, ts, price, qty FROM t_deliv WHERE sym IN (" + in30 + ") AND price + 0.0 >= 0.0 LATEST ON ts PARTITION BY sym",
                        expectedListed);
                assertBatchMatchesExpected(compiler, context,
                        "SELECT sym, ts, price FROM (SELECT sym, ts, price, qty FROM t_deliv WHERE sym IN (" + in30 + ") LATEST ON ts PARTITION BY sym) WHERE rnd_double() >= 0.0 ORDER BY sym",
                        expectedSorted);
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    /**
     * Covers WAL tables, multi-gen sparse + dense posting indexes with O3 inserts, > 1024 listed keys,
     * all fixed column types (FLOAT, CHAR, IPv4, LONG256, GEOHASH, DECIMAL*, TIMESTAMP_NS), and
     * prepared-statement bind reuse switching between directListed and native LatestOn.
     */
    @Test
    public void testWalMultiGenO3ManyListedKeysAllFixedTypesAndPreparedSwitch() throws Exception {
        assertMemoryLeak(() -> {
            // 1. WAL + O3 inserts producing multi-gen sparse/dense posting index.
            execute("""
                    CREATE TABLE t_wal (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 256 INDEX TYPE POSTING_DELTA INCLUDE (price, ts),
                        price DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("INSERT INTO t_wal SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 's' || (x % 30), x * 1.0 FROM long_sequence(150)");
            drainWalQueue();
            // O3 insert into partition 1 + new partition 2 creating multiple posting generations.
            execute("INSERT INTO t_wal SELECT ('2024-01-01T00:05:00'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 's' || (x % 15), 5000.0 + x FROM long_sequence(40)");
            execute("INSERT INTO t_wal SELECT ('2024-01-02'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, 's' || (x % 10), 9000.0 + x FROM long_sequence(60)");
            drainWalQueue();
            execute("INSERT INTO t_wal VALUES ('2024-01-01T23:59:00.000000Z', 's25', 12345.5), ('2024-01-02T23:59:00.000000Z', 's9', 54321.5)");
            drainWalQueue();

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, price FROM t_wal WHERE sym IN ('s25', 's9', 's0', 's14', 's29', 'absent') LATEST ON ts PARTITION BY sym",
                        """
                                sym\tts\tprice
                                s25\t2024-01-01T23:59:00.000000Z\t12345.5
                                s9\t2024-01-02T23:59:00.000000Z\t54321.5
                                s0\t2024-01-02T01:00:00.000000Z\t9060.0
                                s14\t2024-01-01T02:14:00.000000Z\t134.0
                                s29\t2024-01-01T02:29:00.000000Z\t149.0
                                """);
                // NULL in IN list when table has !containsNullValue() (exercises directExpected early stop).
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, price FROM t_wal WHERE sym IN ('s25', NULL, 's9', 's0') LATEST ON ts PARTITION BY sym",
                        """
                                sym\tts\tprice
                                s25\t2024-01-01T23:59:00.000000Z\t12345.5
                                s9\t2024-01-02T23:59:00.000000Z\t54321.5
                                s0\t2024-01-02T01:00:00.000000Z\t9060.0
                                """);

                // 2. > 1024 listed keys (exceeds BATCH_ROW_COUNT / directListed cap, falls back to native LatestOn).
                execute("""
                        CREATE TABLE t_many (
                            ts TIMESTAMP,
                            sym SYMBOL CAPACITY 2048 INDEX TYPE POSTING_DELTA INCLUDE (v, ts),
                            v LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("""
                        INSERT INTO t_many
                        SELECT ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP, 'k' || (x % 1_200), x
                        FROM long_sequence(3_000)
                        """);
                final StringBuilder in1100 = new StringBuilder();
                final StringSink expectedMany = new StringSink();
                expectedMany.put("sym\tts\tv\n");
                final long day1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                for (int i = 0; i < 1_100; i++) {
                    if (i > 0) {
                        in1100.append(", ");
                    }
                    in1100.append("'k").append(i).append("'");
                    final int maxX = i == 0 ? 2_400 : (i <= 600 ? 2_400 + i : 1_200 + i);
                    expectedMany.put('k').put(i).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(expectedMany, day1 + maxX * 1_000L);
                    expectedMany.put('\t').put(maxX).put('\n');
                }
                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, v FROM t_many WHERE sym IN (" + in1100 + ") LATEST ON ts PARTITION BY sym",
                        expectedMany.toString());

                // 3. All fixed column types covered by posting index.
                execute("""
                        CREATE TABLE t_types (
                            ts TIMESTAMP_NS,
                            sym SYMBOL CAPACITY 64 INDEX TYPE POSTING INCLUDE (ts, f, ch, ip, l256, g1, g2, g4, g8, d8, d16, d32, d64, d128, d256),
                            f FLOAT,
                            ch CHAR,
                            ip IPv4,
                            l256 LONG256,
                            g1 GEOHASH(6b),
                            g2 GEOHASH(12b),
                            g4 GEOHASH(24b),
                            g8 GEOHASH(48b),
                            d8 DECIMAL(2, 1),
                            d16 DECIMAL(4, 2),
                            d32 DECIMAL(9, 2),
                            d64 DECIMAL(18, 4),
                            d128 DECIMAL(38, 6),
                            d256 DECIMAL(60, 6)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("""
                        INSERT INTO t_types VALUES
                            ('2024-01-01T00:00:00.000000001Z', 'a', 1.5f, 'A', '10.0.0.1'::IPv4, '0x01'::LONG256, #u0, #u09, #u09tu, #u09tunq000, 1.2m, 12.34m, 12345.67m, 123456789.1234m, 123456789012345678.123456m, 1234567890123456789012345678.123456m),
                            ('2024-01-01T01:00:00.000000002Z', 'b', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                            ('2024-01-02T00:00:00.000000003Z', 'a', 9.25f, 'Z', '192.168.1.2'::IPv4, '0x123456789abcdef0123456789abcdef'::LONG256, #ez, #ezs, #ezs42, #ezs42e44yx, 9.8m, 98.76m, 98765.43m, 987654321.9876m, 987654321098765432.654321m, 9876543210987654321098765432.654321m),
                            ('2024-01-02T01:00:00.000000004Z', 'c', -0.0f, 'c', '127.0.0.1'::IPv4, '0xff'::LONG256, #sp, #sp0, #sp052, #sp052w92p1, -2.5m, -45.67m, -100.01m, -555.5555m, -777.777777m, -999.999999m)
                        """);
                final StringSink expectedTypes = new StringSink();
                expectedTypes.put("sym\tts\tf\tch\tip\tl256\tg1\tg2\tg4\tg8\td8\td16\td32\td64\td128\td256\n");
                // Row 'c'
                expectedTypes.put("c\t2024-01-02T01:00:00.000000004Z\t").put(-0.0f)
                        .put("\tc\t127.0.0.1\t0xff\t");
                appendGeoBits(expectedTypes, "sp", 6);
                expectedTypes.put('\t');
                appendGeoBits(expectedTypes, "sp0", 12);
                expectedTypes.put('\t');
                appendGeoBits(expectedTypes, "sp052", 24);
                expectedTypes.put('\t');
                appendGeoBits(expectedTypes, "sp052w92p1", 48);
                expectedTypes.put("\t-2.5\t-45.67\t-100.01\t-555.5555\t-777.777777\t-999.999999\n");
                // Row 'a' (day 2): odd-length 31-hex-digit LONG256 literal parses as NULL_LONG256 ("")
                expectedTypes.put("a\t2024-01-02T00:00:00.000000003Z\t").put(9.25f)
                        .put("\tZ\t192.168.1.2\t\t");
                appendGeoBits(expectedTypes, "ez", 6);
                expectedTypes.put('\t');
                appendGeoBits(expectedTypes, "ezs", 12);
                expectedTypes.put('\t');
                appendGeoBits(expectedTypes, "ezs42", 24);
                expectedTypes.put('\t');
                appendGeoBits(expectedTypes, "ezs42e44yx", 48);
                expectedTypes.put("\t9.8\t98.76\t98765.43\t987654321.9876\t987654321098765432.654321\t9876543210987654321098765432.654321\n");
                // Row 'b' (all NULLs after ts)
                expectedTypes.put("b\t2024-01-01T01:00:00.000000002Z\tnull\t\t\t\t\t\t\t\t\t\t\t\t\t\n");

                assertBatchMatchesExpected(compiler, sqlExecutionContext,
                        "SELECT sym, ts, f, ch, ip, l256, g1, g2, g4, g8, d8, d16, d32, d64, d128, d256 FROM t_types WHERE sym IN ('c', 'a', 'b', 'missing') LATEST ON ts PARTITION BY sym",
                        expectedTypes.toString());

                // 4. Prepared-statement bind variable reuse switching between directListed (1 key) and
                //    non-existent / NULL / multiple runs on the same compiled factory.
                final String prepSql = "SELECT sym, ts, price FROM t_wal WHERE sym = $1 LATEST ON ts PARTITION BY sym";
                sqlExecutionContext.getBindVariableService().clear();
                sqlExecutionContext.getBindVariableService().setStr(0, "s9");
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(prepSql, sqlExecutionContext).getRecordCursorFactory()) {
                    final String[][] bindExpectations = {
                            {"s9", "sym\tts\tprice\ns9\t2024-01-02T23:59:00.000000Z\t54321.5\n"},
                            {"missing_sym", "sym\tts\tprice\n"},
                            {null, "sym\tts\tprice\n"},
                            {"s25", "sym\tts\tprice\ns25\t2024-01-01T23:59:00.000000Z\t12345.5\n"},
                            {"s0", "sym\tts\tprice\ns0\t2024-01-02T01:00:00.000000Z\t9060.0\n"},
                            {"s9", "sym\tts\tprice\ns9\t2024-01-02T23:59:00.000000Z\t54321.5\n"},
                    };
                    for (String[] be : bindExpectations) {
                        sqlExecutionContext.getBindVariableService().setStr(0, be[0]);
                        assertFactoryMatchesExpected(factory, prepSql, be[1], sqlExecutionContext);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
            }
        });
    }

    private static void appendGeoBits(StringSink sink, String hash, int bits) throws Exception {
        final long val = GeoHashes.fromStringTruncatingNl(hash, 0, hash.length(), bits);
        GeoHashes.appendBinaryStringUnsafe(val, bits, sink);
    }

    private static void assertAllCoveringQueries(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final Map<Integer, String> uuidsById = readUuidsById(compiler, context, "11, 1195, 10242, 99999");
        Assert.assertEquals("11111111-2222-3333-4444-555555555555", uuidsById.get(99_999));
        final List<CoverRow> rows = buildCoverRows(uuidsById);
        final long tsDay1Start = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long tsDay2H1 = MicrosFormatUtils.parseTimestamp("2024-01-02T01:00:00.000000Z");
        final long tsDay1H2 = MicrosFormatUtils.parseTimestamp("2024-01-01T02:00:00.000000Z");

        final String[][] queryExpectations = {
                // Single key (= and IN 1)
                {"SELECT sym, ts, price, qty FROM t WHERE sym = 's0' LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s0"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('s0') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s0"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('solo2') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("solo2"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('missing') LATEST ON ts PARTITION BY sym",
                        "sym\tts\tprice\tqty\n"},
                // Multi-partition listed order, partial keys, duplicates, non-existent keys
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('s17', 's0', 's19', 'solo0', 's5') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s17", "s0", "s19", "solo0", "s5"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('s19', 'missing1', 's17', 's19', 'solo3', 'missing2', 's0') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s19", "missing1", "s17", "s19", "solo3", "missing2", "s0"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('none1', 'none2', 'none3') LATEST ON ts PARTITION BY sym",
                        "sym\tts\tprice\tqty\n"},
                // NULL in IN list
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('s17', NULL, 's0', 'solo1') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, asListWithNull("s17", null, "s0", "solo1"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IS NULL LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, asListWithNull((String) null), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                // All fixed cover column widths (1, 2, 4, 8, 16 bytes)
                {"SELECT sym, ts, price, qty, flag, b, sh, u FROM t WHERE sym IN ('s17', 's2', 'solo1', 's15') LATEST ON ts PARTITION BY sym",
                        formatCoverAllFixed(latestCover(rows, List.of("s17", "s2", "solo1", "s15"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                // Var-width cover column (falls back from directListed, exercises single-row var-width sidecar read)
                {"SELECT sym, ts, tag, price FROM t WHERE sym IN ('s17', 's0', 'solo2', 's19') LATEST ON ts PARTITION BY sym",
                        formatCoverTag(latestCover(rows, List.of("s17", "s0", "solo2", "s19"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                // Projection above LatestOn
                {"SELECT price FROM t WHERE sym IN ('s17', 's0', 's19', 's5') LATEST ON ts PARTITION BY sym",
                        formatCoverPrice(latestCover(rows, List.of("s17", "s0", "s19", "s5"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"SELECT price + qty AS total FROM t WHERE sym IN ('s17', 's0', 's19', 's5') LATEST ON ts PARTITION BY sym",
                        formatCoverTotal(latestCover(rows, List.of("s17", "s0", "s19", "s5"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                // Clipped timestamp interval (exercises maxValue clipping on last cursor)
                {"SELECT sym, ts, price, qty FROM t WHERE ts BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-02T01:00:00Z' AND sym IN ('s17', 's0', 's19', 'solo0') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s17", "s0", "s19", "solo0"), tsDay1Start, tsDay2H1, Double.POSITIVE_INFINITY, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE ts < '2024-01-01T02:00:00Z' AND sym IN ('s0', 's1', 'solo0') LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s0", "s1", "solo0"), Long.MIN_VALUE, tsDay1H2 - 1L, Double.POSITIVE_INFINITY, true))},
                // Residual predicate (BatchLatestPredicate)
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('s17', 's0', 's19', 's5') AND price < 200.0 LATEST ON ts PARTITION BY sym",
                        formatCoverBasic(latestCover(rows, List.of("s17", "s0", "s19", "s5"), Long.MIN_VALUE, Long.MAX_VALUE, 200.0, true))},
                {"SELECT sym, ts, price, qty FROM t WHERE sym IN ('s17', 's0') AND price < -1.0 LATEST ON ts PARTITION BY sym",
                        "sym\tts\tprice\tqty\n"},
                // Non-covering column alongside covering keys (orders winners by timestamp ascending)
                {"SELECT sym, id FROM t WHERE sym IN ('s17', 's0', 's19', 'solo0') LATEST ON ts PARTITION BY sym",
                        formatCoverSymId(latestCover(rows, List.of("s17", "s0", "s19", "solo0"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, false))},
                // SQL contexts: ORDER BY, LIMIT, CTE, subquery
                {"SELECT sym, price FROM (SELECT sym, ts, price, qty FROM t WHERE sym IN ('s17', 's0', 's19', 's5') LATEST ON ts PARTITION BY sym) ORDER BY price DESC LIMIT 3",
                        formatCoverOrderPriceDescLimit3(latestCover(rows, List.of("s17", "s0", "s19", "s5"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
                {"WITH latest AS (SELECT sym, ts, price, qty FROM t WHERE sym IN ('s17', 's0', 's19', 'solo0') LATEST ON ts PARTITION BY sym) SELECT sym, price FROM latest WHERE price > 100 ORDER BY sym",
                        formatCoverPriceGt100OrderSym(latestCover(rows, List.of("s17", "s0", "s19", "solo0"), Long.MIN_VALUE, Long.MAX_VALUE, Double.POSITIVE_INFINITY, true))},
        };
        for (String[] qe : queryExpectations) {
            assertBatchMatchesExpected(compiler, context, qe[0], qe[1]);
        }
    }

    private static List<String> asListWithNull(String... values) {
        final List<String> list = new ArrayList<>(values.length);
        for (String v : values) {
            list.add(v);
        }
        return list;
    }

    private static void assertBatchMatchesExpected(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink actual = new StringSink();
            // Run twice on the same compiled factory to verify KeptBlock/directSlab reuse.
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    actual.clear();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        printCursor(cursor, factory.getMetadata(), actual);
                    }
                    Assert.assertEquals("Mismatch on pass " + pass + " for: " + sql, expected, actual.toString());
                }
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertFactoryMatchesExpected(RecordCursorFactory batchFactory, String sql, String expected, SqlExecutionContext context) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink actual = new StringSink();
            try (RecordCursor cursor = batchFactory.getCursor(context)) {
                printCursor(cursor, batchFactory.getMetadata(), actual);
            }
            Assert.assertEquals("Mismatch for reused factory: " + sql, expected, actual.toString());
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static List<CoverRow> buildCoverRows(Map<Integer, String> uuidsById) throws Exception {
        final List<CoverRow> rows = new ArrayList<>(1_451);
        final long day1 = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long day2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
        final long day3 = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
        for (int x = 1; x <= 1_200; x++) {
            final String sym;
            if (x == 5) {
                sym = null;
            } else if (x >= 10 && x <= 13) {
                sym = "solo" + (x - 10);
            } else {
                sym = "s" + (x % 20);
            }
            rows.add(new CoverRow(
                    day1 + x * 60_000_000L,
                    sym,
                    (x % 500) * 1.25,
                    x * 10L,
                    x,
                    "tag_" + (x % 37),
                    (x % 2) == 0,
                    (byte) (x % 127),
                    (short) (x % 30_000),
                    uuidsById.get(x)
            ));
        }
        for (int x = 1; x <= 250; x++) {
            final int id = 10_000 + x;
            rows.add(new CoverRow(
                    day2 + x * 60_000_000L,
                    "s" + (x % 10),
                    (x % 200) * 2.5,
                    x * 100L,
                    id,
                    "p2_" + (x % 17),
                    (x % 3) == 0,
                    (byte) (x % 100),
                    (short) (x % 1_000),
                    uuidsById.get(id)
            ));
        }
        rows.add(new CoverRow(day3, "s17", 999.5, 777_777L, 99_999, "p3_only", true, (byte) 7, (short) 77, "11111111-2222-3333-4444-555555555555"));
        return rows;
    }

    private static Map<String, DelivRow> buildDelivLatest() throws Exception {
        final Map<String, DelivRow> latest = new HashMap<>();
        for (int day = 1; day <= 8; day++) {
            final long dayTs = MicrosFormatUtils.parseTimestamp("2024-01-0" + day + "T00:00:00.000000Z");
            for (int x = 1; x <= 200; x++) {
                final String sym = "s" + ((x + day * 3) % 45);
                latest.put(sym, new DelivRow(sym, dayTs + x * 10_000L, day * 100.0 + x, x + day * 1_000L));
            }
        }
        return latest;
    }

    private static List<ParallelRow> buildParallelRows() throws Exception {
        final List<ParallelRow> rows = new ArrayList<>(3_001);
        for (int day = 1; day <= 6; day++) {
            final long dayTs = MicrosFormatUtils.parseTimestamp("2024-01-0" + day + "T00:00:00.000000Z");
            final int mod = day == 6 ? 3 : (day == 5 ? 11 : 40);
            for (int x = 1; x <= 500; x++) {
                rows.add(new ParallelRow(
                        dayTs + x * 100_000L,
                        "s" + ((x + day * 7) % mod),
                        day * 1000.0 + x,
                        x + day * 100_000L,
                        x + day * 10_000
                ));
            }
        }
        rows.add(new ParallelRow(MicrosFormatUtils.parseTimestamp("2024-01-07T00:00:00.000000Z"), "s39", 7777.0, 7777L, 7777));
        return rows;
    }

    private static String expectedParallel(
            List<ParallelRow> rows,
            List<String> keys,
            double minPriceExclusive,
            boolean isListedOrder,
            boolean isPriceOnly,
            boolean isSymIdOnly
    ) {
        final Map<String, ParallelRow> latest = new HashMap<>();
        for (ParallelRow r : rows) {
            if (r.price > minPriceExclusive) {
                latest.put(r.sym, r);
            }
        }
        final List<ParallelRow> winners = new ArrayList<>();
        final Map<String, Boolean> seen = new LinkedHashMap<>();
        for (String key : keys) {
            if (seen.putIfAbsent(key, Boolean.TRUE) == null) {
                final ParallelRow w = latest.get(key);
                if (w != null) {
                    winners.add(w);
                }
            }
        }
        if (!isListedOrder) {
            winners.sort(Comparator.comparingLong(r -> r.ts));
        }
        final StringSink sink = new StringSink();
        if (isPriceOnly) {
            sink.put("price\n");
            for (ParallelRow w : winners) {
                sink.put(w.price).put('\n');
            }
        } else if (isSymIdOnly) {
            sink.put("sym\tid\n");
            for (ParallelRow w : winners) {
                sink.put(w.sym).put('\t').put(w.id).put('\n');
            }
        } else {
            sink.put("sym\tts\tprice\tqty\n");
            for (ParallelRow w : winners) {
                sink.put(w.sym).put('\t');
                MicrosTimestampDriver.INSTANCE.append(sink, w.ts);
                sink.put('\t').put(w.price).put('\t').put(w.qty).put('\n');
            }
        }
        return sink.toString();
    }

    private static String formatCoverAllFixed(List<CoverRow> winners) {
        final StringSink sink = new StringSink();
        sink.put("sym\tts\tprice\tqty\tflag\tb\tsh\tu\n");
        for (CoverRow w : winners) {
            sink.put(w.sym == null ? "" : w.sym).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, w.ts);
            sink.put('\t').put(w.price).put('\t').put(w.qty).put('\t')
                    .put(w.flag).put('\t').put(w.b).put('\t').put(w.sh).put('\t')
                    .put(w.u == null ? "" : w.u).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverBasic(List<CoverRow> winners) {
        final StringSink sink = new StringSink();
        sink.put("sym\tts\tprice\tqty\n");
        for (CoverRow w : winners) {
            sink.put(w.sym == null ? "" : w.sym).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, w.ts);
            sink.put('\t').put(w.price).put('\t').put(w.qty).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverOrderPriceDescLimit3(List<CoverRow> winners) {
        final List<CoverRow> sorted = new ArrayList<>(winners);
        sorted.sort((a, b) -> Double.compare(b.price, a.price));
        final StringSink sink = new StringSink();
        sink.put("sym\tprice\n");
        for (int i = 0, n = Math.min(3, sorted.size()); i < n; i++) {
            final CoverRow w = sorted.get(i);
            sink.put(w.sym).put('\t').put(w.price).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverPrice(List<CoverRow> winners) {
        final StringSink sink = new StringSink();
        sink.put("price\n");
        for (CoverRow w : winners) {
            sink.put(w.price).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverPriceGt100OrderSym(List<CoverRow> winners) {
        final List<CoverRow> filtered = new ArrayList<>();
        for (CoverRow w : winners) {
            if (w.price > 100.0) {
                filtered.add(w);
            }
        }
        filtered.sort(Comparator.comparing(r -> r.sym));
        final StringSink sink = new StringSink();
        sink.put("sym\tprice\n");
        for (CoverRow w : filtered) {
            sink.put(w.sym).put('\t').put(w.price).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverSymId(List<CoverRow> winners) {
        final StringSink sink = new StringSink();
        sink.put("sym\tid\n");
        for (CoverRow w : winners) {
            sink.put(w.sym).put('\t').put(w.id).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverTag(List<CoverRow> winners) {
        final StringSink sink = new StringSink();
        sink.put("sym\tts\ttag\tprice\n");
        for (CoverRow w : winners) {
            sink.put(w.sym).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, w.ts);
            sink.put('\t').put(w.tag).put('\t').put(w.price).put('\n');
        }
        return sink.toString();
    }

    private static String formatCoverTotal(List<CoverRow> winners) {
        final StringSink sink = new StringSink();
        sink.put("total\n");
        for (CoverRow w : winners) {
            sink.put(w.price + w.qty).put('\n');
        }
        return sink.toString();
    }

    private static String formatDeliv(Map<String, DelivRow> latestByKey, List<String> keys, boolean includeQty, boolean skipHeaderQty) {
        final StringSink sink = new StringSink();
        sink.put(includeQty ? "sym\tts\tprice\tqty\n" : "sym\tts\tprice\n");
        for (String key : keys) {
            final DelivRow w = latestByKey.get(key);
            if (w != null) {
                sink.put(w.sym).put('\t');
                MicrosTimestampDriver.INSTANCE.append(sink, w.ts);
                sink.put('\t').put(w.price);
                if (includeQty && !skipHeaderQty) {
                    sink.put('\t').put(w.qty);
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static List<CoverRow> latestCover(
            List<CoverRow> rows,
            List<String> keys,
            long minTsInclusive,
            long maxTsInclusive,
            double maxPriceExclusive,
            boolean isListedOrder
    ) {
        final Map<String, CoverRow> latest = new HashMap<>();
        for (CoverRow r : rows) {
            if (r.ts >= minTsInclusive && r.ts <= maxTsInclusive && r.price < maxPriceExclusive) {
                latest.put(r.sym, r);
            }
        }
        final List<CoverRow> winners = new ArrayList<>();
        final Map<String, Boolean> seen = new HashMap<>();
        for (String key : keys) {
            if (!seen.containsKey(key)) {
                seen.put(key, Boolean.TRUE);
                final CoverRow w = latest.get(key);
                if (w != null) {
                    winners.add(w);
                }
            }
        }
        if (!isListedOrder) {
            winners.sort(Comparator.comparingLong(r -> r.ts));
        }
        return winners;
    }

    private static void printCursor(RecordCursor cursor, RecordMetadata metadata, StringSink sink) {
        CursorPrinter.println(metadata, sink);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, sink);
        }
    }

    private static Map<Integer, String> readUuidsById(SqlCompiler compiler, SqlExecutionContext context, String idList) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final Map<Integer, String> out = new HashMap<>();
        try (
                RecordCursorFactory factory = compiler.compile("SELECT id, u FROM t WHERE id IN (" + idList + ")", context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final Record rec = cursor.getRecord();
            final StringSink uSink = new StringSink();
            while (cursor.hasNext()) {
                uSink.clear();
                CursorPrinter.printColumn(rec, factory.getMetadata(), 1, uSink, false);
                out.put(rec.getInt(0), uSink.toString());
            }
        } finally {
            context.setQueryEngine(prev);
        }
        return out;
    }

    private record CoverRow(long ts, String sym, double price, long qty, int id, String tag, boolean flag, byte b,
                            short sh, String u) {
    }

    private record DelivRow(String sym, long ts, double price, long qty) {
    }

    private record ParallelRow(long ts, String sym, double price, long qty, int id) {
    }
}
