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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RowExpiryCleanupJob;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * ALTER MATERIALIZED VIEW ... DROP COLUMN of a column that the view's EXPIRE ROWS policy reads. Every read of a
 * view with a policy goes through the policy's keep-filter, LATEST ON or window rewrite, which references the
 * columns the policy names, so dropping one of them would leave a view that no query can read. The statement is
 * refused at the column name, like the drop of the designated timestamp, and names the policy and the way out:
 * change the policy with SET EXPIRE, or remove it with DROP EXPIRE, first. Columns the policy does not read drop
 * as usual. The check reads the policy the view has applied, so a SET EXPIRE or DROP EXPIRE still in the view's WAL
 * does not count yet.
 * <p>
 * ALTER MATERIALIZED VIEW ... SET EXPIRE checks the columns of a scalar WHEN or KEEP policy against the view's
 * sequencer metadata, which holds the view's ADD and DROP COLUMN statements still in its WAL: a policy that reads a
 * column a pending DROP COLUMN removes fails at compile instead of at apply, which would suspend the view's WAL, and
 * a scalar WHEN policy that reads a column a pending ADD COLUMN adds is accepted. The read probe of a KEEP policy
 * still compiles against the view's applied columns.
 * <p>
 * Both checks run when the statement compiles. A compiled statement that runs again, as pg-wire runs a prepared
 * statement, fails with TableReferenceOutOfDateException, which makes its caller compile it again, when the policy
 * changed since a DROP COLUMN compiled, or a column was added to or dropped from the view since a SET EXPIRE compiled.
 * <p>
 * Expected rows follow from the base rows each test inserts and the policy's documented semantics: WHEN hides
 * the rows its predicate holds for, KEEP LATEST keeps the newest row per key, KEEP [N] HIGHEST / LOWEST keeps the
 * rows with the highest or lowest values per key.
 */
public class MatViewDropColumnExpiryPolicyTest extends AbstractCairoTest {
    // The buckets of createSampledView() that the policies of the tests that use it leave visible.
    private static final String SAMPLED_VISIBLE = """
            ts\tsym\tprice\tamount
            2024-01-01T00:00:00.000000Z\ta\t3.5\t30.0
            2024-01-01T01:00:00.000000Z\ta\t4.5\t40.0
            """;
    private static final String SAMPLED_VIEW_SQL = "SELECT ts, sym, last(price) AS price, last(amount) AS amount FROM base SAMPLE BY 1h";

    @BeforeClass
    public static void registerExpiryTestFunctions() {
        SqlCompilerImpl.addExpiryRowOnlyFunctionForTesting("test_fault");
    }

    @AfterClass
    public static void unregisterExpiryTestFunctions() {
        SqlCompilerImpl.removeExpiryRowOnlyFunctionForTesting("test_fault");
    }

    @Test
    public void testCleanupCompactionAfterDropColumnAllCopierTypes() throws Exception {
        // Exercises every copier backend (auto default, forced single-method, forced chunked,
        // forced looping, and auto with chunking disabled) across multiple non-active partially
        // expired partitions (reusing the compiled factory and copier) after dropping a column
        // preceding live columns.
        final int[][] modes = {
                {0, 1}, // default auto (single-method for small schema)
                {1, 1}, // forced single-method
                {2, 1}, // forced chunked
                {3, 1}, // forced looping
                {0, 0}, // auto with cairo.sql.copier.chunked=false
        };
        for (int[] mode : modes) {
            final int copierType = mode[0];
            final boolean isChunkedEnabled = mode[1] != 0;
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                setProperty(PropertyKey.CAIRO_SQL_COPIER_CHUNKED, String.valueOf(isChunkedEnabled));
                try {
                    execute("CREATE TABLE base (ts TIMESTAMP, k SYMBOL, drop_me DOUBLE, a INT, c INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("""
                            INSERT INTO base VALUES
                            ('2024-01-01T01:00:00.000000Z', 'k1', 1.5, 0, 111),
                            ('2024-01-01T02:00:00.000000Z', 'k2', 2.5, 42, 777),
                            ('2024-01-02T01:00:00.000000Z', 'k3', 3.5, 0, 222),
                            ('2024-01-02T02:00:00.000000Z', 'k4', 4.5, 99, 888),
                            ('2024-01-03T01:00:00.000000Z', 'k5', 5.5, 0, 333),
                            ('2024-01-03T02:00:00.000000Z', 'k6', 6.5, 17, 999)
                            """);
                    drainWalQueue();
                    execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
                    drainWalAndMatViewQueues();

                    execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
                    drainWalAndMatViewQueues();

                    final TableToken viewToken = engine.verifyTableName("mv");
                    final String predicate = getExpiryPredicate(engine, viewToken);
                    try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                        Assert.assertTrue(
                                "cleanup must compact both non-active partitions [copierType=" + copierType
                                        + ", chunked=" + isChunkedEnabled + "]",
                                job.cleanupTable(viewToken, predicate)
                        );
                    }
                    drainWalAndMatViewQueues();
                    assertWalApplied(viewToken);
                    assertViewValid("mv");

                    // Non-active partitions 01-01 and 01-02 compacted from 2 rows to 1; active 01-03 untouched (2 rows).
                    assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                            .noLeakCheck().expectSize().returns("""
                                    name\tnumRows
                                    2024-01-01\t1
                                    2024-01-02\t1
                                    2024-01-03\t2
                                    """);
                    final String expectedVisible = """
                            ts\tk\ta\tc
                            2024-01-01T02:00:00.000000Z\tk2\t42\t777
                            2024-01-02T02:00:00.000000Z\tk4\t99\t888
                            2024-01-03T02:00:00.000000Z\tk6\t17\t999
                            """;
                    assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns(expectedVisible);
                    assertMatchesBaseOracle(
                            "SELECT ts, k, a, c FROM base WHERE NOT (a = 0) ORDER BY ts",
                            "SELECT ts, k, a, c FROM mv ORDER BY ts"
                    );

                    // Drop expire to verify physical disk state directly without the read-time filter.
                    execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
                    drainWalAndMatViewQueues();
                    assertWalApplied(viewToken);
                    assertViewValid("mv");
                    assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                            ts\tk\ta\tc
                            2024-01-01T02:00:00.000000Z\tk2\t42\t777
                            2024-01-02T02:00:00.000000Z\tk4\t99\t888
                            2024-01-03T01:00:00.000000Z\tk5\t0\t333
                            2024-01-03T02:00:00.000000Z\tk6\t17\t999
                            """);
                    execute("DROP MATERIALIZED VIEW mv");
                    execute("DROP TABLE base");
                } finally {
                    setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, 0);
                    setProperty(PropertyKey.CAIRO_SQL_COPIER_CHUNKED, "true");
                }
            });
        }
    }

    @Test
    public void testCleanupCompactionAfterDropColumnAllTypesAndValues() throws Exception {
        // Every QuestDB column type positioned AFTER a dropped column, covering boundary values
        // (NULLs, 0, negatives, INT/LONG min+1 & max, DOUBLE/FLOAT -0.0, +/-Infinity, smallest
        // positive, empty vs NULL strings, multi-byte and 4-byte UTF-8, indexed and non-indexed
        // SYMBOL, pre-1970 and future timestamps/dates, all DECIMAL widths, GEOHASH widths,
        // DOUBLE[], BINARY, UUID, IPv4, LONG256, all-NULL column, single-surviving-row partition).
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE base (
                        drop_me DOUBLE,
                        a INT,
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        i INT,
                        l LONG,
                        fl FLOAT,
                        d DOUBLE,
                        dt DATE,
                        ts2 TIMESTAMP,
                        sym SYMBOL,
                        sym_idx SYMBOL INDEX,
                        str STRING,
                        vch VARCHAR,
                        bin BINARY,
                        u UUID,
                        ip IPv4,
                        l256 LONG256,
                        g1 GEOHASH(1c),
                        g3 GEOHASH(3c),
                        g6 GEOHASH(6c),
                        g10 GEOHASH(10c),
                        dec8 DECIMAL(2, 1),
                        dec16 DECIMAL(4, 2),
                        dec32 DECIMAL(9, 2),
                        dec64 DECIMAL(18, 4),
                        dec128 DECIMAL(38, 6),
                        dec256 DECIMAL(76, 10),
                        arr DOUBLE[],
                        all_null LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO base VALUES
                    (
                        1.0, 0, false, 0::byte, 0::short, 'x', 0, 0L, 0.0f, 0.0,
                        '1969-12-31T00:00:00.000Z'::date, '1969-12-31T00:00:00.000000Z'::timestamp,
                        'drop_sym', 'idx_drop', 'drop_str', 'drop_vch', from_base64('AAAA'),
                        '00000000-0000-0000-0000-000000000000'::uuid, '10.0.0.1'::ipv4, 0x01,
                        'u', 'u33', 'u33dc0', 'u33dc07x12',
                        1.1m, 12.34m, 123456.78m, 1234567890.1234m, 123456789012345.123456m, 12345678901234567890.1234567890m,
                        ARRAY[0.0], null, '1970-01-01T01:00:00.000000Z'
                    ),
                    (
                        2.0, 1, true, -128::byte, -32768::short, 'A', -2147483647, -9223372036854775807L,
                        -0.0f, -0.0, '1969-12-31T23:59:59.999Z'::date, '1969-12-31T23:59:59.999999Z'::timestamp,
                        'alpha', 'idx_a', '', '', from_base64('AQIDBAUG'),
                        '11111111-2222-3333-4444-555555555555'::uuid, '192.168.1.42'::ipv4,
                        0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20,
                        'u', 'u33', 'u33dc0', 'u33dc07x12',
                        -9.9m, -99.99m, -9999999.99m, -99999999999999.9999m, -12345678901234567890.123456m, -987654321098765432109876543210.1234567890m,
                        ARRAY[1.5, -2.5, null, 3.0], null, '1970-01-01T02:00:00.000000Z'
                    ),
                    (
                        3.0, 2, false, 127::byte, 32767::short, 'Z', 2147483647, 9223372036854775807L,
                        (1.0 / 0.0)::float, 1.0 / 0.0, '2035-06-15T12:34:56.789Z'::date, '2035-06-15T12:34:56.654321Z'::timestamp,
                        null, null, 'Ärger 🚀', 'Ärger 🚀', from_base64('3q2+7w=='),
                        null, null, null,
                        null, null, null, null,
                        null, null, null, null, null, null,
                        null, null, '1970-01-01T03:00:00.000000Z'
                    ),
                    (
                        4.0, 3, true, 0::byte, 0::short, null, null, null,
                        (-1.0 / 0.0)::float, -1.0 / 0.0, null, null,
                        'beta', 'idx_b', null, null, null,
                        'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'::uuid, '255.255.255.254'::ipv4, 0xff,
                        's', 's00', 's00000', 's000000000',
                        0.0m, 0.00m, 0.00m, 0.0000m, 0.000000m, 0.0000000000m,
                        ARRAY[-0.0, 4.9E-324], null, '1970-01-01T04:00:00.000000Z'
                    ),
                    (
                        5.0, 0, false, 1::byte, 2::short, 'q', 10, 20L, 1.4E-45f, 4.9E-324,
                        null, null, 'drop2', 'idx_drop', 'x', 'x', null,
                        null, null, null, null, null, null, null,
                        null, null, null, null, null, null,
                        null, null, '2024-01-01T01:00:00.000000Z'
                    ),
                    (
                        6.0, 4, true, -1::byte, -2::short, 'm', -5, -10L, 1.4E-45f, 4.9E-324,
                        '2024-01-01T00:00:00.000Z'::date, '2024-01-01T00:00:00.000001Z'::timestamp,
                        'single', 'idx_a', 'only_survivor', 'only_survivor', from_base64('YWxwaGE='),
                        '12345678-1234-1234-1234-1234567890ab'::uuid, '127.0.0.1'::ipv4, 0xabcdef,
                        'e', 'ezs', 'ezs42e', 'ezs42e44yx',
                        9.9m, 99.99m, 9999999.99m, 99999999999999.9999m, 12345678901234567890.123456m, 987654321098765432109876543210.1234567890m,
                        ARRAY[42.25], null, '2024-01-01T02:00:00.000000Z'
                    ),
                    (
                        7.0, 0, false, 3::byte, 4::short, 'z', 7, 8L, 1.5f, 2.5,
                        '2035-06-15T00:00:00.000Z'::date, '2035-06-15T00:00:00.000000Z'::timestamp,
                        'active_exp', 'idx_a', 'exp', 'exp', null,
                        null, null, null, null, null, null, null,
                        null, null, null, null, null, null,
                        null, null, '2035-06-15T01:00:00.000000Z'
                    ),
                    (
                        8.0, 5, true, 5::byte, 6::short, 'k', 77, 88L, -3.5f, -42.25,
                        '2035-06-15T02:00:00.000Z'::date, '2035-06-15T02:00:00.000000Z'::timestamp,
                        'active_keep', 'idx_b', 'keep', 'keep', from_base64('YmV0YQ=='),
                        'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid, '8.8.8.8'::ipv4, 0x1234,
                        'w', 'w21', 'w21z74', 'w21z74ek12',
                        5.5m, 55.55m, 555.55m, 555.5555m, 555.555555m, 555.5555555555m,
                        ARRAY[-1.0, 2.0], null, '2035-06-15T02:00:00.000000Z'
                    )
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();
            assertQuery("SELECT indexed FROM table_columns('mv') WHERE \"column\" = 'sym_idx'")
                    .noLeakCheck().noRandomAccess().returns("indexed\ntrue\n");

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");

            // 1970-01-01: 4 -> 3 rows; 2024-01-01: 2 -> 1 (single surviving row); 2035-06-15: active (2 rows).
            assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                    .noLeakCheck().expectSize().returns("""
                            name\tnumRows
                            1970-01-01\t3
                            2024-01-01\t1
                            2035-06-15\t2
                            """);

            final String liveCols = "a, b, by, sh, ch, i, l, fl, d, dt, ts2, sym, sym_idx, str, vch, bin, u, ip, l256, "
                    + "g1, g3, g6, g10, dec8, dec16, dec32, dec64, dec128, dec256, arr, all_null, ts";
            assertMatchesBaseOracle(
                    "SELECT " + liveCols + " FROM base WHERE NOT (a = 0) ORDER BY ts",
                    "SELECT " + liveCols + " FROM mv ORDER BY ts"
            );
            // Indexed SYMBOL lookup after compaction with policy active.
            assertMatchesBaseOracle(
                    "SELECT a, sym_idx, str, ts FROM base WHERE sym_idx = 'idx_a' AND NOT (a = 0) ORDER BY ts",
                    "SELECT a, sym_idx, str, ts FROM mv WHERE sym_idx = 'idx_a' ORDER BY ts"
            );

            // Drop expire to verify physical disk state directly across every column and value class.
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertMatchesBaseOracle(
                    "SELECT " + liveCols + " FROM base WHERE NOT (a = 0) OR ts >= '2035-06-15T00:00:00.000000Z' ORDER BY ts",
                    "SELECT " + liveCols + " FROM mv ORDER BY ts"
            );
            assertQuery("SELECT a, sym_idx, str, ts FROM mv WHERE sym_idx = 'idx_a' ORDER BY ts")
                    .timestamp("ts").noLeakCheck().returns("""
                            a\tsym_idx\tstr\tts
                            1\tidx_a\t\t1970-01-01T02:00:00.000000Z
                            4\tidx_a\tonly_survivor\t2024-01-01T02:00:00.000000Z
                            0\tidx_a\texp\t2035-06-15T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCleanupCompactionAfterDropColumnLayouts() throws Exception {
        // 1. Drop before designated timestamp ts, with indexed SYMBOL after ts.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (drop_me DOUBLE, ts TIMESTAMP, a INT, sym SYMBOL INDEX, c INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1.0, '2024-01-01T01:00:00.000000Z', 0, 's1', 10),
                    (2.0, '2024-01-01T02:00:00.000000Z', 5, 's2', 20),
                    (3.0, '2024-01-02T01:00:00.000000Z', 7, 's2', 30)
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();
            assertQuery("SELECT indexed FROM table_columns('mv') WHERE \"column\" = 'sym'")
                    .noLeakCheck().noRandomAccess().returns("indexed\ntrue\n");

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertMatchesBaseOracle(
                    "SELECT ts, a, sym, c FROM base WHERE NOT (a = 0) ORDER BY ts",
                    "SELECT ts, a, sym, c FROM mv ORDER BY ts"
            );
            assertMatchesBaseOracle(
                    "SELECT ts, a, sym, c FROM base WHERE sym = 's2' AND NOT (a = 0) ORDER BY ts",
                    "SELECT ts, a, sym, c FROM mv WHERE sym = 's2' ORDER BY ts"
            );
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts, a, sym, c FROM mv WHERE sym = 's2' ORDER BY ts")
                    .timestamp("ts").noLeakCheck().returns("""
                            ts\ta\tsym\tc
                            2024-01-01T02:00:00.000000Z\t5\ts2\t20
                            2024-01-02T01:00:00.000000Z\t7\ts2\t30
                            """);
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE base");
        });

        // 2. Multiple non-contiguous drops + DROP + ADD (column tops) + DROP x + ADD x <new_type>.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (d1 INT, a INT, d2 DOUBLE, b LONG, d3 VARCHAR, x INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1, 0, 1.5, 100L, 'u', 11, 1000, '2024-01-01T01:00:00.000000Z'),
                    (2, 10, 2.5, 200L, 'v', 22, 2000, '2024-01-01T02:00:00.000000Z'),
                    (3, 0, 3.5, 300L, 'w', 33, 3000, '2024-01-02T01:00:00.000000Z'),
                    (4, 20, 4.5, 400L, 'y', 44, 4000, '2024-01-02T02:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN d1");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN d2");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN d3");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN x");
            drainWalAndMatViewQueues();

            execute("ALTER TABLE base ADD COLUMN added LONG");
            execute("ALTER TABLE base ALTER COLUMN x TYPE VARCHAR");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN x VARCHAR");
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN added LONG");
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base (d1, a, d2, b, d3, x, c, ts, added) VALUES
                    (5, 30, 5.5, 500L, 'z', 'retyped', 5000, '2024-01-02T03:00:00.000000Z', 777L),
                    (6, 40, 6.5, 600L, 'q', 'active', 6000, '2024-01-03T01:00:00.000000Z', 888L)
                    """);
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                    .noLeakCheck().expectSize().returns("""
                            name\tnumRows
                            2024-01-01\t1
                            2024-01-02\t2
                            2024-01-03\t1
                            """);
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    a\tb\tc\tts\tx\tadded
                    10\t200\t2000\t2024-01-01T02:00:00.000000Z\t\tnull
                    20\t400\t4000\t2024-01-02T02:00:00.000000Z\t\tnull
                    30\t500\t5000\t2024-01-02T03:00:00.000000Z\tretyped\t777
                    40\t600\t6000\t2024-01-03T01:00:00.000000Z\tactive\t888
                    """);
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE base");
        });

        // 3. O3 physical splits and Parquet-converted non-active partition after DROP COLUMN.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            execute("CREATE TABLE base (drop_me DOUBLE, a INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Seed 2024-01-01 while it is the last partition so an O3 insert splits it into two physical partitions.
            execute("""
                    INSERT INTO base VALUES
                    (1.0, 0, 10, '2024-01-01T01:00:00.000000Z'),
                    (1.5, 1, 15, '2024-01-01T02:00:00.000000Z'),
                    (2.0, 0, 20, '2024-01-01T18:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();

            // O3 insert inside 2024-01-01 (prefix > suffix) splits it physically on the view,
            // then days 01-02 and 01-03 make 01-01 a non-active split logical partition.
            execute("""
                    INSERT INTO base VALUES
                    (6.0, 4, 60, '2024-01-01T12:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                    (3.0, 0, 30, '2024-01-02T01:00:00.000000Z'),
                    (4.0, 2, 40, '2024-01-02T02:00:00.000000Z'),
                    (5.0, 3, 50, '2024-01-03T01:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() > 1 has_split FROM table_partitions('mv') WHERE name LIKE '2024-01-01%'")
                    .noLeakCheck().noRandomAccess().expectSize().returns("has_split\ntrue\n");

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
            drainWalAndMatViewQueues();

            // Convert non-active day 2024-01-02 to Parquet before cleanup.
            try (TableWriter writer = getWriter("mv")) {
                Assert.assertTrue(writer.convertPartitionNativeToParquet(
                        MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"), null, 0.01));
            }
            assertQuery("SELECT isParquet FROM table_partitions('mv') WHERE name = '2024-01-02'")
                    .noLeakCheck().noRandomAccess().returns("isParquet\ntrue\n");

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertMatchesBaseOracle(
                    "SELECT a, c, ts FROM base WHERE NOT (a = 0) ORDER BY ts",
                    "SELECT a, c, ts FROM mv ORDER BY ts"
            );
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    a\tc\tts
                    1\t15\t2024-01-01T02:00:00.000000Z
                    4\t60\t2024-01-01T12:00:00.000000Z
                    2\t40\t2024-01-02T02:00:00.000000Z
                    3\t50\t2024-01-03T01:00:00.000000Z
                    """);
            execute("DROP MATERIALIZED VIEW mv");
            execute("DROP TABLE base");
        });

        // 4. Single-live-column boundary: DROP COLUMN removes every column before ts, leaving only
        // ts at sparse index > 0 (fromColCount == 1, zero non-timestamp columns copied), tested
        // across all copier backends.
        final int[][] modes = {
                {0, 1},
                {1, 1},
                {2, 1},
                {3, 1},
                {0, 0},
        };
        for (int[] mode : modes) {
            final int copierType = mode[0];
            final boolean isChunkedEnabled = mode[1] != 0;
            assertMemoryLeak(() -> {
                setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, copierType);
                setProperty(PropertyKey.CAIRO_SQL_COPIER_CHUNKED, String.valueOf(isChunkedEnabled));
                try {
                    execute("CREATE TABLE base (drop1 INT, drop2 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("""
                            INSERT INTO base VALUES
                            (1, 1.5, '2024-01-01T06:00:00.000000Z'),
                            (2, 2.5, '2024-01-01T18:00:00.000000Z'),
                            (3, 3.5, '2024-01-02T06:00:00.000000Z')
                            """);
                    drainWalQueue();
                    // Threshold straddles non-active day 2024-01-01 -> ACTION_REPLACE with 1 survivor.
                    execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY "
                            + "EXPIRE ROWS WHEN ts < '2024-01-01T12:00:00.000000Z'");
                    drainWalAndMatViewQueues();

                    execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop1");
                    execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop2");
                    drainWalAndMatViewQueues();

                    final TableToken viewToken = engine.verifyTableName("mv");
                    final String predicate = getExpiryPredicate(engine, viewToken);
                    try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                        Assert.assertTrue(
                                "single-column compaction must succeed [copierType=" + copierType
                                        + ", chunked=" + isChunkedEnabled + "]",
                                job.cleanupTable(viewToken, predicate)
                        );
                    }
                    drainWalAndMatViewQueues();
                    assertWalApplied(viewToken);
                    assertViewValid("mv");
                    assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                            .noLeakCheck().expectSize().returns("""
                                    name\tnumRows
                                    2024-01-01\t1
                                    2024-01-02\t1
                                    """);
                    assertMatchesBaseOracle(
                            "SELECT ts FROM base WHERE NOT (ts < '2024-01-01T12:00:00.000000Z') ORDER BY ts",
                            "SELECT ts FROM mv ORDER BY ts"
                    );
                    execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
                    drainWalAndMatViewQueues();
                    assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                            ts
                            2024-01-01T18:00:00.000000Z
                            2024-01-02T06:00:00.000000Z
                            """);
                    execute("DROP MATERIALIZED VIEW mv");
                    execute("DROP TABLE base");
                } finally {
                    setProperty(PropertyKey.DEBUG_CAIRO_COPIER_TYPE, 0);
                    setProperty(PropertyKey.CAIRO_SQL_COPIER_CHUNKED, "true");
                }
            });
        }
    }

    @Test
    public void testCleanupCompactionAfterDropColumnSurvivesRestart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (drop_me DOUBLE, a INT, c LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1.0, 0, 100L, '2024-01-01T01:00:00.000000Z'),
                    (2.0, 11, 200L, '2024-01-01T02:00:00.000000Z'),
                    (3.0, 0, 300L, '2024-01-02T01:00:00.000000Z'),
                    (4.0, 22, 400L, '2024-01-02T02:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            engine.releaseAllWriters();

            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext restartedCtx = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                final TableToken restartedToken = restarted.verifyTableName("mv");
                assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                        .withEngine(restarted).withContext(restartedCtx).noLeakCheck().expectSize().returns("""
                                name\tnumRows
                                2024-01-01\t1
                                2024-01-02\t2
                                """);
                // Insert a newer partition on the restarted engine so 2024-01-02 becomes non-active,
                // then compact again on the restarted engine's sparse metadata.
                restarted.execute("INSERT INTO base VALUES (5.0, 33, 500L, '2024-01-03T01:00:00.000000Z')", restartedCtx);
                drainWalAndMatViewQueues(restarted);
                try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(restarted)) {
                    Assert.assertTrue(job.cleanupTable(restartedToken, getExpiryPredicate(restarted, restartedToken)));
                }
                drainWalAndMatViewQueues(restarted);

                assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                        .withEngine(restarted).withContext(restartedCtx).noLeakCheck().expectSize().returns("""
                                name\tnumRows
                                2024-01-01\t1
                                2024-01-02\t1
                                2024-01-03\t1
                                """);
                restarted.execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE", restartedCtx);
                drainWalAndMatViewQueues(restarted);
                assertQuery("mv ORDER BY ts")
                        .withEngine(restarted).withContext(restartedCtx).timestamp("ts").noLeakCheck().expectSize().returns("""
                                a\tc\tts
                                11\t200\t2024-01-01T02:00:00.000000Z
                                22\t400\t2024-01-02T02:00:00.000000Z
                                33\t500\t2024-01-03T01:00:00.000000Z
                                """);
            }
        });
    }

    @Test
    public void testCleanupCompactionAfterDropColumnTimestampNs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (drop_me DOUBLE, a INT, v LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1.0, 0, 100L, '2024-01-01T01:00:00.111222333Z'),
                    (2.0, 5, 200L, '2024-01-01T02:00:00.123456789Z'),
                    (3.0, 0, 300L, '2024-01-02T01:00:00.444555666Z'),
                    (4.0, 9, 400L, '2024-01-02T02:00:00.987654321Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                    .noLeakCheck().expectSize().returns("""
                            name\tnumRows
                            2024-01-01\t1
                            2024-01-02\t2
                            """);
            assertMatchesBaseOracle(
                    "SELECT a, v, ts FROM base WHERE NOT (a = 0) ORDER BY ts",
                    "SELECT a, v, ts FROM mv ORDER BY ts"
            );
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    a\tv\tts
                    5\t200\t2024-01-01T02:00:00.123456789Z
                    0\t300\t2024-01-02T01:00:00.444555666Z
                    9\t400\t2024-01-02T02:00:00.987654321Z
                    """);
        });
    }

    @Test
    public void testCleanupCompactionAfterDropColumnWideView() throws Exception {
        // 500 INT columns plus a and drop_me exceed DEFAULT_HUGE_METHOD_LIMIT (8000 bytes), so
        // RecordToRowCopierUtils auto-selects generateChunkedCopier with zero debug flags.
        assertMemoryLeak(() -> {
            final int wideCols = 500;
            final StringBuilder createSql = new StringBuilder("CREATE TABLE base (drop_me DOUBLE, a INT");
            final StringBuilder liveSelect = new StringBuilder("a");
            for (int i = 0; i < wideCols; i++) {
                createSql.append(", c").append(i).append(" INT");
                liveSelect.append(", c").append(i);
            }
            createSql.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            liveSelect.append(", ts");
            execute(createSql.toString());

            final StringBuilder insertSql = new StringBuilder("INSERT INTO base VALUES ");
            for (int row = 0; row < 3; row++) {
                if (row > 0) {
                    insertSql.append(", ");
                }
                insertSql.append('(').append(row + 0.5).append(", ").append(row == 0 ? 0 : row * 10);
                for (int i = 0; i < wideCols; i++) {
                    insertSql.append(", ").append(row * 1000 + i);
                }
                final String ts = switch (row) {
                    case 0 -> "'2024-01-01T01:00:00.000000Z'";
                    case 1 -> "'2024-01-01T02:00:00.000000Z'";
                    default -> "'2024-01-02T01:00:00.000000Z'";
                };
                insertSql.append(", ").append(ts).append(')');
            }
            execute(insertSql.toString());
            drainWalQueue();

            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN drop_me");
            drainWalAndMatViewQueues();

            final TableToken viewToken = engine.verifyTableName("mv");
            final String predicate = getExpiryPredicate(engine, viewToken);
            try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                    .noLeakCheck().expectSize().returns("""
                            name\tnumRows
                            2024-01-01\t1
                            2024-01-02\t1
                            """);
            assertMatchesBaseOracle(
                    "SELECT " + liveSelect + " FROM base WHERE NOT (a = 0) ORDER BY ts",
                    "SELECT " + liveSelect + " FROM mv ORDER BY ts"
            );

            // Drop expire and verify every column (especially first, middle, and last) on disk.
            execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE");
            drainWalAndMatViewQueues();
            assertMatchesBaseOracle(
                    "SELECT " + liveSelect + " FROM base WHERE NOT (a = 0) ORDER BY ts",
                    "SELECT " + liveSelect + " FROM mv ORDER BY ts"
            );
            assertQuery("SELECT a, c0, c250, c499, ts FROM mv ORDER BY ts")
                    .timestamp("ts").noLeakCheck().expectSize().returns("""
                            a\tc0\tc250\tc499\tts
                            10\t1000\t1250\t1499\t2024-01-01T02:00:00.000000Z
                            20\t2000\t2250\t2499\t2024-01-02T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCleanupDefersOnConcurrentSchemaChange() throws Exception {
        // Five concurrent unapplied structural-ALTER interleavings injected at getWalWriter, each
        // seeded with two non-active partially expired partitions plus one active partition so the
        // test verifies both schema-mismatch detection and immediate sweep stop (break vs continue):
        // 1. DROP COLUMN extra -> fromColCount != compressColumnCount(writerMeta) -> defer
        // 2. ADD COLUMN added DOUBLE -> fromColCount != compressColumnCount(writerMeta) -> defer
        // 3. DROP COLUMN extra + ADD COLUMN extra2 DOUBLE -> writerIdx < 0 -> defer
        // 4. DROP COLUMN extra + ADD COLUMN extra LONG -> columnType mismatch -> defer
        // 5. DROP COLUMN extra + ADD COLUMN extra DOUBLE -> new sparse slot, buildSurvivorColumnFilter
        //    returns true, replacePartition copies without error, commitWithFence rejects and rolls back.
        final String[][] cases = {
                {"drop_only", "deferred expired-rows compaction; table schema changed concurrently",
                        "ALTER MATERIALIZED VIEW mv DROP COLUMN extra"},
                {"add_only", "deferred expired-rows compaction; table schema changed concurrently",
                        "ALTER MATERIALIZED VIEW mv ADD COLUMN added DOUBLE"},
                {"drop_and_add_different_name", "deferred expired-rows compaction; table schema changed concurrently",
                        "ALTER MATERIALIZED VIEW mv DROP COLUMN extra",
                        "ALTER MATERIALIZED VIEW mv ADD COLUMN extra2 DOUBLE"},
                {"drop_and_add_different_type", "deferred expired-rows compaction; table schema changed concurrently",
                        "ALTER MATERIALIZED VIEW mv DROP COLUMN extra",
                        "ALTER MATERIALIZED VIEW mv ADD COLUMN extra LONG"},
                {"drop_and_add_same_type", "deferred expired-rows compaction; table changed concurrently",
                        "ALTER MATERIALIZED VIEW mv DROP COLUMN extra",
                        "ALTER MATERIALIZED VIEW mv ADD COLUMN extra DOUBLE"},
        };
        assertMemoryLeak(() -> {
            // Create one base table and policied view per subcase on the primary engine before opening
            // hookEngine, because the primary engine owns the table-registry lock.
            for (int c = 0; c < cases.length; c++) {
                final String baseName = "base_" + c;
                final String viewName = "mv_" + c;
                execute("CREATE TABLE " + baseName + " (extra DOUBLE, a INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + baseName + " VALUES "
                        + "(1.5, 0, 10, '2024-01-01T01:00:00.000000Z'), "
                        + "(2.5, 42, 777, '2024-01-01T02:00:00.000000Z'), "
                        + "(3.5, 0, 20, '2024-01-02T01:00:00.000000Z'), "
                        + "(4.5, 55, 888, '2024-01-02T02:00:00.000000Z'), "
                        + "(5.5, 99, 999, '2024-01-03T01:00:00.000000Z')");
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW " + viewName + " AS (SELECT * FROM " + baseName
                        + ") PARTITION BY DAY EXPIRE ROWS WHEN a = 0");
            }
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            engine.releaseAllWriters();

            final AtomicBoolean shouldInjectAlter = new AtomicBoolean(false);
            final String[] targetView = {null};
            final String[][] pendingAlters = {null};
            try (
                    CairoEngine hookEngine = new CairoEngine(configuration) {
                        @Override
                        public WalWriter getWalWriter(TableToken tableToken) {
                            if (tableToken.getTableName().equals(targetView[0]) && shouldInjectAlter.compareAndSet(true, false)) {
                                final String[] alters = pendingAlters[0];
                                try (SqlExecutionContext alterCtx = TestUtils.createSqlExecutionCtx(this)) {
                                    for (int i = 2; i < alters.length; i++) {
                                        this.execute(alters[i].replace(" mv ", " " + targetView[0] + " "), alterCtx);
                                    }
                                } catch (SqlException e) {
                                    throw new RuntimeException(e);
                                }
                            }
                            return super.getWalWriter(tableToken);
                        }
                    };
                    SqlExecutionContext hookCtx = TestUtils.createSqlExecutionCtx(hookEngine);
                    RowExpiryCleanupJob job = new RowExpiryCleanupJob(hookEngine)
            ) {
                hookEngine.load();
                hookEngine.buildViewGraphs();

                for (int c = 0; c < cases.length; c++) {
                    final String[] testCase = cases[c];
                    final String caseName = testCase[0];
                    final String expectedDeferralLog = testCase[1];
                    final String unexpectedDeferralLog = "drop_and_add_same_type".equals(caseName)
                            ? "deferred expired-rows compaction; table schema changed concurrently"
                            : "deferred expired-rows compaction; table changed concurrently";
                    final int alterCount = testCase.length - 2;
                    final String viewName = "mv_" + c;

                    final TableToken viewToken = hookEngine.verifyTableName(viewName);
                    final String predicate = getExpiryPredicate(hookEngine, viewToken);
                    final long seqTxnBefore = hookEngine.getTableSequencerAPI().lastTxn(viewToken);
                    final long scansBefore = job.getScalarPartitionScanCount();

                    targetView[0] = viewName;
                    pendingAlters[0] = testCase;
                    shouldInjectAlter.set(true);
                    final LogCapture logCapture = new LogCapture();
                    logCapture.start();
                    try {
                        Assert.assertFalse("sweep must defer on " + caseName, job.cleanupTable(viewToken, predicate));
                    } finally {
                        logCapture.drain();
                        logCapture.stop();
                    }
                    Assert.assertFalse("getWalWriter hook must have fired for " + caseName, shouldInjectAlter.get());
                    Assert.assertEquals(
                            "deferred sweep must stop on the first non-active partition for " + caseName,
                            1,
                            job.getScalarPartitionScanCount() - scansBefore
                    );
                    Assert.assertEquals(
                            "only injected ALTER txns may land in the sequencer for " + caseName,
                            seqTxnBefore + alterCount,
                            hookEngine.getTableSequencerAPI().lastTxn(viewToken)
                    );
                    logCapture.assertNotLogged("row-expiry partition cleanup failed");
                    logCapture.assertNotLogged("row-expiry cleanup failed");
                    logCapture.assertNotLogged(unexpectedDeferralLog);
                    Assert.assertEquals(
                            "deferral log must appear exactly once for " + caseName,
                            1,
                            logCapture.countOccurrences(expectedDeferralLog)
                    );

                    // Drain the injected ALTERs, then verify a follow-up sweep compacts both non-active partitions cleanly.
                    drainWalAndMatViewQueues(hookEngine);
                    Assert.assertTrue("follow-up sweep must compact after drain for " + caseName,
                            job.cleanupTable(viewToken, predicate));
                    drainWalAndMatViewQueues(hookEngine);

                    Assert.assertFalse(hookEngine.getTableSequencerAPI().isSuspended(viewToken));
                    assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + viewName + "'")
                            .withEngine(hookEngine).withContext(hookCtx).noLeakCheck().noRandomAccess()
                            .returns("view_status\tinvalidation_reason\nvalid\t\n");
                    assertQuery("SELECT name, numRows FROM table_partitions('" + viewName + "') ORDER BY name")
                            .withEngine(hookEngine).withContext(hookCtx).noLeakCheck().expectSize().returns("""
                                    name\tnumRows
                                    2024-01-01\t1
                                    2024-01-02\t1
                                    2024-01-03\t1
                                    """);
                    hookEngine.execute("ALTER MATERIALIZED VIEW " + viewName + " DROP EXPIRE", hookCtx);
                    drainWalAndMatViewQueues(hookEngine);
                    assertQuery("SELECT a, c, ts FROM " + viewName + " ORDER BY ts")
                            .withEngine(hookEngine).withContext(hookCtx).timestamp("ts").noLeakCheck().expectSize().returns("""
                                    a\tc\tts
                                    42\t777\t2024-01-01T02:00:00.000000Z
                                    55\t888\t2024-01-02T02:00:00.000000Z
                                    99\t999\t2024-01-03T01:00:00.000000Z
                                    """);
                    if ("add_only".equals(caseName)) {
                        assertQuery("SELECT extra, a, c, added, ts FROM " + viewName + " ORDER BY ts")
                                .withEngine(hookEngine).withContext(hookCtx).timestamp("ts").noLeakCheck().expectSize().returns("""
                                        extra\ta\tc\tadded\tts
                                        2.5\t42\t777\tnull\t2024-01-01T02:00:00.000000Z
                                        4.5\t55\t888\tnull\t2024-01-02T02:00:00.000000Z
                                        5.5\t99\t999\tnull\t2024-01-03T01:00:00.000000Z
                                        """);
                    }
                }
            }
        });
    }

    @Test
    public void testCleanupRebuildsCopierAfterPartitionError() throws Exception {
        // Partition 0 fails mid-replacePartition AFTER selectFactory and survivorCopier are assigned.
        // Before partition 1 calls getWalWriter, an unapplied DROP COLUMN is sequenced. Partition 1
        // must rebuild selectFactory against the fresh WalWriter (not reuse the stale copier, which
        // would hit NPE on the nulled deleted column), defer cleanly via buildSurvivorColumnFilter
        // with zero partition-1 error, and compact both partitions cleanly on a follow-up sweep.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_ENABLED, "false");
            execute("CREATE TABLE base (extra DOUBLE, v DOUBLE, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    (1.0, -1.0, 10, '2024-01-01T00:00:00.000000Z'),
                    (2.0, 5.0, 20, '2024-01-01T01:00:00.000000Z'),
                    (3.0, 6.0, 30, '2024-01-01T02:00:00.000000Z'),
                    (4.0, -2.0, 40, '2024-01-02T00:00:00.000000Z'),
                    (5.0, 7.0, 50, '2024-01-02T01:00:00.000000Z'),
                    (6.0, 9.0, 60, '2024-01-03T00:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN test_fault() AND v < 0");
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            engine.releaseAllWriters();

            final AtomicInteger getWalWriterCalls = new AtomicInteger();
            final AtomicBoolean isDropInjected = new AtomicBoolean();
            final LogCapture logCapture = new LogCapture();
            try (
                    CairoEngine hookEngine = new CairoEngine(configuration) {
                        @Override
                        public WalWriter getWalWriter(TableToken tableToken) {
                            if ("mv".equals(tableToken.getTableName())
                                    && getWalWriterCalls.incrementAndGet() == 2
                                    && isDropInjected.compareAndSet(false, true)) {
                                try (SqlExecutionContext alterCtx = TestUtils.createSqlExecutionCtx(this)) {
                                    this.execute("ALTER MATERIALIZED VIEW mv DROP COLUMN extra", alterCtx);
                                } catch (SqlException e) {
                                    throw new RuntimeException(e);
                                }
                            }
                            return super.getWalWriter(tableToken);
                        }
                    };
                    SqlExecutionContext hookCtx = TestUtils.createSqlExecutionCtx(hookEngine);
                    RowExpiryCleanupJob job = new RowExpiryCleanupJob(hookEngine)
            ) {
                hookEngine.load();
                hookEngine.buildViewGraphs();
                final TableToken viewToken = hookEngine.verifyTableName("mv");
                final String predicate = getExpiryPredicate(hookEngine, viewToken);

                // d1 count scan = 3 calls, d1 survivor select = expired row (#4), survivor #1 appended (#5),
                // survivor #2 throws (#6) mid-replacePartition after selectFactory is assigned.
                TestFaultFunctionFactory.armToFailAfter(5);
                logCapture.start();
                try {
                    Assert.assertFalse(job.cleanupTable(viewToken, predicate));
                } finally {
                    TestFaultFunctionFactory.disarm();
                    logCapture.drain();
                    logCapture.stop();
                }

                Assert.assertEquals("injected fault must fire once on partition 0", 1, TestFaultFunctionFactory.faultsTriggered());
                Assert.assertTrue("DROP COLUMN must be injected before partition 1 acquires WalWriter", isDropInjected.get());
                Assert.assertEquals(
                        "only partition 0 may log a cleanup failure; partition 1 must defer cleanly",
                        1,
                        logCapture.countOccurrences("row-expiry partition cleanup failed")
                );
                logCapture.assertLogged("deferred expired-rows compaction; table schema changed concurrently");

                // Drain the injected DROP COLUMN, then compact both non-active partitions cleanly.
                drainWalAndMatViewQueues(hookEngine);
                Assert.assertTrue(job.cleanupTable(viewToken, predicate));
                drainWalAndMatViewQueues(hookEngine);

                Assert.assertFalse(hookEngine.getTableSequencerAPI().isSuspended(viewToken));
                assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                        .withEngine(hookEngine).withContext(hookCtx).noLeakCheck().expectSize().returns("""
                                name\tnumRows
                                2024-01-01\t2
                                2024-01-02\t1
                                2024-01-03\t1
                                """);
                hookEngine.execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE", hookCtx);
                drainWalAndMatViewQueues(hookEngine);
                assertQuery("mv ORDER BY ts")
                        .withEngine(hookEngine).withContext(hookCtx).timestamp("ts").noLeakCheck().expectSize().returns("""
                                v\tc\tts
                                5.0\t20\t2024-01-01T01:00:00.000000Z
                                6.0\t30\t2024-01-01T02:00:00.000000Z
                                7.0\t50\t2024-01-02T01:00:00.000000Z
                                9.0\t60\t2024-01-03T00:00:00.000000Z
                                """);
            } finally {
                logCapture.stop();
            }
        });
    }

    @Test
    public void testCleanupSchemaMismatchDeferralRetriesOnBackoff() throws Exception {
        // When buildSurvivorColumnFilter defers on a concurrent schema change, cleanupTable0 sets
        // isLastCleanupDeferred so runSerially() schedules a retry on the one-tick deferral backoff
        // (1s = GLOBAL_CHECK_INTERVAL_MICROS) instead of waiting the full CLEANUP EVERY 1h cadence.
        final long startMicros = MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z");
        assertMemoryLeak(() -> {
            setCurrentMicros(startMicros);
            try {
                execute("CREATE TABLE base (extra DOUBLE, a INT, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO base VALUES
                        (1.5, 0, 10, '2024-01-01T01:00:00.000000Z'),
                        (2.5, 42, 777, '2024-01-01T02:00:00.000000Z'),
                        (3.5, 99, 888, '2024-01-02T01:00:00.000000Z')
                        """);
                drainWalQueue();
                execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN a = 0 CLEANUP EVERY 1h");
                drainWalAndMatViewQueues();
                engine.releaseInactive();
                engine.releaseAllWriters();

                final AtomicBoolean shouldInjectDrop = new AtomicBoolean(true);
                try (
                        CairoEngine hookEngine = new CairoEngine(configuration) {
                            @Override
                            public WalWriter getWalWriter(TableToken tableToken) {
                                if ("mv".equals(tableToken.getTableName()) && shouldInjectDrop.compareAndSet(true, false)) {
                                    try (SqlExecutionContext alterCtx = TestUtils.createSqlExecutionCtx(this)) {
                                        this.execute("ALTER MATERIALIZED VIEW mv DROP COLUMN extra", alterCtx);
                                    } catch (SqlException e) {
                                        throw new RuntimeException(e);
                                    }
                                }
                                return super.getWalWriter(tableToken);
                            }
                        };
                        SqlExecutionContext hookCtx = TestUtils.createSqlExecutionCtx(hookEngine);
                        RowExpiryCleanupJob job = new RowExpiryCleanupJob(hookEngine)
                ) {
                    hookEngine.load();
                    hookEngine.buildViewGraphs();
                    hookEngine.getMetadataCache().hydrateAllTables();

                    final TableToken viewToken = hookEngine.verifyTableName("mv");
                    final long seqTxnBefore = hookEngine.getTableSequencerAPI().lastTxn(viewToken);

                    final LogCapture logCapture = new LogCapture();
                    logCapture.start();
                    try {
                        Assert.assertFalse("first runNow() must defer on concurrent DROP COLUMN", job.runNow());
                    } finally {
                        logCapture.drain();
                        logCapture.stop();
                    }
                    Assert.assertFalse("getWalWriter hook must have fired", shouldInjectDrop.get());
                    Assert.assertEquals(
                            "only the injected DROP COLUMN txn may land in the sequencer",
                            seqTxnBefore + 1,
                            hookEngine.getTableSequencerAPI().lastTxn(viewToken)
                    );
                    logCapture.assertNotLogged("row-expiry partition cleanup failed");
                    logCapture.assertNotLogged("row-expiry cleanup failed");
                    logCapture.assertNotLogged("deferred expired-rows compaction; table changed concurrently");
                    logCapture.assertLogged("deferred expired-rows compaction; table schema changed concurrently");

                    drainWalAndMatViewQueues(hookEngine);
                    assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                            .withEngine(hookEngine).withContext(hookCtx).noLeakCheck().expectSize().returns("""
                                    name\tnumRows
                                    2024-01-01\t2
                                    2024-01-02\t1
                                    """);

                    // Inside the one-tick backoff window (999_999 us < 1s): not due yet.
                    setCurrentMicros(startMicros + 999_999L);
                    Assert.assertFalse("retry must not run before backoff elapses", job.runNow());

                    // After one global tick (1s = GLOBAL_CHECK_INTERVAL_MICROS << 1h): the deferral backoff
                    // fires and compacts the non-active partition cleanly.
                    setCurrentMicros(startMicros + 1_000_000L);
                    Assert.assertTrue("schema-change deferral must retry on the backoff, not wait CLEANUP EVERY 1h", job.runNow());
                    drainWalAndMatViewQueues(hookEngine);

                    Assert.assertFalse(hookEngine.getTableSequencerAPI().isSuspended(viewToken));
                    assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv'")
                            .withEngine(hookEngine).withContext(hookCtx).noLeakCheck().noRandomAccess()
                            .returns("view_status\tinvalidation_reason\nvalid\t\n");
                    assertQuery("SELECT name, numRows FROM table_partitions('mv') ORDER BY name")
                            .withEngine(hookEngine).withContext(hookCtx).noLeakCheck().expectSize().returns("""
                                    name\tnumRows
                                    2024-01-01\t1
                                    2024-01-02\t1
                                    """);
                    hookEngine.execute("ALTER MATERIALIZED VIEW mv DROP EXPIRE", hookCtx);
                    drainWalAndMatViewQueues(hookEngine);
                    assertQuery("SELECT a, c, ts FROM mv ORDER BY ts")
                            .withEngine(hookEngine).withContext(hookCtx).timestamp("ts").noLeakCheck().expectSize().returns("""
                                    a\tc\tts
                                    42\t777\t2024-01-01T02:00:00.000000Z
                                    99\t888\t2024-01-02T01:00:00.000000Z
                                    """);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCompiledDropColumnRunAgainAfterPolicyChange() throws Exception {
        assertMemoryLeak(() -> {
            // the policy hides A 1.0 and B 0.5, and reads v only
            createPassthroughView("EXPIRE ROWS WHEN v < 1.5");
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("mv");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery dropColumn = compiler.compile("ALTER MATERIALIZED VIEW mv DROP COLUMN w", sqlExecutionContext);
                // the new policy reads w, and hides B 3.0 and B 0.5
                execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN w > 25.0");
                drainWalAndMatViewQueues();
                assertExpireClause("w > 25.0");

                final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                try (OperationFuture future = dropColumn.execute(sqlExecutionContext, null, false)) {
                    future.await();
                    Assert.fail("the compiled DROP COLUMN must ask for a fresh compile after the policy changed");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertEquals(
                            "cached statement cannot be used because the EXPIRE ROWS policy of the materialized view has changed [view=mv]",
                            e.getFlyweightMessage()
                    );
                }
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                // the refused statement leaves the view's mapping as it was
                assertMapping("mv", "", "");
                // the fresh compile refuses the column
                assertDropColumnRefused("mv", "w", 2);
                assertColumns("mv", """
                        column\ttype
                        k\tSYMBOL
                        v\tDOUBLE
                        w\tDOUBLE
                        ts\tTIMESTAMP
                        """);

                // back to a policy equal to the one the statement compiled against, the statement runs as compiled
                execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 1.5");
                drainWalAndMatViewQueues();
                try (OperationFuture future = dropColumn.execute(sqlExecutionContext, null, false)) {
                    future.await();
                }
                // the view's SQL, SELECT *, still produces w, which no view column takes from now on
                assertMapping("mv", "", "w");
                drainWalAndMatViewQueues();
                assertColumns("mv", """
                        column\ttype
                        k\tSYMBOL
                        v\tDOUBLE
                        ts\tTIMESTAMP
                        """);

                // A table's DROP COLUMN that the same compiler compiles next checks no policy.
                execute(compiler, "ALTER TABLE base DROP COLUMN w");
            }
            execute("INSERT INTO base VALUES ('C', 5.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertExpireClause("v < 1.5");
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t2.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t2024-01-03T00:00:00.000000Z
                    C\t5.0\t2024-01-05T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testCompiledSetExpireRunAgainAfterViewColumnChange() throws Exception {
        assertMemoryLeak(() -> {
            createPassthroughView("EXPIRE ROWS WHEN v < 1.5");
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("mv");
            try (
                    SqlCompiler setExpireCompiler = engine.getSqlCompiler();
                    SqlCompiler dropExpireCompiler = engine.getSqlCompiler()
            ) {
                final CompiledQuery setExpire = setExpireCompiler.compile("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN w > 25.0", sqlExecutionContext);
                final CompiledQuery dropExpire = dropExpireCompiler.compile("ALTER MATERIALIZED VIEW mv DROP EXPIRE", sqlExecutionContext);
                // the DROP COLUMN waits in the view's WAL
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN w");

                final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                try (OperationFuture future = setExpire.execute(sqlExecutionContext, null, false)) {
                    future.await();
                    Assert.fail("the compiled SET EXPIRE must ask for a fresh compile after a view column change");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table schema has changed [table=mv");
                }
                Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                // the fresh compile refuses the policy
                assertSetExpireRefused("WHEN w > 25.0", "invalid EXPIRE ROWS predicate: Invalid column: w");

                // DROP EXPIRE reads no column, so it runs as compiled
                try (OperationFuture future = dropExpire.execute(sqlExecutionContext, null, false)) {
                    future.await();
                }
                Assert.assertEquals(seqTxn + 1, engine.getTableSequencerAPI().lastTxn(viewToken));
            }
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertExpireClause("");
            execute("INSERT INTO base VALUES ('C', 5.0, 50.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            // without a policy, a read of the view sees every row and knows their count
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    k\tv\tts
                    A\t1.0\t2024-01-01T00:00:00.000000Z
                    A\t2.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t2024-01-03T00:00:00.000000Z
                    B\t0.5\t2024-01-04T00:00:00.000000Z
                    C\t5.0\t2024-01-05T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropColumnAllowedAfterDropExpire() throws Exception {
        assertMemoryLeak(() -> {
            createSampledView("EXPIRE ROWS WHEN price < 3.0");
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().returns(SAMPLED_VISIBLE);
            assertDropColumnRefused("price_1h", "price", 2);

            execute("ALTER MATERIALIZED VIEW price_1h DROP EXPIRE");
            // The DROP EXPIRE waits in the view's WAL, so reads of the view still apply the policy.
            assertDropColumnFails("price_1h", "price");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            drainWalAndMatViewQueues();
            // Without the policy the bucket the policy hid (b at 2.5) is visible again.
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns("""
                    ts\tsym\tamount
                    2024-01-01T00:00:00.000000Z\ta\t30.0
                    2024-01-01T00:00:00.000000Z\tb\t20.0
                    2024-01-01T01:00:00.000000Z\ta\t40.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testDropColumnAllowedAfterSetExpireStopsReadingIt() throws Exception {
        assertMemoryLeak(() -> {
            createSampledView("EXPIRE ROWS WHEN price < 3.0 AND amount > 15.0");
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().returns(SAMPLED_VISIBLE);
            // A predicate over two columns reads both.
            assertDropColumnRefused("price_1h", "price", 2);
            assertDropColumnRefused("price_1h", "amount", 2);

            execute("ALTER MATERIALIZED VIEW price_1h SET EXPIRE ROWS WHEN amount > 35.0");
            // The SET EXPIRE waits in the view's WAL, so reads of the view still apply the policy that reads price.
            assertDropColumnFails("price_1h", "price");
            drainWalAndMatViewQueues();
            assertDropColumnRefused("price_1h", "amount", 2);
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN price");
            drainWalAndMatViewQueues();
            // The new policy hides the bucket whose amount is above 35 (a at 01:00).
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().returns("""
                    ts\tsym\tamount
                    2024-01-01T00:00:00.000000Z\ta\t30.0
                    2024-01-01T00:00:00.000000Z\tb\t20.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testDropColumnNamedOnlyAsTextOrCallInPolicyAllowed() throws Exception {
        // The policy names abs as a function and sym as a string, and reads neither column.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, v DOUBLE, abs DOUBLE, note VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, 10.0, 'keep', '2024-01-01T00:00:00.000000Z'),
                    ('b', -3.0, 20.0, 'keep', '2024-01-02T00:00:00.000000Z'),
                    ('c', 1.5, 30.0, 'sym', '2024-01-03T00:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS WHEN abs(v) > 2.0 OR note = 'sym'");
            drainWalAndMatViewQueues();
            // b expires on |v| > 2, c on its note
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    sym\tv\tabs\tnote\tts
                    a\t1.0\t10.0\tkeep\t2024-01-01T00:00:00.000000Z
                    """);
            assertDropColumnRefused("mv", "v", 1);
            assertDropColumnRefused("mv", "note", 1);

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN abs");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN sym");
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    v\tnote\tts
                    1.0\tkeep\t2024-01-01T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropColumnLexicalCheckEdges() throws Exception {
        // The check looks for the column's name among the policy's tokens and errs on the side of refusal (design
        // section 11, rule 8): a name the policy uses as a type in a cast, as a keyword or as the view's prefix counts
        // as read. A name followed by '(' is a function call, also with a comment or a line break before the
        // parenthesis, and does not count.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, v DOUBLE, \"long\" DOUBLE, mv DOUBLE, \"and\" DOUBLE, abs DOUBLE, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 1.0, 10.0, 20.0, 30.0, 40.0, '2024-01-01T00:00:00.000000Z'),
                    ('B', -3.0, 11.0, 21.0, 31.0, 41.0, '2024-01-02T00:00:00.000000Z'),
                    ('C', 5.0, 12.0, 22.0, 32.0, 42.0, '2024-01-03T00:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base)");
            drainWalAndMatViewQueues();
            // the policy reads v and k: B and C expire, |v| is above 2 and k is not A
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN abs /* a call */ (v::long) > 2 AND k <> 'A'");
            drainWalAndMatViewQueues();
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tlong\tmv\tand\tabs\tts
                    A\t1.0\t10.0\t20.0\t30.0\t40.0\t2024-01-01T00:00:00.000000Z
                    """);
            assertDropColumnRefused("mv", "v", 1);
            assertDropColumnRefused("mv", "k", 1);
            // a type name in a cast and a keyword count as read
            assertDropColumnRefused("mv", "\"long\"", 1);
            assertDropColumnRefused("mv", "\"and\"", 1);
            // abs is a call, with a comment before its parenthesis
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN abs");
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tlong\tmv\tand\tts
                    A\t1.0\t10.0\t20.0\t30.0\t2024-01-01T00:00:00.000000Z
                    """);

            // A window policy that reads v with the view's name as a prefix, and calls abs across a line break. No row
            // has |v| below its key's maximum v, so every row stays.
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN abs DOUBLE");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN abs\n(mv.v) < max(mv.v) OVER (PARTITION BY k)");
            drainWalAndMatViewQueues();
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tlong\tmv\tand\tts\tabs
                    A\t1.0\t10.0\t20.0\t30.0\t2024-01-01T00:00:00.000000Z\tnull
                    B\t-3.0\t11.0\t21.0\t31.0\t2024-01-02T00:00:00.000000Z\tnull
                    C\t5.0\t12.0\t22.0\t32.0\t2024-01-03T00:00:00.000000Z\tnull
                    """);
            // the view's prefix counts as read
            assertDropColumnRefused("mv", "mv", 3);
            assertDropColumnRefused("mv", "v", 3);
            assertDropColumnRefused("mv", "k", 3);
            // the columns the new policy does not name drop
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN abs");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN \"long\"");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN \"and\"");
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tmv\tts
                    A\t1.0\t20.0\t2024-01-01T00:00:00.000000Z
                    B\t-3.0\t21.0\t2024-01-02T00:00:00.000000Z
                    C\t5.0\t22.0\t2024-01-03T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropColumnNonAsciiNameMatchedIgnoringCase() throws Exception {
        // The policy and the statement name the columns in any letter case, quoted or not; the error names the
        // column as the view has it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, \"Ärger\" DOUBLE, \"Ωmega\" DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.5, 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.5, 3.0, '2024-01-01T00:20:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN \"ärger\" < 2.0 AND ωMEGA < 2.0");
            drainWalAndMatViewQueues();
            assertExpireClause("\"ärger\" < 2.0 AND ωMEGA < 2.0");
            // a expires: 1.5 < 2.0 and 1.0 < 2.0
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    sym\tÄrger\tΩmega\tts
                    b\t2.5\t3.0\t2024-01-01T00:20:00.000000Z
                    """);
            for (String column : new String[]{"ÄRGER", "\"ÄRGER\"", "Ärger", "ärger", "\"ärger\""}) {
                assertDropColumnRefused("mv", column, 1);
                assertExceptionNoLeakCheck(
                        "ALTER MATERIALIZED VIEW mv DROP COLUMN " + column,
                        39,
                        "the EXPIRE ROWS policy of the materialized view reads the column [column=Ärger]"
                );
            }
            for (String column : new String[]{"ΩMEGA", "ωmega", "\"ωMEGA\"", "Ωmega"}) {
                assertDropColumnRefused("mv", column, 1);
                assertExceptionNoLeakCheck(
                        "ALTER MATERIALIZED VIEW mv DROP COLUMN " + column,
                        39,
                        "the EXPIRE ROWS policy of the materialized view reads the column [column=Ωmega]"
                );
            }
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN SYM");
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertQuery("mv").timestamp("ts").noLeakCheck().returns("""
                    Ärger\tΩmega\tts
                    2.5\t3.0\t2024-01-01T00:20:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropColumnRefusedAfterRestart() throws Exception {
        // The check reads the policy from the metadata a restarted engine loads.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.5, 20.0, '2024-01-01T00:20:00.000000Z'),
                    ('a', 3.5, 30.0, '2024-01-01T00:30:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS KEEP LATEST PARTITION BY sym");
            drainWalAndMatViewQueues();
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine restarted = new CairoEngine(configuration);
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(restarted)
            ) {
                restarted.load();
                restarted.buildViewGraphs();
                final String sql = "ALTER MATERIALIZED VIEW mv DROP COLUMN sym";
                try {
                    restarted.execute(sql, context);
                    Assert.fail("the statement must fail: " + sql);
                } catch (SqlException e) {
                    Assert.assertEquals(sql.indexOf("sym", sql.indexOf("COLUMN")), e.getPosition());
                    TestUtils.assertEquals(
                            "the EXPIRE ROWS policy of the materialized view reads the column [column=sym], change the policy "
                                    + "with SET EXPIRE or remove it with DROP EXPIRE first, and retry once that has applied",
                            e.getFlyweightMessage()
                    );
                }
                restarted.execute("ALTER MATERIALIZED VIEW mv DROP COLUMN amount", context);
                drainWalAndMatViewQueues(restarted);
                // the newest row of each sym: a at 3.5 and b at 2.5
                assertQuery("mv ORDER BY ts").withEngine(restarted).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns("""
                        sym\tprice\tts
                        b\t2.5\t2024-01-01T00:20:00.000000Z
                        a\t3.5\t2024-01-01T00:30:00.000000Z
                        """);
                assertQuery("SELECT view_status, expire_clause FROM materialized_views()").withEngine(restarted).withContext(context)
                        .noLeakCheck().noRandomAccess().returns("""
                                view_status\texpire_clause
                                valid\tKEEP LATEST PARTITION BY sym
                                """);
            }
        });
    }

    @Test
    public void testKeepLatestKeyNoLongerProducedByBaseDropColumn() throws Exception {
        // A passthrough view keeps a column the base drops, which reads NULL in the rows refreshed from then on. A
        // KEEP LATEST policy over it treats NULL as one more key: of the new rows, only the newest stays visible. The
        // design leaves the policy as it is.
        assertKeepLatestKeyNoLongerProduced("ALTER TABLE base DROP COLUMN k");
    }

    @Test
    public void testKeepLatestKeyNoLongerProducedBySqlChange() throws Exception {
        // The same through ALTER ... AS: the new SQL does not produce k, so k reads NULL in the rows refreshed from
        // then on.
        assertKeepLatestKeyNoLongerProduced("ALTER MATERIALIZED VIEW mv AS (SELECT v, w, ts FROM base)");
    }

    @Test
    public void testSetExpireOverPendingDropAndReAddWithOtherType() throws Exception {
        // The view drops price and adds it back as LONG, and both statements wait in the view's WAL. SET EXPIRE checks a
        // scalar policy against the column as the view's sequencer metadata has it, the LONG, and a KEEP policy's read
        // probe against the applied DOUBLE; either way the column exists once the statements apply.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.5, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.5, '2024-01-01T00:20:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("mv");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN price");
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN price LONG");
            try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
                Assert.assertEquals(ColumnType.DOUBLE, metadata.getColumnType("price"));
            }
            // 'x' is a CHAR, which a DOUBLE takes and a LONG does not
            assertSetExpireRefused("WHEN price = 'x'", "invalid EXPIRE ROWS predicate: inconvertible value: x [CHAR -> LONG]");
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN price < 2");
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS KEEP LATEST PARTITION BY price");
            drainWalAndMatViewQueues();

            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertExpireClause("KEEP LATEST PARTITION BY price");
            // the re-added price is NULL in both rows, so the newest row is the latest of the one key
            assertQuery("mv").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tts\tprice
                    b\t2024-01-01T00:20:00.000000Z\tnull
                    """);
            // the refresh writes the base's DOUBLE price into the LONG column
            execute("INSERT INTO base VALUES ('c', 7.0, '2024-01-01T00:30:00.000000Z')");
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    sym\tts\tprice
                    b\t2024-01-01T00:20:00.000000Z\tnull
                    c\t2024-01-01T00:30:00.000000Z\t7
                    """);
        });
    }

    @Test
    public void testDropColumnReadByQuotedOrPrefixedNameRefused() throws Exception {
        // A column the policy reads under a quoted name, or with the view's name as a prefix.
        assertMemoryLeak(() -> {
            createPassthroughView("");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN \"V\" < max(mv.v) OVER (PARTITION BY mv.k)");
            drainWalAndMatViewQueues();
            // The policy hides every row below its key's maximum v: A at 1.0 and B at 0.5.
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tw\tts
                    A\t2.0\t20.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t30.0\t2024-01-03T00:00:00.000000Z
                    """);
            assertDropColumnRefused("mv", "v", 2);
            assertDropColumnRefused("mv", "k", 2);
            // the message names the column as the view has it
            assertExceptionNoLeakCheck(
                    "ALTER MATERIALIZED VIEW mv DROP COLUMN \"V\"",
                    39,
                    "the EXPIRE ROWS policy of the materialized view reads the column [column=v], change the policy with "
                            + "SET EXPIRE or remove it with DROP EXPIRE first, and retry once that has applied"
            );

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN w");
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t2.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t2024-01-03T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropColumnReadByKeepHighestRefused() throws Exception {
        assertMemoryLeak(() -> {
            createPassthroughView("EXPIRE ROWS KEEP HIGHEST ON v PARTITION BY k");
            // The view has not refreshed yet: the policy comes with CREATE. The policy reads the ranked column
            // and the key.
            assertDropColumnRefused("mv", "v", 2);
            assertDropColumnRefused("mv", "k", 2);
            // The highest v of each key: A at 2.0 and B at 3.0.
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tw\tts
                    A\t2.0\t20.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t30.0\t2024-01-03T00:00:00.000000Z
                    """);
            assertDropColumnRefused("mv", "v", 2);
            assertDropColumnRefused("mv", "k", 2);

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN w");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t2.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t2024-01-03T00:00:00.000000Z
                    """);
            assertViewValid("mv");
            // A new highest v of B reaches the view.
            execute("INSERT INTO base VALUES ('B', 9.0, 90.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t2.0\t2024-01-02T00:00:00.000000Z
                    B\t9.0\t2024-01-05T00:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testDropColumnReadByKeepLatestRefused() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (k SYMBOL, \"group key\" SYMBOL, \"select\" SYMBOL, v DOUBLE, ts TIMESTAMP) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('A', 'X', 'S', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('A', 'X', 'S', 2.0, '2024-01-02T00:00:00.000000Z'),
                    ('B', 'X', 'S', 3.0, '2024-01-03T00:00:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) EXPIRE ROWS KEEP LATEST PARTITION BY K, \"group key\", \"select\"");
            // The view has not refreshed yet: the policy comes with CREATE.
            assertDropColumnRefused("mv", "k", 2);
            // The newest row of each key: A at 2.0 and B at 3.0.
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    k\tgroup key\tselect\tv\tts
                    A\tX\tS\t2.0\t2024-01-02T00:00:00.000000Z
                    B\tX\tS\t3.0\t2024-01-03T00:00:00.000000Z
                    """);
            // The key is matched case-insensitively, and quoted and keyword names are keys like any other.
            assertDropColumnRefused("mv", "k", 2);
            assertDropColumnRefused("mv", "\"K\"", 2);
            assertDropColumnRefused("mv", "\"group key\"", 2);
            assertDropColumnRefused("mv", "\"select\"", 2);
            assertColumns("mv", """
                    column\ttype
                    k\tSYMBOL
                    group key\tSYMBOL
                    select\tSYMBOL
                    v\tDOUBLE
                    ts\tTIMESTAMP
                    """);

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN v");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    k\tgroup key\tselect\tts
                    A\tX\tS\t2024-01-02T00:00:00.000000Z
                    B\tX\tS\t2024-01-03T00:00:00.000000Z
                    """);
            assertViewValid("mv");
        });
    }

    @Test
    public void testDropColumnReadByKeepLowestTopNRefused() throws Exception {
        assertMemoryLeak(() -> {
            createPassthroughView("EXPIRE ROWS KEEP 2 LOWEST ON v");
            drainWalAndMatViewQueues();
            // The two lowest v of all rows: A at 1.0 and B at 0.5.
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tw\tts
                    A\t1.0\t10.0\t2024-01-01T00:00:00.000000Z
                    B\t0.5\t40.0\t2024-01-04T00:00:00.000000Z
                    """);
            assertDropColumnRefused("mv", "v", 2);

            // Without PARTITION BY the policy reads no key.
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN k");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    v\tw\tts
                    1.0\t10.0\t2024-01-01T00:00:00.000000Z
                    0.5\t40.0\t2024-01-04T00:00:00.000000Z
                    """);
            assertViewValid("mv");
        });
    }

    @Test
    public void testDropColumnReadByScalarPredicateRefused() throws Exception {
        assertMemoryLeak(() -> {
            createSampledView("EXPIRE ROWS WHEN price < 3.0");
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().returns(SAMPLED_VISIBLE);

            // A view WAL transaction that has not applied yet does not change the answer.
            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN extra INT");
            assertDropColumnRefused("price_1h", "price", 2);
            assertDropColumnRefused("price_1h", "PRICE", 2);
            assertColumns("price_1h", """
                    column\ttype
                    ts\tTIMESTAMP
                    sym\tSYMBOL
                    price\tDOUBLE
                    amount\tDOUBLE
                    extra\tINT
                    """);

            // A column the policy does not read drops as usual, and the policy still applies.
            execute("ALTER MATERIALIZED VIEW price_1h DROP COLUMN amount");
            drainWalAndMatViewQueues();
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().returns("""
                    ts\tsym\tprice\textra
                    2024-01-01T00:00:00.000000Z\ta\t3.5\tnull
                    2024-01-01T01:00:00.000000Z\ta\t4.5\tnull
                    """);
            // A base row reaches the view, which the policy still filters.
            execute("INSERT INTO base VALUES ('b', 5.5, 50.0, '2024-01-01T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewValid("price_1h");
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().returns("""
                    ts\tsym\tprice\textra
                    2024-01-01T00:00:00.000000Z\ta\t3.5\tnull
                    2024-01-01T01:00:00.000000Z\ta\t4.5\tnull
                    2024-01-01T01:00:00.000000Z\tb\t5.5\tnull
                    """);
        });
    }

    @Test
    public void testDropColumnReadByWindowPredicateRefused() throws Exception {
        assertMemoryLeak(() -> {
            createPassthroughView("EXPIRE ROWS WHEN v < max(v) OVER (PARTITION BY k)");
            drainWalAndMatViewQueues();
            // The policy hides every row below its key's maximum v: A at 1.0 and B at 0.5.
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tw\tts
                    A\t2.0\t20.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t30.0\t2024-01-03T00:00:00.000000Z
                    """);
            assertDropColumnRefused("mv", "v", 2);
            assertDropColumnRefused("mv", "k", 2);

            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN w");
            drainWalAndMatViewQueues();
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tts
                    A\t2.0\t2024-01-02T00:00:00.000000Z
                    B\t3.0\t2024-01-03T00:00:00.000000Z
                    """);
            assertViewValid("mv");
        });
    }

    @Test
    public void testSetExpireReadingColumnOfPendingAddColumnAccepted() throws Exception {
        assertMemoryLeak(() -> {
            createPassthroughView("");
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("mv");
            // The base gains x, which the view's SQL produces and the view takes by name once it has a column x.
            execute("ALTER TABLE base ADD COLUMN x DOUBLE");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN x DOUBLE");
            // The ADD COLUMN waits in the view's WAL.
            try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
                Assert.assertEquals(-1, metadata.getColumnIndexQuiet("x"));
            }
            // The read probe of a KEEP policy compiles against the view's applied columns, which lack x yet.
            assertSetExpireRefused("KEEP HIGHEST ON x", "invalid EXPIRE ROWS policy: Invalid column: x");
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN x > 5.0");
            execute("""
                    INSERT INTO base VALUES
                    ('C', 5.0, 50.0, '2024-01-05T00:00:00.000000Z', 1.0),
                    ('D', 6.0, 60.0, '2024-01-06T00:00:00.000000Z', 9.0)
                    """);
            drainWalAndMatViewQueues();

            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertExpireClause("x > 5.0");
            // The rows from before the ADD COLUMN read NULL x, which the policy keeps; D's x is above 5.
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    k\tv\tw\tts\tx
                    A\t1.0\t10.0\t2024-01-01T00:00:00.000000Z\tnull
                    A\t2.0\t20.0\t2024-01-02T00:00:00.000000Z\tnull
                    B\t3.0\t30.0\t2024-01-03T00:00:00.000000Z\tnull
                    B\t0.5\t40.0\t2024-01-04T00:00:00.000000Z\tnull
                    C\t5.0\t50.0\t2024-01-05T00:00:00.000000Z\t1.0
                    """);

            // Once the ADD COLUMN has applied, the KEEP policy over x is accepted.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS KEEP HIGHEST ON x");
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertExpireClause("KEEP HIGHEST ON x");
        });
    }

    @Test
    public void testSetExpireReadingColumnOfPendingDropColumnRefused() throws Exception {
        // Accepted, such a SET EXPIRE would fail when it applies and suspend the view's WAL.
        assertMemoryLeak(() -> {
            createPassthroughView("");
            drainWalAndMatViewQueues();
            final TableToken viewToken = engine.verifyTableName("mv");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN k");
            execute("ALTER MATERIALIZED VIEW mv DROP COLUMN w");
            // Both DROP COLUMN statements wait in the view's WAL.
            try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
                Assert.assertEquals(0, metadata.getColumnIndexQuiet("k"));
                Assert.assertEquals(2, metadata.getColumnIndexQuiet("w"));
            }
            assertSetExpireRefused("WHEN w > 25.0", "invalid EXPIRE ROWS predicate: Invalid column: w");
            assertSetExpireRefused("WHEN v > 2.5 AND K = 'B'", "invalid EXPIRE ROWS predicate: Invalid column: K");
            assertSetExpireRefused("KEEP LATEST PARTITION BY k", "invalid EXPIRE ROWS KEEP LATEST PARTITION BY column: k");
            assertSetExpireRefused("KEEP HIGHEST ON w", "invalid EXPIRE ROWS KEEP column: w");
            assertSetExpireRefused("KEEP 2 LOWEST ON v PARTITION BY k", "invalid EXPIRE ROWS KEEP LOWEST PARTITION BY column: k");
            // A policy over a column the view keeps passes.
            execute("ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS WHEN v < 1.5");
            drainWalAndMatViewQueues();

            // The view's WAL applied both DROP COLUMN statements and the SET EXPIRE, and goes on.
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertExpireClause("v < 1.5");
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    v\tts
                    2.0\t2024-01-02T00:00:00.000000Z
                    3.0\t2024-01-03T00:00:00.000000Z
                    """);
            // A base row reaches the view through the policy.
            execute("INSERT INTO base VALUES ('C', 7.0, 70.0, '2024-01-05T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertWalApplied(viewToken);
            assertViewValid("mv");
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().returns("""
                    v\tts
                    2.0\t2024-01-02T00:00:00.000000Z
                    3.0\t2024-01-03T00:00:00.000000Z
                    7.0\t2024-01-05T00:00:00.000000Z
                    """);
        });
    }

    private void assertKeepLatestKeyNoLongerProduced(String keyRemoval) throws Exception {
        assertMemoryLeak(() -> {
            createPassthroughView("EXPIRE ROWS KEEP LATEST PARTITION BY k");
            drainWalAndMatViewQueues();
            // the newest row of each key: A at 2.0 and B at 0.5
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    k\tv\tw\tts
                    A\t2.0\t20.0\t2024-01-02T00:00:00.000000Z
                    B\t0.5\t40.0\t2024-01-04T00:00:00.000000Z
                    """);
            execute(keyRemoval);
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base (v, w, ts) VALUES
                    (5.0, 50.0, '2024-01-05T00:00:00.000000Z'),
                    (6.0, 60.0, '2024-01-06T00:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertViewValid("mv");
            assertExpireClause("KEEP LATEST PARTITION BY k");
            assertWalApplied(engine.verifyTableName("mv"));
            // A and B keep their newest rows; of the rows with a NULL k, the newest stays
            assertQuery("mv ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns("""
                    k\tv\tw\tts
                    A\t2.0\t20.0\t2024-01-02T00:00:00.000000Z
                    B\t0.5\t40.0\t2024-01-04T00:00:00.000000Z
                    \t6.0\t60.0\t2024-01-06T00:00:00.000000Z
                    """);
        });
    }

    private void assertColumns(String viewName, String expected) throws Exception {
        assertQuery("SELECT \"column\", type FROM table_columns('" + viewName + "')")
                .noLeakCheck()
                .noRandomAccess()
                .returns(expected);
    }

    // Asserts the column mapping materialized_views() reports for the view.
    private void assertMapping(String viewName, String unmappedViewColumns, String ignoredQueryColumns) throws Exception {
        assertQuery("SELECT unmapped_view_columns, ignored_query_columns, unmapped_view_columns IS NULL unmapped_is_null, "
                + "ignored_query_columns IS NULL ignored_is_null FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("unmapped_view_columns\tignored_query_columns\tunmapped_is_null\tignored_is_null\n"
                        + unmappedViewColumns + '\t' + ignoredQueryColumns + "\tfalse\tfalse\n");
    }

    private void assertExpireClause(String expected) throws Exception {
        assertQuery("SELECT expire_clause FROM materialized_views()")
                .noLeakCheck()
                .noRandomAccess()
                .returns("expire_clause\n" + expected + '\n');
    }

    // The DROP COLUMN fails at the column name, with a message that names the policy and how to change it, and
    // writes nothing to the view's WAL.
    private void assertDropColumnFails(String viewName, String columnToken) throws Exception {
        final TableToken viewToken = engine.verifyTableName(viewName);
        final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        final String sql = "ALTER MATERIALIZED VIEW " + viewName + " DROP COLUMN " + columnToken;
        try {
            execute(sql);
            Assert.fail("the statement must fail: " + sql);
        } catch (SqlException e) {
            Assert.assertEquals(sql, sql.lastIndexOf(columnToken), e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "EXPIRE ROWS");
            TestUtils.assertContains(e.getFlyweightMessage(), "DROP EXPIRE");
        }
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
    }

    // The DROP COLUMN fails and writes nothing: the view keeps the column, stays valid and stays readable.
    private void assertDropColumnRefused(String viewName, String columnToken, int visibleRowCount) throws Exception {
        assertDropColumnFails(viewName, columnToken);
        drainWalAndMatViewQueues();
        assertViewValid(viewName);
        // Every read of the view goes through the policy's rewrite.
        assertQuery("SELECT count() FROM " + viewName)
                .expectSize()
                .noRandomAccess()
                .noLeakCheck()
                .returns("count\n" + visibleRowCount + "\n");
    }

    // ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS <policy> fails at compile, at the policy, and writes nothing to the
    // view's WAL.
    private void assertSetExpireRefused(String policy, String message) throws Exception {
        final TableToken viewToken = engine.verifyTableName("mv");
        final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        final String sql = "ALTER MATERIALIZED VIEW mv SET EXPIRE ROWS " + policy;
        // the error points at the first token of a WHEN predicate, or at KEEP
        final int position = policy.startsWith("WHEN ") ? sql.indexOf(policy) + "WHEN ".length() : sql.indexOf(policy);
        assertExceptionNoLeakCheck(sql, position, message);
        Assert.assertEquals(seqTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
    }

    private void assertMatchesBaseOracle(String expectedBaseSql, String actualViewSql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            TestUtils.assertSqlCursors(compiler, sqlExecutionContext, expectedBaseSql, actualViewSql, LOG);
        }
    }

    private static String getExpiryPredicate(CairoEngine targetEngine, TableToken viewToken) {
        try (TableMetadata metadata = targetEngine.getTableMetadata(viewToken)) {
            return metadata.getExpiryPredicate();
        }
    }

    private void assertViewValid(String viewName) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nvalid\t\n");
    }

    // The view's WAL is not suspended and has applied every transaction.
    private void assertWalApplied(TableToken viewToken) throws Exception {
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(viewToken));
        assertQuery("SELECT suspended, writerTxn = sequencerTxn applied FROM wal_tables() WHERE name = '" + viewToken.getTableName() + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("suspended\tapplied\nfalse\ttrue\n");
    }

    // Base rows (k, v, w, ts): A 1.0, A 2.0, B 3.0, B 0.5 on four days; a passthrough view with the policy.
    private static void createPassthroughView(String expireClause) throws SqlException {
        execute("CREATE TABLE base (k SYMBOL, v DOUBLE, w DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('A', 1.0, 10.0, '2024-01-01T00:00:00.000000Z'),
                ('A', 2.0, 20.0, '2024-01-02T00:00:00.000000Z'),
                ('B', 3.0, 30.0, '2024-01-03T00:00:00.000000Z'),
                ('B', 0.5, 40.0, '2024-01-04T00:00:00.000000Z')
                """);
        drainWalQueue();
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT * FROM base) " + expireClause);
    }

    // A SAMPLE BY view: buckets a@00:00 (3.5, 30.0), b@00:00 (2.5, 20.0) and a@01:00 (4.5, 40.0).
    private static void createSampledView(String expireClause) throws SqlException {
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('a', 1.5, 10.0, '2024-01-01T00:10:00.000000Z'),
                ('b', 2.5, 20.0, '2024-01-01T00:20:00.000000Z'),
                ('a', 3.5, 30.0, '2024-01-01T00:40:00.000000Z'),
                ('a', 4.5, 40.0, '2024-01-01T01:10:00.000000Z')
                """);
        drainWalQueue();
        execute("CREATE MATERIALIZED VIEW price_1h AS (" + SAMPLED_VIEW_SQL + ") PARTITION BY DAY " + expireClause);
        drainWalAndMatViewQueues();
    }
}
