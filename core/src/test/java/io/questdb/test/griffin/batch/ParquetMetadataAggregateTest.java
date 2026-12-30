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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Exhaustive tests for generic Parquet metadata-direct single-group aggregations
 * ({@code COUNT(*)}, {@code COUNT(col)}, {@code MIN(col)}, {@code MAX(col)}) on both
 * {@code read_parquet()} and {@code FORMAT PARQUET} tables across {@code mmap}, {@code io},
 * and {@code direct_io} read modes.
 */
public class ParquetMetadataAggregateTest extends AbstractCairoTest {
    private static final String[] ALL_MODES = {"mmap", "io", "direct_io"};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        super.tearDown();
    }

    @Test
    public void testAlterTableAddColumnAlterTypeTruncateAndFactoryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE alter_pq (
                        ts TIMESTAMP,
                        i INT,
                        l LONG,
                        d DOUBLE,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO alter_pq
                    SELECT
                        '2024-01-01T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE x::INT - 500 END,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE x * 100L END,
                        CASE WHEN x % 3 = 0 THEN NULL ELSE x * 0.5 END,
                        CASE WHEN x % 4 = 0 THEN NULL ELSE 's_' || x END
                    FROM long_sequence(2_000)
                    """);
            execute("INSERT INTO alter_pq VALUES ('2024-01-02T00:00:00', 1, 1, 1.0, 'a')");
            execute("ALTER TABLE alter_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("ALTER TABLE alter_pq DROP PARTITION LIST '2024-01-02'");

            // Add nullable and non-nullable columns after partition 1 is already Parquet.
            execute("ALTER TABLE alter_pq ADD COLUMN added_i INT");
            execute("ALTER TABLE alter_pq ADD COLUMN added_s SHORT");
            execute("ALTER TABLE alter_pq ADD COLUMN added_b BOOLEAN");
            execute("ALTER TABLE alter_pq ADD COLUMN added_v VARCHAR");
            execute("""
                    INSERT INTO alter_pq
                    SELECT
                        '2024-01-03T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L,
                        x::INT + 10_000,
                        x * 200L,
                        x * 1.25,
                        'p2_' || x,
                        CASE WHEN x % 2 = 0 THEN NULL ELSE (x + 50)::INT END,
                        (x % 100 + 1)::SHORT,
                        true,
                        CASE WHEN x % 3 = 0 THEN NULL ELSE 'av_' || x END
                    FROM long_sequence(1_500)
                    """);
            execute("INSERT INTO alter_pq VALUES ('2024-01-04T00:00:00', 1, 1, 1.0, 'a', 1, 1, true, 'z')");
            execute("ALTER TABLE alter_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            execute("ALTER TABLE alter_pq DROP PARTITION LIST '2024-01-04'");

            // Nullable added columns must skip absent partitions (contribute 0 to count, ignored by min/max).
            assertAllModesParity("SELECT min(added_i), max(added_i), count(added_i), count(added_v), count(*) FROM alter_pq");
            // Non-nullable added columns (SHORT/BOOLEAN) decode to 0/false in older partitions -> must fall back accurately!
            assertAllModesParity("SELECT min(added_s), max(added_s), count(added_s), min(added_b), max(added_b) FROM alter_pq");
            // Combined existing + added columns.
            assertAllModesParity("SELECT min(i), max(i), count(i), min(added_i), max(added_i), count(added_i), count(*) FROM alter_pq");

            // ALTER COLUMN TYPE: older Parquet partitions have INT, newer schema has LONG -> must fall back accurately!
            execute("ALTER TABLE alter_pq ALTER COLUMN i TYPE LONG");
            assertAllModesParity("SELECT min(i), max(i), count(i), count(*) FROM alter_pq");

            // Factory reuse across INSERT, TRUNCATE, and re-INSERT across all read modes.
            final String reuseSql = "SELECT min(l), max(l), count(l), min(d), max(d), count(d), count(*) FROM alter_pq";
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(reuseSql)) {
                    assertFactoryMatchesLegacy(factory, reuseSql);

                    execute("TRUNCATE TABLE alter_pq");
                    assertFactoryMatchesLegacy(factory, reuseSql);

                    execute("""
                            INSERT INTO alter_pq (ts, i, l, d, v)
                            SELECT
                                '2024-02-01T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L,
                                x,
                                -x * 10L,
                                x * 2.5,
                                'r_' || x
                            FROM long_sequence(500)
                            """);
                    execute("INSERT INTO alter_pq (ts, i, l, d, v) VALUES ('2024-02-02T00:00:00', 1, 1, 1.0, 'a')");
                    execute("ALTER TABLE alter_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-02-02'");
                    execute("ALTER TABLE alter_pq DROP PARTITION LIST '2024-02-02'");
                    assertFactoryMatchesLegacy(factory, reuseSql);
                }
            }
        });
    }

    @Test
    public void testEmptyAllNullPartialNullAndSingleRowShapes() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Empty FORMAT PARQUET table (0 rows)
            execute("""
                    CREATE TABLE empty_pq (
                        ts TIMESTAMP,
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        i INT,
                        ip IPV4,
                        l LONG,
                        dt DATE,
                        tns TIMESTAMP_NS,
                        f FLOAT,
                        d DOUBLE,
                        dec8 DECIMAL(2, 1),
                        dec64 DECIMAL(15, 2),
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String allAggs = """
                    SELECT
                        count(*),
                        min(b), max(b),
                        count(by), min(by), max(by),
                        count(sh), min(sh), max(sh),
                        count(ch), min(ch), max(ch),
                        count(i), min(i), max(i),
                        count(ip), min(ip), max(ip),
                        count(l), min(l), max(l),
                        count(dt), min(dt), max(dt),
                        count(tns), min(tns), max(tns),
                        count(f), min(f), max(f),
                        count(d), min(d), max(d),
                        count(dec8), min(dec8), max(dec8),
                        count(dec64), min(dec64), max(dec64),
                        count(v)
                    FROM %s
                    """;
            assertAllModesParity(String.format(allAggs, "empty_pq"));

            // 2. Single-row Parquet file and table
            execute("""
                    INSERT INTO empty_pq VALUES (
                        '2024-05-01T00:00:00'::TIMESTAMP,
                        true, 7::BYTE, -12::SHORT, 'Z', 42, '10.0.0.1'::IPV4, 1234567890123L,
                        '2024-05-01'::DATE, '2024-05-01T00:00:00.123456789Z'::TIMESTAMP_NS,
                        1.5f, -2.25d, 9.5m, 123456.78m, 'hello'
                    )
                    """);
            final String singleFile = "single_row_meta_agg.parquet";
            exportTableToParquet("empty_pq", singleFile, 100, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);
            assertAllModesParity(String.format(allAggs, "read_parquet('" + singleFile + "')"));

            execute("INSERT INTO empty_pq (ts) VALUES ('2024-05-02T00:00:00')");
            execute("ALTER TABLE empty_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-05-02'");
            execute("ALTER TABLE empty_pq DROP PARTITION LIST '2024-05-02'");
            assertAllModesParity(String.format(allAggs, "empty_pq"));

            // 3. Multi-RG file with RG0 all-NULL, RG1 non-NULL, RG2 partial-NULL, RG3 all-NULL
            execute("""
                    CREATE TABLE null_shapes AS (
                        SELECT
                            '2024-06-01T00:00:00'::TIMESTAMP + (x - 1) * 1_000_000L ts,
                            CASE
                                WHEN x <= 500 OR x > 1500 THEN NULL
                                WHEN x > 1000 AND x % 2 = 0 THEN NULL
                                ELSE (x - 800)::INT
                            END i_mixed,
                            NULL::INT i_all_null,
                            CASE
                                WHEN x <= 500 OR x > 1500 THEN NULL
                                ELSE (x * 1000L)
                            END l_mixed,
                            NULL::LONG l_all_null,
                            CASE
                                WHEN x <= 500 OR x > 1500 THEN NULL
                                ELSE (x * 0.25)
                            END d_mixed,
                            NULL::DOUBLE d_all_null,
                            NULL::VARCHAR v_all_null,
                            CASE WHEN x <= 500 THEN NULL ELSE 'v_' || x END v_mixed
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String nullFile = "null_shapes_meta_agg.parquet";
            exportTableToParquet("null_shapes", nullFile, 500, 1024, ParquetCompression.COMPRESSION_ZSTD, true);
            assertAllModesParity(
                    "SELECT count(*), count(i_mixed), min(i_mixed), max(i_mixed), count(i_all_null), min(i_all_null), max(i_all_null), "
                            + "count(l_mixed), min(l_mixed), max(l_mixed), count(l_all_null), min(l_all_null), max(l_all_null), "
                            + "count(d_mixed), min(d_mixed), max(d_mixed), count(d_all_null), min(d_all_null), max(d_all_null), "
                            + "count(v_all_null), count(v_mixed) FROM read_parquet('" + nullFile + "')"
            );

            // Convert null_shapes to FORMAT PARQUET too
            execute("INSERT INTO null_shapes (ts) VALUES ('2024-06-02T00:00:00')");
            execute("ALTER TABLE null_shapes CONVERT PARTITION TO PARQUET WHERE ts < '2024-06-02'");
            execute("ALTER TABLE null_shapes DROP PARTITION LIST '2024-06-02'");
            assertAllModesParity(
                    "SELECT count(*), count(i_mixed), min(i_mixed), max(i_mixed), count(i_all_null), min(i_all_null), max(i_all_null), "
                            + "count(l_mixed), min(l_mixed), max(l_mixed), count(d_mixed), min(d_mixed), max(d_mixed), "
                            + "count(v_all_null), count(v_mixed) FROM null_shapes"
            );
        });
    }

    @Test
    public void testExternalSentinelsNanInfDecimalAndNoStatsFallbackParity() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Existing external Parquet test fixtures with sentinels, decimals, and NaNs.
            copyResourceToRoot("/parquet/attached_int_sentinels.parquet", "attached_int_sentinels.parquet");
            copyResourceToRoot("/parquet/decimal_flba_physical.parquet", "decimal_flba_physical.parquet");
            copyResourceToRoot("/parquet/decimal_int_physical.parquet", "decimal_int_physical.parquet");
            copyResourceToRoot("/parquet/questdb_8_3_5_nan.parquet", "questdb_8_3_5_nan.parquet");

            // attached_int_sentinels.parquet has INT_MIN/LONG_MIN sentinel values -> must fall back and match LEGACY!
            assertAllModesParity(
                    "SELECT count(*), count(i), min(i), max(i), count(l), min(l), max(l) FROM read_parquet('attached_int_sentinels.parquet')"
            );
            // Decimal physical encodings (FLBA + INT32/INT64) — 8..64-bit metadata-direct + 128/256-bit fallback
            assertAllModesParity(
                    "SELECT count(*), count(d2), min(d2), max(d2), count(d4), min(d4), max(d4), "
                            + "count(d5), min(d5), max(d5), count(d9), min(d9), max(d9), "
                            + "count(d11), min(d11), max(d11), count(d18), min(d18), max(d18) "
                            + "FROM read_parquet('decimal_flba_physical.parquet')"
            );
            assertAllModesParity(
                    "SELECT count(*), count(d2), min(d2), max(d2), count(d4), min(d4), max(d4), "
                            + "count(d5), min(d5), max(d5), count(d9), min(d9), max(d9), "
                            + "count(d11), min(d11), max(d11), count(d18), min(d18), max(d18) "
                            + "FROM read_parquet('decimal_int_physical.parquet')"
            );
            assertAllModesParity(
                    "SELECT count(*), count(d25), min(d25), max(d25), count(d40), min(d40), max(d40) "
                            + "FROM read_parquet('decimal_flba_physical.parquet')"
            );
            // QuestDB 8.3.5 NaN file
            assertAllModesParity(
                    "SELECT count(*), count(d), min(d), max(d), count(f), min(f), max(f) FROM read_parquet('questdb_8_3_5_nan.parquet')"
            );

            // 2. +/-Infinity, NaN, -0.0, and (char) 0 in QuestDB-written Parquet -> must fall back cleanly!
            execute("""
                    CREATE TABLE special_vals (
                        ts TIMESTAMP,
                        f_inf FLOAT,
                        d_inf DOUBLE,
                        d_neg_zero DOUBLE,
                        ch_zero CHAR,
                        i INT
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO special_vals VALUES
                        ('2024-07-01T00:00:01', 1.5f, 2.5d, -0.0d, 'A', 10),
                        ('2024-07-01T00:00:02', 1.0f / 0.0f, 1.0d / 0.0d, 0.0d, 0::CHAR, 20),
                        ('2024-07-01T00:00:03', -1.0f / 0.0f, -1.0d / 0.0f, 5.0d, 'Z', -5),
                        ('2024-07-01T00:00:04', NULL, NULL, NULL, NULL, NULL)
                    """);
            final String specialFile = "special_vals_meta_agg.parquet";
            exportTableToParquet("special_vals", specialFile, 2, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);
            assertAllModesParity(
                    "SELECT count(*), count(f_inf), min(f_inf), max(f_inf), count(d_inf), min(d_inf), max(d_inf), "
                            + "count(d_neg_zero), min(d_neg_zero), max(d_neg_zero), count(ch_zero), min(ch_zero), max(ch_zero), "
                            + "count(i), min(i), max(i) FROM read_parquet('" + specialFile + "')"
            );

            // Also test as FORMAT PARQUET table
            execute("INSERT INTO special_vals (ts) VALUES ('2024-07-02T00:00:00')");
            execute("ALTER TABLE special_vals CONVERT PARTITION TO PARQUET WHERE ts < '2024-07-02'");
            execute("ALTER TABLE special_vals DROP PARTITION LIST '2024-07-02'");
            assertAllModesParity(
                    "SELECT count(*), count(f_inf), min(f_inf), max(f_inf), count(d_inf), min(d_inf), max(d_inf), "
                            + "count(d_neg_zero), min(d_neg_zero), max(d_neg_zero), count(ch_zero), min(ch_zero), max(ch_zero) "
                            + "FROM special_vals"
            );

            // 3. Parquet file written WITHOUT statistics -> must fall back cleanly!
            final String noStatsFile = "no_stats_meta_agg.parquet";
            execute("""
                    CREATE TABLE no_stats_src AS (
                        SELECT
                            '2024-08-01T00:00:00'::TIMESTAMP + x * 1_000_000L ts,
                            (x - 100)::INT i,
                            x * 10L l,
                            x * 0.5 d
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            exportTableToParquet("no_stats_src", noStatsFile, 250, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, false);
            assertAllModesParity(
                    "SELECT count(*), count(i), min(i), max(i), count(l), min(l), max(l), count(d), min(d), max(d) "
                            + "FROM read_parquet('" + noStatsFile + "')"
            );
        });
    }

    @Test
    public void testFaultInjectionOomAndCircuitBreakerZeroLeaks() throws Exception {
        final AtomicBoolean failNextPmOpen = new AtomicBoolean();
        final AtomicBoolean failNextPmRead = new AtomicBoolean();
        final ConcurrentHashMap<Long, Boolean> openPmFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openPmFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_pm") && failNextPmOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRO(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "_pm")) {
                    openPmFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long openRODirect(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_pm") && failNextPmOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRODirect(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "_pm")) {
                    openPmFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "_pm") && failNextPmOpen.compareAndSet(true, false)) {
                    return -1;
                }
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, "_pm")) {
                    openPmFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (openPmFds.containsKey(fd) && failNextPmRead.compareAndSet(true, false)) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(2, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(faultFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE fault_pq AS (
                            SELECT
                                '2024-04-01T00:00:00'::TIMESTAMP + ((x - 1) / 1_000) * 86_400_000_000L + ((x - 1) % 1_000) * 1_000L ts,
                                x::INT i,
                                x * 10L l
                            FROM long_sequence(3_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("INSERT INTO fault_pq VALUES ('2024-04-05T00:00:00', 1, 1)", context);
                engine.execute("ALTER TABLE fault_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-04-05'", context);
                engine.execute("ALTER TABLE fault_pq DROP PARTITION LIST '2024-04-05'", context);

                final String sql = "SELECT min(i), max(i), count(i), min(l), max(l), count(*) FROM fault_pq";
                final StringSink expected = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);

                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                context.setQueryEngine(QueryEngine.BATCH);

                // 1. Tripped circuit breaker fails cleanly without leaking
                final AtomicBoolean cancelTripped = new AtomicBoolean(true);
                final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public boolean checkIfTripped() {
                        return cancelTripped.get() || super.checkIfTripped();
                    }

                    @Override
                    public int getState() {
                        return cancelTripped.get() ? STATE_CANCELLED : super.getState();
                    }

                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        if (cancelTripped.get()) {
                            throw CairoException.queryCancelled(-1);
                        }
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                };
                try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 2)) {
                    cancelCtx.with(context.getSecurityContext(), null, null, -1, cb);
                    cancelCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, cancelCtx).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected cancellation exception");
                    } catch (CairoException expectedErr) {
                        Assert.assertTrue(expectedErr.isInterruption());
                    }
                    assertZeroTrackedMemory(cancelCtx);
                }

                // 2. Inject _pm open failure and read failure -> must fail cleanly with 0 leaked FDs
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    failNextPmOpen.set(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected _pm open failure");
                    } catch (CairoException expectedErr) {
                        // expected
                    }
                    Assert.assertTrue("leaked _pm FDs after open failure", openPmFds.isEmpty());
                    assertZeroTrackedMemory(context);

                    failNextPmRead.set(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("expected _pm read failure");
                    } catch (CairoException expectedErr) {
                        // expected
                    }
                    Assert.assertTrue("leaked _pm FDs after read failure", openPmFds.isEmpty());
                    assertZeroTrackedMemory(context);

                    // 3. Subsequent clean execution on the SAME factory succeeds!
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                    Assert.assertTrue("leaked _pm FDs after clean execution", openPmFds.isEmpty());
                    assertZeroTrackedMemory(context);
                }
            } finally {
                failNextPmOpen.set(false);
                failNextPmRead.set(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testFormatParquetTableAllTypesZeroDataReadsAndMixedFallback() throws Exception {
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicInteger dataParquetOpens = new AtomicInteger();
        final AtomicInteger pmOpens = new AtomicInteger();
        final AtomicInteger anyMmaps = new AtomicInteger();
        final TestFilesFacadeImpl trackingFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (counting.get()) {
                    anyMmaps.incrementAndGet();
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                recordOpen(name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                recordOpen(name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                recordOpen(name);
                return super.openRONoCache(name);
            }

            private void recordOpen(LPSZ name) {
                if (!counting.get()) {
                    return;
                }
                if (Utf8s.endsWithAscii(name, "data.parquet")) {
                    dataParquetOpens.incrementAndGet();
                } else if (Utf8s.endsWithAscii(name, "_pm")) {
                    pmOpens.incrementAndGet();
                }
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(2, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(trackingFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE fmt_pq (
                            ts TIMESTAMP,
                            b BOOLEAN,
                            by BYTE,
                            sh SHORT,
                            ch CHAR,
                            i INT,
                            ip IPV4,
                            l LONG,
                            dt DATE,
                            tns TIMESTAMP_NS,
                            f FLOAT,
                            d DOUBLE,
                            dec16 DECIMAL(4, 2),
                            dec64 DECIMAL(15, 2),
                            v VARCHAR,
                            s SYMBOL
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        INSERT INTO fmt_pq
                        SELECT
                            '2024-03-01T00:00:00'::TIMESTAMP + ((x - 1) / 2_000) * 86_400_000_000L + ((x - 1) % 2_000) * 1_000L,
                            (x % 2 = 0),
                            ((x % 200) - 100)::BYTE,
                            ((x % 10_000) - 5_000)::SHORT,
                            (65 + (x % 26))::CHAR,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 7 - 50_000)::INT END,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x::INT + 1)::IPV4 END,
                            CASE WHEN x % 17 = 0 THEN NULL ELSE (x * 1_000_000L - 5_000_000_000L) END,
                            CASE WHEN x % 19 = 0 THEN NULL ELSE ('2020-01-01'::DATE + (x % 1_000) * 86_400_000L) END,
                            CASE WHEN x % 23 = 0 THEN NULL ELSE ('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + x * 1_000_000_000L) END,
                            CASE WHEN x % 29 = 0 THEN NULL ELSE ((x % 500) - 250.5)::FLOAT END,
                            CASE WHEN x % 31 = 0 THEN NULL ELSE ((x % 1_000) - 500.25)::DOUBLE END,
                            CASE WHEN x % 37 = 0 THEN NULL ELSE (((x % 180) - 90) * 0.5)::DECIMAL(4, 2) END,
                            CASE WHEN x % 41 = 0 THEN NULL ELSE (((x - 4_000) * 100 + (x % 100)) * 0.01)::DECIMAL(15, 2) END,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE 'val_' || x END,
                            CASE WHEN x % 6 = 0 THEN NULL ELSE 'sym_' || (x % 50) END
                        FROM long_sequence(8_000)
                        """, context);

                final String sql = """
                        SELECT
                            count(*),
                            min(b), max(b),
                            count(by), min(by), max(by),
                            count(sh), min(sh), max(sh),
                            count(ch), min(ch), max(ch),
                            count(i), min(i), max(i),
                            count(ip), min(ip), max(ip),
                            count(l), min(l), max(l),
                            count(dt), min(dt), max(dt),
                            count(tns), min(tns), max(tns),
                            count(f), min(f), max(f),
                            count(d), min(d), max(d),
                            count(dec16), min(dec16), max(dec16),
                            count(dec64), min(dec64), max(dec64),
                            count(v), count(s)
                        FROM fmt_pq
                        """;

                // 1. All-NATIVE table -> falls back cleanly across all modes
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    assertMatchesLegacy(compiler, context, sql);
                }

                // 2. Mixed NATIVE + PARQUET (2 Parquet, 2 Native) -> falls back cleanly across all modes
                engine.execute("ALTER TABLE fmt_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-03-03'", context);
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    assertMatchesLegacy(compiler, context, sql);
                }

                // 3. All-PARQUET (4 partitions) -> metadata-direct path reads ONLY _pm, ZERO data.parquet opens!
                engine.execute("INSERT INTO fmt_pq (ts) VALUES ('2024-03-10T00:00:00')", context);
                engine.execute("ALTER TABLE fmt_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-03-10'", context);
                engine.execute("ALTER TABLE fmt_pq DROP PARTITION LIST '2024-03-10'", context);

                for (String mode : new String[]{"io", "direct_io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    dataParquetOpens.set(0);
                    pmOpens.set(0);
                    anyMmaps.set(0);
                    assertMatchesLegacyCounting(compiler, context, sql, counting);
                    Assert.assertEquals("mode=" + mode + " must open 0 data.parquet files on metadata-direct hit", 0, dataParquetOpens.get());
                    Assert.assertEquals("mode=" + mode + " must open 4 _pm files (1 per partition)", 4, pmOpens.get());
                    Assert.assertEquals("mode=" + mode + " must perform 0 mmaps", 0, anyMmaps.get());
                }

                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                assertMatchesLegacy(compiler, context, sql);
            } finally {
                counting.set(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testReadParquetAllTypesAndZeroDataChunkReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE rp_src (
                        ts TIMESTAMP,
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        i INT,
                        ip IPV4,
                        l LONG,
                        dt DATE,
                        tns TIMESTAMP_NS,
                        f FLOAT,
                        d DOUBLE,
                        dec16 DECIMAL(4, 2),
                        dec64 DECIMAL(15, 2),
                        v VARCHAR,
                        s SYMBOL,
                        pad VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO rp_src
                    SELECT
                        '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000_000L,
                        (x % 3 = 0),
                        ((x % 200) - 100)::BYTE,
                        ((x % 20_000) - 10_000)::SHORT,
                        (65 + (x % 26))::CHAR,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 13 - 20_000)::INT END,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE (x::INT + 10)::IPV4 END,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 99_999L - 10_000_000L) END,
                        CASE WHEN x % 13 = 0 THEN NULL ELSE ('2022-01-01'::DATE + (x % 365) * 86_400_000L) END,
                        CASE WHEN x % 17 = 0 THEN NULL ELSE ('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + x * 5_000_000L) END,
                        CASE WHEN x % 19 = 0 THEN NULL ELSE ((x % 1_000) - 500.5)::FLOAT END,
                        CASE WHEN x % 23 = 0 THEN NULL ELSE ((x % 2_000) - 1000.25)::DOUBLE END,
                        CASE WHEN x % 29 = 0 THEN NULL ELSE (((x % 180) - 90) * 0.5)::DECIMAL(4, 2) END,
                        CASE WHEN x % 31 = 0 THEN NULL ELSE (((x - 5_000) * 100 + (x % 100)) * 0.01)::DECIMAL(15, 2) END,
                        CASE WHEN x % 5 = 0 THEN NULL ELSE 'str_' || x END,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE 'sym_' || (x % 20) END,
                        'padding_payload_text_to_make_data_chunks_much_larger_than_footer_' || x
                    FROM long_sequence(12_000)
                    """);
            final String file = "rp_all_types_meta_agg.parquet";
            exportTableToParquet("rp_src", file, 1_500, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);

            final String metaSql = "SELECT count(*), min(b), max(b), count(by), min(by), max(by), "
                    + "count(sh), min(sh), max(sh), count(ch), min(ch), max(ch), "
                    + "count(i), min(i), max(i), count(ip), min(ip), max(ip), "
                    + "count(l), min(l), max(l), count(dt), min(dt), max(dt), "
                    + "count(tns), min(tns), max(tns), count(f), min(f), max(f), "
                    + "count(d), min(d), max(d), count(dec16), min(dec16), max(dec16), "
                    + "count(dec64), min(dec64), max(dec64), count(v), count(s), count(pad) "
                    + "FROM read_parquet('" + file + "')";
            assertAllModesParity(metaSql);

            // Verify zero column-chunk data reads in io and direct_io: READ_BYTES of metadata-direct query
            // must be dramatically smaller than a full-scan aggregate over the same columns (e.g. sum(l), sum(length(pad))).
            final String fullScanSql = "SELECT sum(i), sum(l), sum(length(pad)) FROM read_parquet('" + file + "')";
            for (String mode : new String[]{"io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final PlanAnalysis metaEv = runAndVerifyWithMetrics(metaSql);
                final PlanAnalysis fullEv = runAndVerifyWithMetrics(fullScanSql);
                final long metaBytes = metaEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                final long fullBytes = fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                Assert.assertTrue(
                        "metadata-direct read_parquet() in " + mode + " must read far fewer bytes than full scan "
                                + "[metaBytes=" + metaBytes + ", fullBytes=" + fullBytes + ']',
                        metaBytes < fullBytes / 10
                );
            }
        });
    }

    @Test
    public void testSqlContextsAndNonBypassGuards() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ctx_src AS (
                        SELECT
                            '2024-09-01T00:00:00'::TIMESTAMP + x * 1_000_000L ts,
                            (x % 10)::INT grp,
                            CASE WHEN x % 8 = 0 THEN NULL ELSE (x * 3 - 500)::INT END a,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 7L - 1_000L) END b,
                            CASE WHEN x % 4 = 0 THEN NULL ELSE 'v_' || (x % 50) END c
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "ctx_guards_meta_agg.parquet";
            exportTableToParquet("ctx_src", file, 500, 1024, ParquetCompression.COMPRESSION_ZSTD, true);

            // Convert ctx_src to FORMAT PARQUET as well so we verify both read_parquet() and FORMAT PARQUET.
            execute("INSERT INTO ctx_src VALUES ('2024-09-02T00:00:00', 0, 1, 1, 'x')");
            execute("ALTER TABLE ctx_src CONVERT PARTITION TO PARQUET WHERE ts < '2024-09-02'");
            execute("ALTER TABLE ctx_src DROP PARTITION LIST '2024-09-02'");

            final String[] sources = {"read_parquet('" + file + "')", "ctx_src"};
            for (String src : sources) {
                // 1. Subquery & CTE with column reordering / renaming projection (tests column remapping!)
                assertAllModesParity(
                        "SELECT min(y), max(x), count(z), count(*) FROM (SELECT b AS x, a AS y, c AS z FROM " + src + ")"
                );
                assertAllModesParity(
                        "WITH cte AS (SELECT c AS c1, a AS a1, b AS b1 FROM " + src + ") "
                                + "SELECT count(c1), min(b1), max(a1), count(*) FROM cte"
                );
                // 2. HAVING above single-group aggregate (both matching and filtering out the 1 row)
                assertAllModesParity("SELECT min(a), max(b), count(*) FROM " + src + " HAVING count(*) > 100");
                assertAllModesParity("SELECT min(a), max(b), count(*) FROM " + src + " HAVING count(*) > 100_000");
                // 3. WHERE filter (MUST NOT bypass filter!)
                assertAllModesParity("SELECT min(a), max(a), count(a), count(*) FROM " + src + " WHERE grp = 3");
                assertAllModesParity("SELECT min(b), max(b), count(b), count(*) FROM " + src + " WHERE a > 500");
                // 4. GROUP BY (MUST NOT bypass!)
                assertAllModesParity("SELECT grp, min(a), max(b), count(c), count(*) FROM " + src + " GROUP BY grp ORDER BY grp");
                // 5. Aggregate FILTER (WHERE ...) (MUST NOT bypass!)
                assertAllModesParity("SELECT min(a) FILTER (WHERE grp < 5), max(b) FILTER (WHERE grp >= 5), count(*) FROM " + src);
                // 6. Expressions and casts inside aggregates (MUST fall back accurately!)
                assertAllModesParity("SELECT min(a + 1), max(b * 2), min(a::DOUBLE), max(b::DOUBLE) FROM " + src);
                // 7. UNION ALL / EXCEPT / INTERSECT
                assertAllModesParity(
                        "SELECT min(a) m, count(b) c FROM " + src
                                + " UNION ALL SELECT max(a) m, count(c) c FROM " + src
                );
                // 8. EXPLAIN does not throw
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                final StringSink plan = new StringSink();
                printSql("EXPLAIN SELECT min(a), max(b), count(c), count(*) FROM " + src, plan);
                Assert.assertTrue("expected non-empty EXPLAIN plan", plan.length() > 0);
            }

            // 9. Bind variable in HAVING and WHERE
            bindVariableService.clear();
            bindVariableService.setLong(0, 100L);
            assertAllModesParity("SELECT min(a), max(b), count(*) FROM read_parquet('" + file + "') HAVING count(*) > $1");
            bindVariableService.clear();
            bindVariableService.setInt(0, 3);
            assertAllModesParity("SELECT min(a), max(b), count(*) FROM read_parquet('" + file + "') WHERE grp = $1");
        });
    }

    @Test
    public void testSignedZeroBitExactFloatAndDoubleExtrema() throws Exception {
        assertMemoryLeak(() -> {
            // QuestDB's Parquet writer canonicalizes max(-0.0) -> +0.0 and min(+0.0) -> -0.0 per
            // parquet.thrift; metadata stats MUST bail on zero extrema so IEEE-754 sign bits match
            // row-level execution on both read_parquet() and FORMAT PARQUET tables.
            execute("""
                    CREATE TABLE signed_zero_pq (
                        ts TIMESTAMP,
                        f_neg FLOAT,
                        f_pos FLOAT,
                        d_neg DOUBLE,
                        d_pos DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO signed_zero_pq VALUES
                        ('2024-09-01T00:00:01', -5.0f, 0.0f, -5.0d, 0.0d),
                        ('2024-09-01T00:00:02', (-1.0f * 0.0f)::FLOAT, 5.0f, -1.0d * 0.0d, 5.0d)
                    """);
            final String file = "signed_zero_extrema.parquet";
            exportTableToParquet("signed_zero_pq", file, 2, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);

            execute("INSERT INTO signed_zero_pq VALUES ('2024-09-02T00:00:00', 1.0f, 1.0f, 1.0d, 1.0d)");
            execute("ALTER TABLE signed_zero_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-09-02'");
            execute("ALTER TABLE signed_zero_pq DROP PARTITION LIST '2024-09-02'");

            final String[] sources = {"read_parquet('" + file + "')", "signed_zero_pq"};
            for (String src : sources) {
                final String extremaSql = "SELECT max(f_neg), min(f_pos), max(d_neg), min(d_pos) FROM " + src;
                final String countSql = "SELECT count(f_neg), count(f_pos), count(d_neg), count(d_pos), count(*) FROM " + src;
                assertAllModesParity(countSql);

                // Verify bit-exact IEEE-754 sign bits against LEGACY across mmap, io, and direct_io.
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                final int expectedMaxFNegBits;
                final int expectedMinFPosBits;
                final long expectedMaxDNegBits;
                final long expectedMinDPosBits;
                try (RecordCursorFactory factory = select(extremaSql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final Record r = cursor.getRecord();
                    expectedMaxFNegBits = Float.floatToRawIntBits(r.getFloat(0));
                    expectedMinFPosBits = Float.floatToRawIntBits(r.getFloat(1));
                    expectedMaxDNegBits = Double.doubleToRawLongBits(r.getDouble(2));
                    expectedMinDPosBits = Double.doubleToRawLongBits(r.getDouble(3));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals("expected -0.0f bit pattern", Float.floatToRawIntBits(-0.0f), expectedMaxFNegBits);
                Assert.assertEquals("expected +0.0f bit pattern", Float.floatToRawIntBits(0.0f), expectedMinFPosBits);
                Assert.assertEquals("expected -0.0d bit pattern", Double.doubleToRawLongBits(-0.0d), expectedMaxDNegBits);
                Assert.assertEquals("expected +0.0d bit pattern", Double.doubleToRawLongBits(0.0d), expectedMinDPosBits);

                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    try (RecordCursorFactory factory = select(extremaSql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int pass = 0; pass < 2; pass++) {
                            if (pass > 0) {
                                cursor.toTop();
                            }
                            Assert.assertTrue(cursor.hasNext());
                            final Record r = cursor.getRecord();
                            Assert.assertEquals(
                                    "max(f_neg) sign bit mismatch in " + mode + " on " + src,
                                    expectedMaxFNegBits,
                                    Float.floatToRawIntBits(r.getFloat(0))
                            );
                            Assert.assertEquals(
                                    "min(f_pos) sign bit mismatch in " + mode + " on " + src,
                                    expectedMinFPosBits,
                                    Float.floatToRawIntBits(r.getFloat(1))
                            );
                            Assert.assertEquals(
                                    "max(d_neg) sign bit mismatch in " + mode + " on " + src,
                                    expectedMaxDNegBits,
                                    Double.doubleToRawLongBits(r.getDouble(2))
                            );
                            Assert.assertEquals(
                                    "min(d_pos) sign bit mismatch in " + mode + " on " + src,
                                    expectedMinDPosBits,
                                    Double.doubleToRawLongBits(r.getDouble(3))
                            );
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    assertZeroTrackedMemory(sqlExecutionContext);
                }
            }
        });
    }

    private void assertAllModesParity(String sql) throws Exception {
        final StringSink reference = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, reference);

            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : ALL_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                try (RecordCursorFactory factory = select(sql);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(reference, cursor, factory.getMetadata(), true, new StringSink());
                    cursor.toTop();
                    TestUtils.assertCursor(reference, cursor, factory.getMetadata(), true, new StringSink());
                }
                assertZeroTrackedMemory(sqlExecutionContext);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private void assertFactoryMatchesLegacy(RecordCursorFactory factory, String sql) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            printSql(sql, expected);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                cursor.toTop();
                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            }
            assertZeroTrackedMemory(sqlExecutionContext);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis assertMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        return assertMatchesLegacyCounting(compiler, context, sql, null);
    }

    private static PlanAnalysis assertMatchesLegacyCounting(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            AtomicBoolean counting
    ) throws Exception {
        final StringSink expected = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, expected);

        context.setQueryEngine(QueryEngine.BATCH);
        if (counting != null) {
            counting.set(true);
        }
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            if (counting != null) {
                counting.set(false);
            }
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }

    private static void copyResourceToRoot(String resourcePath, String targetFileName) throws Exception {
        final java.net.URL url = ParquetMetadataAggregateTest.class.getResource(resourcePath);
        Assert.assertNotNull("missing test resource: " + resourcePath, url);
        Files.copy(java.nio.file.Path.of(url.toURI()), java.nio.file.Path.of(root, targetFileName), StandardCopyOption.REPLACE_EXISTING);
    }

    private void exportTableToParquet(
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression,
            boolean statisticsEnabled
    ) {
        final int level = compression == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = getReader(tableName);
                PartitionDescriptor descriptor = new PartitionDescriptor()
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    outPath,
                    ParquetCompression.packCompressionCodecLevel(compression, level),
                    statisticsEnabled,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private PlanAnalysis runAndVerifyWithMetrics(String sql) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        printSql(sql, expected);
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
            assertZeroTrackedMemory(sqlExecutionContext);
        }
    }
}
