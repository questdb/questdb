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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies columnar CTAS and INSERT AS SELECT parity between BATCH and LEGACY across
 * WAL and non-WAL tables, partitioned and unpartitioned layouts, multi-partition splits,
 * VARCHAR/STRING offset shifting, symbol remapping, O3 fallback, BATCH commit intervals,
 * and mid-stream error rollback.
 */
public class ColumnarDmlParityTest extends AbstractCairoTest {

    @Test
    public void testAlterTableAddColumnColumnTopParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE add_src AS (
                        SELECT
                            x AS id,
                            CASE x % 4 WHEN 0 THEN NULL ELSE 'v_' || x END::VARCHAR AS vc,
                            CASE x % 5 WHEN 0 THEN NULL ELSE (x * 9)::INT END AS added_int,
                            CASE x % 3 WHEN 0 THEN NULL ELSE 'new_sym_' || (x % 6) END::SYMBOL AS added_sym,
                            CASE x % 4 WHEN 0 THEN NULL ELSE 'added_payload_' || x END::VARCHAR AS added_vc,
                            timestamp_sequence('2024-04-01T00:00:00.000000Z', 7_200_000_000L) AS ts
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            for (int mode = 0; mode < 2; mode++) {
                final boolean isWal = mode == 1;
                final String suffix = isWal ? "WAL" : "BYPASS WAL";
                final String tl = isWal ? "top_w_l" : "top_nw_l";
                final String tb = isWal ? "top_w_b" : "top_nw_b";

                execute("CREATE TABLE " + tl + " (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + suffix);
                execute("CREATE TABLE " + tb + " (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + suffix);

                // Seed rows before ALTER TABLE ADD COLUMN so columnTop > 0 in the active partition.
                execute("INSERT INTO " + tl + " SELECT id, vc, ts FROM add_src WHERE id <= 30");
                execute("INSERT INTO " + tb + " SELECT id, vc, ts FROM add_src WHERE id <= 30");
                execute("ALTER TABLE " + tl + " ADD COLUMN added_int INT");
                execute("ALTER TABLE " + tl + " ADD COLUMN added_sym SYMBOL");
                execute("ALTER TABLE " + tl + " ADD COLUMN added_vc VARCHAR");
                execute("ALTER TABLE " + tb + " ADD COLUMN added_int INT");
                execute("ALTER TABLE " + tb + " ADD COLUMN added_sym SYMBOL");
                execute("ALTER TABLE " + tb + " ADD COLUMN added_vc VARCHAR");
                if (isWal) {
                    drainWalQueue();
                }

                assertParityDml(
                        "INSERT INTO " + tl + " (id, vc, ts, added_int, added_sym, added_vc) SELECT id, vc, ts, added_int, added_sym, added_vc FROM add_src WHERE id > 30",
                        "INSERT INTO " + tb + " (id, vc, ts, added_int, added_sym, added_vc) SELECT id, vc, ts, added_int, added_sym, added_vc FROM add_src WHERE id > 30",
                        tl,
                        tb,
                        isWal
                );
            }
        });
    }

    @Test
    public void testCtasAllColumnTypesPartitionedAndUnpartitioned() throws Exception {
        assertMemoryLeak(() -> {
            createRichSourceTable("src", 300);

            assertParityDml(
                    "CREATE TABLE dst_l AS (SELECT * FROM src) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "CREATE TABLE dst_b AS (SELECT * FROM src) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "dst_l",
                    "dst_b",
                    false
            );
            assertParityDml(
                    "CREATE TABLE dst_np_l AS (SELECT * FROM src)",
                    "CREATE TABLE dst_np_b AS (SELECT * FROM src)",
                    "dst_np_l",
                    "dst_np_b",
                    false
            );
            assertParityDml(
                    "CREATE TABLE dst_wal_l AS (SELECT * FROM src) TIMESTAMP(ts) PARTITION BY DAY WAL",
                    "CREATE TABLE dst_wal_b AS (SELECT * FROM src) TIMESTAMP(ts) PARTITION BY DAY WAL",
                    "dst_wal_l",
                    "dst_wal_b",
                    true
            );
        });
    }

    @Test
    public void testCtasEmptyAndSingleRowAndCastFallback() throws Exception {
        assertMemoryLeak(() -> {
            createRichSourceTable("src", 25);

            assertParityDml(
                    "CREATE TABLE empty_l AS (SELECT * FROM src WHERE id < 0) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "CREATE TABLE empty_b AS (SELECT * FROM src WHERE id < 0) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "empty_l",
                    "empty_b",
                    false
            );
            assertParityDml(
                    "CREATE TABLE empty_wal_l AS (SELECT * FROM src WHERE id < 0) TIMESTAMP(ts) PARTITION BY DAY WAL",
                    "CREATE TABLE empty_wal_b AS (SELECT * FROM src WHERE id < 0) TIMESTAMP(ts) PARTITION BY DAY WAL",
                    "empty_wal_l",
                    "empty_wal_b",
                    true
            );
            assertParityDml(
                    "CREATE TABLE one_l AS (SELECT * FROM src LIMIT 1) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "CREATE TABLE one_b AS (SELECT * FROM src LIMIT 1) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "one_l",
                    "one_b",
                    false
            );
            assertParityDml(
                    "CREATE TABLE cast_l AS (SELECT id, v_long, s_var, ts FROM src), CAST(v_long AS DOUBLE), CAST(s_var AS STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "CREATE TABLE cast_b AS (SELECT id, v_long, s_var, ts FROM src), CAST(v_long AS DOUBLE), CAST(s_var AS STRING) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "cast_l",
                    "cast_b",
                    false
            );
        });
    }

    @Test
    public void testInsertAsSelectBatchIntervalAndMultiPageVarcharShift() throws Exception {
        assertMemoryLeak(() -> {
            // Exceed 4096 rows and span multiple DAY partitions with non-inlined UTF-8 VARCHAR
            // values so columnar shiftCopyVarcharColumnAux runs across page and partition boundaries.
            execute("""
                    CREATE TABLE src_big AS (
                        SELECT
                            x AS id,
                            CASE x % 7 WHEN 0 THEN NULL ELSE 'prefix_' || (x % 13) || '_payload_\\u017elu\\u0165_' || x END::VARCHAR AS vc,
                            CASE x % 5 WHEN 0 THEN NULL ELSE 'str_val_' || x END::STRING AS st,
                            CASE x % 11 WHEN 0 THEN NULL ELSE 'sym_' || (x % 150) END::SYMBOL AS sy,
                            (x * 1.25)::DOUBLE AS dbl,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000L) AS ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            execute("CREATE TABLE dst_nw_l (id LONG, vc VARCHAR, st STRING, sy SYMBOL, dbl DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE dst_nw_b (id LONG, vc VARCHAR, st STRING, sy SYMBOL, dbl DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            // Seed target tables with initial rows so dstDataBase != srcDataStart on the next insert.
            execute("INSERT INTO dst_nw_l SELECT * FROM src_big LIMIT 17");
            execute("INSERT INTO dst_nw_b SELECT * FROM src_big LIMIT 17");
            assertParityDml(
                    "INSERT BATCH 256 INTO dst_nw_l SELECT id, vc, st, sy, dbl, dateadd('d', 10, ts) FROM src_big",
                    "INSERT BATCH 256 INTO dst_nw_b SELECT id, vc, st, sy, dbl, dateadd('d', 10, ts) FROM src_big",
                    "dst_nw_l",
                    "dst_nw_b",
                    false
            );

            execute("CREATE TABLE dst_w_l (id LONG, vc VARCHAR, st STRING, sy SYMBOL, dbl DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_w_b (id LONG, vc VARCHAR, st STRING, sy SYMBOL, dbl DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO dst_w_l SELECT * FROM src_big LIMIT 17");
            execute("INSERT INTO dst_w_b SELECT * FROM src_big LIMIT 17");
            drainWalQueue();
            assertParityDml(
                    "INSERT BATCH 256 INTO dst_w_l SELECT id, vc, st, sy, dbl, dateadd('d', 10, ts) FROM src_big",
                    "INSERT BATCH 256 INTO dst_w_b SELECT id, vc, st, sy, dbl, dateadd('d', 10, ts) FROM src_big",
                    "dst_w_l",
                    "dst_w_b",
                    true
            );
        });
    }

    @Test
    public void testInsertAsSelectErrorRollbackAndRecovery() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE err_src AS (
                        SELECT
                            x AS id,
                            'val_' || x AS vc,
                            CASE WHEN x = 40 THEN NULL ELSE timestamp_sequence('2024-03-01T00:00:00.000000Z', 1_000_000L) END AS ts
                        FROM long_sequence(80)
                    )""");

            execute("CREATE TABLE err_nw_l (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE err_nw_b (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO err_nw_l VALUES (0, 'seed', '2024-02-01T00:00:00.000000Z')");
            execute("INSERT INTO err_nw_b VALUES (0, 'seed', '2024-02-01T00:00:00.000000Z')");

            final Throwable legacyErr = runExpectingError(QueryEngine.LEGACY, "INSERT INTO err_nw_l SELECT id, vc, ts FROM err_src");
            final Throwable batchErr = runExpectingError(QueryEngine.BATCH, "INSERT INTO err_nw_b SELECT id, vc, ts FROM err_src");
            Assert.assertNotNull(legacyErr);
            Assert.assertNotNull(batchErr);
            Assert.assertEquals(legacyErr.getClass(), batchErr.getClass());
            TestUtils.assertEquals(dumpTable("err_nw_l"), dumpTable("err_nw_b"));

            // Verify the writer recovered cleanly and accepts subsequent valid inserts.
            assertParityDml(
                    "INSERT INTO err_nw_l SELECT id, vc, ts FROM err_src WHERE ts IS NOT NULL",
                    "INSERT INTO err_nw_b SELECT id, vc, ts FROM err_src WHERE ts IS NOT NULL",
                    "err_nw_l",
                    "err_nw_b",
                    false
            );

            // WAL table with mid-stream NULL designated timestamp.
            execute("CREATE TABLE err_w_l (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE err_w_b (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final Throwable legacyWalErr = runExpectingError(QueryEngine.LEGACY, "INSERT INTO err_w_l SELECT id, vc, ts FROM err_src");
            final Throwable batchWalErr = runExpectingError(QueryEngine.BATCH, "INSERT INTO err_w_b SELECT id, vc, ts FROM err_src");
            Assert.assertNotNull(legacyWalErr);
            Assert.assertNotNull(batchWalErr);
            drainWalQueue();
            TestUtils.assertEquals(dumpTable("err_w_l"), dumpTable("err_w_b"));
        });
    }

    @Test
    public void testInsertAsSelectO3FallbackAndTimestampUnitConversion() throws Exception {
        assertMemoryLeak(() -> {
            // Mix in-order prefix, O3 rows, and in-order suffix across partitions.
            execute("""
                    CREATE TABLE o3_src AS (
                        SELECT
                            x AS id,
                            'payload_long_text_' || x AS vc,
                            CASE x % 4 WHEN 0 THEN NULL ELSE 's' || (x % 7) END::SYMBOL AS sy,
                            ('2024-01-01'::TIMESTAMP::LONG
                                + CASE
                                    WHEN x <= 50 THEN x * 3_600_000_000L
                                    WHEN x <= 60 THEN (x - 45) * 3_600_000_000L
                                    ELSE x * 3_600_000_000L
                                  END)::TIMESTAMP AS ts
                        FROM long_sequence(120)
                    )""");

            execute("CREATE TABLE o3_nw_l (id LONG, vc VARCHAR, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE o3_nw_b (id LONG, vc VARCHAR, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertParityDml(
                    "INSERT INTO o3_nw_l SELECT id, vc, sy, ts FROM o3_src",
                    "INSERT INTO o3_nw_b SELECT id, vc, sy, ts FROM o3_src",
                    "o3_nw_l",
                    "o3_nw_b",
                    false
            );

            execute("CREATE TABLE o3_w_l (id LONG, vc VARCHAR, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE o3_w_b (id LONG, vc VARCHAR, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertParityDml(
                    "INSERT INTO o3_w_l SELECT id, vc, sy, ts FROM o3_src",
                    "INSERT INTO o3_w_b SELECT id, vc, sy, ts FROM o3_src",
                    "o3_w_l",
                    "o3_w_b",
                    true
            );

            // Microsecond source into nanosecond designated timestamp target (both non-WAL and WAL).
            execute("CREATE TABLE ns_nw_l (id LONG, vc VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE ns_nw_b (id LONG, vc VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertParityDml(
                    "INSERT INTO ns_nw_l SELECT id, vc, ts FROM o3_src WHERE id <= 50",
                    "INSERT INTO ns_nw_b SELECT id, vc, ts FROM o3_src WHERE id <= 50",
                    "ns_nw_l",
                    "ns_nw_b",
                    false
            );

            execute("CREATE TABLE ns_w_l (id LONG, vc VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ns_w_b (id LONG, vc VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertParityDml(
                    "INSERT INTO ns_w_l SELECT id, vc, ts FROM o3_src WHERE id <= 50",
                    "INSERT INTO ns_w_b SELECT id, vc, ts FROM o3_src WHERE id <= 50",
                    "ns_w_l",
                    "ns_w_b",
                    true
            );
        });
    }

    @Test
    public void testInsertAsSelectReorderedColumnsOmittedNullsAndSymbolRemap() throws Exception {
        assertMemoryLeak(() -> {
            createRichSourceTable("src_ord", 150);

            // Target has different column order, omitted columns (filled with NULL),
            // and pre-populated symbols with reversed ID order to exercise symbol remapping.
            final String ddl = """
                    CREATE TABLE %s (
                        omitted_int INT,
                        s_sym SYMBOL,
                        omitted_vc VARCHAR,
                        id LONG,
                        s_var VARCHAR,
                        s_str STRING,
                        omitted_sym SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY %s""";

            for (int mode = 0; mode < 2; mode++) {
                final boolean isWal = mode == 1;
                final String suffix = isWal ? "WAL" : "BYPASS WAL";
                final String tl = isWal ? "ord_w_l" : "ord_nw_l";
                final String tb = isWal ? "ord_w_b" : "ord_nw_b";

                execute(String.format(ddl, tl, suffix));
                execute(String.format(ddl, tb, suffix));
                execute("INSERT INTO " + tl + " (s_sym, id, ts) VALUES ('sym_9', -2, '2023-12-30T00:00:00.000000Z'), ('sym_0', -1, '2023-12-31T00:00:00.000000Z')");
                execute("INSERT INTO " + tb + " (s_sym, id, ts) VALUES ('sym_9', -2, '2023-12-30T00:00:00.000000Z'), ('sym_0', -1, '2023-12-31T00:00:00.000000Z')");
                if (isWal) {
                    drainWalQueue();
                }

                assertParityDml(
                        "INSERT INTO " + tl + " (ts, s_var, id, s_str, s_sym) SELECT ts, s_var, id, s_str, s_sym FROM src_ord WHERE id % 2 = 0",
                        "INSERT INTO " + tb + " (ts, s_var, id, s_str, s_sym) SELECT ts, s_var, id, s_str, s_sym FROM src_ord WHERE id % 2 = 0",
                        tl,
                        tb,
                        isWal
                );
            }
        });
    }

    @Test
    public void testNonPartitionedDesignatedTimestampTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE np_src AS (
                        SELECT
                            x AS id,
                            CASE x % 5 WHEN 0 THEN NULL ELSE 'sym_' || (x % 8) END::SYMBOL AS sy,
                            CASE x % 4 WHEN 0 THEN NULL ELSE 'long_varchar_payload_' || x END::VARCHAR AS vc,
                            timestamp_sequence('2024-02-01T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(150)
                    )""");

            // CTAS into non-partitioned designated-timestamp table.
            assertParityDml(
                    "CREATE TABLE np_ctas_l AS (SELECT * FROM np_src WHERE id <= 80) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL",
                    "CREATE TABLE np_ctas_b AS (SELECT * FROM np_src WHERE id <= 80) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL",
                    "np_ctas_l",
                    "np_ctas_b",
                    false
            );

            // In-order INSERT AS SELECT (multiple appends) into non-partitioned designated-timestamp table.
            execute("CREATE TABLE np_ins_l (id LONG, sy SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
            execute("CREATE TABLE np_ins_b (id LONG, sy SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");
            assertParityDml(
                    "INSERT INTO np_ins_l SELECT id, sy, vc, ts FROM np_src WHERE id <= 80",
                    "INSERT INTO np_ins_b SELECT id, sy, vc, ts FROM np_src WHERE id <= 80",
                    "np_ins_l",
                    "np_ins_b",
                    false
            );
            assertParityDml(
                    "INSERT INTO np_ins_l SELECT id, sy, vc, ts FROM np_src WHERE id > 80",
                    "INSERT INTO np_ins_b SELECT id, sy, vc, ts FROM np_src WHERE id > 80",
                    "np_ins_l",
                    "np_ins_b",
                    false
            );

            // Out-of-order insert into non-partitioned designated-timestamp table must reject identically and leave rows intact.
            final Throwable legacyO3Err = runExpectingError(QueryEngine.LEGACY, "INSERT INTO np_ins_l SELECT id, sy, vc, ts FROM np_src WHERE id = 1");
            final Throwable batchO3Err = runExpectingError(QueryEngine.BATCH, "INSERT INTO np_ins_b SELECT id, sy, vc, ts FROM np_src WHERE id = 1");
            Assert.assertNotNull(legacyO3Err);
            Assert.assertNotNull(batchO3Err);
            Assert.assertEquals(legacyO3Err.getClass(), batchO3Err.getClass());
            TestUtils.assertEquals(dumpTable("np_ins_l"), dumpTable("np_ins_b"));
        });
    }

    @Test
    public void testNonWalIndexedSymbolAcrossPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE idx_src AS (
                        SELECT
                            x AS id,
                            CASE x % 7 WHEN 0 THEN NULL ELSE 'sym_' || (x % 11) END::SYMBOL AS sy,
                            'text_' || x AS vc,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_080_000_000L) AS ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            execute("CREATE TABLE idx_dst_l (id LONG, sy SYMBOL INDEX, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE idx_dst_b (id LONG, sy SYMBOL INDEX, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            assertParityDml(
                    "INSERT INTO idx_dst_l SELECT id, sy, vc, ts FROM idx_src",
                    "INSERT INTO idx_dst_b SELECT id, sy, vc, ts FROM idx_src",
                    "idx_dst_l",
                    "idx_dst_b",
                    false
            );

            // Verify symbol index lookups across all partitions match LEGACY exactly.
            TestUtils.assertEquals(
                    dumpQuery("SELECT id, sy, vc, ts FROM idx_dst_l WHERE sy = 'sym_3' ORDER BY id"),
                    dumpQuery("SELECT id, sy, vc, ts FROM idx_dst_b WHERE sy = 'sym_3' ORDER BY id")
            );
            TestUtils.assertEquals(
                    dumpQuery("SELECT id, sy, vc, ts FROM idx_dst_l WHERE sy IS NULL ORDER BY id"),
                    dumpQuery("SELECT id, sy, vc, ts FROM idx_dst_b WHERE sy IS NULL ORDER BY id")
            );
        });
    }

    @Test
    public void testNonWalMidRunIoFaultRollbackReopenAndEarlierDayInsert() throws Exception {
        final AtomicBoolean isFailVcDataExtend = new AtomicBoolean(false);
        final AtomicBoolean isFailSwitchOpen = new AtomicBoolean(false);
        final AtomicLong targetVcDataFd = new AtomicLong(-1L);

        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (isFailVcDataExtend.get() && fd == targetVcDataFd.get()) {
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isFailVcDataExtend.get() && fd == targetVcDataFd.get()) {
                    return -1L;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
                if (isFailVcDataExtend.get() && fd == targetVcDataFd.get()) {
                    return -1L;
                }
                return super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (isFailSwitchOpen.get()
                        && Utf8s.containsAscii(name, "fault_b")
                        && Utf8s.containsAscii(name, "2024-05-10")
                        && Utf8s.endsWithAscii(name, "vc.d")) {
                    return -1L;
                }
                final long fd = super.openRW(name, opts);
                if (fd >= 0
                        && Utf8s.containsAscii(name, "fault_b")
                        && Utf8s.containsAscii(name, "2024-05-10")
                        && Utf8s.endsWithAscii(name, "vc.d")) {
                    targetVcDataFd.set(fd);
                }
                return fd;
            }
        };

        assertMemoryLeak(faultFf, () -> {
            execute("""
                    CREATE TABLE fault_src_late AS (
                        SELECT
                            x AS id,
                            CASE WHEN x = 1 THEN NULL ELSE 'leaked_sym_' || x END::SYMBOL AS sy,
                            lpad('', 64, 'V') || x AS vc,
                            timestamp_sequence('2024-05-10T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(20)
                    )""");
            execute("""
                    CREATE TABLE fault_src_early AS (
                        SELECT
                            x AS id,
                            'early_sym_' || x AS sy,
                            'early_val_' || x AS vc,
                            timestamp_sequence('2024-05-01T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(5)
                    )""");

            execute("CREATE TABLE fault_b (id LONG, sy SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            // 1. Fail mid-run on an empty partitioned table AFTER partition 2024-05-10 opens and sy writes symbols/nullFlag.
            isFailVcDataExtend.set(true);
            final Throwable midRunErr = runExpectingError(QueryEngine.BATCH, "INSERT INTO fault_b SELECT id, sy, vc, ts FROM fault_src_late");
            isFailVcDataExtend.set(false);
            Assert.assertNotNull("expected I/O failure during columnar VARCHAR write", midRunErr);

            // Reopen cleanly: zero rows committed and no leaked partition.
            TestUtils.assertEquals("count\n0\n", dumpQuery("SELECT count() FROM fault_b"));
            TestUtils.assertEquals("name\tnumRows\n", dumpQuery("SELECT name, numRows FROM table_partitions('fault_b') ORDER BY name"));

            // Earlier-day insert must create its own 2024-05-01 partition (not write into 2024-05-10).
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO fault_b SELECT id, sy, vc, ts FROM fault_src_early");
            TestUtils.assertEquals("name\tnumRows\n2024-05-01\t5\n", dumpQuery("SELECT name, numRows FROM table_partitions('fault_b') ORDER BY name"));

            // 2. Fail during partition switch from 2024-05-01 to 2024-05-10.
            isFailSwitchOpen.set(true);
            final Throwable switchErr = runExpectingError(QueryEngine.BATCH, "INSERT INTO fault_b SELECT id, sy, vc, ts FROM fault_src_late");
            isFailSwitchOpen.set(false);
            Assert.assertNotNull("expected I/O failure during partition switch", switchErr);

            // Earlier 2024-05-01 partition remains intact, and retrying the 2024-05-10 insert succeeds cleanly.
            TestUtils.assertEquals("name\tnumRows\n2024-05-01\t5\n", dumpQuery("SELECT name, numRows FROM table_partitions('fault_b') ORDER BY name"));
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO fault_b SELECT id, sy, vc, ts FROM fault_src_late");
            TestUtils.assertEquals(
                    "name\tnumRows\n2024-05-01\t5\n2024-05-10\t20\n",
                    dumpQuery("SELECT name, numRows FROM table_partitions('fault_b') ORDER BY name")
            );
        });
    }

    @Test
    public void testWalDedupUpsertKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE dedup_src AS (
                        SELECT
                            x AS id,
                            (x % 10)::INT AS k,
                            'val_' || x AS v,
                            ('2024-07-01'::TIMESTAMP::LONG + ((x / 20) * 1_000_000L))::TIMESTAMP AS ts
                        FROM long_sequence(100)
                    )""");

            execute("CREATE TABLE dedup_l (id LONG, k INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");
            execute("CREATE TABLE dedup_b (id LONG, k INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)");

            assertParityDml(
                    "INSERT INTO dedup_l SELECT id, k, v, ts FROM dedup_src",
                    "INSERT INTO dedup_b SELECT id, k, v, ts FROM dedup_src",
                    "dedup_l",
                    "dedup_b",
                    true
            );
            // Second overlapping insert updates existing (ts, k) keys.
            assertParityDml(
                    "INSERT INTO dedup_l SELECT id + 1000, k, 'updated_' || id, ts FROM dedup_src WHERE id % 2 = 0",
                    "INSERT INTO dedup_b SELECT id + 1000, k, 'updated_' || id, ts FROM dedup_src WHERE id % 2 = 0",
                    "dedup_l",
                    "dedup_b",
                    true
            );
        });
    }

    private void assertParityDml(
            String legacySql,
            String batchSql,
            String legacyTable,
            String batchTable,
            boolean isWal
    ) throws Exception {
        executeWithEngine(QueryEngine.LEGACY, legacySql);
        executeWithEngine(QueryEngine.BATCH, batchSql);
        if (isWal) {
            drainWalQueue();
        }
        TestUtils.assertEquals(dumpTable(legacyTable), dumpTable(batchTable));
    }

    private void createRichSourceTable(String name, int rows) throws SqlException {
        execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        (x %% 2 = 0) AS b,
                        (x %% 100)::BYTE AS v_byte,
                        (x * 3)::SHORT AS v_short,
                        CASE x %% 5 WHEN 0 THEN NULL WHEN 1 THEN 'A' ELSE 'z' END::CHAR AS v_char,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x * 7)::INT END AS v_int,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE x * 11 END AS v_long,
                        CASE x %% 6 WHEN 0 THEN NULL WHEN 1 THEN NaN::FLOAT ELSE (x * 0.5)::FLOAT END AS v_flt,
                        CASE x %% 6 WHEN 0 THEN NULL WHEN 1 THEN -0.0 ELSE x * 0.25 END AS v_dbl,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x * 86_400_000L)::DATE END AS v_date,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE timestamp_sequence('2024-01-01', 1000L) END::TIMESTAMP_NS AS v_ts_ns,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE 'sym_' || (x %% 12) END::SYMBOL AS s_sym,
                        CASE x %% 5 WHEN 0 THEN NULL WHEN 1 THEN 'hi' ELSE 'long_utf8_\\u017elu\\u0165_payload_' || x END::VARCHAR AS s_var,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE 'str_val_' || x END::STRING AS s_str,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE ('11111111-2222-3333-4444-55555555555' || (x %% 9))::UUID END AS v_uuid,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE ('10.0.0.' || (x %% 250))::IPV4 END AS v_ipv4,
                        ('0x0' || (x %% 9))::LONG256 AS v_l256,
                        'sp052w92'::GEOHASH(8c) AS v_geo,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x %% 9)::DECIMAL(2, 1) END AS d8,
                        (x %% 90)::DECIMAL(4, 2) AS d16,
                        x::DECIMAL(9, 3) AS d32,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x * 11)::DECIMAL(18, 4) END AS d64,
                        (x * 13)::DECIMAL(30, 5) AS d128,
                        (x * 17)::DECIMAL(60, 6) AS d256,
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 10_800_000_000L) AS ts
                    FROM long_sequence(%d)
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", name, rows));
    }

    private String dumpQuery(String sql) throws SqlException {
        final StringSink sink = new StringSink();
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
        return sink.toString();
    }

    private String dumpTable(String table) throws SqlException {
        return dumpQuery("SELECT * FROM " + table + " ORDER BY ts, id");
    }

    private void executeWithEngine(QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            execute(sql);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private Throwable runExpectingError(QueryEngine engineMode, String sql) {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            execute(sql);
            return null;
        } catch (Throwable t) {
            return t;
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
