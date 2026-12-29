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

package io.questdb.test.cairo.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that dedup key sorting in Parquet O3 merges does not corrupt values or leave stale
 * column tops when equal-timestamp rows are reordered across a column top boundary.
 */
public class O3ParquetDedupSortColumnTopTest extends AbstractCairoTest {

    @Test
    public void testBoundaryO3ThenDedupUpsertAndSkipPreserveAllNoSentinelAndSentinelTypes() throws Exception {
        for (String dedupMode : new String[]{"UPSERT", "SKIP"}) {
            assertMemoryLeak(() -> {
                final String t = "t_boundary_" + dedupMode;
                execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10)");
                drainWalQueue();

                execute("ALTER TABLE " + t + " ADD COLUMN c_bool BOOLEAN");
                execute("ALTER TABLE " + t + " ADD COLUMN c_byte BYTE");
                execute("ALTER TABLE " + t + " ADD COLUMN c_short SHORT");
                execute("ALTER TABLE " + t + " ADD COLUMN c_char CHAR");
                execute("ALTER TABLE " + t + " ADD COLUMN c_zero BYTE");
                execute("ALTER TABLE " + t + " ADD COLUMN c_int INT");
                execute("ALTER TABLE " + t + " ADD COLUMN c_vch VARCHAR");
                execute(
                        "INSERT INTO " + t + " VALUES "
                                + "('2024-01-01T02:00:00.000000Z', 20, true, 77::BYTE, 770::SHORT, 'x', 7::BYTE, 700, 'v77')"
                );
                drainWalQueue();

                // Boundary O3 merge at ts == ts[column_top - 1] with k_new (5) < k_old (10):
                // keeps verified column_top = 1 on disk.
                execute(
                        "INSERT INTO " + t + " VALUES "
                                + "('2024-01-01T00:00:00.000000Z', 5, true, 42::BYTE, 420::SHORT, 'z', 0::BYTE, 4200, 'v42')"
                );
                drainWalQueue();

                execute("ALTER TABLE " + t + " DEDUP ENABLE " + dedupMode + " KEYS(ts, k)");
                // UPSERT updates (02:00, k=20); SKIP drops (02:00, k=20) and appends (03:00, k=30).
                if ("UPSERT".equals(dedupMode)) {
                    execute(
                            "INSERT INTO " + t + " VALUES "
                                    + "('2024-01-01T02:00:00.000000Z', 20, false, 99::BYTE, 990::SHORT, 'y', 9::BYTE, 900, 'v99')"
                    );
                } else {
                    execute(
                            "INSERT INTO " + t + " VALUES "
                                    + "('2024-01-01T02:00:00.000000Z', 20, false, 99::BYTE, 990::SHORT, 'y', 9::BYTE, 900, 'v99'), "
                                    + "('2024-01-01T03:00:00.000000Z', 30, true, 88::BYTE, 880::SHORT, 'w', 8::BYTE, 800, 'v88')"
                    );
                }
                drainWalQueue();

                engine.releaseAllReaders();
                engine.releaseAllWriters();

                final String expectedBase = "UPSERT".equals(dedupMode)
                        ? """
                        ts\tk\tc_bool\tc_byte\tc_short\tc_char\tc_zero\tc_int\tc_vch
                        2024-01-01T00:00:00.000000Z\t5\ttrue\t42\t420\tz\t0\t4200\tv42
                        2024-01-01T00:00:00.000000Z\t10\tfalse\t0\t0\t\t0\tnull\t
                        2024-01-01T02:00:00.000000Z\t20\tfalse\t99\t990\ty\t9\t900\tv99
                        """
                        : """
                        ts\tk\tc_bool\tc_byte\tc_short\tc_char\tc_zero\tc_int\tc_vch
                        2024-01-01T00:00:00.000000Z\t5\ttrue\t42\t420\tz\t0\t4200\tv42
                        2024-01-01T00:00:00.000000Z\t10\tfalse\t0\t0\t\t0\tnull\t
                        2024-01-01T02:00:00.000000Z\t20\ttrue\t77\t770\tx\t7\t700\tv77
                        2024-01-01T03:00:00.000000Z\t30\ttrue\t88\t880\tw\t8\t800\tv88
                        """;
                assertQuery("SELECT ts, k, c_bool, c_byte, c_short, c_char, c_zero, c_int, c_vch FROM " + t)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(expectedBase);

                // Lazy ALTER COLUMN TYPE must not turn c_byte=42, c_short=420, c_bool=true,
                // c_char='z', or real c_zero=0 into NULL.
                execute("ALTER TABLE " + t + " ALTER COLUMN c_bool TYPE INT");
                execute("ALTER TABLE " + t + " ALTER COLUMN c_byte TYPE INT");
                execute("ALTER TABLE " + t + " ALTER COLUMN c_short TYPE LONG");
                execute("ALTER TABLE " + t + " ALTER COLUMN c_char TYPE STRING");
                execute("ALTER TABLE " + t + " ALTER COLUMN c_zero TYPE INT");
                drainWalQueue();

                final String expectedAltered = "UPSERT".equals(dedupMode)
                        ? """
                        k\tc_bool\tc_byte\tc_short\tc_char\tc_zero\tc_int\tc_vch
                        5\t1\t42\t420\tz\t0\t4200\tv42
                        10\t0\t0\t0\t\t0\tnull\t
                        20\t0\t99\t990\ty\t9\t900\tv99
                        """
                        : """
                        k\tc_bool\tc_byte\tc_short\tc_char\tc_zero\tc_int\tc_vch
                        5\t1\t42\t420\tz\t0\t4200\tv42
                        10\t0\t0\t0\t\t0\tnull\t
                        20\t1\t77\t770\tx\t7\t700\tv77
                        30\t1\t88\t880\tw\t8\t800\tv88
                        """;
                assertQuery("SELECT k, c_bool, c_byte, c_short, c_char, c_zero, c_int, c_vch FROM " + t)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expectedAltered);

                // Converting back to native must also preserve every value (verifies footer column_top is 0).
                execute("ALTER TABLE " + t + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                drainWalQueue();
                assertQuery("SELECT k, c_bool, c_byte, c_short, c_char, c_zero, c_int, c_vch FROM " + t)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expectedAltered);

                execute("DROP TABLE " + t);
                drainWalQueue();
            });
        }
    }

    @Test
    public void testGapFoldedMergePreservesValuesAcrossColumnTop() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);
            final String t = "t_gap_fold";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            // Small RG 0 (2 rows < 16/4 = 4): (00:00, k=10, NULL), (00:00, k=5, 42).
            // RG 1 starts at 02:00 with 16 rows so RG 0 and RG 1 are separate row groups when converted
            // with rowGroupSize=4 first, then rowGroupSize=16 makes RG 0 small (< 4) on merge.
            execute(
                    "INSERT INTO " + t + " VALUES "
                            + "('2024-01-01T00:00:00.000000Z', 5, 42::BYTE), "
                            + "('2024-01-01T02:00:00.000000Z', 20, 20::BYTE), "
                            + "('2024-01-01T02:01:00.000000Z', 21, 21::BYTE), "
                            + "('2024-01-01T02:02:00.000000Z', 22, 22::BYTE), "
                            + "('2024-01-01T02:03:00.000000Z', 23, 23::BYTE)"
            );
            drainWalQueue();
            // Convert with rowGroupSize=2 so RG 0 has 2 rows (max 00:00) and RG 1..2 have 2 rows each (min 02:00).
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2);
            execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Raise rowGroupSize to 16 so RG 0 (2 rows < 4) is small and absorbs gap 01:00 as a MERGE.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);
            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute(
                    "INSERT INTO " + t + " VALUES "
                            + "('2024-01-01T01:00:00.000000Z', 15, 15::BYTE), "
                            + "('2024-01-01T02:00:00.000000Z', 20, 99::BYTE)"
            );
            drainWalQueue();

            assertQuery("SELECT ts, k, c FROM " + t)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\tc
                            2024-01-01T00:00:00.000000Z\t5\t42
                            2024-01-01T00:00:00.000000Z\t10\t0
                            2024-01-01T01:00:00.000000Z\t15\t15
                            2024-01-01T02:00:00.000000Z\t20\t99
                            2024-01-01T02:01:00.000000Z\t21\t21
                            2024-01-01T02:02:00.000000Z\t22\t22
                            2024-01-01T02:03:00.000000Z\t23\t23
                            """);
        });
    }

    @Test
    public void testInOrderAppendIntoSmallRowGroupPreservesValuesAndAbsentColumnConsistency() throws Exception {
        for (String dedupMode : new String[]{"UPSERT", "SKIP"}) {
            assertMemoryLeak(() -> {
                final String t = "t_append_small_" + dedupMode;
                execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10)");
                drainWalQueue();

                execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
                // Pure-append path: (00:00, k=5, c=42) appended right after (00:00, k=10, c=NULL).
                execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 5, 42::BYTE)");
                drainWalQueue();

                execute("ALTER TABLE " + t + " DEDUP ENABLE " + dedupMode + " KEYS(ts, k)");
                // Ordinary in-order append folds into the small last row group as a MERGE with columnTopRowLimit=MAX.
                execute("INSERT INTO " + t + " VALUES ('2024-01-01T03:00:00.000000Z', 30, 99::BYTE)");
                drainWalQueue();

                assertQuery("SELECT ts, k, c FROM " + t)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tk\tc
                                2024-01-01T00:00:00.000000Z\t5\t42
                                2024-01-01T00:00:00.000000Z\t10\t0
                                2024-01-01T03:00:00.000000Z\t30\t99
                                """);

                execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
                drainWalQueue();
                assertQuery("SELECT k, c FROM " + t)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc
                                5\t42
                                10\t0
                                30\t99
                                """);

                execute("DROP TABLE " + t);
                drainWalQueue();
            });
        }
    }

    @Test
    public void testMultiRowGroupAbsentColumnAppendConsistencyAcrossSortReorder() throws Exception {
        assertMemoryLeak(() -> {
            // RG 0 (4 rows, ordered) + RG 1 (2 rows, disordered at 01:00).
            // Adding absent column d BYTE and appending 03:00 into small RG 1 reorders RG 1 rows 4..5,
            // so columnTopRowLimit clamps to 4 before RG 0 is copied with copyRowGroupWithNullColumns().
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            final String t = "t_absent_rg0_rg1";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_absent_rg0_rg1 VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-01T00:10:00.000000Z', 2),
                    ('2024-01-01T00:20:00.000000Z', 3),
                    ('2024-01-01T00:30:00.000000Z', 4),
                    ('2024-01-01T01:00:00.000000Z', 10),
                    ('2024-01-01T01:00:00.000000Z', 5)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Row group size 16 makes RG 1 (2 rows < 4) small so append 03:00 folds into RG 1.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);
            execute("ALTER TABLE " + t + " ADD COLUMN d BYTE");
            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T03:00:00.000000Z', 30, 99::BYTE)");
            drainWalQueue();

            // Because d's top (6) > clamped limit (4), d's top ends: RG 0 must have zero chunks (not NULLs).
            execute("ALTER TABLE " + t + " ALTER COLUMN d TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, d FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\td
                            1\t0
                            2\t0
                            3\t0
                            4\t0
                            5\t0
                            10\t0
                            30\t99
                            """);
        });
    }

    @Test
    public void testMultiRowGroupInPlaceUpdatePreservesEarlierTopAndEndsReorderedTop() throws Exception {
        assertMemoryLeak(() -> {
            // RG 0 (4 rows): d top = 4 (kept!), c top = 5 (extends into RG 1 row 4!).
            // RG 1 (4 rows): row 4 (01:00, k=10, c=NULL), row 5 (01:00, k=5, c=42), row 6..7 (02:00..02:10).
            // RG 2 (4 rows): untouched -> dead bytes under limit so update stays in-place.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);

            final String t = "t_multi_rg_inplace";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_multi_rg_inplace VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-01T00:10:00.000000Z', 2),
                    ('2024-01-01T00:20:00.000000Z', 3),
                    ('2024-01-01T00:30:00.000000Z', 4)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN d BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T01:00:00.000000Z', 10, 11::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            execute("""
                    INSERT INTO t_multi_rg_inplace VALUES
                    ('2024-01-01T01:00:00.000000Z', 5, 12::BYTE, 42::BYTE),
                    ('2024-01-01T02:00:00.000000Z', 20, 20::BYTE, 77::BYTE),
                    ('2024-01-01T02:10:00.000000Z', 21, 21::BYTE, 78::BYTE),
                    ('2024-01-01T03:00:00.000000Z', 30, 30::BYTE, 80::BYTE),
                    ('2024-01-01T03:10:00.000000Z', 31, 31::BYTE, 81::BYTE),
                    ('2024-01-01T03:20:00.000000Z', 32, 32::BYTE, 82::BYTE),
                    ('2024-01-01T03:30:00.000000Z', 33, 33::BYTE, 83::BYTE)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final TableToken token = engine.verifyTableName(t);
            final long nameTxnBefore;
            try (TableReader reader = engine.getReader(token)) {
                nameTxnBefore = reader.getTxFile().getPartitionNameTxn(0);
            }

            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 20::BYTE, 99::BYTE)");
            drainWalQueue();

            try (TableReader reader = engine.getReader(token)) {
                Assert.assertEquals("expected in-place update", nameTxnBefore, reader.getTxFile().getPartitionNameTxn(0));
            }

            assertQuery("SELECT k, d, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\td\tc
                            1\t0\t0
                            2\t0\t0
                            3\t0\t0
                            4\t0\t0
                            5\t12\t42
                            10\t11\t0
                            20\t20\t99
                            21\t21\t78
                            30\t30\t80
                            31\t31\t81
                            32\t32\t82
                            33\t33\t83
                            """);

            // d's top (4) <= clamped limit (4) must stay NULL in RG 0; c's top (5) > 4 ended so c=42 stays 42.
            execute("ALTER TABLE " + t + " ALTER COLUMN d TYPE INT");
            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, d, c FROM " + t + " WHERE ts < '2024-01-01T02:10:00.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            k\td\tc
                            1\tnull\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            4\tnull\tnull
                            5\t12\t42
                            10\t11\t0
                            20\t20\t99
                            """);
        });
    }

    @Test
    public void testNativeBoundaryO3ThenConvertAndDedupPreservesValues() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
            final String t = "t_native_convert";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 77::BYTE)");
            drainWalQueue();
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 5, 42::BYTE)");
            drainWalQueue();

            execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 99::BYTE)");
            drainWalQueue();

            assertQuery("SELECT ts, k, c FROM " + t)
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tk\tc
                            2024-01-01T00:00:00.000000Z\t5\t42
                            2024-01-01T00:00:00.000000Z\t10\t0
                            2024-01-01T02:00:00.000000Z\t20\t99
                            """);

            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            5\t42
                            10\t0
                            20\t99
                            """);
        });
    }

    @Test
    public void testSentinelColumnTopZeroedWhenReorderedBeforeSubsequentSplit() throws Exception {
        assertMemoryLeak(() -> {
            // rowGroupSize = 8 -> smallRowGroupThreshold = 2, so the initial 3 rows stay in one RG.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8);
            final String t = "t_sentinel_split";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c INT");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 77)");
            drainWalQueue();
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 5, 42)");
            drainWalQueue();

            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 99)");
            drainWalQueue();

            // Lower rowGroupSize so a merge splits RG 0 into smaller row groups: if footer
            // column_top(c) stayed 1, RG 0 (holding only row 0 with c=42) would be skipped as NULL.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            execute("""
                    INSERT INTO t_sentinel_split VALUES
                    ('2024-01-01T03:00:00.000000Z', 30, 300),
                    ('2024-01-01T04:00:00.000000Z', 40, 400),
                    ('2024-01-01T05:00:00.000000Z', 50, 500)
                    """);
            drainWalQueue();

            assertQuery("SELECT k, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            5\t42
                            10\tnull
                            20\t99
                            30\t300
                            40\t400
                            50\t500
                            """);

            // Narrow INT -> SHORT + CONVERT TO NATIVE: takes_file_column_top uses footer column_top!
            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE SHORT");
            execute("ALTER TABLE " + t + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            5\t42
                            10\t0
                            20\t99
                            30\t300
                            40\t400
                            50\t500
                            """);
        });
    }

    @Test
    public void testUpsertIdenticalFirstMergeFallbackAndCopyMaterializingPreserveValues() throws Exception {
        // Exercises Call Site 2 (keptTopMergeAction fails isKeptTopMergeUnchanged) and
        // Call Site 3 (isCopyMaterializing=true frees first merge before openParquetOutput).
        for (boolean isCopyMaterializing : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
                final String t = "t_upsert_ident_" + isCopyMaterializing;
                execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT, x BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10, 1::BYTE)");
                drainWalQueue();
                execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
                execute("""
                        INSERT INTO %s VALUES
                        ('2024-01-01T00:00:00.000000Z', 5, 2::BYTE, 42::BYTE),
                        ('2024-01-01T01:00:00.000000Z', 20, 3::BYTE, 77::BYTE)
                        """.formatted(t));
                drainWalQueue();
                // Column d has top = 3 (> columnTopRowLimit = 2), so RG 0's keptTopMergeAction
                // fails isKeptTopMergeUnchanged() and is merged in the loop.
                execute("ALTER TABLE " + t + " ADD COLUMN d BYTE");
                execute("""
                        INSERT INTO %s VALUES
                        ('2024-01-01T01:10:00.000000Z', 21, 4::BYTE, 78::BYTE, 11::BYTE),
                        ('2024-01-01T02:00:00.000000Z', 30, 5::BYTE, 80::BYTE, 12::BYTE),
                        ('2024-01-01T02:10:00.000000Z', 31, 6::BYTE, 81::BYTE, 13::BYTE),
                        ('2024-01-01T02:20:00.000000Z', 32, 7::BYTE, 82::BYTE, 14::BYTE),
                        ('2024-01-01T02:30:00.000000Z', 33, 8::BYTE, 83::BYTE, 15::BYTE)
                        """.formatted(t));
                drainWalQueue();
                execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                drainWalQueue();

                if (isCopyMaterializing) {
                    // Forces hasTypeConvertedColumns = true -> isCopyMaterializing = true.
                    execute("ALTER TABLE " + t + " ALTER COLUMN x TYPE INT");
                }
                execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
                // Action 0 (RG 0) gets identical UPSERT at 01:00; Action 1 (RG 1) gets changed UPSERT at 02:00.
                execute("""
                        INSERT INTO %s VALUES
                        ('2024-01-01T01:00:00.000000Z', 20, 3, 77::BYTE, 0::BYTE),
                        ('2024-01-01T02:00:00.000000Z', 30, 5, 99::BYTE, 12::BYTE)
                        """.formatted(t));
                drainWalQueue();

                assertQuery("SELECT k, c, d FROM " + t)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                k\tc\td
                                5\t42\t0
                                10\t0\t0
                                20\t77\t0
                                21\t78\t11
                                30\t99\t12
                                31\t81\t13
                                32\t82\t14
                                33\t83\t15
                                """);

                execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
                drainWalQueue();
                assertQuery("SELECT k, c FROM " + t + " WHERE ts < '2024-01-01T01:10:00.000000Z'")
                        .noLeakCheck()
                        .returns("""
                                k\tc
                                5\t42
                                10\t0
                                20\t77
                                """);

                // Also verify that RG 0 now claims the current dedup sort version.
                final TableToken token = engine.verifyTableName(t);
                try (TableReader reader = engine.getReader(token)) {
                    reader.openPartition(0);
                    final ParquetMetaFileReader meta = reader.getAndInitParquetPartitionDecoder(0).metadata();
                    Assert.assertEquals(
                            reader.getMetadata().getDedupVersion(),
                            meta.getRowGroupDedupSortVersion(0)
                    );
                }

                execute("DROP TABLE " + t);
                drainWalQueue();
            });
        }
    }

    @Test
    public void testUpsertNonIdenticalFirstMergeWithCopyMaterializingPreservesValues() throws Exception {
        assertMemoryLeak(() -> {
            final String t = "t_upsert_mat_diff";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT, x BYTE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 10, 1::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 2::BYTE, 77::BYTE)");
            drainWalQueue();
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 5, 3::BYTE, 42::BYTE)");
            drainWalQueue();

            // Force hasTypeConvertedColumns = true -> isCopyMaterializing = true so
            // isUpsertIdenticalUpToPartitionMax frees Action 0 instead of keeping it.
            execute("ALTER TABLE " + t + " ALTER COLUMN x TYPE INT");
            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 2, 99::BYTE)");
            drainWalQueue();

            assertQuery("SELECT k, x, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tx\tc
                            5\t3\t42
                            10\t1\t0
                            20\t2\t99
                            """);

            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            5\t42
                            10\t0
                            20\t99
                            """);
        });
    }

    @Test
    public void testSkipModeMultiRowGroupSecondGroupReorderPreservesValues() throws Exception {
        assertMemoryLeak(() -> {
            // RG 0 (4 rows) drops all its O3 rows in SKIP mode; RG 1 (2 rows, disordered at 01:00)
            // drops its 01:00 O3 row and appends 03:00, opening output lazily with limit = MAX.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            final String t = "t_skip_rg1_reorder";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_skip_rg1_reorder VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-01T00:10:00.000000Z', 2),
                    ('2024-01-01T00:20:00.000000Z', 3),
                    ('2024-01-01T00:30:00.000000Z', 4),
                    ('2024-01-01T01:00:00.000000Z', 10)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T01:00:00.000000Z', 5, 42::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            // Row group size 16 makes RG 1 (2 rows < 4) small so 03:00 folds into RG 1.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16);
            execute("ALTER TABLE " + t + " DEDUP ENABLE SKIP KEYS(ts, k)");
            execute("""
                    INSERT INTO t_skip_rg1_reorder VALUES
                    ('2024-01-01T00:10:00.000000Z', 2, 77::BYTE),
                    ('2024-01-01T03:00:00.000000Z', 30, 99::BYTE)
                    """);
            drainWalQueue();

            assertQuery("SELECT k, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t0
                            2\t0
                            3\t0
                            4\t0
                            5\t42
                            10\t0
                            30\t99
                            """);

            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t + " WHERE ts >= '2024-01-01T01:00:00.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            k\tc
                            5\t42
                            10\t0
                            30\t99
                            """);
        });
    }

    @Test
    public void testPartialPrefixReorderKeepsEarlierTopWithinSameRowGroup() throws Exception {
        // Inside a single RG: row 0 (00:00, k=1) is already ordered and stays at index 0;
        // rows 1..2 (01:00, k=10 and k=5) swap during dedup key sort.
        // Column d (top = 1) must keep its top (row 0 stays NULL after ALTER TYPE INT),
        // while column c (top = 2) must end its top and preserve c = 42 moved to row 1.
        assertMemoryLeak(() -> {
            final String t = "t_partial_prefix";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN d BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T01:00:00.000000Z', 10, 11::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 22::BYTE, 77::BYTE)");
            drainWalQueue();
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T01:00:00.000000Z', 5, 12::BYTE, 42::BYTE)");
            drainWalQueue();

            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T02:00:00.000000Z', 20, 22::BYTE, 99::BYTE)");
            drainWalQueue();

            execute("ALTER TABLE " + t + " ALTER COLUMN d TYPE INT");
            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, d, c FROM " + t)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\td\tc
                            1\tnull\t0
                            5\t12\t42
                            10\t11\t0
                            20\t22\t99
                            """);
        });
    }

    @Test
    public void testSecondActionSortPastPrefixLimitAndNonZeroOffsetFirstMerge() throws Exception {
        assertMemoryLeak(() -> {
            // RG 0 (4 rows, untouched COPY_ROW_GROUP_SLICE): d top = 4 (kept).
            // RG 1 (4 rows, first MERGE, action.rowGroupIndex = 1): identical UPSERT at 01:20,
            //   disordered (01:00, k=10 / k=5), c top = 5, e top = 7 -> fails isKeptTopMergeUnchanged,
            //   exercises recordFirstMergeSortRowLimit with action.rowGroupIndex > 0.
            // RG 2 (4 rows, second MERGE): changed UPSERT at 02:00.
            node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
            final String t = "t_offset_first_merge";
            execute("CREATE TABLE " + t + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_offset_first_merge VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-01T00:10:00.000000Z', 2),
                    ('2024-01-01T00:20:00.000000Z', 3),
                    ('2024-01-01T00:30:00.000000Z', 4)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN d BYTE");
            execute("INSERT INTO " + t + " VALUES ('2024-01-01T01:00:00.000000Z', 10, 11::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN c BYTE");
            execute("""
                    INSERT INTO t_offset_first_merge VALUES
                    ('2024-01-01T01:00:00.000000Z', 5, 12::BYTE, 42::BYTE),
                    ('2024-01-01T01:20:00.000000Z', 20, 20::BYTE, 77::BYTE)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " ADD COLUMN e BYTE");
            execute("""
                    INSERT INTO t_offset_first_merge VALUES
                    ('2024-01-01T01:30:00.000000Z', 21, 21::BYTE, 78::BYTE, 51::BYTE),
                    ('2024-01-01T02:00:00.000000Z', 30, 30::BYTE, 80::BYTE, 52::BYTE),
                    ('2024-01-01T02:10:00.000000Z', 31, 31::BYTE, 81::BYTE, 53::BYTE),
                    ('2024-01-01T02:20:00.000000Z', 32, 32::BYTE, 82::BYTE, 54::BYTE),
                    ('2024-01-01T02:30:00.000000Z', 33, 33::BYTE, 83::BYTE, 55::BYTE)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            execute("ALTER TABLE " + t + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("""
                    INSERT INTO t_offset_first_merge VALUES
                    ('2024-01-01T01:20:00.000000Z', 20, 20::BYTE, 77::BYTE, 0::BYTE),
                    ('2024-01-01T02:00:00.000000Z', 30, 30::BYTE, 99::BYTE, 52::BYTE)
                    """);
            drainWalQueue();

            execute("ALTER TABLE " + t + " ALTER COLUMN d TYPE INT");
            execute("ALTER TABLE " + t + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, d, c FROM " + t + " WHERE ts < '2024-01-01T02:10:00.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            k\td\tc
                            1\tnull\tnull
                            2\tnull\tnull
                            3\tnull\tnull
                            4\tnull\tnull
                            5\t12\t42
                            10\t11\t0
                            20\t20\t77
                            21\t21\t78
                            30\t30\t99
                            """);

            // Also verify that a later action's key sort (actionRowOffset >= columnTopRowLimit)
            // does not lower columnTopRowLimit when RG 0 stays unchanged.
            final String t2 = "t_later_action_sort";
            execute("CREATE TABLE " + t2 + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " ADD COLUMN c INT");
            execute("""
                    INSERT INTO t_later_action_sort VALUES
                    ('2024-01-01T00:10:00.000000Z', 2, 10),
                    ('2024-01-01T00:20:00.000000Z', 3, 20),
                    ('2024-01-01T00:30:00.000000Z', 4, 30),
                    ('2024-01-01T02:00:00.000000Z', 10, 40),
                    ('2024-01-01T02:00:00.000000Z', 5, 50),
                    ('2024-01-01T02:10:00.000000Z', 6, 60),
                    ('2024-01-01T02:20:00.000000Z', 7, 70)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            // RG 0 is identical (kept unchanged, columnTopRowLimit = 2); RG 1 (rowOffset = 4 >= 2)
            // differs and sorts its disordered (02:00, k=10 / k=5).
            execute("""
                    INSERT INTO t_later_action_sort VALUES
                    ('2024-01-01T00:20:00.000000Z', 3, 20),
                    ('2024-01-01T02:10:00.000000Z', 6, 999)
                    """);
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t2)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\tnull
                            2\t10
                            3\t20
                            4\t30
                            5\t50
                            10\t40
                            6\t999
                            7\t70
                            """);
        });
    }

    @Test
    public void testOrderedPrefixSurvivesLaterTimestampSortAndNonReorderingPaths() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Disordered rows exist ONLY past columnTopRowLimit: row 0 (00:00, k=1) stays at
            // index 0 while rows 1..2 (01:00, k=20/k=10) sort -> countUnchangedLeadingRows exhausts
            // limit (r == n) and keeps column_top = 1.
            final String t1 = "t_ordered_prefix_later_sort";
            execute("CREATE TABLE " + t1 + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO " + t1 + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("ALTER TABLE " + t1 + " ADD COLUMN c BYTE");
            execute("""
                    INSERT INTO t_ordered_prefix_later_sort VALUES
                    ('2024-01-01T01:00:00.000000Z', 20, 20::BYTE),
                    ('2024-01-01T01:00:00.000000Z', 10, 10::BYTE)
                    """);
            drainWalQueue();
            execute("ALTER TABLE " + t1 + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t1 + " VALUES ('2024-01-01T01:00:00.000000Z', 20, 99::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t1 + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t1)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\tnull
                            10\t10
                            20\t99
                            """);

            // 2. Small-RG in-order appends with timestamp-only dedup (KEYS(ts)) and an already
            // key-ordered RG (getStoredOrderDedupSortVersion != UNSET), plus SKIP mode with a
            // non-reordering MERGE where removedRowCount < o3RowsUpToPartitionMax.
            final String t2 = "t_ts_only_and_ordered_skip";
            execute("CREATE TABLE " + t2 + " (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " ADD COLUMN c BYTE");
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T02:00:00.000000Z', 2, 20::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " DEDUP ENABLE UPSERT KEYS(ts)");
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T03:00:00.000000Z', 3, 30::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " DEDUP ENABLE UPSERT KEYS(ts, k)");
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T04:00:00.000000Z', 4, 40::BYTE)");
            drainWalQueue();
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T05:00:00.000000Z', 5, 50::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " DEDUP ENABLE SKIP KEYS(ts, k)");
            execute("INSERT INTO " + t2 + " VALUES ('2024-01-01T01:00:00.000000Z', 15, 15::BYTE)");
            drainWalQueue();
            execute("ALTER TABLE " + t2 + " ALTER COLUMN c TYPE INT");
            drainWalQueue();
            assertQuery("SELECT k, c FROM " + t2)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\tnull
                            15\t15
                            2\t20
                            3\t30
                            4\t40
                            5\t50
                            """);
        });
    }
}
