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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * End-to-end tests for general-purpose Parquet OLAP optimizations:
 * <ul>
 *   <li>Dual-threshold row group sizing ({@code row.group.size} + {@code row.group.max.bytes}),
 *       including disabling the byte cap with 0 and encoding single rows larger than the cap.</li>
 *   <li>Adaptive Phase-2 sparse mmap prefetching and cross-partition mmap lookahead.</li>
 *   <li>Incremental streaming ZSTD partial decompression for aux-only length queries.</li>
 *   <li>Zero-HashSet split-block Bloom filter encoding (dictionary-direct and linear/HLL)
 *       and point-lookup pruning.</li>
 * </ul>
 * All expectations are derived independently from the inserted data without consulting the
 * legacy engine.
 */
public class ParquetOlapOptimizationsTest extends AbstractCairoTest {

    @Test
    public void testAdaptiveSparseAndCrossPartitionMmapPrefetch() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 32);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_MAX_BYTES, 0);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");

            // 4 daily partitions, 384 rows per day = 12 row groups per partition (48 RGs total).
            execute("""
                    CREATE TABLE mp_t AS (
                        SELECT
                            x::INT id,
                            (x % 64)::INT tag,
                            ('url/' || x || '/' || rpad('', 96, 'a'))::VARCHAR url,
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + ((x - 1) / 384) * 86_400_000_000L + ((x - 1) % 384) * 1_000_000L) ts
                        FROM long_sequence(1536)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE mp_t CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // Independent expectations for id in [1..1536]:
            // 1. Ultra-sparse point lookup (id = 777 -> single RG, 1 row).
            final long expectedSparseLen = ("url/777/" + "a".repeat(96)).length();
            MmapPrefetchCoordinator.resetGlobalCounters();
            assertQuery("SELECT count() c, sum(length_bytes(url)) s FROM mp_t WHERE id = 777")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withQueryEngine(QueryEngine.BATCH)
                    .returns("c\ts\n1\t" + expectedSparseLen + "\n");

            // 2. Dense Phase-2 late materialization (tag = 5 hits 1536/64 = 24 rows, 1 per 2 RGs -> 50% RG density).
            long denseCount = 0;
            long denseLenSum = 0;
            for (int x = 1; x <= 1536; x++) {
                if (x % 64 == 5) {
                    denseCount++;
                    denseLenSum += ("url/" + x + "/" + "a".repeat(96)).length();
                }
            }
            MmapPrefetchCoordinator.resetGlobalCounters();
            assertQuery("SELECT count() c, sum(length_bytes(url)) s FROM mp_t WHERE tag = 5")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withQueryEngine(QueryEngine.BATCH)
                    .returns("c\ts\n" + denseCount + "\t" + denseLenSum + "\n");
            Assert.assertTrue(
                    "expected mmap prefetch across multi-partition Parquet scan",
                    MmapPrefetchCoordinator.getGlobalPrefetchedRgs() > 0
            );

            // 3. Full multi-partition forward and backward scans trigger cross-partition lookahead cleanly.
            final long totalIdSum = 1536L * 1537L / 2L;
            MmapPrefetchCoordinator.resetGlobalCounters();
            assertQuery("SELECT count() c, sum(id) s FROM mp_t")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withQueryEngine(QueryEngine.BATCH)
                    .returns("c\ts\n1536\t" + totalIdSum + "\n");
            Assert.assertTrue(
                    "expected positive prefetched RGs across 4 Parquet partitions",
                    MmapPrefetchCoordinator.getGlobalPrefetchedRgs() > 0
            );

            assertQuery("SELECT id FROM mp_t ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withQueryEngine(QueryEngine.BATCH)
                    .returns("id\n1536\n1535\n1534\n");

            // 4. Shared-snapshot self-join on the same multi-partition Parquet table exercises
            //    TableReader.getReadyParquetPartitionDecoder() across concurrent partition opens.
            assertQuery("SELECT count() c, sum(a.id) s FROM mp_t a JOIN mp_t b ON a.id = b.id WHERE a.tag = 5")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withQueryEngine(QueryEngine.BATCH)
                    .returns("c\ts\n" + denseCount + "\t" + ((24L * (5L + (23L * 64L + 5L))) / 2L) + "\n");
        });
    }

    @Test
    public void testDualThresholdRowGroupMaxBytesSplitsWideRowsAndHandlesGiantRow() throws Exception {
        assertMemoryLeak(() -> {
            // Large row-count limit (10,000), tight uncompressed byte limit (8 KiB).
            // 160 rows with ~260 bytes/row (~42 KiB total) must split into multiple row groups.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_MAX_BYTES, "8k");

            execute("""
                    CREATE TABLE rg_split AS (
                        SELECT
                            x::INT id,
                            ('row-' || x || '-' || rpad('', 240, 'z'))::VARCHAR payload,
                            ('2024-02-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L) ts
                        FROM long_sequence(160)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Add a trailing-day active partition so 2024-02-01 is inactive and converts to Parquet.
            execute("INSERT INTO rg_split VALUES (0, 'sentinel', '2024-02-02T00:00:00.000000Z')");
            execute("ALTER TABLE rg_split CONVERT PARTITION TO PARQUET LIST '2024-02-01'");

            final int splitRgCount = readParquetRowGroupCount("rg_split", 0);
            Assert.assertTrue("expected byte cap 8 KiB to produce > 1 row group, got " + splitRgCount, splitRgCount > 1);

            long expectedLenSum = 0;
            for (int x = 1; x <= 160; x++) {
                expectedLenSum += ("row-" + x + "-" + "z".repeat(240)).length();
            }
            assertQuery("SELECT count() c, sum(id) sid, sum(length_bytes(payload)) slen FROM rg_split WHERE ts < '2024-02-02'")
                    .noLeakCheck()
                    .returns("c\tsid\tslen\n160\t" + (160L * 161L / 2L) + "\t" + expectedLenSum + "\n");

            // Disabling the byte cap (0) keeps all 160 rows in 1 row group under row_group_size=10_000.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_MAX_BYTES, "0");
            execute("""
                    CREATE TABLE rg_uncapped AS (
                        SELECT
                            x::INT id,
                            ('row-' || x || '-' || rpad('', 240, 'z'))::VARCHAR payload,
                            ('2024-02-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L) ts
                        FROM long_sequence(160)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO rg_uncapped VALUES (0, 'sentinel', '2024-02-02T00:00:00.000000Z')");
            execute("ALTER TABLE rg_uncapped CONVERT PARTITION TO PARQUET LIST '2024-02-01'");
            Assert.assertEquals(1, readParquetRowGroupCount("rg_uncapped", 0));

            // Single giant row larger than row_group_max_bytes (32 KiB payload vs 4 KiB cap)
            // must still encode cleanly without stalling or truncating.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_MAX_BYTES, "4k");
            execute("""
                    CREATE TABLE rg_giant (id INT, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String giant = "G".repeat(32_768);
            execute("INSERT INTO rg_giant VALUES (1, '" + giant + "', '2024-02-02T00:00:00.000000Z'), (2, 'tiny', '2024-02-02T00:00:01.000000Z'), (0, 'sentinel', '2024-02-03T00:00:00.000000Z')");
            execute("ALTER TABLE rg_giant CONVERT PARTITION TO PARQUET LIST '2024-02-02'");

            Assert.assertTrue("expected giant row + trailing row to produce >= 1 RG", readParquetRowGroupCount("rg_giant", 0) >= 1);
            assertQuery("SELECT id, length_bytes(payload) len FROM rg_giant WHERE ts < '2024-02-03' ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\tlen
                            1\t32768
                            2\t4
                            """);
        });
    }

    @Test
    public void testZeroHashSetBloomFilterDictionaryAndHighCardinalityPruning() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 64);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_MAX_BYTES, 0);

            execute("""
                    CREATE TABLE bf_t (
                        hi_id LONG PARQUET(bloom_filter),
                        lo_sym SYMBOL PARQUET(bloom_filter),
                        tag VARCHAR PARQUET(bloom_filter),
                        v INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            // 512 rows -> 8 row groups:
            // - hi_id: unique 64-bit hashes (hits linear/HLL BloomFilterBuilder path)
            // - lo_sym: 4 distinct symbols per RG (hits dictionary-direct Prebuilt path)
            // - tag: low-cardinality dictionary VARCHAR (hits dictionary-direct Prebuilt path)
            execute("""
                    INSERT INTO bf_t
                    SELECT
                        x * 1_000_003L,
                        CASE WHEN x % 17 = 0 THEN NULL ELSE 'sym_' || (x % 4) END::SYMBOL,
                        CASE WHEN x % 23 = 0 THEN NULL ELSE 'tag_' || (x % 8) END::VARCHAR,
                        x::INT,
                        ('2024-03-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L)
                    FROM long_sequence(512)
                    """);
            // Add a trailing-day active partition so 2024-03-01 converts to Parquet.
            execute("INSERT INTO bf_t VALUES (-1L, 'sym_sentinel', 'tag_sentinel', 0, '2024-03-02T00:00:00.000000Z')");
            execute("ALTER TABLE bf_t CONVERT PARTITION TO PARQUET LIST '2024-03-01'");
            Assert.assertEquals(8, readParquetRowGroupCount("bf_t", 0));

            // Point lookup hitting row 333 on high-cardinality LONG column.
            assertQuery("SELECT v FROM bf_t WHERE hi_id = " + (333L * 1_000_003L))
                    .noLeakCheck()
                    .returns("v\n333\n");

            // Absent key on LONG, SYMBOL, and VARCHAR columns must return 0 rows cleanly.
            assertQuery("SELECT count() c FROM bf_t WHERE hi_id = 999_999_999_999L")
                    .noLeakCheck()
                    .returns("c\n0\n");
            assertQuery("SELECT count() c FROM bf_t WHERE lo_sym = 'sym_absent'")
                    .noLeakCheck()
                    .returns("c\n0\n");
            assertQuery("SELECT count() c FROM bf_t WHERE tag = 'tag_absent'")
                    .noLeakCheck()
                    .returns("c\n0\n");

            // Present SYMBOL and VARCHAR values return exact independently counted totals.
            int expectedSym2Count = 0;
            long expectedSym2Sum = 0;
            int expectedTag5Count = 0;
            for (int x = 1; x <= 512; x++) {
                if (x % 17 != 0 && x % 4 == 2) {
                    expectedSym2Count++;
                    expectedSym2Sum += x;
                }
                if (x % 23 != 0 && x % 8 == 5) {
                    expectedTag5Count++;
                }
            }
            assertQuery("SELECT count() c, sum(v) s FROM bf_t WHERE lo_sym = 'sym_2'")
                    .noLeakCheck()
                    .returns("c\ts\n" + expectedSym2Count + "\t" + expectedSym2Sum + "\n");
            assertQuery("SELECT count() c FROM bf_t WHERE tag = 'tag_5'")
                    .noLeakCheck()
                    .returns("c\n" + expectedTag5Count + "\n");
        });
    }

    @Test
    public void testZstdPartialStreamAuxOnlyLengthQueriesWithGrowingVarlen() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_LEVEL, 1);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2048);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 65_536);

            // Mix short, medium, long (up to 1500B), empty, and NULL VARCHAR values across 4,096 rows
            // so DLBA length prefixes span multiple ZSTD frames and exercise NeedAtLeast incremental resume.
            execute("""
                    CREATE TABLE zstd_len AS (
                        SELECT
                            x::INT id,
                            CASE
                                WHEN x % 31 = 0 THEN NULL
                                WHEN x % 29 = 0 THEN ''
                                WHEN x % 7 = 0 THEN rpad('', 1500, 'L') || x
                                WHEN x % 3 = 0 THEN rpad('', 180, 'M') || x
                                ELSE 's_' || x
                            END::VARCHAR payload,
                            ('2024-04-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L) ts
                        FROM long_sequence(4096)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Add a trailing-day active partition so 2024-04-01 is inactive and converts to Parquet.
            execute("INSERT INTO zstd_len VALUES (0, 'sentinel', '2024-04-02T00:00:00.000000Z')");
            execute("ALTER TABLE zstd_len CONVERT PARTITION TO PARQUET LIST '2024-04-01'");
            Assert.assertEquals(2, readParquetRowGroupCount("zstd_len", 0));

            long nonNullCount = 0;
            long sumLen = 0;
            long minLen = Long.MAX_VALUE;
            long maxLen = Long.MIN_VALUE;
            for (int x = 1; x <= 4096; x++) {
                if (x % 31 == 0) {
                    continue;
                }
                final int len;
                if (x % 29 == 0) {
                    len = 0;
                } else if (x % 7 == 0) {
                    len = 1500 + Integer.toString(x).length();
                } else if (x % 3 == 0) {
                    len = 180 + Integer.toString(x).length();
                } else {
                    len = 2 + Integer.toString(x).length();
                }
                nonNullCount++;
                sumLen += len;
                minLen = Math.min(minLen, len);
                maxLen = Math.max(maxLen, len);
            }

            assertQuery("""
                    SELECT
                        count(length_bytes(payload)) c,
                        sum(length_bytes(payload)) s,
                        min(length_bytes(payload)) mn,
                        max(length_bytes(payload)) mx
                    FROM zstd_len
                    WHERE ts < '2024-04-02' AND payload IS NOT NULL
                    """)
                    .noLeakCheck()
                    .returns("c\ts\tmn\tmx\n" + nonNullCount + "\t" + sumLen + "\t" + minLen + "\t" + maxLen + "\n");
            // In QuestDB SQL, length_bytes(NULL) returns -1.
            assertQuery("SELECT count() c FROM zstd_len WHERE ts < '2024-04-02' AND length_bytes(payload) = -1")
                    .noLeakCheck()
                    .returns("c\n" + (4096 - nonNullCount) + "\n");
        });
    }

    private static int readParquetRowGroupCount(String tableName, int partitionIndex) {
        final TableToken token = engine.verifyTableName(tableName);
        try (TableReader reader = engine.getReader(token)) {
            reader.openPartition(partitionIndex);
            final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(partitionIndex);
            Assert.assertNotNull("expected Parquet partition decoder for " + tableName, decoder);
            return decoder.getRowGroupCount();
        }
    }
}
