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

import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Files;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies automatic {@link ReaderScanProfile} engagement, eviction, Parquet parity,
 * exclusion gates, and unconditional reset on {@link io.questdb.griffin.batch.scan.TableScan}.
 */
public class TableScanProfileTest extends AbstractCairoTest {

    @Test
    public void testConfigValidationAndDefaults() throws Exception {
        assertMemoryLeak(() -> {
            TestUtils.copyMimeTypes(root);
            final Properties properties = new Properties();
            final CairoConfiguration propCfg = new PropServerConfiguration(
                    root, properties, null, LOG, new BuildInformationHolder()
            ).getCairoConfiguration();
            final CairoConfiguration defaultCfg = new DefaultCairoConfiguration(root);
            Assert.assertTrue(propCfg.isBatchScanProfileEnabled());
            Assert.assertTrue(defaultCfg.isBatchScanProfileEnabled());
            Assert.assertEquals(2, propCfg.getBatchScanProfileEvictPartitionMultiplier());
            Assert.assertEquals(2, defaultCfg.getBatchScanProfileEvictPartitionMultiplier());

            properties.setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED.getPropertyPath(), "false");
            properties.setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER.getPropertyPath(), "5");
            final CairoConfiguration customCfg = new PropServerConfiguration(
                    root, properties, null, LOG, new BuildInformationHolder()
            ).getCairoConfiguration();
            Assert.assertFalse(customCfg.isBatchScanProfileEnabled());
            Assert.assertEquals(5, customCfg.getBatchScanProfileEvictPartitionMultiplier());

            final CairoConfigurationWrapper wrapper = new CairoConfigurationWrapper(customCfg);
            Assert.assertFalse(wrapper.isBatchScanProfileEnabled());
            Assert.assertEquals(5, wrapper.getBatchScanProfileEvictPartitionMultiplier());

            for (String invalid : new String[]{"0", "-1", "-100", "abc"}) {
                properties.setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER.getPropertyPath(), invalid);
                try {
                    new PropServerConfiguration(root, properties, null, LOG, new BuildInformationHolder());
                    Assert.fail("expected ServerConfigurationException for value: " + invalid);
                } catch (ServerConfigurationException e) {
                    TestUtils.assertContains(
                            e.getMessage(),
                            "invalid configuration value [key=cairo.batch.scan.profile.evict.partition.multiplier, value=" + invalid + ']'
                    );
                }
            }
        });
    }

    @Test
    public void testDefaultProfilePreservedForSmallAndIneligibleScans() throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final ConcurrentLinkedQueue<ReaderScanProfile> seenProfiles = new ConcurrentLinkedQueue<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // 1) Single-frame small table (1 partition, 100 rows)
                execute(
                        "CREATE TABLE small_one AS (" +
                                "SELECT x, timestamp_sequence('2020-01-01T00:00:00', 1_000_000) ts FROM long_sequence(100)" +
                                ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                );
                // 2) Small-partition table at exact boundary: 4 partitions == maxOpenPartitions
                execute(
                        "CREATE TABLE small_four AS (" +
                                "SELECT x, timestamp_sequence('2020-01-01T00:00:00', 86_400_000_000L / 25) ts FROM long_sequence(100)" +
                                ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                );
                // 3) Large-partition table: 10 daily partitions (10 > 2 * 4 = 8), with indexed symbol
                execute(
                        "CREATE TABLE large_t (" +
                                "x LONG, sym SYMBOL INDEX, v VARCHAR, ts TIMESTAMP" +
                                ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                );
                execute(
                        "INSERT INTO large_t " +
                                "SELECT x, 's' || (x % 5), 'payload_string_value_' || x, " +
                                "timestamp_sequence('2020-01-01T00:00:00', 3_600_000_000L) " +
                                "FROM long_sequence(240)"
                );

                engine.setReaderListener((reader, partitionIndex) -> seenProfiles.add(reader.getScanProfile()));

                // Single-frame scan
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\n5050\n", "SELECT sum(x) FROM small_one");
                assertAllDefaultAndCached(trackingFf, seenProfiles, "single-frame");

                // Small-partition table (4 partitions <= maxOpenPartitions)
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\n5050\n", "SELECT sum(x) FROM small_four");
                assertAllDefaultAndCached(trackingFf, seenProfiles, "small-partition");

                // LIMIT 10 on 10-partition table
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery(
                        "x\n1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n",
                        "SELECT x FROM large_t LIMIT 10"
                );
                assertAllDefaultAndCached(trackingFf, seenProfiles, "LIMIT 10");

                // LIMIT 10, 20 on 10-partition table
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery(
                        "x\n11\n12\n13\n14\n15\n16\n17\n18\n19\n20\n",
                        "SELECT x FROM large_t LIMIT 10, 20"
                );
                assertAllDefaultAndCached(trackingFf, seenProfiles, "LIMIT 10, 20");

                // Negative LIMIT -5 (tail read via openTail)
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery(
                        "x\n236\n237\n238\n239\n240\n",
                        "SELECT x FROM large_t LIMIT -5"
                );
                assertAllDefaultAndCached(trackingFf, seenProfiles, "LIMIT -5");

                // Backward scan (ORDER BY ts DESC) on 10-partition table: drain all rows so ORDER BY is not elided
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                try (
                        RecordCursorFactory factory = select("SELECT ts, x FROM large_t ORDER BY ts DESC");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    long rows = 0;
                    long firstX = -1;
                    long lastX = -1;
                    while (cursor.hasNext()) {
                        final long x = cursor.getRecord().getLong(1);
                        if (rows == 0) {
                            firstX = x;
                        }
                        lastX = x;
                        rows++;
                    }
                    Assert.assertEquals(240, rows);
                    Assert.assertEquals(240, firstX);
                    Assert.assertEquals(1, lastX);
                }
                Assert.assertTrue("expected all 10 partitions opened on backward scan, got " + seenProfiles.size(), seenProfiles.size() >= 10);
                assertAllDefaultAndCached(trackingFf, seenProfiles, "backward ORDER BY ts DESC");

                // Indexed symbol scan on 10-partition table
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery(
                        "count\n48\n",
                        "SELECT count() FROM large_t WHERE sym = 's1'"
                );
                assertAllDefaultAndCached(trackingFf, seenProfiles, "indexed symbol scan");

                // Interval scan touching 1 partition (<= maxOpenPartitions)
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery(
                        "count\n24\n",
                        "SELECT count() FROM large_t WHERE ts IN '2020-01-01'"
                );
                assertAllDefaultAndCached(trackingFf, seenProfiles, "single-partition interval");

                // Multiple intervals all inside 1 partition must deduplicate to 1 partition (not 6)
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery(
                        "sum\n21\n",
                        "SELECT sum(x) FROM large_t WHERE ts IN (" +
                                "'2020-01-01T00:00:00', '2020-01-01T01:00:00', '2020-01-01T02:00:00', " +
                                "'2020-01-01T03:00:00', '2020-01-01T04:00:00', '2020-01-01T05:00:00')"
                );
                assertAllDefaultAndCached(trackingFf, seenProfiles, "deduped single-partition multi-interval");

                // Out-of-range and empty intervals -> 0 scanned partitions -> DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\nnull\n", "SELECT sum(x) FROM large_t WHERE ts >= '2025-01-01'");
                assertAllDefaultAndCachedAllowEmpty(trackingFf, seenProfiles, "out-of-range interval");

                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\nnull\n", "SELECT sum(x) FROM large_t WHERE ts > '2020-01-05' AND ts < '2020-01-02'");
                assertAllDefaultAndCachedAllowEmpty(trackingFf, seenProfiles, "empty interval");

                // Empty partitioned table and unpartitioned table (> batch size to bypass single-frame) -> DEFAULT
                execute("CREATE TABLE empty_t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute(
                        "CREATE TABLE unpart_t AS (" +
                                "SELECT x, timestamp_sequence('2020-01-01T00:00:00', 1_000_000L) ts FROM long_sequence(3000)" +
                                ") TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL"
                );
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\nnull\n", "SELECT sum(x) FROM empty_t");
                assertAllDefaultAndCachedAllowEmpty(trackingFf, seenProfiles, "empty table");

                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\n4501500\n", "SELECT sum(x) FROM unpart_t");
                assertAllDefaultAndCached(trackingFf, seenProfiles, "unpartitioned table");

                // UPDATE statement on 10-partition table (isUpdate == true)
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                execute("UPDATE large_t SET x = x + 1");
                assertAllDefaultAndCached(trackingFf, seenProfiles, "UPDATE");

                // Disabled via config on full 10-partition scan
                setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "false");
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                // sum(2..241) = 240 * 243 / 2 = 29160
                assertBatchQuery("sum\n29160\n", "SELECT sum(x) FROM large_t");
                assertAllDefaultAndCached(trackingFf, seenProfiles, "config disabled");

                // Re-enable config, but run under LEGACY query engine: LEGACY must stay 100% untouched
                setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                assertBatchQuery("sum\n29160\n", "SELECT sum(x) FROM large_t");
                assertAllDefaultAndCached(trackingFf, seenProfiles, "LEGACY engine");

                // Verify MmapCache sharing is preserved under DEFAULT (two concurrent readers share addresses)
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                engine.releaseAllReaders();
                final long reuseBefore = Files.getMmapReuseCount();
                try (TableReader r1 = getReader("small_four"); TableReader r2 = getReader("small_four")) {
                    r1.openPartition(0);
                    r2.openPartition(0);
                    final long addr1 = r1.getColumn(TableReader.getPrimaryColumnIndex(r1.getColumnBase(0), 0)).getPageAddress(0);
                    final long addr2 = r2.getColumn(TableReader.getPrimaryColumnIndex(r2.getColumnBase(0), 0)).getPageAddress(0);
                    Assert.assertEquals(addr1, addr2);
                    Assert.assertTrue("expected MmapCache reuse under DEFAULT", Files.getMmapReuseCount() > reuseBefore);
                }
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testMultiScanSharedSnapshotCoordination() throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final ConcurrentLinkedQueue<String> partitionOpens = new ConcurrentLinkedQueue<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                execute(
                        "CREATE TABLE t_multi (" +
                                "x LONG, sym SYMBOL INDEX, v VARCHAR, ts TIMESTAMP" +
                                ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                );
                execute(
                        "INSERT INTO t_multi " +
                                "SELECT x, 's' || (x % 5), 'payload_multi_' || x, " +
                                "timestamp_sequence('2020-01-01T00:00:00', 3_600_000_000L) " +
                                "FROM long_sequence(240)"
                );
                engine.setReaderListener((reader, partitionIndex) -> {
                    if ("t_multi".equals(reader.getTableToken().getTableName())) {
                        partitionOpens.add(partitionIndex + ":" + reader.getScanProfile());
                    }
                });

                // 1) Self-JOIN of two compatible 10-partition forward scans sharing one TableReaderSnapshot:
                //    both run under SEQUENTIAL_EVICT, neither resets the other prematurely, all 10 evict on close
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n28920\n",
                        "SELECT sum(a.x) FROM t_multi a JOIN t_multi b ON a.ts = b.ts"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT on self-join, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                Assert.assertTrue("expected sequential hints on self-join", !trackingFf.sequentialHints.isEmpty());
                Assert.assertEquals(trackingFf.sequentialHints.size(), trackingFf.dontneedHints.size());
                try (TableReader reader = getReader("t_multi")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }

                // 2) UNION ALL escalation: 6-partition SEQUENTIAL_CACHED + 10-partition SEQUENTIAL_EVICT
                //    sharing one TableReaderSnapshot escalates to SEQUENTIAL_EVICT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // 6 days sum (10440) + 10 days sum (28920) = 39360
                assertSinglePassSql(
                        "sum\n39360\n",
                        "SELECT sum(x) FROM (" +
                                "SELECT x FROM t_multi WHERE ts >= '2020-01-01' AND ts < '2020-01-07' " +
                                "UNION ALL " +
                                "SELECT x FROM t_multi" +
                                ")"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT escalation on UNION ALL, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                Assert.assertTrue(!trackingFf.sequentialHints.isEmpty());
                Assert.assertEquals(trackingFf.sequentialHints.size(), trackingFf.dontneedHints.size());
                try (TableReader reader = getReader("t_multi")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }

                // 3) Forward 10-partition scan + LIMIT 10 scan sharing one TableReaderSnapshot:
                //    incompatible LIMIT 10 vetoes reader-wide sequential mode -> stays DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n28975\n",
                        "SELECT sum(x) FROM (SELECT x FROM t_multi UNION ALL SELECT x FROM (SELECT x FROM t_multi LIMIT 10))"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected DEFAULT veto on forward + LIMIT 10 UNION ALL, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                // 4) Self-JOIN of forward 10-partition scan + LIMIT 10 subquery: vetoed to DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n55\n",
                        "SELECT sum(a.x) FROM t_multi a JOIN (SELECT x FROM t_multi LIMIT 10) b ON a.x = b.x"
                );
                Assert.assertFalse(partitionOpens.isEmpty());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected DEFAULT veto on forward JOIN LIMIT 10, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                // 5) Forward 10-partition scan + backward scan (ORDER BY ts DESC with large LIMIT > 524288 so limit
                //    alone does not veto): backward scan vetoes reader-wide sequential mode -> stays DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n57840\n",
                        "SELECT sum(x) FROM (" +
                                "SELECT x FROM t_multi " +
                                "UNION ALL " +
                                "SELECT x FROM (SELECT x, ts FROM t_multi ORDER BY ts DESC LIMIT 600000)" +
                                ")"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected DEFAULT veto on forward + backward UNION ALL, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                // 6) Forward 10-partition scan + small 2-partition interval scan sharing one TableReaderSnapshot:
                //    small interval scan vetoes reader-wide sequential mode -> stays DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // 10 days sum (28920) + 2 days sum (48 * 49 / 2 = 1176) = 30096
                assertSinglePassSql(
                        "sum\n30096\n",
                        "SELECT sum(x) FROM (" +
                                "SELECT x FROM t_multi " +
                                "UNION ALL " +
                                "SELECT x FROM t_multi WHERE ts >= '2020-01-01' AND ts < '2020-01-03'" +
                                ")"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected DEFAULT veto on forward + small-interval UNION ALL, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                // 7) Forward 10-partition scan + indexed symbol scan: indexed scan gets a private TableReader
                //    under DEFAULT (uncontaminated), while forward scan runs SEQUENTIAL_EVICT on its own reader
                engine.releaseAllReaders();
                trackingFf.reset();
                final ConcurrentHashMap<Integer, ConcurrentLinkedQueue<ReaderScanProfile>> profilesByReader = new ConcurrentHashMap<>();
                engine.setReaderListener((reader, partitionIndex) -> {
                    if ("t_multi".equals(reader.getTableToken().getTableName())) {
                        profilesByReader
                                .computeIfAbsent(System.identityHashCode(reader), k -> new ConcurrentLinkedQueue<>())
                                .add(reader.getScanProfile());
                    }
                });
                assertSinglePassSql(
                        "count\n288\n",
                        "SELECT count() FROM (SELECT x FROM t_multi UNION ALL SELECT x FROM t_multi WHERE sym = 's1')"
                );
                Assert.assertEquals("indexed branch must use its own private TableReader", 2, profilesByReader.size());
                int evictReaders = 0;
                int defaultReaders = 0;
                for (ConcurrentLinkedQueue<ReaderScanProfile> profiles : profilesByReader.values()) {
                    boolean allDefault = true;
                    boolean allEvict = true;
                    for (ReaderScanProfile p : profiles) {
                        allDefault &= (p == ReaderScanProfile.DEFAULT);
                        allEvict &= (p == ReaderScanProfile.SEQUENTIAL_EVICT);
                    }
                    if (allDefault) {
                        defaultReaders++;
                    } else if (allEvict) {
                        evictReaders++;
                    } else {
                        Assert.fail("mixed scan profiles on single reader: " + profiles);
                    }
                }
                Assert.assertEquals("expected 1 private DEFAULT reader for indexed branch", 1, defaultReaders);
                Assert.assertEquals("expected 1 SEQUENTIAL_EVICT reader for forward branch", 1, evictReaders);
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testPartitionGapsAndWarmReaderReuseAndLimitBoundaries() throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final ConcurrentLinkedQueue<String> partitionOpens = new ConcurrentLinkedQueue<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

                // 1) Partition gaps in countScannedPartitions(): drop days 2..5 from a 10-day table
                createNativeTable("t_gaps", WalMode.NO_WAL, 10, 24);
                execute("ALTER TABLE t_gaps DROP PARTITION LIST '2020-01-02', '2020-01-03', '2020-01-04', '2020-01-05'");
                engine.setReaderListener((reader, partitionIndex) -> partitionOpens.add(
                        reader.getTableToken().getTableName() + ":" + partitionIndex + ":" + reader.getScanProfile()
                ));

                // 1a) Gap-only interval [Jan 3, Jan 5) -> 0 partitions -> DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\nnull\n", "SELECT sum(x) FROM t_gaps WHERE ts >= '2020-01-03' AND ts < '2020-01-05'");
                Assert.assertEquals(0, partitionOpens.size());
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());

                // 1b) Gap-straddling interval [Jan 3, Jan 10): starts in dropped gap, covers days 6..9 = 4 partitions (<= 4) -> DEFAULT
                //     (Without gap adjustment, Day 1 would be over-counted as partition 0 -> 5 > 4 -> wrong SEQUENTIAL_CACHED)
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // Rows 121..216 (96 rows): sum = 96 * (121 + 216) / 2 = 16176
                assertSinglePassSql("sum\n16176\n", "SELECT sum(x) FROM t_gaps WHERE ts >= '2020-01-03' AND ts < '2020-01-10'");
                Assert.assertEquals(4, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected DEFAULT for 4 gap-straddling partitions, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                // 1c) Gap-straddling interval [Jan 3, Jan 11): covers days 6..10 = 5 partitions (> 4) -> SEQUENTIAL_CACHED
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // Rows 121..240 (120 rows): sum = 120 * (121 + 240) / 2 = 21660
                assertSinglePassSql("sum\n21660\n", "SELECT sum(x) FROM t_gaps WHERE ts >= '2020-01-03' AND ts < '2020-01-11'");
                Assert.assertEquals(5, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_CACHED for 5 gap-straddling partitions, got " + open, open.endsWith(":SEQUENTIAL_CACHED"));
                }
                Assert.assertTrue(!trackingFf.sequentialHints.isEmpty());

                // 2) Exact SCAN_PROFILE_MIN_LIMIT_ROWS boundary (256 * 2048 = 524288 vs 524289) + large-offset small-take
                createNativeTable("t_bounds", WalMode.NO_WAL, 10, 24);

                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\n28920\n", "SELECT sum(x) FROM (SELECT x FROM t_bounds LIMIT 524288)");
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected DEFAULT at exact LIMIT 524288, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\n28920\n", "SELECT sum(x) FROM (SELECT x FROM t_bounds LIMIT 524289)");
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT at LIMIT 524289, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(10, trackingFf.dontneedHints.size());

                // Large offset, small take (10 rows <= 524288) -> DEFAULT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\nnull\n", "SELECT sum(x) FROM (SELECT x FROM t_bounds LIMIT 1000000, 1000010)");
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());

                // 3) Warm pooled TableReader reuse WITHOUT releaseAllReaders() (Native):
                //    3a) Small DEFAULT query leaves warm partition 0 open in MmapCache
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("x\n1\n2\n3\n4\n5\n", "SELECT x FROM t_bounds LIMIT 5");
                Assert.assertEquals(1, partitionOpens.size());
                Assert.assertEquals(0, trackingFf.sequentialHints.size());

                //    3b) Full SEQUENTIAL_EVICT scan reuses that warm pooled reader WITHOUT releaseAllReaders():
                //        warm partition 0 (opened under DEFAULT in MmapCache) must NOT get DONTNEED,
                //        while partitions 1..9 (opened with mapRONoCache) DO get SEQUENTIAL + DONTNEED
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\n28920\n", "SELECT sum(x) FROM t_bounds");
                Assert.assertEquals(9, trackingFf.sequentialHints.size());
                Assert.assertEquals(9, trackingFf.dontneedHints.size());
                Assert.assertEquals(9, trackingFf.mmapNoCacheCount.get());

                //    3c) Second SEQUENTIAL_EVICT scan WITHOUT releaseAllReaders() reuses closed MemoryCMRDetachedImpl slots
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\n28920\n", "SELECT sum(x) FROM t_bounds");
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(10, trackingFf.dontneedHints.size());
                Assert.assertEquals(10, trackingFf.mmapNoCacheCount.get());

                // 4) Warm pooled TableReader reuse WITHOUT releaseAllReaders() (Parquet: exercises parquetMem reuse branch)
                createNativeTable("t_pq_warm", WalMode.NO_WAL, 11, 24);
                execute("ALTER TABLE t_pq_warm CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-11'");
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\n28920\n", "SELECT sum(x) FROM t_pq_warm WHERE ts >= '2020-01-01' AND ts < '2020-01-11'");
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(10, trackingFf.dontneedHints.size());

                // Second pass WITHOUT releaseAllReaders(): reuses existing MemoryCMRDetachedImpl in parquetPartitions[]
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql("sum\n28920\n", "SELECT sum(x) FROM t_pq_warm WHERE ts >= '2020-01-01' AND ts < '2020-01-11'");
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(10, trackingFf.dontneedHints.size());
                for (String path : trackingFf.sequentialHints) {
                    Assert.assertTrue("expected data.parquet, got " + path, path.endsWith("data.parquet"));
                }
                for (String path : trackingFf.dontneedHints) {
                    Assert.assertTrue("expected data.parquet, got " + path, path.endsWith("data.parquet"));
                }
                try (TableReader reader = getReader("t_pq_warm")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testPinnedSnapshotOutlivingReleaseEvictsOnPinClose() throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final AtomicReference<QuietCloseable> pinRef = new AtomicReference<>();
            final AtomicReference<TableReader> readerRef = new AtomicReference<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                createNativeTable("t_pinned", WalMode.NO_WAL, 10, 24);
                engine.releaseAllReaders();
                trackingFf.reset();

                engine.setReaderListener((reader, partitionIndex) -> {
                    if ("t_pinned".equals(reader.getTableToken().getTableName()) && pinRef.get() == null) {
                        final TableReaderSnapshot snapshot = reader.getSharedPartitions();
                        if (snapshot != null && pinRef.compareAndSet(null, snapshot.pin())) {
                            readerRef.set(reader);
                        }
                    }
                });

                // Self-JOIN opens a shared TableReaderSnapshot under SEQUENTIAL_EVICT
                assertSinglePassSql(
                        "sum\n28920\n",
                        "SELECT sum(a.x) FROM t_pinned a JOIN t_pinned b ON a.ts = b.ts"
                );
                engine.setReaderListener(null);

                final QuietCloseable pin = pinRef.get();
                final TableReader pinnedReader = readerRef.get();
                Assert.assertNotNull("expected shared TableReaderSnapshot pin", pin);
                Assert.assertNotNull(pinnedReader);

                // TableScan.release() has already run, but the pin still keeps the snapshot alive:
                // scanProfile must already be DEFAULT, partitions are still open, and 0 DONTNEED emitted yet
                Assert.assertEquals(ReaderScanProfile.DEFAULT, pinnedReader.getScanProfile());
                Assert.assertEquals(10, pinnedReader.calculateOpenPartitionCount());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());

                // Concurrent small query while the snapshot is pinned checks out a fresh reader under DEFAULT
                final int seqBeforeSmall = trackingFf.sequentialHints.size();
                final int noCacheBeforeSmall = trackingFf.mmapNoCacheCount.get();
                final ConcurrentLinkedQueue<ReaderScanProfile> smallProfiles = new ConcurrentLinkedQueue<>();
                engine.setReaderListener((reader, partitionIndex) -> smallProfiles.add(reader.getScanProfile()));
                try {
                    assertSinglePassSql("x\n1\n2\n3\n4\n5\n", "SELECT x FROM t_pinned LIMIT 5");
                } finally {
                    engine.setReaderListener(null);
                }
                Assert.assertFalse(smallProfiles.isEmpty());
                for (ReaderScanProfile p : smallProfiles) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, p);
                }
                Assert.assertEquals(seqBeforeSmall, trackingFf.sequentialHints.size());
                Assert.assertEquals(noCacheBeforeSmall, trackingFf.mmapNoCacheCount.get());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());

                // Releasing the pin closes the snapshot -> goPassive() -> closeExcessPartitions() evicts all 10 with DONTNEED
                pinRef.set(null);
                pin.close();
                Assert.assertEquals(0, pinnedReader.calculateOpenPartitionCount());
                Assert.assertEquals(seqBeforeSmall, trackingFf.dontneedHints.size());
                Assert.assertEquals(ReaderScanProfile.DEFAULT, pinnedReader.getScanProfile());
            } finally {
                engine.setReaderListener(null);
                Misc.free(pinRef.getAndSet(null));
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testReleaseScanAfterReaderCloseAndExpelDoesNotFailOrLeak() throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final AtomicReference<TableReader> privateReaderRef = new AtomicReference<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                execute(
                        "CREATE TABLE t_expel (" +
                                "x LONG, sym SYMBOL INDEX, ts TIMESTAMP" +
                                ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"
                );
                execute(
                        "INSERT INTO t_expel " +
                                "SELECT x, 's' || (x % 5), " +
                                "timestamp_sequence('2020-01-01T00:00:00', 3_600_000_000L) " +
                                "FROM long_sequence(240)"
                );
                engine.releaseAllReaders();
                trackingFf.reset();

                // 1) Direct ReaderPool.R with active EVICT/CACHED/VETO holders closed and expelled:
                //    stale release calls must be safe no-ops under both -ea and -da
                final ReaderPool.R directReader = (ReaderPool.R) getReader("t_expel");
                Assert.assertFalse(directReader.isDetached());
                directReader.updateScanProfileHolder(TableReader.SCAN_PROFILE_NONE, TableReader.SCAN_PROFILE_EVICT);
                directReader.updateScanProfileHolder(TableReader.SCAN_PROFILE_NONE, TableReader.SCAN_PROFILE_CACHED);
                Assert.assertEquals(ReaderScanProfile.SEQUENTIAL_EVICT, directReader.getScanProfile());
                directReader.openPartition(0);
                directReader.closeAndExpel();
                Assert.assertFalse(directReader.isOpen());
                Assert.assertEquals(ReaderScanProfile.DEFAULT, directReader.getScanProfile());
                directReader.updateScanProfileHolder(TableReader.SCAN_PROFILE_EVICT, TableReader.SCAN_PROFILE_NONE);
                directReader.updateScanProfileHolder(TableReader.SCAN_PROFILE_CACHED, TableReader.SCAN_PROFILE_NONE);
                directReader.updateScanProfileHolder(TableReader.SCAN_PROFILE_VETO, TableReader.SCAN_PROFILE_NONE);
                Assert.assertEquals(ReaderScanProfile.DEFAULT, directReader.getScanProfile());
                Assert.assertEquals(0, engine.getBusyReaderCount());

                // 2) Real SQL batch TableScan whose non-detached private ReaderPool.R is closed and expelled
                //    before TableScan.releaseScan() runs on cursor close
                engine.releaseAllReaders();
                trackingFf.reset();
                engine.setReaderListener((reader, partitionIndex) -> {
                    if ("t_expel".equals(reader.getTableToken().getTableName())
                            && reader instanceof ReaderPool.R pooled
                            && !pooled.isDetached()) {
                        privateReaderRef.compareAndSet(null, reader);
                    }
                });

                try (RecordCursorFactory factory = select(
                        "SELECT x FROM t_expel WHERE ts >= '2020-01-01' AND sym = 's1' UNION ALL SELECT x FROM t_expel"
                )) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        cursor.getRecord().getLong(0);

                        final TableReader privateReader = privateReaderRef.get();
                        Assert.assertNotNull("expected non-detached private ReaderPool.R capture", privateReader);
                        Assert.assertTrue(privateReader.isOpen());

                        // Expel the non-detached reader before TableScan.releaseScan() runs on cursor.close()
                        ((ReaderPool.R) privateReader).closeAndExpel();
                        Assert.assertFalse(privateReader.isOpen());
                        Assert.assertEquals(ReaderScanProfile.DEFAULT, privateReader.getScanProfile());
                    }
                } finally {
                    engine.setReaderListener(null);
                }

                // Table and pool remain healthy with zero leaked readers or memory
                Assert.assertEquals(0, engine.getBusyReaderCount());
                assertBatchQuery("sum\n28920\n", "SELECT sum(x) FROM t_expel");
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testPlatformWithoutSequentialHintsStaysDefault() throws Exception {
        if (Os.isLinux()) {
            // On Linux POSIX_MADV_SEQUENTIAL is always supported; this test checks the unsupported-OS gate.
            return;
        }
        final TrackingFilesFacade nativeFf = new TrackingFilesFacade(false);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");

        assertMemoryLeak(nativeFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final ConcurrentLinkedQueue<ReaderScanProfile> seenProfiles = new ConcurrentLinkedQueue<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                createNativeTable("t_non_linux", WalMode.NO_WAL, 10, 24);
                engine.setReaderListener((reader, partitionIndex) -> seenProfiles.add(reader.getScanProfile()));
                engine.releaseAllReaders();
                nativeFf.reset();

                assertBatchQuery("sum\n28920\n", "SELECT sum(x) FROM t_non_linux");
                Assert.assertFalse(seenProfiles.isEmpty());
                for (ReaderScanProfile profile : seenProfiles) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, profile);
                }
                Assert.assertEquals(0, nativeFf.mmapNoCacheCount.get());
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testScanProfileResetOnCancelOomErrorAndRewindNoWal() throws Exception {
        assertScanProfileResetOnFailureAndRewind(WalMode.NO_WAL);
    }

    @Test
    public void testScanProfileResetOnCancelOomErrorAndRewindWithWal() throws Exception {
        assertScanProfileResetOnFailureAndRewind(WalMode.WITH_WAL);
    }

    @Test
    public void testSequentialCachedAndEvictOnNativeNoWal() throws Exception {
        assertSequentialCachedAndEvictOnNative(WalMode.NO_WAL);
    }

    @Test
    public void testSequentialCachedAndEvictOnNativeWithWal() throws Exception {
        assertSequentialCachedAndEvictOnNative(WalMode.WITH_WAL);
    }

    @Test
    public void testSequentialCachedAndEvictOnParquetNoWal() throws Exception {
        assertSequentialCachedAndEvictOnParquet(WalMode.NO_WAL);
    }

    @Test
    public void testSequentialCachedAndEvictOnParquetWithWal() throws Exception {
        assertSequentialCachedAndEvictOnParquet(WalMode.WITH_WAL);
    }

    private static void assertAllDefaultAndCached(
            TrackingFilesFacade ff,
            ConcurrentLinkedQueue<ReaderScanProfile> seenProfiles,
            String label
    ) {
        Assert.assertFalse(label + ": expected at least one partition open", seenProfiles.isEmpty());
        assertAllDefaultAndCachedAllowEmpty(ff, seenProfiles, label);
    }

    private static void assertAllDefaultAndCachedAllowEmpty(
            TrackingFilesFacade ff,
            ConcurrentLinkedQueue<ReaderScanProfile> seenProfiles,
            String label
    ) {
        for (ReaderScanProfile profile : seenProfiles) {
            Assert.assertEquals(label + ": expected DEFAULT profile", ReaderScanProfile.DEFAULT, profile);
        }
        Assert.assertEquals(label + ": expected 0 sequential madvise calls", 0, ff.sequentialHints.size());
        Assert.assertEquals(label + ": expected 0 dontneed madvise calls", 0, ff.dontneedHints.size());
        Assert.assertEquals(label + ": expected 0 mmapNoCache calls", 0, ff.mmapNoCacheCount.get());
    }

    private void assertScanProfileResetOnFailureAndRewind(WalMode walMode) throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final SqlExecutionCircuitBreaker prevBreaker = sqlExecutionContext.getCircuitBreaker();
            final ConcurrentLinkedQueue<ReaderScanProfile> seenProfiles = new ConcurrentLinkedQueue<>();
            final AtomicReference<io.questdb.cairo.pool.ReaderPool.ReaderListener> activeListener = new AtomicReference<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                createNativeTable("t_reset", walMode, 10, 24);
                final long expectedSum = 240L * 241L / 2L; // 28920
                // Install one delegating listener before creating pooled readers so reused readers always observe the active phase
                engine.setReaderListener((reader, partitionIndex) -> {
                    final io.questdb.cairo.pool.ReaderPool.ReaderListener delegate = activeListener.get();
                    if (delegate != null) {
                        delegate.onOpenPartition(reader, partitionIndex);
                    }
                });

                // 1) Cancellation mid-scan via circuit breaker tripped on partition 3
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                final SqlExecutionContextImpl ctxImpl = (SqlExecutionContextImpl) sqlExecutionContext;
                ctxImpl.with(breaker);
                activeListener.set((reader, partitionIndex) -> {
                    seenProfiles.add(reader.getScanProfile());
                    if (partitionIndex == 3) {
                        breaker.cancel();
                    }
                });
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                try (RecordCursorFactory factory = select("SELECT sum(x) FROM t_reset")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    }
                    Assert.fail("expected cancellation exception");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancelled error: " + e.getMessage(), e.isInterruption() || e.getMessage().contains("cancelled"));
                } finally {
                    ctxImpl.with(prevBreaker);
                    activeListener.set(null);
                }
                Assert.assertTrue("expected SEQUENTIAL_EVICT before cancel", seenProfiles.contains(ReaderScanProfile.SEQUENTIAL_EVICT));
                Assert.assertTrue("expected DONTNEED cleanup after cancel", !trackingFf.dontneedHints.isEmpty());
                assertReaderResetAndSubsequentSmallQueryDefault("t_reset", trackingFf, activeListener);

                // 2) OOM / per-query memory limit trip mid-scan AFTER SEQUENTIAL_EVICT opens partitions
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                activeListener.set((reader, partitionIndex) -> seenProfiles.add(reader.getScanProfile()));
                // 240 rows x ~2 KiB distinct group keys -> ~500 KiB total; 256 KiB cap lets SEQUENTIAL_EVICT open
                // partitions first, then trips OOM while growing the GROUP BY map mid-scan
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                try (RecordCursorFactory factory = select("SELECT v || rpad('z', 2000, 'z') k, sum(x) FROM t_reset GROUP BY k")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(1);
                        }
                    }
                    Assert.fail("expected query memory limit exception");
                } catch (CairoException e) {
                    Assert.assertTrue("expected memory limit error: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    activeListener.set(null);
                }
                Assert.assertTrue("expected SEQUENTIAL_EVICT before OOM", seenProfiles.contains(ReaderScanProfile.SEQUENTIAL_EVICT));
                Assert.assertTrue("expected DONTNEED cleanup after OOM", !trackingFf.dontneedHints.isEmpty());
                assertReaderResetAndSubsequentSmallQueryDefault("t_reset", trackingFf, activeListener);

                // 3) IO error during partition open mid-scan
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                final AtomicBoolean failOnce = new AtomicBoolean(true);
                trackingFf.failOnPathContains = "2020-01-06";
                trackingFf.failOnce = failOnce;
                activeListener.set((reader, partitionIndex) -> seenProfiles.add(reader.getScanProfile()));
                try (RecordCursorFactory factory = select("SELECT sum(x) FROM t_reset")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    }
                    Assert.fail("expected injected IO error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getMessage(), "injected open failure");
                } finally {
                    trackingFf.failOnPathContains = null;
                    trackingFf.failOnce = null;
                    activeListener.set(null);
                }
                Assert.assertTrue("expected SEQUENTIAL_EVICT before IO error", seenProfiles.contains(ReaderScanProfile.SEQUENTIAL_EVICT));
                Assert.assertTrue("expected DONTNEED cleanup after IO error", !trackingFf.dontneedHints.isEmpty());
                assertReaderResetAndSubsequentSmallQueryDefault("t_reset", trackingFf, activeListener);

                // 4) Cursor toTop() / reuse across multiple passes
                engine.releaseAllReaders();
                trackingFf.reset();
                seenProfiles.clear();
                activeListener.set((reader, partitionIndex) -> seenProfiles.add(reader.getScanProfile()));
                try (RecordCursorFactory factory = select("SELECT x, v FROM t_reset")) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int partial = 0;
                        while (partial < 50 && cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                            partial++;
                        }
                        Assert.assertEquals(50, partial);

                        // Rewind mid-stream and read full result
                        cursor.toTop();
                        long sum = 0;
                        int count = 0;
                        while (cursor.hasNext()) {
                            sum += cursor.getRecord().getLong(0);
                            count++;
                        }
                        Assert.assertEquals(240, count);
                        Assert.assertEquals(expectedSum, sum);
                    }
                } finally {
                    activeListener.set(null);
                }
                Assert.assertTrue("expected SEQUENTIAL_EVICT during toTop scan", seenProfiles.contains(ReaderScanProfile.SEQUENTIAL_EVICT));
                Assert.assertTrue("expected DONTNEED after toTop scan", !trackingFf.dontneedHints.isEmpty());
                assertReaderResetAndSubsequentSmallQueryDefault("t_reset", trackingFf, activeListener);
            } finally {
                activeListener.set(null);
                engine.setReaderListener(null);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(prevBreaker);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private void assertBatchQuery(String expected, String sql) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .withContext(sqlExecutionContext)
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .returns(expected);
    }

    private void assertSinglePassSql(String expected, String sql) throws Exception {
        sink.clear();
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        TestUtils.assertEquals(expected, sink);
    }

    private void assertReaderResetAndSubsequentSmallQueryDefault(
            String tableName,
            TrackingFilesFacade trackingFf,
            AtomicReference<io.questdb.cairo.pool.ReaderPool.ReaderListener> activeListener
    ) throws Exception {
        // Pooled reader must have scanProfile == DEFAULT right after release
        try (TableReader reader = getReader(tableName)) {
            Assert.assertEquals("reader scanProfile must reset to DEFAULT", ReaderScanProfile.DEFAULT, reader.getScanProfile());
            Assert.assertEquals("SEQUENTIAL_EVICT must evict opened partitions", 0, reader.calculateOpenPartitionCount());
        }
        // Subsequent small query reusing the same pooled reader must run under DEFAULT with 0 hints
        final ConcurrentLinkedQueue<ReaderScanProfile> nextProfiles = new ConcurrentLinkedQueue<>();
        trackingFf.reset();
        activeListener.set((reader, partitionIndex) -> nextProfiles.add(reader.getScanProfile()));
        try {
            assertBatchQuery("x\n1\n2\n3\n4\n5\n", "SELECT x FROM " + tableName + " LIMIT 5");
        } finally {
            activeListener.set(null);
        }
        assertAllDefaultAndCached(trackingFf, nextProfiles, "post-reset small query");
    }

    private void assertSequentialCachedAndEvictOnNative(WalMode walMode) throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final ConcurrentLinkedQueue<String> partitionOpens = new ConcurrentLinkedQueue<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // 10 daily partitions, 24 rows/day = 240 rows total
                createNativeTable("t_native", walMode, 10, 24);
                engine.setReaderListener((reader, partitionIndex) -> {
                    if ("t_native".equals(reader.getTableToken().getTableName())) {
                        partitionOpens.add(partitionIndex + ":" + reader.getScanProfile());
                    }
                });

                // 1) Interval scan of 6 partitions (4 < 6 <= 8) -> SEQUENTIAL_CACHED
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // Days 1..6 = rows 1..144, sum = 144 * 145 / 2 = 10440
                assertSinglePassSql(
                        "sum\tcount\n10440\t144\n",
                        "SELECT sum(x), count(v) FROM t_native WHERE ts >= '2020-01-01' AND ts < '2020-01-07'"
                );
                Assert.assertEquals(6, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_CACHED, got " + open, open.endsWith(":SEQUENTIAL_CACHED"));
                }
                // 6 partitions x (x.d + v.i + v.d + ts.d = 4 files per partition)
                Assert.assertEquals(24, trackingFf.sequentialHints.size());
                Assert.assertEquals(24, trackingFf.mmapNoCacheCount.get());
                // SEQUENTIAL_CACHED retains 4 latest partitions, evicts 2 oldest x 4 files = 8 DONTNEED hints
                Assert.assertEquals(8, trackingFf.dontneedHints.size());
                try (TableReader reader = getReader("t_native")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(4, reader.calculateOpenPartitionCount());
                }
                assertBatchQuery(
                        "sum\tcount\n10440\t144\n",
                        "SELECT sum(x), count(v) FROM t_native WHERE ts >= '2020-01-01' AND ts < '2020-01-07'"
                );

                // 2) Full scan of all 10 partitions (10 > 2 * 4 = 8) -> SEQUENTIAL_EVICT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // Days 1..10 = rows 1..240, sum = 240 * 241 / 2 = 28920
                assertSinglePassSql(
                        "sum\tcount\n28920\t240\n",
                        "SELECT sum(x), count(v) FROM t_native"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                // 10 partitions x (x.d + v.i + v.d = 3 projected files per partition; ts not projected)
                Assert.assertEquals(30, trackingFf.sequentialHints.size());
                Assert.assertEquals(30, trackingFf.mmapNoCacheCount.get());
                // SEQUENTIAL_EVICT evicts ALL 10 partitions x 3 files = 30 DONTNEED hints
                Assert.assertEquals(30, trackingFf.dontneedHints.size());
                try (TableReader reader = getReader("t_native")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }
                assertBatchQuery("sum\tcount\n28920\t240\n", "SELECT sum(x), count(v) FROM t_native");

                // 3) Large explicit LIMIT (> 256 * 2048 = 524288) still engages SEQUENTIAL_EVICT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n28920\n",
                        "SELECT sum(x) FROM (SELECT x FROM t_native LIMIT 600000)"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT for large LIMIT, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(10, trackingFf.dontneedHints.size());

                // 4) Raising multiplier to 3 turns 10-partition scan (4 < 10 <= 12) into SEQUENTIAL_CACHED
                setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 3);
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n28920\n",
                        "SELECT sum(x) FROM t_native"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_CACHED with multiplier=3, got " + open, open.endsWith(":SEQUENTIAL_CACHED"));
                }
                // 10 partitions x 1 column (x.d) -> 10 sequential, 6 evicted (10 - 4) -> 6 dontneed
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(6, trackingFf.dontneedHints.size());
                try (TableReader reader = getReader("t_native")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(4, reader.calculateOpenPartitionCount());
                }

                // 5) Multi-interval scan where two intervals share boundary partition day 4 (days 1..4 and 4..8 = 8 distinct partitions,
                //    4 + 5 = 9 without deduplication; deduplicating the shared partition keeps it <= 8 -> SEQUENTIAL_CACHED)
                setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                // Interval 1: Jan 1..Jan 4 11:30 = 24*3 + 12 = 84 rows; Interval 2: Jan 4 14:00..Jan 8 23:30 = 10 + 24*4 = 106 rows; total = 190
                assertSinglePassSql(
                        "count\n190\n",
                        "SELECT count(x) FROM t_native " +
                                "WHERE ts IN '2020-01-01T00:00:00;83h30m' " +
                                "OR ts IN '2020-01-04T14:00:00;105h30m'"
                );
                Assert.assertEquals(8, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_CACHED on shared-boundary multi-interval, got " + open, open.endsWith(":SEQUENTIAL_CACHED"));
                }

                // 6) maxOpenPartitions == 0 -> scannedPartitions > 4 engages SEQUENTIAL_EVICT immediately
                setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 0);
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\n10440\n",
                        "SELECT sum(x) FROM t_native WHERE ts >= '2020-01-01' AND ts < '2020-01-07'"
                );
                Assert.assertEquals(6, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT when maxOpenPartitions=0, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                try (TableReader reader = getReader("t_native")) {
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }

                // 7) Direct TableReader.setScanProfile(SEQUENTIAL_CACHED) + closePartitionByIndex + goPassive
                setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 2);
                engine.releaseAllReaders();
                trackingFf.reset();
                try (TableReader reader = getReader("t_native")) {
                    reader.setScanProfile(ReaderScanProfile.SEQUENTIAL_CACHED);
                    for (int p = 0; p < 4; p++) {
                        reader.openPartition(p);
                    }
                    // Close partition 0 while scanProfile is actively SEQUENTIAL_CACHED
                    reader.closePartitionByIndex(0);
                    Assert.assertEquals(4, trackingFf.dontneedHints.size()); // x.d, v.i, v.d, ts.d
                }
                // Closing reader invokes goPassive() -> closeExcessPartitions() with active SEQUENTIAL_CACHED
                Assert.assertEquals(8, trackingFf.dontneedHints.size());

                // 8) SEQUENTIAL_EVICT pendingCloseProfile must not be downgraded by a subsequent SEQUENTIAL_CACHED
                engine.releaseAllReaders();
                trackingFf.reset();
                try (TableReader reader = getReader("t_native")) {
                    reader.setScanProfile(ReaderScanProfile.SEQUENTIAL_EVICT);
                    reader.openPartition(0);
                    reader.openPartition(1);
                    reader.openPartition(2);
                    reader.setScanProfile(ReaderScanProfile.SEQUENTIAL_CACHED);
                    reader.setScanProfile(ReaderScanProfile.DEFAULT);
                }
                // All 3 partitions x 4 files = 12 DONTNEED hints because SEQUENTIAL_EVICT takes precedence
                Assert.assertEquals(12, trackingFf.dontneedHints.size());
                try (TableReader reader = getReader("t_native")) {
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }

                // 9) Added columns with column top (NullMemoryCMR, size == 0) must not emit DONTNEED for empty memories
                execute("ALTER TABLE t_native ADD COLUMN sparse_long LONG");
                execute("ALTER TABLE t_native ADD COLUMN sparse_v VARCHAR");
                if (walMode == WalMode.WITH_WAL) {
                    drainWalQueue();
                }
                setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\tcount\tcount1\n28920\t0\t0\n",
                        "SELECT sum(x), count(sparse_long), count(sparse_v) FROM t_native"
                );
                Assert.assertEquals(10, partitionOpens.size());
                // Only x.d (10 files) was mapped; sparse_long and sparse_v are NullMemoryCMR (size == 0)
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                Assert.assertEquals(10, trackingFf.dontneedHints.size());
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private void assertSequentialCachedAndEvictOnParquet(WalMode walMode) throws Exception {
        final TrackingFilesFacade trackingFf = new TrackingFilesFacade(true);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 4);
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_BATCH_SCAN_PROFILE_EVICT_PARTITION_MULTIPLIER, 2);

        assertMemoryLeak(trackingFf, () -> {
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final ConcurrentLinkedQueue<String> partitionOpens = new ConcurrentLinkedQueue<>();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                // 11 daily partitions: convert days 1..10 (historical in both WAL and NO_WAL) to Parquet
                createNativeTable("t_parquet", walMode, 11, 24);
                execute("ALTER TABLE t_parquet CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-11'");
                if (walMode == WalMode.WITH_WAL) {
                    drainWalQueue();
                }
                try (TableReader reader = getReader("t_parquet")) {
                    for (int p = 0; p < 10; p++) {
                        Assert.assertEquals(PartitionFormat.PARQUET, reader.getPartitionFormatFromMetadata(p));
                    }
                }

                engine.setReaderListener((reader, partitionIndex) -> {
                    if ("t_parquet".equals(reader.getTableToken().getTableName())) {
                        partitionOpens.add(partitionIndex + ":" + reader.getScanProfile());
                    }
                });

                // 1) Interval scan of 6 Parquet partitions (4 < 6 <= 8) -> SEQUENTIAL_CACHED
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\tcount\n10440\t144\n",
                        "SELECT sum(x), count(v) FROM t_parquet WHERE ts >= '2020-01-01' AND ts < '2020-01-07'"
                );
                Assert.assertEquals(6, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_CACHED on parquet, got " + open, open.endsWith(":SEQUENTIAL_CACHED"));
                }
                Assert.assertEquals(6, trackingFf.sequentialHints.size());
                for (String advisedPath : trackingFf.sequentialHints) {
                    Assert.assertTrue("sequential hint must target data.parquet, got: " + advisedPath, advisedPath.endsWith("data.parquet"));
                    Assert.assertFalse("_pm must never receive sequential hint: " + advisedPath, advisedPath.endsWith("_pm"));
                }
                // 6 - 4 = 2 evicted Parquet partitions
                Assert.assertEquals(2, trackingFf.dontneedHints.size());
                for (String advisedPath : trackingFf.dontneedHints) {
                    Assert.assertTrue("dontneed hint must target data.parquet, got: " + advisedPath, advisedPath.endsWith("data.parquet"));
                    Assert.assertFalse("_pm must never receive dontneed hint: " + advisedPath, advisedPath.endsWith("_pm"));
                }
                Assert.assertEquals(6, trackingFf.mmapNoCacheCount.get());
                try (TableReader reader = getReader("t_parquet")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(4, reader.calculateOpenPartitionCount());
                }
                assertBatchQuery(
                        "sum\tcount\n10440\t144\n",
                        "SELECT sum(x), count(v) FROM t_parquet WHERE ts >= '2020-01-01' AND ts < '2020-01-07'"
                );

                // 2) Scan of all 10 Parquet partitions (10 > 8) -> SEQUENTIAL_EVICT
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertSinglePassSql(
                        "sum\tcount\n28920\t240\n",
                        "SELECT sum(x), count(v) FROM t_parquet WHERE ts >= '2020-01-01' AND ts < '2020-01-11'"
                );
                Assert.assertEquals(10, partitionOpens.size());
                for (String open : partitionOpens) {
                    Assert.assertTrue("expected SEQUENTIAL_EVICT on parquet, got " + open, open.endsWith(":SEQUENTIAL_EVICT"));
                }
                Assert.assertEquals(10, trackingFf.sequentialHints.size());
                for (String advisedPath : trackingFf.sequentialHints) {
                    Assert.assertTrue("sequential hint must target data.parquet, got: " + advisedPath, advisedPath.endsWith("data.parquet"));
                }
                Assert.assertEquals(10, trackingFf.dontneedHints.size());
                for (String advisedPath : trackingFf.dontneedHints) {
                    Assert.assertTrue("dontneed hint must target data.parquet, got: " + advisedPath, advisedPath.endsWith("data.parquet"));
                }
                Assert.assertEquals(10, trackingFf.mmapNoCacheCount.get());
                try (TableReader reader = getReader("t_parquet")) {
                    Assert.assertEquals(ReaderScanProfile.DEFAULT, reader.getScanProfile());
                    Assert.assertEquals(0, reader.calculateOpenPartitionCount());
                }
                assertBatchQuery(
                        "sum\tcount\n28920\t240\n",
                        "SELECT sum(x), count(v) FROM t_parquet WHERE ts >= '2020-01-01' AND ts < '2020-01-11'"
                );

                // 3) LEGACY query over Parquet partitions must emit 0 sequential/dontneed hints
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                engine.releaseAllReaders();
                trackingFf.reset();
                partitionOpens.clear();
                assertBatchQuery(
                        "sum\tcount\n28920\t240\n",
                        "SELECT sum(x), count(v) FROM t_parquet WHERE ts >= '2020-01-01' AND ts < '2020-01-11'"
                );
                for (String open : partitionOpens) {
                    Assert.assertTrue("LEGACY must stay DEFAULT, got " + open, open.endsWith(":DEFAULT"));
                }
                Assert.assertEquals(0, trackingFf.sequentialHints.size());
                Assert.assertEquals(0, trackingFf.dontneedHints.size());
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());
            } finally {
                engine.setReaderListener(null);
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private void createNativeTable(String tableName, WalMode walMode, int days, int rowsPerDay) throws Exception {
        final String walClause = walMode == WalMode.WITH_WAL ? "WAL" : "BYPASS WAL";
        execute(
                "CREATE TABLE " + tableName + " (" +
                        "x LONG, v VARCHAR, ts TIMESTAMP" +
                        ") TIMESTAMP(ts) PARTITION BY DAY " + walClause
        );
        final long totalRows = (long) days * rowsPerDay;
        final long stepMicros = 86_400_000_000L / rowsPerDay;
        execute(
                "INSERT INTO " + tableName + " " +
                        "SELECT x, 'non_inlined_varchar_payload_value_' || x, " +
                        "timestamp_sequence('2020-01-01T00:00:00', " + stepMicros + "L) " +
                        "FROM long_sequence(" + totalRows + ")"
        );
        if (walMode == WalMode.WITH_WAL) {
            drainWalQueue();
        }
    }

    private static final class TrackingFilesFacade extends TestFilesFacadeImpl {
        private static final int SYNTHETIC_SEQUENTIAL = Files.POSIX_MADV_SEQUENTIAL != -1 ? Files.POSIX_MADV_SEQUENTIAL : 2;
        private static final int SYNTHETIC_DONTNEED = Files.POSIX_MADV_DONTNEED != -1 ? Files.POSIX_MADV_DONTNEED : 4;

        private final ConcurrentHashMap<Long, String> addrToPath = new ConcurrentHashMap<>();
        private final List<String> dontneedHints = new ArrayList<>();
        private final ConcurrentHashMap<Long, String> fdToPath = new ConcurrentHashMap<>();
        private final AtomicInteger mmapCount = new AtomicInteger();
        private final AtomicInteger mmapNoCacheCount = new AtomicInteger();
        private final List<String> sequentialHints = new ArrayList<>();
        private final boolean simulateLinuxHints;
        private volatile String failOnPathContains;
        private volatile AtomicBoolean failOnce;

        private TrackingFilesFacade(boolean simulateLinuxHints) {
            this.simulateLinuxHints = simulateLinuxHints;
        }

        @Override
        public int getPosixMadvDontneed() {
            return simulateLinuxHints ? SYNTHETIC_DONTNEED : super.getPosixMadvDontneed();
        }

        @Override
        public int getPosixMadvSequential() {
            return simulateLinuxHints ? SYNTHETIC_SEQUENTIAL : super.getPosixMadvSequential();
        }

        @Override
        public void madvise(long address, long len, int advise) {
            if (address != 0 && advise > -1) {
                final String path = addrToPath.getOrDefault(address, "<unknown>");
                if (advise == getPosixMadvSequential()) {
                    synchronized (sequentialHints) {
                        sequentialHints.add(path);
                    }
                } else if (advise == getPosixMadvDontneed()) {
                    synchronized (dontneedHints) {
                        dontneedHints.add(path);
                    }
                }
            }
            super.madvise(address, len, advise);
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmap(fd, len, offset, flags, memoryTag);
            if (addr != MAP_FAILED) {
                mmapCount.incrementAndGet();
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(addr, path);
                }
            }
            return addr;
        }

        @Override
        public long mmapNoCache(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmapNoCache(fd, len, offset, flags, memoryTag);
            if (addr != MAP_FAILED) {
                mmapNoCacheCount.incrementAndGet();
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(addr, path);
                }
            }
            return addr;
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (newAddr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(newAddr, path);
                }
            }
            return newAddr;
        }

        @Override
        public long mremapNoCache(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremapNoCache(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (newAddr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(newAddr, path);
                }
            }
            return newAddr;
        }

        @Override
        public long openRO(LPSZ name) {
            final String path = lpszToString(name);
            final String failTarget = failOnPathContains;
            final AtomicBoolean once = failOnce;
            if (failTarget != null && path.contains(failTarget) && path.endsWith(".d") && once != null && once.compareAndSet(true, false)) {
                throw CairoException.critical(0).put("injected open failure [path=").put(path).put(']');
            }
            final long fd = super.openRO(name);
            if (fd > -1) {
                fdToPath.put(fd, path);
            }
            return fd;
        }

        @Override
        public long openRONoCache(LPSZ name) {
            final long fd = super.openRONoCache(name);
            if (fd > -1) {
                fdToPath.put(fd, lpszToString(name));
            }
            return fd;
        }

        private static String lpszToString(LPSZ name) {
            return Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size());
        }

        void reset() {
            synchronized (sequentialHints) {
                sequentialHints.clear();
            }
            synchronized (dontneedHints) {
                dontneedHints.clear();
            }
            mmapCount.set(0);
            mmapNoCacheCount.set(0);
        }
    }
}
