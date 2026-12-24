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

package io.questdb.test.cairo.o3;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.O3PartitionPurgeJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionDeltaWriter;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableNameRegistry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;

@RunWith(Parameterized.class)
public class O3PartitionPurgeTest extends AbstractCairoTest {
    private static final int DELTA_PURGE_DONE = 2;
    private static final int DELTA_PURGE_PENDING = 0;
    private static final int DELTA_PURGE_THROWS = 1;
    private static volatile PartitionDeltaWriter injectedDeltaWriter;
    private final TestTimestampType timestampType;
    private O3PartitionPurgeJob purgeJob;

    public O3PartitionPurgeTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "timestamp={0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO},
                {TestTimestampType.NANO},
        });
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // Only a purge job built while a writer is injected gets it; table writers get none.
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionDeltaWriter newPartitionDeltaWriter() {
                return injectedDeltaWriter;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    @Override
    public void setUp() {
        super.setUp();
        // Keep timed retries within the test that scheduled them.
        purgeJob = new O3PartitionPurgeJob(engine, 1);
    }

    @After
    @Override
    public void tearDown() throws Exception {
        try {
            purgeJob = Misc.free(purgeJob);
        } finally {
            super.tearDown();
        }
    }

    @Test
    public void testActiveReaderReloadMovesPartitionUsage() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");
            execute("insert into tbl select 4, '1970-01-10T09'");

            try (TableReader rdr = getReader("tbl")) {
                execute("insert into tbl select 5, '1970-01-10T08'");
                Assert.assertTrue(rdr.reload());
                runPartitionPurgeJobs();
                execute("insert into tbl select 6, '1970-01-10T07'");
                runPartitionPurgeJobs();
                rdr.openPartition(0);
                Assert.assertEquals(3, rdr.size());
            }
            runPartitionPurgeJobs();
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void test2ReadersUsePartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // OOO insert
            execute("insert into tbl select 4, '1970-01-10T09'");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader rdr = getReader("tbl")) {

                try (TableReader rdr2 = getReader("tbl")) {
                    // in order insert
                    execute("insert into tbl select 2, '1970-01-10T11'");

                    // OOO insert
                    execute("insert into tbl select 4, '1970-01-10T09'");

                    runPartitionPurgeJobs();

                    rdr2.openPartition(0);
                }

                runPartitionPurgeJobs();

                // This should not fail
                rdr.openPartition(0);
            }
            runPartitionPurgeJobs();

            try (Path path = new Path()) {
                path.concat(engine.getConfiguration().getDbRoot()).concat("tbl").concat("1970-01-10");
                int len = path.size();
                for (int i = 0; i < 3; i++) {
                    path.trimTo(len).put(".").put(Integer.toString(i)).concat("x.d").$();
                    Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                }
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testAdaptiveDropLeavesPurgeToSavePoint() throws Exception {
        // While only the save points hold the dropped versions, no purge task can delete them before the next save
        // point, so the DROP queues none and the save points after it queue the purge. A task per dropped
        // partition would fill the purge queue (128 in production) and log an error for every partition past it.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // No save point inside the DROP's apply batch: the test takes them.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 3_600_000);
        setProperty(PropertyKey.CAIRO_O3_PURGE_DISCOVERY_QUEUE_CAPACITY, 128);
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            // The message bus sizes the purge queue when it is built, so the production capacity needs its own engine.
            engine.closeNameRegistry();
            final LogCapture capture = new LogCapture();
            try (
                    CairoEngine e = new CairoEngine(configuration);
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(e);
                    O3PartitionPurgeJob job = new O3PartitionPurgeJob(e, 1)
            ) {
                capture.start();
                e.execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                e.execute("INSERT INTO t SELECT timestamp_sequence('2020-01-01', 86_400_000_000L)::" + timestampType.getTypeName() + ", x FROM long_sequence(1_000)", ctx);
                TestUtils.drainWalQueue(e);
                final TableToken tt = e.verifyTableName("t");
                final long nowMs = configuration.getMicrosecondClock().getTicks() / 1000;
                // Two save points that both name the partitions the DROP removes.
                try (TableWriter w = e.getWriter(tt, "test")) {
                    w.advanceDurableEpoch(nowMs);
                    w.advanceDurableEpoch(nowMs + 1);
                }
                final ObjList<String> dropped = partitionDirsBefore(tt, "2021-05-15");
                Assert.assertEquals(500, dropped.size());

                final MPSequence purgePubSeq = e.getMessageBus().getO3PurgeDiscoveryPubSeq();
                final long queuedBefore = purgePubSeq.current();
                e.execute("ALTER TABLE t DROP PARTITION WHERE ts < '2021-05-15'", ctx);
                TestUtils.drainWalQueue(e);
                Assert.assertEquals("purge tasks the DROP queued", 0, purgePubSeq.current() - queuedBefore);
                capture.drain();
                capture.assertNotLogged("could not queue for purge, queue is full");
                final StringSink failures = new StringSink();
                checkOnDisk(failures, "after the DROP", tt, dropped, true);

                try (TableWriter w = e.getWriter(tt, "test")) {
                    w.advanceDurableEpoch(nowMs + 2);
                }
                job.drain(0);
                checkOnDisk(failures, "the older save point names them", tt, dropped, true);

                try (TableWriter w = e.getWriter(tt, "test")) {
                    w.advanceDurableEpoch(nowMs + 3);
                }
                job.drain(0);
                checkOnDisk(failures, "no save point names them", tt, dropped, false);
                Assert.assertEquals("", failures.toString());
                assertQuery("SELECT count() FROM t").withEngine(e).withContext(ctx).noLeakCheck().expectSize().noRandomAccess().returns("count\n500\n");
            } finally {
                capture.stop();
                engine.reloadTableNames();
            }
        });
    }

    @Test
    public void testAdaptiveDropReadsEachSavePointOncePerPurgeTask() throws Exception {
        // The save point after a DROP of K partitions queues a purge task, which checks all K dropped versions against
        // the save points. A task reads each save point's _txn copy at most once, so it opens at most two files per
        // generation (header, then section), whatever K is.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        final AtomicInteger manifestOpens = new AtomicInteger();
        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, DurableEpochManifest.FILE_NAME)) {
                    manifestOpens.incrementAndGet();
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(countingFf, () -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT timestamp_sequence('2020-01-01', 86_400_000_000L)::" + timestampType.getTypeName() + ", x FROM long_sequence(300)");
            drainWalQueue();
            // A second save point that names the same partitions.
            execute("INSERT INTO t VALUES ('2020-10-26T01:00:00.000000Z', 0)");
            drainWalQueue();
            purgeJob.drain(0);
            final TableToken tt = engine.verifyTableName("t");
            final ObjList<String> dropped = new ObjList<>();
            try (java.util.stream.Stream<java.nio.file.Path> s = java.nio.file.Files.list(java.nio.file.Path.of(configuration.getDbRoot(), tt.getDirName()))) {
                s.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("2020-") && n.compareTo("2020-04-10") < 0).forEach(dropped::add);
            }
            Assert.assertEquals(100, dropped.size());

            execute("ALTER TABLE t DROP PARTITION WHERE ts < '2020-04-10'");
            drainWalQueue();
            final StringSink failures = new StringSink();
            int tasks = 0;
            int maxOpens = 0;
            manifestOpens.set(0);
            while (purgeJob.run()) {
                tasks++;
                maxOpens = Math.max(maxOpens, manifestOpens.getAndSet(0));
            }
            // Only the save point of the DROP's apply batch queues one: the DROP leaves the purge to it.
            Assert.assertEquals("purge tasks after the DROP", 1, tasks);
            Assert.assertTrue("no task read a save point", maxOpens > 0);
            Assert.assertTrue("manifest opens in one task: " + maxOpens, maxOpens <= 4);
            checkOnDisk(failures, "the older save point names them", tt, dropped, true);

            // Neither save point on disk names the dropped versions now.
            execute("INSERT INTO t VALUES ('2020-10-26T02:00:00.000000Z', 0)");
            drainWalQueue();
            maxOpens = 0;
            manifestOpens.set(0);
            while (purgeJob.run()) {
                maxOpens = Math.max(maxOpens, manifestOpens.getAndSet(0));
            }
            Assert.assertTrue("no task read a save point", maxOpens > 0);
            Assert.assertTrue("manifest opens in one task: " + maxOpens, maxOpens <= 4);
            checkOnDisk(failures, "no save point names them", tt, dropped, false);
            Assert.assertEquals("", failures.toString());
            assertQuery("SELECT count() FROM t").noLeakCheck().expectSize().noRandomAccess().returns("count\n202\n");
        });
    }

    @Test
    public void testAdaptiveDropWithReaderQueuesPurgeTaskPerPartition() throws Exception {
        // A reader that holds an older txn can let go at any time, so a DROP under a reader queues a purge task per
        // partition even while a save point also holds the dropped versions.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // No save point inside the DROP's apply batch: the test takes it.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 3_600_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 86_400_000_000L)::" + timestampType.getTypeName() + ", x FROM long_sequence(5)");
            drainWalQueue();
            final TableToken tt = engine.verifyTableName("t");
            try (TableWriter w = getWriter(tt)) {
                w.advanceDurableEpoch(configuration.getMicrosecondClock().getTicks() / 1000);
            }
            final MPSequence purgePubSeq = engine.getMessageBus().getO3PurgeDiscoveryPubSeq();
            try (TableReader ignore = getReader(tt)) {
                final long queuedBefore = purgePubSeq.current();
                execute("ALTER TABLE t DROP PARTITION WHERE ts < '2024-01-04'");
                drainWalQueue();
                Assert.assertEquals("purge tasks the DROP queued", 3, purgePubSeq.current() - queuedBefore);
            }
            engine.releaseAllReaders();
            purgeJob.drain(0);
            assertQuery("SELECT count() FROM t").expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testAdaptiveLeftVersionGoesAfterNextSavePoint() throws Exception {
        // A partition version that leaves an adaptive table, by DROP PARTITION, a TTL eviction or an O3 rewrite,
        // stays while the older save point names it, because recovery can fall back to that save point. It goes
        // by itself once the next save point no longer names it, with the writer kept open.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        // The O3 change below must leave a partition version behind, which only a whole-partition rewrite does;
        // merge-append (which the test harness turns on) keeps the version and appends a piece. Pin the production
        // default.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            final String[] changes = {
                    "ALTER TABLE %s DROP PARTITION LIST '2024-01-01'",
                    "ALTER TABLE %s DROP PARTITION WHERE ts < '2024-01-02'",
                    "INSERT INTO %s VALUES ('2024-01-04T12:00:00.000000Z', 4)",
                    "INSERT INTO %s VALUES ('2024-01-01T01:00:00.000000Z', 4)"
            };
            final StringSink failures = new StringSink();
            for (int i = 0; i < changes.length; i++) {
                final String change = String.format(changes[i], "t" + i);
                final TableToken tt = createAdaptiveDays("t" + i, i == 2);
                final ObjList<String> left = versionDirs(tt);
                execute(change);
                drainWalQueue();
                purgeJob.drain(0);
                checkOnDisk(failures, change + ", the older save point names it", tt, left, true);
                execute("INSERT INTO t" + i + " VALUES ('2024-01-04T13:00:00.000000Z', 5)");
                drainWalQueue();
                purgeJob.drain(0);
                checkOnDisk(failures, change + ", no save point names it", tt, left, false);
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testAdaptiveLeftVersionGoesAfterRestart() throws Exception {
        // A kill right after the change leaves the version on disk while the older save point names it. Recovery
        // pins both save points, so it stays through the restart and VACUUM TABLE, and goes after the restarted
        // writer's next save point.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "false");
        // As in testAdaptiveLeftVersionGoesAfterNextSavePoint: the O3 change must leave a partition version behind.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            final String[] changes = {
                    "ALTER TABLE %s DROP PARTITION LIST '2024-01-01'",
                    "INSERT INTO %s VALUES ('2024-01-04T12:00:00.000000Z', 4)",
                    "INSERT INTO %s VALUES ('2024-01-01T01:00:00.000000Z', 4)"
            };
            final StringSink failures = new StringSink();
            for (int i = 0; i < changes.length; i++) {
                final String change = String.format(changes[i], "t" + i);
                final TableToken tt = createAdaptiveDays("t" + i, i == 1);
                final ObjList<String> left = versionDirs(tt);
                execute(change);
                drainWalQueue();
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                engine.getTxnScoreboardPool().remove(tt);
                engine.getTableSequencerAPI().resetForReboot(tt);
                new RecoveryCoordinator(engine).recover();
                engine.notifyWalTxnRepublisher(tt);
                drainWalQueue();
                execute("VACUUM TABLE t" + i);
                purgeJob.drain(0);
                checkOnDisk(failures, change + ", the older save point names it", tt, left, true);
                execute("INSERT INTO t" + i + " VALUES ('2024-01-04T13:00:00.000000Z', 5)");
                drainWalQueue();
                purgeJob.drain(0);
                checkOnDisk(failures, change + ", no save point names it", tt, left, false);
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testAdaptiveO3RewriteQueuesPurgeTaskUnderSavePoint() throws Exception {
        // Only a DROP leaves the purge to the next save point. An O3 rewrite still queues a purge task at its commit
        // while a save point holds the old version, so versions that repeated rewrites leave do not pile up on disk
        // until the next save point.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        // No save point inside the rewrite's apply batch: the test takes it.
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 3_600_000);
        // As in testAdaptiveLeftVersionGoesAfterNextSavePoint: the O3 insert must rewrite the partition.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            final TableToken tt = createAdaptiveDays("t", false);
            try (TableWriter w = getWriter(tt)) {
                w.advanceDurableEpoch(configuration.getMicrosecondClock().getTicks() / 1000);
            }
            final ObjList<String> left = versionDirs(tt);
            final MPSequence purgePubSeq = engine.getMessageBus().getO3PurgeDiscoveryPubSeq();
            final long queuedBefore = purgePubSeq.current();
            execute("INSERT INTO t VALUES ('2024-01-01T01:00:00.000000Z', 4)");
            drainWalQueue();
            Assert.assertEquals("purge tasks the O3 rewrite queued", 1, purgePubSeq.current() - queuedBefore);
            final StringSink failures = new StringSink();
            checkOnDisk(failures, "the save point names it", tt, left, true);
            purgeJob.drain(0);
            checkOnDisk(failures, "the purge task ran, the save point names it", tt, left, true);
            Assert.assertEquals("", failures.toString());
            assertQuery("SELECT count() FROM t").expectSize().noRandomAccess().returns("count\n6\n");
        });
    }

    @Test
    public void testAdaptivePurgeKeepsSavePointCopiesOutOfQueryMemory() throws Exception {
        // The purge job tags the save point copies it reads NATIVE_O3, as it does its other memory, so that memory
        // metrics count them as O3 work. NATIVE_DEFAULT would count them with query memory, and so would the test
        // harness, whose factory memory (FACTORY_TAGS) a test checks while a purge task may run beside its query.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        final AtomicLong queryMemoryBefore = new AtomicLong(-1);
        final AtomicLong o3MemoryBefore = new AtomicLong();
        // per section read: its length, then the query and O3 memory the purge task holds while it reads
        final LongList sectionReads = new LongList();
        final FilesFacade probeFf = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long address, long len, long offset) {
                if (offset == DurableEpochManifest.FILE_SIZE && queryMemoryBefore.get() > -1) {
                    sectionReads.add(len);
                    sectionReads.add(getMemUsedByFactories() - queryMemoryBefore.get());
                    sectionReads.add(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_O3) - o3MemoryBefore.get());
                }
                return super.read(fd, address, len, offset);
            }
        };
        assertMemoryLeak(probeFf, () -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT timestamp_sequence('2020-01-01', 86_400_000_000L)::" + timestampType.getTypeName() + ", x FROM long_sequence(10)");
            drainWalQueue();
            // a second save point that names the same partitions
            execute("INSERT INTO t VALUES ('2020-10-26T01:00:00.000000Z', 0)");
            drainWalQueue();
            purgeJob.drain(0);
            execute("ALTER TABLE t DROP PARTITION WHERE ts < '2020-01-05'");
            drainWalQueue();
            queryMemoryBefore.set(getMemUsedByFactories());
            o3MemoryBefore.set(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_O3));
            purgeJob.drain(0);
            queryMemoryBefore.set(-1);
            Assert.assertTrue("the purge task read no save point", sectionReads.size() > 0);
            for (int i = 0, n = sectionReads.size(); i < n; i += 3) {
                final long len = sectionReads.getQuick(i);
                Assert.assertEquals("query memory the purge task holds with a " + len + "-byte _txn copy", 0, sectionReads.getQuick(i + 1));
                Assert.assertTrue("O3 memory the purge task holds with a " + len + "-byte _txn copy", sectionReads.getQuick(i + 2) >= len);
            }
            assertQuery("SELECT count() FROM t").expectSize().noRandomAccess().returns("count\n7\n");
        });
    }

    @Test
    public void testAdaptiveVacuumRemovesDroppedPartitionAfterSavePoints() throws Exception {
        // A reader keeps the dropped partition through the save points that stop naming it; once it is closed,
        // VACUUM TABLE removes the partition.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
        assertMemoryLeak(() -> {
            final StringSink failures = new StringSink();
            final TableToken tt = createAdaptiveDays("t", false);
            final ObjList<String> left = versionDirs(tt);
            try (TableReader ignore = getReader("t")) {
                execute("ALTER TABLE t DROP PARTITION LIST '2024-01-01'");
                drainWalQueue();
                for (int i = 0; i < 2; i++) {
                    execute("INSERT INTO t VALUES ('2024-01-04T1" + i + ":00:00.000000Z', 5)");
                    drainWalQueue();
                    purgeJob.drain(0);
                }
                checkOnDisk(failures, "a reader holds it", tt, left, true);
            }
            engine.releaseAllReaders();
            execute("VACUUM TABLE t");
            purgeJob.drain(0);
            checkOnDisk(failures, "after VACUUM TABLE", tt, left, false);
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testAsyncPurgeOnBusyWriter() throws Exception {
        int tableCount = 3;
        assertMemoryLeak(() -> {
            for (int i = 0; i < tableCount; i++) {
                execute("create table tbl" + i + " as (select x, cast('1970-01-01T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");
            }

            final CyclicBarrier barrier = new CyclicBarrier(3);
            AtomicInteger done = new AtomicInteger();
            // Open a reader so that the writer will not delete partitions easily
            ObjList<TableReader> readers = new ObjList<>(tableCount);
            try {
                for (int i = 0; i < tableCount; i++) {
                    readers.add(getReader("tbl" + i));
                }

                Thread writeThread = new Thread(() -> {
                    try {
                        barrier.await();
                        for (int i = 0; i < 32; i++) {
                            for (int j = 0; j < tableCount; j++) {
                                execute("insert into tbl" + j +
                                        " select 2, '1970-01-10T10' from long_sequence(1) " +
                                        "union all " +
                                        "select 1, '1970-01-09T09'  from long_sequence(1)");
                            }
                        }
                        Path.clearThreadLocals();
                        done.incrementAndGet();
                    } catch (Throwable ex) {
                        LOG.error().$(ex).$();
                        done.decrementAndGet();
                    }
                });

                Thread readThread = new Thread(() -> {
                    try {
                        barrier.await();
                        while (done.get() == 0) {
                            for (int i = 0; i < tableCount; i++) {
                                readers.get(i).openPartition(0);
                                readers.get(i).reload();
                            }
                            Os.pause();
                            Path.clearThreadLocals();
                        }
                    } catch (Throwable ex) {
                        LOG.error().$(ex).$();
                        done.addAndGet(-2);
                    }
                });

                writeThread.start();
                readThread.start();

                barrier.await();
                while (done.get() == 0) {
                    runPartitionPurgeJobs();
                    Os.pause();
                }
                runPartitionPurgeJobs();

                Assert.assertEquals(1, done.get());
                writeThread.join();
                readThread.join();
            } finally {
                Misc.freeObjList(readers);
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testCheckpointDoesNotBlockPurge() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);

        assertMemoryLeak(() -> {
            try (Path path = new Path()) {

                execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

                path.concat(engine.getConfiguration().getDbRoot()).concat(engine.verifyTableName("tbl")).concat("1970-01-10");
                int len = path.size();

                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T09'");

                // This should lock partition 1970-01-10.1 from being deleted from the disk
                engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), false);
                runPartitionPurgeJobs();
                testPartitionExist(path, len, true, false, false);

                // OOO insert
                execute("insert into tbl select 2, '1970-01-10T09'");
                runPartitionPurgeJobs();
                testPartitionExist(path, len, true, true, false);

                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T08'");
                runPartitionPurgeJobs();
                // .2 is also preserved: O3PartitionPurgeJob skips deletion during checkpoint
                testPartitionExist(path, len, true, true, true);

                engine.checkpointRelease();
                runPartitionPurgeJobs();
                testPartitionExist(path, len, false, false, true);
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testCheckpointInProgressDefersPartitionRemoval() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);

        // Regression test: when a checkpoint is in progress but the TxnScoreboard has NOT been
        // pinned for a specific table (e.g. the table was created after the checkpoint started,
        // or the checkpoint hasn't iterated to this table yet), the writer must still defer old
        // partition directory removal. Without this fix, a backup that reads partition data from
        // the live db directory can find a partition version referenced by the checkpoint's _txn
        // snapshot already deleted on disk.
        assertMemoryLeak(() -> {
            // Start a checkpoint on an empty database. This sets isInProgress() = true
            // but does NOT pin the TxnScoreboard for any table.
            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), false);

            try (Path path = new Path()) {
                // Create the table AFTER the checkpoint started. Its scoreboard is NOT pinned
                // by the checkpoint — this simulates the race window.
                execute("create table tbl as (select x, cast('1970-01-10T10' as "
                        + timestampType.getTypeName() + ") ts from long_sequence(1)) "
                        + "timestamp(ts) partition by DAY BYPASS WAL");

                path.concat(engine.getConfiguration().getDbRoot())
                        .concat(engine.verifyTableName("tbl"))
                        .concat("1970-01-10");
                int len = path.size();

                // O3 insert → creates partition version .1 (old unversioned dir goes to
                // partitionRemoveCandidates). processPartitionRemoveCandidates0 checks:
                //   anyReadersBeforeCommittedTxn = false (no scoreboard pin for tbl)
                //   checkpointInProgress = true  (checkpoint is active)
                // With the fix, the removal is deferred. Without it, .0 would be deleted.
                execute("insert into tbl select 4, '1970-01-10T09'");

                // Version .1 is the current partition
                testPartitionExist(path, len, true);

                // Another O3 insert → creates .2, old .1 goes to remove candidates.
                // Same logic: no scoreboard pin, but isInProgress() defers removal.
                execute("insert into tbl select 5, '1970-01-10T08'");

                // .1 must still exist (deferred by checkpoint), .2 is the current version
                testPartitionExist(path, len, true, true);

                // O3PartitionPurgeJob also skips deletion while checkpoint is in progress,
                // so .1 is protected from both synchronous and async removal.
            } finally {
                engine.checkpointRelease();
            }

            // After checkpoint release, old versions can be cleaned up
            runPartitionPurgeJobs();

            try (Path path = new Path()) {
                path.concat(engine.getConfiguration().getDbRoot())
                        .concat(engine.verifyTableName("tbl"))
                        .concat("1970-01-10");
                int len = path.size();
                // .1 should be purged now, .2 is the current version
                testPartitionExist(path, len, false, true);
            }
            Assert.assertEquals("0 partition purge errors expected", 0,
                    engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testCheckpointInProgressDefersPartitionRemovalWal() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);

        // Same as testCheckpointInProgressDefersPartitionRemoval but for WAL tables.
        // WAL tables apply O3 inserts through the WAL apply job, which eventually calls
        // processPartitionRemoveCandidates0 on the TableWriter — the same code path.
        // Merge-append rewrites in place with no new directory version, defeating this test's premise.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), false);

            try (Path path = new Path()) {
                execute("CREATE TABLE tbl AS (SELECT x, cast('1970-01-10T10' AS "
                        + timestampType.getTypeName() + ") ts FROM long_sequence(1)) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL");

                drainWalQueue();

                path.concat(engine.getConfiguration().getDbRoot())
                        .concat(engine.verifyTableName("tbl"))
                        .concat("1970-01-10");
                int len = path.size();

                // O3 insert creates a new partition version; old version goes to remove candidates.
                // With checkpoint active, removal is deferred.
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T09'");
                drainWalQueue();

                testPartitionExist(path, len, true);

                // Another O3 insert creates yet another version.
                execute("INSERT INTO tbl SELECT 5, '1970-01-10T08'");
                drainWalQueue();

                testPartitionExist(path, len, true, true);
            } finally {
                engine.checkpointRelease();
            }

            runPartitionPurgeJobs();

            try (Path path = new Path()) {
                path.concat(engine.getConfiguration().getDbRoot())
                        .concat(engine.verifyTableName("tbl"))
                        .concat("1970-01-10");
                int len = path.size();
                // .1 should be purged now, .2 is the current version
                testPartitionExist(path, len, false, true);
            }
            Assert.assertEquals("0 partition purge errors expected", 0,
                    engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testCheckpointDoesNotBlockRollbackOrphanCleanup() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);

        // Rollback orphan partitions (txn >= lastCommittedTxn) are not referenced by any
        // reader or checkpoint snapshot, so they must be cleaned up immediately even when
        // a checkpoint is in progress. This test creates a fake orphan directory (simulating
        // a partition left behind by a rolled-back transaction), then forces a writer re-open
        // which triggers purgeUnusedPartitions → removeNonAttachedPartitions →
        // processPartitionRemoveCandidates0, verifying the orphan is cleaned up.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl AS (SELECT x, cast('1970-01-10T10' AS "
                    + timestampType.getTypeName() + ") ts FROM long_sequence(1)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            // O3 insert → creates version .1 as the current partition
            execute("INSERT INTO tbl SELECT 4, '1970-01-10T09'");

            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), false);

            try (Path path = new Path()) {
                TableToken tableToken = engine.verifyTableName("tbl");
                path.concat(engine.getConfiguration().getDbRoot())
                        .concat(tableToken)
                        .concat("1970-01-10");
                int len = path.size();

                // Create a fake orphan directory with a txn far exceeding the committed txn,
                // simulating a partition left behind by a rolled-back transaction.
                path.trimTo(len).put(".999").$();
                Assert.assertEquals("failed to create orphan dir", 0, Files.mkdir(path.$(), 509));
                Assert.assertTrue(Files.exists(path.$()));

                // Release and re-acquire the writer. The writer constructor calls
                // purgeUnusedPartitions → removeNonAttachedPartitions which scans directories.
                // It finds .999 as non-attached and adds it to partitionRemoveCandidates.
                // processPartitionRemoveCandidates0 sees txn=999 >= lastCommittedTxn → removes
                // it despite checkpoint being active (rollback orphans are safe to delete).
                engine.releaseAllWriters();
                execute("INSERT INTO tbl SELECT 5, '1970-01-10T08'");

                // .999 orphan should be cleaned up despite active checkpoint
                path.trimTo(len).put(".999").$();
                Assert.assertFalse("rollback orphan .999 should be removed during checkpoint",
                        Files.exists(path.$()));

                // .1 should still exist (deferred by checkpoint as a legitimate old version)
                testPartitionExist(path, len, true, true);
            } finally {
                engine.checkpointRelease();
            }
            Assert.assertEquals("0 partition purge errors expected", 0,
                    engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testConcurrentDropRecreateAndO3Purge() throws Exception {
        // Simulates Windows directory-lock semantics on every OS: if O3PartitionPurgeJob holds an
        // active scan, _txn handle, or partition unlink on a table directory while DROP TABLE runs
        // unlinkOrRemove on that table directory, fail unlinkOrRemove with errno=5.
        final AtomicInteger activePurgeOps = new AtomicInteger();
        final AtomicInteger totalPurgeOps = new AtomicInteger();
        final AtomicLong purgeFindPtr = new AtomicLong(-1);
        final AtomicLong purgeTxnFd = new AtomicLong(-1);
        final AtomicReference<Thread> purgeThreadRef = new AtomicReference<>();
        final AtomicReference<String> watchedDirName = new AtomicReference<>("");
        final AtomicBoolean windowsAccessDenied = new AtomicBoolean();
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            private boolean isPurgeThreadOnWatchedDir(CharSequence path) {
                if (Thread.currentThread() != purgeThreadRef.get()) {
                    return false;
                }
                final String dir = watchedDirName.get();
                return !dir.isEmpty() && Chars.contains(path, dir);
            }

            @Override
            public boolean close(long fd) {
                if (fd > -1 && purgeTxnFd.compareAndSet(fd, -1)) {
                    activePurgeOps.decrementAndGet();
                }
                return super.close(fd);
            }

            @Override
            public int errno() {
                if (windowsAccessDenied.compareAndSet(true, false)) {
                    return 5;
                }
                return super.errno();
            }

            @Override
            public long findClose(long findPtr) {
                if (findPtr > 0 && purgeFindPtr.compareAndSet(findPtr, -1)) {
                    activePurgeOps.decrementAndGet();
                }
                return super.findClose(findPtr);
            }

            @Override
            public long findFirst(LPSZ path) {
                final boolean track = isPurgeThreadOnWatchedDir(path.asAsciiCharSequence());
                final long ptr = super.findFirst(path);
                if (track && ptr > 0) {
                    purgeFindPtr.set(ptr);
                    activePurgeOps.incrementAndGet();
                    totalPurgeOps.incrementAndGet();
                }
                return ptr;
            }

            @Override
            public long openRO(LPSZ name) {
                final boolean track = isPurgeThreadOnWatchedDir(name.asAsciiCharSequence()) && Utf8s.endsWithAscii(name, TXN_FILE_NAME);
                final long fd = super.openRO(name);
                if (track && fd > -1) {
                    purgeTxnFd.set(fd);
                    activePurgeOps.incrementAndGet();
                    totalPurgeOps.incrementAndGet();
                }
                return fd;
            }

            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                final String dir = watchedDirName.get();
                if (!dir.isEmpty() && Thread.currentThread() != purgeThreadRef.get() && Utf8s.endsWithAscii(path, dir)) {
                    if (activePurgeOps.get() > 0) {
                        windowsAccessDenied.set(true);
                        return false;
                    }
                }
                final boolean track = isPurgeThreadOnWatchedDir(path.asAsciiCharSequence());
                if (track) {
                    activePurgeOps.incrementAndGet();
                    totalPurgeOps.incrementAndGet();
                }
                try {
                    return super.unlinkOrRemove(path, LOG);
                } finally {
                    if (track) {
                        activePurgeOps.decrementAndGet();
                    }
                }
            }
        };

        assertMemoryLeak(testFf, () -> {
            final AtomicBoolean stop = new AtomicBoolean();
            final CountDownLatch purgeStarted = new CountDownLatch(1);
            final AtomicReference<Throwable> purgeError = new AtomicReference<>();
            final Thread purgeThread = new Thread(() -> {
                try (O3PartitionPurgeJob job = new O3PartitionPurgeJob(engine)) {
                    purgeStarted.countDown();
                    while (!stop.get()) {
                        if (!job.run()) {
                            Os.pause();
                        }
                    }
                } catch (Throwable th) {
                    purgeError.set(th);
                    purgeStarted.countDown();
                } finally {
                    Path.clearThreadLocals();
                }
            }, "o3-purge-stress");
            purgeThreadRef.set(purgeThread);
            purgeThread.start();
            try {
                Assert.assertTrue("purge thread did not start", purgeStarted.await(10, TimeUnit.SECONDS));
                for (int i = 0; i < 40; i++) {
                    execute("CREATE TABLE tbl (ts " + timestampType.getTypeName() + ", x LONG) TIMESTAMP(ts) PARTITION BY DAY");
                    final TableToken token = engine.verifyTableName("tbl");
                    watchedDirName.set(token.getDirName());
                    execute("INSERT INTO tbl VALUES ('2026-01-01T00:00:00', 1), ('2026-01-02T00:00:10', 2)");
                    try (TableReader rdr = getReader("tbl")) {
                        rdr.openPartition(0);
                        execute("INSERT INTO tbl VALUES ('2026-01-02T00:00:01', 3)");
                    }
                    engine.releaseInactive();
                    if (i == 0) {
                        // a loaded machine can keep the purge thread off the CPU for the whole loop
                        TestUtils.assertEventually(() -> Assert.assertTrue(
                                "purge thread did not reach the table",
                                totalPurgeOps.get() > 0 || purgeError.get() != null
                        ));
                    }
                    execute("DROP TABLE tbl");
                }
            } finally {
                stop.set(true);
                purgeThread.join();
                purgeThreadRef.set(null);
            }
            if (purgeError.get() != null) {
                throw new AssertionError("purge thread failed", purgeError.get());
            }
            Assert.assertTrue("expected purge thread to execute at least one watched purge op", totalPurgeOps.get() > 0);
            Assert.assertEquals(0, activePurgeOps.get());
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testDedupWithPartitionPurge() throws Exception {
        Assume.assumeTrue(timestampType == TestTimestampType.MICRO);
        assertMemoryLeak(() -> {
            // Create a table with initial data
            execute("create table tbl as (" +
                    "select x, timestamp_sequence('1970-01-10T10', 1000000) ts " +
                    "from long_sequence(10)" +
                    ") timestamp(ts) partition by DAY WAL dedup upsert keys (ts)");

            // OOO insert to create partition version
            execute("insert into tbl select 100 + x, '1970-01-10T09' from long_sequence(1)");
            drainWalQueue();

            // Insert data identical to last X rows (dedup-like scenario) plus new data at the end
            // This simulates the dedup case where we re-commit existing rows + add new ones
            execute("insert into tbl " +
                    "select x, timestamp_sequence('1970-01-10T10', 1000000) ts " +
                    "from long_sequence(10) " +  // identical to original last 10 rows
                    "union all " +
                    "select 200 + x, '1970-01-10T11' from long_sequence(1)");  // new data at the end

            drainWalQueue();


            // This should lock the partition from being deleted
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                // Merge data to create another partition version
                execute("insert into tbl " +
                        "select 202, '1970-01-10T11'");  // new data at the end

                drainWalQueue();

                // Partition overwrite control should prevent purge of in-use partition
                // it would fail here if the 1970-01-01 is deleted
                runPartitionPurgeJobs();

                TestUtils.assertReader(
                        """
                                x	ts
                                101	1970-01-10T09:00:00.000000Z
                                1	1970-01-10T10:00:00.000000Z
                                2	1970-01-10T10:00:01.000000Z
                                3	1970-01-10T10:00:02.000000Z
                                4	1970-01-10T10:00:03.000000Z
                                5	1970-01-10T10:00:04.000000Z
                                6	1970-01-10T10:00:05.000000Z
                                7	1970-01-10T10:00:06.000000Z
                                8	1970-01-10T10:00:07.000000Z
                                9	1970-01-10T10:00:08.000000Z
                                10	1970-01-10T10:00:09.000000Z
                                201	1970-01-10T11:00:00.000000Z
                                """,
                        rdr,
                        sink
                );
            }

            assertQuery("tbl")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x	ts
                            101	1970-01-10T09:00:00.000000Z
                            1	1970-01-10T10:00:00.000000Z
                            2	1970-01-10T10:00:01.000000Z
                            3	1970-01-10T10:00:02.000000Z
                            4	1970-01-10T10:00:03.000000Z
                            5	1970-01-10T10:00:04.000000Z
                            6	1970-01-10T10:00:05.000000Z
                            7	1970-01-10T10:00:06.000000Z
                            8	1970-01-10T10:00:07.000000Z
                            9	1970-01-10T10:00:08.000000Z
                            10	1970-01-10T10:00:09.000000Z
                            202	1970-01-10T11:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDropAndRecreateDifferentCaseFencesPurge() throws Exception {
        // Part 1: WAL table "tbl" is dropped while O3PartitionPurgeJob holds createTableLock("tbl")
        // during findFirst; concurrent CREATE TABLE TBL (uppercase) must wait on case-insensitive
        // createTableLock until the purge pass completes.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            final AtomicBoolean armHook = new AtomicBoolean();
            final AtomicReference<Thread> purgeThreadRef = new AtomicReference<>();
            final AtomicReference<String> walDirName = new AtomicReference<>("");
            final CountDownLatch purgeEntered = new CountDownLatch(1);
            final CountDownLatch createLockedName = new CountDownLatch(1);
            final CountDownLatch createReachedFs = new CountDownLatch(1);

            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    final long ptr = super.findFirst(path);
                    final String dir = walDirName.get();
                    if (ptr > 0
                            && !dir.isEmpty()
                            && Thread.currentThread() == purgeThreadRef.get()
                            && Utf8s.endsWithAscii(path, dir)
                            && armHook.compareAndSet(true, false)) {
                        purgeEntered.countDown();
                        try {
                            awaitDropWaiting(createLockedName, createReachedFs);
                        } catch (Throwable th) {
                            super.findClose(ptr);
                            throw th;
                        }
                    }
                    return ptr;
                }

                @Override
                public int mkdirs(Path path, int mode) {
                    if (Thread.currentThread() != purgeThreadRef.get() && Utf8s.containsAscii(path, "TBL~")) {
                        createReachedFs.countDown();
                    }
                    return super.mkdirs(path, mode);
                }
            };

            execute("CREATE TABLE tbl (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tbl VALUES (1, '1970-01-10T10'), (2, '1970-01-11T10')");
            drainWalQueue();
            walDirName.set(engine.verifyTableName("tbl").getDirName());
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("ALTER TABLE tbl DROP PARTITION LIST '1970-01-10'");
                drainWalQueue();
            }
            engine.releaseInactive();

            final AtomicReference<Throwable> purgeError = new AtomicReference<>();
            final Thread purgeThread = new Thread(() -> {
                try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                    purge.drain(0);
                } catch (Throwable th) {
                    purgeError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "purge-case-wal");
            purgeThreadRef.set(purgeThread);

            final AtomicReference<Throwable> createError = new AtomicReference<>();
            final Thread createThread = new Thread(() -> {
                try {
                    execute("CREATE TABLE TBL AS (SELECT 99L AS x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
                } catch (Throwable th) {
                    createError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "create-upper-tbl");

            boolean isPurgeStarted = false;
            boolean isCreateStarted = false;
            try {
                armHook.set(true);
                purgeThread.start();
                isPurgeStarted = true;
                Assert.assertTrue("purge did not enter findFirst", purgeEntered.await(10, TimeUnit.SECONDS));

                // WAL DROP removes "tbl" from tableNameRegistry immediately while purge holds createTableLock("tbl").
                execute("DROP TABLE tbl");

                createThread.start();
                isCreateStarted = true;
                // Wait until CREATE TABLE TBL has reserved "TBL" in tableNameRegistry (LOCKED_TOKEN).
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!isTableNameLocked("TBL") && System.nanoTime() < deadline) {
                    Os.pause();
                }
                Assert.assertTrue("CREATE TABLE TBL did not lock table name", isTableNameLocked("TBL"));
                createLockedName.countDown();

                purgeThread.join();
                createThread.join();
            } finally {
                createLockedName.countDown();
                if (isPurgeStarted) {
                    purgeThread.join();
                }
                if (isCreateStarted) {
                    createThread.join();
                }
                purgeThreadRef.set(null);
            }

            if (purgeError.get() != null) {
                throw new AssertionError("purge thread failed", purgeError.get());
            }
            if (createError.get() != null) {
                throw new AssertionError("CREATE TABLE TBL failed", createError.get());
            }

            assertQuery("SELECT x FROM TBL")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n99\n");
            execute("DROP TABLE TBL");
            drainWalQueue();
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });

        // Part 2: non-WAL DROP TABLE TBL (uppercase SQL) waits for in-flight purge of "tbl".
        final AtomicBoolean armHook = new AtomicBoolean();
        final CountDownLatch purgeEntered = new CountDownLatch(1);
        final CountDownLatch dropLockedMetadata = new CountDownLatch(1);
        final CountDownLatch dropReachedUnlink = new CountDownLatch(1);
        final AtomicBoolean purgeActive = new AtomicBoolean();
        final AtomicBoolean windowsAccessDenied = new AtomicBoolean();
        final AtomicReference<String> tableDirName = new AtomicReference<>("");
        final AtomicReference<Thread> purgeThreadRef = new AtomicReference<>();

        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                if (windowsAccessDenied.compareAndSet(true, false)) {
                    return 5;
                }
                return super.errno();
            }

            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                if (Thread.currentThread() == purgeThreadRef.get()
                        && Utf8s.endsWithAscii(path, "1970-01-10")
                        && armHook.compareAndSet(true, false)) {
                    purgeActive.set(true);
                    purgeEntered.countDown();
                    try {
                        awaitDropWaiting(dropLockedMetadata, dropReachedUnlink);
                        return super.unlinkOrRemove(path, LOG);
                    } finally {
                        purgeActive.set(false);
                    }
                }
                final String dir = tableDirName.get();
                if (Thread.currentThread() != purgeThreadRef.get() && !dir.isEmpty() && Utf8s.endsWithAscii(path, dir)) {
                    dropReachedUnlink.countDown();
                    if (purgeActive.get()) {
                        windowsAccessDenied.set(true);
                        return false;
                    }
                }
                return super.unlinkOrRemove(path, LOG);
            }
        };

        assertMemoryLeak(testFf, () -> {
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            tableDirName.set(engine.verifyTableName("tbl").getDirName());
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
            }
            engine.releaseInactive();

            final AtomicReference<Throwable> purgeError = new AtomicReference<>();
            final Thread purgeThread = new Thread(() -> {
                try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                    purge.drain(0);
                } catch (Throwable th) {
                    purgeError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "purge-case-test");
            purgeThreadRef.set(purgeThread);

            engine.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_TABLE_METADATA && event == PoolListener.EV_LOCK_SUCCESS && name != null && Chars.equalsIgnoreCase(name.getTableName(), "tbl")) {
                    dropLockedMetadata.countDown();
                }
            });

            final AtomicReference<Throwable> ddlError = new AtomicReference<>();
            final Thread ddlThread = new Thread(() -> {
                try {
                    execute("DROP TABLE TBL");
                    execute("CREATE TABLE TBL AS (SELECT 99L AS x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
                } catch (Throwable th) {
                    ddlError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "drop-recreate-upper");

            boolean isPurgeStarted = false;
            boolean isDdlStarted = false;
            try {
                armHook.set(true);
                purgeThread.start();
                isPurgeStarted = true;
                Assert.assertTrue("purge did not reach unlinkOrRemove", purgeEntered.await(10, TimeUnit.SECONDS));

                ddlThread.start();
                isDdlStarted = true;
                purgeThread.join();
                ddlThread.join();
            } finally {
                dropLockedMetadata.countDown();
                if (isPurgeStarted) {
                    purgeThread.join();
                }
                if (isDdlStarted) {
                    ddlThread.join();
                }
                engine.setPoolListener(null);
                purgeThreadRef.set(null);
            }

            if (purgeError.get() != null) {
                throw new AssertionError("purge thread failed", purgeError.get());
            }
            if (ddlError.get() != null) {
                throw new AssertionError("DROP/CREATE TBL failed", ddlError.get());
            }

            assertQuery("SELECT x FROM TBL")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n99\n");
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testDropTableReleasesCreateLockOnUnlinkFailure() throws Exception {
        final AtomicBoolean failDropUnlink = new AtomicBoolean();
        final AtomicBoolean windowsAccessDenied = new AtomicBoolean();
        final AtomicReference<String> tableDirName = new AtomicReference<>("");
        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                if (windowsAccessDenied.compareAndSet(true, false)) {
                    return 5;
                }
                return super.errno();
            }

            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                final String dir = tableDirName.get();
                if (!dir.isEmpty() && Utf8s.endsWithAscii(path, dir) && failDropUnlink.compareAndSet(true, false)) {
                    windowsAccessDenied.set(true);
                    return false;
                }
                return super.unlinkOrRemove(path, LOG);
            }
        };

        assertMemoryLeak(testFf, () -> {
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken token = engine.verifyTableName("tbl");
            tableDirName.set(token.getDirName());
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
            }
            engine.releaseInactive();

            failDropUnlink.set(true);
            try {
                execute("DROP TABLE tbl");
                Assert.fail("expected DROP TABLE to fail when unlinkOrRemove returns false");
            } catch (CairoException e) {
                Assert.assertEquals(5, e.getErrno());
                TestUtils.assertContains(e.getFlyweightMessage(), "could not remove table");
            }

            // Failed DROP must release both pool locks and createTableLock so purge and retry DROP succeed.
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(token).concat("1970-01-10").$();
                Assert.assertTrue("stale partition must exist before purge", Files.exists(path.$()));
                purge.drain(0);
                Assert.assertFalse("purge must delete stale partition after failed DROP releases createTableLock", Files.exists(path.$()));
            }
            execute("DROP TABLE tbl");
            Assert.assertNull(engine.getTableTokenIfExists("tbl"));
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testDropTableStaleTokenUnderLockAllDoesNotDeleteRecreatedTable() throws Exception {
        for (boolean isRecreated : new boolean[]{true, false}) {
            assertMemoryLeak(() -> {
                final AtomicBoolean armed = new AtomicBoolean();
                final AtomicReference<TableToken> oldTokenRef = new AtomicReference<>();
                final AtomicReference<TableToken> newTokenRef = new AtomicReference<>();
                try (CairoEngine customEngine = new CairoEngine(configuration) {
                    @Override
                    public void verifyTableToken(TableToken tableToken) {
                        super.verifyTableToken(tableToken);
                        if (tableToken.equals(oldTokenRef.get()) && armed.compareAndSet(true, false)) {
                            // Drop (and optionally recreate) t right after L2346 verifyTableToken,
                            // before first-attempt lockAllAfterViewCompiles (waitedReason == null).
                            try (Path p = new Path()) {
                                dropTableOrViewOrMatView(p, tableToken);
                                if (isRecreated) {
                                    execute("CREATE TABLE t (y LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                                    execute("INSERT INTO t VALUES (999, '1970-01-10T10')");
                                    releaseInactive();
                                    newTokenRef.set(verifyTableName("t"));
                                }
                            } catch (Exception e) {
                                throw new AssertionError(e);
                            }
                        }
                    }
                }; Path path = new Path()) {
                    customEngine.execute("CREATE TABLE t (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                    customEngine.execute("INSERT INTO t VALUES (1, '1970-01-10T10')");
                    customEngine.releaseInactive();

                    final TableToken oldToken = customEngine.verifyTableName("t");
                    oldTokenRef.set(oldToken);
                    armed.set(true);
                    try {
                        customEngine.dropTableOrViewOrMatView(path, oldToken);
                        Assert.fail("expected stale-token DROP to fail (isRecreated=" + isRecreated + ")");
                    } catch (TableReferenceOutOfDateException e) {
                        Assert.assertTrue("expected TableReferenceOutOfDateException only when recreated", isRecreated);
                    } catch (CairoException e) {
                        Assert.assertFalse("expected tableDoesNotExist only when not recreated", isRecreated);
                        TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
                    }

                    Assert.assertEquals(0, customEngine.getBusyReaderCount());
                    Assert.assertEquals(0, customEngine.getBusyWriterCount());
                    if (isRecreated) {
                        final TableToken newToken = newTokenRef.get();
                        Assert.assertNotNull(newToken);
                        Assert.assertEquals(oldToken.getDirName(), newToken.getDirName());
                        Assert.assertNotEquals(oldToken.getTableId(), newToken.getTableId());
                        Assert.assertEquals(newToken, customEngine.verifyTableName("t"));
                        Assert.assertTrue("createTableLock must not be leaked", customEngine.lockTableCreate(newToken));
                        customEngine.unlockTableCreate(newToken);
                        try (SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(customEngine, 1)) {
                            customCtx.with(AllowAllSecurityContext.INSTANCE);
                            assertQuery("SELECT y FROM t")
                                    .withEngine(customEngine)
                                    .withContext(customCtx)
                                    .noLeakCheck()
                                    .expectSize()
                                    .returns("y\n999\n");
                        }
                        customEngine.releaseInactive();
                        customEngine.execute("DROP TABLE t");
                    } else {
                        Assert.assertNull(customEngine.getTableTokenIfExists("t"));
                        Assert.assertTrue("createTableLock must not be leaked", customEngine.lockTableCreate(oldToken));
                        customEngine.unlockTableCreate(oldToken);
                    }
                }
            });
        }
    }

    @Test
    public void testDropTableWaitsForInFlightPurge() throws Exception {
        for (int phase = 0; phase < 3; phase++) {
            final int pausePhase = phase;
            final AtomicBoolean armHook = new AtomicBoolean();
            final AtomicBoolean purgeActive = new AtomicBoolean();
            final AtomicBoolean windowsAccessDenied = new AtomicBoolean();
            final AtomicReference<Thread> purgeThreadRef = new AtomicReference<>();
            final AtomicReference<String> tableDirName = new AtomicReference<>("");
            final CountDownLatch purgeEntered = new CountDownLatch(1);
            final CountDownLatch dropLockedPools = new CountDownLatch(1);
            final CountDownLatch dropReachedUnlink = new CountDownLatch(1);
            final AtomicLong trackedTxnFd = new AtomicLong(-1);

            final FilesFacade testFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    final boolean res = super.close(fd);
                    if (pausePhase == 1 && fd == trackedTxnFd.get()) {
                        trackedTxnFd.set(-1);
                        purgeActive.set(false);
                    }
                    return res;
                }

                @Override
                public int errno() {
                    if (windowsAccessDenied.compareAndSet(true, false)) {
                        return 5;
                    }
                    return super.errno();
                }

                @Override
                public long findClose(long findPtr) {
                    final long res = super.findClose(findPtr);
                    if (pausePhase == 0 && Thread.currentThread() == purgeThreadRef.get()) {
                        purgeActive.set(false);
                    }
                    return res;
                }

                @Override
                public long findFirst(LPSZ path) {
                    final long ptr = super.findFirst(path);
                    if (pausePhase == 0
                            && ptr > 0
                            && Thread.currentThread() == purgeThreadRef.get()
                            && armHook.compareAndSet(true, false)) {
                        purgeActive.set(true);
                        purgeEntered.countDown();
                        try {
                            awaitDropWaiting(dropLockedPools, dropReachedUnlink);
                        } catch (Throwable th) {
                            purgeActive.set(false);
                            super.findClose(ptr);
                            throw th;
                        }
                    }
                    return ptr;
                }

                @Override
                public long openRO(LPSZ name) {
                    final long fd = super.openRO(name);
                    if (pausePhase == 1
                            && fd > -1
                            && Thread.currentThread() == purgeThreadRef.get()
                            && Utf8s.endsWithAscii(name, TXN_FILE_NAME)
                            && armHook.compareAndSet(true, false)) {
                        trackedTxnFd.set(fd);
                        purgeActive.set(true);
                        purgeEntered.countDown();
                        try {
                            awaitDropWaiting(dropLockedPools, dropReachedUnlink);
                        } catch (Throwable th) {
                            trackedTxnFd.set(-1);
                            purgeActive.set(false);
                            super.close(fd);
                            throw th;
                        }
                    }
                    return fd;
                }

                @Override
                public boolean unlinkOrRemove(Path path, Log LOG) {
                    final String dir = tableDirName.get();
                    if (Thread.currentThread() != purgeThreadRef.get() && !dir.isEmpty() && Utf8s.endsWithAscii(path, dir)) {
                        dropReachedUnlink.countDown();
                        if (purgeActive.get()) {
                            windowsAccessDenied.set(true);
                            return false;
                        }
                        return super.unlinkOrRemove(path, LOG);
                    }
                    if (pausePhase == 2
                            && Thread.currentThread() == purgeThreadRef.get()
                            && Utf8s.endsWithAscii(path, "1970-01-10")
                            && armHook.compareAndSet(true, false)) {
                        purgeActive.set(true);
                        purgeEntered.countDown();
                        awaitDropWaiting(dropLockedPools, dropReachedUnlink);
                        try {
                            return super.unlinkOrRemove(path, LOG);
                        } finally {
                            purgeActive.set(false);
                        }
                    }
                    return super.unlinkOrRemove(path, LOG);
                }
            };

            assertMemoryLeak(testFf, () -> {
                execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
                final TableToken token = engine.verifyTableName("tbl");
                tableDirName.set(token.getDirName());

                try (TableReader rdr = getReader("tbl")) {
                    rdr.openPartition(0);
                    execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
                }
                engine.releaseInactive();

                engine.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_TABLE_METADATA && event == PoolListener.EV_LOCK_SUCCESS && token.equals(name)) {
                        dropLockedPools.countDown();
                    }
                });

                final AtomicReference<Throwable> purgeError = new AtomicReference<>();
                final Thread purgeThread = new Thread(() -> {
                    try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                        purge.drain(0);
                    } catch (Throwable th) {
                        purgeError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "purge-phase-" + pausePhase);
                purgeThreadRef.set(purgeThread);

                final AtomicReference<Throwable> dropError = new AtomicReference<>();
                final Thread dropThread = new Thread(() -> {
                    try {
                        execute("DROP TABLE tbl");
                    } catch (Throwable th) {
                        dropError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "drop-phase-" + pausePhase);

                boolean isPurgeStarted = false;
                boolean isDropStarted = false;
                try {
                    armHook.set(true);
                    purgeThread.start();
                    isPurgeStarted = true;
                    Assert.assertTrue("phase=" + pausePhase + " purge did not enter hook", purgeEntered.await(10, TimeUnit.SECONDS));

                    dropThread.start();
                    isDropStarted = true;
                    purgeThread.join();
                    dropThread.join();
                } finally {
                    dropLockedPools.countDown();
                    if (isPurgeStarted) {
                        purgeThread.join();
                    }
                    if (isDropStarted) {
                        dropThread.join();
                    }
                    engine.setPoolListener(null);
                    purgeThreadRef.set(null);
                }

                if (purgeError.get() != null) {
                    throw new AssertionError("phase=" + pausePhase + " purge failed", purgeError.get());
                }
                if (dropError.get() != null) {
                    throw new AssertionError("phase=" + pausePhase + " DROP TABLE failed", dropError.get());
                }
                Assert.assertNull("table must be dropped for phase=" + pausePhase, engine.getTableTokenIfExists("tbl"));
                Assert.assertFalse(purgeActive.get());
                Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
            });
        }
    }

    @Test
    public void testInvalidFolderNames() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader ignored = getReader("tbl")) {
                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T09'");
            }

            TableToken tableToken = engine.verifyTableName("tbl");
            try (Path path = new Path()) {
                Files.mkdir(path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("invalid_folder.123").$(), 509);
                Files.mkdir(path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-01.invalid").$(), 509);

                runPartitionPurgeJobs();

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10.1").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testLastPartitionDeletedAsyncAfterDroppedBySql() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                execute("create table tbl as (select x, timestamp_sequence('1970-01-10', 60*60*1000000L)::" + timestampType.getTypeName() + " ts from long_sequence(5)) timestamp(ts) partition by HOUR");

                TableToken tableToken = engine.verifyTableName("tbl");
                try (TableReader rdr = getReader("tbl")) {
                    try (TableReader rdr2 = getReader("tbl")) {
                        execute("alter table tbl drop partition where ts >= '1970-01-10T03'", sqlExecutionContext);
                        runPartitionPurgeJobs();

                        // This should not fail
                        rdr2.openPartition(0);
                    }
                    runPartitionPurgeJobs();
                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T03").concat("x.d").$();
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    // This should not fail
                    rdr.openPartition(0);
                }
                runPartitionPurgeJobs();

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T03").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T04").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T05").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testManyReadersOpenClosedAscDense() throws Exception {
        testManyReadersOpenClosedDense(0, 1, 5);
    }

    @Test
    public void testManyReadersOpenClosedAscSparse() throws Exception {
        testManyReadersOpenClosedSparse(0, 1, 4);
    }

    @Test
    public void testManyReadersOpenClosedDescDense() throws Exception {
        testManyReadersOpenClosedDense(3, -1, 4);
    }

    @Test
    public void testManyReadersOpenClosedDescSparse() throws Exception {
        testManyReadersOpenClosedSparse(4, -1, 5);
    }

    @Test
    public void testManyTablesFuzzTest() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        int tableCount = 1;
        int testIterations = 100;

        assertMemoryLeak(() -> {
            for (int i = 0; i < tableCount; i++) {
                execute("create table tbl" + i + " as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");
            }

            ObjList<TableReader> readers = new ObjList<>();
            for (int i = 0; i < testIterations; i++) {
                String tableName = "tbl" + rnd.nextInt(tableCount);
                String partition = "1970-0" + (1 + rnd.nextInt(1)) + "-01";

                runPartitionPurgeJobs();

                if (rnd.nextBoolean()) {
                    // deffo OOO insert
                    execute("insert into " + tableName + " select 4, '" + partition + "T09'");
                } else {
                    // in order insert if last partition
                    execute("insert into " + tableName + " select 2, '" + partition + "T11'");
                }

                // lock reader on this transaction
                readers.add(getReader(tableName));
            }

            runPartitionPurgeJobs();

            for (int i = 0; i < testIterations; i++) {
                runPartitionPurgeJobs();
                TableReader reader = readers.get(i);
                reader.openPartition(0);
                reader.close();
            }

            try (
                    Path path = new Path();
                    TxReader txReader = new TxReader(engine.getConfiguration().getFilesFacade())
            ) {
                for (int i = 0; i < tableCount; i++) {
                    String tableName = "tbl" + i;
                    TableToken tableToken = engine.verifyTableName(tableName);
                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken);
                    int len = path.size();
                    int partitionBy = PartitionBy.DAY;
                    txReader.ofRO(path.concat(TXN_FILE_NAME).$(), ColumnType.TIMESTAMP, partitionBy);
                    txReader.unsafeLoadAll();

                    Assert.assertEquals(2, txReader.getPartitionCount());
                    for (int p = 0; p < 2; p++) {
                        long partitionTs = txReader.getPartitionTimestampByIndex(p);
                        long partitionNameVersion = txReader.getPartitionNameTxn(p);

                        for (int v = 0; v < partitionNameVersion + 5; v++) {
                            path.trimTo(len);
                            TableUtils.setPathForNativePartition(path, ColumnType.TIMESTAMP, partitionBy, partitionTs, v);
                            path.concat("x.d").$();
                            Assert.assertEquals(Utf8s.toString(path), v == partitionNameVersion, Files.exists(path.$()));
                        }
                    }
                    txReader.clear();
                }
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testNonAsciiTableName() throws Exception {
        String tableName = "таблица";

        assertMemoryLeak(() -> {
            execute("create table " + tableName + " as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // OOO insert
            execute("insert into " + tableName + " select 4, '1970-01-10T09'");

            // in order insert
            execute("insert into " + tableName + " select 2, '1970-01-10T11'");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader rdr = getReader(tableName)) {
                // OOO insert
                execute("insert into " + tableName + " select 4, '1970-01-10T09'");

                // This should not fail
                rdr.openPartition(0);
            }

            runPartitionPurgeJobs();

            try (Path path = new Path()) {
                TableToken tableToken = engine.verifyTableName(tableName);
                path.concat(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10");
                int len = path.size();
                for (int i = 0; i < 3; i++) {
                    path.trimTo(len).put(".").put(Integer.toString(i)).concat("x.d").$();
                    Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                }
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testNosyncDropRemovesPartitionsAtOnce() throws Exception {
        // Outside adaptive no save point holds a partition version, so a DROP without readers removes the dropped
        // versions at once and queues no purge task.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 86_400_000_000L)::" + timestampType.getTypeName() + ", x FROM long_sequence(5)");
            drainWalQueue();
            final TableToken tt = engine.verifyTableName("t");
            final ObjList<String> dropped = partitionDirsBefore(tt, "2024-01-04");
            Assert.assertEquals(3, dropped.size());
            engine.releaseAllReaders();
            final MPSequence purgePubSeq = engine.getMessageBus().getO3PurgeDiscoveryPubSeq();
            final long queuedBefore = purgePubSeq.current();
            execute("ALTER TABLE t DROP PARTITION WHERE ts < '2024-01-04'");
            drainWalQueue();
            Assert.assertEquals("purge tasks the DROP queued", 0, purgePubSeq.current() - queuedBefore);
            final StringSink failures = new StringSink();
            checkOnDisk(failures, "after the DROP", tt, dropped, false);
            Assert.assertEquals("", failures.toString());
            assertQuery("SELECT count() FROM t").expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testPartitionDeletedAsyncAfterDroppedBySql() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

                // OOO inserts partition 1970-01-09
                execute("insert into tbl select 4, '1970-01-09T10'");

                TableToken tableToken = engine.verifyTableName("tbl");
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-09.0").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                try (TableReader rdr = getReader("tbl")) {
                    // OOO inserts partition 1970-01-09
                    execute("insert into tbl select 4, '1970-01-09T09'");

                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-09.2").concat("x.d").$();
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    try (TableReader rdr2 = getReader("tbl")) {
                        execute("alter table tbl drop partition list '1970-01-09'", sqlExecutionContext);
                        runPartitionPurgeJobs();

                        // This should not fail
                        rdr2.openPartition(0);
                    }
                    runPartitionPurgeJobs();
                    Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                    // This should not fail
                    rdr.openPartition(0);
                }
                runPartitionPurgeJobs();

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-09.0").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
            }
        });
    }

    @Test
    public void testPartitionSplitWithReaders() throws Exception {
        assertMemoryLeak(() -> {
            Overrides overrides = node1.getConfigurationOverrides();
            overrides.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 100);

            TableToken token;
            TableModel tm = new TableModel(configuration, "tbl", PartitionBy.DAY)
                    .col("x", ColumnType.INT)
                    .timestamp("timestamp", timestampType.getTimestampType());
            token = createPopulateTable(1, tm, 2000, "2022-02-24T04", 2);

            Path path = Path.getThreadLocal("");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader rdr = getReader("tbl")) {
                // OOO insert
                execute("insert into tbl select 4, '2022-02-24T19'");

                try (TableReader rdr2 = getReader("tbl")) {
                    // in order insert
                    execute("insert into tbl select 2, '2022-02-26T19'");

                    path.of(engine.getConfiguration().getDbRoot()).concat(token)
                            .concat(timestampType == TestTimestampType.NANO ? "2022-02-24T185959-687500001.1" : "2022-02-24T185959-687501.1");
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    // OOO insert
                    execute("insert into tbl select 4, '2022-02-24T19'");

                    runPartitionPurgeJobs();

                    rdr2.openPartition(0);
                }

                runPartitionPurgeJobs();

                // This should not fail
                rdr.openPartition(0);
            }
            runPartitionPurgeJobs();

            path.of(engine.getConfiguration().getDbRoot()).concat(token).concat(TIMESTAMP_NS_TYPE_NAME.equals(timestampType.getTypeName()) ? "2022-02-24T185959-687500001.1" : "2022-02-24T185959-687501.1");
            Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

            path.of(engine.getConfiguration().getDbRoot()).concat(token).concat(TIMESTAMP_NS_TYPE_NAME.equals(timestampType.getTypeName()) ? "2022-02-24T185959-687500001.3" : "2022-02-24T185959-687501.3");
            Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testPartitionsNotVacuumedBeforeCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (" +
                    "select x, " +
                    "timestamp_sequence('1970-01-01', 10 * 60 * 60 * 1000000L)::" + timestampType.getTypeName() + " ts " +
                    "from long_sequence(1)" +
                    ") timestamp(ts) partition by HOUR");

            try (Path path = new Path()) {
                try (TableWriter writer = getWriter("tbl")) {
                    TimestampDriver driver = ColumnType.getTimestampDriver(writer.getTimestampType());
                    long startTimestamp = driver.fromHours(1) + driver.fromMicros(10);

                    for (int i = 0; i < 10; i++) {
                        TableWriter.Row row = writer.newRow(startTimestamp);
                        row.putLong(0, i + 1);
                        row.append();
                        startTimestamp += driver.fromHours(1);
                    }

                    TableToken tableToken = engine.verifyTableName("tbl");
                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-01T01.0").concat("x.d").$();
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    execute("vacuum table tbl");
                    runPartitionPurgeJobs();

                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    writer.commit();
                }
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testPhantomPartition() throws Exception {
        String phantomPartitionSuffix = "2022-02-24.2";
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                // When the purge job checks if the phantom partition exists, return false
                // This simulates the partition being removed between directory scanning and the exists check
                if (Utf8s.endsWithAscii(path, phantomPartitionSuffix)) {
                    return false;
                }
                return super.exists(path);
            }
        };

        assertMemoryLeak(ff, () -> {
            TableToken token;
            TableModel tm = new TableModel(configuration, "tbl", PartitionBy.DAY)
                    .col("x", ColumnType.INT)
                    .timestamp("timestamp", timestampType.getTimestampType());
            token = createPopulateTable(1, tm, 2000, "2022-02-24T04", 2);

            Path path = Path.getThreadLocal("");

            // Open a reader to hold the initial transaction - this forces partition versioning
            // Without a reader, the writer can update partitions in place without creating versions
            // OOO insert - creates .1 version (can't delete .0 because reader holds it)
            execute("insert into tbl select 4, '2022-02-24T19'");

            // in order insert
            execute("insert into tbl select 2, '2022-02-26T19'");

            try (TableReader rdr = getReader("tbl")) {

                path.of(engine.getConfiguration().getDbRoot()).concat(token).concat("2022-02-24.1");
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                // OOO insert - creates .3 version (skipping .2, which would be the phantom)
                execute("insert into tbl select 4, '2022-02-24T19'");

                // Now create the phantom .2 partition directory
                // The phantom is created on disk so it's found during directory scanning,
                // but our exists() override returns false to simulate it disappearing
                path.of(engine.getConfiguration().getDbRoot()).concat(token).concat(phantomPartitionSuffix);
                Assert.assertEquals("Failed to create phantom partition", 0, Files.mkdir(path.$(), 509));

                // Run the purge job with NO readers open - rangeUnlocked will be true
                // The purge job will:
                // 1. Scan directories and find .1, .2 (phantom), .3
                // 2. When processing, check if partition .2 exists (via ff.exists())
                // 3. Our override returns false, triggering the phantom detection code path
                // 4. The purge job logs "partition dir removed after scanning" and aborts
                runPartitionPurgeJobs();

                for (int partitionIndex = 0; partitionIndex < rdr.getPartitionCount(); partitionIndex++) {
                    rdr.openPartition(partitionIndex);
                }
            }

            Assert.assertEquals("Partitions that purged that was in use", 0, engine.getPartitionOverwriteControl().getErrorCount());

        });
    }

    @Test
    public void testPurgeFailed() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger deleteAttempts = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (Utf8s.endsWithAscii(name, "1970-01-10")) {
                        deleteAttempts.incrementAndGet();
                        return false;
                    }
                    return super.rmdir(name, lazy);
                }
            };

            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader ignored = getReader("tbl")) {
                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T09'");
            }

            try (Path path = new Path()) {
                runPartitionPurgeJobs();

                Assert.assertEquals(2, deleteAttempts.get()); // One message from Writer, one from Reader

                TableToken tableToken = engine.verifyTableName("tbl");
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10.1").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testPurgeFailedAndVacuumed() throws Exception {
        runPartitionPurgeJobs();
        assertMemoryLeak(() -> {
            AtomicInteger deleteAttempts = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (Utf8s.endsWithAscii(name, "1970-01-10")) {
                        if (deleteAttempts.incrementAndGet() < 3) {
                            return false;
                        }
                    }
                    return super.rmdir(name, lazy);
                }
            };

            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader ignored = getReader("tbl")) {
                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T09'");
            }

            try (Path path = new Path()) {
                runPartitionPurgeJobs();

                Assert.assertEquals(2, deleteAttempts.get()); // One message from Writer, one from Reader

                TableToken tableToken = engine.verifyTableName("tbl");
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10.1").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                // VACUUM SQL should delete partition version 1970-01-10 on attempt 3
                execute("vacuum partitions tbl");
                runPartitionPurgeJobs();
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testPurgeAbortsWhenTableChangedBeforeCreateLock() throws Exception {
        // Case A: non-WAL table dropped right before lockTableCreate.
        assertMemoryLeak(() -> {
            final AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    if (Utf8s.containsAscii(path, "tbl~")) {
                        scans.incrementAndGet();
                    }
                    return super.findFirst(path);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
            }
            engine.releaseInactive();

            final AtomicBoolean armed = new AtomicBoolean(true);
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine) {
                @Override
                protected boolean lockTableCreate(TableToken tableToken) {
                    if (armed.compareAndSet(true, false)) {
                        try {
                            execute("DROP TABLE tbl");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    }
                    return super.lockTableCreate(tableToken);
                }
            }) {
                scans.set(0);
                purge.drain(0);
                Assert.assertEquals(0, scans.get());
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
        });

        // Case B: non-WAL table dropped and recreated right before lockTableCreate.
        assertMemoryLeak(() -> {
            final AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    if (Utf8s.containsAscii(path, "tbl~")) {
                        scans.incrementAndGet();
                    }
                    return super.findFirst(path);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
            }
            engine.releaseInactive();

            final AtomicBoolean armed = new AtomicBoolean(true);
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine) {
                @Override
                protected boolean lockTableCreate(TableToken tableToken) {
                    if (armed.compareAndSet(true, false)) {
                        try {
                            execute("DROP TABLE tbl");
                            execute("CREATE TABLE tbl AS (SELECT 77L AS x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
                            scans.set(0);
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    }
                    return super.lockTableCreate(tableToken);
                }
            }) {
                scans.set(0);
                purge.drain(0);
                Assert.assertEquals(0, scans.get());
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM tbl").noLeakCheck().expectSize().returns("x\n77\n");
            engine.releaseInactive();
            execute("DROP TABLE tbl");
        });

        // Case C: WAL table dropped right before lockTableCreate.
        assertMemoryLeak(() -> {
            final AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    if (Utf8s.containsAscii(path, "wal_drop~")) {
                        scans.incrementAndGet();
                    }
                    return super.findFirst(path);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE wal_drop (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_drop VALUES (1, '1970-01-10T10')");
            drainWalQueue();
            try (TableReader rdr = getReader("wal_drop")) {
                rdr.openPartition(0);
                execute("INSERT INTO wal_drop VALUES (2, '1970-01-10T07')");
                drainWalQueue();
            }
            engine.releaseInactive();

            final AtomicBoolean armed = new AtomicBoolean(true);
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine) {
                @Override
                protected boolean lockTableCreate(TableToken tableToken) {
                    if (armed.compareAndSet(true, false)) {
                        try {
                            execute("DROP TABLE wal_drop");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    }
                    return super.lockTableCreate(tableToken);
                }
            }) {
                scans.set(0);
                purge.drain(0);
                Assert.assertEquals(0, scans.get());
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            drainWalQueue();
        });

        // Case D: WAL table renamed right before lockTableCreate -> defers without scanning and purges on retry under new name.
        assertMemoryLeak(() -> {
            final AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    if (Utf8s.containsAscii(path, "wal_ren~")) {
                        scans.incrementAndGet();
                    }
                    return super.findFirst(path);
                }
            };
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            setCurrentMicros(0);
            execute("CREATE TABLE wal_ren (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_ren VALUES (1, '1970-01-10T10'), (2, '1970-01-11T10')");
            drainWalQueue();
            TableToken token = engine.verifyTableName("wal_ren");
            try (TableReader rdr = getReader("wal_ren")) {
                rdr.openPartition(0);
                execute("ALTER TABLE wal_ren DROP PARTITION LIST '1970-01-10'");
                drainWalQueue();
            }
            engine.releaseInactive();

            final AtomicBoolean armed = new AtomicBoolean(true);
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine) {
                @Override
                protected boolean lockTableCreate(TableToken tableToken) {
                    if (armed.compareAndSet(true, false)) {
                        try {
                            execute("RENAME TABLE wal_ren TO wal_ren2");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    }
                    return super.lockTableCreate(tableToken);
                }
            }; Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(token).concat("1970-01-10").$();
                Assert.assertTrue("old partition must exist before purge", Files.exists(path.$()));

                scans.set(0);
                // Drain single task from ring queue (not all, since reader close also queued one).
                Assert.assertTrue(purge.run());
                // First pass must defer before discoverPartitions because token changed before lockTableCreate.
                Assert.assertEquals("deferred WAL-rename pass must not scan table directory", 0, scans.get());
                Assert.assertTrue("old partition must still exist after deferred pass", Files.exists(path.$()));

                // Discard any duplicate ring-queue notification from reader close so only retryQueue purges it.
                discardQueuedPurgeTasks();

                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertEquals("retry pass must scan table directory once", 1, scans.get());
                Assert.assertFalse("retry must purge old partition under renamed token", Files.exists(path.$()));

                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM wal_ren2 ORDER BY x").noLeakCheck().expectSize().returns("x\n2\n");
            execute("DROP TABLE wal_ren2");
            drainWalQueue();
        });

        // Case E: WAL table renamed AND dropped right before lockTableCreate -> exits without retry.
        assertMemoryLeak(() -> {
            final AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    if (Utf8s.containsAscii(path, "wal_rd~")) {
                        scans.incrementAndGet();
                    }
                    return super.findFirst(path);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE wal_rd (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_rd VALUES (1, '1970-01-10T10')");
            drainWalQueue();
            try (TableReader rdr = getReader("wal_rd")) {
                rdr.openPartition(0);
                execute("INSERT INTO wal_rd VALUES (2, '1970-01-10T07')");
                drainWalQueue();
            }
            engine.releaseInactive();

            final AtomicBoolean armed = new AtomicBoolean(true);
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine) {
                @Override
                protected boolean lockTableCreate(TableToken tableToken) {
                    if (armed.compareAndSet(true, false)) {
                        try {
                            execute("RENAME TABLE wal_rd TO wal_rd2");
                            execute("DROP TABLE wal_rd2");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    }
                    return super.lockTableCreate(tableToken);
                }
            }) {
                scans.set(0);
                purge.drain(0);
                Assert.assertEquals(0, scans.get());
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            drainWalQueue();
        });
    }

    @Test
    public void testPurgeDefersWhenDropTableHoldsCreateLock() throws Exception {
        final AtomicBoolean armDropHook = new AtomicBoolean();
        final AtomicInteger purgeScans = new AtomicInteger();
        final AtomicInteger purgeTxnOpens = new AtomicInteger();
        final AtomicInteger purgePartitionUnlinks = new AtomicInteger();
        final AtomicReference<Thread> dropThreadRef = new AtomicReference<>();
        final AtomicReference<String> tableDirName = new AtomicReference<>("");
        final CountDownLatch dropInUnlink = new CountDownLatch(1);
        final CountDownLatch allowDropFinish = new CountDownLatch(1);

        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long findFirst(LPSZ path) {
                final String dir = tableDirName.get();
                if (!dir.isEmpty() && Thread.currentThread() != dropThreadRef.get() && Utf8s.endsWithAscii(path, dir)) {
                    purgeScans.incrementAndGet();
                }
                return super.findFirst(path);
            }

            @Override
            public long openRO(LPSZ name) {
                final String dir = tableDirName.get();
                if (!dir.isEmpty()
                        && Thread.currentThread() != dropThreadRef.get()
                        && Utf8s.containsAscii(name, dir)
                        && Utf8s.endsWithAscii(name, TXN_FILE_NAME)) {
                    purgeTxnOpens.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                final String dir = tableDirName.get();
                if (Thread.currentThread() == dropThreadRef.get()
                        && !dir.isEmpty()
                        && Utf8s.endsWithAscii(path, dir)
                        && armDropHook.compareAndSet(true, false)) {
                    dropInUnlink.countDown();
                    try {
                        Assert.assertTrue("timed out waiting to finish DROP", allowDropFinish.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                    return super.unlinkOrRemove(path, LOG);
                }
                if (Thread.currentThread() != dropThreadRef.get() && Utf8s.endsWithAscii(path, "1970-01-10")) {
                    purgePartitionUnlinks.incrementAndGet();
                }
                return super.unlinkOrRemove(path, LOG);
            }
        };

        assertMemoryLeak(testFf, () -> {
            setCurrentMicros(0);
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            tableDirName.set(engine.verifyTableName("tbl").getDirName());
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
            }
            engine.releaseInactive();

            final AtomicReference<Throwable> dropError = new AtomicReference<>();
            final Thread dropThread = new Thread(() -> {
                try {
                    execute("DROP TABLE tbl");
                } catch (Throwable th) {
                    dropError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "drop-holds-lock");
            dropThreadRef.set(dropThread);

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                purgeScans.set(0);
                purgeTxnOpens.set(0);
                purgePartitionUnlinks.set(0);

                armDropHook.set(true);
                dropThread.start();
                Assert.assertTrue("DROP did not enter unlinkOrRemove", dropInUnlink.await(10, TimeUnit.SECONDS));

                // While DROP TABLE holds createTableLock, purge must defer without touching the table dir.
                purge.drain(0);
                Assert.assertEquals(0, purgeScans.get());
                Assert.assertEquals(0, purgeTxnOpens.get());
                Assert.assertEquals(0, purgePartitionUnlinks.get());

                allowDropFinish.countDown();
                dropThread.join();

                if (dropError.get() != null) {
                    throw new AssertionError("DROP TABLE failed", dropError.get());
                }

                // Deferred retry sees the dropped table and exits cleanly without scanning disk.
                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertEquals(0, purgeScans.get());
                Assert.assertEquals(0, purgeTxnOpens.get());
                Assert.assertEquals(0, purgePartitionUnlinks.get());

                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            } finally {
                allowDropFinish.countDown();
                dropThread.join();
                dropThreadRef.set(null);
            }
        });
    }

    @Test
    public void testPurgeDefersWhenRenameTableHoldsCreateLock() throws Exception {
        final AtomicBoolean armRenameHook = new AtomicBoolean();
        final AtomicInteger purgeScans = new AtomicInteger();
        final AtomicInteger purgeTxnOpens = new AtomicInteger();
        final AtomicReference<Thread> renameThreadRef = new AtomicReference<>();
        final AtomicReference<String> tableDirName = new AtomicReference<>("");
        final CountDownLatch renameInFs = new CountDownLatch(1);
        final CountDownLatch allowRenameFinish = new CountDownLatch(1);

        final FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public long findFirst(LPSZ path) {
                final String dir = tableDirName.get();
                if (!dir.isEmpty() && Thread.currentThread() != renameThreadRef.get() && Utf8s.endsWithAscii(path, dir)) {
                    purgeScans.incrementAndGet();
                }
                return super.findFirst(path);
            }

            @Override
            public long openRO(LPSZ name) {
                final String dir = tableDirName.get();
                if (!dir.isEmpty()
                        && Thread.currentThread() != renameThreadRef.get()
                        && Utf8s.containsAscii(name, dir)
                        && Utf8s.endsWithAscii(name, TXN_FILE_NAME)) {
                    purgeTxnOpens.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public int rename(LPSZ from, LPSZ to) {
                final String dir = tableDirName.get();
                if (Thread.currentThread() == renameThreadRef.get()
                        && !dir.isEmpty()
                        && Utf8s.endsWithAscii(from, dir)
                        && armRenameHook.compareAndSet(true, false)) {
                    renameInFs.countDown();
                    try {
                        Assert.assertTrue("timed out waiting to finish RENAME", allowRenameFinish.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                return super.rename(from, to);
            }
        };

        assertMemoryLeak(testFf, () -> {
            setCurrentMicros(0);
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken oldToken = engine.verifyTableName("tbl");
            tableDirName.set(oldToken.getDirName());
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
                execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
            }
            engine.releaseInactive();

            final AtomicBoolean observedOldTokenAtUnlock = new AtomicBoolean();
            final AtomicBoolean observedOldDirAtUnlock = new AtomicBoolean();
            final AtomicBoolean sawReaderUnlock = new AtomicBoolean();
            engine.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_READER && event == PoolListener.EV_UNLOCKED && oldToken.equals(name)) {
                    sawReaderUnlock.set(true);
                    observedOldTokenAtUnlock.set(engine.getTableTokenIfExists("tbl") != null);
                    observedOldDirAtUnlock.set(engine.getUpdatedTableToken(oldToken) != null);
                }
            });

            final AtomicReference<Throwable> renameError = new AtomicReference<>();
            final Thread renameThread = new Thread(() -> {
                try {
                    execute("RENAME TABLE tbl TO tbl_renamed");
                } catch (Throwable th) {
                    renameError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "rename-holds-lock");
            renameThreadRef.set(renameThread);

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                purgeScans.set(0);
                purgeTxnOpens.set(0);

                armRenameHook.set(true);
                renameThread.start();
                Assert.assertTrue("RENAME did not enter ff.rename", renameInFs.await(10, TimeUnit.SECONDS));

                // While RENAME TABLE holds createTableLock, purge must defer without touching the old dir.
                purge.drain(0);
                Assert.assertEquals(0, purgeScans.get());
                Assert.assertEquals(0, purgeTxnOpens.get());

                allowRenameFinish.countDown();
                renameThread.join();

                if (renameError.get() != null) {
                    throw new AssertionError("RENAME TABLE failed", renameError.get());
                }
                Assert.assertTrue("expected readerPool unlock event for oldToken", sawReaderUnlock.get());
                Assert.assertFalse("fromTableToken must already be dropped from registry before pools unlock", observedOldTokenAtUnlock.get());
                Assert.assertFalse("fromTableToken dirName must already be dropped before pools unlock", observedOldDirAtUnlock.get());

                // Deferred retry sees old token gone and exits cleanly without scanning the old dir.
                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertEquals(0, purgeScans.get());
                Assert.assertEquals(0, purgeTxnOpens.get());

                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            } finally {
                allowRenameFinish.countDown();
                renameThread.join();
                engine.setPoolListener(null);
                renameThreadRef.set(null);
            }

            assertQuery("SELECT x FROM tbl_renamed ORDER BY x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("x\n1\n4\n");
        });
    }

    @Test
    public void testPurgeRetriesUntilSuccess() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger deleteAttempts = new AtomicInteger();
            AtomicBoolean hasDeleteFailure = new AtomicBoolean(true);
            AtomicBoolean hasScanFailure = new AtomicBoolean();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    if (hasScanFailure.get()) {
                        throw CairoException.critical(CairoException.ERRNO_EACCES_LINUX).put("test: table directory is inaccessible");
                    }
                    return super.findFirst(path);
                }

                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (Utf8s.endsWithAscii(name, "1970-01-10")) {
                        deleteAttempts.incrementAndGet();
                        if (hasDeleteFailure.get()) {
                            return false;
                        }
                    }
                    return super.rmdir(name, lazy);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tbl VALUES (1, '1970-01-10'), (2, '1970-01-11')");
            TableToken tableToken = engine.verifyTableName("tbl");

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                execute("ALTER TABLE tbl DROP PARTITION LIST '1970-01-10'");
                // Duplicate notifications must not multiply periodic retries.
                Assert.assertTrue(TableUtils.schedulePurgeO3Partitions(engine.getMessageBus(), tableToken, timestampType.getTimestampType(), PartitionBy.DAY));
                purge.drain(0);
                int attempts = deleteAttempts.get();
                Assert.assertTrue(attempts > 0);
                path.of(configuration.getDbRoot()).concat(tableToken).concat("1970-01-10").$();
                Assert.assertTrue(Files.exists(path.$()));

                Assert.assertFalse(purge.run());
                Assert.assertEquals(attempts, deleteAttempts.get());
                currentMicros += 60_000_000L;
                purge.drain(0);
                Assert.assertEquals(++attempts, deleteAttempts.get());
                Assert.assertTrue(Files.exists(path.$()));

                // A failed directory scan must also keep the retry pending.
                hasScanFailure.set(true);
                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertFalse(purge.run());
                Assert.assertEquals(attempts, deleteAttempts.get());
                hasScanFailure.set(false);

                hasDeleteFailure.set(false);
                Assert.assertFalse(purge.run());
                currentMicros += 60_000_000L;
                purge.drain(0);
                Assert.assertEquals(++attempts, deleteAttempts.get());
                Assert.assertFalse(Files.exists(path.$()));

                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
                Assert.assertEquals(attempts, deleteAttempts.get());
            }
            assertQuery("SELECT x FROM tbl").noLeakCheck().expectSize().returns("x\n2\n");
        });
    }

    @Test
    public void testPurgeRetryAfterNonCairoFailure() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger mode = new AtomicInteger(DELTA_PURGE_PENDING);
            final AtomicInteger purges = new AtomicInteger();
            final AtomicBoolean hasDeleteFailure = new AtomicBoolean(true);
            // The failed removal on the drop leaves the directory to the purge job.
            ff = new TestFilesFacadeImpl() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (hasDeleteFailure.get() && Utf8s.endsWithAscii(name, "1970-01-10")) {
                        return false;
                    }
                    return super.rmdir(name, lazy);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tbl VALUES (1, '1970-01-10'), (2, '1970-01-11')");
            TableToken tableToken = engine.verifyTableName("tbl");

            injectedDeltaWriter = new PartitionDeltaWriter() {
                @Override
                public void initialize(TableWriter writer, int partitionIndex) {
                }

                @Override
                public boolean purge(Path partitionDir) {
                    purges.incrementAndGet();
                    return switch (mode.get()) {
                        case DELTA_PURGE_PENDING -> false;
                        case DELTA_PURGE_THROWS -> throw new RuntimeException("test delta purge failure");
                        default -> true;
                    };
                }

                @Override
                public void readTimestampBounds(TableWriter writer, int partitionIndex, long boundsAddr) {
                }

                @Override
                public boolean rollback(TableWriter writer, int partitionIndex, long seqTxn) {
                    return false;
                }

                @Override
                public long writeCommit(
                        TableWriter writer,
                        long partitionTimestamp,
                        long partitionNameTxn,
                        ReadOnlyObjList<? extends MemoryCR> o3Columns,
                        long sortedTimestampsAddr,
                        long srcOooLo,
                        long srcOooHi,
                        long seqTxn,
                        long firstSeqTxn,
                        long rowTxnOffsetsAddr,
                        long commitTimestamp
                ) {
                    return -1;
                }
            };
            final O3PartitionPurgeJob purge;
            try {
                purge = new O3PartitionPurgeJob(engine);
            } finally {
                injectedDeltaWriter = null;
            }
            try (purge; Path path = new Path()) {
                execute("ALTER TABLE tbl DROP PARTITION LIST '1970-01-10'");
                hasDeleteFailure.set(false);
                purge.drain(0);
                path.of(configuration.getDbRoot()).concat(tableToken).concat("1970-01-10").$();
                Assert.assertEquals(1, purges.get());
                Assert.assertTrue(Files.exists(path.$()));

                // The retry throws out of the Delta purge: the table must stay queued for another retry.
                mode.set(DELTA_PURGE_THROWS);
                currentMicros += 60_000_000L;
                try {
                    purge.run();
                    Assert.fail();
                } catch (RuntimeException e) {
                    TestUtils.assertContains(e.getMessage(), "test delta purge failure");
                }
                Assert.assertEquals(2, purges.get());
                Assert.assertTrue(Files.exists(path.$()));

                // Queued with a delay, not hot looping.
                Assert.assertFalse(purge.run());
                Assert.assertEquals(2, purges.get());

                mode.set(DELTA_PURGE_DONE);
                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertEquals(3, purges.get());
                Assert.assertFalse(Files.exists(path.$()));

                // The entry is gone with the finished retry: nothing is left to run.
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
                Assert.assertEquals(3, purges.get());
            }
            assertQuery("SELECT x FROM tbl").noLeakCheck().expectSize().returns("x\n2\n");
        });
    }

    @Test
    public void testPurgeRetryAfterTableDrop() throws Exception {
        assertMemoryLeak(() -> {
            AtomicBoolean hasDeleteFailure = new AtomicBoolean(true);
            AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    scans.incrementAndGet();
                    return super.findFirst(path);
                }

                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (hasDeleteFailure.get() && Utf8s.endsWithAscii(name, "1970-01-10")) {
                        return false;
                    }
                    return super.rmdir(name, lazy);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tbl VALUES (1, '1970-01-10'), (2, '1970-01-11')");
            TableToken oldToken = engine.verifyTableName("tbl");

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                execute("ALTER TABLE tbl DROP PARTITION LIST '1970-01-10'");
                purge.drain(0);
                hasDeleteFailure.set(false);
                engine.releaseInactive();
                execute("DROP TABLE tbl");
                execute("CREATE TABLE tbl (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY MONTH");
                execute("INSERT INTO tbl VALUES (3, '1970-01-10')");
                TableToken newToken = engine.verifyTableName("tbl");
                Assert.assertEquals(oldToken.getDirName(), newToken.getDirName());
                Assert.assertNotEquals(oldToken.getTableId(), newToken.getTableId());

                int scansBeforeRetry = scans.get();
                Assert.assertTrue(scansBeforeRetry > 0);
                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertEquals(scansBeforeRetry, scans.get());
                Assert.assertFalse(purge.run());
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM tbl").noLeakCheck().expectSize().returns("x\n3\n");
        });
    }

    @Test
    public void testPurgeRetryBacksOffWhilePinned() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger scans = new AtomicInteger();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    // The table directory only: a purge also lists the partition it removes.
                    if (Utf8s.containsAscii(path, "tbl~") && !Utf8s.containsAscii(path, "1970-01-10")) {
                        scans.incrementAndGet();
                    }
                    return super.findFirst(path);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tbl SELECT 4, '1970-01-10T09'");
            final TableToken tableToken = engine.verifyTableName("tbl");

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                purge.drain(0);
                final int scansBeforeRetries;
                path.of(configuration.getDbRoot()).concat(tableToken).concat("1970-01-10.1").$();
                Assert.assertTrue("fixture: the version the reader pins", Files.exists(path.$()));

                try (TableReader rdr = getReader("tbl")) {
                    // The rewrite leaves the reader's version to the purge job.
                    execute("INSERT INTO tbl SELECT 5, '1970-01-10T08'");
                    purge.drain(0);
                    Assert.assertTrue(rdr.size() > 0);
                    scansBeforeRetries = scans.get();

                    // An hour pinned, in 5 s clock ticks: 5 s, then doubling to the 5 min cap.
                    for (int i = 0; i < 720; i++) {
                        currentMicros += 5_000_000L;
                        purge.run();
                    }
                    Assert.assertEquals("scans in the pinned hour", 16, scans.get() - scansBeforeRetries);
                    Assert.assertTrue("the pin keeps the version", Files.exists(path.$()));
                }

                // Drop the reader's notification, as a full queue would: the retry alone must free the version.
                final MCSequence subSeq = engine.getMessageBus().getO3PurgeDiscoverySubSeq();
                long cursor;
                while ((cursor = subSeq.next()) > -1) {
                    subSeq.done(cursor);
                }

                // The next retry after the release frees the version and ends the retries.
                currentMicros += 300_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertEquals(17, scans.get() - scansBeforeRetries);
                Assert.assertFalse("the release frees the version", Files.exists(path.$()));

                currentMicros += 300_000_000L;
                Assert.assertFalse(purge.run());
                Assert.assertEquals(17, scans.get() - scansBeforeRetries);
            }
            assertQuery("SELECT x FROM tbl ORDER BY x").noLeakCheck().expectSize().returns("x\n1\n4\n5\n");
        });
    }

    @Test
    public void testPurgeRetryIsolation() throws Exception {
        setCurrentMicros(0);
        testPurgeFailed();

        // A failed purge must not leave a timed retry in the next test.
        tearDown();
        setUp();
        setCurrentMicros(60_000_000L);
        testPurgeFailed();
    }

    @Test
    public void testPurgeRetryRecreatedTable() throws Exception {
        assertMemoryLeak(() -> {
            AtomicBoolean hasDeleteFailure = new AtomicBoolean(true);
            ff = new TestFilesFacadeImpl() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (hasDeleteFailure.get() && Utf8s.endsWithAscii(name, "1970-01-10")) {
                        return false;
                    }
                    return super.rmdir(name, lazy);
                }
            };
            setCurrentMicros(0);
            String ddl = "CREATE TABLE tbl (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY";
            execute(ddl);
            execute("INSERT INTO tbl VALUES (1, '1970-01-10'), (2, '1970-01-11')");
            TableToken oldToken = engine.verifyTableName("tbl");

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                execute("ALTER TABLE tbl DROP PARTITION LIST '1970-01-10'");
                purge.drain(0);
                hasDeleteFailure.set(false);
                engine.releaseInactive();
                execute("DROP TABLE tbl");
                execute(ddl);
                execute("INSERT INTO tbl VALUES (3, '1970-01-10'), (4, '1970-01-11')");
                TableToken newToken = engine.verifyTableName("tbl");
                Assert.assertEquals(oldToken.getDirName(), newToken.getDirName());

                // The old retry is still pending when the replacement table needs cleanup.
                hasDeleteFailure.set(true);
                execute("ALTER TABLE tbl DROP PARTITION LIST '1970-01-10'");
                purge.drain(0);
                path.of(configuration.getDbRoot()).concat(newToken).concat("1970-01-10").$();
                Assert.assertTrue(Files.exists(path.$()));

                hasDeleteFailure.set(false);
                currentMicros += 60_000_000L;
                purge.drain(0);
                Assert.assertFalse(Files.exists(path.$()));
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM tbl").noLeakCheck().expectSize().returns("x\n4\n");
        });
    }

    @Test
    public void testPurgeRetryWaitsForTableDirReplace() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0);
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken tableToken = engine.verifyTableName("tbl");
            final Lock tableDirReplaceLock = engine.getTableDirReplaceLock().writeLock();
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                try (TableReader ignore = getReader("tbl")) {
                    execute("INSERT INTO tbl SELECT 4, '1970-01-10T09'");
                    purge.drain(0);
                }
                engine.releaseInactive();
                path.of(configuration.getDbRoot()).concat(tableToken).concat("1970-01-10").$();
                Assert.assertTrue("the version the reader pinned", Files.exists(path.$()));
                // the writer's close queued the purge again: the retry is left
                dropPurgeTasks();

                currentMicros += 5_000_000L;
                Assert.assertTrue(tableDirReplaceLock.tryLock());
                try {
                    Assert.assertFalse(purge.run());
                } finally {
                    tableDirReplaceLock.unlock();
                }
                Assert.assertTrue("a replacement of a table's directory holds the retry off", Files.exists(path.$()));

                Assert.assertTrue(purge.run());
                Assert.assertFalse("the retry stays due", Files.exists(path.$()));
                currentMicros += 300_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM tbl ORDER BY x").noLeakCheck().expectSize().returns("x\n1\n4\n");
        });
    }

    @Test
    public void testPurgeRetryWithSharedId() throws Exception {
        assertMemoryLeak(() -> {
            AtomicBoolean hasDeleteFailure = new AtomicBoolean(true);
            ff = new TestFilesFacadeImpl() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (hasDeleteFailure.get() && Utf8s.endsWithAscii(name, "1970-01-10")) {
                        return false;
                    }
                    return super.rmdir(name, lazy);
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE tbl_a (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
            TableToken tokenA = engine.verifyTableName("tbl_a");
            TableModel model = new TableModel(configuration, "tbl_b", PartitionBy.DAY)
                    .col("x", ColumnType.LONG)
                    .timestamp("ts", timestampType.getTimestampType());
            TableToken tokenB = TestUtils.createTable(engine, model, tokenA.getTableId());
            Assert.assertEquals(tokenA.getTableId(), tokenB.getTableId());
            Assert.assertNotEquals(tokenA.getDirName(), tokenB.getDirName());
            execute("INSERT INTO tbl_a VALUES (1, '1970-01-10'), (2, '1970-01-11')");
            execute("INSERT INTO tbl_b VALUES (3, '1970-01-10'), (4, '1970-01-11')");

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                execute("ALTER TABLE tbl_a DROP PARTITION LIST '1970-01-10'");
                execute("ALTER TABLE tbl_b DROP PARTITION LIST '1970-01-10'");
                purge.drain(0);
                Assert.assertTrue(Files.exists(path.of(configuration.getDbRoot()).concat(tokenA).concat("1970-01-10").$()));
                Assert.assertTrue(Files.exists(path.of(configuration.getDbRoot()).concat(tokenB).concat("1970-01-10").$()));

                hasDeleteFailure.set(false);
                currentMicros += 60_000_000L;
                purge.drain(0);
                Assert.assertFalse(Files.exists(path.of(configuration.getDbRoot()).concat(tokenA).concat("1970-01-10").$()));
                Assert.assertFalse(Files.exists(path.of(configuration.getDbRoot()).concat(tokenB).concat("1970-01-10").$()));

                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM tbl_a").noLeakCheck().expectSize().returns("x\n2\n");
            assertQuery("SELECT x FROM tbl_b").noLeakCheck().expectSize().returns("x\n4\n");
        });
    }

    @Test
    public void testPurgeWaitsForTableDirReplace() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken tableToken = engine.verifyTableName("tbl");
            final Lock tableDirReplaceLock = engine.getTableDirReplaceLock().writeLock();
            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                try (TableReader ignore = getReader("tbl")) {
                    execute("INSERT INTO tbl SELECT 4, '1970-01-10T09'");
                }
                engine.releaseInactive();
                path.of(configuration.getDbRoot()).concat(tableToken).concat("1970-01-10").$();
                Assert.assertTrue("the version the reader pinned", Files.exists(path.$()));
                // the writer queued the purge at the commit and at its close: one task is left
                dropPurgeTasks();
                Assert.assertTrue(TableUtils.schedulePurgeO3Partitions(engine.getMessageBus(), tableToken, timestampType.getTimestampType(), PartitionBy.DAY));

                Assert.assertTrue(tableDirReplaceLock.tryLock());
                try {
                    Assert.assertFalse(purge.run());
                } finally {
                    tableDirReplaceLock.unlock();
                }
                Assert.assertTrue("a replacement of a table's directory holds the task off", Files.exists(path.$()));

                Assert.assertTrue(purge.run());
                Assert.assertFalse("the task stays queued", Files.exists(path.$()));
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM tbl ORDER BY x").noLeakCheck().expectSize().returns("x\n1\n4\n");
        });
    }

    @Test
    public void testReaderUsesPartition() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // OOO insert
            execute("insert into tbl select 4, '1970-01-10T09'");

            // This should lock partition 1970-01-10.1 from being deleted from the disk
            try (TableReader rdr = getReader("tbl")) {

                // in order insert
                execute("insert into tbl select 2, '1970-01-10T11'");

                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T09'");

                // This should not fail
                rdr.openPartition(0);
            }
            runPartitionPurgeJobs();

            try (Path path = new Path()) {
                path.concat(engine.getConfiguration().getDbRoot()).concat("tbl").concat("1970-01-10");
                int len = path.size();
                for (int i = 0; i < 3; i++) {
                    path.trimTo(len).put(".").put(Integer.toString(i)).concat("x.d").$();
                    Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                }
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testRenameAndDropHoldCreateLockUntilPoolsUnlocked() throws Exception {
        for (boolean isRename : new boolean[]{true, false}) {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE a (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO a VALUES (1, '1970-01-10T10')");
                execute("CREATE TABLE c (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO c VALUES (2, '1970-01-10T10')");
                engine.releaseInactive();

                final TableToken tokenA = engine.verifyTableName("a");
                final CountDownLatch pausedMidUnlock = new CountDownLatch(1);
                final CountDownLatch allowUnlockFinish = new CountDownLatch(1);
                final CountDownLatch swapFinished = new CountDownLatch(1);
                final AtomicBoolean armed = new AtomicBoolean(true);

                // Pause Session 1 inside unlockTableUnsafe(a), right after readerPool.unlock while
                // writerPool and tableMetadataPool are still locked. Because createTableLock("a") is
                // released AFTER unlockTableUnsafe(a), concurrent RENAME TABLE c TO a must wait until
                // all 4 pools of "a" are unlocked.
                engine.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_READER
                            && event == PoolListener.EV_UNLOCKED
                            && tokenA.equals(name)
                            && armed.compareAndSet(true, false)) {
                        pausedMidUnlock.countDown();
                        try {
                            Assert.assertTrue("timed out waiting to finish unlock", allowUnlockFinish.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                });

                final AtomicReference<Throwable> t1Error = new AtomicReference<>();
                final Thread t1 = new Thread(() -> {
                    try (SqlExecutionContextImpl t1Ctx = new SqlExecutionContextImpl(engine, 1)) {
                        t1Ctx.with(AllowAllSecurityContext.INSTANCE);
                        engine.execute(isRename ? "RENAME TABLE a TO b" : "DROP TABLE a", t1Ctx);
                    } catch (Throwable th) {
                        t1Error.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "ddl-mid-unlock");

                final AtomicReference<Throwable> t2Error = new AtomicReference<>();
                final Thread t2 = new Thread(() -> {
                    try (SqlExecutionContextImpl t2Ctx = new SqlExecutionContextImpl(engine, 1)) {
                        t2Ctx.with(AllowAllSecurityContext.INSTANCE);
                        engine.execute("RENAME TABLE c TO a", t2Ctx);
                        swapFinished.countDown();
                        // Immediately after RENAME TABLE c TO a succeeds, reader and writer on "a" must succeed.
                        try (TableReader rdr = engine.getReader("a")) {
                            Assert.assertEquals(1, rdr.size());
                        }
                        engine.execute("INSERT INTO a VALUES (99, '1970-01-10T11')", t2Ctx);
                    } catch (Throwable th) {
                        t2Error.set(th);
                        swapFinished.countDown();
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "concurrent-rename-into-a");

                boolean isT1Started = false;
                boolean isT2Started = false;
                try {
                    t1.start();
                    isT1Started = true;
                    Assert.assertTrue("DDL did not pause inside unlockTableUnsafe", pausedMidUnlock.await(10, TimeUnit.SECONDS));

                    t2.start();
                    isT2Started = true;
                    // Wait until RENAME TABLE c TO a has reserved "a" in tableNameRegistry and is spinning on createTableLock.
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (!isTableNameLocked("a") && System.nanoTime() < deadline) {
                        Os.pause();
                    }
                    Assert.assertTrue("RENAME TABLE c TO a did not reserve name 'a'", isTableNameLocked("a"));
                    Assert.assertFalse(
                            "RENAME TABLE c TO a must not finish while pools of old 'a' are still locked",
                            swapFinished.await(50, TimeUnit.MILLISECONDS)
                    );

                    allowUnlockFinish.countDown();
                    t1.join();
                    t2.join();
                } finally {
                    allowUnlockFinish.countDown();
                    if (isT1Started) {
                        t1.join();
                    }
                    if (isT2Started) {
                        t2.join();
                    }
                    engine.setPoolListener(null);
                }

                if (t1Error.get() != null) {
                    throw new AssertionError("t1 failed (isRename=" + isRename + ")", t1Error.get());
                }
                if (t2Error.get() != null) {
                    throw new AssertionError("t2 failed (isRename=" + isRename + ")", t2Error.get());
                }
                sqlExecutionContext.getSimpleCircuitBreaker().statefulThrowExceptionIfTripped();
                assertQuery("SELECT x FROM a ORDER BY x")
                        .noLeakCheck()
                        .expectSize()
                        .returns("x\n2\n99\n");
                engine.releaseInactive();
                execute("DROP TABLE a");
                if (isRename) {
                    assertQuery("SELECT x FROM b").noLeakCheck().expectSize().returns("x\n1\n");
                    engine.releaseInactive();
                    execute("DROP TABLE b");
                }
            });
        }
    }

    @Test
    public void testRenameTableStaleTokenUnderLockAllDoesNotHijackRecreatedTable() throws Exception {
        for (boolean isRecreated : new boolean[]{true, false}) {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES (1, '1970-01-10T10')");
                engine.releaseInactive();

                final TableToken oldToken = engine.verifyTableName("t");
                final AtomicBoolean armed = new AtomicBoolean(true);
                final AtomicReference<TableToken> newTokenRef = new AtomicReference<>();

                // SecurityContext.authorizeTableRename runs inside CairoEngine.rename right between
                // verifyTableName("t") and first-attempt lockAllAfterViewCompiles (waitedReason == null).
                final AllowAllSecurityContext racingSecurityContext = new AllowAllSecurityContext() {
                    @Override
                    public void authorizeTableRename(TableToken tableToken) {
                        if (oldToken.equals(tableToken) && armed.compareAndSet(true, false)) {
                            final AtomicReference<Throwable> racerErr = new AtomicReference<>();
                            final Thread racer = new Thread(() -> {
                                try {
                                    execute("DROP TABLE t");
                                    if (isRecreated) {
                                        execute("CREATE TABLE t (y LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY");
                                        execute("INSERT INTO t VALUES (999, '1970-01-10T10')");
                                        engine.releaseInactive();
                                        newTokenRef.set(engine.verifyTableName("t"));
                                    }
                                } catch (Throwable th) {
                                    racerErr.set(th);
                                } finally {
                                    Path.clearThreadLocals();
                                }
                            }, "racer-rename-stale");
                            racer.start();
                            try {
                                racer.join();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                            if (racerErr.get() != null) {
                                throw new AssertionError("racer failed", racerErr.get());
                            }
                        }
                    }
                };

                try (Path fromPath = new Path(); Path toPath = new Path(); MemoryMARW mem = Vm.getCMARWInstance()) {
                    engine.rename(racingSecurityContext, fromPath, mem, "t", toPath, "u");
                    Assert.fail("expected stale-token RENAME to fail (isRecreated=" + isRecreated + ")");
                } catch (TableReferenceOutOfDateException e) {
                    Assert.assertTrue("expected TableReferenceOutOfDateException only when recreated", isRecreated);
                } catch (CairoException e) {
                    Assert.assertFalse("expected tableDoesNotExist only when not recreated", isRecreated);
                    TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
                }

                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(0, engine.getBusyWriterCount());
                Assert.assertNull("u must not be created", engine.getTableTokenIfExists("u"));
                if (isRecreated) {
                    final TableToken newToken = newTokenRef.get();
                    Assert.assertNotNull(newToken);
                    Assert.assertEquals(oldToken.getDirName(), newToken.getDirName());
                    Assert.assertNotEquals(oldToken.getTableId(), newToken.getTableId());
                    Assert.assertEquals(newToken, engine.verifyTableName("t"));
                    Assert.assertTrue("createTableLock must not be leaked", engine.lockTableCreate(newToken));
                    engine.unlockTableCreate(newToken);
                    assertQuery("SELECT y FROM t")
                            .noLeakCheck()
                            .expectSize()
                            .returns("y\n999\n");
                    engine.releaseInactive();
                    execute("DROP TABLE t");
                } else {
                    Assert.assertNull(engine.getTableTokenIfExists("t"));
                    Assert.assertTrue("createTableLock must not be leaked", engine.lockTableCreate(oldToken));
                    engine.unlockTableCreate(oldToken);
                }
            });
        }
    }

    @Test
    public void testRenameTableWaitsForInFlightPurge() throws Exception {
        for (int phase = 0; phase < 3; phase++) {
            final int pausePhase = phase;
            final AtomicBoolean armHook = new AtomicBoolean();
            final AtomicBoolean purgeActive = new AtomicBoolean();
            final AtomicBoolean windowsAccessDenied = new AtomicBoolean();
            final AtomicReference<Thread> purgeThreadRef = new AtomicReference<>();
            final AtomicReference<String> tableDirName = new AtomicReference<>("");
            final CountDownLatch purgeEntered = new CountDownLatch(1);
            final CountDownLatch renameLockedPools = new CountDownLatch(1);
            final CountDownLatch renameReachedFs = new CountDownLatch(1);
            final AtomicLong trackedTxnFd = new AtomicLong(-1);

            final FilesFacade testFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    final boolean res = super.close(fd);
                    if (pausePhase == 1 && fd == trackedTxnFd.get()) {
                        trackedTxnFd.set(-1);
                        purgeActive.set(false);
                    }
                    return res;
                }

                @Override
                public int errno() {
                    if (windowsAccessDenied.compareAndSet(true, false)) {
                        return 5;
                    }
                    return super.errno();
                }

                @Override
                public long findClose(long findPtr) {
                    final long res = super.findClose(findPtr);
                    if (pausePhase == 0 && Thread.currentThread() == purgeThreadRef.get()) {
                        purgeActive.set(false);
                    }
                    return res;
                }

                @Override
                public long findFirst(LPSZ path) {
                    final long ptr = super.findFirst(path);
                    if (pausePhase == 0
                            && ptr > 0
                            && Thread.currentThread() == purgeThreadRef.get()
                            && armHook.compareAndSet(true, false)) {
                        purgeActive.set(true);
                        purgeEntered.countDown();
                        try {
                            awaitDropWaiting(renameLockedPools, renameReachedFs);
                        } catch (Throwable th) {
                            purgeActive.set(false);
                            super.findClose(ptr);
                            throw th;
                        }
                    }
                    return ptr;
                }

                @Override
                public long openRO(LPSZ name) {
                    final long fd = super.openRO(name);
                    if (pausePhase == 1
                            && fd > -1
                            && Thread.currentThread() == purgeThreadRef.get()
                            && Utf8s.endsWithAscii(name, TXN_FILE_NAME)
                            && armHook.compareAndSet(true, false)) {
                        trackedTxnFd.set(fd);
                        purgeActive.set(true);
                        purgeEntered.countDown();
                        try {
                            awaitDropWaiting(renameLockedPools, renameReachedFs);
                        } catch (Throwable th) {
                            trackedTxnFd.set(-1);
                            purgeActive.set(false);
                            super.close(fd);
                            throw th;
                        }
                    }
                    return fd;
                }

                @Override
                public int rename(LPSZ from, LPSZ to) {
                    final String dir = tableDirName.get();
                    if (Thread.currentThread() != purgeThreadRef.get() && !dir.isEmpty() && Utf8s.endsWithAscii(from, dir)) {
                        renameReachedFs.countDown();
                        if (purgeActive.get()) {
                            windowsAccessDenied.set(true);
                            return Files.FILES_RENAME_ERR_OTHER;
                        }
                    }
                    return super.rename(from, to);
                }

                @Override
                public boolean unlinkOrRemove(Path path, Log LOG) {
                    if (pausePhase == 2
                            && Thread.currentThread() == purgeThreadRef.get()
                            && Utf8s.endsWithAscii(path, "1970-01-10")
                            && armHook.compareAndSet(true, false)) {
                        purgeActive.set(true);
                        purgeEntered.countDown();
                        awaitDropWaiting(renameLockedPools, renameReachedFs);
                        try {
                            return super.unlinkOrRemove(path, LOG);
                        } finally {
                            purgeActive.set(false);
                        }
                    }
                    return super.unlinkOrRemove(path, LOG);
                }
            };

            assertMemoryLeak(testFf, () -> {
                execute("CREATE TABLE tbl AS (SELECT x, CAST('1970-01-10T10' AS " + timestampType.getTypeName() + ") ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY");
                final TableToken token = engine.verifyTableName("tbl");
                tableDirName.set(token.getDirName());

                try (TableReader rdr = getReader("tbl")) {
                    rdr.openPartition(0);
                    execute("INSERT INTO tbl SELECT 4, '1970-01-10T07'");
                }
                engine.releaseInactive();

                engine.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                    if (factoryType == PoolListener.SRC_TABLE_METADATA && event == PoolListener.EV_LOCK_SUCCESS && token.equals(name)) {
                        renameLockedPools.countDown();
                    }
                });

                final AtomicReference<Throwable> purgeError = new AtomicReference<>();
                final Thread purgeThread = new Thread(() -> {
                    try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine)) {
                        purge.drain(0);
                    } catch (Throwable th) {
                        purgeError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "purge-rename-phase-" + pausePhase);
                purgeThreadRef.set(purgeThread);

                final AtomicReference<Throwable> renameError = new AtomicReference<>();
                final Thread renameThread = new Thread(() -> {
                    try {
                        execute("RENAME TABLE tbl TO tbl_renamed");
                    } catch (Throwable th) {
                        renameError.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "rename-phase-" + pausePhase);

                boolean isPurgeStarted = false;
                boolean isRenameStarted = false;
                try {
                    armHook.set(true);
                    purgeThread.start();
                    isPurgeStarted = true;
                    Assert.assertTrue("phase=" + pausePhase + " purge did not enter hook", purgeEntered.await(10, TimeUnit.SECONDS));

                    renameThread.start();
                    isRenameStarted = true;
                    purgeThread.join();
                    renameThread.join();
                } finally {
                    renameLockedPools.countDown();
                    if (isPurgeStarted) {
                        purgeThread.join();
                    }
                    if (isRenameStarted) {
                        renameThread.join();
                    }
                    engine.setPoolListener(null);
                    purgeThreadRef.set(null);
                }

                if (purgeError.get() != null) {
                    throw new AssertionError("phase=" + pausePhase + " purge failed", purgeError.get());
                }
                if (renameError.get() != null) {
                    throw new AssertionError("phase=" + pausePhase + " RENAME TABLE failed", renameError.get());
                }
                Assert.assertNull("old table must be gone for phase=" + pausePhase, engine.getTableTokenIfExists("tbl"));
                assertQuery("SELECT x FROM tbl_renamed ORDER BY x")
                        .noLeakCheck()
                        .expectSize()
                        .returns("x\n1\n4\n");
                engine.releaseInactive();
                execute("DROP TABLE tbl_renamed");
                Assert.assertFalse(purgeActive.get());
                Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
            });
        }
    }

    @Test
    public void testRollbackWithActiveReaders() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "1970-01-09.3")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ff, () -> {
            try (Path path = new Path()) {
                execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");
                TableToken tableToken = engine.verifyTableName("tbl");

                // Open a reader to not make partition remove trivial
                try (TableReader ignored = getReader("tbl")) {
                    // In order inserts partition 1970-01-09
                    execute("insert into tbl select 4, '1970-01-09T10'");
                    execute("insert into tbl select 4, '1970-01-09T09:59'");

                    // Simulate a rolled back commit, add a directory with name 1970-01-09.2
                    try {
                        execute("insert into tbl select 4, '1970-01-09T09'");
                        Assert.fail("expected file open error");
                    } catch (CairoException e) {
                        // If the message bus does not have empty slots, error message can vary
                        if (!Chars.contains(e.getFlyweightMessage(), "could not open read-write")) {
                            TestUtils.assertContains(e.getMessage(), "failed and will be rolled back");
                        }
                    }
                    execute("insert into tbl select 4, '1970-01-09T10'");
                    // Close this reader so that the purge job is potentially able to delete the partition version '.0'
                }

                try (TableReader rdr = getReader("tbl")) {

                    // Make in order insert to bump txn number
                    execute("insert into tbl select 4, '1970-01-09T10'");

                    // OOO inserts partition 1970-01-09
                    execute("insert into tbl select 5, '1970-01-09T09'");
                    execute("insert into tbl select 5, '1970-01-09T08'");

                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-09.5").concat("x.d").$();
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    runPartitionPurgeJobs();

                    // This should not fail
                    rdr.openPartition(0);
                }
            }

            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testTableDropAfterPurgeScheduled() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // This should lock partition 1970-01-10.1 to not do delete in the writer
            try (TableReader ignored = getReader("tbl")) {
                // OOO insert
                execute("insert into tbl select 4, '1970-01-10T09'");
            }

            engine.releaseInactive();
            execute("drop table tbl");

            // The main assertion here is that job runs without exceptions
            runPartitionPurgeJobs();
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testStaleDropAndRenameDoNotBlockConcurrentCreateTable() throws Exception {
        // Verifies that non-WAL DROP and RENAME call verifyTableToken BEFORE spinning on createTableLock:
        // when concurrent CREATE TABLE holds lockTableName("t") + createTableLock("t") and enters
        // lockAllOfNewTable while stale-token DROP/RENAME holds all 4 pools of "t", verifyTableToken
        // must fail immediately and unlock the pools so CREATE TABLE succeeds without hitting spinLockTimeout.
        for (boolean isRename : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final AtomicBoolean armStaleHook = new AtomicBoolean();
                final AtomicBoolean armCreateLockHook = new AtomicBoolean();
                final AtomicBoolean armPoolListener = new AtomicBoolean();
                final AtomicBoolean isCreateStarted = new AtomicBoolean();
                final AtomicReference<TableToken> oldTokenRef = new AtomicReference<>();
                final AtomicReference<Thread> createThreadRef = new AtomicReference<>();
                final AtomicReference<Throwable> createError = new AtomicReference<>();
                final CountDownLatch createHoldsCreateLock = new CountDownLatch(1);
                final CountDownLatch allowCreateEnterLockAll = new CountDownLatch(1);

                final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();
                final Thread createThread = new Thread(() -> {
                    final CairoEngine ce = engineRef.get();
                    try (SqlExecutionContextImpl createCtx = new SqlExecutionContextImpl(ce, 1)) {
                        createCtx.with(AllowAllSecurityContext.INSTANCE);
                        ce.execute("CREATE TABLE t (y LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY", createCtx);
                        ce.execute("INSERT INTO t VALUES (999, '1970-01-10T10')", createCtx);
                    } catch (Throwable th) {
                        createError.set(th);
                        createHoldsCreateLock.countDown();
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "concurrent-create-t");
                createThreadRef.set(createThread);

                try (CairoEngine customEngine = new CairoEngine(configuration) {
                    @Override
                    public boolean lockTableCreate(TableToken tableToken) {
                        final boolean locked = super.lockTableCreate(tableToken);
                        if (locked
                                && Thread.currentThread() == createThreadRef.get()
                                && Chars.equalsIgnoreCase(tableToken.getTableName(), "t")
                                && armCreateLockHook.compareAndSet(true, false)) {
                            createHoldsCreateLock.countDown();
                            try {
                                Assert.assertTrue(
                                        "timed out waiting for stale DDL to lock pools",
                                        allowCreateEnterLockAll.await(10, TimeUnit.SECONDS)
                                );
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                        }
                        return locked;
                    }

                    @Override
                    public void verifyTableToken(TableToken tableToken) {
                        super.verifyTableToken(tableToken);
                        if (!isRename
                                && tableToken.equals(oldTokenRef.get())
                                && armStaleHook.compareAndSet(true, false)) {
                            try (Path p = new Path()) {
                                dropTableOrViewOrMatView(p, tableToken);
                            }
                            armCreateLockHook.set(true);
                            createThread.start();
                            isCreateStarted.set(true);
                            try {
                                Assert.assertTrue(
                                        "CREATE TABLE did not acquire createTableLock",
                                        createHoldsCreateLock.await(10, TimeUnit.SECONDS)
                                );
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(e);
                            }
                            armPoolListener.set(true);
                        }
                    }
                }) {
                    engineRef.set(customEngine);
                    try (SqlExecutionContextImpl setupCtx = new SqlExecutionContextImpl(customEngine, 1)) {
                        setupCtx.with(AllowAllSecurityContext.INSTANCE);
                        customEngine.execute("CREATE TABLE t (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY", setupCtx);
                        customEngine.execute("INSERT INTO t VALUES (1, '1970-01-10T10')", setupCtx);
                        customEngine.releaseInactive();

                        final TableToken oldToken = customEngine.verifyTableName("t");
                        oldTokenRef.set(oldToken);

                        customEngine.setPoolListener((factoryType, thread, name, event, segment, position) -> {
                            if (factoryType == PoolListener.SRC_READER
                                    && event == PoolListener.EV_LOCK_SUCCESS
                                    && oldToken.equals(name)
                                    && armPoolListener.compareAndSet(true, false)) {
                                // Stale DROP/RENAME now holds all 4 pools of "t"; release CREATE TABLE into lockAllOfNewTable.
                                allowCreateEnterLockAll.countDown();
                            }
                        });

                        try {
                            armStaleHook.set(true);
                            if (isRename) {
                                final AllowAllSecurityContext racingSecCtx = new AllowAllSecurityContext() {
                                    @Override
                                    public void authorizeTableRename(TableToken tableToken) {
                                        if (oldToken.equals(tableToken) && armStaleHook.compareAndSet(true, false)) {
                                            try (Path p = new Path()) {
                                                customEngine.dropTableOrViewOrMatView(p, tableToken);
                                            }
                                            armCreateLockHook.set(true);
                                            createThread.start();
                                            isCreateStarted.set(true);
                                            try {
                                                Assert.assertTrue(
                                                        "CREATE TABLE did not acquire createTableLock",
                                                        createHoldsCreateLock.await(10, TimeUnit.SECONDS)
                                                );
                                            } catch (InterruptedException e) {
                                                Thread.currentThread().interrupt();
                                                throw new AssertionError(e);
                                            }
                                            armPoolListener.set(true);
                                        }
                                    }
                                };
                                try (Path fromPath = new Path(); Path toPath = new Path(); MemoryMARW mem = Vm.getCMARWInstance()) {
                                    customEngine.rename(racingSecCtx, fromPath, mem, "t", toPath, "u");
                                    Assert.fail("expected stale RENAME to fail with tableDoesNotExist");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
                                }
                            } else {
                                try (Path path = new Path()) {
                                    customEngine.dropTableOrViewOrMatView(path, oldToken);
                                    Assert.fail("expected stale DROP to fail with tableDoesNotExist");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "table does not exist");
                                }
                            }
                            Assert.assertTrue("CREATE TABLE thread must have started", isCreateStarted.get());
                            createThread.join();
                        } finally {
                            allowCreateEnterLockAll.countDown();
                            if (isCreateStarted.get()) {
                                createThread.join();
                            }
                            customEngine.setPoolListener(null);
                        }

                        if (createError.get() != null) {
                            throw new AssertionError("CREATE TABLE failed (isRename=" + isRename + ")", createError.get());
                        }
                        assertQuery("SELECT y FROM t")
                                .withEngine(customEngine)
                                .withContext(setupCtx)
                                .noLeakCheck()
                                .expectSize()
                                .returns("y\n999\n");
                        customEngine.releaseInactive();
                        customEngine.execute("DROP TABLE t", setupCtx);
                    }
                }
            });
        }
    }

    @Test
    public void testTableRecreatedInBeforePartitionDirDelete() throws Exception {
        AtomicBoolean dropTable = new AtomicBoolean();
        AtomicBoolean recreateStarted = new AtomicBoolean();
        AtomicReference<Throwable> recreateError = new AtomicReference<>();
        Thread recreateTable = new Thread(() -> {
            try (SqlExecutionContextImpl recreateCtx = new SqlExecutionContextImpl(engine, 1)) {
                recreateCtx.with(AllowAllSecurityContext.INSTANCE);
                engine.execute("drop table tbl", recreateCtx);
                engine.execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY", recreateCtx);
            } catch (Throwable e) {
                recreateError.set(e);
                LOG.info().$("Failed to recreate table: ").$(e).$();
            } finally {
                Path.clearThreadLocals();
            }
        });

        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                if (dropTable.get() && Utf8s.endsWithAscii(path, "1970-01-10")) {
                    dropTable.set(false);
                    recreateStarted.set(true);
                    recreateTable.start();
                    Os.sleep(50);
                }
                int checkedType = isSoftLink(path.$()) ? Files.DT_LNK : Files.DT_UNKNOWN;
                return unlinkOrRemove(path, checkedType, LOG);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // This should lock partition 1970-01-10.1 to not do delete in the writer
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);

                // ooo insert
                execute("insert into tbl select 4, '1970-01-10T07'");
            }

            try {
                dropTable.set(true);
                purgeJob.drain(0);
            } finally {
                if (recreateStarted.get()) {
                    recreateTable.join();
                }
            }
            Assert.assertTrue("recreate hook did not fire", recreateStarted.get());
            if (recreateError.get() != null) {
                throw new AssertionError("recreate thread failed", recreateError.get());
            }

            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testTableRecreatedViaRenameInBeforePartitionDirDelete() throws Exception {
        AtomicBoolean dropTable = new AtomicBoolean();
        AtomicBoolean recreateStarted = new AtomicBoolean();
        AtomicReference<Throwable> recreateError = new AtomicReference<>();
        Thread recreateTable = new Thread(() -> {
            try (SqlExecutionContextImpl recreateCtx = new SqlExecutionContextImpl(engine, 1)) {
                recreateCtx.with(AllowAllSecurityContext.INSTANCE);
                engine.execute("drop table tbl", recreateCtx);
                engine.execute("create table tbl1 as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY", recreateCtx);
                engine.execute("rename table tbl1 to tbl", recreateCtx);
            } catch (Throwable e) {
                recreateError.set(e);
                LOG.info().$("Failed to recreate table: ").$(e).$();
            } finally {
                Path.clearThreadLocals();
            }
        });

        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean unlinkOrRemove(Path path, Log LOG) {
                if (dropTable.get() && Utf8s.endsWithAscii(path, "1970-01-10")) {
                    dropTable.set(false);
                    recreateStarted.set(true);
                    recreateTable.start();
                    Os.sleep(50);
                }
                int checkedType = isSoftLink(path.$()) ? Files.DT_LNK : Files.DT_UNKNOWN;
                return unlinkOrRemove(path, checkedType, LOG);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            // This should lock partition 1970-01-10.1 to not do delete in the writer
            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);

                // ooo insert
                execute("insert into tbl select 4, '1970-01-10T07'");
            }

            try {
                dropTable.set(true);
                purgeJob.drain(0);
            } finally {
                dropTable.set(false);
                if (recreateStarted.get()) {
                    recreateTable.join();
                }
            }
            Assert.assertTrue("recreate hook did not fire", recreateStarted.get());
            if (recreateError.get() != null) {
                throw new AssertionError("recreate thread failed", recreateError.get());
            }

            try (TableReader rdr = getReader("tbl")) {
                rdr.openPartition(0);
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testTableWriterDeletePartitionWhenNoReadersOpen() throws Exception {
        String tableName = "tbl";

        assertMemoryLeak(() -> {
            execute("create table " + tableName + " as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            execute("insert into " + tableName +
                    " select 2, '1970-01-11T09' from long_sequence(1) " +
                    "union all " +
                    " select 2, '1970-01-12T09' from long_sequence(1) " +
                    "union all " +
                    " select 2, '1970-01-11T08' from long_sequence(1) " +
                    "union all " +
                    " select 2, '1970-01-10T09' from long_sequence(1) " +
                    "union all " +
                    "select 1, '1970-01-09T09'  from long_sequence(1)");

            try (Path path = new Path()) {
                TableToken tableToken = engine.verifyTableName(tableName);
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10.0").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10.1").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-11").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-11.0").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-11.1").concat("x.d").$();
                Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testTheOnlyPartitionDeletedAsyncAfterDroppedBySql() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                execute("create table tbl as (select x, timestamp_sequence('1970-01-09T22', 60*60*1000000L)::" + timestampType.getTypeName() + " ts" +
                        " from long_sequence(10)) " +
                        " timestamp(ts) partition by HOUR");

                // Remove middle partition
                TableToken tableToken = engine.verifyTableName("tbl");
                try (TableReader rdr = getReader("tbl")) {
                    try (TableReader rdr2 = getReader("tbl")) {
                        execute("alter table tbl drop partition list '1970-01-10T00'", sqlExecutionContext);
                        runPartitionPurgeJobs();

                        // This should not fail
                        rdr2.openPartition(0);
                    }
                    runPartitionPurgeJobs();

                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T00").concat("x.d").$();
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    // This should not fail
                    rdr.openPartition(0);
                }
                runPartitionPurgeJobs();

                // Remove last partition
                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T00").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));

                try (TableReader rdr = getReader("tbl")) {
                    try (TableReader rdr2 = getReader("tbl")) {
                        execute("alter table tbl drop partition list '1970-01-10T07'", sqlExecutionContext);
                        runPartitionPurgeJobs();

                        // This should not fail
                        rdr2.openPartition(0);
                    }
                    runPartitionPurgeJobs();

                    path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T07").concat("x.d").$();
                    Assert.assertTrue(Utf8s.toString(path), Files.exists(path.$()));

                    // This should not fail
                    rdr.openPartition(0);
                }
                runPartitionPurgeJobs();

                path.of(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10T07").concat("x.d").$();
                Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    @Test
    public void testWalTableRenamedOrDroppedMidPurgeAbortsPartitionDelete() throws Exception {
        // Case A: WAL table renamed mid-scan before purgePartition -> aborts and retries under new name.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            final AtomicBoolean armed = new AtomicBoolean();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    final long ptr = super.findFirst(path);
                    if (ptr > 0 && Utf8s.containsAscii(path, "wal_mid_ren~") && armed.compareAndSet(true, false)) {
                        try {
                            execute("RENAME TABLE wal_mid_ren TO wal_mid_ren2");
                        } catch (Throwable th) {
                            super.findClose(ptr);
                            throw new AssertionError(th);
                        }
                    }
                    return ptr;
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE wal_mid_ren (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_mid_ren VALUES (1, '1970-01-10T10'), (2, '1970-01-11T10')");
            drainWalQueue();
            TableToken token = engine.verifyTableName("wal_mid_ren");
            try (TableReader rdr = getReader("wal_mid_ren")) {
                rdr.openPartition(0);
                execute("ALTER TABLE wal_mid_ren DROP PARTITION LIST '1970-01-10'");
                drainWalQueue();
            }
            engine.releaseInactive();

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(token).concat("1970-01-10").$();
                Assert.assertTrue(Files.exists(path.$()));

                armed.set(true);
                Assert.assertTrue(purge.run());
                Assert.assertTrue("aborted pass must leave partition for retry", Files.exists(path.$()));

                // Discard duplicate ring-queue notification from reader close so only retryQueue purges it.
                discardQueuedPurgeTasks();

                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                Assert.assertFalse("retry must purge partition under new token", Files.exists(path.$()));

                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            assertQuery("SELECT x FROM wal_mid_ren2 ORDER BY x").noLeakCheck().expectSize().returns("x\n2\n");
            execute("DROP TABLE wal_mid_ren2");
            drainWalQueue();
        });

        // Case B: WAL table dropped mid-scan before purgePartition -> aborts without deleting, retry clears.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            final AtomicBoolean armed = new AtomicBoolean();
            ff = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    final long ptr = super.findFirst(path);
                    if (ptr > 0 && Utf8s.containsAscii(path, "wal_mid_drop~") && armed.compareAndSet(true, false)) {
                        try {
                            execute("DROP TABLE wal_mid_drop");
                        } catch (Throwable th) {
                            super.findClose(ptr);
                            throw new AssertionError(th);
                        }
                    }
                    return ptr;
                }
            };
            setCurrentMicros(0);
            execute("CREATE TABLE wal_mid_drop (x LONG, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wal_mid_drop VALUES (1, '1970-01-10T10'), (2, '1970-01-11T10')");
            drainWalQueue();
            TableToken token = engine.verifyTableName("wal_mid_drop");
            try (TableReader rdr = getReader("wal_mid_drop")) {
                rdr.openPartition(0);
                execute("ALTER TABLE wal_mid_drop DROP PARTITION LIST '1970-01-10'");
                drainWalQueue();
            }
            engine.releaseInactive();

            try (O3PartitionPurgeJob purge = new O3PartitionPurgeJob(engine); Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(token).concat("1970-01-10").$();
                Assert.assertTrue(Files.exists(path.$()));

                armed.set(true);
                purge.drain(0);
                Assert.assertTrue("aborted pass must not delete partition of dropped WAL table", Files.exists(path.$()));

                currentMicros += 60_000_000L;
                Assert.assertTrue(purge.run());
                currentMicros += 60_000_000L;
                Assert.assertFalse(purge.run());
            }
            drainWalQueue();
        });
    }

    private static void awaitDropWaiting(CountDownLatch ddlLockedPools, CountDownLatch ddlReachedFs) {
        try {
            Assert.assertTrue("DDL did not acquire table pools", ddlLockedPools.await(10, TimeUnit.SECONDS));
            Assert.assertFalse("DDL entered filesystem operation while purge was still active", ddlReachedFs.await(50, TimeUnit.MILLISECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void checkOnDisk(StringSink failures, String context, TableToken tt, ObjList<String> dirs, boolean expected) {
        for (int i = 0, n = dirs.size(); i < n; i++) {
            if (java.nio.file.Files.exists(java.nio.file.Path.of(configuration.getDbRoot(), tt.getDirName(), dirs.getQuick(i))) != expected) {
                failures.put(context).put(": ").put(dirs.getQuick(i)).put(expected ? " is gone" : " is still on disk").put('\n');
            }
        }
    }

    private static void dropPurgeTasks() {
        final MCSequence subSeq = engine.getMessageBus().getO3PurgeDiscoverySubSeq();
        long cursor;
        while ((cursor = subSeq.next()) > -1) {
            subSeq.done(cursor);
        }
    }

    // The partition directories on disk now whose names sort before the given partition.
    private static ObjList<String> partitionDirsBefore(TableToken tt, String partitionName) throws Exception {
        final ObjList<String> dirs = new ObjList<>();
        try (java.util.stream.Stream<java.nio.file.Path> s = java.nio.file.Files.list(java.nio.file.Path.of(configuration.getDbRoot(), tt.getDirName()))) {
            s.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("20") && n.compareTo(partitionName) < 0).forEach(dirs::add);
        }
        return dirs;
    }

    private static void testPartitionExist(Path path, int len, boolean... existence) {
        for (int i = 0, n = existence.length; i < n; i++) {
            path.trimTo(len).put(".").put(Integer.toString(i + 1)).concat("x.d").$();
            Assert.assertEquals(Utf8s.toString(path), existence[i], Files.exists(path.$()));
        }
    }

    // The 2024-01-01 directories on disk now.
    private static ObjList<String> versionDirs(TableToken tt) throws Exception {
        final ObjList<String> dirs = new ObjList<>();
        try (java.util.stream.Stream<java.nio.file.Path> s = java.nio.file.Files.list(java.nio.file.Path.of(configuration.getDbRoot(), tt.getDirName()))) {
            s.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("2024-01-01")).forEach(dirs::add);
        }
        Assert.assertTrue(dirs.size() > 0);
        return dirs;
    }

    // Three days in two batches, so the table has two save points that both name 2024-01-01.
    private TableToken createAdaptiveDays(String table, boolean ttl) throws Exception {
        execute("CREATE TABLE " + table + " (ts " + timestampType.getTypeName() + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY"
                + (ttl ? " TTL 2 DAYS" : "") + " WAL");
        execute("INSERT INTO " + table + " VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-01T02:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2), ('2024-01-03T00:00:00.000000Z', 3)");
        drainWalQueue();
        execute("INSERT INTO " + table + " VALUES ('2024-01-03T01:00:00.000000Z', 3)");
        drainWalQueue();
        return engine.verifyTableName(table);
    }

    private void discardQueuedPurgeTasks() {
        final MCSequence subSeq = engine.getMessageBus().getO3PurgeDiscoverySubSeq();
        long cursor;
        while ((cursor = subSeq.next()) > -1) {
            subSeq.done(cursor);
        }
    }

    private boolean isTableNameLocked(CharSequence tableName) {
        final TableToken token = engine.getTableNameRegistry().getTableToken(tableName);
        return token != null && TableNameRegistry.isLocked(token);
    }

    private void runPartitionPurgeJobs() {
        // when the reader is returned to pool, it remains in open state
        // holding files such that purge fails with access violation
        engine.releaseInactive();
        purgeJob.drain(0);
    }

    private void testManyReadersOpenClosedDense(int start, int increment, int iterations) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");

            TableReader[] readers = new TableReader[iterations];
            try {
                for (int i = 0; i < iterations; i++) {
                    TableReader rdr = getReader("tbl");
                    readers[i] = rdr;

                    // OOO insert
                    execute("insert into tbl select 4, '1970-01-10T09'");

                    runPartitionPurgeJobs();
                }

                // Unwind readers one by one old to new
                for (int i = start; i >= 0 && i < iterations; i += increment) {
                    TableReader reader = readers[i];

                    reader.openPartition(0);
                    reader.close();
                    readers[i] = null;

                    runPartitionPurgeJobs();
                }

                try (Path path = new Path()) {
                    TableToken tableToken = engine.verifyTableName("tbl");
                    path.concat(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10");
                    int len = path.size();

                    Assert.assertFalse(Utf8s.toString(path.concat("x.d")), Files.exists(path.$()));
                    for (int i = 0; i < iterations; i++) {
                        path.trimTo(len).put(".").put(Integer.toString(i)).concat("x.d").$();
                        Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                    }

                    path.trimTo(len).put(".").put(Integer.toString(iterations)).concat("x.d").$();
                    Assert.assertTrue(Files.exists(path.$()));
                }
            } finally {
                Misc.free(readers);
            }
            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }

    private void testManyReadersOpenClosedSparse(int start, int increment, int iterations) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tbl as (select x, cast('1970-01-10T10' as " + timestampType.getTypeName() + ") ts from long_sequence(1)) timestamp(ts) partition by DAY");
            TableReader[] readers = new TableReader[2 * iterations];

            try {
                for (int i = 0; i < iterations; i++) {
                    TableReader rdr = getReader("tbl");
                    readers[2 * i] = rdr;

                    // in order insert
                    execute("insert into tbl select 2, '1970-01-10T11'");

                    runPartitionPurgeJobs();

                    TableReader rdr2 = getReader("tbl");
                    readers[2 * i + 1] = rdr2;
                    // OOO insert
                    execute("insert into tbl select 4, '1970-01-10T09'");

                    runPartitionPurgeJobs();
                }

                // Unwind readers one by in set order
                for (int i = start; i >= 0 && i < iterations; i += increment) {
                    TableReader reader = readers[2 * i];
                    reader.openPartition(0);
                    reader.close();
                    readers[2 * i] = null;

                    runPartitionPurgeJobs();

                    reader = readers[2 * i + 1];
                    reader.openPartition(0);
                    reader.close();
                    readers[2 * i + 1] = null;

                    runPartitionPurgeJobs();
                }

                try (Path path = new Path()) {
                    TableToken tableToken = engine.verifyTableName("tbl");
                    path.concat(engine.getConfiguration().getDbRoot()).concat(tableToken).concat("1970-01-10");
                    int len = path.size();

                    Assert.assertFalse(Utf8s.toString(path.concat("x.d")), Files.exists(path.$()));
                    for (int i = 0; i < 2 * iterations; i++) {
                        path.trimTo(len).put(".").put(Integer.toString(i)).concat("x.d").$();
                        Assert.assertFalse(Utf8s.toString(path), Files.exists(path.$()));
                    }

                    path.trimTo(len).put(".").put(Integer.toString(2 * iterations)).concat("x.d").$();
                    Assert.assertTrue(Files.exists(path.$()));
                }
            } finally {
                Misc.free(readers);
            }

            Assert.assertEquals("0 partition purge errors expected", 0, engine.getPartitionOverwriteControl().getErrorCount());
        });
    }
}
