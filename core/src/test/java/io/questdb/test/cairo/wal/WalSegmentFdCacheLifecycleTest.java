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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.WalDataCursor;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalReader;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SequencerMetadata;
import io.questdb.cairo.wal.seq.TableTransactionLogV2;
import io.questdb.cairo.wal.seq.TableWriterPressureControlImpl;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.Job;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.ObjHashSet;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.wal.WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE;

/**
 * Verifies WAL segment file descriptor cache lifecycle invariants across skip, empty replace-range,
 * trailing non-data transactions, apply exits, schema changes, block failures, and dynamic
 * {@link CairoConfiguration#getBypassWalFdCache()} transitions.
 */
public class WalSegmentFdCacheLifecycleTest extends AbstractCairoTest {

    @Test
    public void testApplyExitAndGoPassiveCloseCachedWalFds() throws Exception {
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final LongHashSet openSegFds = new LongHashSet();
        final FilesFacade ff = trackingColumnFds(seg10, openSegFds);

        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 30);
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);

        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            try (WalWriter wal = engine.getWalWriter(token)) {
                appendLongRow(wal, "2024-01-01T01:00:00.000000Z", 1);
                wal.commit();
                appendLongRow(wal, "2024-01-01T02:00:00.000000Z", 2);
                wal.commit();
                appendLongRow(wal, "2024-01-01T03:00:00.000000Z", 3);
                wal.commit();
            }

            // 1. ApplyWal2TableJob mid-segment exit: with table time quota == 0 and block size == 1,
            // applyWalDirect applies only txn 1 and exits while txns 2 and 3 remain pending in wal1/0.
            // The apply loop's finally block must close cached wal1/0 FDs immediately.
            try (ApplyWal2TableJob applyJob = new ApplyWal2TableJob(engine, 0)) {
                applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                Assert.assertTrue(
                        "expected partial apply due to zero time quota",
                        engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn() < 3
                );
                synchronized (openSegFds) {
                    Assert.assertEquals("wal1/0 FDs must close when apply pass exits mid-segment", 0, openSegFds.size());
                }
            }

            // 2. TableWriter.goPassive() direct teeth: drive txn 2 directly on TableWriter while txn 3
            // stays pending in wal1/0 so wal1/0 FDs are genuinely cached in walFdCache before goPassive().
            try (
                    TableWriter writer = getWriter(token);
                    TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, writer.getAppliedSeqTxn());
                    Path walPath = new Path()
            ) {
                writer.readWalTxnDetails(cursor);
                final long nextTxn = writer.getAppliedSeqTxn() + 1;
                Assert.assertFalse("next txn must not be last segment usage", writer.getWalTnxDetails().isLastSegmentUsage(nextTxn));
                walPath.of(configuration.getDbRoot()).concat(token).concat("wal1").concat("0");
                writer.commitWalInsertTransactions(walPath, nextTxn, new TableWriterPressureControlImpl(configuration), 0);
                synchronized (openSegFds) {
                    Assert.assertTrue("wal1/0 FDs must be cached before goPassive()", openSegFds.size() > 0);
                }
                writer.goPassive();
                synchronized (openSegFds) {
                    Assert.assertEquals("goPassive() must flush cached wal1/0 FDs", 0, openSegFds.size());
                }
            }

            // Finish remaining transactions and verify exact content.
            setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, -1);
            drainWalQueue();
            assertQuery("SELECT * FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T01:00:00.000000Z\t1
                            2024-01-01T02:00:00.000000Z\t2
                            2024-01-01T03:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testDataFollowedByNonDataInSameSegmentEvictsFds() throws Exception {
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final String seg20 = "wal2" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final LongHashSet openSeg10Fds = new LongHashSet();
        final AtomicInteger seg10Opens = new AtomicInteger();
        final AtomicInteger seg10OpenWhenSeg20Opens = new AtomicInteger(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openSeg10Fds) {
                    openSeg10Fds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && isColumnDataFile(name)) {
                    if (Utf8s.containsAscii(name, seg10)) {
                        seg10Opens.incrementAndGet();
                        synchronized (openSeg10Fds) {
                            openSeg10Fds.add(fd);
                        }
                    } else if (Utf8s.containsAscii(name, seg20) && seg10Opens.get() > 0) {
                        synchronized (openSeg10Fds) {
                            seg10OpenWhenSeg20Opens.compareAndSet(-1, openSeg10Fds.size());
                        }
                    }
                }
                return fd;
            }
        };

        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 30);
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            // Txn 1: DATA commit in wal1/0. Close wal1 so UPDATE reuses slot-0 wal1 and appends to wal1/0.
            try (WalWriter wal1 = engine.getWalWriter(token)) {
                Assert.assertEquals(1, wal1.getWalId());
                appendLongRow(wal1, "2024-01-01T01:00:00.000000Z", 10);
                wal1.commit();
            }
            // Txn 2: UPDATE reuses idle wal1 and appends a non-DATA SQL event to the same wal1/0 segment.
            execute("UPDATE t SET v = 11");

            // Txn 3: subsequent DATA commit in wal2/0 applied in the same batch (hold slot-0 wal1 so wal2 gets walId=2).
            try (WalWriter wal1Holder = engine.getWalWriter(token); WalWriter wal2 = engine.getWalWriter(token)) {
                Assert.assertEquals(1, wal1Holder.getWalId());
                Assert.assertEquals(2, wal2.getWalId());
                appendLongRow(wal2, "2024-01-01T02:00:00.000000Z", 20);
                wal2.commit();
            }

            drainWalQueue();

            // wal1/0's DATA commit is the last DATA usage of wal1/0 despite the trailing UPDATE in wal1/0.
            // TableWriter must open wal1/0 column files for Txn 1 and close them before wal2/0 opens.
            Assert.assertTrue("wal1/0 column files must open for Txn 1", seg10Opens.get() > 0);
            Assert.assertEquals("wal1/0 FDs must be evicted before wal2/0 opens", 0, seg10OpenWhenSeg20Opens.get());
            synchronized (openSeg10Fds) {
                Assert.assertEquals(0, openSeg10Fds.size());
            }
            assertQuery("SELECT * FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T01:00:00.000000Z\t11
                            2024-01-01T02:00:00.000000Z\t20
                            """);
        });
    }

    @Test
    public void testDynamicBypassWalFdCacheFlipFlushesCacheAndBypassesFdCache() throws Exception {
        final AtomicBoolean bypass = new AtomicBoolean(false);
        final AtomicInteger cachedOpens = new AtomicInteger();
        final AtomicInteger noCacheOpens = new AtomicInteger();
        final LongHashSet openWalColumnFds = new LongHashSet();

        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openWalColumnFds) {
                    openWalColumnFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && isTrackedWalFile(name)) {
                    cachedOpens.incrementAndGet();
                    if (isColumnDataFile(name)) {
                        synchronized (openWalColumnFds) {
                            openWalColumnFds.add(fd);
                        }
                    }
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd != -1 && isTrackedWalFile(name)) {
                    noCacheOpens.incrementAndGet();
                    if (isColumnDataFile(name)) {
                        synchronized (openWalColumnFds) {
                            openWalColumnFds.add(fd);
                        }
                    }
                }
                return fd;
            }

            private boolean isTrackedWalFile(LPSZ name) {
                return Utf8s.containsAscii(name, "dyn_tbl")
                        && (Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.WAL_NAME_BASE)
                        || Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.SEQ_DIR));
            }
        };

        assertMemoryLeak(countingFf, () -> {
            final String dynRoot = temp.newFolder("dyn_bypass_root").getAbsolutePath();
            final CairoConfiguration dynamicConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return dynRoot;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return countingFf;
                }

                @Override
                public int getWalMaxSegmentFileDescriptorsCache() {
                    return bypass.get() ? 0 : 30;
                }
            };

            try (CairoEngine dynEngine = new CairoEngine(dynamicConfig)) {
                dynEngine.execute("CREATE TABLE dyn_tbl (ts TIMESTAMP, v LONG, s STRING, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = dynEngine.verifyTableName("dyn_tbl");

                // Seed and apply one clean-band symbol so a fresh WAL writer hardlinks sym.{o,c,k,v} into wal2/.
                try (WalWriter seedWal = dynEngine.getWalWriter(token)) {
                    final TableWriter.Row row = seedWal.newRow(MicrosTimestampDriver.floor("2024-01-01T00:00:00.000000Z"));
                    row.putLong(1, -1);
                    row.putStr(2, "seed");
                    row.putSym(3, "clean_sym_0");
                    row.append();
                    seedWal.commit();
                }
                try (ApplyWal2TableJob seedApply = new ApplyWal2TableJob(dynEngine, 0)) {
                    seedApply.applyWalDirect(token, Job.RUNNING_STATUS);
                }
                dynEngine.releaseAllWalWriters();

                // Commit 4 transactions into wal2/0 (referencing clean_sym_0) to reuse live readers across bypass flips.
                try (WalWriter wal = dynEngine.getWalWriter(token)) {
                    for (int i = 0; i < 4; i++) {
                        final TableWriter.Row row = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T00:00:01.000000Z") + i * 1_000_000L);
                        row.putLong(1, i);
                        row.putStr(2, "v" + i);
                        row.putSym(3, i == 0 ? "clean_sym_0" : "sym_" + i);
                        row.append();
                        wal.commit();
                    }
                }

                // Create an unapplied table + mat view so wal_tables() and mat-view boot exercise SEQ_DIR/_txnlog opens.
                dynEngine.execute("CREATE TABLE dyn_tbl_uninit (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                dynEngine.execute("INSERT INTO dyn_tbl_uninit VALUES ('2024-01-01T00:00:00.000000Z', 1)");
                dynEngine.execute(
                        "CREATE MATERIALIZED VIEW dyn_tbl_mv AS ("
                                + "SELECT ts, sum(v) s FROM dyn_tbl_uninit SAMPLE BY 1h"
                                + ") PARTITION BY DAY"
                );
                final DirectString symView = new DirectString();

                // 1. Long-lived WalEventReader, WalReader (incl. clean-band symbol map), SequencerMetadata,
                // TableTransactionLogV2, TableSequencerAPI, and wal_tables().
                try (
                        Path path = new Path();
                        WalEventReader eventReader = new WalEventReader(dynamicConfig);
                        WalReader walReader = new WalReader(dynamicConfig);
                        SequencerMetadata seqMeta = new SequencerMetadata(dynamicConfig, true);
                        TableTransactionLogV2 txLogV2 = new TableTransactionLogV2(dynamicConfig, 2, DefaultWalDirectoryPolicy.INSTANCE)
                ) {
                    // Prepare TableTransactionLogV2 with 4 txns across 2 parts (part size == 2).
                    path.of(dynamicConfig.getDbRoot()).concat("dyn_tbl_v2_log").concat(WalUtils.SEQ_DIR);
                    Assert.assertEquals(0, countingFf.mkdirs(path.slash(), dynamicConfig.getMkDirMode()));
                    path.trimTo(path.size() - 1);
                    txLogV2.create(path, 0);
                    txLogV2.open(path);
                    for (int i = 0; i < 4; i++) {
                        txLogV2.addEntry(0, 1, 0, i, 1000L + i, -1, -1, -1);
                    }

                    // Phase A: bypass == false -> all opens use openRO (cached).
                    bypass.set(false);
                    Assert.assertFalse(dynamicConfig.getBypassWalFdCache());
                    cachedOpens.set(0);
                    noCacheOpens.set(0);

                    path.of(dynamicConfig.getDbRoot()).concat(token).concat("wal2").concat("0");
                    final WalEventCursor c1 = eventReader.of(path, 0);
                    Assert.assertEquals(0, c1.getDataInfo().getStartRowID());
                    eventReader.close();

                    walReader.of(token, "wal2", 0, 4);
                    final WalDataCursor dc1 = walReader.getDataCursor();
                    Assert.assertTrue(dc1.hasNext());
                    Assert.assertEquals("clean_sym_0", walReader.getSymbolValue(3, 0, symView).toString());
                    walReader.close();

                    path.of(dynamicConfig.getDbRoot()).concat(token).concat(WalUtils.SEQ_DIR);
                    seqMeta.openTableSequencerMetadata(path, path.size(), token);
                    seqMeta.close();

                    // Exercise TableSequencerAPI.readCertifiedLastTxn (requires sequencer to be closed in pool).
                    dynEngine.getTableSequencerAPI().releaseInactive();
                    final ObjHashSet<TableToken> bucket = new ObjHashSet<>();
                    dynEngine.getTableSequencerAPI().forAllWalTables(bucket, false, (id, tt, lastTxn) -> {
                    });

                    Assert.assertTrue("cached phase must open via openRO", cachedOpens.get() > 0);
                    Assert.assertEquals("cached phase must not use openRONoCache", 0, noCacheOpens.get());

                    // Populate TableTransactionLogV2's thread-local cursor under bypass == false.
                    path.of(dynamicConfig.getDbRoot()).concat("dyn_tbl_v2_log").concat(WalUtils.SEQ_DIR);
                    cachedOpens.set(0);
                    noCacheOpens.set(0);
                    try (TransactionLogCursor v2Cursor = txLogV2.getCursor(0, path)) {
                        int count = 0;
                        while (v2Cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(4, count);
                    }
                    Assert.assertEquals("cached V2 log cursor must open header and 2 parts via openRO", 3, cachedOpens.get());
                    Assert.assertEquals("cached V2 log cursor must not use openRONoCache", 0, noCacheOpens.get());

                    // Phase B: flip to bypass == true on the SAME live objects.
                    bypass.set(true);
                    Assert.assertTrue(dynamicConfig.getBypassWalFdCache());
                    cachedOpens.set(0);
                    noCacheOpens.set(0);

                    path.of(dynamicConfig.getDbRoot()).concat(token).concat("wal2").concat("0");
                    final WalEventCursor c2 = eventReader.of(path, 0);
                    Assert.assertEquals(0, c2.getDataInfo().getStartRowID());
                    eventReader.close();

                    walReader.of(token, "wal2", 0, 4);
                    final WalDataCursor dc2 = walReader.getDataCursor();
                    Assert.assertTrue(dc2.hasNext());
                    Assert.assertEquals("clean_sym_0", walReader.getSymbolValue(3, 0, symView).toString());
                    walReader.close();

                    path.of(dynamicConfig.getDbRoot()).concat(token).concat(WalUtils.SEQ_DIR);
                    seqMeta.openTableSequencerMetadata(path, path.size(), token);
                    seqMeta.close();

                    dynEngine.getTableSequencerAPI().releaseInactive();
                    bucket.clear();
                    dynEngine.getTableSequencerAPI().forAllWalTables(bucket, false, (id, tt, lastTxn) -> {
                    });
                    // Exercise WalTableListFunctionFactory (wal_tables()) on uninitialized tables under bypass == true.
                    try (SqlExecutionContext dynCtx = TestUtils.createSqlExecutionCtx(dynEngine)) {
                        assertQuery("SELECT count() >= 3 FROM wal_tables()")
                                .withEngine(dynEngine)
                                .withContext(dynCtx)
                                .expectSize()
                                .noRandomAccess()
                                .noLeakCheck()
                                .returns("column\ntrue\n");
                    }
                    Assert.assertEquals("bypass readers must not use openRO", 0, cachedOpens.get());
                    Assert.assertTrue("bypass readers must open via openRONoCache", noCacheOpens.get() > 0);

                    // Reuse the pooled TableTransactionLogV2 cursor under bypass == true (hits cursor.of(...)).
                    path.of(dynamicConfig.getDbRoot()).concat("dyn_tbl_v2_log").concat(WalUtils.SEQ_DIR);
                    cachedOpens.set(0);
                    noCacheOpens.set(0);
                    try (TransactionLogCursor v2Cursor = txLogV2.getCursor(0, path)) {
                        int count = 0;
                        while (v2Cursor.hasNext()) {
                            count++;
                        }
                        Assert.assertEquals(4, count);
                    }
                    Assert.assertEquals("bypass V2 log cursor must not use openRO", 0, cachedOpens.get());
                    Assert.assertEquals("bypass V2 log cursor must open header and 2 parts via openRONoCache", 3, noCacheOpens.get());

                    // Mid-cursor bypass transition: open header and part 0 under bypass == false, flip bypass to true,
                    // then advance into part 1 and verify openPart() switches to openRONoCache dynamically.
                    bypass.set(false);
                    cachedOpens.set(0);
                    noCacheOpens.set(0);
                    try (TransactionLogCursor v2Cursor = txLogV2.getCursor(0, path)) {
                        Assert.assertEquals("mid-cursor header must open via openRO", 1, cachedOpens.get());
                        Assert.assertEquals(0, noCacheOpens.get());
                        Assert.assertTrue(v2Cursor.hasNext());
                        Assert.assertTrue(v2Cursor.hasNext());
                        Assert.assertEquals("mid-cursor part 0 must open via openRO", 2, cachedOpens.get());
                        Assert.assertEquals(0, noCacheOpens.get());

                        cachedOpens.set(0);
                        noCacheOpens.set(0);
                        bypass.set(true);

                        Assert.assertTrue(v2Cursor.hasNext());
                        Assert.assertTrue(v2Cursor.hasNext());
                        Assert.assertFalse(v2Cursor.hasNext());
                        Assert.assertEquals("mid-cursor part 1 after bypass flip must not use openRO", 0, cachedOpens.get());
                        Assert.assertEquals("mid-cursor part 1 after bypass flip must open via openRONoCache", 1, noCacheOpens.get());
                    }

                    // Phase C: apply WAL on a pooled TableWriter created with bypass == false, then
                    // flipped to bypass == true, then flipped back to bypass == false.
                    bypass.set(false);
                    try (ApplyWal2TableJob applyJob = new ApplyWal2TableJob(dynEngine, 0)) {
                        // First apply creates and pools the TableWriter with bypass == false.
                        cachedOpens.set(0);
                        noCacheOpens.set(0);
                        applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                        Assert.assertEquals(5, dynEngine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                        Assert.assertTrue("cached apply must open WAL files via openRO", cachedOpens.get() > 0);
                        Assert.assertEquals("cached apply must not bypass FdCache", 0, noCacheOpens.get());

                        // Flip bypass to true and apply new txns using the SAME pooled TableWriter.
                        bypass.set(true);
                        try (WalWriter wal = dynEngine.getWalWriter(token)) {
                            final TableWriter.Row row = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T00:00:08.000000Z"));
                            row.putLong(1, 88);
                            row.putStr(2, "bypassed");
                            row.putSym(3, "clean_sym_0");
                            row.append();
                            wal.commit();
                        }
                        cachedOpens.set(0);
                        noCacheOpens.set(0);
                        applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                        Assert.assertEquals(6, dynEngine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                        Assert.assertEquals("bypassed writer must not open WAL files via FdCache", 0, cachedOpens.get());
                        Assert.assertTrue("bypassed writer must open WAL files via openRONoCache", noCacheOpens.get() > 0);
                        synchronized (openWalColumnFds) {
                            Assert.assertEquals(0, openWalColumnFds.size());
                        }

                        // Flip bypass back to false: same pooled writer resumes cached opens.
                        bypass.set(false);
                        try (WalWriter wal = dynEngine.getWalWriter(token)) {
                            final TableWriter.Row row = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T00:00:10.000000Z"));
                            row.putLong(1, 99);
                            row.putStr(2, "cached");
                            row.putSym(3, "clean_sym_0");
                            row.append();
                            wal.commit();
                        }
                        cachedOpens.set(0);
                        noCacheOpens.set(0);
                        applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                        Assert.assertEquals(7, dynEngine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                        Assert.assertTrue("re-enabled cache writer must resume cached opens", cachedOpens.get() > 0);
                        Assert.assertEquals("re-enabled cache writer must not bypass FdCache", 0, noCacheOpens.get());
                    }

                    // Phase D: dynamic mid-cache flush in TableWriterSegmentFileCache.mmapSegments().
                    // Populate walFdCache while bypass == false, flip bypass to true while cached FDs are
                    // live, and verify the next mmapSegments call flushes them and uses openRONoCache.
                    bypass.set(false);
                    final long baseApplied = dynEngine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn();
                    try (WalWriter wal = dynEngine.getWalWriter(token)) {
                        for (int i = 0; i < 2; i++) {
                            final TableWriter.Row row = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T00:01:00.000000Z") + i * 1_000_000L);
                            row.putLong(1, 200 + i);
                            row.putStr(2, "mid_cache_" + i);
                            row.putSym(3, "clean_sym_0");
                            row.append();
                            wal.commit();
                        }
                    }
                    setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
                    try (
                            TableWriter writer = dynEngine.getWriter(token, "mid-cache-flip");
                            TransactionLogCursor cursor = dynEngine.getTableSequencerAPI().getCursor(token, baseApplied)
                    ) {
                        writer.readWalTxnDetails(cursor);
                        final long txn1 = baseApplied + 1;
                        final long txn2 = baseApplied + 2;
                        final int walId = writer.getWalTnxDetails().getWalId(txn1);
                        final int segId = writer.getWalTnxDetails().getSegmentId(txn1);
                        final TableWriterPressureControlImpl pc = new TableWriterPressureControlImpl(dynamicConfig);

                        // Apply txn1 with bypass == false: segment FDs remain cached because txn2 shares the segment.
                        path.of(dynamicConfig.getDbRoot()).concat(token).slash().putAscii(WalUtils.WAL_NAME_BASE).put(walId).slash().put(segId);
                        writer.commitWalInsertTransactions(path, txn1, pc, 0);
                        synchronized (openWalColumnFds) {
                            Assert.assertTrue("segment FDs must be cached in walFdCache before bypass flip", openWalColumnFds.size() > 0);
                        }

                        // Flip bypass to true while walFdCache is non-empty.
                        bypass.set(true);
                        cachedOpens.set(0);
                        noCacheOpens.set(0);
                        path.of(dynamicConfig.getDbRoot()).concat(token).slash().putAscii(WalUtils.WAL_NAME_BASE).put(walId).slash().put(segId);
                        writer.commitWalInsertTransactions(path, txn2, pc, 0);
                        Assert.assertEquals("mid-cache bypass flip must not reuse cached FDs via openRO", 0, cachedOpens.get());
                        Assert.assertTrue("mid-cache bypass flip must reopen via openRONoCache", noCacheOpens.get() > 0);
                        synchronized (openWalColumnFds) {
                            Assert.assertEquals("mid-cache bypass flip must flush all cached FDs", 0, openWalColumnFds.size());
                        }
                    }
                }
            }

            // Phase E: boot a fresh CairoEngine with bypass == true to verify mat-view boot
            // (CairoEngine.loadMatViewUnappliedWal) and wal_tables() bypass FdCache for SEQ_DIR/_txnlog.
            bypass.set(true);
            cachedOpens.set(0);
            noCacheOpens.set(0);
            try (CairoEngine restarted = new CairoEngine(dynamicConfig)) {
                restarted.load();
                restarted.buildViewGraphs();
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(restarted)) {
                    assertQuery("SELECT count() >= 3 FROM wal_tables()")
                            .withEngine(restarted)
                            .withContext(ctx)
                            .expectSize()
                            .noRandomAccess()
                            .noLeakCheck()
                            .returns("column\ntrue\n");
                }
                Assert.assertEquals("restarted engine under bypass == true must not open WAL/seq via openRO", 0, cachedOpens.get());
                Assert.assertTrue("restarted engine under bypass == true must open WAL/seq via openRONoCache", noCacheOpens.get() > 0);
            }
        });
    }

    @Test
    public void testEmptyReplaceRangeEvictsCachedSegmentFds() throws Exception {
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final String seg20 = "wal2" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final LongHashSet openSeg10Fds = new LongHashSet();
        final AtomicInteger seg10Opens = new AtomicInteger();
        final AtomicInteger seg10OpenWhenSeg20Opens = new AtomicInteger(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openSeg10Fds) {
                    openSeg10Fds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && isColumnDataFile(name)) {
                    if (Utf8s.containsAscii(name, seg10)) {
                        seg10Opens.incrementAndGet();
                        synchronized (openSeg10Fds) {
                            openSeg10Fds.add(fd);
                        }
                    } else if (Utf8s.containsAscii(name, seg20)) {
                        synchronized (openSeg10Fds) {
                            seg10OpenWhenSeg20Opens.compareAndSet(-1, openSeg10Fds.size());
                        }
                    }
                }
                return fd;
            }
        };

        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 30);
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            try (WalWriter wal1 = engine.getWalWriter(token); WalWriter wal2 = engine.getWalWriter(token)) {
                // Txn 1 (DATA in wal1/0): caches wal1/0 FDs because Txn 2 is also in wal1/0.
                appendLongRow(wal1, "2024-01-01T01:00:00.000000Z", 1);
                appendLongRow(wal1, "2024-01-01T02:00:00.000000Z", 2);
                wal1.commit();

                // Txn 2 (EMPTY REPLACE_RANGE in wal1/0, rowLo == rowHi): deletes [02:00, 03:00).
                // It is the last usage of wal1/0, so processWalCommitDedupReplace must evict wal1/0.
                wal1.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );

                // Txn 3 in wal2/0: opens in the same apply batch, observing whether wal1/0 was evicted.
                appendLongRow(wal2, "2024-01-01T03:00:00.000000Z", 3);
                wal2.commit();
            }

            drainWalQueue();

            Assert.assertTrue("wal1/0 column files must open for Txn 1", seg10Opens.get() > 0);
            Assert.assertEquals("empty REPLACE_RANGE must evict wal1/0 FDs before wal2/0 opens", 0, seg10OpenWhenSeg20Opens.get());
            synchronized (openSeg10Fds) {
                Assert.assertEquals(0, openSeg10Fds.size());
            }
            assertQuery("SELECT * FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T01:00:00.000000Z\t1
                            2024-01-01T03:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testFailedBlockApplyDoesNotCacheOrLeakFds() throws Exception {
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final String seg20 = "wal2" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final AtomicLong seg20VarcharDataFd = new AtomicLong(-1);
        final AtomicInteger faults = new AtomicInteger();
        final LongHashSet openWalFds = new LongHashSet();

        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openWalFds) {
                    openWalFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                // Fail during eager map inside processWalCommitBlock (after mmapWalColumns succeeded),
                // while BOTH seg10 and seg20 have isLastSegmentUse == false. closeWalFiles(..., false)
                // must close every FD directly instead of caching seg10 or caching -1 for seg20.
                if (fd != -1 && fd == seg20VarcharDataFd.get() && faults.compareAndSet(0, 1)) {
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && (Utf8s.containsAscii(name, seg10) || Utf8s.containsAscii(name, seg20)) && isColumnDataFile(name)) {
                    synchronized (openWalFds) {
                        openWalFds.add(fd);
                    }
                    if (Utf8s.containsAscii(name, seg20) && Utf8s.endsWithAscii(name, "v.d")) {
                        seg20VarcharDataFd.set(fd);
                    }
                }
                return fd;
            }
        };

        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 30);
        setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, "true");
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            try (WalWriter wal1 = engine.getWalWriter(token); WalWriter wal2 = engine.getWalWriter(token)) {
                // Txns 1..2 form a 2-segment block across wal1/0 and wal2/0.
                appendVarcharRow(wal1, "2024-01-01T01:00:00.000000Z", "long-varchar-payload-alpha-1234567890");
                wal1.commit();
                appendVarcharRow(wal2, "2024-01-01T02:00:00.000000Z", "long-varchar-payload-beta-1234567890");
                wal2.commit();
                // Trailing REPLACE_RANGE commits on BOTH wal1/0 and wal2/0 keep isLastSegmentUse == false
                // for both segments in the first block.
                appendVarcharRow(wal1, "2024-01-01T03:00:00.000000Z", "long-varchar-payload-gamma-1234567890");
                wal1.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-01-01T04:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
                appendVarcharRow(wal2, "2024-01-01T04:00:00.000000Z", "long-varchar-payload-delta-1234567890");
                wal2.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-01T04:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-01-01T05:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }

            // Drive processWalCommitBlock directly on TableWriter (bypassing ApplyWal2TableJob's outer
            // finally) so closeWalFiles(..., false) is tested with direct teeth.
            try (
                    TableWriter writer = getWriter(token);
                    TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, 0);
                    Path walPath = new Path()
            ) {
                writer.readWalTxnDetails(cursor);
                Assert.assertFalse(writer.getWalTnxDetails().isLastSegmentUsage(1));
                Assert.assertFalse(writer.getWalTnxDetails().isLastSegmentUsage(2));
                walPath.of(configuration.getDbRoot()).concat(token).concat("wal1").concat("0");
                try {
                    writer.commitWalInsertTransactions(walPath, 1, new TableWriterPressureControlImpl(configuration), 0);
                    Assert.fail("expected block apply mmap failure");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "commit failed");
                }
                Assert.assertEquals("injected mmap failure must fire once", 1, faults.get());
                synchronized (openWalFds) {
                    Assert.assertEquals("failed block apply must close all FDs without caching", 0, openWalFds.size());
                }
            }

            // Retry through normal WAL apply once the fault is spent.
            drainWalQueue();
            Assert.assertFalse("table must not suspend after retry", engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT * FROM t ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T01:00:00.000000Z\tlong-varchar-payload-alpha-1234567890
                            2024-01-01T02:00:00.000000Z\tlong-varchar-payload-beta-1234567890
                            2024-01-01T03:00:00.000000Z\tlong-varchar-payload-gamma-1234567890
                            2024-01-01T04:00:00.000000Z\tlong-varchar-payload-delta-1234567890
                            """);
        });
    }

    @Test
    public void testMetadataSwapFlushesWalFdCache() throws Exception {
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final LongHashSet openSeg10Fds = new LongHashSet();
        final FilesFacade ff = trackingColumnFds(seg10, openSeg10Fds);

        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 30);
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);

        assertMemoryLeak(ff, () -> {
            // 1. Direct teeth on TableWriter.rewriteAndSwapMetadata(): apply txn 1 while txn 2 remains
            // pending in wal1/0 so wal1/0 FDs are live in walFdCache, then perform a metadata swap
            // and verify walFdCache flushes immediately before any subsequent apply.
            execute("CREATE TABLE t_direct (ts TIMESTAMP, a LONG, b INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken directToken = engine.verifyTableName("t_direct");

            try (WalWriter wal = engine.getWalWriter(directToken)) {
                final TableWriter.Row r1 = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z"));
                r1.putLong(1, 10);
                r1.putInt(2, 100);
                r1.append();
                wal.commit();

                final TableWriter.Row r2 = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"));
                r2.putLong(1, 20);
                r2.putInt(2, 200);
                r2.append();
                wal.commit();
            }

            try (
                    TableWriter writer = getWriter(directToken);
                    TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(directToken, 0);
                    Path walPath = new Path()
            ) {
                writer.readWalTxnDetails(cursor);
                Assert.assertFalse(writer.getWalTnxDetails().isLastSegmentUsage(1));
                walPath.of(configuration.getDbRoot()).concat(directToken).concat("wal1").concat("0");
                writer.commitWalInsertTransactions(walPath, 1, new TableWriterPressureControlImpl(configuration), 0);
                synchronized (openSeg10Fds) {
                    Assert.assertTrue("wal1/0 FDs must be cached before metadata swap", openSeg10Fds.size() > 0);
                }

                writer.addColumn("c", ColumnType.VARCHAR, AllowAllSecurityContext.INSTANCE);
                synchronized (openSeg10Fds) {
                    Assert.assertEquals("rewriteAndSwapMetadata() must flush cached wal1/0 FDs", 0, openSeg10Fds.size());
                }
            }

            // 2. End-to-end WAL DDL sequence (ADD COLUMN, DROP COLUMN, ADD COLUMN) across WAL commits.
            execute("CREATE TABLE t_ddl (ts TIMESTAMP, a LONG, b INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken ddlToken = engine.verifyTableName("t_ddl");
            try (WalWriter wal = engine.getWalWriter(ddlToken)) {
                final TableWriter.Row r1 = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z"));
                r1.putLong(1, 10);
                r1.putInt(2, 100);
                r1.append();
                wal.commit();

                final TableWriter.Row r2 = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"));
                r2.putLong(1, 20);
                r2.putInt(2, 200);
                r2.append();
                wal.commit();
            }

            execute("ALTER TABLE t_ddl ADD COLUMN c VARCHAR");
            execute("ALTER TABLE t_ddl DROP COLUMN b");
            execute("ALTER TABLE t_ddl ADD COLUMN d LONG");
            try (WalWriter wal = engine.getWalWriter(ddlToken)) {
                final TableWriter.Row r3 = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z"));
                r3.putLong(1, 30);
                r3.putVarchar(3, new Utf8String("after-ddl-long-varchar-value"));
                r3.putLong(4, 3000);
                r3.append();
                wal.commit();
            }
            drainWalQueue();
            Assert.assertFalse("table must not suspend across schema change", engine.getTableSequencerAPI().isSuspended(ddlToken));
            synchronized (openSeg10Fds) {
                Assert.assertEquals("zero wal1/0 FDs may remain open after schema change", 0, openSeg10Fds.size());
            }
            assertQuery("SELECT ts, a, c, d FROM t_ddl ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ta\tc\td
                            2024-01-01T01:00:00.000000Z\t10\t\tnull
                            2024-01-01T02:00:00.000000Z\t20\t\tnull
                            2024-01-01T03:00:00.000000Z\t30\tafter-ddl-long-varchar-value\t3000
                            """);
        });
    }

    @Test
    public void testMidBlockBypassDisableDoesNotCacheReplacedSegmentFdsLarge() throws Exception {
        assertMidBlockBypassDisableDoesNotCacheReplacedSegmentFds(2000, 2000, 1000, 5000);
    }

    @Test
    public void testMidBlockBypassDisableDoesNotCacheReplacedSegmentFdsSmall() throws Exception {
        assertMidBlockBypassDisableDoesNotCacheReplacedSegmentFds(60, 100, 10, 150);
    }

    @Test
    public void testMidLoopBypassSandwichFlipDoesNotCacheBypassedFds() throws Exception {
        final AtomicBoolean bypass = new AtomicBoolean(false);
        final AtomicInteger noCacheOpens = new AtomicInteger();
        final LongHashSet openSegFds = new LongHashSet();
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;

        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openSegFds) {
                    openSegFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && Utf8s.containsAscii(name, seg10) && isColumnDataFile(name)) {
                    synchronized (openSegFds) {
                        openSegFds.add(fd);
                    }
                    // Flip bypass true strictly after ts.d opens so b.d opens via openRONoCache.
                    if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "ts.d")) {
                        bypass.set(true);
                    }
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd != -1 && Utf8s.containsAscii(name, seg10) && isColumnDataFile(name)) {
                    noCacheOpens.incrementAndGet();
                    synchronized (openSegFds) {
                        openSegFds.add(fd);
                    }
                    // Flip bypass back false strictly before c.d opens so both mmapSegments entry and exit see false.
                    if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "b.d")) {
                        bypass.set(false);
                    }
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            final String dbRoot = temp.newFolder("sandwich_root").getAbsolutePath();
            final CairoConfiguration cfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return dbRoot;
                }

                @Override
                public int getDebugWalApplyMaxTxnBlockSize() {
                    return 1;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }

                @Override
                public int getWalMaxSegmentFileDescriptorsCache() {
                    return bypass.get() ? 0 : 30;
                }
            };

            try (CairoEngine eng = new CairoEngine(cfg)) {
                eng.execute("CREATE TABLE t (ts TIMESTAMP, b LONG, c LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = eng.verifyTableName("t");

                try (WalWriter wal = eng.getWalWriter(token)) {
                    for (int i = 0; i < 2; i++) {
                        final TableWriter.Row r = wal.newRow(MicrosTimestampDriver.floor("2024-01-01T00:00:00.000000Z") + i * 1_000_000L);
                        r.putLong(1, 10L + i);
                        r.putLong(2, 20L + i);
                        r.append();
                        wal.commit();
                    }
                }

                try (
                        TableWriter writer = eng.getWriter(token, "sandwich-test");
                        TransactionLogCursor cursor = eng.getTableSequencerAPI().getCursor(token, 0);
                        Path walPath = new Path()
                ) {
                    writer.readWalTxnDetails(cursor);
                    Assert.assertFalse("txn 1 must not be last segment usage", writer.getWalTnxDetails().isLastSegmentUsage(1));
                    walPath.of(dbRoot).concat(token).concat("wal1").concat("0");
                    writer.commitWalInsertTransactions(walPath, 1, new TableWriterPressureControlImpl(cfg), 0);
                    Assert.assertEquals("b.d must open via openRONoCache during mid-loop flip", 1, noCacheOpens.get());
                    synchronized (openSegFds) {
                        Assert.assertEquals(
                                "segment containing a bypassed column FD must never be cached in walFdCache",
                                0,
                                openSegFds.size()
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testMultiBlockApplyReusesCachedSegmentFds() throws Exception {
        final AtomicInteger colOpens = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && Utf8s.containsAscii(name, "reuse_tbl") && isColumnDataFile(name)) {
                    colOpens.incrementAndGet();
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            final String dbRoot = temp.newFolder("reuse_root").getAbsolutePath();
            final CairoConfiguration cfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return dbRoot;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }

                @Override
                public long getWalApplyBlockMaxRows() {
                    return 20;
                }

                @Override
                public long getWalApplyTableTimeQuota() {
                    return -1;
                }

                @Override
                public int getWalMaxSegmentFileDescriptorsCache() {
                    return 30;
                }
            };

            try (
                    CairoEngine eng = new CairoEngine(cfg);
                    ApplyWal2TableJob applyJob = new ApplyWal2TableJob(eng, 0)
            ) {
                eng.execute("CREATE TABLE reuse_tbl (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = eng.verifyTableName("reuse_tbl");

                // 3 WALs across 3 multi-transaction blocks (max 20 rows per block):
                // Block 1 (20 rows): wal1/0 (1 row < max/10, sole txn -> last use), wal2/0 (10 rows), wal3/0 (9 rows).
                // Block 2 (20 rows): wal2/0 (10 rows), wal3/0 (10 rows).
                // Block 3 (20 rows): wal2/0 (10 rows -> last use), wal3/0 (10 rows -> last use).
                // With #8272 fixed, wal1/0 closes after block 1 while wal2/0 and wal3/0 stay cached
                // across blocks 1..3: 3 segments x 2 column files (ts.d, v.d) = 6 opens total
                // (vs 10 before #8272 and 14 with block-apply reuse disabled).
                final long[] rows = {0};
                try (
                        WalWriter wal1 = eng.getWalWriter(token);
                        WalWriter wal2 = eng.getWalWriter(token);
                        WalWriter wal3 = eng.getWalWriter(token)
                ) {
                    commitSequentialRows(wal1, rows, 1);
                    commitSequentialRows(wal2, rows, 10);
                    commitSequentialRows(wal3, rows, 9);

                    commitSequentialRows(wal2, rows, 10);
                    commitSequentialRows(wal3, rows, 10);

                    commitSequentialRows(wal2, rows, 10);
                    commitSequentialRows(wal3, rows, 10);
                }

                colOpens.set(0);
                applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                Assert.assertEquals(7, eng.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                Assert.assertEquals(
                        "multi-block apply must reuse cached FDs for wal2/0 and wal3/0 after wal1/0 ends",
                        6,
                        colOpens.get()
                );

                final long total = rows[0];
                final String expected = "c\tlo\thi\ts\n" + total + "\t2024-01-01T00:00:00.000000Z\t"
                        + timestampText(total - 1) + "\t" + total * (total + 1) / 2 + "\n";
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(eng)) {
                    assertQuery("SELECT count() c, min(ts) lo, max(ts) hi, sum(v) s FROM reuse_tbl")
                            .withEngine(eng)
                            .withContext(ctx)
                            .expectSize()
                            .noRandomAccess()
                            .noLeakCheck()
                            .returns(expected);
                }
            }
        });
    }

    @Test
    public void testPostPromotionMultiSegmentReusesCachedFdsFixed() throws Exception {
        assertPostPromotionMultiSegmentReusesCachedFds(false);
    }

    @Test
    public void testPostPromotionMultiSegmentReusesCachedFdsVarchar() throws Exception {
        assertPostPromotionMultiSegmentReusesCachedFds(true);
    }

    @Test
    public void testSeededSegmentCacheStateMachine() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final AtomicBoolean bypass = new AtomicBoolean(false);
        final LongHashSet openWalColumnFds = new LongHashSet();
        final FilesFacade trackingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openWalColumnFds) {
                    openWalColumnFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && Utf8s.containsAscii(name, "sm_tbl") && isColumnDataFile(name)) {
                    synchronized (openWalColumnFds) {
                        openWalColumnFds.add(fd);
                    }
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd != -1 && Utf8s.containsAscii(name, "sm_tbl") && isColumnDataFile(name)) {
                    synchronized (openWalColumnFds) {
                        openWalColumnFds.add(fd);
                    }
                }
                return fd;
            }
        };

        assertMemoryLeak(trackingFf, () -> {
            final String smRoot = temp.newFolder("sm_root").getAbsolutePath();
            final CairoConfiguration dynamicConfig = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return smRoot;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return trackingFf;
                }

                @Override
                public int getWalMaxSegmentFileDescriptorsCache() {
                    return bypass.get() ? 0 : 4;
                }
            };

            try (
                    CairoEngine dynEngine = new CairoEngine(dynamicConfig);
                    ApplyWal2TableJob applyJob = new ApplyWal2TableJob(dynEngine, 0);
                    WalPurgeJob purgeJob = new WalPurgeJob(dynEngine)
            ) {
                dynEngine.execute("CREATE TABLE sm_tbl (ts TIMESTAMP, sym SYMBOL, v LONG, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = dynEngine.verifyTableName("sm_tbl");

                final long baseTs = MicrosTimestampDriver.floor("2024-06-01T00:00:00.000000Z");
                final long hourMicros = 3_600_000_000L;
                final List<OracleRow> oracle = new ArrayList<>();
                final String[] syms = {"s0", "s1", "s2", "s3", "s4", "s5"};

                try (
                        WalWriter wal1 = dynEngine.getWalWriter(token);
                        WalWriter wal2 = dynEngine.getWalWriter(token)
                ) {
                    for (int step = 0; step < 60; step++) {
                        final WalWriter wal = rnd.nextBoolean() ? wal1 : wal2;
                        final int op = rnd.nextInt(10);
                        if (op < 4) {
                            // Plain DATA commit (1..3 rows, sometimes out-of-order).
                            final int rows = 1 + rnd.nextInt(3);
                            for (int r = 0; r < rows; r++) {
                                final long ts = baseTs + rnd.nextInt(12) * hourMicros + rnd.nextInt(1000) * 1000L;
                                final String sym = syms[rnd.nextInt(syms.length)];
                                final long v = step * 10L + r;
                                final String vc = (rnd.nextBoolean() ? "short" : "long-varchar-payload-") + step + "_" + r;
                                appendSmRow(wal, ts, sym, v, vc);
                                oracle.add(new OracleRow(ts, sym, v, vc));
                            }
                            wal.commit();
                        } else if (op < 7) {
                            // Non-empty REPLACE_RANGE covering 1..3 hours (triggers trySkipWalTransactions on prior txns).
                            final int hLo = rnd.nextInt(10);
                            final int hHi = hLo + 1 + rnd.nextInt(3);
                            final long lo = baseTs + hLo * hourMicros;
                            final long hi = baseTs + hHi * hourMicros;
                            oracle.removeIf(row -> row.ts >= lo && row.ts < hi);
                            final int rows = 1 + rnd.nextInt(2);
                            for (int r = 0; r < rows; r++) {
                                final long ts = lo + r * 60_000_000L;
                                final String sym = syms[rnd.nextInt(syms.length)];
                                final long v = 1000L + step * 10L + r;
                                final String vc = "rep-" + step + "-" + r + "-payload-0123456789";
                                appendSmRow(wal, ts, sym, v, vc);
                                oracle.add(new OracleRow(ts, sym, v, vc));
                            }
                            wal.commitWithParams(lo, hi, WAL_DEDUP_MODE_REPLACE_RANGE);
                        } else if (op == 7) {
                            // Empty REPLACE_RANGE (rowLo == rowHi).
                            final int hLo = rnd.nextInt(10);
                            final long lo = baseTs + hLo * hourMicros;
                            final long hi = lo + hourMicros;
                            oracle.removeIf(row -> row.ts >= lo && row.ts < hi);
                            wal.commitWithParams(lo, hi, WAL_DEDUP_MODE_REPLACE_RANGE);
                        } else if (op == 8) {
                            // TRUNCATE in same segment.
                            wal.truncateSoft();
                            oracle.clear();
                        } else {
                            // Roll segment to force frequent segment transitions + purge eligibility.
                            wal.rollSegment();
                        }

                        if (rnd.nextInt(4) == 0) {
                            bypass.set(!bypass.get());
                        }

                        if (rnd.nextInt(3) == 0 || step == 59) {
                            applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                            Assert.assertFalse("table must never suspend at step " + step, dynEngine.getTableSequencerAPI().isSuspended(token));
                            synchronized (openWalColumnFds) {
                                Assert.assertEquals("zero WAL column FDs may remain open after apply pass at step " + step, 0, openWalColumnFds.size());
                            }
                            purgeJob.run(Job.RUNNING_STATUS);
                        }
                    }
                }

                applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                purgeJob.run(Job.RUNNING_STATUS);
                Assert.assertFalse(dynEngine.getTableSequencerAPI().isSuspended(token));
                synchronized (openWalColumnFds) {
                    Assert.assertEquals(0, openWalColumnFds.size());
                }

                oracle.sort(Comparator.comparingLong((OracleRow r) -> r.ts).thenComparingLong(r -> r.v));
                final StringBuilder expected = new StringBuilder("ts\tsym\tv\tvc\n");
                for (OracleRow row : oracle) {
                    expected.append(MicrosTimestampDriver.INSTANCE.toUSecString(row.ts))
                            .append('\t').append(row.sym)
                            .append('\t').append(row.v)
                            .append('\t').append(row.vc)
                            .append('\n');
                }
                try (SqlExecutionContext dynCtx = TestUtils.createSqlExecutionCtx(dynEngine)) {
                    assertQuery("SELECT ts, sym, v, vc FROM sm_tbl ORDER BY ts, v")
                            .withEngine(dynEngine)
                            .withContext(dynCtx)
                            .timestamp("ts")
                            .expectSize()
                            .noLeakCheck()
                            .returns(expected.toString());
                }
            }
        });
    }

    @Test
    public void testTrySkipWalTransactionsEvictsCachedSegmentFdsNoSymbolRemap() throws Exception {
        assertTrySkipWalTransactionsEvictsCachedSegmentFds(false);
    }

    @Test
    public void testTrySkipWalTransactionsEvictsCachedSegmentFdsWithSymbolRemap() throws Exception {
        assertTrySkipWalTransactionsEvictsCachedSegmentFds(true);
    }

    private static void appendLongRow(WalWriter writer, String ts, long value) throws Exception {
        final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor(ts));
        row.putLong(1, value);
        row.append();
    }

    private static void appendSmRow(WalWriter writer, long ts, String sym, long v, String vc) {
        final TableWriter.Row row = writer.newRow(ts);
        row.putSym(1, sym);
        row.putLong(2, v);
        row.putVarchar(3, new Utf8String(vc));
        row.append();
    }

    private static void appendVarcharRow(WalWriter writer, String ts, String value) throws Exception {
        final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor(ts));
        row.putVarchar(1, new Utf8String(value));
        row.append();
    }

    private static void commitPromoRows(WalWriter wal, long[] rows, long[] expectedLenSum, int count, boolean withVarchar) {
        final long baseTs = MicrosTimestampDriver.floor("2024-01-01T00:00:00.000000Z");
        for (int i = 0; i < count; i++) {
            final TableWriter.Row row = wal.newRow(baseTs + rows[0] * 1_000_000L);
            rows[0]++;
            if (withVarchar) {
                final String val = "varchar-payload-" + rows[0] + "-0123456789";
                row.putVarchar(1, new Utf8String(val));
                expectedLenSum[0] += val.length();
            } else {
                row.putLong(1, rows[0]);
            }
            row.append();
        }
        wal.commit();
    }

    private static void commitSequentialRows(WalWriter wal, long[] rows, int count) {
        final long baseTs = MicrosTimestampDriver.floor("2024-01-01T00:00:00.000000Z");
        for (int i = 0; i < count; i++) {
            final TableWriter.Row row = wal.newRow(baseTs + rows[0] * 1_000_000L);
            rows[0]++;
            row.putLong(1, rows[0]);
            row.append();
        }
        wal.commit();
    }

    private static void installReplacedSegmentFiles(java.nio.file.Path links, java.nio.file.Path seg, long rows) throws IOException {
        final String[] cols = {"ts.d", "v.d"};
        final int[] widths = {16, 8};
        for (int c = 0; c < cols.length; c++) {
            final byte[] data = new byte[(int) (rows * widths[c])];
            try (RandomAccessFile in = new RandomAccessFile(links.resolve(cols[c]).toFile(), "r")) {
                in.readFully(data);
            }
            final java.nio.file.Path tmp = links.resolve(cols[c] + ".tmp");
            java.nio.file.Files.write(tmp, data);
            java.nio.file.Files.move(tmp, seg.resolve(cols[c]), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static boolean isColumnDataFile(LPSZ name) {
        return Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.WAL_NAME_BASE)
                && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"))
                && !Utf8s.endsWithAscii(name, WalUtils.EVENT_INDEX_FILE_NAME);
    }

    private static String timestampText(long second) {
        return LocalDateTime.of(2024, 1, 1, 0, 0).plusSeconds(second)
                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")) + ".000000Z";
    }

    private static FilesFacade trackingColumnFds(String segmentDir, LongHashSet openFds) {
        return new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openFds) {
                    openFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && Utf8s.containsAscii(name, segmentDir) && isColumnDataFile(name)) {
                    synchronized (openFds) {
                        openFds.add(fd);
                    }
                }
                return fd;
            }
        };
    }

    /**
     * Verifies that descriptors opened while WAL FD cache bypass is active are never cached
     * when bypass turns off mid-block and the underlying segment files change on disk.
     */
    private void assertMidBlockBypassDisableDoesNotCacheReplacedSegmentFds(
            int first,
            int third,
            int tail,
            long blockRows
    ) throws Exception {
        Assume.assumeFalse("POSIX atomic replace of an open RO file", Os.isWindows());
        final AtomicInteger limit = new AtomicInteger(0);
        final AtomicBoolean flipped = new AtomicBoolean();
        final AtomicInteger staleMaps = new AtomicInteger();
        final AtomicInteger freshOpens = new AtomicInteger();
        final AtomicReference<Runnable> hook = new AtomicReference<>();
        final LongHashSet preFlipFds = new LongHashSet();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (preFlipFds) {
                    preFlipFds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (flipped.get()) {
                    final boolean isPreFlip;
                    synchronized (preFlipFds) {
                        isPreFlip = preFlipFds.contains(fd);
                    }
                    if (isPreFlip && offset + len > length(fd)) {
                        staleMaps.incrementAndGet();
                    }
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ name) {
                return track(name, super.openRO(name));
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(name, super.openRONoCache(name));
            }

            private long track(LPSZ name, long fd) {
                if (fd != -1
                        && Utf8s.containsAscii(name, "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR)
                        && (Utf8s.endsWithAscii(name, Files.SEPARATOR + "ts.d") || Utf8s.endsWithAscii(name, Files.SEPARATOR + "v.d"))) {
                    if (flipped.get()) {
                        freshOpens.incrementAndGet();
                    } else {
                        synchronized (preFlipFds) {
                            preFlipFds.add(fd);
                        }
                    }
                    if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "v.d")) {
                        final Runnable r = hook.getAndSet(null);
                        if (r != null) {
                            r.run();
                        }
                    }
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            final String dbRoot = temp.newFolder("mid_block_db_" + first).getAbsolutePath();
            final java.nio.file.Path links = temp.newFolder("mid_block_links_" + first).toPath();
            final CairoConfiguration cfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return dbRoot;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }

                @Override
                public long getWalApplyBlockMaxRows() {
                    return blockRows;
                }

                @Override
                public long getWalApplyTableTimeQuota() {
                    return -1;
                }

                @Override
                public int getWalMaxSegmentFileDescriptorsCache() {
                    return limit.get();
                }
            };

            try (CairoEngine eng = new CairoEngine(cfg)) {
                eng.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final TableToken token = eng.verifyTableName("t");
                final java.nio.file.Path seg = Paths.get(dbRoot, token.getDirName(), "wal1", "0");
                final long[] rows = {0};
                final long before = 2L * first + third;
                final long total = before + 2L * tail;
                try (WalWriter wal = eng.getWalWriter(token); ApplyWal2TableJob job = new ApplyWal2TableJob(eng, 0)) {
                    commitSequentialRows(wal, rows, first);
                    commitSequentialRows(wal, rows, first);
                    commitSequentialRows(wal, rows, third);
                    for (String col : new String[]{"ts.d", "v.d"}) {
                        java.nio.file.Files.createLink(links.resolve(col), seg.resolve(col));
                    }
                    // Replace segment files with trimmed copies matching the first 3 commits.
                    installReplacedSegmentFiles(links, seg, before);
                    hook.set(() -> {
                        try {
                            commitSequentialRows(wal, rows, tail);
                            commitSequentialRows(wal, rows, tail);
                            installReplacedSegmentFiles(links, seg, total);
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                        limit.set(30);
                        flipped.set(true);
                    });
                    job.applyWalDirect(token, Job.RUNNING_STATUS);
                    Assert.assertNull("bypass-flip hook must run", hook.get());
                }

                Assert.assertFalse("table must not suspend", eng.getTableSequencerAPI().isSuspended(token));
                Assert.assertEquals("post-flip block must never map pre-flip descriptors past EOF", 0, staleMaps.get());
                Assert.assertTrue("post-flip block must reopen replaced segment files", freshOpens.get() >= 2);
                final String expected = "c\tlo\thi\ts\n" + total + "\t2024-01-01T00:00:00.000000Z\t"
                        + timestampText(total - 1) + "\t" + total * (total + 1) / 2 + "\n";
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(eng)) {
                    assertQuery("SELECT count() c, min(ts) lo, max(ts) hi, sum(v) s FROM t")
                            .withEngine(eng)
                            .withContext(ctx)
                            .expectSize()
                            .noRandomAccess()
                            .noLeakCheck()
                            .returns(expected);
                }
            }
        });
    }

    /**
     * Verifies that a pooled TableWriter promoted from bypass == true to bypass == false reuses cached
     * WAL segment FDs across multi-segment blocks for both fixed-size and VARCHAR columns.
     * <p>
     * Phase 1 warms walColumnMemoryPool with two bypassed segment-groups (depth 0 and depth 1).
     * Phase 2 runs 1-seg, 1-seg, 2-seg (both cache hits, popping depth 1 on fd > -1), 1-seg, 1-seg;
     * if MemoryCMORImpl.close() fails to clear bypassedFdCache, depth 1 triggers hasBypassedFiles and
     * flushes walFdCache on Block 3, doubling column openRO counts across Blocks 4 and 5.
     */
    private void assertPostPromotionMultiSegmentReusesCachedFds(boolean withVarchar) throws Exception {
        final AtomicBoolean bypass = new AtomicBoolean(true);
        final AtomicInteger cachedOpens = new AtomicInteger();
        final AtomicInteger noCacheOpens = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && Utf8s.containsAscii(name, "promo_tbl") && isColumnDataFile(name)) {
                    cachedOpens.incrementAndGet();
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd != -1 && Utf8s.containsAscii(name, "promo_tbl") && isColumnDataFile(name)) {
                    noCacheOpens.incrementAndGet();
                }
                return fd;
            }
        };

        assertMemoryLeak(ff, () -> {
            final String dbRoot = temp.newFolder("promo_reuse_" + (withVarchar ? "varchar" : "fixed")).getAbsolutePath();
            final CairoConfiguration cfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public String getDbRoot() {
                    return dbRoot;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return ff;
                }

                @Override
                public long getWalApplyBlockMaxRows() {
                    return 20;
                }

                @Override
                public long getWalApplyTableTimeQuota() {
                    return -1;
                }

                @Override
                public int getWalMaxSegmentFileDescriptorsCache() {
                    return bypass.get() ? 0 : 30;
                }
            };

            try (
                    CairoEngine eng = new CairoEngine(cfg);
                    ApplyWal2TableJob applyJob = new ApplyWal2TableJob(eng, 0)
            ) {
                if (withVarchar) {
                    eng.execute("CREATE TABLE promo_tbl (ts TIMESTAMP, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
                } else {
                    eng.execute("CREATE TABLE promo_tbl (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                }
                final TableToken token = eng.verifyTableName("promo_tbl");
                final long[] rows = {0};
                final long[] expectedLenSum = {0};

                try (
                        WalWriter wal1 = eng.getWalWriter(token);
                        WalWriter wal2 = eng.getWalWriter(token)
                ) {
                    // Phase 1 (bypass == true): 1 two-segment block warms depth 0 and depth 1 of walColumnMemoryPool.
                    commitPromoRows(wal1, rows, expectedLenSum, 1, withVarchar);
                    commitPromoRows(wal2, rows, expectedLenSum, 1, withVarchar);

                    cachedOpens.set(0);
                    noCacheOpens.set(0);
                    applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                    Assert.assertEquals(2, eng.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                    Assert.assertEquals("bypass warmup must not open column files via openRO", 0, cachedOpens.get());
                    Assert.assertEquals(
                            "bypass warmup must open both segments via openRONoCache",
                            withVarchar ? 7 : 4,
                            noCacheOpens.get()
                    );

                    // Phase 2 (bypass == false): 1-seg (wal1/0), 1-seg (wal2/0), 2-seg cache hit (wal1/0 + wal2/0),
                    // then 1-seg (wal1/0 last use) and 1-seg (wal2/0 last use) on the same pooled TableWriter.
                    bypass.set(false);
                    commitPromoRows(wal1, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal1, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal2, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal2, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal1, rows, expectedLenSum, 1, withVarchar);
                    commitPromoRows(wal2, rows, expectedLenSum, 19, withVarchar);
                    commitPromoRows(wal1, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal1, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal2, rows, expectedLenSum, 10, withVarchar);
                    commitPromoRows(wal2, rows, expectedLenSum, 10, withVarchar);

                    cachedOpens.set(0);
                    noCacheOpens.set(0);
                    applyJob.applyWalDirect(token, Job.RUNNING_STATUS);
                    Assert.assertEquals(12, eng.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());
                    Assert.assertEquals("post-promotion apply must not bypass FdCache", 0, noCacheOpens.get());
                    Assert.assertEquals(
                            "post-promotion multi-segment blocks must reuse cached FDs across both segments",
                            withVarchar ? 6 : 4,
                            cachedOpens.get()
                    );
                }

                final long total = rows[0];
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(eng)) {
                    if (withVarchar) {
                        final String expected = "c\tlo\thi\tlen_sum\tf\tl\n"
                                + total + "\t2024-01-01T00:00:00.000000Z\t"
                                + timestampText(total - 1) + "\t"
                                + expectedLenSum[0] + "\t"
                                + "varchar-payload-1-0123456789\t"
                                + "varchar-payload-" + total + "-0123456789\n";
                        assertQuery("SELECT count() c, min(ts) lo, max(ts) hi, sum(length(vc)) len_sum, first(vc) f, last(vc) l FROM promo_tbl")
                                .withEngine(eng)
                                .withContext(ctx)
                                .expectSize()
                                .noRandomAccess()
                                .noLeakCheck()
                                .returns(expected);
                    } else {
                        final String expected = "c\tlo\thi\ts\n"
                                + total + "\t2024-01-01T00:00:00.000000Z\t"
                                + timestampText(total - 1) + "\t"
                                + total * (total + 1) / 2 + "\n";
                        assertQuery("SELECT count() c, min(ts) lo, max(ts) hi, sum(v) s FROM promo_tbl")
                                .withEngine(eng)
                                .withContext(ctx)
                                .expectSize()
                                .noRandomAccess()
                                .noLeakCheck()
                                .returns(expected);
                    }
                }
            }
        });
    }

    /**
     * Verifies that skipping the final transaction of a cached segment evicts its FDs:
     * 1. TableWriter applies Txn 1 (DATA in wal1/0) while Txn 2 (DATA in wal1/0) remains pending,
     * caching wal1/0's FDs in walFdCache.
     * 2. TableWriter.trySkipWalTransactions() skips Txn 2 because Txn 3 (REPLACE_RANGE in wal2/0)
     * replaces Txn 2's timestamp range. Txn 2 is the last usage of wal1/0.
     * 3. trySkipWalTransactions() closes wal1/0's FDs immediately on skip before wal2/0 opens,
     * and WalPurgeJob deletes wal1/0 once idle WAL writers release their locks.
     */
    private void assertTrySkipWalTransactionsEvictsCachedSegmentFds(boolean withSymbol) throws Exception {
        final String seg10 = "wal1" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final String seg20 = "wal2" + Files.SEPARATOR + "0" + Files.SEPARATOR;
        final LongHashSet openSeg10Fds = new LongHashSet();
        final AtomicInteger seg10Opens = new AtomicInteger();
        final AtomicInteger seg10OpenWhenSeg20Opens = new AtomicInteger(-1);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                synchronized (openSeg10Fds) {
                    openSeg10Fds.remove(fd);
                }
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd != -1 && isColumnDataFile(name)) {
                    if (Utf8s.containsAscii(name, seg10)) {
                        seg10Opens.incrementAndGet();
                        synchronized (openSeg10Fds) {
                            openSeg10Fds.add(fd);
                        }
                    } else if (Utf8s.containsAscii(name, seg20)) {
                        synchronized (openSeg10Fds) {
                            seg10OpenWhenSeg20Opens.compareAndSet(-1, openSeg10Fds.size());
                        }
                    }
                }
                return fd;
            }
        };

        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync"); // adaptive keeps WAL until a second save point
        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 30);
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        assertMemoryLeak(ff, () -> {
            if (withSymbol) {
                execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            } else {
                execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            final TableToken token = engine.verifyTableName("t");

            try (WalWriter wal1 = engine.getWalWriter(token); WalWriter wal2 = engine.getWalWriter(token)) {
                // Txn 1 (DATA, wal1/0, 01:00): applies first and caches wal1/0 FDs because Txn 2 is in wal1/0.
                final TableWriter.Row r1 = wal1.newRow(MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z"));
                if (withSymbol) {
                    r1.putSym(1, "a");
                    r1.putLong(2, 1);
                } else {
                    r1.putLong(1, 1);
                }
                r1.append();
                wal1.commit();

                // Txn 2 (DATA, wal1/0, 02:00): last usage of wal1/0; will be skipped by Txn 3's REPLACE_RANGE.
                final TableWriter.Row r2 = wal1.newRow(MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"));
                if (withSymbol) {
                    r2.putSym(1, "b");
                    r2.putLong(2, 2);
                } else {
                    r2.putLong(1, 2);
                }
                r2.append();
                wal1.commit();

                // Txn 3 (REPLACE_RANGE, wal2/0, replacing [02:00, 03:00)): skips Txn 2 in trySkipWalTransactions.
                final TableWriter.Row r3 = wal2.newRow(MicrosTimestampDriver.floor("2024-01-01T02:30:00.000000Z"));
                if (withSymbol) {
                    r3.putSym(1, "c");
                    r3.putLong(2, 3);
                } else {
                    r3.putLong(1, 3);
                }
                r3.append();
                wal2.commitWithParams(
                        MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z"),
                        WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }

            // Apply Txns 1..3 in one batch.
            drainWalQueue();

            // Key invariant: trySkipWalTransactions evicted wal1/0's cached FDs immediately on skipping Txn 2,
            // BEFORE Txn 3 even opened wal2/0.
            Assert.assertTrue("wal1/0 column files must open for Txn 1", seg10Opens.get() > 0);
            Assert.assertEquals(
                    "trySkipWalTransactions must evict wal1/0 FDs before wal2/0 opens",
                    0,
                    seg10OpenWhenSeg20Opens.get()
            );
            synchronized (openSeg10Fds) {
                Assert.assertEquals(0, openSeg10Fds.size());
            }

            // Release pooled WAL writers so WalPurgeJob actually deletes wal1/0 on disk, then commit Txn 4.
            engine.releaseAllWalWriters();
            TestUtils.drainPurgeJob(engine, ff);
            Assert.assertFalse(
                    "wal1/0 must be purged after writer release",
                    java.nio.file.Files.exists(Paths.get(configuration.getDbRoot(), token.getDirName(), "wal1", "0"))
            );

            try (WalWriter wal1 = engine.getWalWriter(token)) {
                final TableWriter.Row r4 = wal1.newRow(MicrosTimestampDriver.floor("2024-01-01T04:00:00.000000Z"));
                if (withSymbol) {
                    r4.putSym(1, "d");
                    r4.putLong(2, 4);
                } else {
                    r4.putLong(1, 4);
                }
                r4.append();
                wal1.commit();
            }
            drainWalQueue();
            Assert.assertFalse("table must not suspend", engine.getTableSequencerAPI().isSuspended(token));

            if (withSymbol) {
                assertQuery("SELECT * FROM t ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tsym\tv
                                2024-01-01T01:00:00.000000Z\ta\t1
                                2024-01-01T02:30:00.000000Z\tc\t3
                                2024-01-01T04:00:00.000000Z\td\t4
                                """);
            } else {
                assertQuery("SELECT * FROM t ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tv
                                2024-01-01T01:00:00.000000Z\t1
                                2024-01-01T02:30:00.000000Z\t3
                                2024-01-01T04:00:00.000000Z\t4
                                """);
            }
        });
    }

    private record OracleRow(long ts, String sym, long v, String vc) {
    }
}
