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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies {@link DurableEpochManifest} {@code FORMAT_VERSION_V3} vs {@code FORMAT_VERSION_V4}
 * extension snapshots, corruption guards, abrupt forward-version fail-closed, and documented downgrade exit.
 */
public class DurableEpochManifestExtensionTest extends AbstractCairoTest {
    private static final AtomicReference<TableDefinitionExtension> ACTIVE_EXTENSION =
            new AtomicReference<>(TableDefinitionExtension.NONE);
    private static final int BODY_SIZE = 104;
    private static final String EXT_FILE = "_ext_state";
    private static final int OFFSET_CV_SIZE = 64;
    private static final int OFFSET_EXT_SIZE = 20;
    private static final int OFFSET_FORMAT_VERSION = 8;
    private static final int OFFSET_META_SIZE = 80;
    private static final int OFFSET_TXN_SIZE = 48;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            protected TableDefinitionExtension newTableDefinitionExtension(CairoConfiguration configuration) {
                return new DelegatingExtension();
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        ACTIVE_EXTENSION.set(TableDefinitionExtension.NONE);
        super.setUp();
    }

    @Test
    public void testAdaptiveDowngradeExitFsyncsExtensionFilesAndRemovesManifests() throws Exception {
        final AtomicBoolean counting = new AtomicBoolean();
        final AtomicLong extFd = new AtomicLong(-1);
        final AtomicInteger extFsyncCount = new AtomicInteger();
        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                if (fd != -1) {
                    extFd.compareAndSet(fd, -1);
                }
                return super.close(fd);
            }

            @Override
            public void fsync(long fd) {
                if (counting.get() && fd != -1 && fd == extFd.get()) {
                    extFsyncCount.incrementAndGet();
                }
                super.fsync(fd);
            }

            @Override
            public boolean isSyncfsFileSystemWide() {
                return false;
            }

            @Override
            public long openRWExisting(LPSZ name) {
                final long fd = super.openRWExisting(name);
                if (counting.get() && fd != -1 && Utf8s.endsWithAscii(name, EXT_FILE)) {
                    extFd.set(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(countingFf, () -> {
            final RecordingExtension ext = new RecordingExtension(EXT_FILE);
            ACTIVE_EXTENSION.set(ext);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            execute("CREATE TABLE ext_down (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("ext_down");
            final java.nio.file.Path tableDir = Paths.get(configuration.getDbRoot(), token.getDirName());
            final byte[] payload = "downgrade-ext-payload".getBytes(StandardCharsets.UTF_8);
            Files.write(tableDir.resolve(EXT_FILE), payload);

            execute("INSERT INTO ext_down VALUES ('2025-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            engine.releaseInactive();

            final DurableEpochManifest.Candidate[] beforeExit = loadCandidates(token);
            Assert.assertTrue(beforeExit.length >= 1);
            Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V4, beforeExit[0].formatVersion);

            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "true");
            counting.set(true);
            try {
                new RecoveryCoordinator(engine).recover();
            } finally {
                counting.set(false);
                node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE_ADAPTIVE_DOWNGRADE, "false");
            }

            Assert.assertFalse(Files.exists(tableDir.resolve(DurableEpochManifest.FILE_NAME + ".0")));
            Assert.assertFalse(Files.exists(tableDir.resolve(DurableEpochManifest.FILE_NAME + ".1")));
            Assert.assertArrayEquals(payload, Files.readAllBytes(tableDir.resolve(EXT_FILE)));
            Assert.assertTrue("file-by-file downgrade exit must fsync extension file", extFsyncCount.get() >= 1);

            execute("INSERT INTO ext_down VALUES ('2025-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();
            assertQuery("SELECT * FROM ext_down")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2025-01-01T00:00:00.000000Z\t1
                            2025-01-02T00:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testExtensionWritesExactV3WhenSnapshotFilesAbsent() throws Exception {
        assertMemoryLeak(() -> {
            final RecordingExtension ext = new RecordingExtension(EXT_FILE);
            ACTIVE_EXTENSION.set(ext);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            execute("CREATE TABLE ext_absent_v3 (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("ext_absent_v3");
            final DurableEpochManifest.Candidate[] createCands = loadCandidates(token);
            Assert.assertEquals(1, createCands.length);
            Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, createCands[0].formatVersion);

            execute("INSERT INTO ext_absent_v3 VALUES ('2025-01-01T00:00:00.000000Z', 42)");
            drainWalQueue();
            engine.releaseInactive();

            final DurableEpochManifest.Candidate[] candidates = loadCandidates(token);
            Assert.assertTrue("at least one manifest must exist", candidates.length >= 1);
            for (DurableEpochManifest.Candidate candidate : candidates) {
                Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, candidate.formatVersion);
                final java.nio.file.Path manifestPath = manifestPath(token, candidate.generation);
                final byte[] bytes = Files.readAllBytes(manifestPath);
                Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, readIntLE(bytes, OFFSET_FORMAT_VERSION));
                Assert.assertEquals(0, readIntLE(bytes, OFFSET_EXT_SIZE));
                final long expectedLen = DurableEpochManifest.FILE_SIZE
                        + readLongLE(bytes, OFFSET_TXN_SIZE)
                        + readLongLE(bytes, OFFSET_CV_SIZE)
                        + readLongLE(bytes, OFFSET_META_SIZE);
                Assert.assertEquals(expectedLen, bytes.length);
            }

            // Reopening TableWriter must not trigger any rewrite when no snapshot file exists.
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "false");
            final long advancesBeforeReopen = TestUtils.getMetricValue(engine, "questdb_wal_adaptive_epoch_advances_total");
            try (TableWriter writer = getWriter(token)) {
                Assert.assertNotNull(writer);
            }
            engine.releaseInactive();
            Assert.assertEquals(
                    "reopening non-remote v3 table must not rewrite manifests",
                    advancesBeforeReopen,
                    TestUtils.getMetricValue(engine, "questdb_wal_adaptive_epoch_advances_total")
            );
            for (DurableEpochManifest.Candidate candidate : loadCandidates(token)) {
                Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, candidate.formatVersion);
            }
        });
    }

    @Test
    public void testNoneExtensionWritesExactV3Format() throws Exception {
        assertMemoryLeak(() -> {
            ACTIVE_EXTENSION.set(TableDefinitionExtension.NONE);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            execute("CREATE TABLE v3_only (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO v3_only VALUES ('2025-01-01T00:00:00.000000Z', 42)");
            drainWalQueue();
            engine.releaseInactive();

            final TableToken token = engine.verifyTableName("v3_only");
            final DurableEpochManifest.Candidate[] candidates = loadCandidates(token);
            Assert.assertTrue("at least one manifest must exist", candidates.length >= 1);
            for (DurableEpochManifest.Candidate candidate : candidates) {
                Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, candidate.formatVersion);
                final java.nio.file.Path manifestPath = manifestPath(token, candidate.generation);
                final byte[] bytes = Files.readAllBytes(manifestPath);
                Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, readIntLE(bytes, OFFSET_FORMAT_VERSION));
                Assert.assertEquals(0, readIntLE(bytes, OFFSET_EXT_SIZE));
                final long expectedLen = DurableEpochManifest.FILE_SIZE
                        + readLongLE(bytes, OFFSET_TXN_SIZE)
                        + readLongLE(bytes, OFFSET_CV_SIZE)
                        + readLongLE(bytes, OFFSET_META_SIZE);
                Assert.assertEquals(expectedLen, bytes.length);
            }
        });
    }

    @Test
    public void testV4CorruptExtensionSectionRejected() throws Exception {
        assertMemoryLeak(() -> {
            final RecordingExtension ext = new RecordingExtension(EXT_FILE);
            ACTIVE_EXTENSION.set(ext);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            execute("CREATE TABLE corrupt_v4 (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("corrupt_v4");
            final java.nio.file.Path tableDir = Paths.get(configuration.getDbRoot(), token.getDirName());
            Files.write(tableDir.resolve(EXT_FILE), "valid-payload".getBytes(StandardCharsets.UTF_8));
            execute("INSERT INTO corrupt_v4 VALUES ('2025-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            engine.releaseInactive();

            final DurableEpochManifest.Candidate[] candidates = loadCandidates(token);
            Assert.assertTrue(candidates.length >= 1);
            final DurableEpochManifest.Candidate cand = candidates[0];
            final java.nio.file.Path mPath = manifestPath(token, cand.generation);
            final byte[] original = Files.readAllBytes(mPath);
            final int extOffset = (int) (DurableEpochManifest.FILE_SIZE
                    + readLongLE(original, OFFSET_TXN_SIZE)
                    + readLongLE(original, OFFSET_CV_SIZE)
                    + readLongLE(original, OFFSET_META_SIZE));
            final int extSize = readIntLE(original, OFFSET_EXT_SIZE);
            Assert.assertEquals(original.length - extOffset, extSize);

            // 1. Bad trailer magic
            {
                final byte[] bad = original.clone();
                bad[bad.length - 16] ^= 0x55;
                assertManifestSectionInvalid(token, cand, mPath, bad, "bad trailer magic");
            }

            // 2. Bad trailer checksum
            {
                final byte[] bad = original.clone();
                bad[bad.length - 1] ^= 0x01;
                assertManifestSectionInvalid(token, cand, mPath, bad, "bad trailer checksum");
            }

            // 3. Trailing garbage bytes after extension section
            {
                final byte[] bad = new byte[original.length + 4];
                System.arraycopy(original, 0, bad, 0, original.length);
                assertManifestSectionInvalid(token, cand, mPath, bad, "trailing garbage");
            }

            // 4. extSize < EXT_MIN_SIZE -> header rejected
            {
                final byte[] bad = original.clone();
                putIntLE(bad, OFFSET_EXT_SIZE, 16);
                resignHeader(bad);
                Files.write(mPath, bad);
                Assert.assertFalse("extSize < 20 must fail header validation", hasCandidateForGen(token, cand.generation));
            }

            // 5. Abrupt forward format version (v5) -> header rejected (fail-closed)
            {
                final byte[] bad = original.clone();
                putIntLE(bad, OFFSET_FORMAT_VERSION, DurableEpochManifest.FORMAT_VERSION_V4 + 1);
                resignHeader(bad);
                Files.write(mPath, bad);
                Assert.assertFalse("future format version must be rejected", hasCandidateForGen(token, cand.generation));
            }

            // 6. entryCount == 0
            assertManifestSectionInvalid(token, cand, mPath,
                    withSignedExtPayload(original, extOffset, intBytes(0)), "entryCount == 0");

            // 7. Huge entryCount (Integer.MAX_VALUE) -> must return false without OOM
            assertManifestSectionInvalid(token, cand, mPath,
                    withSignedExtPayload(original, extOffset, intBytes(Integer.MAX_VALUE)), "huge entryCount OOM guard");

            // 8. Invalid filenames: empty, ".", "..", path traversal, backslash, NUL, non-ASCII
            final String[] badNames = {"", ".", "..", "a/b", "a\\b", "a\0b", "bad\u0080name"};
            for (String badName : badNames) {
                final byte[] payload = buildExtEntryPayload(new String[]{badName}, new byte[][]{new byte[0]});
                assertManifestSectionInvalid(token, cand, mPath,
                        withSignedExtPayload(original, extOffset, payload), "bad filename: " + badName);
            }

            // 9. Duplicate filename
            {
                final byte[] payload = buildExtEntryPayload(new String[]{EXT_FILE, EXT_FILE}, new byte[][]{new byte[0], new byte[0]});
                assertManifestSectionInvalid(token, cand, mPath,
                        withSignedExtPayload(original, extOffset, payload), "duplicate filename");
            }

            // 10. Invalid negative dataSize (-2 and Long.MIN_VALUE; -1 is the ABSENT sentinel)
            for (long badSize : new long[]{-2L, Long.MIN_VALUE}) {
                final byte[] payload = buildRawSingleEntry(EXT_FILE, badSize, new byte[0]);
                assertManifestSectionInvalid(token, cand, mPath,
                        withSignedExtPayload(original, extOffset, payload), "dataSize == " + badSize);
            }

            // 11. Truncated payload (declared dataSize exceeds payloadLen)
            {
                final byte[] payload = buildRawSingleEntry(EXT_FILE, 500L, new byte[4]);
                assertManifestSectionInvalid(token, cand, mPath,
                        withSignedExtPayload(original, extOffset, payload), "truncated payload");
            }

            // Restore original valid manifest and verify clean validation.
            Files.write(mPath, original);
            Assert.assertTrue(validateCandidate(token, cand));
        });
    }

    @Test
    public void testV4WriteValidateRestorePresent() throws Exception {
        assertMemoryLeak(() -> {
            final RecordingExtension ext = new RecordingExtension(EXT_FILE);
            ACTIVE_EXTENSION.set(ext);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            execute("CREATE TABLE ext_v4 (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("ext_v4");
            final java.nio.file.Path tableDir = Paths.get(configuration.getDbRoot(), token.getDirName());
            final java.nio.file.Path extPath = tableDir.resolve(EXT_FILE);

            // Step 1: Save point with _ext_state present (payload A).
            final byte[] payloadA = "payload-alpha-v1".getBytes(StandardCharsets.UTF_8);
            Files.write(extPath, payloadA);
            execute("INSERT INTO ext_v4 VALUES ('2025-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            engine.releaseInactive();

            final DurableEpochManifest.Candidate[] cands = loadCandidates(token);
            Assert.assertTrue(cands.length >= 1);
            Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V4, cands[0].formatVersion);
            Assert.assertTrue(Files.exists(extPath));

            // Clean restart with matching disk -> 0 recovery events.
            final long eventsBeforeClean = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertEquals(eventsBeforeClean, recoveryEvents());
            Assert.assertArrayEquals(payloadA, Files.readAllBytes(extPath));

            // Step 2: Mutated / truncated / deleted mutations on _ext_state.
            // Case 2a: Mutated payload B -> restored to payload A.
            Files.write(extPath, "payload-beta-mutated-longer".getBytes(StandardCharsets.UTF_8));
            final long evBeforeMut = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertArrayEquals(payloadA, Files.readAllBytes(extPath));
            Assert.assertEquals(evBeforeMut + 1, recoveryEvents());

            // Case 2b: Truncated to 0 bytes -> restored to payload A.
            Files.write(extPath, new byte[0]);
            final long evBeforeTrunc = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertArrayEquals(payloadA, Files.readAllBytes(extPath));
            Assert.assertEquals(evBeforeTrunc + 1, recoveryEvents());

            // Case 2c: Deleted -> restored to payload A.
            Files.delete(extPath);
            final long evBeforeDel = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertArrayEquals(payloadA, Files.readAllBytes(extPath));
            Assert.assertEquals(evBeforeDel + 1, recoveryEvents());

            // Step 3: 0-byte extension file round-trip & restore.
            Files.write(extPath, new byte[0]);
            execute("INSERT INTO ext_v4 VALUES ('2025-01-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            engine.releaseInactive();

            final long evBeforeCleanZero = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertEquals(evBeforeCleanZero, recoveryEvents());
            Assert.assertEquals(0, Files.readAllBytes(extPath).length);

            Files.write(extPath, "non-empty".getBytes(StandardCharsets.UTF_8));
            final long evBeforeRestoreZero = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertEquals(0, Files.readAllBytes(extPath).length);
            Assert.assertEquals(evBeforeRestoreZero + 1, recoveryEvents());
        });
    }

    @Test
    public void testV4AbsentEntryDeletesStrayExtensionFileOnRecovery() throws Exception {
        assertMemoryLeak(() -> {
            final String absentFile = "_ext_absent";
            final RecordingExtension ext = new RecordingExtension(EXT_FILE, absentFile);
            ACTIVE_EXTENSION.set(ext);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "true");

            execute("CREATE TABLE ext_absent_del (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("ext_absent_del");
            final java.nio.file.Path tableDir = Paths.get(configuration.getDbRoot(), token.getDirName());
            final java.nio.file.Path presentPath = tableDir.resolve(EXT_FILE);
            final java.nio.file.Path absentPath = tableDir.resolve(absentFile);
            final byte[] payload = "present-payload".getBytes(StandardCharsets.UTF_8);
            Files.write(presentPath, payload);

            execute("INSERT INTO ext_absent_del VALUES ('2025-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            engine.releaseInactive();

            final DurableEpochManifest.Candidate[] cands = loadCandidates(token);
            Assert.assertTrue(cands.length >= 1);
            Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V4, cands[0].formatVersion);
            Assert.assertFalse(Files.exists(absentPath));

            // Create a stray file after the save point; recovery must delete it because the v4 section recorded -1.
            Files.write(absentPath, "stray-after-savepoint".getBytes(StandardCharsets.UTF_8));
            final long evBefore = recoveryEvents();
            new RecoveryCoordinator(engine).recover();
            Assert.assertFalse("stray absent extension file must be deleted on recovery", Files.exists(absentPath));
            Assert.assertArrayEquals(payload, Files.readAllBytes(presentPath));
            Assert.assertEquals(evBefore + 1, recoveryEvents());
        });
    }

    @Test
    public void testV3ToV4UpgradeAtOpenAndOnLazyCreate() throws Exception {
        assertMemoryLeak(() -> {
            final RecordingExtension ext = new RecordingExtension(EXT_FILE);
            ACTIVE_EXTENSION.set(ext);
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
            node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_FLUSH_ON_CLOSE, "false");

            // Part 1: v3 table at (seqTxn=0, txn=0) gains _ext_state before TableWriter opens at the exact same cut.
            execute("CREATE TABLE ext_upgrade_open (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken openToken = engine.verifyTableName("ext_upgrade_open");
            final DurableEpochManifest.Candidate[] initialCands = loadCandidates(openToken);
            Assert.assertEquals(1, initialCands.length);
            Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, initialCands[0].formatVersion);

            final java.nio.file.Path openExtPath = Paths.get(configuration.getDbRoot(), openToken.getDirName(), EXT_FILE);
            Files.write(openExtPath, "created-before-open".getBytes(StandardCharsets.UTF_8));
            try (TableWriter writer = getWriter(openToken)) {
                Assert.assertNotNull(writer);
            }
            final DurableEpochManifest.Candidate[] upgradedAtOpen = loadCandidates(openToken);
            Assert.assertTrue(upgradedAtOpen.length >= 1);
            for (DurableEpochManifest.Candidate cand : upgradedAtOpen) {
                Assert.assertEquals("all surviving manifests must upgrade to v4 at writer open",
                        DurableEpochManifest.FORMAT_VERSION_V4, cand.formatVersion);
            }

            // Part 2: already-open v3 writer lazily creates _ext_state via PreTxnCommitAction during WAL apply.
            execute("CREATE TABLE ext_upgrade_lazy (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken lazyToken = engine.verifyTableName("ext_upgrade_lazy");
            final java.nio.file.Path lazyExtPath = Paths.get(configuration.getDbRoot(), lazyToken.getDirName(), EXT_FILE);
            // Warm the pooled TableWriter while the table is still v3 with no extension file.
            execute("INSERT INTO ext_upgrade_lazy VALUES ('2025-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            for (DurableEpochManifest.Candidate cand : loadCandidates(lazyToken)) {
                Assert.assertEquals(DurableEpochManifest.FORMAT_VERSION_V3, cand.formatVersion);
            }

            ext.lazyCreatePath = lazyExtPath;
            try (io.questdb.cairo.wal.WalWriter walWriter = engine.getWalWriter(lazyToken)) {
                final TableWriter.Row row = walWriter.newRow(parseFloorPartialTimestamp("2025-01-02T00:00:00.000000Z"));
                row.putLong(1, 2L);
                row.append();
                walWriter.commitRemoteData(1L, 1L, io.questdb.std.Numbers.LONG_NULL);
            }
            drainWalQueue();

            // Even with flush-on-close disabled and writer still pooled, manifests must already be upgraded to v4.
            final DurableEpochManifest.Candidate[] upgradedLazy = loadCandidates(lazyToken);
            Assert.assertTrue(upgradedLazy.length >= 1);
            for (DurableEpochManifest.Candidate cand : upgradedLazy) {
                Assert.assertEquals("lazy PreTxnCommitAction creation must upgrade all surviving manifests to v4",
                        DurableEpochManifest.FORMAT_VERSION_V4, cand.formatVersion);
            }
        });
    }

    private static byte[] buildExtEntryPayload(String[] names, byte[][] contents) {
        int size = Integer.BYTES;
        for (int i = 0; i < names.length; i++) {
            size += Integer.BYTES + names[i].length() + Long.BYTES + contents[i].length;
        }
        final byte[] out = new byte[size];
        int pos = 0;
        putIntLE(out, pos, names.length);
        pos += Integer.BYTES;
        for (int i = 0; i < names.length; i++) {
            final String name = names[i];
            putIntLE(out, pos, name.length());
            pos += Integer.BYTES;
            for (int c = 0; c < name.length(); c++) {
                out[pos++] = (byte) name.charAt(c);
            }
            putLongLE(out, pos, contents[i].length);
            pos += Long.BYTES;
            System.arraycopy(contents[i], 0, out, pos, contents[i].length);
            pos += contents[i].length;
        }
        return out;
    }

    private static byte[] buildRawSingleEntry(String name, long declaredDataSize, byte[] actualData) {
        final byte[] out = new byte[Integer.BYTES + Integer.BYTES + name.length() + Long.BYTES + actualData.length];
        int pos = 0;
        putIntLE(out, pos, 1);
        pos += Integer.BYTES;
        putIntLE(out, pos, name.length());
        pos += Integer.BYTES;
        for (int c = 0; c < name.length(); c++) {
            out[pos++] = (byte) name.charAt(c);
        }
        putLongLE(out, pos, declaredDataSize);
        pos += Long.BYTES;
        System.arraycopy(actualData, 0, out, pos, actualData.length);
        return out;
    }

    private static long checksum(byte[] bytes, int offset, int len) {
        final long buf = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < len; i++) {
                Unsafe.getUnsafe().putByte(buf + i, bytes[offset + i]);
            }
            return TableUtils.calculateCvAreaChecksum(buf, len);
        } finally {
            Unsafe.free(buf, len, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static byte[] intBytes(int v) {
        final byte[] b = new byte[4];
        putIntLE(b, 0, v);
        return b;
    }

    private static void putIntLE(byte[] buf, int offset, int value) {
        buf[offset] = (byte) value;
        buf[offset + 1] = (byte) (value >>> 8);
        buf[offset + 2] = (byte) (value >>> 16);
        buf[offset + 3] = (byte) (value >>> 24);
    }

    private static void putLongLE(byte[] buf, int offset, long value) {
        for (int i = 0; i < 8; i++) {
            buf[offset + i] = (byte) (value >>> (8 * i));
        }
    }

    private static int readIntLE(byte[] buf, int offset) {
        return (buf[offset] & 0xFF)
                | ((buf[offset + 1] & 0xFF) << 8)
                | ((buf[offset + 2] & 0xFF) << 16)
                | ((buf[offset + 3] & 0xFF) << 24);
    }

    private static long readLongLE(byte[] buf, int offset) {
        long v = 0;
        for (int i = 0; i < 8; i++) {
            v |= ((long) (buf[offset + i] & 0xFF)) << (8 * i);
        }
        return v;
    }

    private static void resignHeader(byte[] manifest) {
        putLongLE(manifest, BODY_SIZE, TableUtils.SNAPSHOT_CHECKSUM_MAGIC);
        putLongLE(manifest, BODY_SIZE + 8, checksum(manifest, 0, BODY_SIZE));
    }

    private static byte[] withSignedExtPayload(byte[] original, int extOffset, byte[] extPayload) {
        final int extSize = extPayload.length + 16;
        final byte[] out = new byte[extOffset + extSize];
        System.arraycopy(original, 0, out, 0, extOffset);
        System.arraycopy(extPayload, 0, out, extOffset, extPayload.length);
        putLongLE(out, extOffset + extPayload.length, TableUtils.SNAPSHOT_CHECKSUM_MAGIC);
        putLongLE(out, extOffset + extPayload.length + 8, checksum(out, extOffset, extPayload.length));
        putIntLE(out, OFFSET_EXT_SIZE, extSize);
        resignHeader(out);
        return out;
    }

    private void assertManifestSectionInvalid(
            TableToken token,
            DurableEpochManifest.Candidate cand,
            java.nio.file.Path mPath,
            byte[] badManifest,
            String label
    ) throws Exception {
        Files.write(mPath, badManifest);
        Assert.assertFalse("corrupt v4 manifest must be rejected: " + label, validateCandidate(token, cand));
    }

    private boolean hasCandidateForGen(TableToken token, int gen) {
        for (DurableEpochManifest.Candidate c : loadCandidates(token)) {
            if (c.generation == gen) {
                return true;
            }
        }
        return false;
    }

    private DurableEpochManifest.Candidate[] loadCandidates(TableToken token) {
        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            return DurableEpochManifest.loadCandidates(configuration.getFilesFacade(), p, p.size(), token.getTableId());
        }
    }

    private java.nio.file.Path manifestPath(TableToken token, int generation) {
        return Paths.get(configuration.getDbRoot(), token.getDirName(), DurableEpochManifest.FILE_NAME + "." + generation);
    }

    private long recoveryEvents() {
        return TestUtils.getMetricValue(engine, "questdb_wal_adaptive_recovery_events_total");
    }

    private boolean validateCandidate(TableToken token, DurableEpochManifest.Candidate cand) {
        try (Path p = new Path()) {
            p.of(configuration.getDbRoot()).concat(token);
            return DurableEpochManifest.validateSections(
                    configuration,
                    token,
                    p,
                    p.size(),
                    cand.generation,
                    cand.epochSeqTxn,
                    cand.epochTxn
            );
        }
    }

    private static final class DelegatingExtension implements TableDefinitionExtension {
        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
            ACTIVE_EXTENSION.get().convertDefinitionFiles(ff, path, dirLen, tableToken, structure, commitMode);
        }

        @Override
        public ReadOnlyObjList<String> getAdaptiveSnapshotFileNames() {
            return ACTIVE_EXTENSION.get().getAdaptiveSnapshotFileNames();
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return ACTIVE_EXTENSION.get().getDefinitionFileNames();
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return ACTIVE_EXTENSION.get().getTablesColumnNames();
        }

        @Override
        public Reader newReader() {
            return ACTIVE_EXTENSION.get().newReader();
        }

        @Override
        public void onBeforeRemoteSourceTxnCommit(
                TableToken tableToken,
                long committedSeqTxn,
                long targetSeqTxn,
                long sourceEpoch,
                long sourceTxn,
                long sourceCommitTs,
                int commitMode
        ) {
            ACTIVE_EXTENSION.get().onBeforeRemoteSourceTxnCommit(
                    tableToken,
                    committedSeqTxn,
                    targetSeqTxn,
                    sourceEpoch,
                    sourceTxn,
                    sourceCommitTs,
                    commitMode
            );
        }

        @Override
        public void reconcileUncommittedDefinitionFiles(
                FilesFacade ff,
                Path tableDirPath,
                int dirLen,
                TableToken tableToken,
                long committedSeqTxn,
                int commitMode
        ) {
            ACTIVE_EXTENSION.get().reconcileUncommittedDefinitionFiles(ff, tableDirPath, dirLen, tableToken, committedSeqTxn, commitMode);
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
            ACTIVE_EXTENSION.get().writeDefinitionFiles(ff, path, dirLen, tableToken, structure, commitMode);
        }
    }

    private static final class RecordingExtension implements TableDefinitionExtension {
        private final ObjList<String> adaptiveFiles = new ObjList<>();
        private volatile java.nio.file.Path lazyCreatePath;

        private RecordingExtension(String... files) {
            for (String f : files) {
                adaptiveFiles.add(f);
            }
        }

        @Override
        public void onBeforeRemoteSourceTxnCommit(
                TableToken tableToken,
                long committedSeqTxn,
                long targetSeqTxn,
                long sourceEpoch,
                long sourceTxn,
                long sourceCommitTs,
                int commitMode
        ) {
            final java.nio.file.Path target = lazyCreatePath;
            if (target != null && !Files.exists(target)) {
                try {
                    Files.write(target, "lazy-ext-state".getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }

        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
        }

        @Override
        public ReadOnlyObjList<String> getAdaptiveSnapshotFileNames() {
            return adaptiveFiles;
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return TableDefinitionExtension.NONE.getDefinitionFileNames();
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return TableDefinitionExtension.NONE.getTablesColumnNames();
        }

        @Override
        public Reader newReader() {
            return Reader.NONE;
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
        }
    }
}
