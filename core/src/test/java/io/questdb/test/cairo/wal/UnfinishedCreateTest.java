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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SymbolCountProvider;
import io.questdb.cairo.TableFlagResolver;
import io.questdb.cairo.TableNameRegistry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.seq.TableTransactionLog;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * A CREATE that fails or is cut off leaves no directory that holds the name or that a later start takes for a table.
 * Each kind of object runs over both formats of the sequencer's log.
 */
public class UnfinishedCreateTest extends AbstractCairoTest {
    private static final int ERRNO_NO_DESCRIPTORS = 24;
    private static final int ERRNO_NO_MEMORY = 12;
    private static final int ERRNO_NO_SPACE = 28;
    // version, max txn, creation time, part size
    private static final int LOG_HEADER_FIELDS_SIZE = 24;
    private static final int LOG_HEADER_SIZE = 76;
    // where an open writes its hint
    private static final int LOG_UNSYNCED_FROM_OFFSET = 40;

    @Test
    public void testCutOffCreateIsRemovedAtTheNextStart() throws Exception {
        // Copies the database before each file operation of the CREATE, which is what a kill at that point leaves.
        assertMemoryLeak(() -> {
            for (Kind kind : Kind.values()) {
                for (int partTxnCount = 0; partTxnCount < 11; partTxnCount += 10) {
                    final String context = kind + ", partTxnCount=" + partTxnCount;
                    final StepFacade facade = new StepFacade();
                    final File root = temp.newFolder();
                    final List<File> images = new ArrayList<>();
                    try (CairoEngine engine = start(configuration(root, facade, partTxnCount))) {
                        createBase(engine);
                        final String[] last = {""};
                        final Runnable copy = () -> {
                            final String fingerprint = fingerprint(root);
                            if (!fingerprint.equals(last[0])) {
                                last[0] = fingerprint;
                                images.add(copy(root));
                            }
                        };
                        facade.arm(Integer.MAX_VALUE, false, copy);
                        try {
                            engine.execute(kind.createSql);
                        } finally {
                            facade.disarm();
                        }
                        // the statement has returned: this one must keep the table
                        images.add(copy(root));
                    }
                    Assert.assertTrue(context + ", images=" + images.size(), images.size() > 10);

                    int removedCount = 0;
                    for (int i = 0, n = images.size(); i < n; i++) {
                        final File image = images.get(i);
                        final int dirCount = tableDirs(image).size();
                        try (CairoEngine engine = start(configuration(image, TestFilesFacadeImpl.INSTANCE, partTxnCount))) {
                            final String step = context + ", image=" + i + " of " + n;
                            assertBaseIntact(step, engine);
                            final boolean isCreated = engine.getTableTokenIfExists("x") != null;
                            if (isCreated) {
                                engine.execute(kind.dropSql);
                                drain(engine);
                            } else {
                                Assert.assertNotEquals(step, n - 1, i);
                                for (File dir : tableDirs(image)) {
                                    Assert.assertFalse(step, new File(dir, "_txn").exists());
                                }
                                removedCount += dirCount - tableDirs(image).size();
                            }
                            assertCreateWorks(step, engine, kind);
                        }
                        TestUtils.removeTestPath(image.getAbsolutePath());
                    }
                    Assert.assertTrue(context, removedCount > 0);
                }
            }
        });
    }

    @Test
    public void testFailedCreateLeavesNothing() throws Exception {
        assertMemoryLeak(() -> {
            for (Kind kind : Kind.values()) {
                testFailedCreate(kind, 0, false);
                testFailedCreate(kind, 10, false);
            }
        });
    }

    @Test
    public void testFailedCreateInVolumeLeavesNothing() throws Exception {
        Assume.assumeFalse(Os.isWindows()); // no volumes there
        assertMemoryLeak(() -> {
            final StepFacade facade = new StepFacade();
            final File root = temp.newFolder();
            final File volume = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, facade, 0);
            try (Path path = new Path()) {
                configuration.getVolumeDefinitions().of("vol->" + volume.getAbsolutePath(), path, root.getAbsolutePath());
            }
            try (CairoEngine engine = start(configuration)) {
                int failedCount = 0;
                for (int step = 0; ; step++) {
                    final EventCounter events = new EventCounter();
                    engine.setWalListener(events.walListener);
                    boolean isFailed = false;
                    facade.arm(step, false, null);
                    try {
                        engine.execute(Kind.TABLE.createSql + " IN VOLUME vol");
                    } catch (SqlException | CairoException | CairoError e) {
                        isFailed = true;
                    } finally {
                        facade.disarm();
                    }
                    if (!facade.isFaultHit) {
                        Assert.assertFalse(isFailed);
                        assertCreated("in volume", engine, Kind.TABLE);
                        Assert.assertEquals(1, listFiles(volume).length);
                        break;
                    }
                    if (isFailed) {
                        failedCount++;
                        Assert.assertNull(engine.getTableTokenIfExists("x"));
                    } else {
                        engine.execute(Kind.TABLE.dropSql);
                    }
                    drain(engine);
                    if (events.walDropped > 0) {
                        // WalPurgeJob deletes the link of a dropped table only.
                        for (File dir : listFiles(volume)) {
                            TestUtils.removeTestPath(dir.getAbsolutePath());
                        }
                    }
                    Assert.assertEquals("step=" + step, 0, listFiles(volume).length);
                    for (String name : Objects.requireNonNull(root.list())) {
                        Assert.assertFalse("step=" + step + ", left " + name, name.matches("x~\\d+"));
                    }
                }
                Assert.assertTrue("failed=" + failedCount, failedCount > 10);
            }
        });
    }

    @Test
    public void testFailedCreateThatCannotRemoveItsDirectory() throws Exception {
        assertMemoryLeak(() -> {
            for (Kind kind : Kind.values()) {
                testFailedCreate(kind, 0, true);
                testFailedCreate(kind, 10, true);
            }
        });
    }

    @Test
    public void testHoldsNothing() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            try (CairoEngine engine = start(configuration(root, TestFilesFacadeImpl.INSTANCE, 0))) {
                engine.execute(Kind.TABLE.createSql);
            }
            final File dir = tableDirs(root).get(0);
            assertHoldsNothing("written log", false, dir);
            write(dir, "txn_seq/_txnlog", openedZeroLog());
            assertHoldsNothing("zeros, opened once", true, dir);
            delete(dir, "txn_seq/_txnlog");
            assertHoldsNothing("missing log", true, dir);

            commitTxn(dir, 1, 0);
            assertHoldsNothing("applied transaction", false, dir);
            commitTxn(dir, 0, 1);
            assertHoldsNothing("transaction in the lag", false, dir);
            commitTxn(dir, 0, -1);
            assertHoldsNothing("unordered transaction in the lag", false, dir);
            commitTxn(dir, 0, 0);
            assertHoldsNothing("nothing applied", true, dir);

            write(dir, "_convert", new byte[]{1});
            assertHoldsNothing("pending conversion", false, dir);
            delete(dir, "_convert");

            // rows that were committed but not applied, beside a header of zeros that a power loss left
            mkdir(dir, "wal12");
            assertHoldsNothing("WAL", false, dir);
            write(dir, "txn_seq/_txnlog", new byte[4096]);
            assertHoldsNothing("WAL beside a zero header", false, dir);
            delete(dir, "txn_seq/_txnlog");
            TestUtils.removeTestPath(new File(dir, "wal12").getAbsolutePath());
            write(dir, "wal12", new byte[1]);
            mkdir(dir, "wal");
            mkdir(dir, "wal1x");
            assertHoldsNothing("no WAL directory", true, dir);
            final FilesFacade unlistable = new TestFilesFacadeImpl() {
                @Override
                public long findFirst(LPSZ path) {
                    throw CairoException.critical(13).put("could not list");
                }
            };
            assertHoldsNothing("the directory cannot be listed", false, dir, unlistable);

            final FilesFacade denied = new TestFilesFacadeImpl() {
                private boolean isDenied;

                @Override
                public int errno() {
                    return isDenied ? 13 : super.errno();
                }

                @Override
                public long length(LPSZ name) {
                    isDenied = Utf8s.endsWithAscii(name, "_txn");
                    return isDenied ? -1 : super.length(name);
                }
            };
            assertHoldsNothing("_txn cannot be looked up", false, dir, denied);

            delete(dir, "_txn");
            assertHoldsNothing("missing _txn", true, dir);
            write(dir, "_txn", new byte[4096]);
            assertHoldsNothing("unwritten _txn", true, dir);
            final byte[] damaged = new byte[4096];
            damaged[4095] = 1;
            write(dir, "_txn", damaged);
            assertHoldsNothing("damaged _txn", false, dir);

            assertHoldsNothing("a file of the database root", true, new File(root, "_tab_index.d"));

            // as a table that is about to become a WAL table
            final File nonWalRoot = temp.newFolder();
            try (CairoEngine engine = start(configuration(nonWalRoot, TestFilesFacadeImpl.INSTANCE, 0))) {
                engine.execute("CREATE TABLE x (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                assertHoldsNothing("no rows", true, tableDirs(nonWalRoot).get(0));
                engine.execute("INSERT INTO x VALUES (0)");
                assertHoldsNothing("rows without a transaction", false, tableDirs(nonWalRoot).get(0));
            }
        });
    }

    @Test
    public void testIsUnwritten() throws Exception {
        assertMemoryLeak(() -> {
            final File dir = temp.newFolder();
            final File log = new File(dir, "_txnlog");
            try (Path path = new Path()) {
                path.of(dir.getAbsolutePath());
                final int pathLen = path.size();
                Assert.assertTrue("missing", TableTransactionLog.isUnwritten(TestFilesFacadeImpl.INSTANCE, path));
                for (int size : new int[]{0, 1, LOG_HEADER_FIELDS_SIZE - 1, LOG_HEADER_FIELDS_SIZE, 30, LOG_HEADER_SIZE, 4096}) {
                    Files.write(log.toPath(), new byte[size]);
                    Assert.assertTrue("size=" + size, TableTransactionLog.isUnwritten(TestFilesFacadeImpl.INSTANCE, path));
                    Assert.assertEquals(pathLen, path.size());
                }
                for (int offset : new int[]{0, 4, 12, 20, LOG_HEADER_FIELDS_SIZE - 1}) {
                    final byte[] bytes = new byte[offset + 1];
                    bytes[offset] = 1;
                    Files.write(log.toPath(), bytes);
                    Assert.assertFalse("offset=" + offset, TableTransactionLog.isUnwritten(TestFilesFacadeImpl.INSTANCE, path));
                }
                for (int offset : new int[]{LOG_HEADER_FIELDS_SIZE, LOG_UNSYNCED_FROM_OFFSET, LOG_HEADER_SIZE}) {
                    final byte[] bytes = new byte[4096];
                    bytes[offset] = 1;
                    Files.write(log.toPath(), bytes);
                    Assert.assertTrue("offset=" + offset, TableTransactionLog.isUnwritten(TestFilesFacadeImpl.INSTANCE, path));
                }

                path.concat("_txnlog");
                Assert.assertTrue("a file in place of the directory", TableTransactionLog.isUnwritten(TestFilesFacadeImpl.INSTANCE, path));
                path.trimTo(pathLen);

                final FilesFacade unreadable = new TestFilesFacadeImpl() {
                    @Override
                    public long openRONoCache(LPSZ name) {
                        return -1;
                    }
                };
                Assert.assertFalse("an I/O error counts as written", TableTransactionLog.isUnwritten(unreadable, path));
                Files.delete(log.toPath());
                final FilesFacade denied = new TestFilesFacadeImpl() {
                    @Override
                    public int errno() {
                        return 13;
                    }
                };
                Assert.assertFalse("a file that cannot be looked up counts as written", TableTransactionLog.isUnwritten(denied, path));
            }
        });
    }

    @Test
    public void testStartKeepsWhatHoldsSomething() throws Exception {
        assertMemoryLeak(() -> {
            assertStart("intact", 0, false, dir -> {
            });
            assertStart("intact, V2", 10, false, dir -> {
            });
            // a power loss took the header of a table whose CREATE returned
            assertStart("zero header beside the WAL id counter", 0, false, dir -> write(dir, "txn_seq/_txnlog", new byte[4096]));
            assertStart("the same, opened once", 0, false, dir -> write(dir, "txn_seq/_txnlog", openedZeroLog()));
            assertStart("damaged header", 0, false, dir -> write(dir, "txn_seq/_txnlog", new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 1}));
            assertStart("pending conversion", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                write(dir, "_convert", new byte[]{1});
            });
            assertStart("non-WAL metadata", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                final byte[] meta = Files.readAllBytes(new File(dir, "_meta").toPath());
                Assert.assertEquals(1, meta[(int) TableUtils.META_OFFSET_WAL_ENABLED]);
                meta[(int) TableUtils.META_OFFSET_WAL_ENABLED] = 0;
                write(dir, "_meta", meta);
            });
            assertStart("missing metadata", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                delete(dir, "_meta");
            });
            assertStart("partition", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                mkdir(dir, "2024-01-01");
            });
            assertStart("WAL", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                mkdir(dir, "wal1");
            });
            assertStart("parts of a V2 log", 10, false, dir -> delete(dir, "txn_seq/_txnlog"));
            assertStart("damaged _txn", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                final byte[] bytes = new byte[4096];
                bytes[4095] = 1;
                write(dir, "_txn", bytes);
            });
            assertStart("read-only instance", 0, false, true, false, dir -> delete(dir, "txn_seq/_txnlog"));
            assertStart("rows in _txn", 0, false, false, true, dir -> {
                delete(dir, "txn_seq/_txnlog");
                removeDataDirs(dir);
            });
            assertStart("transaction in the lag", 0, false, dir -> {
                delete(dir, "txn_seq/_txnlog");
                commitTxn(dir, 0, 1);
            });
            assertStart("V2 header with transactions, without parts", 10, false, false, true, dir -> {
                TestUtils.removeTestPath(new File(dir, "txn_seq/_txn_parts").getAbsolutePath());
                removeDataDirs(dir);
                write(dir, "_txn", new byte[0]);
            });
            final DirChange loseTransactions = dir -> {
                TestUtils.removeTestPath(new File(dir, "txn_seq/_txn_parts").getAbsolutePath());
                removeDataDirs(dir);
                final byte[] log = Files.readAllBytes(new File(dir, "txn_seq/_txnlog").toPath());
                Arrays.fill(log, 4, 12, (byte) 0);
                write(dir, "txn_seq/_txnlog", log);
            };
            assertStart("V2 header without parts beside rows", 10, false, false, true, loseTransactions);
            assertStart("V2 header without parts and WAL id counter beside rows", 10, false, false, true, dir -> {
                loseTransactions.apply(dir);
                delete(dir, "txn_seq/_wal_index.d");
            });
            assertStart("V2 header without parts, transaction in the lag", 10, false, dir -> {
                deleteEmptyPartsDir(dir);
                commitTxn(dir, 0, 1);
            });
            assertStart("V2 header without parts and _txn", 10, false, dir -> {
                deleteEmptyPartsDir(dir);
                delete(dir, "_txn");
            });
            assertStart("V2 header without parts, unwritten _txn", 10, false, dir -> {
                deleteEmptyPartsDir(dir);
                write(dir, "_txn", new byte[0]);
            });
        });
    }

    @Test
    public void testStartCompletesCutOffLogThatWasOpened() throws Exception {
        // A CREATE that was cut off before the parts directory. An open wrote the WAL id counter and failed, on a version
        // that did not remove the table.
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, TestFilesFacadeImpl.INSTANCE, 10);
            try (CairoEngine engine = start(configuration)) {
                engine.execute(Kind.TABLE.createSql);
            }
            final File dir = tableDirs(root).get(0);
            deleteEmptyPartsDir(dir);
            delete(dir, "txn_seq/_txnlog.meta.d");
            delete(dir, "txn_seq/_txnlog.meta.i");
            try (CairoEngine engine = start(configuration)) {
                assertRowCount("listed", 0, engine, "x");
                engine.execute("ALTER TABLE x ADD COLUMN y INT");
                engine.execute("INSERT INTO x VALUES (0, 'a', 1, 2)");
                drain(engine);
                assertQuery("written", engine, "SELECT v, y FROM x", "v\ty\n1\t2\n");
                engine.execute(Kind.TABLE.dropSql);
            }
        });
    }

    @Test
    public void testStartKeepsConvertedTableWithStaleRegistryEntry() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            try (CairoEngine engine = start(configuration(root, TestFilesFacadeImpl.INSTANCE, 0))) {
                engine.execute(Kind.TABLE.createSql);
                engine.execute("ALTER TABLE x SET TYPE BYPASS WAL");
            }
            // The next start converts the table. A kill right after it removed the request leaves this image.
            final List<File> images = new ArrayList<>();
            final FilesFacade facade = new TestFilesFacadeImpl() {
                @Override
                public boolean removeQuiet(LPSZ name) {
                    final boolean isRemoved = super.removeQuiet(name);
                    if (Utf8s.endsWithAscii(name, "_convert")) {
                        // the facade has a copy() of its own
                        images.add(UnfinishedCreateTest.copy(root));
                    }
                    return isRemoved;
                }
            };
            start(configuration(root, facade, 0)).close();
            Assert.assertEquals(1, images.size());
            final File image = images.get(0);
            final File dir = tableDirs(image).get(0);
            Assert.assertFalse(new File(dir, "_convert").exists());
            Assert.assertFalse(new File(dir, "txn_seq").exists());

            try (CairoEngine engine = start(configuration(image, TestFilesFacadeImpl.INSTANCE, 0))) {
                Assert.assertTrue(dir.exists());
                // the registry still has the type from before the conversion
                Assert.assertTrue(engine.verifyTableName("x").isWal());
                assertRowCount("killed", 0, engine, "x");
            }
        });
    }

    @Test
    public void testStartKeepsNonWalTable() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration configuration = configuration(temp.newFolder(), TestFilesFacadeImpl.INSTANCE, 0);
            try (CairoEngine engine = start(configuration)) {
                engine.execute("CREATE TABLE x (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            }
            try (CairoEngine engine = start(configuration)) {
                engine.execute("INSERT INTO x VALUES (0, 1)");
                assertRowCount("non-WAL", 1, engine, "x");
            }
        });
    }

    @Test
    public void testStartRemovesAfterTheRegistryIsCreated() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, TestFilesFacadeImpl.INSTANCE, 0);
            try (CairoEngine engine = start(configuration)) {
                engine.execute(Kind.TABLE.createSql);
            }
            final File dir = tableDirs(root).get(0);
            delete(dir, "txn_seq/_txnlog");
            // The constructor of the engine calls the method, so the result is kept outside of it.
            final AtomicBoolean wasThere = new AtomicBoolean();
            try (CairoEngine ignored = new CairoEngine(configuration) {
                @Override
                protected @NotNull TableNameRegistry createTableNameRegistry(CairoConfiguration configuration, TableFlagResolver tableFlagResolver) {
                    final TableNameRegistry registry = super.createTableNameRegistry(configuration, tableFlagResolver);
                    wasThere.set(dir.exists());
                    return registry;
                }
            }) {
                Assert.assertTrue(wasThere.get());
                Assert.assertFalse(dir.exists());
            }
        });
    }

    @Test
    public void testStartRemovesWhatHoldsNothing() throws Exception {
        assertMemoryLeak(() -> {
            assertStart("missing log", 0, true, dir -> delete(dir, "txn_seq/_txnlog"));
            assertStart("empty log", 0, true, dir -> write(dir, "txn_seq/_txnlog", new byte[0]));
            assertStart("zero header", 0, true, dir -> {
                write(dir, "txn_seq/_txnlog", new byte[4096]);
                delete(dir, "txn_seq/_wal_index.d");
            });
            assertStart("missing sequencer directory", 0, true, dir -> TestUtils.removeTestPath(new File(dir, "txn_seq").getAbsolutePath()));
            assertStart("V2 header without parts and WAL id counter", 10, true, dir -> {
                deleteEmptyPartsDir(dir);
                delete(dir, "txn_seq/_wal_index.d");
            });
            assertStart("unwritten _txn", 0, true, dir -> {
                delete(dir, "txn_seq/_txnlog");
                write(dir, "_txn", new byte[8192]);
            });
            assertStart("empty _txn", 0, true, dir -> {
                delete(dir, "txn_seq/_txnlog");
                write(dir, "_txn", new byte[0]);
            });
            assertStart("missing _txn", 0, true, dir -> {
                delete(dir, "txn_seq/_txnlog");
                delete(dir, "_txn");
            });
        });
    }

    @Test
    public void testStartRemovesLeftoverBesideTheRepeatedTable() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, TestFilesFacadeImpl.INSTANCE, 0);
            try (CairoEngine engine = start(configuration)) {
                engine.execute(Kind.TABLE.createSql);
                engine.execute("INSERT INTO x VALUES (0, 'a', 1)");
                drain(engine);
            }
            final File leftover = createLeftover(root);

            try (CairoEngine engine = start(configuration)) {
                Assert.assertFalse(leftover.exists());
                assertRowCount("live table", 1, engine, "x");
            }
        });
    }

    @Test
    public void testStartRestoresLostPartsDirectory() throws Exception {
        // What a copy that drops empty directories leaves of a table without transactions.
        assertMemoryLeak(() -> {
            for (int commitMode : new int[]{CommitMode.NOSYNC, CommitMode.ADAPTIVE, CommitMode.SYNC}) {
                for (Kind kind : Kind.values()) {
                    if (kind == Kind.TABLE_AS_SELECT) {
                        continue; // its rows are a transaction
                    }
                    final String context = kind + ", commitMode=" + CommitMode.toString(commitMode);
                    final File root = temp.newFolder();
                    final FlushRecorder facade = new FlushRecorder();
                    final CairoConfiguration configuration = configuration(root, facade, 10, false, commitMode);
                    try (CairoEngine engine = start(configuration)) {
                        createBase(engine);
                        engine.execute(kind.createSql);
                    }
                    final File dir = tableDirs(root).get(0);
                    final File parts = new File(dir, "txn_seq/_txn_parts");
                    deleteEmptyPartsDir(dir);

                    facade.flushed.clear();
                    try (CairoEngine engine = new CairoEngine(configuration)) {
                        Assert.assertNotNull(context, engine.getTableTokenIfExists("x"));
                        Assert.assertTrue(context, parts.isDirectory());
                        for (File file : new File[]{parts, parts.getParentFile(), dir}) {
                            Assert.assertEquals(
                                    context + ", " + file + ", " + facade.flushed,
                                    commitMode != CommitMode.NOSYNC,
                                    facade.flushed.contains(file.getAbsolutePath())
                            );
                        }
                    }
                    try (CairoEngine engine = start(configuration)) {
                        assertUsable(context, engine, kind);
                    }
                    try (CairoEngine engine = start(configuration)) {
                        assertRowCount(context, kind == Kind.MAT_VIEW ? 3 : 2, engine, "base");
                        assertQueryRowCount(context, kind == Kind.TABLE ? 1 : 2, engine);
                    }
                }
            }
        });
    }

    @Test
    public void testStartRestoresLostPartsDirectoryOfConvertedTable() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, TestFilesFacadeImpl.INSTANCE, 10);
            try (CairoEngine engine = start(configuration)) {
                engine.execute("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                engine.execute("INSERT INTO x VALUES (0, 'a', 1)");
                engine.execute("ALTER TABLE x SET TYPE WAL");
            }
            try (CairoEngine engine = start(configuration)) {
                Assert.assertTrue(engine.verifyTableName("x").isWal());
            }
            final File parts;
            try (Stream<java.nio.file.Path> paths = Files.walk(root.toPath())) {
                parts = paths.filter(path -> path.endsWith("_txn_parts")).findFirst().orElseThrow().toFile();
            }
            Files.delete(parts.toPath());
            try (CairoEngine engine = start(configuration)) {
                Assert.assertTrue(parts.isDirectory());
                engine.execute("INSERT INTO x VALUES (1, 'b', 2)");
                drain(engine);
                assertQuery("converted", engine, "SELECT v FROM x", "v\n1\n2\n");
            }
        });
    }

    @Test
    public void testStartSurvivesFailedRestoreOfPartsDirectory() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final AtomicBoolean isMkdirFailing = new AtomicBoolean();
            final AtomicBoolean isFlushFailing = new AtomicBoolean();
            final long[] partsFd = {-1};
            final CairoConfiguration configuration = configuration(root, new TestFilesFacadeImpl() {
                @Override
                public void fsyncAndClose(long fd) {
                    if (fd == partsFd[0] && isFlushFailing.compareAndSet(true, false)) {
                        close(fd);
                        throw CairoException.critical(ERRNO_NO_SPACE).put("injected fsync failure");
                    }
                    super.fsyncAndClose(fd);
                }

                @Override
                public long openRONoCache(LPSZ path) {
                    final long fd = super.openRONoCache(path);
                    if (Utf8s.containsAscii(path, "_txn_parts")) {
                        partsFd[0] = fd;
                    }
                    return fd;
                }

                @Override
                public int mkdir(LPSZ path, int mode) {
                    return isMkdirFailing.get() && Utf8s.endsWithAscii(path, "_txn_parts") ? -1 : super.mkdir(path, mode);
                }
            }, 10, false, CommitMode.ADAPTIVE);
            try (CairoEngine engine = start(configuration)) {
                createBase(engine);
                engine.execute(Kind.VIEW.createSql);
            }
            final File dir = tableDirs(root).get(0);
            final File parts = new File(dir, "txn_seq/_txn_parts");
            deleteEmptyPartsDir(dir);

            isMkdirFailing.set(true);
            try (CairoEngine engine = new CairoEngine(configuration)) {
                Assert.assertNotNull(engine.getTableTokenIfExists("x"));
                assertRowCount("mkdir failed", 2, engine, "base");
                Assert.assertFalse(parts.exists());
            }
            isMkdirFailing.set(false);
            isFlushFailing.set(true);
            try (CairoEngine engine = new CairoEngine(configuration)) {
                Assert.assertNotNull(engine.getTableTokenIfExists("x"));
                Assert.assertTrue(parts.isDirectory());
                Assert.assertFalse("no flush failed", isFlushFailing.get());
            }
            try (CairoEngine engine = start(configuration)) {
                assertUsable("next start", engine, Kind.VIEW);
            }
        });
    }

    @Test
    public void testStartWithoutTheRegistryLockRemovesNothing() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, TestFilesFacadeImpl.INSTANCE, 0);
            Assert.assertTrue(configuration.getAllowTableRegistrySharedWrite());
            final File leftover;
            try (CairoEngine engine = start(configuration)) {
                engine.execute(Kind.TABLE.createSql);
                // as a CREATE of this engine that is still running
                leftover = createLeftover(root);
                try (CairoEngine other = new CairoEngine(configuration)) {
                    Assert.assertNotNull(other.getTableTokenIfExists("x"));
                    Assert.assertTrue(leftover.exists());
                }
            }
            try (CairoEngine ignored = new CairoEngine(configuration)) {
                Assert.assertFalse(leftover.exists());
            }
        });
    }

    @Test
    public void testStartWithoutTheRegistryLockRestoresNothing() throws Exception {
        assertMemoryLeak(() -> {
            final File root = temp.newFolder();
            final CairoConfiguration configuration = configuration(root, TestFilesFacadeImpl.INSTANCE, 10);
            final File parts;
            try (CairoEngine engine = start(configuration)) {
                engine.execute(Kind.TABLE.createSql);
                final File dir = tableDirs(root).get(0);
                parts = new File(dir, "txn_seq/_txn_parts");
                deleteEmptyPartsDir(dir);
                try (CairoEngine other = new CairoEngine(configuration)) {
                    Assert.assertNotNull(other.getTableTokenIfExists("x"));
                    Assert.assertFalse(parts.exists());
                }
            }
            try (CairoEngine engine = new CairoEngine(configuration(root, TestFilesFacadeImpl.INSTANCE, 10, true))) {
                Assert.assertNotNull(engine.getTableTokenIfExists("x"));
                Assert.assertFalse(parts.exists());
            }
            try (CairoEngine engine = new CairoEngine(configuration)) {
                Assert.assertNotNull(engine.getTableTokenIfExists("x"));
                Assert.assertTrue(parts.isDirectory());
            }
        });
    }

    private static void assertBaseIntact(String context, CairoEngine engine) {
        assertRowCount(context, 2, engine, "base");
    }

    private static void assertCreateWorks(String context, CairoEngine engine, Kind kind) throws SqlException {
        engine.execute(kind.createSql);
        assertCreated(context, engine, kind);
    }

    private static void assertCreated(String context, CairoEngine engine, Kind kind) throws SqlException {
        Assert.assertNotNull(context, engine.getTableTokenIfExists("x"));
        if (kind == Kind.TABLE) {
            engine.execute("INSERT INTO x VALUES (0, 'a', 1)");
            drain(engine);
            assertRowCount(context, 1, engine, "x");
        }
    }

    private static void assertHoldsNothing(String context, boolean expected, File dir) {
        assertHoldsNothing(context, expected, dir, TestFilesFacadeImpl.INSTANCE);
    }

    private static void assertHoldsNothing(String context, boolean expected, File dir, FilesFacade ff) {
        try (Path path = new Path()) {
            final int pathLen = path.of(dir.getAbsolutePath()).size();
            Assert.assertEquals(context, expected, TableTransactionLog.holdsNothing(ff, path));
            Assert.assertEquals(context, pathLen, path.size());
        }
    }

    private static void assertQuery(String context, CairoEngine engine, String sql, String expected) throws SqlException {
        try (SqlExecutionContext executionContext = TestUtils.createSqlExecutionCtx(engine)) {
            final StringSink sink = new StringSink();
            TestUtils.printSql(engine, executionContext, sql, sink);
            TestUtils.assertEquals(context, expected, sink);
        }
    }

    private static void assertQueryRowCount(String context, long expected, CairoEngine engine) throws SqlException {
        assertQuery(context, engine, "SELECT count() FROM x", "count\n" + expected + '\n');
    }

    private static void assertRowCount(String context, long expected, CairoEngine engine, String tableName) {
        try (TableReader reader = engine.getReader(tableName)) {
            Assert.assertEquals(context, expected, reader.size());
        }
    }

    private static void assertStart(String context, int partTxnCount, boolean isRemoved, DirChange change) throws Exception {
        assertStart(context, partTxnCount, isRemoved, false, false, change);
    }

    private static void assertStart(
            String context,
            int partTxnCount,
            boolean isRemoved,
            boolean isReadOnly,
            boolean hasRows,
            DirChange change
    ) throws Exception {
        final File root = temp.newFolder();
        try (CairoEngine engine = start(configuration(root, TestFilesFacadeImpl.INSTANCE, partTxnCount))) {
            engine.execute(Kind.TABLE.createSql);
            if (hasRows) {
                engine.execute("INSERT INTO x VALUES (0, 'a', 1)");
                drain(engine);
            }
        }
        final File dir = tableDirs(root).get(0);
        change.apply(dir);
        final File parts = new File(dir, "txn_seq/_txn_parts");
        final boolean hasParts = parts.exists();
        try (CairoEngine engine = new CairoEngine(configuration(root, TestFilesFacadeImpl.INSTANCE, partTxnCount, isReadOnly))) {
            Assert.assertEquals(context, !isRemoved, dir.exists());
            // damage stays visible
            Assert.assertEquals(context, !isRemoved && hasParts, parts.exists());
            // without _txn it is no table
            Assert.assertEquals(context, !isRemoved && new File(dir, "_txn").exists(), engine.getTableTokenIfExists("x") != null);
        }
    }

    // Writes the first transaction of what has no transaction yet.
    private static void assertUsable(String context, CairoEngine engine, Kind kind) throws SqlException {
        switch (kind) {
            case TABLE -> {
                assertCreated(context, engine, kind);
                assertQueryRowCount(context, 1, engine);
            }
            case VIEW -> {
                assertQueryRowCount(context, 2, engine);
                engine.execute("ALTER VIEW x AS (SELECT ts, v + 1 AS w FROM base)");
                drainWalAndViewQueues(engine);
                assertQuery(context, engine, "SELECT w FROM x", "w\n2\n3\n");
            }
            case MAT_VIEW -> {
                engine.execute("REFRESH MATERIALIZED VIEW x FULL");
                drainWalAndMatViewQueues(engine);
                assertQueryRowCount(context, 1, engine);
                engine.execute("INSERT INTO base VALUES (3_600_000_000, 'a', 1)");
                drainWalAndMatViewQueues(engine);
                assertQueryRowCount(context, 2, engine);
            }
            case LIVE_VIEW -> {
                try (LiveViewRefreshJob refreshJob = new LiveViewRefreshJob(0, engine, 1)) {
                    TestUtils.assertEventually(() -> {
                        refreshJob.run();
                        drainWalQueue(engine);
                        assertQueryRowCount(context, 2, engine);
                    });
                } catch (Exception e) {
                    throw new AssertionError(context, e);
                }
            }
            default -> throw new AssertionError(kind);
        }
    }

    private static void commitTxn(File dir, long seqTxn, int lagTxnCount) {
        final CairoConfiguration configuration = configuration(dir.getParentFile(), TestFilesFacadeImpl.INSTANCE, 0);
        try (
                Path path = new Path();
                TxWriter txWriter = new TxWriter(TestFilesFacadeImpl.INSTANCE, configuration)
        ) {
            txWriter.ofRW(path.of(dir.getAbsolutePath()).concat("_txn").$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            txWriter.setSeqTxn(seqTxn);
            txWriter.setLagTxnCount(Math.abs(lagTxnCount));
            txWriter.setLagOrdered(lagTxnCount >= 0);
            // the table has one symbol column
            final ObjList<SymbolCountProvider> symbolCounts = new ObjList<>();
            symbolCounts.add(() -> 0);
            txWriter.commit(symbolCounts);
        }
    }

    private static CairoConfiguration configuration(File root, FilesFacade ff, int partTxnCount) {
        return configuration(root, ff, partTxnCount, false);
    }

    private static CairoConfiguration configuration(File root, FilesFacade ff, int partTxnCount, boolean isReadOnly) {
        return configuration(root, ff, partTxnCount, isReadOnly, CommitMode.NOSYNC);
    }

    private static CairoConfiguration configuration(File root, FilesFacade ff, int partTxnCount, boolean isReadOnly, int commitMode) {
        return new DefaultTestCairoConfiguration(root.getAbsolutePath()) {
            @Override
            public int getCommitMode() {
                return commitMode;
            }

            @Override
            public int getDefaultSeqPartTxnCount() {
                return partTxnCount;
            }

            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public boolean isReadOnlyInstance() {
                return isReadOnly;
            }
        };
    }

    private static File copy(File root) {
        try {
            final File image = temp.newFolder();
            copy(root.toPath(), image.toPath());
            return image;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void copy(java.nio.file.Path from, java.nio.file.Path to) throws IOException {
        try (Stream<java.nio.file.Path> paths = Files.walk(from)) {
            for (java.nio.file.Path path : (Iterable<java.nio.file.Path>) paths::iterator) {
                final java.nio.file.Path target = to.resolve(from.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(path, target, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    private static void createBase(CairoEngine engine) throws SqlException {
        engine.execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        engine.execute("INSERT INTO base VALUES (0, 'a', 1), (1, 'b', 2)");
        drain(engine);
        assertBaseIntact("setup", engine);
    }

    // what a CREATE that was cut off before the sequencer leaves beside the only table
    private static File createLeftover(File root) throws IOException {
        final File leftover = new File(root, "x~1000");
        copy(tableDirs(root).get(0).toPath(), leftover.toPath());
        for (File file : listFiles(leftover)) {
            if (file.isDirectory()) {
                TestUtils.removeTestPath(file.getAbsolutePath());
            }
        }
        write(leftover, "_txn", new byte[0]);
        return leftover;
    }

    private static void delete(File dir, String name) throws IOException {
        Files.delete(new File(dir, name).toPath());
    }

    private static void deleteEmptyPartsDir(File dir) throws IOException {
        // fails when it holds a part
        delete(dir, "txn_seq/_txn_parts");
    }

    private static void drain(CairoEngine engine) {
        TestUtils.drainWalQueue(engine);
        TestUtils.drainPurgeJob(engine);
    }

    // The names, sizes and contents of what the CREATE writes.
    private static String fingerprint(File root) {
        final StringBuilder sink = new StringBuilder();
        try (Stream<java.nio.file.Path> paths = Files.walk(root.toPath())) {
            for (java.nio.file.Path path : (Iterable<java.nio.file.Path>) paths.sorted()::iterator) {
                final String name = root.toPath().relativize(path).toString();
                if (name.startsWith("x~") || name.startsWith("tables.d")) {
                    sink.append(name);
                    if (Files.isRegularFile(path)) {
                        final byte[] bytes = Files.readAllBytes(path);
                        final CRC32 crc = new CRC32();
                        crc.update(bytes);
                        sink.append(' ').append(bytes.length).append(' ').append(crc.getValue());
                    }
                    sink.append('\n');
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return sink.toString();
    }

    private static boolean isInRegistryFile(File root, String dirName) {
        try {
            for (File file : listFiles(root)) {
                if (file.getName().matches("tables\\.d\\.\\d+")
                        && new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_16LE).contains(dirName)) {
                    return true;
                }
            }
            return false;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static File[] listFiles(File dir) {
        final File[] files = dir.listFiles();
        Assert.assertNotNull(files);
        return files;
    }

    private static void mkdir(File dir, String name) {
        Assert.assertTrue(new File(dir, name).mkdir());
    }

    // a log of zeros as the engine leaves it that opens it as an empty V1 log
    private static byte[] openedZeroLog() {
        final byte[] bytes = new byte[4096];
        bytes[LOG_UNSYNCED_FROM_OFFSET] = 1;
        return bytes;
    }

    private static void removeDataDirs(File dir) {
        int count = 0;
        for (File file : listFiles(dir)) {
            if (file.isDirectory() && !file.getName().equals("txn_seq")) {
                TestUtils.removeTestPath(file.getAbsolutePath());
                count++;
            }
        }
        Assert.assertTrue(count > 0);
    }

    private static CairoEngine start(CairoConfiguration configuration) {
        final CairoEngine engine = new CairoEngine(configuration);
        try {
            engine.load();
            engine.buildViewGraphs();
            // CREATE LIVE VIEW looks up its base there
            engine.getMetadataCache().onStartupAsyncHydrator();
            return engine;
        } catch (Throwable th) {
            engine.close();
            throw th;
        }
    }

    // the directories of tables and views that were created under the name x
    private static List<File> tableDirs(File root) {
        final List<File> dirs = new ArrayList<>();
        for (File file : listFiles(root)) {
            if (file.isDirectory() && file.getName().startsWith("x~")) {
                dirs.add(file);
            }
        }
        return dirs;
    }

    private static void testFailedCreate(Kind kind, int partTxnCount, boolean isRemovalFailing) throws Exception {
        final StepFacade facade = new StepFacade();
        final File root = temp.newFolder();
        final CairoConfiguration configuration = configuration(root, facade, partTxnCount);
        CairoEngine engine = start(configuration);
        try {
            createBase(engine);
            int failedCount = 0;
            final AtomicBoolean hasFailedAtTheRegistry = new AtomicBoolean();
            for (int step = 0; ; step++) {
                final String context = kind + ", partTxnCount=" + partTxnCount + ", step=" + step + ", isRemovalFailing=" + isRemovalFailing;
                final EventCounter events = new EventCounter();
                final CairoEngine currentEngine = engine;
                final AtomicBoolean isNameReleased = new AtomicBoolean();
                events.onDdlDropped = token -> {
                    if (facade.isArmed) {
                        // The listener takes back what goes by name, so no other CREATE may have the name yet.
                        try (Path path = new Path()) {
                            if (currentEngine.getTableStatus(path, "x") != TableUtils.TABLE_RESERVED) {
                                isNameReleased.set(true);
                            }
                        }
                        if (isInRegistryFile(root, token.getDirName())) {
                            hasFailedAtTheRegistry.set(true);
                        }
                    }
                };
                engine.setWalListener(events.walListener);
                engine.setDdlListener(events.ddlListener);
                boolean isFailed = false;
                facade.arm(step, isRemovalFailing, null);
                try {
                    engine.execute(kind.createSql);
                } catch (SqlException | CairoException | CairoError e) {
                    isFailed = true;
                } finally {
                    facade.disarm();
                }
                if (!facade.isFaultHit) {
                    // Every step before this one needed the name again, so none of the failures kept it.
                    Assert.assertFalse(context, isFailed);
                    assertCreated(context, engine, kind);
                    break;
                }

                if (isFailed) {
                    failedCount++;
                    Assert.assertFalse(context, isNameReleased.get());
                    Assert.assertNull(context, engine.getTableTokenIfExists("x"));
                    // The listener that ships the WAL must hear of the drop of each table it was told of.
                    Assert.assertTrue(context, events.walDropped >= events.walCreated);
                    if (kind != Kind.TABLE_AS_SELECT) {
                        Assert.assertEquals(context, events.ddlCreated, events.ddlDropped);
                    }
                    if (isRemovalFailing) {
                        engine.close();
                        engine = start(configuration);
                        Assert.assertNull(context, engine.getTableTokenIfExists("x"));
                    }
                    drain(engine);
                    final ObjHashSet<TableToken> tokens = new ObjHashSet<>();
                    engine.getTableTokens(tokens, true);
                    for (File dir : tableDirs(root)) {
                        boolean isDropped = false;
                        for (int i = 0, n = tokens.size(); i < n; i++) {
                            final TableToken token = tokens.get(i);
                            isDropped |= token.getDirName().equals(dir.getName()) && engine.isTableDropped(token);
                        }
                        // WalPurgeJob never deletes the parts of a V2 log of a dropped table, nor the table.
                        final boolean isLeftByPurge = isDropped && new File(dir, "txn_seq/_txn_parts").exists();
                        // A removal can stop half-way. What it leaves is no table, and says nothing about a WAL.
                        final boolean isLeftByRemoval = isRemovalFailing && !new File(dir, "_txn").exists();
                        Assert.assertTrue(context + ", left " + dir, isLeftByPurge || isLeftByRemoval);
                    }
                    assertBaseIntact(context, engine);
                } else {
                    engine.execute(kind.dropSql);
                    // The number of steps depends on what the engine has open, so do the same as after a failure.
                    // Otherwise the next CREATE can skip a step.
                    if (isRemovalFailing) {
                        engine.close();
                        engine = start(configuration);
                    }
                    drain(engine);
                    assertBaseIntact(context, engine);
                }
            }
            Assert.assertTrue(kind + ", failed=" + failedCount, failedCount > 10);
            Assert.assertTrue(kind.toString(), hasFailedAtTheRegistry.get());
        } finally {
            engine.close();
        }
    }

    private static void write(File dir, String name, byte[] bytes) throws IOException {
        Files.write(new File(dir, name).toPath(), bytes);
    }

    private enum Kind {
        LIVE_VIEW(
                "CREATE LIVE VIEW x FLUSH EVERY 100ms START FROM BEGINNING AS " +
                        "SELECT ts, sym, v, sum(v) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS s FROM base",
                "DROP LIVE VIEW x"
        ),
        MAT_VIEW("CREATE MATERIALIZED VIEW x AS (SELECT ts, sum(v) s FROM base SAMPLE BY 1h) PARTITION BY DAY", "DROP MATERIALIZED VIEW x"),
        TABLE("CREATE TABLE x (ts TIMESTAMP, sym SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL", "DROP TABLE x"),
        TABLE_AS_SELECT("CREATE TABLE x AS (SELECT * FROM base) TIMESTAMP(ts) PARTITION BY DAY WAL", "DROP TABLE x"),
        VIEW("CREATE VIEW x AS (SELECT ts, v FROM base)", "DROP VIEW x");

        private final String createSql;
        private final String dropSql;

        Kind(String createSql, String dropSql) {
            this.createSql = createSql;
            this.dropSql = dropSql;
        }
    }

    @FunctionalInterface
    private interface DirChange {
        void apply(File dir) throws IOException;
    }

    private static class EventCounter {
        private int ddlCreated;
        private int ddlDropped;
        private final DefaultDdlListener ddlListener = new DefaultDdlListener() {
            @Override
            public void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind) {
                ddlCreated++;
            }

            @Override
            public void onTableOrViewOrMatViewDropped(TableToken tableToken) {
                ddlDropped++;
                onDdlDropped.accept(tableToken);
            }
        };
        private Consumer<TableToken> onDdlDropped = token -> {
        };
        private int walCreated;
        private int walDropped;
        private final DefaultWalListener walListener = new DefaultWalListener() {
            @Override
            public void tableCreated(TableToken tableToken, long timestamp) {
                walCreated++;
            }

            @Override
            public void tableDropped(TableToken tableToken, long txn, long timestamp) {
                walDropped++;
            }
        };
    }

    private static class FlushRecorder extends TestFilesFacadeImpl {
        private final Set<String> flushed = new HashSet<>();
        private final Map<Long, String> opened = new HashMap<>();

        @Override
        public void fsyncAndClose(long fd) {
            if (opened.get(fd) instanceof String path) {
                flushed.add(new File(path).getAbsolutePath());
            }
            super.fsyncAndClose(fd);
        }

        @Override
        public long openRONoCache(LPSZ path) {
            final long fd = super.openRONoCache(path);
            opened.put(fd, Utf8s.stringFromUtf8Bytes(path));
            return fd;
        }
    }

    /**
     * Counts the file operations that need a descriptor, a mapping, space or a flush while it is armed, and fails one.
     */
    private static class StepFacade extends TestFilesFacadeImpl {
        private int errno;
        private int failAt;
        private boolean isArmed;
        private boolean isFaultHit;
        private boolean isRemovalFailing;
        private Runnable onStep;
        private int step;

        @Override
        public boolean allocate(long fd, long size) {
            return !isFailing(ERRNO_NO_SPACE) && super.allocate(fd, size);
        }

        @Override
        public int errno() {
            return errno != 0 ? errno : super.errno();
        }

        @Override
        public void fsyncAndClose(long fd) {
            if (isFailing(ERRNO_NO_SPACE)) {
                close(fd);
                throw CairoException.critical(ERRNO_NO_SPACE).put("injected fsync failure");
            }
            super.fsyncAndClose(fd);
        }

        @Override
        public long length(LPSZ name) {
            errno = 0;
            return super.length(name);
        }

        @Override
        public int mkdir(LPSZ path, int mode) {
            return isFailing(ERRNO_NO_SPACE) ? -1 : super.mkdir(path, mode);
        }

        @Override
        public int mkdirs(Path path, int mode) {
            return isFailing(ERRNO_NO_SPACE) ? -1 : super.mkdirs(path, mode);
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            return isFailing(ERRNO_NO_MEMORY) ? MAP_FAILED : super.mmap(fd, len, offset, flags, memoryTag);
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            return isFailing(ERRNO_NO_MEMORY) ? MAP_FAILED : super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
        }

        @Override
        public void msync(long addr, long len, boolean async) {
            if (isFailing(ERRNO_NO_SPACE)) {
                throw CairoException.critical(ERRNO_NO_SPACE).put("injected msync failure");
            }
            super.msync(addr, len, async);
        }

        @Override
        public long openCleanRW(LPSZ name, long size) {
            return isFailing(ERRNO_NO_DESCRIPTORS) ? -1 : super.openCleanRW(name, size);
        }

        @Override
        public long openRO(LPSZ name) {
            return isFailing(ERRNO_NO_DESCRIPTORS) ? -1 : super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ path) {
            return isFailing(ERRNO_NO_DESCRIPTORS) ? -1 : super.openRONoCache(path);
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            return isFailing(ERRNO_NO_DESCRIPTORS) ? -1 : super.openRW(name, opts);
        }

        @Override
        public long openRWExisting(LPSZ name) {
            return isFailing(ERRNO_NO_DESCRIPTORS) ? -1 : super.openRWExisting(name);
        }

        @Override
        public long openRWNoCache(LPSZ name, int opts) {
            return isFailing(ERRNO_NO_DESCRIPTORS) ? -1 : super.openRWNoCache(name, opts);
        }

        @Override
        public boolean rmdir(Path name, boolean haltOnError) {
            if (isArmed && isRemovalFailing) {
                errno = ERRNO_NO_DESCRIPTORS;
                return false;
            }
            return super.rmdir(name, haltOnError);
        }

        private void arm(int failAt, boolean isRemovalFailing, Runnable onStep) {
            this.failAt = failAt;
            this.isRemovalFailing = isRemovalFailing;
            this.onStep = onStep;
            this.step = 0;
            this.isFaultHit = false;
            this.isArmed = true;
        }

        private void disarm() {
            isArmed = false;
            errno = 0;
        }

        private boolean isFailing(int errno) {
            this.errno = 0;
            if (!isArmed) {
                return false;
            }
            if (onStep != null) {
                onStep.run();
            }
            if (step++ == failAt) {
                isFaultHit = true;
                this.errno = errno;
                return true;
            }
            return false;
        }
    }
}
