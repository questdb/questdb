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
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.pool.ViewWalWriterPool;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalListener;
import io.questdb.cairo.wal.WalLocker;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.std.FilesFacade;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.junit.Assert.*;

public class ViewWalWriterTest extends AbstractCairoTest {

    @Test
    public void testBasicViewDefinitionUpdate() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql = "select * from base_table where id > 10";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertTrue(seqTxn >= 0);
            }

            // Read back the view definition from WAL using WalEventReader
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql, viewDefInfo.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(2, readColumns.size());
                assertTrue(readColumns.contains("id"));
                assertTrue(readColumns.contains("name"));
            }
        });
    }

    @Test
    public void testCloseReleasesWalLockOnEventsTruncateFailure() throws Exception {
        final AtomicBoolean failTruncate = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean truncate(long fd, long size) {
                if (failTruncate.compareAndSet(true, false)) {
                    throw CairoException.critical(5).put("injected events truncate failure");
                }
                return super.truncate(fd, size);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            assertCloseFailsAndReleasesWalLock(
                    engine.verifyTableName("test_view"),
                    "injected events truncate failure",
                    () -> failTruncate.set(true)
            );
        });
    }

    @Test
    public void testCloseReleasesWalLockOnWalListenerFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            final TableToken viewToken = engine.verifyTableName("test_view");
            final WalListener prevListener = engine.getWalListener();
            try {
                final AtomicBoolean walClosedCalled = new AtomicBoolean();
                engine.setWalListener(new DefaultWalListener() {
                    @Override
                    public void segmentClosed(TableToken tableToken, long txn, int walId, int segmentId) {
                        throw CairoException.critical(0).put("injected segmentClosed failure");
                    }

                    @Override
                    public void walClosed(TableToken tableToken, long txn, int walId) {
                        walClosedCalled.set(true);
                    }
                });
                assertCloseFailsAndReleasesWalLock(viewToken, "injected segmentClosed failure", null);
                assertTrue("walClosed must still run after segmentClosed throws", walClosedCalled.get());

                engine.setWalListener(new DefaultWalListener() {
                    @Override
                    public void walClosed(TableToken tableToken, long txn, int walId) {
                        throw CairoException.critical(0).put("injected walClosed failure");
                    }
                });
                assertCloseFailsAndReleasesWalLock(viewToken, "injected walClosed failure", null);
            } finally {
                engine.setWalListener(prevListener);
            }
        });
    }

    @Test
    public void testEmptyDependencyColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql = "select count(*) from base_table";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            // Empty columns set
            dependencies.put("base_table", columns);

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertTrue(seqTxn >= 0);
            }

            // Read back the WAL to verify empty column set is persisted correctly
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql, viewDefInfo.getViewSql());

                // Verify that dependency exists but with empty columns
                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(0, readColumns.size());
            }
        });
    }

    @Test
    public void testGetTableToken() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                TableToken retrievedToken = writer.getTableToken();
                assertNotNull(retrievedToken);
                assertEquals(viewToken.getTableName(), retrievedToken.getTableName());
                assertTrue(retrievedToken.isView());
            }
        });
    }

    @Test
    public void testGetViewWalWriterRejectsNonViewTokens() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE MATERIALIZED VIEW mv_v AS (SELECT ts, count() cnt FROM t_wal SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    CREATE LIVE VIEW lv_v FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, a, row_number() OVER w AS rn FROM t_wal
                    WINDOW w AS (PARTITION BY a ORDER BY ts ANCHOR DAILY '00:00')
                    """);
            execute("CREATE VIEW v_ok AS (SELECT a, ts FROM t_wal)");
            execute("CREATE TABLE t_dropped (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_stale (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE VIEW v_dropped AS (SELECT a, ts FROM t_wal)");
            execute("CREATE VIEW v_stale AS (SELECT a, ts FROM t_wal)");
            drainViewQueue();

            final TableToken walToken = engine.verifyTableName("t_wal");
            final TableToken nonWalToken = engine.verifyTableName("t_nonwal");
            final TableToken mvToken = engine.verifyTableName("mv_v");
            final TableToken lvToken = engine.verifyTableName("lv_v");
            final TableToken viewToken = engine.verifyTableName("v_ok");
            final TableToken droppedTableToken = engine.verifyTableName("t_dropped");
            final TableToken staleTableToken = engine.verifyTableName("t_stale");
            final TableToken droppedViewToken = engine.verifyTableName("v_dropped");
            final TableToken staleViewToken = engine.verifyTableName("v_stale");

            execute("DROP TABLE t_dropped");
            execute("DROP TABLE t_stale");
            execute("CREATE TABLE t_stale (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("DROP VIEW v_dropped");
            execute("DROP VIEW v_stale");
            execute("CREATE VIEW v_stale AS (SELECT a, ts FROM t_wal)");
            drainViewQueue();

            final TableToken[] nonViewTokens = {walToken, nonWalToken, mvToken, lvToken};
            final long[] seqTxnBefore = new long[nonViewTokens.length];
            final int[] walDirsBefore = new int[nonViewTokens.length];
            for (int i = 0; i < nonViewTokens.length; i++) {
                final TableToken token = nonViewTokens[i];
                seqTxnBefore[i] = token.isWal() ? engine.getTableSequencerAPI().lastTxn(token) : -1L;
                walDirsBefore[i] = countWalDirs(token);
            }

            try (
                    ViewWalWriterPool directPool = new ViewWalWriterPool(configuration, engine);
                    BlockFileWriter blockFileWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                    Path path = new Path()
            ) {
                // Every non-view token kind (WAL table, BYPASS WAL table, mat view, live view)
                // must fail cleanly across engine.getViewWalWriter, engine.replaceViewDefinition,
                // direct ViewWalWriterPool.get, and direct ViewWalWriter construction.
                for (int i = 0; i < nonViewTokens.length; i++) {
                    final TableToken token = nonViewTokens[i];
                    final String expectedMessage = "table is not a view [table=" + token.getTableName() + ']';

                    assertNotAViewRejection(() -> engine.getViewWalWriter(token), expectedMessage);
                    assertNotAViewRejection(() -> directPool.get(token), expectedMessage);
                    assertNotAViewRejection(
                            () -> new ViewWalWriter(
                                    configuration,
                                    token,
                                    engine.getTableSequencerAPI(),
                                    DefaultWalDirectoryPolicy.INSTANCE,
                                    engine.getWalLocker()
                            ),
                            expectedMessage
                    );

                    try {
                        engine.replaceViewDefinition(token, "SELECT 1", getDependencies(), blockFileWriter, path);
                        fail("expected replaceViewDefinition rejection for " + token.getTableName());
                    } catch (CairoException e) {
                        assertNonCriticalNotAView(e, expectedMessage);
                    }

                    assertEquals(walDirsBefore[i], countWalDirs(token));
                    if (token.isWal()) {
                        assertEquals(seqTxnBefore[i], engine.getTableSequencerAPI().lastTxn(token));
                    }
                    assertNull(engine.getViewGraph().getViewDefinition(token));
                }
                assertTrue("direct ViewWalWriterPool must not allocate entries for non-view tokens", directPool.entries().isEmpty());

                // Precedence: dropped tokens throw tableDoesNotExist, stale tokens throw TableReferenceOutOfDateException.
                for (TableToken dropped : new TableToken[]{droppedTableToken, droppedViewToken}) {
                    try (ViewWalWriter ignored = engine.getViewWalWriter(dropped)) {
                        fail("expected tableDoesNotExist for " + dropped.getTableName());
                    } catch (CairoException e) {
                        assertTrue("expected tableDoesNotExist, got: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
                    }
                }
                for (TableToken stale : new TableToken[]{staleTableToken, staleViewToken}) {
                    try (ViewWalWriter ignored = engine.getViewWalWriter(stale)) {
                        fail("expected TableReferenceOutOfDateException for " + stale.getTableName());
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }

                // Precedence: durability poisoning beats verifyTableToken and requireViewToken on every door.
                final int viewWalDirsBeforePoison = countWalDirs(viewToken);
                final CairoError poisoned = engine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                );
                assertNotNull(poisoned);
                try {
                    for (TableToken tok : new TableToken[]{
                            viewToken, walToken, nonWalToken, mvToken, lvToken,
                            droppedTableToken, staleTableToken, droppedViewToken, staleViewToken
                    }) {
                        assertDurabilityPoisoned(() -> engine.getViewWalWriter(tok));
                    }
                    for (TableToken tok : new TableToken[]{viewToken, walToken, nonWalToken}) {
                        assertDurabilityPoisoned(() -> directPool.get(tok));
                        assertDurabilityPoisoned(() -> new ViewWalWriter(
                                configuration,
                                tok,
                                engine.getTableSequencerAPI(),
                                DefaultWalDirectoryPolicy.INSTANCE,
                                engine.getWalLocker()
                        ));
                    }
                    assertTrue("direct ViewWalWriterPool must not allocate entries while poisoned", directPool.entries().isEmpty());
                    assertEquals(viewWalDirsBeforePoison, countWalDirs(viewToken));
                } finally {
                    engine.resetDurabilityFailure();
                }

                // Positive controls after reset: regular view works across engine, pool, and direct ctor;
                // non-view tables remain healthy and writable.
                final long viewSeqBefore = engine.getTableSequencerAPI().lastTxn(viewToken);
                try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                    final long seqTxn = writer.replaceViewDefinition(
                            "SELECT a + 1 AS a, ts FROM t_wal",
                            getDependencies(),
                            ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION
                    );
                    assertTrue(seqTxn > viewSeqBefore);
                }
                try (ViewWalWriter pooled = directPool.get(viewToken)) {
                    assertNotNull(pooled);
                }
            }

            execute("INSERT INTO t_wal VALUES (1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO t_nonwal VALUES (2, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            assertQuery("SELECT a FROM t_wal").noLeakCheck().expectSize().returns("a\n1\n");
            assertQuery("SELECT a FROM t_nonwal").noLeakCheck().expectSize().returns("a\n2\n");
        });
    }

    @Test
    public void testMultipleViewDefinitionUpdates() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql1 = "select * from base_table where id > 10";
            String viewSql2 = "select * from base_table where id < 100";

            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn1 = writer.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn2 = writer.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertEquals(1, seqTxn1);
                assertEquals(2, seqTxn2);
            }

            // Read back both view definitions from WAL
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                // First view definition
                WalEventCursor eventCursor1 = walEventReader.of(path, 0);
                assertEquals(0, eventCursor1.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor1.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo1 = eventCursor1.getViewDefinitionInfo();
                assertNotNull(viewDefInfo1);
                assertEquals(viewSql1, viewDefInfo1.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies1 = viewDefInfo1.getViewDependencies();
                assertNotNull(readDependencies1);
                assertEquals(1, readDependencies1.size());
                assertTrue(readDependencies1.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns1 = readDependencies1.get("base_table");
                assertNotNull(readColumns1);
                assertEquals(2, readColumns1.size());
                assertTrue(readColumns1.contains("id"));
                assertTrue(readColumns1.contains("name"));

                // Second view definition
                WalEventCursor eventCursor2 = walEventReader.of(path, 1);
                assertEquals(1, eventCursor2.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor2.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo2 = eventCursor2.getViewDefinitionInfo();
                assertNotNull(viewDefInfo2);
                assertEquals(viewSql2, viewDefInfo2.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies2 = viewDefInfo2.getViewDependencies();
                assertNotNull(readDependencies2);
                assertEquals(1, readDependencies2.size());
                assertTrue(readDependencies2.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns2 = readDependencies2.get("base_table");
                assertNotNull(readColumns2);
                assertEquals(2, readColumns2.size());
                assertTrue(readColumns2.contains("id"));
                assertTrue(readColumns2.contains("name"));
            }
        });
    }

    @Test
    public void testOverlappingViewWalWriters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view view1 as select * from base_table");

            TableToken viewToken = engine.verifyTableName("view1");

            String viewSql1 = "select * from base_table where id > 10";
            String viewSql2 = "select * from base_table where id > 20";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId1, walId2;
            try (ViewWalWriter writer1 = engine.getViewWalWriter(viewToken);
                 ViewWalWriter writer2 = engine.getViewWalWriter(viewToken)) {

                walId1 = writer1.getWalId();
                walId2 = writer2.getWalId();

                long seqTxn11 = writer1.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn21 = writer2.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn12 = writer1.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn22 = writer2.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);

                assertEquals(1, seqTxn11);
                assertEquals(2, seqTxn21);
                assertEquals(3, seqTxn12);
                assertEquals(4, seqTxn22);
            }

            // Read back WAL events from writer1
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId1)
                        .slash().put(0); // segment 0

                // Writer1 wrote 2 view definitions
                for (int i = 0; i < 2; i++) {
                    WalEventCursor eventCursor = walEventReader.of(path, i);
                    assertEquals(i, eventCursor.getTxn());
                    assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                    WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                    assertNotNull(viewDefInfo);

                    String expectedViewSql = i == 0 ? viewSql1 : viewSql2;
                    assertEquals(expectedViewSql, viewDefInfo.getViewSql());

                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                    assertNotNull(readDependencies);
                    assertEquals(1, readDependencies.size());
                    assertTrue(readDependencies.contains("base_table"));

                    LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                    assertNotNull(readColumns);
                    assertEquals(2, readColumns.size());
                    assertTrue(readColumns.contains("id"));
                    assertTrue(readColumns.contains("name"));
                }
            }

            // Read back WAL events from writer2
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId2)
                        .slash().put(0); // segment 0

                // Writer2 wrote 2 view definitions
                for (int i = 0; i < 2; i++) {
                    WalEventCursor eventCursor = walEventReader.of(path, i);
                    assertEquals(i, eventCursor.getTxn());
                    assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                    WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                    assertNotNull(viewDefInfo);

                    String expectedViewSql = i == 0 ? viewSql1 : viewSql2;
                    assertEquals(expectedViewSql, viewDefInfo.getViewSql());

                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                    assertNotNull(readDependencies);
                    assertEquals(1, readDependencies.size());
                    assertTrue(readDependencies.contains("base_table"));

                    LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                    assertNotNull(readColumns);
                    assertEquals(2, readColumns.size());
                    assertTrue(readColumns.contains("id"));
                    assertTrue(readColumns.contains("name"));
                }
            }
        });
    }

    @Test
    public void testSegmentRolloverOnSizeThreshold() throws Exception {
        // small segment size to force rollover
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 1024);

        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            // Create a large view SQL to exceed segment size
            StringBuilder largeViewSql = new StringBuilder("select * from base_table where id in (");
            for (int i = 0; i < 1000; i++) {
                if (i > 0) largeViewSql.append(", ");
                largeViewSql.append(i);
            }
            largeViewSql.append(")");

            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                // Write multiple large view definitions to trigger rollover
                for (int i = 0; i < 3; i++) {
                    writer.replaceViewDefinition(largeViewSql.toString(), dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                }
            }

            // Verify that multiple segments were created due to rollover
            assertSegmentExistence(true, viewToken, walId, 0);
            assertSegmentExistence(true, viewToken, walId, 1);
            // At least 2 segments should exist, possibly more depending on exact sizes
            // Segment 2 might or might not exist depending on how the data was split
        });
    }

    @Test
    public void testSequentialViewDefinitionReplacements() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string, value double)");
            execute("create view test_view as select * from base_table");

            TableToken viewToken = engine.verifyTableName("test_view");

            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            columns.add("id");
            columns.add("name");
            columns.add("value");
            dependencies.put("base_table", columns);

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                for (int i = 0; i < 10; i++) {
                    String viewSql = "select * from base_table where id > " + i;
                    long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                    assertEquals(i + 1, seqTxn);
                }
            }

            // Read back all 10 view definitions from WAL using WalEventReader
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                // Read all 10 events from the segment
                for (int i = 0; i < 10; i++) {
                    WalEventCursor eventCursor = walEventReader.of(path, i);

                    assertEquals(i, eventCursor.getTxn());
                    assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                    WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                    assertNotNull(viewDefInfo);

                    String expectedViewSql = "select * from base_table where id > " + i;
                    assertEquals(expectedViewSql, viewDefInfo.getViewSql());

                    LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                    assertNotNull(readDependencies);
                    assertEquals(1, readDependencies.size());
                    assertTrue(readDependencies.contains("base_table"));

                    LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                    assertNotNull(readColumns);
                    assertEquals(3, readColumns.size());
                    assertTrue(readColumns.contains("id"));
                    assertTrue(readColumns.contains("name"));
                    assertTrue(readColumns.contains("value"));
                }
            }
        });
    }

    @Test
    public void testViewDefinitionFormatVersion() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view test_view as select * from base_table");
            drainWalAndViewQueues();
            final TableToken viewToken = engine.verifyTableName("test_view");
            assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, engine.getViewGraph().getViewDefinition(viewToken).getFormatVersion());

            // The event of a definition of a later version carries the version after the dependencies. The event of
            // one of the initial version ends with them, as the event an earlier release writes does.
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();
            final int walId;
            final long seqTxn;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                writer.replaceViewDefinition("select id from base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                seqTxn = writer.replaceViewDefinition("select name from base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
            }
            try (Path path = new Path(); WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot()).concat(viewToken).concat("wal").put(walId).slash().put(0);
                final WalEventCursor.ViewDefinitionInfo current = walEventReader.of(path, 0).getViewDefinitionInfo();
                assertEquals("select id from base_table", current.getViewSql());
                assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, current.getFormatVersion());
                final WalEventCursor.ViewDefinitionInfo initial = walEventReader.of(path, 1).getViewDefinitionInfo();
                assertEquals("select name from base_table", initial.getViewSql());
                assertEquals(1, initial.getViewDependencies().size());
                assertEquals(ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL, initial.getFormatVersion());
            }

            // The WAL apply job records the definition in the version of its event, as a replica does, in memory and
            // in the definition file a restart reads back.
            drainWalAndViewQueues();
            assertAppliedDefinition(viewToken, "select name from base_table", seqTxn, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
        });
    }

    @Test
    public void testViewDefinitionFormatVersionOfAppliedEvents() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_table (id INT, name STRING)");
            execute("CREATE VIEW test_view AS SELECT * FROM base_table");
            drainWalAndViewQueues();
            final TableToken viewToken = engine.verifyTableName("test_view");
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            // The WAL apply job records each view event in the version the event carries, as a replica does: first
            // a definition an earlier release recorded, whose sub-queries read their tables as the reader, then the
            // one ALTER VIEW records once the primary runs this build, whose sub-queries read through the view.
            long seqTxn;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                seqTxn = writer.replaceViewDefinition("SELECT name FROM base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
            }
            drainWalAndViewQueues();
            assertAppliedDefinition(viewToken, "SELECT name FROM base_table", seqTxn, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION_INITIAL);
            assertFalse(engine.getViewGraph().getViewDefinition(viewToken).hasSubQueryReads());

            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                seqTxn = writer.replaceViewDefinition("SELECT id FROM base_table", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }
            drainWalAndViewQueues();
            assertAppliedDefinition(viewToken, "SELECT id FROM base_table", seqTxn, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            assertTrue(engine.getViewGraph().getViewDefinition(viewToken).hasSubQueryReads());
        });
    }

    @Test
    public void testViewDefinitionWithNoDependencies() throws Exception {
        assertMemoryLeak(() -> {
            execute("create view test_view as select 1 as x");

            TableToken viewToken = engine.verifyTableName("test_view");

            String viewSql = "select 42 as answer";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();

            int walId;
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                walId = writer.getWalId();
                long seqTxn = writer.replaceViewDefinition(viewSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                assertEquals(1, seqTxn);
            }

            // Read back the WAL to verify view with no dependencies using WalEventReader
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken)
                        .concat("wal").put(walId)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql, viewDefInfo.getViewSql());

                // Verify that dependencies map is empty for views with no table dependencies
                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(0, readDependencies.size());
            }
        });
    }

    @Test
    public void testViewWalWritersForDifferentViews() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (id int, name string)");
            execute("create view view1 as select * from base_table");
            execute("create view view2 as select * from base_table");

            TableToken viewToken1 = engine.verifyTableName("view1");
            TableToken viewToken2 = engine.verifyTableName("view2");

            String viewSql1 = "select * from base_table where id > 10";
            String viewSql2 = "select * from base_table where id > 100";
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getDependencies();

            int walId1, walId2;
            try (ViewWalWriter writer1 = engine.getViewWalWriter(viewToken1);
                 ViewWalWriter writer2 = engine.getViewWalWriter(viewToken2)) {

                walId1 = writer1.getWalId();
                walId2 = writer2.getWalId();

                long seqTxn1 = writer1.replaceViewDefinition(viewSql1, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
                long seqTxn2 = writer2.replaceViewDefinition(viewSql2, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);

                assertEquals(1, seqTxn1);
                assertEquals(1, seqTxn2);
            }

            // Read back WAL from view1's writer
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken1)
                        .concat("wal").put(walId1)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql1, viewDefInfo.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(2, readColumns.size());
                assertTrue(readColumns.contains("id"));
                assertTrue(readColumns.contains("name"));
            }

            // Read back WAL from view2's writer
            try (Path path = new Path();
                 WalEventReader walEventReader = new WalEventReader(configuration)) {
                path.of(configuration.getDbRoot())
                        .concat(viewToken2)
                        .concat("wal").put(walId2)
                        .slash().put(0); // segment 0

                WalEventCursor eventCursor = walEventReader.of(path, 0);
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.VIEW_DEFINITION, eventCursor.getType());

                WalEventCursor.ViewDefinitionInfo viewDefInfo = eventCursor.getViewDefinitionInfo();
                assertNotNull(viewDefInfo);
                assertEquals(viewSql2, viewDefInfo.getViewSql());

                LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> readDependencies = viewDefInfo.getViewDependencies();
                assertNotNull(readDependencies);
                assertEquals(1, readDependencies.size());
                assertTrue(readDependencies.contains("base_table"));

                LowerCaseCharSequenceHashSet readColumns = readDependencies.get("base_table");
                assertNotNull(readColumns);
                assertEquals(2, readColumns.size());
                assertTrue(readColumns.contains("id"));
                assertTrue(readColumns.contains("name"));
            }
        });
    }

    private static void assertDurabilityPoisoned(Supplier<ViewWalWriter> acquire) {
        try (ViewWalWriter ignored = acquire.get()) {
            fail("expected CairoError on durability-poisoned engine");
        } catch (CairoError expected) {
            TestUtils.assertContains(expected.getMessage(), "engine is poisoned by a failed durability barrier");
        }
    }

    private static void assertNonCriticalNotAView(CairoException e, String expectedMessage) {
        assertFalse("expected non-critical error: " + e.getFlyweightMessage(), e.isCritical());
        assertEquals(CairoException.NON_CRITICAL, e.getErrno());
        assertFalse("unexpected file-cannot-read error: " + e.getFlyweightMessage(), e.isFileCannotRead());
        assertFalse("unexpected table-does-not-exist error: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
        assertFalse("unexpected table-dropped error: " + e.getFlyweightMessage(), e.isTableDropped());
        TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
    }

    private static void assertNotAViewRejection(Supplier<ViewWalWriter> acquire, String expectedMessage) {
        try (ViewWalWriter ignored = acquire.get()) {
            fail("expected non-view rejection: " + expectedMessage);
        } catch (CairoException e) {
            assertNonCriticalNotAView(e, expectedMessage);
        }
    }

    private static int countWalDirs(TableToken token) {
        final File tableDir = new File(configuration.getDbRoot().toString(), token.getDirName());
        final String[] entries = tableDir.list();
        if (entries == null) {
            return 0;
        }
        int count = 0;
        for (String name : entries) {
            if (name.startsWith(WalUtils.WAL_NAME_BASE)) {
                count++;
            }
        }
        return count;
    }

    // Asserts the definition the WAL apply job recorded for the view, in memory and in the definition file a restart
    // reads back.
    private static void assertAppliedDefinition(TableToken viewToken, String viewSql, long seqTxn, int formatVersion) {
        final ViewDefinition applied = engine.getViewGraph().getViewDefinition(viewToken);
        assertEquals(viewSql, applied.getViewSql());
        assertEquals(seqTxn, applied.getSeqTxn());
        assertEquals(formatVersion, applied.getFormatVersion());
        try (BlockFileReader reader = new BlockFileReader(configuration); Path path = new Path()) {
            path.of(configuration.getDbRoot());
            final ViewDefinition stored = new ViewDefinition();
            ViewDefinition.readFrom(stored, reader, path, path.size(), viewToken);
            assertEquals(viewSql, stored.getViewSql());
            assertEquals(seqTxn, stored.getSeqTxn());
            assertEquals(formatVersion, stored.getFormatVersion());
        }
    }

    private static @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> getDependencies() {
        LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
        LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
        columns.add("id");
        columns.add("name");
        dependencies.put("base_table", columns);
        return dependencies;
    }

    private void assertCloseFailsAndReleasesWalLock(TableToken viewToken, String expectedError, Runnable armFault) {
        final WalLocker walLocker = engine.getWalLocker();
        final ViewWalWriter writer = new ViewWalWriter(
                configuration,
                viewToken,
                engine.getTableSequencerAPI(),
                DefaultWalDirectoryPolicy.INSTANCE,
                walLocker
        );
        final int walId = writer.getWalId();
        writer.replaceViewDefinition("select * from base_table where id > 1", getDependencies(), ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
        if (armFault != null) {
            armFault.run();
        }
        try {
            writer.close();
            fail("expected close to surface: " + expectedError);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
        }
        walLocker.lockWriter(viewToken, walId, 0);
        walLocker.unlockWriter(viewToken, walId);
    }
}
