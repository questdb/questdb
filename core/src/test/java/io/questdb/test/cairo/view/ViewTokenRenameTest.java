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

package io.questdb.test.cairo.view;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.cairo.wal.ViewWalWriter;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/**
 * A replicated view registers under a temporary name while another object holds its name, and
 * {@code CairoEngine.applyTableRename()} moves it once the name is free.
 */
public class ViewTokenRenameTest extends AbstractViewTest {
    private static final String VIEW_SQL = "SELECT ts, x FROM t";

    @Test
    public void testBusyRetryFollowsRename() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken viewToken = createPendingViewOverNonWalTable();
            final TableToken baseToken = engine.verifyTableName("t");
            final long renameMicros = ALTER_MICROS + 1;
            final long dueMicros = ALTER_MICROS + busyRetryTimeoutMicros();
            setCurrentMicros(ALTER_MICROS);
            execute("ALTER TABLE t ADD COLUMN b INT");
            assertTrue(engine.lockReadersByTableToken(baseToken));
            try {
                drainViewQueue();
                assertPendingCompileBusyRetries(pendingCompileBusyRetry("temp_v", ALTER_MICROS, dueMicros));
                setCurrentMicros(renameMicros);
                engine.applyTableRename(viewToken, viewToken.renamed("v"));
                // the compile of the new name meets the lock too, and joins the retry that has the old one
                drainViewQueue();
                assertPendingCompileBusyRetries(pendingCompileBusyRetry("temp_v", renameMicros, dueMicros));
                assertViewColumns("v", "a:INT");
            } finally {
                engine.unlockReaders(baseToken);
            }
            setCurrentMicros(dueMicros);
            drainViewQueue();
            assertPendingCompileBusyRetries("");
            assertViewState("v");
            assertViewColumns("v", "a:INT, b:INT");
            assertEquals(renameMicros, updateTimestampOf("v"));
        });
    }

    @Test
    public void testBusyRetryOlderThanRenameChangesNothing() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken viewToken = createPendingViewOverNonWalTable();
            final TableToken baseToken = engine.verifyTableName("t");
            final long renameMicros = ALTER_MICROS + 1;
            final long dueMicros = ALTER_MICROS + busyRetryTimeoutMicros();
            setCurrentMicros(ALTER_MICROS);
            execute("ALTER TABLE t ADD COLUMN b INT");
            assertTrue(engine.lockReadersByTableToken(baseToken));
            try {
                drainViewQueue();
            } finally {
                engine.unlockReaders(baseToken);
            }
            setCurrentMicros(renameMicros);
            engine.applyTableRename(viewToken, viewToken.renamed("v"));
            drainViewQueue();
            assertPendingCompileBusyRetries(pendingCompileBusyRetry("temp_v", ALTER_MICROS, dueMicros));
            assertViewColumns("v", "a:INT, b:INT");

            setCurrentMicros(dueMicros);
            drainViewQueue();
            assertPendingCompileBusyRetries("");
            assertViewState("v");
            assertViewColumns("v", "a:INT, b:INT");
            assertEquals(renameMicros, updateTimestampOf("v"));
        });
    }

    @Test
    public void testDefinitionAppliedAfterRename() throws Exception {
        final String newSql = "SELECT ts, x, x AS y FROM t";
        final AtomicReference<Runnable> onEventFileOpen = new AtomicReference<>();
        final TestFilesFacadeImpl facade = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                runOnEventFile(name);
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                runOnEventFile(name);
                return super.openRONoCache(name);
            }

            private void runOnEventFile(LPSZ name) {
                if (Utf8s.containsAscii(name, "temp_v~") && Utf8s.endsWithAscii(name, "_event")) {
                    final Runnable runnable = onEventFileOpen.getAndSet(null);
                    if (runnable != null) {
                        runnable.run();
                    }
                }
            }
        };
        assertMemoryLeak(facade, () -> {
            createBase();
            execute("CREATE VIEW v AS (" + VIEW_SQL + ")");
            execute("CREATE VIEW nv AS (SELECT * FROM v)");
            drainWalAndViewQueues();
            final TableToken viewToken = createPendingView();
            execute("DROP VIEW v");
            drainWalAndViewQueues();

            final LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            columns.add("ts");
            columns.add("x");
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            dependencies.put("t", columns);
            try (ViewWalWriter writer = engine.getViewWalWriter(viewToken)) {
                writer.replaceViewDefinition(newSql, dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION);
            }

            // The rename and its compiles run while the apply job holds the writer, which has the old name.
            final AtomicReference<String> sqlAfterRename = new AtomicReference<>();
            final AtomicReference<Throwable> error = new AtomicReference<>();
            onEventFileOpen.set(() -> {
                final Thread thread = new Thread(() -> {
                    try {
                        engine.applyTableRename(viewToken, viewToken.renamed("v"));
                        drainViewQueue();
                        sqlAfterRename.set(getViewDefinition("v").getViewSql());
                    } catch (Throwable th) {
                        error.set(th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "view-rename");
                thread.start();
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            });
            drainWalQueue();
            if (error.get() != null) {
                throw new AssertionError("rename failed", error.get());
            }
            assertEquals(VIEW_SQL, sqlAfterRename.get());

            assertRenamed(viewToken, newSql, "ts:TIMESTAMP, x:INT");
            assertViewDefinitionFile("v", newSql);
            drainViewQueue();
            assertRenamed(viewToken, newSql, "ts:TIMESTAMP, x:INT, y:INT");
            assertViewState("v");
            assertViewState("nv");
            assertViewColumns("nv", "ts:TIMESTAMP, x:INT, y:INT");
        });
    }

    @Test
    public void testDefinitionAppliedAfterDropChangesNothing() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final TableToken baseToken = engine.verifyTableName("t");
            final TableToken viewToken = createPendingView();
            engine.getViewGraph().removeView(viewToken);
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
            dependencies.put("t", new LowerCaseCharSequenceHashSet());
            try (
                    BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
                    Path path = new Path()
            ) {
                engine.updateViewDefinition(viewToken, "SELECT x FROM t", dependencies, ViewDefinition.VIEW_DEFINITION_FORMAT_VERSION, 100, writer, path);
            }
            assertNull(engine.getViewGraph().getViewDefinition(viewToken));
            assertEquals(0, viewsOver(baseToken).size());
            assertViewDefinitionFile("temp_v", VIEW_SQL);
        });
    }

    @Test
    public void testDropByAnotherNameLeavesNoDependent() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final TableToken baseToken = engine.verifyTableName("t");
            final ViewGraph viewGraph = engine.getViewGraph();
            // the drop has the name from before the rename
            final TableToken viewToken = createPendingView();
            engine.applyTableRename(viewToken, viewToken.renamed("v"));
            assertEquals(1, viewsOver(baseToken).size());
            viewGraph.removeView(viewToken);
            assertEquals(0, viewsOver(baseToken).size());
            viewGraph.removeView(viewToken);
            assertEquals(0, viewsOver(baseToken).size());

            // the rename has reached the registry, but not the graph
            final TableToken otherToken = createPendingView();
            assertEquals(1, viewsOver(baseToken).size());
            viewGraph.removeView(otherToken.renamed("w"));
            assertEquals(0, viewsOver(baseToken).size());
            viewGraph.updateToken(otherToken.renamed("w"));
            assertEquals(0, viewsOver(baseToken).size());
        });
    }

    @Test
    public void testRenameBeforeTheViewIsLoadedIsRefused() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final TableToken viewToken = createPendingView();
            engine.getViewStateStore().removeViewState(viewToken);
            try {
                engine.applyTableRename(viewToken, viewToken.renamed("v"));
                fail("the rename must wait for the view");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "view has not been registered yet [name=v]");
                assertFalse(e.isCritical());
            }
            assertNull(engine.getTableTokenIfExists("v"));
            assertEquals(viewToken, engine.getTableTokenIfExists("temp_v"));
        });
    }

    @Test
    public void testRenamedViewIsReadUnderItsName() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final TableToken viewToken = createPendingView();
            // a compile that is still queued under the old name must not bring it back
            engine.enqueueCompileView(viewToken);
            engine.applyTableRename(viewToken, viewToken.renamed("v"));
            assertRenamed(viewToken);
            drainWalAndViewQueues();
            assertRenamed(viewToken);
            assertSum("v", "3");

            // the graph knows the view by its new name, so the drop removes it there too
            execute("DROP VIEW v");
            drainWalAndViewQueues();
            assertEquals(0, viewsOver(engine.verifyTableName("t")).size());
        });
    }

    @Test
    public void testViewsOverRenamedView() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE VIEW v AS (" + VIEW_SQL + ")");
            execute("CREATE VIEW nv AS (SELECT ts, x FROM v)");
            execute("CREATE MATERIALIZED VIEW mv WITH BASE t AS (SELECT ts, sum(x) x FROM v SAMPLE BY 1d) PARTITION BY MONTH");
            drainWalAndMatViewQueues();
            drainWalAndViewQueues();
            final TableToken viewToken = createPendingView();
            execute("DROP VIEW v");
            drainWalAndViewQueues();

            engine.applyTableRename(viewToken, viewToken.renamed("v"));
            drainWalAndViewQueues();
            assertRenamed(viewToken);
            assertViewState("nv");
            assertSum("nv", "3");

            execute("INSERT INTO t VALUES ('2024-01-01T02', 4)");
            drainWalAndMatViewQueues();
            assertSum("nv", "7");
            assertSum("mv", "7");
        });
    }

    private static void assertRenamed(TableToken oldToken) {
        assertRenamed(oldToken, VIEW_SQL, "ts:TIMESTAMP, x:INT");
    }

    private static void assertRenamed(TableToken oldToken, String expectedSql, String expectedColumns) {
        final TableToken viewToken = engine.verifyTableName("v");
        assertEquals(oldToken.getDirName(), viewToken.getDirName());
        assertNull(engine.getTableTokenIfExists("temp_v"));
        assertViewDefinition("v", expectedSql, "t");
        assertEquals(viewToken, getViewDefinition("v").getViewToken());
        try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
            assertEquals(viewToken, metadata.getTableToken());
            assertEquals(expectedColumns, columnsOf(metadata));
        }
        final ObjList<TableToken> views = viewsOver(engine.verifyTableName("t"));
        int count = 0;
        for (int i = 0, n = views.size(); i < n; i++) {
            if (views.getQuick(i).getDirName().equals(viewToken.getDirName())) {
                assertEquals(viewToken, views.getQuick(i));
                count++;
            }
        }
        assertEquals(1, count);
    }

    private static void createBase() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO t VALUES ('2024-01-01T00', 1), ('2024-01-01T01', 2)");
        drainWalQueue();
    }

    private static TableToken createPendingView() throws Exception {
        execute("CREATE VIEW temp_v AS (" + VIEW_SQL + ")");
        drainWalAndViewQueues();
        return engine.verifyTableName("temp_v");
    }

    private static TableToken createPendingViewOverNonWalTable() throws Exception {
        setCurrentMicros(CREATE_MICROS);
        createTableWithRows("t");
        execute("CREATE VIEW temp_v AS (SELECT * FROM t)");
        drainWalAndViewQueues();
        return engine.verifyTableName("temp_v");
    }

    private static long updateTimestampOf(String viewName) {
        return engine.getViewStateStore().getViewState(engine.verifyTableName(viewName)).getUpdateTimestamp();
    }

    private static ObjList<TableToken> viewsOver(TableToken tableToken) {
        final ObjList<TableToken> views = new ObjList<>();
        engine.getViewGraph().getDependentViews(tableToken, views);
        return views;
    }

    private void assertSum(String viewName, String expected) throws Exception {
        assertQuery("SELECT sum(x) FROM " + viewName)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("sum\n" + expected + "\n");
    }
}
