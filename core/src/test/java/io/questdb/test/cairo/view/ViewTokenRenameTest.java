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
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.std.ObjList;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import static org.junit.Assert.*;

/**
 * A replicated view registers under a temporary name while another object holds its name, and
 * {@code CairoEngine.applyTableRename()} moves it once the name is free.
 */
public class ViewTokenRenameTest extends AbstractViewTest {
    private static final String VIEW_SQL = "SELECT ts, x FROM t";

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
        final TableToken viewToken = engine.verifyTableName("v");
        assertEquals(oldToken.getDirName(), viewToken.getDirName());
        assertNull(engine.getTableTokenIfExists("temp_v"));
        assertViewDefinition("v", VIEW_SQL, "t");
        assertEquals(viewToken, getViewDefinition("v").getViewToken());
        try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
            assertEquals(viewToken, metadata.getTableToken());
            assertEquals("ts:TIMESTAMP, x:INT", columnsOf(metadata));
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
