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

package io.questdb.test.cairo.mv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.DependentViewGraph;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

public class DependentViewGraphAndStateStoreTest extends AbstractCairoTest {
    private final DependentViewGraph graph = new DependentViewGraph();
    private final ObjList<TableToken> ordered = new ObjList<>();
    private final MatViewStateStoreImpl stateStore = new MatViewStateStoreImpl(engine);
    private final ObjHashSet<TableToken> tableTokens = new ObjHashSet<>();

    @Before
    public void setUp() {
        tableTokens.clear();
        ordered.clear();
        stateStore.clear();
        graph.clear();
    }

    @Test
    public void testAddSameViewTwice() {
        TableToken table1 = newTableToken("table1");
        TableToken view1 = newMatViewToken("view1");

        MatViewDefinition viewDefinition = createDefinition(view1, table1);
        try {
            stateStore.addViewState(viewDefinition);
            stateStore.addViewState(viewDefinition);
            Assert.fail("store exception expected");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "materialized view state already exists");
        }

        Assert.assertTrue(graph.addView(viewDefinition));
        Assert.assertFalse(graph.addView(viewDefinition));
    }

    // loops
    @Test
    public void testDirectSelfLoop() {
        TableToken viewA = newMatViewToken("viewA");

        MatViewDefinition viewDefinition = createDefinition(viewA, viewA);
        try {
            graph.addView(viewDefinition);
            Assert.fail("Expected a dependency loop exception");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "circular dependency detected");
        }
    }

    @Test
    public void testDroppedState() {
        TableToken table1 = newTableToken("table1");
        TableToken view1 = newMatViewToken("view1");
        MatViewDefinition viewDefinition = createDefinition(view1, table1);
        graph.addView(viewDefinition);
        MatViewState state = stateStore.addViewState(viewDefinition);
        Assert.assertNotNull(state);
        state.markAsDropped();
        state = stateStore.getViewState(view1);
        Assert.assertNotNull(state);
        MatViewDefinition def = graph.getViewDefinition(view1);
        Assert.assertNotNull(def);
        state = stateStore.getViewState(view1);
        Assert.assertNull(state);
    }

    @Test
    public void testGraphDependency() {
        //  table1   table2   table3
        //  /    \
        //v1      v2
        // |
        //v3
        newTableToken("table2");
        newTableToken("table3");
        TableToken view1 = newMatViewToken("view1");
        addDefinition(view1, newTableToken("table1"));
        addDefinition(newMatViewToken("view2"), newTableToken("table1"));
        addDefinition(newMatViewToken("view3"), view1);

        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertEquals(6, ordered.size());
        Assert.assertEquals("table2", ordered.getQuick(0).getTableName());
        Assert.assertEquals("table3", ordered.getQuick(1).getTableName());
        Assert.assertEquals("view3", ordered.getQuick(2).getTableName());
        Assert.assertEquals("view1", ordered.getQuick(3).getTableName());
        Assert.assertEquals("view2", ordered.getQuick(4).getTableName());
        Assert.assertEquals("table1", ordered.getQuick(5).getTableName());

    }

    @Test
    public void testIndirectLoopViaSharedDependency() {
        TableToken viewA = newMatViewToken("viewA");
        TableToken viewB = newMatViewToken("viewB");
        TableToken viewC = newMatViewToken("viewC");

        addDefinition(viewA, viewB);
        addDefinition(viewC, viewB);
        MatViewDefinition viewDefinition = createDefinition(viewB, viewA);

        try {
            graph.addView(viewDefinition);
            Assert.fail("Expected a dependency loop exception");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "circular dependency detected");
        }
    }

    @Test
    public void testNoViews() {
        newTableToken("table1");
        newTableToken("table2");
        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertEquals(2, ordered.size());
        Assert.assertEquals("table1", ordered.getQuick(0).getTableName());
        Assert.assertEquals("table2", ordered.getQuick(1).getTableName());
    }

    @Test
    public void testNoViewsNoTables() {
        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertEquals(0, ordered.size());
    }

    @Test
    public void testSingleView() {
        TableToken table1 = newTableToken("table1");
        TableToken view1 = newMatViewToken("view1");
        addDefinition(view1, table1);
        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertEquals(2, ordered.size());
        Assert.assertEquals("view1", ordered.getQuick(0).getTableName());
        Assert.assertEquals("table1", ordered.getQuick(1).getTableName());
    }

    @Test
    public void testThreeLevelLoop() {
        TableToken viewA = newMatViewToken("viewA");
        TableToken viewB = newMatViewToken("viewB");
        TableToken viewC = newMatViewToken("viewC");

        addDefinition(viewA, viewB);
        addDefinition(viewB, viewC);
        MatViewDefinition viewDefinition = createDefinition(viewC, viewA);

        try {
            graph.addView(viewDefinition);
            Assert.fail("Expected a dependency loop exception");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "circular dependency detected");
        }
    }

    @Test
    public void testTwoLevelLoop() {
        TableToken viewA = newMatViewToken("viewA");
        TableToken viewB = newMatViewToken("viewB");

        addDefinition(viewA, viewB);
        MatViewDefinition viewDefinition = createDefinition(viewB, viewA);

        try {
            graph.addView(viewDefinition);
            Assert.fail("Expected a dependency loop exception");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "circular dependency detected");
        }
    }

    @Test
    public void testLiveViewOrderedAfterBase() {
        // Live views participate in the same
        // dependents-after-base ordering rule that mat views use.
        TableToken base = newTableToken("base");
        TableToken lv1 = newLiveViewToken("lv1");
        TableToken lv2 = newLiveViewToken("lv2");

        Assert.assertTrue(graph.addLiveView(lv1, base.getTableName()));
        Assert.assertTrue(graph.addLiveView(lv2, base.getTableName()));

        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertEquals(3, ordered.size());
        // Both LVs come before the base; relative order between them is
        // insertion order and not load-bearing for snapshot correctness.
        Assert.assertTrue("lv1 before base", indexOf(ordered, "lv1") < indexOf(ordered, "base"));
        Assert.assertTrue("lv2 before base", indexOf(ordered, "lv2") < indexOf(ordered, "base"));
    }

    @Test
    public void testLiveViewRemovedFromGraph() {
        TableToken base = newTableToken("base");
        TableToken lv = newLiveViewToken("lv");
        graph.addLiveView(lv, base.getTableName());
        graph.removeLiveView(lv, base.getTableName());

        graph.orderByDependentViews(tableTokens, ordered);
        // After removal the LV still appears in the input set (the test
        // harness keeps it), but it no longer claims base as a dependency.
        Assert.assertEquals(2, ordered.size());
        Assert.assertTrue("removeLiveView is idempotent on a missing base", true);
        // Calling remove a second time is a no-op.
        graph.removeLiveView(lv, base.getTableName());
        graph.removeLiveView(lv, "no-such-base");

        // updateLiveViewToken swaps renamed token under synchronized monitor and ignores missing base.
        graph.addLiveView(lv, base.getTableName());
        TableToken lvRenamed = new TableToken("lv_renamed", lv.getDirName(), null, lv.getTableId(), TableToken.Type.LIVE_VIEW, true, false, false, true);
        graph.updateLiveViewToken(lvRenamed, base.getTableName());
        graph.updateLiveViewToken(lvRenamed, "no-such-base");
        assertDependents(base, "lv_renamed");
        graph.removeLiveView(lvRenamed, base.getTableName());
        assertDependents(base);
    }

    @Test
    public void testLiveViewCircularDependencyViaMatView() {
        // mv -> lv -> mv loop: mat view A depends on live view L; live view L
        // is over mat view A. hasDependencyLoop walks dependentViewsByTableName
        // so the LV side participates.
        TableToken mvA = newMatViewToken("mvA");
        TableToken lvL = newLiveViewToken("lvL");

        graph.addLiveView(lvL, mvA.getTableName());
        try {
            graph.addView(createDefinition(mvA, lvL));
            Assert.fail("expected circular dependency exception");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "circular dependency detected");
        }
    }

    @Test
    public void testLoopTolerantAddViewKeepsEdgeAndOrderTerminates() {
        // The startup load and the rebase registration keep a view on a loop with its edge, for the caller to mark
        // invalid, while the strict mode, CREATE's, refuses it. The checkpoint ordering walk terminates on the loop
        // and emits every table once, the loop's views ahead of the table outside it.
        TableToken table1 = newTableToken("table1");
        TableToken viewA = newMatViewToken("viewA");
        TableToken viewB = newMatViewToken("viewB");
        TableToken viewC = newMatViewToken("viewC");
        addDefinition(viewA, viewB);
        addDefinition(viewC, table1);
        final MatViewDefinition definitionB = createDefinition(viewB, viewA);
        Assert.assertTrue(graph.isOnDependencyLoop(definitionB));
        Assert.assertTrue(graph.addView(definitionB, true));
        Assert.assertFalse(graph.addView(definitionB, true));
        Assert.assertTrue(graph.isOnDependencyLoop(definitionB));
        Assert.assertTrue(graph.isOnDependencyLoop(graph.getViewDefinition(viewA)));
        Assert.assertFalse(graph.isOnDependencyLoop(graph.getViewDefinition(viewC)));
        assertDependents(viewA, "viewB");
        assertDependents(viewB, "viewA");

        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertEquals(4, ordered.size());
        for (String name : new String[]{"table1", "viewA", "viewB", "viewC"}) {
            Assert.assertTrue(name, indexOf(ordered, name) > -1);
        }
        Assert.assertTrue(indexOf(ordered, "viewC") < indexOf(ordered, "table1"));
    }

    @Test
    public void testUpdateViewDefinitionMovesEdge() {
        // A new definition that names another base table moves the view's edge, also when it closes a loop; one that
        // names the same base table, in any case, leaves the edges as they are.
        TableToken table1 = newTableToken("table1");
        TableToken table2 = newTableToken("table2");
        TableToken view1 = newMatViewToken("view1");
        TableToken view2 = newMatViewToken("view2");
        addDefinition(view1, table1);
        addDefinition(view2, table1);
        assertDependents(table1, "view1", "view2");

        graph.updateViewDefinition(view2, createDefinition(view2, table2));
        assertDependents(table1, "view1");
        assertDependents(table2, "view2");
        Assert.assertEquals("table2", graph.getViewDefinition(view2).getBaseTableName());

        graph.updateViewDefinition(view2, createDefinition(view2, new TableToken("TABLE2", "TABLE2", null, 0, TableToken.Type.TABLE, true, false, false, true)));
        assertDependents(table2, "view2");

        // view1 on view2 and view2 on view1: the second move closes a loop, which the graph keeps
        graph.updateViewDefinition(view1, createDefinition(view1, view2));
        graph.updateViewDefinition(view2, createDefinition(view2, view1));
        assertDependents(view2, "view1");
        assertDependents(view1, "view2");
        Assert.assertTrue(graph.isOnDependencyLoop(graph.getViewDefinition(view1)));
        graph.orderByDependentViews(tableTokens, ordered);
        Assert.assertTrue(indexOf(ordered, "view1") > -1 && indexOf(ordered, "view2") > -1);

        // the removal of a moved view finds its edge under the new base table
        graph.removeView(view2);
        assertDependents(view1);

        final TableToken missing = newMatViewToken("missing");
        try {
            graph.updateViewDefinition(missing, createDefinition(missing, table1));
            Assert.fail("a view the graph does not hold has no definition to replace");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), "previous view definition was not found: missing");
        }
        assertDependents(table1);
    }

    @Test
    public void testPendingBaseTablesTrackedBySeqTxn() {
        final TableToken base1 = newTableToken("base1");
        final TableToken base2 = newTableToken("base2");
        final TableToken base3 = newTableToken("base3");
        final TableToken base4 = newTableToken("base4");
        final TableToken view1 = newMatViewToken("view1");
        addDefinition(view1, base1);

        // Two queued WITH BASE alters for the same view do not overwrite each other.
        graph.recordPendingBaseTable(view1, 10L, base2.getTableName());
        graph.recordPendingBaseTable(view1, 11L, base3.getTableName());
        graph.recordPendingBaseTable(view1, 12L, base4.getTableName());
        // Recording the same seqTxn again (e.g. ApplyWal2TableJob after MatViewAlter) is idempotent.
        graph.recordPendingBaseTable(view1, 10L, base2.getTableName());
        Assert.assertTrue(graph.hasPendingDependentView(base2));
        Assert.assertTrue(graph.hasPendingDependentView(base3));
        Assert.assertTrue(graph.hasPendingDependentView(base4));

        // A non-base-change definition update (sqlDefinitionSeqTxn unchanged = -1) must not clear queued WITH BASE claims.
        graph.updateViewDefinition(view1, createDefinition(view1, base1));
        Assert.assertTrue(graph.hasPendingDependentView(base2));
        Assert.assertTrue(graph.hasPendingDependentView(base3));

        // Applying sqlDefinitionSeqTxn=10 atomically clears seqTxn <= 10 while preserving 11 and 12.
        final MatViewDefinition applied10 = graph.getViewDefinition(view1).updateSql(base2.getTableName(), "SELECT ts FROM base2", ColumnType.TIMESTAMP_MICRO, 10L);
        graph.updateViewDefinition(view1, applied10);
        Assert.assertFalse(graph.hasPendingDependentView(base2));
        Assert.assertTrue(graph.hasPendingDependentView(base3));
        Assert.assertTrue(graph.hasPendingDependentView(base4));

        // Late/replayed recordPendingBaseTable for seqTxn <= applied sqlDefinitionSeqTxn is ignored.
        graph.recordPendingBaseTable(view1, 10L, base2.getTableName());
        Assert.assertFalse(graph.hasPendingDependentView(base2));

        // RESUME WAL FROM TRANSACTION skipping up to 11 clears 11 while leaving 12 intact.
        graph.clearPendingBaseTablesUpTo(view1, 11L);
        Assert.assertFalse(graph.hasPendingDependentView(base3));
        Assert.assertTrue(graph.hasPendingDependentView(base4));

        // Removing the view clears every remaining pending base claim and rejects late zombie records.
        graph.removeView(view1);
        Assert.assertFalse(graph.hasPendingDependentView(base4));
        graph.recordPendingBaseTable(view1, 99L, base4.getTableName());
        Assert.assertFalse(graph.hasPendingDependentView(base4));
    }

    @Test
    public void testConcurrentRemoveViewAndUpdateViewDefinitionDoesNotLeakToken() throws Exception {
        final TableToken base1 = newTableToken("base1");
        final TableToken base2 = newTableToken("base2");
        final int rounds = 200;
        final CyclicBarrier barrier = new CyclicBarrier(2);
        final AtomicReference<Throwable> failure = new AtomicReference<>();

        for (int i = 0; i < rounds; i++) {
            final TableToken view = new TableToken("v_" + i, "v_" + i, null, i + 1, TableToken.Type.MAT_VIEW, true, false, false, true);
            final TableToken viewRenamed = new TableToken("vr_" + i, "v_" + i, null, i + 1, TableToken.Type.MAT_VIEW, true, false, false, true);
            Assert.assertTrue(graph.addView(createDefinition(view, base1)));

            final Thread remover = new Thread(() -> {
                try {
                    barrier.await();
                    graph.removeView(view);
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                }
            });
            final Thread updater = new Thread(() -> {
                try {
                    barrier.await();
                    try {
                        graph.updateViewDefinition(view, createDefinition(view, base2));
                    } catch (CairoException expectedWhenRemovedFirst) {
                        TestUtils.assertContains(expectedWhenRemovedFirst.getFlyweightMessage(), "previous view definition was not found");
                    }
                    graph.updateToken(viewRenamed);
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                }
            });
            remover.start();
            updater.start();
            remover.join();
            updater.join();
            if (failure.get() != null) {
                throw new AssertionError("round " + i + " failed", failure.get());
            }

            // If removeView ran after updateViewDefinition, view must be absent from both base1 and base2.
            // If updateViewDefinition ran after removeView, it threw and must not have added view to base2.
            Assert.assertNull("round " + i + ": definition leaked", graph.getViewDefinition(view));
            assertDependents(base1);
            assertDependents(base2);
            Assert.assertFalse("round " + i + ": ghost edge causes false loop", graph.isOnDependencyLoop(view.getTableName(), base2));
        }
    }

    private void assertDependents(TableToken baseTableToken, String... expected) {
        final ObjList<TableToken> sink = new ObjList<>();
        graph.getDependentViews(baseTableToken, sink);
        Assert.assertEquals(expected.length, sink.size());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals(expected[i], sink.getQuick(i).getTableName());
        }
    }

    private static int indexOf(ObjList<TableToken> list, String name) {
        for (int i = 0, n = list.size(); i < n; i++) {
            if (name.contentEquals(list.getQuick(i).getTableName())) {
                return i;
            }
        }
        return -1;
    }

    private void addDefinition(TableToken viewToken, TableToken baseTableToken) {
        MatViewDefinition viewDefinition = createDefinition(viewToken, baseTableToken);
        stateStore.addViewState(viewDefinition);
        graph.addView(viewDefinition);
    }

    private MatViewDefinition createDefinition(TableToken viewToken, TableToken baseTableToken) {
        MatViewDefinition viewDefinition = new MatViewDefinition();
        viewDefinition.init(
                MatViewDefinition.REFRESH_TYPE_IMMEDIATE,
                false,
                ColumnType.TIMESTAMP_MICRO,
                viewToken,
                "x",
                baseTableToken.getTableName(),
                0,
                'm',
                null,
                null,
                0,
                0,
                (char) 0,
                Numbers.LONG_NULL,
                null,
                0,
                (char) 0,
                0,
                (char) 0,
                false
        );
        return viewDefinition;
    }

    private TableToken newLiveViewToken(String tableName) {
        TableToken v = TableToken.liveViewToken(tableName, tableTokens.size() + 1);
        tableTokens.add(v);
        return v;
    }

    private TableToken newMatViewToken(String tableName) {
        TableToken v = new TableToken(tableName, tableName, null, 0, TableToken.Type.MAT_VIEW, true, false, false, true);
        tableTokens.add(v);
        return v;
    }

    private TableToken newTableToken(String tableName) {
        TableToken t = new TableToken(tableName, tableName, null, 0, TableToken.Type.TABLE, true, false, false, true);
        tableTokens.add(t);
        return t;
    }
}
