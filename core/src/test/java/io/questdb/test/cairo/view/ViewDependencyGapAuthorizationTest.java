/*******************************************************************************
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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Exercises the fail-safe branch in {@code AbstractPartitionFrameCursorFactory.authorizeSelect}.
 * <p>
 * Reading a base table through a view looks the table up in the view's persisted dependency
 * map to learn which columns the view covers. The map can miss an entry for a base table the
 * scan actually touches - a residual dependency-collector gap, or a base table renamed after
 * the view was created. The lookup then returns {@code null}.
 * <p>
 * The guard must treat that {@code null} as "this base table is not covered by the view" and
 * fall back to requiring explicit per-column SELECT on the base table, rather than dereferencing
 * the null set and aborting the read with a {@link NullPointerException}. These tests simulate
 * the missing entry by removing it from the live dependency map after the view is created.
 * <p>
 * The {@code LATEST ON} cases cover the other way the view branch can be missed: the optimiser's
 * hoist drops the layer a pass-through view expanded into, so the view name has to travel up with
 * the table read for {@code authorizeSelect} to know a view is in play at all.
 */
public class ViewDependencyGapAuthorizationTest extends AbstractViewTest {
    private static final String LATEST_ON_VIEW1 = "SELECT * FROM " + VIEW1 + " LATEST ON ts PARTITION BY k";

    @Test
    public void testLatestOnOverFilteringViewAuthorizesAgainstTheView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT * FROM " + TABLE1 + " WHERE v > 4", TABLE1);

            // The view's own WHERE rides along with the hoisted table read, and so must the view name.
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                assertEquals(4, readRowCount(LATEST_ON_VIEW1, denyContext));
            }
        });
    }

    @Test
    public void testLatestOnOverViewAuthorizesAgainstTheView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT * FROM " + TABLE1, TABLE1);

            // LATEST ON over a pass-through view hoists the table read up into the LATEST ON model,
            // dropping the layer the view expanded into. The view name travels with the read, so
            // authorizeSelect still takes the view branch and this caller - allowed on the view,
            // denied on the base table - reads the rows it is entitled to.
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                assertEquals(9, readRowCount(LATEST_ON_VIEW1, denyContext));
            }
        });
    }

    @Test
    public void testLatestOnOverViewWithMissingDependencyEntryRequiresBaseTableSelect() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT * FROM " + TABLE1, TABLE1);
            removeDependencyEntry(VIEW1, TABLE1);

            // The dependency gap makes the view branch fall back to the per-column base-table check,
            // which this caller fails. Proves the hoisted read runs the view branch rather than
            // skipping authorization altogether.
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                try (RecordCursorFactory factory = engine.select(LATEST_ON_VIEW1, denyContext)) {
                    try (RecordCursor cursor = factory.getCursor(denyContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                            // drain
                        }
                        fail("expected the read to be denied");
                    }
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "permission denied");
                }
            }
        });
    }

    @Test
    public void testMissingDependencyColumnRequiresExplicitBaseTableSelect() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT k, max(v) mx FROM (SELECT k, v FROM " + TABLE1 + ")", TABLE1);
            final LowerCaseCharSequenceHashSet columns = getViewDefinition(VIEW1).getDependencies().get(TABLE1);
            assertEquals(2, columns.size());
            assertTrue(columns.contains("k"));
            assertTrue(columns.contains("v"));
            // The new planner lends a view the columns its plan reads to every read. The legacy planner also records
            // columns it lends only to the reads that set none of the view's variables, marked: k becomes one of
            // those. Then simulate the gap: the entry no longer lists v.
            assertTrue(columns.remove("k") > -1);
            columns.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "k");
            assertTrue(columns.remove("v") > -1);

            // The view lends the column it marks, and not the one it lists neither plainly nor marked, which the
            // read then needs SELECT on the base table for.
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                assertQuery("SELECT * FROM " + VIEW1)
                        .withContext(denyContext)
                        .noLeakCheck()
                        .failsWith("permission denied [table=" + TABLE1 + ", columns=v]");
            }
        });
    }

    @Test
    public void testMissingDependencyEntryDoesNotThrowUnderAllowAll() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT ts, k, v FROM " + TABLE1, TABLE1);
            removeDependencyEntry(VIEW1, TABLE1);

            // Allow-all caller: the fallback requires per-column SELECT on the base table, which is
            // granted, so the read completes. Before the guard, the null lookup tripped an NPE here.
            assertEquals(9, readRowCount("SELECT * FROM " + VIEW1, sqlExecutionContext));
        });
    }

    @Test
    public void testMissingDependencyEntryRequiresExplicitBaseTableSelect() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT ts, k, v FROM " + TABLE1, TABLE1);
            removeDependencyEntry(VIEW1, TABLE1);

            // View-level SELECT is granted but per-column base-table SELECT is denied. With the entry
            // missing, the fallback demands the base-table permission and the read is denied (not an NPE).
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                try (RecordCursorFactory factory = engine.select("SELECT * FROM " + VIEW1, denyContext)) {
                    try (RecordCursor cursor = factory.getCursor(denyContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                            // drain
                        }
                        fail("expected the read to be denied");
                    }
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "permission denied");
                }
            }
        });
    }

    @Test
    public void testNestedViewReadsWhatItsInnerViewReadsNow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO x VALUES (0, 'k1', 1, 2), (3_600_000_000, 'k1', 3, 4)");
            execute("CREATE VIEW v2 AS (SELECT k, a FROM x)");
            execute("CREATE VIEW vo AS (SELECT * FROM v2)");
            drainWalAndViewQueues();
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                assertQuery("SELECT * FROM vo").noLeakCheck().withContext(denyContext).expectSize().returns("""
                        k\ta
                        k1\t1
                        k1\t3
                        """);

                execute("ALTER VIEW v2 AS (SELECT k, b FROM x)");
                drainWalAndViewQueues();
                assertQuery("SELECT * FROM v2").noLeakCheck().withContext(denyContext).expectSize().returns("""
                        k\tb
                        k1\t2
                        k1\t4
                        """);
                assertQuery("SELECT * FROM vo").noLeakCheck().withContext(denyContext).expectSize().returns("""
                        k\tb
                        k1\t2
                        k1\t4
                        """);

                execute("CREATE OR REPLACE VIEW v2 AS (SELECT k, a, b FROM x)");
                drainWalAndViewQueues();
                assertQuery("SELECT * FROM vo").noLeakCheck().withContext(denyContext).expectSize().returns("""
                        k\ta\tb
                        k1\t1\t2
                        k1\t3\t4
                        """);
            }
        });
    }

    @Test
    public void testPresentDependencyEntrySuppressesBaseTableSelectCheck() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT ts, k, v FROM " + TABLE1, TABLE1);
            // No tampering: the dependency entry covers ts, k and v, so the scan never reaches the
            // per-column base-table check. The deny-base-table caller therefore still reads cleanly.

            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                assertEquals(9, readRowCount("SELECT * FROM " + VIEW1, denyContext));
            }
        });
    }

    private static long readRowCount(String sql, SqlExecutionContext context) throws SqlException {
        long count = 0;
        try (RecordCursorFactory factory = engine.select(sql, context)) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    count++;
                }
            }
        }
        return count;
    }

    private static void removeDependencyEntry(String viewName, String baseTableName) {
        final ViewDefinition viewDefinition = getViewDefinition(viewName);
        // guard the test itself: the entry must be present before we simulate the gap by removing it
        assertNotNull(viewDefinition.getDependencies().get(baseTableName));
        viewDefinition.getDependencies().remove(baseTableName);
    }
}
