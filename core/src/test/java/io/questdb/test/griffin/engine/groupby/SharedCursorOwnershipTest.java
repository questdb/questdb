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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class SharedCursorOwnershipTest extends AbstractCairoTest {

    @Test
    public void testUnwrappedSqlLateralFactoryCloseBeforeCursor() throws Exception {
        // Without QueryProgress, outer wrappers (EncodedSort / Selected / HashOuterJoinLight) close
        // masterFactory before closing open shared cursors on the LATERAL side. All 4 non-vectorized
        // shared GROUP BY factories must tolerate factory.close() before cursor.close().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v INT)");
            execute("INSERT INTO t VALUES (1, 10), (2, 20), (2, 25), (3, 30)");
            execute("CREATE TABLE u (k INT, v INT)");
            execute("INSERT INTO u VALUES (1, 100), (2, 200), (3, 300)");

            final boolean[] parallelModes = {false, true};
            final boolean[] keyedModes = {true, false};
            final boolean[] orderByModes = {true, false};
            for (boolean parallel : parallelModes) {
                node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, String.valueOf(parallel));
                for (boolean keyed : keyedModes) {
                    for (boolean orderBy : orderByModes) {
                        assertUnwrappedLateralFactoryCloseBeforeCursor(parallel, keyed, orderBy);
                    }
                }
            }
        });
    }

    @Test
    public void testVectorGroupByFactoryCloseWithUnclosedSharedCursor() throws Exception {
        // Closing vect/GroupByRecordCursorFactory while a RostiSharedCursor is still open must clear
        // sharedCursorOwnership before closing RostiRecordCursor, releasing frameAddressCache and frameCursor.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");

            try (RecordCursorFactory root = select("SELECT k, count() FROM o GROUP BY k")) {
                // RostiSharedCursor ownership is a LEGACY vectorized GROUP BY mechanism; BATCH compiles to a BatchRecordCursorFactory.
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    RecordCursorFactory vectFactory = root;
                    while (vectFactory != null && !(vectFactory instanceof io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory)) {
                        vectFactory = vectFactory.getBaseFactory();
                    }
                    Assert.assertNotNull(vectFactory);
                    Assert.assertTrue(vectFactory.supportsSharedCursors());
                    final RecordCursor shared = vectFactory.getSharedCursor(sqlExecutionContext, 1);
                    Assert.assertTrue(shared.hasNext());
                    root.close();
                    shared.close();
                } else {
                    try (RecordCursor cursor = root.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                }
            }
        });
    }

    private void assertUnwrappedLateralFactoryCloseBeforeCursor(
            boolean parallel,
            boolean keyed,
            boolean orderBy
    ) throws Exception {
        final String outer = keyed
                ? "SELECT k, count_distinct(v) n FROM t GROUP BY k"
                : "SELECT max(k) k, count_distinct(v) n FROM t";
        final String sql = "SELECT o.k, o.n, l.mv FROM (" + outer + ") o "
                + "CROSS JOIN LATERAL (SELECT max(u.v) mv FROM u WHERE u.k <= o.k) l"
                + (orderBy ? " ORDER BY o.k" : "");
        final RecordCursorFactory factory;
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final ExecutionModel model = compiler.generateExecutionModel(sql, sqlExecutionContext);
            factory = SqlUtil.generateFactory(compiler, model, sqlExecutionContext);
        }
        RecordCursor cursor = null;
        try {
            // (Shared) lateral cursor wrappers and vectorized/Async GROUP BY labels are LEGACY-only physical operators.
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                final String plan = formatPlan(factory);
                Assert.assertTrue("expected (Shared) in plan:\n" + plan, plan.contains("(Shared)"));
                final String expectedGroupBy = parallel ? "Async Group By" : "GroupBy vectorized: false";
                Assert.assertTrue("expected " + expectedGroupBy + " in plan:\n" + plan, plan.contains(expectedGroupBy));
            }

            cursor = factory.getCursor(sqlExecutionContext);
            Assert.assertTrue(cursor.hasNext());
            final Record rec = cursor.getRecord();
            if (keyed) {
                final int k = rec.getInt(0);
                final long n = rec.getLong(1);
                final int mv = rec.getInt(2);
                if (orderBy) {
                    Assert.assertEquals(1, k);
                    Assert.assertEquals(1L, n);
                    Assert.assertEquals(100, mv);
                } else {
                    switch (k) {
                        case 1 -> {
                            Assert.assertEquals(1L, n);
                            Assert.assertEquals(100, mv);
                        }
                        case 2 -> {
                            Assert.assertEquals(2L, n);
                            Assert.assertEquals(200, mv);
                        }
                        case 3 -> {
                            Assert.assertEquals(1L, n);
                            Assert.assertEquals(300, mv);
                        }
                        default -> Assert.fail("unexpected key: " + k);
                    }
                }
            } else {
                Assert.assertEquals(3, rec.getInt(0));
                Assert.assertEquals(4L, rec.getLong(1));
                Assert.assertEquals(300, rec.getInt(2));
            }
            factory.close();
            cursor.close();
            cursor = null;
        } finally {
            if (cursor != null) {
                cursor.close();
            }
            factory.close();
        }
    }

    private String formatPlan(RecordCursorFactory factory) {
        planSink.of(factory, sqlExecutionContext);
        final StringBuilder sb = new StringBuilder();
        for (int i = 1, n = planSink.getLineCount(); i <= n; i++) {
            sb.append(planSink.getLine(i)).append('\n');
        }
        return sb.toString();
    }
}
