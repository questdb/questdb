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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.join.SharedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Direct contract test for {@link SharedRecordCursorFactory#usesExternalDataSource()}.
 * <p>
 * This override cannot be pinned end-to-end through the materialized-view rejection guard.
 * The home of a shared primary, a node of the main factory tree, holds the very same primary,
 * so the primary is always reachable by a second, direct route (the lateral join's outer
 * branch), and that route propagates the property on its own. Any {@code CREATE MATERIALIZED VIEW} probe is
 * therefore rejected with or without this override, and would be a passenger test.
 * <p>
 * The override is still required: {@code usesExternalDataSource()} is a public contract on
 * {@link RecordCursorFactory}, and a wrapper that reports {@code false} while its primary reads
 * an external file is simply lying about itself. The lie is invisible to today's only consumer
 * purely by accident of tree shape; the next consumer that walks a sub-tree in isolation would
 * read it. This test asserts the contract on the compiled {@link SharedRecordCursorFactory} itself,
 * so the override cannot be deleted silently.
 */
public class SharedRecordCursorFactoryExternalSourceTest extends AbstractCairoTest {

    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
    }

    @Test
    public void testSharedFactoryReportsPrimaryExternalSourceProperty() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE xs AS (
                        SELECT CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL sym,
                               x::DOUBLE v2,
                               (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(10)
                    )
                    """);
            encodeTable("xs", "xs.parquet");
            execute("CREATE TABLE rates (min_amount DOUBLE, rate DOUBLE)");
            execute("INSERT INTO rates VALUES (0.0, 0.1)");

            final String parquetLateralSql = """
                    SELECT o.sym, o.total, sub.rate
                    FROM (
                        SELECT sym, sum(v2) AS total
                        FROM read_parquet('xs.parquet')
                        GROUP BY sym
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.sym
                    """;
            final String localLateralSql = """
                    SELECT o.sym, o.total, sub.rate
                    FROM (
                        SELECT sym, sum(v2) AS total
                        FROM xs
                        GROUP BY sym
                    ) o
                    JOIN LATERAL (
                        SELECT rate FROM rates WHERE min_amount <= o.total
                    ) sub
                    ORDER BY o.sym
                    """;
            final String expectedRows = """
                    sym\ttotal\trate
                    a\t30.0\t0.1
                    b\t25.0\t0.1
                    """;

            final boolean prevParallel = sqlExecutionContext.isParallelGroupByEnabled();
            try {
                for (boolean isParallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                    final Class<? extends RecordCursorFactory> expectedParquetPrimary = isParallel
                            ? AsyncGroupByRecordCursorFactory.class
                            : GroupByRecordCursorFactory.class;
                    // positive: primary reads an external file -> the shared wrapper must say so too
                    assertSharedMirrorsPrimary(parquetLateralSql, true, expectedParquetPrimary, expectedRows);
                    // negative: a database-only primary must not be reported as external
                    assertSharedMirrorsPrimary(localLateralSql, false, null, expectedRows);
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(prevParallel);
            }
        });
    }

    private static void assertSharedMirrorsPrimary(
            String sql,
            boolean expected,
            Class<? extends RecordCursorFactory> expectedPrimaryClass,
            String expectedRows
    ) throws Exception {
        try (RecordCursorFactory compiled = select(sql)) {
            if (!isBatchEngine()) {
                final ObjList<SharedRecordCursorFactory> sharedFactories = new ObjList<>();
                final ObjList<RecordCursorFactory> primaryFactories = new ObjList<>();
                // The plan names the join input a shared cursor reads, so the primary is the one at the input's own place.
                final TextPlanSink collector = new TextPlanSink() {
                    @Override
                    public PlanSink child(Plannable p) {
                        if (p instanceof SharedRecordCursorFactory shared) {
                            sharedFactories.add(shared);
                        } else if (sharedFactories.size() == 0 && p instanceof RecordCursorFactory factory && factory.supportsSharedCursors()) {
                            primaryFactories.add(factory);
                        }
                        return super.child(p);
                    }
                };
                collector.of(compiled, sqlExecutionContext);

                Assert.assertEquals(
                        "precondition: expected one SharedRecordCursorFactory in the compiled LATERAL plan",
                        1,
                        sharedFactories.size()
                );
                Assert.assertEquals(
                        "precondition: expected one factory that serves shared cursors before the shared one",
                        1,
                        primaryFactories.size()
                );

                final SharedRecordCursorFactory shared = sharedFactories.getQuick(0);
                final RecordCursorFactory primary = primaryFactories.getQuick(0);
                Assert.assertSame("precondition: the shared factory must read the primary", primary.getMetadata(), shared.getMetadata());
                if (expectedPrimaryClass != null) {
                    Assert.assertTrue(
                            "precondition: expected primary factory " + expectedPrimaryClass.getSimpleName()
                                    + " but got " + primary.getClass().getSimpleName(),
                            expectedPrimaryClass.isInstance(primary)
                    );
                }
                Assert.assertTrue(
                        "precondition: the shared primary must support shared cursors",
                        primary.supportsSharedCursors()
                );
                Assert.assertEquals(
                        "precondition: the primary factory itself must report the external-source property",
                        expected,
                        primary.usesExternalDataSource()
                );
                Assert.assertEquals(
                        "SharedRecordCursorFactory must propagate the external-source property of its "
                                + "primary; it holds the primary without exposing it through getBaseFactory(), "
                                + "so the fail-open default would silently report false",
                        expected,
                        shared.usesExternalDataSource()
                );
            }
            // Batch uses BatchRecordCursorFactory rather than SharedRecordCursorFactory, but must still
            // propagate usesExternalDataSource() accurately on the compiled factory.
            Assert.assertEquals(
                    "precondition: compiled query factory must report the external-source property",
                    expected,
                    compiled.usesExternalDataSource()
            );

            try (RecordCursor cursor = compiled.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor(expectedRows, cursor, compiled.getMetadata(), true, sink);
            }
        }
    }
}
