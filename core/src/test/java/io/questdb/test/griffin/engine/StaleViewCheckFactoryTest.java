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

package io.questdb.test.griffin.engine;

import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.StaleViewCheckFactory;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * The compiler wraps the plan of a query that reads a view in {@link StaleViewCheckFactory}.
 * Its {@code getBaseFactory()} returns the base of its base, so the default implementations of
 * the factory properties that ask {@code getBaseFactory()} would skip the wrapper's own base.
 * These tests check that the wrapper reports the properties of the plan it wraps.
 */
public class StaleViewCheckFactoryTest extends AbstractCairoTest {

    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Test
    public void testPageFrameCursorRejectsViewChangedSinceThePlanCompiled() throws Exception {
        // PageFrameCursor is a legacy-only scan interface; batch plans do not expose page frames.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE xs AS (SELECT x::INT i, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3))");
            execute("CREATE VIEW v AS (SELECT * FROM xs)");
            drainWalAndViewQueues();
            try (RecordCursorFactory factory = select("SELECT * FROM v")) {
                assertWrapsViewPlan(factory);
                Assert.assertTrue(factory.supportsPageFrameCursor());
                long rowCount = 0;
                try (PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)) {
                    PageFrame frame;
                    while ((frame = cursor.next()) != null) {
                        rowCount += frame.getPartitionHi() - frame.getPartitionLo();
                    }
                }
                Assert.assertEquals(3, rowCount);

                final long compiledSeqTxn = viewSeqTxn("v");
                execute("ALTER VIEW v AS (SELECT i, ts FROM xs WHERE i > 1)");
                drainWalAndViewQueues();
                Assert.assertNotEquals(compiledSeqTxn, viewSeqTxn("v"));
                try {
                    factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                    Assert.fail("expected the plan of the view's old definition to be out of date");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "v', expectedSeqTxn=" + compiledSeqTxn + ", actualSeqTxn=" + viewSeqTxn("v") + ']'
                    );
                }
            }
        }));
    }

    @Test
    public void testReportsExternalDataSourceOfBase() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xs AS (SELECT x::INT i, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3))");
            encodeTable("xs", "xs.parquet");
            execute("CREATE VIEW v_ext AS (SELECT * FROM read_parquet('xs.parquet'))");
            execute("CREATE VIEW v_tab AS (SELECT * FROM xs)");
            drainWalAndViewQueues();

            try (RecordCursorFactory factory = select("SELECT * FROM v_ext")) {
                assertWrapsViewPlan(factory);
                Assert.assertTrue(factory.usesExternalDataSource());
            }
            try (RecordCursorFactory factory = select("SELECT * FROM v_tab")) {
                assertWrapsViewPlan(factory);
                Assert.assertFalse(factory.usesExternalDataSource());
            }
        });
    }

    @Test
    public void testReportsParquetConvertedColumnsOfBase() throws Exception {
        // Regression test for #7807. A Parquet export picked the zero-copy DIRECT_PAGE_FRAME mode
        // for a view over a Parquet partition with a column whose type had changed since, and
        // handed the encoder the column in its old layout.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pt (c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO pt
                    SELECT (x * 3)::INT, timestamp_sequence('2024-01-01T00:00:00.000000Z', 28_800_000_000)
                    FROM long_sequence(6)""");
            drainWalQueue();
            execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("ALTER TABLE pt ALTER COLUMN c TYPE VARCHAR");
            drainWalQueue();
            // the same table without the type change
            execute("CREATE TABLE pn (c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO pn
                    SELECT (x * 3)::INT, timestamp_sequence('2024-01-01T00:00:00.000000Z', 28_800_000_000)
                    FROM long_sequence(6)""");
            drainWalQueue();
            execute("ALTER TABLE pn CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("CREATE VIEW v_converted AS (SELECT * FROM pt)");
            execute("CREATE VIEW v_plain AS (SELECT * FROM pn)");
            execute("CREATE VIEW v_latest AS (SELECT * FROM pt LATEST ON ts PARTITION BY c)");
            drainWalAndViewQueues();

            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            // The legacy scan of a retyped column streams rows instead of raw page frames;
            // the batch engine decodes retyped Parquet columns natively via BATCH_COLUMNS.
            try (RecordCursorFactory factory = select("SELECT * FROM v_converted")) {
                assertWrapsViewPlan(factory);
                Assert.assertEquals(!isBatch, factory.hasParquetConvertedColumns(sqlExecutionContext));
                Assert.assertTrue(factory.hasTableScanTimestamp());
                Assert.assertEquals(
                        isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.CURSOR_BASED,
                        ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext)
                );
            }
            try (RecordCursorFactory factory = select("SELECT * FROM v_plain")) {
                assertWrapsViewPlan(factory);
                Assert.assertFalse(factory.hasParquetConvertedColumns(sqlExecutionContext));
                Assert.assertTrue(factory.hasTableScanTimestamp());
                Assert.assertEquals(
                        isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.DIRECT_PAGE_FRAME,
                        ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext)
                );
            }
            // Legacy LATEST ON over a retyped column goes through a temp table; batch decodes via BATCH_COLUMNS.
            try (RecordCursorFactory factory = select("SELECT * FROM v_latest")) {
                assertWrapsViewPlan(factory);
                Assert.assertEquals(!isBatch, factory.hasParquetConvertedColumns(sqlExecutionContext));
                Assert.assertFalse(factory.hasTableScanTimestamp());
                Assert.assertEquals(
                        isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.TEMP_TABLE,
                        ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext)
                );
            }
        });
    }

    private static long viewSeqTxn(String viewName) {
        return engine.getViewGraph().getViewDefinition(engine.verifyTableName(viewName)).getSeqTxn();
    }

    private static void assertWrapsViewPlan(RecordCursorFactory factory) {
        // select() wraps the plan in QueryProgress, which wraps the view check
        final RecordCursorFactory inner = factory instanceof QueryProgress qp ? qp.getBaseFactory() : factory;
        Assert.assertTrue(inner instanceof StaleViewCheckFactory);
    }
}
