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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.groupby.CountLongConstGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.vect.CountVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateFunction;
import io.questdb.griffin.engine.join.MaterializedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.function.Consumer;

/**
 * Regression tests for {@link SharedCursorHandover} and all 6 shared-cursor factories:
 * <ul>
 *     <li>{@link AsyncGroupByRecordCursorFactory}</li>
 *     <li>{@link AsyncGroupByNotKeyedRecordCursorFactory}</li>
 *     <li>{@link GroupByRecordCursorFactory}</li>
 *     <li>{@link GroupByNotKeyedRecordCursorFactory}</li>
 *     <li>{@link io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory}</li>
 *     <li>{@link MaterializedRecordCursorFactory}</li>
 * </ul>
 * Covers reference-counted multi-consumer close orders, double-close idempotency, mid-list
 * {@link GroupByFunction#initShared} failures, {@link GroupByFunction#cursorClosedShared} failures during close,
 * base open failures, and factory teardown when shared/primary cursors are leaked.
 */
public class SharedCursorHandoverTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // Directly instantiates legacy shared-cursor factories over PageFrameCursor base scans.
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
    }

    @Test
    public void testAsyncGroupByLeakedSharedCursorFreedOnFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long mapBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP);
            final long gbBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                // Leak S1 after materializing the map; factory._close() must close underlying resources.
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedGroups(s1);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP) > mapBefore);
                Assert.assertEquals(1, base.openCount);
                Assert.assertEquals(0, base.closeCount);
            }
            Assert.assertEquals(1, base.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture, 0, 1);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 0);
            fixture.assertSharedLifecycleOnly();
            Assert.assertEquals(mapBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP));
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));

            // Leak both P and S1 simultaneously; factory._close() must still close everything cleanly.
            final TrackingBaseFactory base2 = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture2 = newAsyncGroupByFactory(base2, 1);
            try (RecordCursorFactory factory = fixture2.factory) {
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedGroups(primary);
                assertKeyedGroups(s1);
                Assert.assertEquals(1, base2.openCount);
                Assert.assertEquals(0, base2.closeCount);
            }
            Assert.assertEquals(1, base2.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture2, 0, 1);
            fixture2.assertSharedLifecycleOnly();
            Assert.assertEquals(mapBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP));
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        });
    }

    @Test
    public void testAsyncGroupByMultiConsumerLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertMultiConsumerLifecycle(factory, base, SharedCursorHandoverTest::assertKeyedGroups);
            }
            assertSharedFunctionOpenCloseCounts(fixture, 0, 5);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 1);
            fixture.assertSharedLifecycleOnly();
        });
    }

    @Test
    public void testAsyncGroupByNotKeyedLeakedSharedCursorFreedOnFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long gbBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertNotKeyedGroups(s1);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) > gbBefore);
                Assert.assertEquals(1, base.openCount);
                Assert.assertEquals(0, base.closeCount);
            }
            Assert.assertEquals(1, base.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture, 0, 1);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 0);
            fixture.assertSharedLifecycleOnly();
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));

            final TrackingBaseFactory base2 = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture2 = newAsyncGroupByNotKeyedFactory(base2, 1);
            try (RecordCursorFactory factory = fixture2.factory) {
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertNotKeyedGroups(primary);
                assertNotKeyedGroups(s1);
                Assert.assertEquals(1, base2.openCount);
                Assert.assertEquals(0, base2.closeCount);
            }
            Assert.assertEquals(1, base2.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture2, 0, 1);
            fixture2.assertSharedLifecycleOnly();
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        });
    }

    @Test
    public void testAsyncGroupByNotKeyedMultiConsumerLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertMultiConsumerLifecycle(factory, base, SharedCursorHandoverTest::assertNotKeyedGroups);
            }
            assertSharedFunctionOpenCloseCounts(fixture, 0, 5);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 1);
            fixture.assertSharedLifecycleOnly();
        });
    }

    @Test
    public void testAsyncGroupByNotKeyedSharedCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedCloseFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertNotKeyedGroups);
            }
        });
    }

    @Test
    public void testAsyncGroupByNotKeyedSharedInitFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedInitFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertNotKeyedGroups);
            }
        });
    }

    @Test
    public void testAsyncGroupBySharedCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedCloseFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertKeyedGroups);
            }
        });
    }

    @Test
    public void testAsyncGroupBySharedInitFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newAsyncGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedInitFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertKeyedGroups);
            }
        });
    }

    @Test
    public void testBaseOpenFailureKeepsAllSixFactoriesReusable() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();

            final TrackingBaseFactory asyncKeyedBase = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newAsyncGroupByFactory(asyncKeyedBase, 1).factory) {
                assertBaseOpenFailureReusable(factory, asyncKeyedBase, SharedCursorHandoverTest::assertKeyedGroups);
            }

            final TrackingBaseFactory asyncNotKeyedBase = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newAsyncGroupByNotKeyedFactory(asyncNotKeyedBase, 1).factory) {
                assertBaseOpenFailureReusable(factory, asyncNotKeyedBase, SharedCursorHandoverTest::assertNotKeyedGroups);
            }

            final TrackingBaseFactory serialKeyedBase = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newGroupByFactory(serialKeyedBase, 1).factory) {
                assertBaseOpenFailureReusable(factory, serialKeyedBase, SharedCursorHandoverTest::assertKeyedGroups);
            }

            final TrackingBaseFactory serialNotKeyedBase = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newGroupByNotKeyedFactory(serialNotKeyedBase, 1).factory) {
                assertBaseOpenFailureReusable(factory, serialNotKeyedBase, SharedCursorHandoverTest::assertNotKeyedGroups);
            }

            final TrackingBaseFactory vectBase = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newVectorisedGroupByFactory(vectBase)) {
                assertBaseOpenFailureReusable(factory, vectBase, SharedCursorHandoverTest::assertVectorisedGroups);
            }

            final TrackingBaseFactory matBase = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newMaterializedFactory(matBase, true)) {
                assertBaseOpenFailureReusable(factory, matBase, SharedCursorHandoverTest::assertMaterializedRows);
            }
        });
    }

    @Test
    public void testGroupByLeakedSharedCursorFreedOnFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long mapBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP);
            final long gbBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedGroups(s1);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP) > mapBefore);
                Assert.assertEquals(1, base.openCount);
                Assert.assertEquals(0, base.closeCount);
            }
            Assert.assertEquals(1, base.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture, 0, 1);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 0);
            fixture.assertSharedLifecycleOnly();
            Assert.assertEquals(mapBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP));
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));

            final TrackingBaseFactory base2 = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture2 = newGroupByFactory(base2, 1);
            try (RecordCursorFactory factory = fixture2.factory) {
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedGroups(primary);
                assertKeyedGroups(s1);
                Assert.assertEquals(1, base2.openCount);
                Assert.assertEquals(0, base2.closeCount);
            }
            Assert.assertEquals(1, base2.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture2, 0, 1);
            fixture2.assertSharedLifecycleOnly();
            Assert.assertEquals(mapBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_UNORDERED_MAP));
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        });
    }

    @Test
    public void testGroupByMultiConsumerLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertMultiConsumerLifecycle(factory, base, SharedCursorHandoverTest::assertKeyedGroups);
            }
            assertSharedFunctionOpenCloseCounts(fixture, 0, 5);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 1);
            fixture.assertSharedLifecycleOnly();
        });
    }

    @Test
    public void testGroupByNotKeyedLeakedSharedCursorFreedOnFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long gbBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertNotKeyedGroups(s1);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) > gbBefore);
                Assert.assertEquals(1, base.openCount);
                Assert.assertEquals(0, base.closeCount);
            }
            Assert.assertEquals(1, base.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture, 0, 1);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 0);
            fixture.assertSharedLifecycleOnly();
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));

            final TrackingBaseFactory base2 = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture2 = newGroupByNotKeyedFactory(base2, 1);
            try (RecordCursorFactory factory = fixture2.factory) {
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertNotKeyedGroups(primary);
                assertNotKeyedGroups(s1);
                Assert.assertEquals(1, base2.openCount);
                Assert.assertEquals(0, base2.closeCount);
            }
            Assert.assertEquals(1, base2.closeCount);
            assertSharedFunctionOpenCloseCounts(fixture2, 0, 1);
            fixture2.assertSharedLifecycleOnly();
            Assert.assertEquals(gbBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION));
        });
    }

    @Test
    public void testGroupByNotKeyedMultiConsumerLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertMultiConsumerLifecycle(factory, base, SharedCursorHandoverTest::assertNotKeyedGroups);
            }
            assertSharedFunctionOpenCloseCounts(fixture, 0, 5);
            assertSharedFunctionOpenCloseCounts(fixture, 1, 1);
            fixture.assertSharedLifecycleOnly();
        });
    }

    @Test
    public void testGroupByNotKeyedSharedCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedCloseFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertNotKeyedGroups);
            }
        });
    }

    @Test
    public void testGroupByNotKeyedSharedInitFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByNotKeyedFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedInitFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertNotKeyedGroups);
            }
        });
    }

    @Test
    public void testGroupBySharedCloseFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedCloseFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertKeyedGroups);
            }
        });
    }

    @Test
    public void testGroupBySharedInitFailure() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            final SharedFixture fixture = newGroupByFactory(base, 2);
            try (RecordCursorFactory factory = fixture.factory) {
                assertSharedInitFailureHandling(factory, base, fixture, SharedCursorHandoverTest::assertKeyedGroups);
            }
        });
    }

    @Test
    public void testHandoverStateTransitions() {
        final SharedCursorHandover handover = new SharedCursorHandover();
        Assert.assertFalse(handover.isUnderlyingOpen());
        Assert.assertFalse(handover.releasePrimary());

        // Primary-only open/close + double-close idempotency
        Assert.assertFalse(handover.acquirePrimary());
        Assert.assertTrue(handover.isUnderlyingOpen());
        Assert.assertTrue(handover.releasePrimary());
        Assert.assertFalse(handover.isUnderlyingOpen());
        Assert.assertFalse(handover.releasePrimary());

        // abortPrimary undoes a failed primary open
        Assert.assertFalse(handover.acquirePrimary());
        Assert.assertTrue(handover.isUnderlyingOpen());
        handover.abortPrimary();
        Assert.assertFalse(handover.isUnderlyingOpen());
        Assert.assertFalse(handover.acquirePrimary());
        Assert.assertTrue(handover.releasePrimary());

        // Multi-shared: S1 opens -> S2 opens -> S1 closes (stays open) -> S2 closes (closes underlying)
        Assert.assertFalse(handover.acquireShared());
        Assert.assertTrue(handover.acquireShared());
        Assert.assertTrue(handover.isUnderlyingOpen());
        Assert.assertFalse(handover.releaseShared());
        Assert.assertTrue(handover.isUnderlyingOpen());
        Assert.assertTrue(handover.releaseShared());
        Assert.assertFalse(handover.isUnderlyingOpen());

        // P opens -> S1 opens -> P closes (stays open, double-close no-op) -> S1 closes
        Assert.assertFalse(handover.acquirePrimary());
        Assert.assertTrue(handover.acquireShared());
        Assert.assertFalse(handover.releasePrimary());
        Assert.assertFalse(handover.releasePrimary());
        Assert.assertTrue(handover.isUnderlyingOpen());
        Assert.assertTrue(handover.releaseShared());
        Assert.assertFalse(handover.isUnderlyingOpen());

        // S1 opens -> P opens -> S1 closes (stays open) -> P closes
        Assert.assertFalse(handover.acquireShared());
        Assert.assertTrue(handover.acquirePrimary());
        Assert.assertFalse(handover.releaseShared());
        Assert.assertTrue(handover.isUnderlyingOpen());
        Assert.assertTrue(handover.releasePrimary());
        Assert.assertFalse(handover.isUnderlyingOpen());

        // P opens -> S1 opens -> P closes -> P re-acquires while S1 still open -> S1 closes -> P closes
        Assert.assertFalse(handover.acquirePrimary());
        Assert.assertTrue(handover.acquireShared());
        Assert.assertFalse(handover.releasePrimary());
        Assert.assertTrue(handover.acquirePrimary());
        Assert.assertFalse(handover.releaseShared());
        Assert.assertTrue(handover.releasePrimary());
        Assert.assertFalse(handover.isUnderlyingOpen());

        // clear() resets all counts for forced factory teardown
        Assert.assertFalse(handover.acquirePrimary());
        Assert.assertTrue(handover.acquireShared());
        Assert.assertTrue(handover.acquireShared());
        handover.clear();
        Assert.assertFalse(handover.isUnderlyingOpen());
        Assert.assertFalse(handover.releasePrimary());
    }

    @Test
    public void testMaterializedLeakedSharedCursorFreedOnFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long chainBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newMaterializedFactory(base, true)) {
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertMaterializedRows(s1);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN) > chainBefore);
                Assert.assertEquals(1, base.openCount);
                Assert.assertEquals(0, base.closeCount);
            }
            Assert.assertEquals(1, base.closeCount);
            Assert.assertEquals(chainBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN));

            final TrackingBaseFactory base2 = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newMaterializedFactory(base2, true)) {
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertMaterializedRows(primary);
                assertMaterializedRows(s1);
                Assert.assertEquals(1, base2.openCount);
                Assert.assertEquals(0, base2.closeCount);
            }
            Assert.assertEquals(1, base2.closeCount);
            Assert.assertEquals(chainBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN));
        });
    }

    @Test
    public void testMaterializedNonSharedCloseIdempotency() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long chainBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newMaterializedFactory(base, false)) {
                Assert.assertFalse(factory.supportsSharedCursors());
                Assert.assertThrows(UnsupportedOperationException.class, () -> factory.getSharedCursor(sqlExecutionContext, 1));
                final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                assertMaterializedRows(cursor);
                cursor.close();
                Assert.assertEquals(1, base.closeCount);
                Assert.assertEquals(chainBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN));
                // Double close is idempotent and does not re-close base cursor.
                cursor.close();
                Assert.assertEquals(1, base.closeCount);

                // Factory stays reusable across executions.
                try (RecordCursor second = factory.getCursor(sqlExecutionContext)) {
                    assertMaterializedRows(second);
                }
                Assert.assertEquals(2, base.openCount);
                Assert.assertEquals(2, base.closeCount);
            }
            Assert.assertEquals(chainBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_RECORD_CHAIN));
        });
    }

    @Test
    public void testMaterializedSharedMultiConsumerLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newMaterializedFactory(base, true)) {
                assertMultiConsumerLifecycle(factory, base, SharedCursorHandoverTest::assertMaterializedRows);
            }
        });
    }

    @Test
    public void testVectorisedGroupByLeakedSharedCursorFreedOnFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final long rostiBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI);
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newVectorisedGroupByFactory(base)) {
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertVectorisedGroups(s1);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI) > rostiBefore);
                Assert.assertEquals(1, base.openCount);
                Assert.assertEquals(0, base.closeCount);
            }
            Assert.assertEquals(1, base.closeCount);
            Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));

            final TrackingBaseFactory base2 = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newVectorisedGroupByFactory(base2)) {
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
                assertVectorisedGroups(primary);
                assertVectorisedGroups(s1);
                Assert.assertEquals(1, base2.openCount);
                Assert.assertEquals(0, base2.closeCount);
            }
            Assert.assertEquals(1, base2.closeCount);
            Assert.assertEquals(rostiBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_ROSTI));
        });
    }

    @Test
    public void testVectorisedGroupByMultiConsumerLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            createKeyedTable();
            final TrackingBaseFactory base = new TrackingBaseFactory(select("tab"));
            try (RecordCursorFactory factory = newVectorisedGroupByFactory(base)) {
                assertMultiConsumerLifecycle(factory, base, SharedCursorHandoverTest::assertVectorisedGroups);
            }
        });
    }

    private static void assertBaseOpenFailureReusable(
            RecordCursorFactory factory,
            TrackingBaseFactory base,
            Consumer<RecordCursor> rowVerifier
    ) throws SqlException {
        // Primary open fails -> abortPrimary keeps factory reusable.
        base.openFailure = CairoException.nonCritical().put("base open boom (primary)");
        Assert.assertSame(base.openFailure, Assert.assertThrows(CairoException.class, () -> factory.getCursor(sqlExecutionContext)));
        base.openFailure = null;
        try (RecordCursor primary = factory.getCursor(sqlExecutionContext)) {
            rowVerifier.accept(primary);
        }
        Assert.assertEquals(1, base.openCount);
        Assert.assertEquals(1, base.closeCount);

        // Shared open fails -> releaseShared keeps factory reusable.
        base.openFailure = CairoException.nonCritical().put("base open boom (shared)");
        Assert.assertSame(base.openFailure, Assert.assertThrows(CairoException.class, () -> factory.getSharedCursor(sqlExecutionContext, 1)));
        base.openFailure = null;
        try (RecordCursor shared = factory.getSharedCursor(sqlExecutionContext, 1)) {
            rowVerifier.accept(shared);
        }
        Assert.assertEquals(2, base.openCount);
        Assert.assertEquals(2, base.closeCount);
    }

    private static void assertKeyedGroups(RecordCursor cursor) {
        long rows = 0;
        long total0 = 0;
        long total1 = 0;
        final Record rec = cursor.getRecord();
        while (cursor.hasNext()) {
            Assert.assertEquals(3L, rec.getLong(1));
            Assert.assertEquals(3L, rec.getLong(2));
            total0 += rec.getLong(1);
            total1 += rec.getLong(2);
            rows++;
        }
        Assert.assertEquals(3L, rows);
        Assert.assertEquals(9L, total0);
        Assert.assertEquals(9L, total1);
    }

    private static void assertMaterializedRows(RecordCursor cursor) {
        long rows = 0;
        final Record rec = cursor.getRecord();
        while (cursor.hasNext()) {
            final int k = rec.getInt(0);
            Assert.assertTrue(k >= 0 && k < 3);
            rows++;
        }
        Assert.assertEquals(9L, rows);
    }

    private static void assertMultiConsumerLifecycle(
            RecordCursorFactory factory,
            TrackingBaseFactory base,
            Consumer<RecordCursor> rowVerifier
    ) throws SqlException {
        // 1. S1 opens -> S2 opens -> S1 closes -> S2 still reads valid rows -> S2 closes -> underlying closes.
        final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
        final RecordCursor s2 = factory.getSharedCursor(sqlExecutionContext, 2);
        Assert.assertEquals(1, base.openCount);
        Assert.assertEquals(0, base.closeCount);
        rowVerifier.accept(s1);
        s1.close();
        Assert.assertEquals(0, base.closeCount);
        // Double-close on S1 is idempotent and must not decrement sharedCount a second time.
        s1.close();
        Assert.assertEquals(0, base.closeCount);
        rowVerifier.accept(s2);
        s2.close();
        Assert.assertEquals(1, base.closeCount);
        // Double-close on S2 is idempotent.
        s2.close();
        Assert.assertEquals(1, base.closeCount);

        // 2. P opens -> S1 opens -> P closes -> S1 still reads valid rows -> S1 closes -> underlying closes.
        final RecordCursor p2 = factory.getCursor(sqlExecutionContext);
        final RecordCursor s1b = factory.getSharedCursor(sqlExecutionContext, 1);
        Assert.assertEquals(2, base.openCount);
        Assert.assertEquals(1, base.closeCount);
        rowVerifier.accept(p2);
        p2.close();
        Assert.assertEquals(1, base.closeCount);
        // Double-close on P is idempotent.
        p2.close();
        Assert.assertEquals(1, base.closeCount);
        rowVerifier.accept(s1b);
        s1b.close();
        Assert.assertEquals(2, base.closeCount);
        s1b.close();
        Assert.assertEquals(2, base.closeCount);

        // 3. S1 opens -> P opens -> S1 closes -> P still reads valid rows -> P closes -> underlying closes.
        final RecordCursor s1c = factory.getSharedCursor(sqlExecutionContext, 1);
        final RecordCursor p3 = factory.getCursor(sqlExecutionContext);
        Assert.assertEquals(3, base.openCount);
        Assert.assertEquals(2, base.closeCount);
        rowVerifier.accept(s1c);
        s1c.close();
        Assert.assertEquals(2, base.closeCount);
        rowVerifier.accept(p3);
        p3.close();
        Assert.assertEquals(3, base.closeCount);
        p3.close();
        Assert.assertEquals(3, base.closeCount);

        // 4. P opens & reads partial -> S1 opens -> P closes -> P reopens while S1 still open -> both read all rows.
        final RecordCursor p4 = factory.getCursor(sqlExecutionContext);
        Assert.assertTrue(p4.hasNext());
        final RecordCursor s1d = factory.getSharedCursor(sqlExecutionContext, 1);
        Assert.assertEquals(4, base.openCount);
        Assert.assertEquals(3, base.closeCount);
        p4.close();
        Assert.assertEquals(3, base.closeCount);
        final RecordCursor p4Reopened = factory.getCursor(sqlExecutionContext);
        Assert.assertEquals(4, base.openCount);
        rowVerifier.accept(p4Reopened);
        rowVerifier.accept(s1d);
        s1d.close();
        Assert.assertEquals(3, base.closeCount);
        p4Reopened.close();
        Assert.assertEquals(4, base.closeCount);

        // 5. P opens without reading -> S1 opens -> P closes -> S1 lazily builds and reads all rows -> S1 closes.
        final RecordCursor p5 = factory.getCursor(sqlExecutionContext);
        final RecordCursor s1e = factory.getSharedCursor(sqlExecutionContext, 1);
        Assert.assertEquals(5, base.openCount);
        Assert.assertEquals(4, base.closeCount);
        p5.close();
        Assert.assertEquals(4, base.closeCount);
        rowVerifier.accept(s1e);
        s1e.close();
        Assert.assertEquals(5, base.closeCount);
    }

    private static void assertNotKeyedGroups(RecordCursor cursor) {
        Assert.assertTrue(cursor.hasNext());
        final Record rec = cursor.getRecord();
        Assert.assertEquals(9L, rec.getLong(0));
        Assert.assertEquals(9L, rec.getLong(1));
        Assert.assertFalse(cursor.hasNext());
    }

    private static void assertSharedCloseFailureHandling(
            RecordCursorFactory factory,
            TrackingBaseFactory base,
            SharedFixture fixture,
            Consumer<RecordCursor> rowVerifier
    ) throws SqlException {
        final LifecycleTrackingCountGroupByFunction fn0 = fixture.sharedFn0(0);
        final LifecycleTrackingCountGroupByFunction fn1 = fixture.sharedFn1(0);

        // Case 1: sole consumer's shared.close() throws on fn0.cursorClosedShared() ->
        // fn1 still gets cursorClosedShared, handover is released, underlying primary closes, exception propagates.
        final RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1);
        rowVerifier.accept(s1);
        Assert.assertEquals(1, base.openCount);
        Assert.assertEquals(0, base.closeCount);

        final IllegalStateException closeBoom = new IllegalStateException("shared cursorClosed boom");
        fn0.cursorClosedSharedFailure = closeBoom;
        Assert.assertSame(closeBoom, Assert.assertThrows(IllegalStateException.class, s1::close));
        fn0.cursorClosedSharedFailure = null;
        Assert.assertEquals(1, fn0.cursorClosedSharedCount);
        Assert.assertEquals(1, fn1.cursorClosedSharedCount);
        Assert.assertEquals(1, base.closeCount);

        // Second close on S1 after throwing close must be an idempotent no-op.
        s1.close();
        Assert.assertEquals(1, fn0.cursorClosedSharedCount);
        Assert.assertEquals(1, fn1.cursorClosedSharedCount);
        Assert.assertEquals(1, base.closeCount);

        // Factory remains usable after the close failure.
        try (RecordCursor primary = factory.getCursor(sqlExecutionContext)) {
            rowVerifier.accept(primary);
        }
        Assert.assertEquals(2, base.openCount);
        Assert.assertEquals(2, base.closeCount);

        // Case 2: S1 and S2 both open; S1.close() throws on fn0.cursorClosedShared() ->
        // handover decrements for S1 while leaving primary open for S2; closing S2 then closes underlying.
        final RecordCursor s1b = factory.getSharedCursor(sqlExecutionContext, 1);
        final RecordCursor s2 = factory.getSharedCursor(sqlExecutionContext, 2);
        Assert.assertEquals(3, base.openCount);
        Assert.assertEquals(2, base.closeCount);
        fn0.cursorClosedSharedFailure = closeBoom;
        Assert.assertSame(closeBoom, Assert.assertThrows(IllegalStateException.class, s1b::close));
        fn0.cursorClosedSharedFailure = null;
        Assert.assertEquals(2, fn0.cursorClosedSharedCount);
        Assert.assertEquals(2, fn1.cursorClosedSharedCount);
        Assert.assertEquals(2, base.closeCount);

        // S2 still reads valid rows, and closing S2 closes the underlying cursor.
        rowVerifier.accept(s2);
        s2.close();
        Assert.assertEquals(3, base.closeCount);
        assertSharedFunctionOpenCloseCounts(fixture, 1, 1);
        fixture.assertSharedLifecycleOnly();
    }

    private static void assertSharedFunctionOpenCloseCounts(SharedFixture fixture, int consumerIdx, int expectedCount) {
        Assert.assertEquals(expectedCount, fixture.sharedFn0(consumerIdx).initSharedCount);
        Assert.assertEquals(expectedCount, fixture.sharedFn1(consumerIdx).initSharedCount);
        Assert.assertEquals(expectedCount, fixture.sharedFn0(consumerIdx).cursorClosedSharedCount);
        Assert.assertEquals(expectedCount, fixture.sharedFn1(consumerIdx).cursorClosedSharedCount);
    }

    private static void assertSharedInitFailureHandling(
            RecordCursorFactory factory,
            TrackingBaseFactory base,
            SharedFixture fixture,
            Consumer<RecordCursor> rowVerifier
    ) throws SqlException {
        final LifecycleTrackingCountGroupByFunction fn0 = fixture.sharedFn0(0);
        final LifecycleTrackingCountGroupByFunction fn1 = fixture.sharedFn1(0);

        // Case 1: sole consumer fails mid-list in GroupByFunction.initShared with a checked SqlException ->
        // earlier fn0 gets cursorClosedShared, underlying primary closes, SqlException propagates unmasked.
        final SqlException initBoom = SqlException.$(0, "shared init boom");
        fn1.initSharedSqlFailure = initBoom;
        final SqlException thrownSql = Assert.assertThrows(
                SqlException.class,
                () -> factory.getSharedCursor(sqlExecutionContext, 1)
        );
        fn1.initSharedSqlFailure = null;
        Assert.assertSame(initBoom, thrownSql);
        Assert.assertEquals(1, fn0.initSharedCount);
        Assert.assertEquals(1, fn0.cursorClosedSharedCount);
        Assert.assertEquals(1, base.openCount);
        Assert.assertEquals(1, base.closeCount);

        // Case 2: sole consumer fails mid-list in GroupByFunction.initShared and earlier fn0.cursorClosedShared also throws ->
        // original exception propagates unmasked with cleanup failure attached as suppressed, primary still closes.
        final IllegalStateException initRuntimeBoom = new IllegalStateException("shared init runtime boom");
        final IllegalStateException cleanupBoom = new IllegalStateException("shared init cleanup boom");
        fn0.cursorClosedSharedFailure = cleanupBoom;
        fn1.initSharedRuntimeFailure = initRuntimeBoom;
        final IllegalStateException thrownRuntime = Assert.assertThrows(
                IllegalStateException.class,
                () -> factory.getSharedCursor(sqlExecutionContext, 1)
        );
        fn0.cursorClosedSharedFailure = null;
        fn1.initSharedRuntimeFailure = null;

        Assert.assertSame(initRuntimeBoom, thrownRuntime);
        Assert.assertEquals(1, thrownRuntime.getSuppressed().length);
        Assert.assertSame(cleanupBoom, thrownRuntime.getSuppressed()[0]);
        Assert.assertEquals(2, fn0.initSharedCount);
        Assert.assertEquals(2, fn0.cursorClosedSharedCount);
        Assert.assertEquals(2, base.openCount);
        Assert.assertEquals(2, base.closeCount);

        // Factory remains reusable after the failed opens.
        try (RecordCursor s1 = factory.getSharedCursor(sqlExecutionContext, 1)) {
            rowVerifier.accept(s1);
        }
        Assert.assertEquals(3, base.openCount);
        Assert.assertEquals(3, base.closeCount);

        // Case 3: primary is already open when S1 fails mid-list in GroupByFunction.initShared ->
        // fn0 gets cursorClosedShared, primary stays open and reads valid rows, then closes cleanly.
        try (RecordCursor primary = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(4, base.openCount);
            Assert.assertEquals(3, base.closeCount);
            final int closedBefore = fn0.cursorClosedSharedCount;
            final SqlException initBoom2 = SqlException.$(0, "shared init boom with open primary");
            fn1.initSharedSqlFailure = initBoom2;
            Assert.assertSame(
                    initBoom2,
                    Assert.assertThrows(SqlException.class, () -> factory.getSharedCursor(sqlExecutionContext, 1))
            );
            fn1.initSharedSqlFailure = null;
            Assert.assertEquals(closedBefore + 1, fn0.cursorClosedSharedCount);
            // Underlying must stay open because primary is still open.
            Assert.assertEquals(3, base.closeCount);
            rowVerifier.accept(primary);
        }
        Assert.assertEquals(4, base.closeCount);
        fixture.assertSharedLifecycleOnly();
    }

    private static void assertVectorisedGroups(RecordCursor cursor) {
        long rows = 0;
        long total = 0;
        final Record rec = cursor.getRecord();
        while (cursor.hasNext()) {
            Assert.assertEquals(3L, rec.getLong(1));
            total += rec.getLong(1);
            rows++;
        }
        Assert.assertEquals(3L, rows);
        Assert.assertEquals(9L, total);
    }

    private static void createKeyedTable() throws SqlException {
        execute("CREATE TABLE tab AS (SELECT (x % 3)::INT k FROM long_sequence(9))");
    }

    private static GenericRecordMetadata keyedMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("k", ColumnType.INT));
        metadata.add(new TableColumnMetadata("c0", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("c1", ColumnType.LONG));
        return metadata;
    }

    private static SharedFixture newAsyncGroupByFactory(TrackingBaseFactory base, int sharedConsumerCount) {
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        final CountLongConstGroupByFunction count0 = new CountLongConstGroupByFunction();
        final CountLongConstGroupByFunction count1 = new CountLongConstGroupByFunction();
        count0.initValueTypes(valueTypes);
        count1.initValueTypes(valueTypes);

        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        groupByFunctions.add(count0);
        groupByFunctions.add(count1);

        final ObjList<Function> recordFunctions = new ObjList<>();
        recordFunctions.add(IntColumn.newInstance(valueTypes.getColumnCount()));
        recordFunctions.add(count0);
        recordFunctions.add(count1);

        final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn0 = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn1 = new ObjList<>();
        for (int i = 0; i < sharedConsumerCount; i++) {
            final LifecycleTrackingCountGroupByFunction s0 = new LifecycleTrackingCountGroupByFunction();
            s0.initSharedFrom(count0);
            final LifecycleTrackingCountGroupByFunction s1 = new LifecycleTrackingCountGroupByFunction();
            s1.initSharedFrom(count1);
            trackedFn0.add(s0);
            trackedFn1.add(s1);
            final ObjList<Function> shared = new ObjList<>();
            shared.add(IntColumn.newInstance(valueTypes.getColumnCount()));
            shared.add(s0);
            shared.add(s1);
            sharedRecordFunctions.add(shared);
        }

        final ListColumnFilter keyColumns = new ListColumnFilter();
        keyColumns.add(1);
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        keyTypes.add(ColumnType.INT);

        final AsyncGroupByRecordCursorFactory factory = new AsyncGroupByRecordCursorFactory(
                engine,
                new BytecodeAssembler(),
                configuration,
                messageBus,
                base,
                keyedMetadata(),
                keyColumns,
                keyTypes,
                valueTypes,
                groupByFunctions,
                null,
                new ObjList<>(),
                null,
                recordFunctions,
                new AsyncFilterResources(),
                1,
                sharedRecordFunctions
        );
        return new SharedFixture(factory, count0, count1, trackedFn0, trackedFn1);
    }

    private static SharedFixture newAsyncGroupByNotKeyedFactory(TrackingBaseFactory base, int sharedConsumerCount) {
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        final CountLongConstGroupByFunction count0 = new CountLongConstGroupByFunction();
        final CountLongConstGroupByFunction count1 = new CountLongConstGroupByFunction();
        count0.initValueTypes(valueTypes);
        count1.initValueTypes(valueTypes);

        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        groupByFunctions.add(count0);
        groupByFunctions.add(count1);

        final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn0 = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn1 = new ObjList<>();
        for (int i = 0; i < sharedConsumerCount; i++) {
            final LifecycleTrackingCountGroupByFunction s0 = new LifecycleTrackingCountGroupByFunction();
            s0.initSharedFrom(count0);
            final LifecycleTrackingCountGroupByFunction s1 = new LifecycleTrackingCountGroupByFunction();
            s1.initSharedFrom(count1);
            trackedFn0.add(s0);
            trackedFn1.add(s1);
            final ObjList<Function> shared = new ObjList<>();
            shared.add(s0);
            shared.add(s1);
            sharedRecordFunctions.add(shared);
        }

        final AsyncGroupByNotKeyedRecordCursorFactory factory = new AsyncGroupByNotKeyedRecordCursorFactory(
                engine,
                new BytecodeAssembler(),
                configuration,
                messageBus,
                base,
                notKeyedMetadata(),
                groupByFunctions,
                null,
                valueTypes.getColumnCount(),
                new AsyncFilterResources(),
                1,
                sharedRecordFunctions
        );
        return new SharedFixture(factory, count0, count1, trackedFn0, trackedFn1);
    }

    private static SharedFixture newGroupByFactory(TrackingBaseFactory base, int sharedConsumerCount) {
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        final CountLongConstGroupByFunction count0 = new CountLongConstGroupByFunction();
        final CountLongConstGroupByFunction count1 = new CountLongConstGroupByFunction();
        count0.initValueTypes(valueTypes);
        count1.initValueTypes(valueTypes);

        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        groupByFunctions.add(count0);
        groupByFunctions.add(count1);

        final ObjList<Function> recordFunctions = new ObjList<>();
        recordFunctions.add(IntColumn.newInstance(valueTypes.getColumnCount()));
        recordFunctions.add(count0);
        recordFunctions.add(count1);

        final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn0 = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn1 = new ObjList<>();
        for (int i = 0; i < sharedConsumerCount; i++) {
            final LifecycleTrackingCountGroupByFunction s0 = new LifecycleTrackingCountGroupByFunction();
            s0.initSharedFrom(count0);
            final LifecycleTrackingCountGroupByFunction s1 = new LifecycleTrackingCountGroupByFunction();
            s1.initSharedFrom(count1);
            trackedFn0.add(s0);
            trackedFn1.add(s1);
            final ObjList<Function> shared = new ObjList<>();
            shared.add(IntColumn.newInstance(valueTypes.getColumnCount()));
            shared.add(s0);
            shared.add(s1);
            sharedRecordFunctions.add(shared);
        }

        final ListColumnFilter keyColumns = new ListColumnFilter();
        keyColumns.add(1);
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        keyTypes.add(ColumnType.INT);

        final GroupByRecordCursorFactory factory = new GroupByRecordCursorFactory(
                new BytecodeAssembler(),
                configuration,
                base,
                keyColumns,
                keyTypes,
                valueTypes,
                keyedMetadata(),
                groupByFunctions,
                new ObjList<>(),
                recordFunctions,
                sharedRecordFunctions
        );
        return new SharedFixture(factory, count0, count1, trackedFn0, trackedFn1);
    }

    private static SharedFixture newGroupByNotKeyedFactory(TrackingBaseFactory base, int sharedConsumerCount) {
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        final CountLongConstGroupByFunction count0 = new CountLongConstGroupByFunction();
        final CountLongConstGroupByFunction count1 = new CountLongConstGroupByFunction();
        count0.initValueTypes(valueTypes);
        count1.initValueTypes(valueTypes);

        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        groupByFunctions.add(count0);
        groupByFunctions.add(count1);

        final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn0 = new ObjList<>();
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn1 = new ObjList<>();
        for (int i = 0; i < sharedConsumerCount; i++) {
            final LifecycleTrackingCountGroupByFunction s0 = new LifecycleTrackingCountGroupByFunction();
            s0.initSharedFrom(count0);
            final LifecycleTrackingCountGroupByFunction s1 = new LifecycleTrackingCountGroupByFunction();
            s1.initSharedFrom(count1);
            trackedFn0.add(s0);
            trackedFn1.add(s1);
            final ObjList<Function> shared = new ObjList<>();
            shared.add(s0);
            shared.add(s1);
            sharedRecordFunctions.add(shared);
        }

        final GroupByNotKeyedRecordCursorFactory factory = new GroupByNotKeyedRecordCursorFactory(
                new BytecodeAssembler(),
                configuration,
                base,
                notKeyedMetadata(),
                groupByFunctions,
                valueTypes.getColumnCount(),
                sharedRecordFunctions
        );
        return new SharedFixture(factory, count0, count1, trackedFn0, trackedFn1);
    }

    private static MaterializedRecordCursorFactory newMaterializedFactory(TrackingBaseFactory base, boolean isShared) {
        final EntityColumnFilter columns = new EntityColumnFilter();
        columns.of(base.getMetadata().getColumnCount());
        final RecordSink sink = RecordSinkFactory.getInstance(
                configuration,
                new BytecodeAssembler(),
                base.getMetadata(),
                columns
        );
        return new MaterializedRecordCursorFactory(configuration, base, sink, true, false, false, isShared);
    }

    private static io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory newVectorisedGroupByFactory(TrackingBaseFactory base) {
        final ArrayColumnTypes columnTypes = new ArrayColumnTypes();
        columnTypes.add(ColumnType.INT);
        final ObjList<VectorAggregateFunction> functions = new ObjList<>();
        final CountVectorAggregateFunction count = new CountVectorAggregateFunction(VectorAggregateFunction.GKK_VANILLA_INT);
        count.pushValueTypes(columnTypes);
        functions.add(count);

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("k", ColumnType.INT));
        metadata.add(new TableColumnMetadata("count", ColumnType.LONG));

        return new io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory(
                engine,
                configuration,
                base,
                metadata,
                columnTypes,
                1,
                functions,
                0,
                0,
                null
        );
    }

    private static GenericRecordMetadata notKeyedMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("c0", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("c1", ColumnType.LONG));
        return metadata;
    }

    private static final class LifecycleTrackingCountGroupByFunction extends CountLongConstGroupByFunction {
        int clearCount;
        int cursorClosedSharedCount;
        RuntimeException cursorClosedSharedFailure;
        int initSharedCount;
        GroupByFunction initSharedPrimary;
        RuntimeException initSharedRuntimeFailure;
        SqlException initSharedSqlFailure;
        int unsharedLifecycleCallCount;

        @Override
        public void clear() {
            clearCount++;
            super.clear();
        }

        @Override
        public void cursorClosed() {
            unsharedLifecycleCallCount++;
        }

        @Override
        public void cursorClosedShared() {
            cursorClosedSharedCount++;
            if (cursorClosedSharedFailure != null) {
                throw cursorClosedSharedFailure;
            }
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            unsharedLifecycleCallCount++;
        }

        @Override
        public void initShared(
                GroupByFunction primary,
                SymbolTableSource symbolTableSource,
                SqlExecutionContext executionContext
        ) throws SqlException {
            initSharedCount++;
            initSharedPrimary = primary;
            if (initSharedSqlFailure != null) {
                throw initSharedSqlFailure;
            }
            if (initSharedRuntimeFailure != null) {
                throw initSharedRuntimeFailure;
            }
        }
    }

    private static final class SharedFixture {
        final RecordCursorFactory factory;
        final GroupByFunction owner0;
        final GroupByFunction owner1;
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn0;
        final ObjList<LifecycleTrackingCountGroupByFunction> trackedFn1;

        SharedFixture(
                RecordCursorFactory factory,
                GroupByFunction owner0,
                GroupByFunction owner1,
                ObjList<LifecycleTrackingCountGroupByFunction> trackedFn0,
                ObjList<LifecycleTrackingCountGroupByFunction> trackedFn1
        ) {
            this.factory = factory;
            this.owner0 = owner0;
            this.owner1 = owner1;
            this.trackedFn0 = trackedFn0;
            this.trackedFn1 = trackedFn1;
        }

        // Shared clones read the owner's map value, so they bind through initShared() to their owner and never
        // run init() or cursorClosed(), which would initialize input arguments the clone never evaluates.
        void assertSharedLifecycleOnly() {
            for (int i = 0, n = trackedFn0.size(); i < n; i++) {
                assertSharedLifecycleOnly(trackedFn0.getQuick(i), owner0);
                assertSharedLifecycleOnly(trackedFn1.getQuick(i), owner1);
            }
        }

        LifecycleTrackingCountGroupByFunction sharedFn0(int consumerIdx) {
            return trackedFn0.getQuick(consumerIdx);
        }

        LifecycleTrackingCountGroupByFunction sharedFn1(int consumerIdx) {
            return trackedFn1.getQuick(consumerIdx);
        }

        private static void assertSharedLifecycleOnly(LifecycleTrackingCountGroupByFunction fn, GroupByFunction owner) {
            Assert.assertEquals(0, fn.unsharedLifecycleCallCount);
            if (fn.initSharedCount > 0) {
                Assert.assertSame(owner, fn.initSharedPrimary);
            }
        }
    }

    private static final class TrackingBaseFactory extends AbstractRecordCursorFactory {
        private final RecordCursorFactory base;
        int closeCount;
        int openCount;
        RuntimeException openFailure;

        TrackingBaseFactory(RecordCursorFactory base) {
            super(base.getMetadata());
            this.base = base;
        }

        @Override
        public RecordCursorFactory getBaseFactory() {
            return base;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (openFailure != null) {
                throw openFailure;
            }
            final RecordCursor delegate = base.getCursor(executionContext);
            openCount++;
            return new RecordCursor() {
                @Override
                public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
                    delegate.calculateSize(circuitBreaker, counter);
                }

                @Override
                public void close() {
                    closeCount++;
                    delegate.close();
                }

                @Override
                public Record getRecord() {
                    return delegate.getRecord();
                }

                @Override
                public Record getRecordB() {
                    return delegate.getRecordB();
                }

                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return delegate.getSymbolTable(columnIndex);
                }

                @Override
                public boolean hasNext() {
                    return delegate.hasNext();
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return delegate.newSymbolTable(columnIndex);
                }

                @Override
                public long preComputedStateSize() {
                    return delegate.preComputedStateSize();
                }

                @Override
                public void recordAt(Record record, long atRowId) {
                    delegate.recordAt(record, atRowId);
                }

                @Override
                public long size() {
                    return delegate.size();
                }

                @Override
                public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
                    delegate.skipRows(rowCount, maxRowsAfterSkip);
                }

                @Override
                public void toTop() {
                    delegate.toTop();
                }
            };
        }

        @Override
        public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
            if (openFailure != null) {
                throw openFailure;
            }
            final PageFrameCursor delegate = base.getPageFrameCursor(executionContext, order);
            openCount++;
            return new PageFrameCursor() {
                @Override
                public void calculateSize(RecordCursor.Counter counter) {
                    delegate.calculateSize(counter);
                }

                @Override
                public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
                    delegate.calculateSize(circuitBreaker, counter);
                }

                @Override
                public void close() {
                    closeCount++;
                    delegate.close();
                }

                @Override
                public ColumnMapping getColumnMapping() {
                    return delegate.getColumnMapping();
                }

                @Override
                public long getRemainingRowsInInterval() {
                    return delegate.getRemainingRowsInInterval();
                }

                @Override
                public StaticSymbolTable getSymbolTable(int columnIndex) {
                    return delegate.getSymbolTable(columnIndex);
                }

                @Override
                public boolean hasActivePushdownFilter() {
                    return delegate.hasActivePushdownFilter();
                }

                @Override
                public boolean hasCustomFrames() {
                    return delegate.hasCustomFrames();
                }

                @Override
                public boolean hasInexactFrames() {
                    return delegate.hasInexactFrames();
                }

                @Override
                public boolean isExternal() {
                    return delegate.isExternal();
                }

                @Override
                public SymbolTable newSymbolTable(int columnIndex) {
                    return delegate.newSymbolTable(columnIndex);
                }

                @Override
                public @Nullable PageFrame next(long skipTarget) {
                    return delegate.next(skipTarget);
                }

                @Override
                public void releaseConsumedFrames() {
                    delegate.releaseConsumedFrames();
                }

                @Override
                public void releaseOpenPartitions() {
                    delegate.releaseOpenPartitions();
                }

                @Override
                public void setPageFrameMaxRows(int maxRows) {
                    delegate.setPageFrameMaxRows(maxRows);
                }

                @Override
                public void setScanProfile(ReaderScanProfile profile) {
                    delegate.setScanProfile(profile);
                }

                @Override
                public long size() {
                    return delegate.size();
                }

                @Override
                public long sizeEstimate() {
                    return delegate.sizeEstimate();
                }

                @Override
                public long sizeUpperBound() {
                    return delegate.sizeUpperBound();
                }

                @Override
                public boolean supportsSizeCalculation() {
                    return delegate.supportsSizeCalculation();
                }

                @Override
                public void toTop() {
                    delegate.toTop();
                }
            };
        }

        @Override
        public int getScanDirection() {
            return base.getScanDirection();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return base.recordCursorSupportsRandomAccess();
        }

        @Override
        public boolean supportsPageFrameCursor() {
            return base.supportsPageFrameCursor();
        }

        @Override
        protected void _close() {
            Misc.free(base);
        }
    }
}
