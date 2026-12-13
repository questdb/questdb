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
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.groupby.CountDistinctLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.SharedCursorOwnership;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class SharedCursorOwnershipTest extends AbstractCairoTest {

    @Test
    public void testAsyncGroupByKeyedEarlyPrimaryCloseReclaimAndFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k LONG, v LONG)");
            execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30)");

            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("s", ColumnType.LONG));

            final ListColumnFilter listColumnFilter = new ListColumnFilter();
            listColumnFilter.add(1);

            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.LONG);

            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            valueTypes.add(ColumnType.LONG);

            final SumLongGroupByFunction primarySum = new SumLongGroupByFunction(LongColumn.newInstance(1));
            primarySum.initValueIndex(0);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primarySum);

            final ObjList<Function> keyFunctions = new ObjList<>();
            keyFunctions.add(LongColumn.newInstance(0));

            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(LongColumn.newInstance(1));
            recordFunctions.add(primarySum);

            final SumLongGroupByFunction sharedSum = new SumLongGroupByFunction(LongColumn.newInstance(1));
            sharedSum.initValueIndex(0);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(LongColumn.newInstance(1));
            sharedFuncs.add(sharedSum);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);

            try (AsyncGroupByRecordCursorFactory factory = new AsyncGroupByRecordCursorFactory(
                    engine,
                    new BytecodeAssembler(),
                    configuration,
                    engine.getMessageBus(),
                    select("SELECT k, v FROM t"),
                    metadata,
                    listColumnFilter,
                    keyTypes,
                    valueTypes,
                    groupByFunctions,
                    null,
                    keyFunctions,
                    null,
                    recordFunctions,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    1,
                    sharedRecordFunctions
            )) {
                // Primary opens first, shared opens second, primary closes early BEFORE build.
                final RecordCursor primary0 = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared0 = factory.getSharedCursor(sqlExecutionContext, 1);
                primary0.close();

                assertKeyedSums(shared0);
                shared0.close();

                // Primary opens first, shared opens second, primary builds and closes early before shared reads.
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedSums(primary);
                primary.close();

                assertKeyedSums(shared);
                shared.close();

                // Shared opens first, primary claims and closes early, primary re-claims and rewinds.
                final RecordCursor shared2 = factory.getSharedCursor(sqlExecutionContext, 1);
                final RecordCursor primary2 = factory.getCursor(sqlExecutionContext);
                assertKeyedSums(primary2);
                primary2.close();

                final RecordCursor primaryReclaimed = factory.getCursor(sqlExecutionContext);
                Assert.assertSame(primary2, primaryReclaimed);
                assertKeyedSums(primaryReclaimed);
                primaryReclaimed.close();

                assertKeyedSums(shared2);
                shared2.close();

                // Factory close with an unclosed shared cursor must release owner state and clear shared functions.
                final RecordCursor leakedShared = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedSums(leakedShared);
                factory.close();
                Assert.assertEquals(0, sharedFuncs.size());
                leakedShared.close();
            }
        });
    }

    @Test
    public void testAsyncGroupByNotKeyedEarlyPrimaryCloseReclaimAndFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k LONG)");
            execute("INSERT INTO t VALUES (10), (20), (30)");

            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.LONG));

            final SumLongGroupByFunction primarySum = new SumLongGroupByFunction(LongColumn.newInstance(0));
            primarySum.initValueIndex(0);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primarySum);

            final SumLongGroupByFunction sharedSum = new SumLongGroupByFunction(LongColumn.newInstance(0));
            sharedSum.initValueIndex(0);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(sharedSum);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);

            try (AsyncGroupByNotKeyedRecordCursorFactory factory = new AsyncGroupByNotKeyedRecordCursorFactory(
                    engine,
                    new BytecodeAssembler(),
                    configuration,
                    engine.getMessageBus(),
                    select("SELECT k FROM t"),
                    metadata,
                    groupByFunctions,
                    null,
                    1,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    1,
                    sharedRecordFunctions
            )) {
                // Primary opens first, shared opens second, primary closes early BEFORE build.
                final RecordCursor primary0 = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared0 = factory.getSharedCursor(sqlExecutionContext, 1);
                primary0.close();

                Assert.assertTrue(shared0.hasNext());
                Assert.assertEquals(60L, shared0.getRecord().getLong(0));
                Assert.assertFalse(shared0.hasNext());
                shared0.close();

                // Primary opens first, shared opens second, primary builds and closes early before shared reads.
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared = factory.getSharedCursor(sqlExecutionContext, 1);
                Assert.assertTrue(primary.hasNext());
                Assert.assertEquals(60L, primary.getRecord().getLong(0));
                Assert.assertFalse(primary.hasNext());
                primary.close();

                Assert.assertTrue(shared.hasNext());
                Assert.assertEquals(60L, shared.getRecord().getLong(0));
                Assert.assertFalse(shared.hasNext());
                shared.close();

                // Shared opens first, primary claims and closes early, primary re-claims and rewinds.
                final RecordCursor shared2 = factory.getSharedCursor(sqlExecutionContext, 1);
                final RecordCursor primary2 = factory.getCursor(sqlExecutionContext);
                Assert.assertTrue(primary2.hasNext());
                Assert.assertEquals(60L, primary2.getRecord().getLong(0));
                Assert.assertFalse(primary2.hasNext());
                primary2.close();

                final RecordCursor primaryReclaimed = factory.getCursor(sqlExecutionContext);
                Assert.assertSame(primary2, primaryReclaimed);
                Assert.assertTrue(primaryReclaimed.hasNext());
                Assert.assertEquals(60L, primaryReclaimed.getRecord().getLong(0));
                Assert.assertFalse(primaryReclaimed.hasNext());
                primaryReclaimed.close();

                Assert.assertTrue(shared2.hasNext());
                Assert.assertEquals(60L, shared2.getRecord().getLong(0));
                shared2.close();

                // Factory close with an unclosed shared cursor must still release owner state cleanly.
                final RecordCursor leakedShared = factory.getSharedCursor(sqlExecutionContext, 1);
                Assert.assertTrue(leakedShared.hasNext());
                Assert.assertEquals(60L, leakedShared.getRecord().getLong(0));
                factory.close();
                Assert.assertEquals(0, sharedFuncs.size());
                leakedShared.close();
            }
        });
    }

    @Test
    public void testCloseSharedFunctionsSkipsNullSlotsAndFreeClearsListsOnFailure() {
        // GroupByRecordCursorFactory.freeSharedRecordFunctionsBestEffort() must clear inner lists
        // (and the outer list) even when a function close throws, while still closing subsequent entries.
        final RuntimeException closeBoom = new RuntimeException("close boom");
        final RecordingPlainFunction failingFn = new RecordingPlainFunction(closeBoom);
        final RecordingPlainFunction survivingFn = new RecordingPlainFunction(null);
        final ObjList<Function> innerFunctions = new ObjList<>();
        innerFunctions.add(failingFn);
        innerFunctions.add(survivingFn);

        final ObjList<ObjList<Function>> sharedLists = new ObjList<>();
        sharedLists.add(null);
        sharedLists.add(innerFunctions);

        final Throwable cleanupFailure = GroupByRecordCursorFactory.freeSharedRecordFunctionsBestEffort(null, sharedLists);
        Assert.assertSame(closeBoom, cleanupFailure);
        Assert.assertEquals(1, failingFn.closeCount);
        Assert.assertEquals(1, survivingFn.closeCount);
        Assert.assertEquals(0, innerFunctions.size());
        Assert.assertEquals(0, sharedLists.size());

        // GroupByUtils.closeSharedFunctions() must skip null slots identically under -ea and -da
        // while closing and clearing every remaining function.
        final RecordingGroupByFunction gbf = new RecordingGroupByFunction();
        final RecordingPlainFunction plainFn = new RecordingPlainFunction(null);
        final ObjList<Function> sparseFunctions = new ObjList<>();
        sparseFunctions.add(null);
        sparseFunctions.add(gbf);
        sparseFunctions.add(null);
        sparseFunctions.add(plainFn);

        Assert.assertNull(GroupByUtils.closeSharedFunctions(null, sparseFunctions));
        Assert.assertEquals(1, gbf.cursorClosedSharedCount);
        Assert.assertEquals(0, gbf.cursorClosedCount);
        Assert.assertEquals(1, gbf.clearCount);
        Assert.assertEquals(1, plainFn.cursorClosedCount);
        Assert.assertEquals(1, plainFn.clearCount);
    }

    @Test
    public void testGroupByKeyedEarlyPrimaryCloseReclaimAndFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k LONG, v LONG)");
            execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30)");

            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("s", ColumnType.LONG));

            final ListColumnFilter listColumnFilter = new ListColumnFilter();
            listColumnFilter.add(1);

            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.LONG);

            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            valueTypes.add(ColumnType.LONG);

            final SumLongGroupByFunction primarySum = new SumLongGroupByFunction(LongColumn.newInstance(1));
            primarySum.initValueIndex(0);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primarySum);

            final ObjList<Function> keyFunctions = new ObjList<>();
            keyFunctions.add(LongColumn.newInstance(0));

            final ObjList<Function> recordFunctions = new ObjList<>();
            recordFunctions.add(LongColumn.newInstance(1));
            recordFunctions.add(primarySum);

            final SumLongGroupByFunction sharedSum = new SumLongGroupByFunction(LongColumn.newInstance(1));
            sharedSum.initValueIndex(0);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(LongColumn.newInstance(1));
            sharedFuncs.add(sharedSum);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);

            try (GroupByRecordCursorFactory factory = new GroupByRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    select("SELECT k, v FROM t"),
                    listColumnFilter,
                    keyTypes,
                    valueTypes,
                    metadata,
                    groupByFunctions,
                    keyFunctions,
                    recordFunctions,
                    sharedRecordFunctions
            )) {
                // Primary opens first, shared opens second, primary closes early BEFORE build.
                final RecordCursor primary0 = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared0 = factory.getSharedCursor(sqlExecutionContext, 1);
                primary0.close();

                assertKeyedSums(shared0);
                shared0.close();

                // Primary opens first, shared opens second, primary builds and closes early before shared reads.
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedSums(primary);
                primary.close();

                assertKeyedSums(shared);
                shared.close();

                // Shared opens first, primary claims and closes early, primary re-claims and rewinds.
                final RecordCursor shared2 = factory.getSharedCursor(sqlExecutionContext, 1);
                final RecordCursor primary2 = factory.getCursor(sqlExecutionContext);
                assertKeyedSums(primary2);
                primary2.close();

                final RecordCursor primaryReclaimed = factory.getCursor(sqlExecutionContext);
                Assert.assertSame(primary2, primaryReclaimed);
                assertKeyedSums(primaryReclaimed);
                primaryReclaimed.close();

                assertKeyedSums(shared2);
                shared2.close();

                // Factory close with an unclosed shared cursor must release owner state and clear shared functions.
                final RecordCursor leakedShared = factory.getSharedCursor(sqlExecutionContext, 1);
                assertKeyedSums(leakedShared);
                factory.close();
                Assert.assertEquals(0, sharedFuncs.size());
                leakedShared.close();
            }
        });
    }

    @Test
    public void testGroupByNotKeyedEarlyPrimaryCloseReclaimAndFactoryClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k LONG)");
            execute("INSERT INTO t VALUES (10), (20), (10), (30)");

            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("cnt", ColumnType.LONG));

            final CountDistinctLongGroupByFunction primaryCnt = new CountDistinctLongGroupByFunction(LongColumn.newInstance(0), 16, 0.5);
            primaryCnt.initValueIndex(0);
            final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
            groupByFunctions.add(primaryCnt);

            final CountDistinctLongGroupByFunction sharedCnt = new CountDistinctLongGroupByFunction(LongColumn.newInstance(0), 16, 0.5);
            sharedCnt.initValueIndex(0);
            final ObjList<Function> sharedFuncs = new ObjList<>();
            sharedFuncs.add(sharedCnt);
            final ObjList<ObjList<Function>> sharedRecordFunctions = new ObjList<>();
            sharedRecordFunctions.add(sharedFuncs);

            try (GroupByNotKeyedRecordCursorFactory factory = new GroupByNotKeyedRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    select("SELECT k FROM t"),
                    metadata,
                    groupByFunctions,
                    2,
                    sharedRecordFunctions
            )) {
                // Primary opens first, shared opens second, primary closes early BEFORE build.
                final RecordCursor primary0 = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared0 = factory.getSharedCursor(sqlExecutionContext, 1);
                primary0.close();

                Assert.assertTrue(shared0.hasNext());
                Assert.assertEquals(3L, shared0.getRecord().getLong(0));
                Assert.assertFalse(shared0.hasNext());
                shared0.close();

                // Primary opens first, shared opens second, primary builds and closes early before shared reads.
                final RecordCursor primary = factory.getCursor(sqlExecutionContext);
                final RecordCursor shared = factory.getSharedCursor(sqlExecutionContext, 1);
                Assert.assertTrue(primary.hasNext());
                Assert.assertEquals(3L, primary.getRecord().getLong(0));
                Assert.assertFalse(primary.hasNext());
                primary.close();

                Assert.assertTrue(shared.hasNext());
                Assert.assertEquals(3L, shared.getRecord().getLong(0));
                Assert.assertFalse(shared.hasNext());
                shared.close();

                // Shared opens first, primary claims and closes early, primary re-claims and rewinds.
                final RecordCursor shared2 = factory.getSharedCursor(sqlExecutionContext, 1);
                final RecordCursor primary2 = factory.getCursor(sqlExecutionContext);
                Assert.assertTrue(primary2.hasNext());
                Assert.assertEquals(3L, primary2.getRecord().getLong(0));
                Assert.assertFalse(primary2.hasNext());
                primary2.close();

                final RecordCursor primaryReclaimed = factory.getCursor(sqlExecutionContext);
                Assert.assertSame(primary2, primaryReclaimed);
                Assert.assertTrue(primaryReclaimed.hasNext());
                Assert.assertEquals(3L, primaryReclaimed.getRecord().getLong(0));
                Assert.assertFalse(primaryReclaimed.hasNext());
                primaryReclaimed.close();

                Assert.assertTrue(shared2.hasNext());
                Assert.assertEquals(3L, shared2.getRecord().getLong(0));
                shared2.close();

                // Factory close with an unclosed shared cursor must still release owner state cleanly.
                final RecordCursor leakedShared = factory.getSharedCursor(sqlExecutionContext, 1);
                Assert.assertTrue(leakedShared.hasNext());
                Assert.assertEquals(3L, leakedShared.getRecord().getLong(0));
                factory.close();
                Assert.assertEquals(0, sharedFuncs.size());
                leakedShared.close();
            }
        });
    }

    @Test
    public void testStateMachineEarlyPrimaryCloseReclaimAndClear() {
        final AtomicInteger closeCount = new AtomicInteger();
        final RecordCursor owner = new CountingCloseCursor(closeCount);

        // 1. Shared opens first -> primary claims -> primary closes early -> last shared releases.
        final SharedCursorOwnership sharedFirst = new SharedCursorOwnership(owner, false);
        final SharedCursorOwnership.Holder h1 = sharedFirst.newHolder();
        final SharedCursorOwnership.Holder h2 = sharedFirst.newHolder();
        h1.hold();
        h1.hold(); // idempotent
        h2.hold();
        Assert.assertTrue(sharedFirst.claimPrimary());
        Assert.assertFalse(sharedFirst.releasePrimary());
        Assert.assertFalse(sharedFirst.releasePrimary()); // idempotent
        Assert.assertEquals(0, closeCount.get());
        h1.release();
        h1.release(); // idempotent
        Assert.assertEquals(0, closeCount.get());
        // Re-claim while h2 still holds.
        Assert.assertTrue(sharedFirst.claimPrimary());
        Assert.assertFalse(sharedFirst.releasePrimary());
        Assert.assertEquals(0, closeCount.get());
        h2.release();
        Assert.assertEquals(1, closeCount.get());

        // 2. Primary opens first (lazy ownership init with isPrimaryHeld=true) -> shared closes first -> primary closes last.
        closeCount.set(0);
        final SharedCursorOwnership primaryFirst = new SharedCursorOwnership(owner, true);
        final SharedCursorOwnership.Holder h3 = primaryFirst.newHolder();
        h3.hold();
        h3.release();
        Assert.assertEquals(0, closeCount.get());
        Assert.assertTrue(primaryFirst.releasePrimary());

        // 3. Primary opens first -> shared opens -> primary closes early -> shared closes owner.
        closeCount.set(0);
        final SharedCursorOwnership primaryEarlyClose = new SharedCursorOwnership(owner, true);
        final SharedCursorOwnership.Holder h4 = primaryEarlyClose.newHolder();
        h4.hold();
        Assert.assertFalse(primaryEarlyClose.releasePrimary());
        Assert.assertEquals(0, closeCount.get());
        h4.release();
        Assert.assertEquals(1, closeCount.get());

        // 4. Next execution on same ownership: primary opens first via markPrimaryOpen().
        Assert.assertFalse(primaryEarlyClose.claimPrimary());
        primaryEarlyClose.markPrimaryOpen();
        h4.hold();
        Assert.assertFalse(primaryEarlyClose.releasePrimary());
        h4.release();
        Assert.assertEquals(2, closeCount.get());

        // 5. Factory clear() with leaked holder lets owner close unconditionally and makes late release a no-op.
        closeCount.set(0);
        final SharedCursorOwnership leaked = new SharedCursorOwnership(owner, false);
        final SharedCursorOwnership.Holder h5 = leaked.newHolder();
        h5.hold();
        leaked.clear();
        Assert.assertTrue(leaked.releasePrimary());
        h5.release();
        Assert.assertEquals(0, closeCount.get());
    }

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
            }
        });
    }

    private static void assertKeyedSums(RecordCursor cursor) {
        long sumFor1 = -1;
        long sumFor2 = -1;
        int rowCount = 0;
        final Record rec = cursor.getRecord();
        while (cursor.hasNext()) {
            final long k = rec.getLong(0);
            final long s = rec.getLong(1);
            if (k == 1L) {
                Assert.assertEquals(-1L, sumFor1);
                sumFor1 = s;
            } else if (k == 2L) {
                Assert.assertEquals(-1L, sumFor2);
                sumFor2 = s;
            } else {
                Assert.fail("unexpected key: " + k);
            }
            rowCount++;
        }
        Assert.assertEquals(2, rowCount);
        Assert.assertEquals(30L, sumFor1);
        Assert.assertEquals(30L, sumFor2);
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
            final String plan = formatPlan(factory);
            Assert.assertTrue("expected (Shared) in plan:\n" + plan, plan.contains("(Shared)"));
            final String expectedGroupBy = parallel ? "Async Group By" : "GroupBy vectorized: false";
            Assert.assertTrue("expected " + expectedGroupBy + " in plan:\n" + plan, plan.contains(expectedGroupBy));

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

    private static final class CountingCloseCursor implements RecordCursor {
        private final AtomicInteger closeCount;

        private CountingCloseCursor(AtomicInteger closeCount) {
            this.closeCount = closeCount;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }

        @Override
        public Record getRecord() {
            return null;
        }

        @Override
        public Record getRecordB() {
            return null;
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public void toTop() {
        }
    }

    private static final class RecordingGroupByFunction extends SumLongGroupByFunction {
        private int clearCount;
        private int cursorClosedCount;
        private int cursorClosedSharedCount;

        private RecordingGroupByFunction() {
            super(LongColumn.newInstance(0));
        }

        @Override
        public void clear() {
            clearCount++;
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public void cursorClosedShared() {
            cursorClosedSharedCount++;
        }
    }

    private static final class RecordingPlainFunction extends LongFunction {
        private final RuntimeException throwOnClose;
        private int clearCount;
        private int closeCount;
        private int cursorClosedCount;

        private RecordingPlainFunction(RuntimeException throwOnClose) {
            this.throwOnClose = throwOnClose;
        }

        @Override
        public void clear() {
            clearCount++;
        }

        @Override
        public void close() {
            closeCount++;
            if (throwOnClose != null) {
                throw throwOnClose;
            }
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public long getLong(Record rec) {
            return 0;
        }
    }
}
