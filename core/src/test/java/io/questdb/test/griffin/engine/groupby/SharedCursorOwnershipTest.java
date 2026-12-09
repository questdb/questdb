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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.groupby.CountDistinctLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SharedCursorOwnership;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class SharedCursorOwnershipTest extends AbstractCairoTest {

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
}
