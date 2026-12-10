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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.join.AsOfJoinLightNoKeyRecordCursorFactory;
import io.questdb.griffin.engine.join.CrossJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.LtJoinNoKeyRecordCursorFactory;
import io.questdb.griffin.engine.join.MaterializedRecordCursorFactory;
import io.questdb.griffin.engine.join.RecordAsAFieldRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionAllRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class CursorSizeUpperBoundTest extends AbstractCairoTest {

    @Test
    public void testAsOfAndLtJoinDelegateSizeUpperBound() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata masterMeta = singleTimestampMetadata("ts");
            final GenericRecordMetadata slaveMeta = singleTimestampMetadata("ts2");
            final GenericRecordMetadata joinMeta = new GenericRecordMetadata();
            joinMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            joinMeta.add(new TableColumnMetadata("ts2", ColumnType.TIMESTAMP));
            joinMeta.setTimestampIndex(0);

            try (
                    AsOfJoinLightNoKeyRecordCursorFactory asOf = new AsOfJoinLightNoKeyRecordCursorFactory(
                            joinMeta,
                            new StubFactory(masterMeta, 200, 300),
                            new StubFactory(slaveMeta, 50, 75),
                            1,
                            Numbers.LONG_NULL
                    );
                    RecordCursor asOfCursor = asOf.getCursor(sqlExecutionContext);
                    LtJoinNoKeyRecordCursorFactory lt = new LtJoinNoKeyRecordCursorFactory(
                            joinMeta,
                            new StubFactory(masterMeta, 200, 300),
                            new StubFactory(slaveMeta, 50, 75),
                            1,
                            Numbers.LONG_NULL
                    );
                    RecordCursor ltCursor = lt.getCursor(sqlExecutionContext)
            ) {
                Assert.assertFalse(asOfCursor.isSizeCheap());
                Assert.assertEquals(200, asOfCursor.sizeEstimate());
                Assert.assertEquals(300, asOfCursor.sizeUpperBound());

                Assert.assertFalse(ltCursor.isSizeCheap());
                Assert.assertEquals(200, ltCursor.sizeEstimate());
                Assert.assertEquals(300, ltCursor.sizeUpperBound());
            }
        });
    }

    @Test
    public void testCrossJoinMultipliesSizeUpperBound() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata meta = singleTimestampMetadata("ts");
            final GenericRecordMetadata joinMeta = new GenericRecordMetadata();
            joinMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            joinMeta.add(new TableColumnMetadata("ts2", ColumnType.TIMESTAMP));

            try (
                    CrossJoinRecordCursorFactory normal = new CrossJoinRecordCursorFactory(
                            joinMeta,
                            new StubFactory(meta, 200, 300),
                            new StubFactory(meta, 10, 15),
                            1
                    );
                    RecordCursor normalCursor = normal.getCursor(sqlExecutionContext);
                    CrossJoinRecordCursorFactory zero = new CrossJoinRecordCursorFactory(
                            joinMeta,
                            new StubFactory(meta, 0, 0),
                            new StubFactory(meta, 10, Long.MAX_VALUE),
                            1
                    );
                    RecordCursor zeroCursor = zero.getCursor(sqlExecutionContext);
                    CrossJoinRecordCursorFactory unknown = new CrossJoinRecordCursorFactory(
                            joinMeta,
                            new StubFactory(meta, 200, -1),
                            new StubFactory(meta, 10, 15),
                            1
                    );
                    RecordCursor unknownCursor = unknown.getCursor(sqlExecutionContext);
                    CrossJoinRecordCursorFactory overflow = new CrossJoinRecordCursorFactory(
                            joinMeta,
                            new StubFactory(meta, 10, Long.MAX_VALUE / 2),
                            new StubFactory(meta, 10, 4),
                            1
                    );
                    RecordCursor overflowCursor = overflow.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(2_000, normalCursor.sizeEstimate());
                Assert.assertEquals(4_500, normalCursor.sizeUpperBound());
                Assert.assertEquals(0, zeroCursor.sizeUpperBound());
                Assert.assertEquals(-1, unknownCursor.sizeUpperBound());
                Assert.assertEquals(Long.MAX_VALUE, overflowCursor.sizeUpperBound());
            }
        });
    }

    @Test
    public void testDelegatingWrappersPropagateSizeUpperBound() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata meta = singleTimestampMetadata("ts");
            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            ecf.of(meta.getColumnCount());
            final RecordSink sink = RecordSinkFactory.getInstance(configuration, asm, meta, ecf);
            final ListColumnFilter sortFilter = new ListColumnFilter();
            sortFilter.add(1);
            final RecordComparator comparator = new NoOpComparator();

            try (
                    MaterializedRecordCursorFactory strictMat = new MaterializedRecordCursorFactory(
                            configuration,
                            new StubFactory(meta, 200, 300),
                            sink,
                            true,
                            true,
                            false
                    );
                    RecordCursor strictCursor = strictMat.getCursor(sqlExecutionContext);
                    MaterializedRecordCursorFactory laxMat = new MaterializedRecordCursorFactory(
                            configuration,
                            new StubFactory(meta, 200, 300),
                            sink,
                            false,
                            true,
                            false
                    );
                    RecordCursor laxCursor = laxMat.getCursor(sqlExecutionContext);
                    RecordAsAFieldRecordCursorFactory recordField = new RecordAsAFieldRecordCursorFactory(
                            new StubFactory(meta, 200, 300),
                            "r"
                    );
                    RecordCursor recordFieldCursor = recordField.getCursor(sqlExecutionContext);
                    SortedRecordCursorFactory sorted = new SortedRecordCursorFactory(
                            configuration,
                            meta,
                            new StubFactory(meta, 200, 300),
                            sink,
                            comparator,
                            sortFilter,
                            configuration.getSqlSortValueMaxBytes()
                    );
                    RecordCursor sortedCursor = sorted.getCursor(sqlExecutionContext);
                    SortedLightRecordCursorFactory sortedLight = new SortedLightRecordCursorFactory(
                            configuration,
                            meta,
                            new StubFactory(meta, 200, 300),
                            comparator,
                            sortFilter
                    );
                    RecordCursor sortedLightCursor = sortedLight.getCursor(sqlExecutionContext)
            ) {
                for (RecordCursor c : new RecordCursor[]{
                        strictCursor, laxCursor, recordFieldCursor, sortedCursor, sortedLightCursor
                }) {
                    Assert.assertFalse(c.isSizeCheap());
                    Assert.assertEquals(200, c.sizeEstimate());
                    Assert.assertEquals(300, c.sizeUpperBound());
                }
            }
        });
    }

    @Test
    public void testUnionAllSumsSizeUpperBound() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata meta = singleTimestampMetadata("ts");
            try (
                    UnionAllRecordCursorFactory union = new UnionAllRecordCursorFactory(
                            meta,
                            new StubFactory(meta, 200, 300),
                            new StubFactory(meta, 200, 300),
                            null,
                            null
                    );
                    RecordCursor unionCursor = union.getCursor(sqlExecutionContext);
                    UnionAllRecordCursorFactory unknown = new UnionAllRecordCursorFactory(
                            meta,
                            new StubFactory(meta, 200, 300),
                            new StubFactory(meta, 200, -1),
                            null,
                            null
                    );
                    RecordCursor unknownCursor = unknown.getCursor(sqlExecutionContext);
                    UnionAllRecordCursorFactory overflow = new UnionAllRecordCursorFactory(
                            meta,
                            new StubFactory(meta, 100, Long.MAX_VALUE - 5),
                            new StubFactory(meta, 100, 10),
                            null,
                            null
                    );
                    RecordCursor overflowCursor = overflow.getCursor(sqlExecutionContext)
            ) {
                Assert.assertFalse(unionCursor.isSizeCheap());
                Assert.assertEquals(400, unionCursor.sizeEstimate());
                Assert.assertEquals(600, unionCursor.sizeUpperBound());
                Assert.assertEquals(-1, unknownCursor.sizeUpperBound());
                Assert.assertEquals(Long.MAX_VALUE, overflowCursor.sizeUpperBound());
            }
        });
    }

    private static GenericRecordMetadata singleTimestampMetadata(String name) {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata(name, ColumnType.TIMESTAMP));
        meta.setTimestampIndex(0);
        return meta;
    }

    private static final class NoOpComparator implements RecordComparator {
        @Override
        public int compare(Record record) {
            return 0;
        }

        @Override
        public void setLeft(Record record) {
        }
    }

    private static final class StubCursor implements RecordCursor {
        private final long estimate;
        private final long upperBound;

        StubCursor(long estimate, long upperBound) {
            this.estimate = estimate;
            this.upperBound = upperBound;
        }

        @Override
        public void close() {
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
        public boolean isSizeCheap() {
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
            return -1;
        }

        @Override
        public long sizeEstimate() {
            return estimate;
        }

        @Override
        public long sizeUpperBound() {
            return upperBound;
        }

        @Override
        public void toTop() {
        }
    }

    private static final class StubFactory extends AbstractRecordCursorFactory {
        private final StubCursor cursor;

        StubFactory(RecordMetadata metadata, long estimate, long upperBound) {
            super(metadata);
            this.cursor = new StubCursor(estimate, upperBound);
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            return cursor;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("stub");
        }
    }
}
