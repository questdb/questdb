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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.orderby.SortColumn;
import org.junit.Assert;
import org.junit.Test;

public class SortColumnTest {

    @Test
    public void testEncode() {
        Assert.assertEquals(8, SortColumn.encode(7, false));
        Assert.assertEquals(-8, SortColumn.encode(7, true));
        Assert.assertEquals(8 | 1 << 29, SortColumn.encode(7, false, true));
        Assert.assertEquals(-(8 | 1 << 30), SortColumn.encode(7, true, false));
    }

    @Test
    public void testHasNullOrder() {
        Assert.assertFalse(SortColumn.hasNullOrder(SortColumn.encode(3, false)));
        Assert.assertFalse(SortColumn.hasNullOrder(SortColumn.encode(3, true)));
        Assert.assertTrue(SortColumn.hasNullOrder(SortColumn.encode(3, false, true)));
        Assert.assertTrue(SortColumn.hasNullOrder(SortColumn.encode(3, true, false)));

        final ListColumnFilter filter = new ListColumnFilter();
        filter.add(SortColumn.encode(0, false));
        filter.add(SortColumn.encode(1, true));
        Assert.assertFalse(SortColumn.hasNullOrder(filter));
        filter.add(SortColumn.encode(2, true, true));
        Assert.assertTrue(SortColumn.hasNullOrder(filter));
    }

    @Test
    public void testPlan() {
        final ListColumnFilter filter = new ListColumnFilter();
        filter.add(SortColumn.encode(0, false));
        filter.add(SortColumn.encode(0, true));
        filter.add(SortColumn.encode(0, false, true));
        filter.add(SortColumn.encode(0, true, true));
        filter.add(SortColumn.encode(0, false, false));
        filter.add(SortColumn.encode(0, true, false));
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("x", ColumnType.INT));
        final TextPlanSink sink = new TextPlanSink();
        sink.setMetadata(metadata);
        filter.toPlan(sink);
        Assert.assertEquals(
                "x, x desc, x nulls first, x desc nulls first, x nulls last, x desc nulls last",
                sink.getSink().toString()
        );
    }

    @Test
    public void testRoundTrip() {
        for (int index : new int[]{0, 7, 10_000}) {
            // plain
            for (boolean desc : new boolean[]{false, true}) {
                int e = SortColumn.encode(index, desc);
                Assert.assertEquals(index, SortColumn.columnIndex(e));
                Assert.assertEquals(desc, SortColumn.isDesc(e));
                Assert.assertFalse(SortColumn.hasNullOrder(e));
                Assert.assertEquals(desc ? -(index + 1) : index + 1, e);
            }
            // placement
            for (boolean desc : new boolean[]{false, true}) {
                for (boolean nullsFirst : new boolean[]{false, true}) {
                    int e = SortColumn.encode(index, desc, nullsFirst);
                    Assert.assertEquals(index, SortColumn.columnIndex(e));
                    Assert.assertEquals(desc, SortColumn.isDesc(e));
                    Assert.assertEquals(nullsFirst, SortColumn.isNullsFirst(e));
                    Assert.assertTrue(SortColumn.hasNullOrder(e));
                }
            }
        }
    }
}
