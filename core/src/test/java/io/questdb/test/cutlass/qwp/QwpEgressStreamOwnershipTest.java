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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.qwp.server.egress.QwpEgressProcessorState;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class QwpEgressStreamOwnershipTest extends AbstractCairoTest {

    @Test
    public void testPageFrameHandoffAfterPreparationFailure() throws Exception {
        assertHandoffAfterPreparationFailure(true);
    }

    @Test
    public void testResultBatchHandoffAfterPreparationFailure() throws Exception {
        assertHandoffAfterPreparationFailure(false);
    }

    private void assertHandoffAfterPreparationFailure(boolean pageFrame) throws Exception {
        assertMemoryLeak(() -> {
            final var previousEngine = sqlExecutionContext.getQueryEngine();
            final String sql = "select * from ticks";
            final OutOfMemoryError failure = new OutOfMemoryError("cache key");
            final CharSequence badKey = new StringSink() {
                @Override
                public String toString() {
                    throw failure;
                }
            };
            try (var state = new QwpEgressProcessorState(configuration)) {
                sqlExecutionContext.setQueryEngine(pageFrame ? QueryEngine.LEGACY : QueryEngine.BATCH);
                execute("create table ticks as (select x id, x::timestamp ts from long_sequence(3)) timestamp(ts) partition by day bypass wal");
                RecordCursorFactory factory = select(sql);
                RecordCursor recordCursor = null;
                PageFrameCursor frameCursor = null;
                boolean ownedByState = false;
                try {
                    if (pageFrame) {
                        final PageFrameCursor cursor = frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                        Assert.assertNotNull(cursor);
                        Assert.assertSame(failure, Assert.assertThrows(OutOfMemoryError.class,
                                () -> state.beginStreamingPageFrame(1, factory, cursor, false, null, 2, 3, badKey, CompiledQuery.SELECT, true)));
                        Assert.assertFalse(state.isStreamingActive());
                        Assert.assertNull(state.getStreamingSymbolTableSource());
                        state.beginStreamingPageFrame(2, factory, cursor, false, null, 2, 3, sql, CompiledQuery.SELECT, true);
                        ownedByState = true;
                        Assert.assertNotNull(state.advanceToPageFrame());
                        Assert.assertEquals(3, state.getStreamingPageFrameRowHi());
                    } else {
                        final RecordCursor cursor = recordCursor = factory.getCursor(sqlExecutionContext);
                        Assert.assertSame(failure, Assert.assertThrows(OutOfMemoryError.class,
                                () -> state.beginStreaming(1, factory, cursor, 2, 3, badKey, CompiledQuery.SELECT, true)));
                        Assert.assertFalse(state.isStreamingActive());
                        Assert.assertNull(state.getStreamingSymbolTableSource());
                        state.beginStreaming(2, factory, cursor, 2, 3, sql, CompiledQuery.SELECT, true);
                        ownedByState = true;
                        final var batch = state.getStreamingResultBatch();
                        Assert.assertNotNull(batch);
                        for (int i = 1; i <= 3; i++) {
                            Assert.assertTrue(batch.ensureRows());
                            Assert.assertEquals(i, batch.nextRow().getLong(0));
                        }
                        Assert.assertFalse(batch.ensureRows());
                    }
                } finally {
                    if (!ownedByState && state.getStreamingSymbolTableSource() == null) {
                        Misc.free(recordCursor);
                        Misc.free(frameCursor);
                        Misc.free(factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }
}
