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

package io.questdb.griffin.engine.functions.test;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Throws {@link io.questdb.cairo.sql.TableReferenceOutOfDateException} on getCursor calls
 * while holding some native memory for the factory.
 */
public class TestTableReferenceOutOfDateFunctionFactory implements FunctionFactory {
    private static final RecordMetadata METADATA = new GenericRecordMetadata();
    private static final String SIGNATURE = "test_table_reference_out_of_date()";

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return new CursorFunction(new TestTableReferenceOutOfDateCursorFactory(METADATA));
    }

    private static class TestTableReferenceOutOfDateCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        private DirectIntList mem = new DirectIntList(42, MemoryTag.NATIVE_DEFAULT);

        public TestTableReferenceOutOfDateCursorFactory(RecordMetadata metadata) {
            super(metadata);
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table(SIGNATURE);
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            return new CursorBatchSource(this, columnIndexes);
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            throw TableReferenceOutOfDateException.of("test_table_reference_out_of_date");
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(SIGNATURE);
        }

        @Override
        protected void _close() {
            final DirectIntList mem = this.mem;
            this.mem = null;
            Throwable failure = null;
            try {
                super._close();
            } catch (Throwable th) {
                failure = th;
            }
            failure = Misc.freeBestEffort(failure, mem);
            CairoException.rethrowCleanupFailure(failure);
        }
    }
}
