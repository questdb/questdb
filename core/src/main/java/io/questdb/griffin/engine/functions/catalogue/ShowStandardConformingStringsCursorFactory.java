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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.SingleValueRecordCursor;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

public class ShowStandardConformingStringsCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
    private final static GenericRecordMetadata METADATA = new GenericRecordMetadata();
    private static final StringValueRecord RECORD = new StringValueRecord("on");
    private final SingleValueRecordCursor cursor = new SingleValueRecordCursor(RECORD);

    public ShowStandardConformingStringsCursorFactory() {
        super(METADATA);
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        return new ExplainNode("Function Scan").table("show").detail("parameter", "standard_conforming_strings");
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) {
        return cursor.of(executionContext.getCircuitBreaker());
    }

    @Override
    public BatchSource newBatchSource(IntList columnIndexes) {
        return new CursorBatchSource(this, columnIndexes);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("standard_conforming_strings");
    }

    static {
        METADATA.add(new TableColumnMetadata("standard_conforming_strings", ColumnType.STRING));
    }
}
