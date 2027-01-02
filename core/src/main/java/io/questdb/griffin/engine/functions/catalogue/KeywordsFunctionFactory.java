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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;


public class KeywordsFunctionFactory implements FunctionFactory {
    private static final int KEYWORD_COLUMN;
    private static final RecordMetadata METADATA;

    @Override
    public String getSignature() {
        return "keywords()";
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return new CursorFunction(new KeywordListCursorFactory()) {
            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        };
    }

    private static class KeywordListCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        private final KeywordsRecordCursor cursor = new KeywordsRecordCursor();

        public KeywordListCursorFactory() {
            super(METADATA);
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("keywords");
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            cursor.of(executionContext.getCircuitBreaker());
            return cursor;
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
            sink.type("keywords()");
        }

        private static class KeywordsRecordCursor implements NoRandomAccessRecordCursor {
            private final KeywordRecord record = new KeywordRecord();
            private SqlExecutionCircuitBreaker circuitBreaker;
            private int index = -1;

            public void of(SqlExecutionCircuitBreaker circuitBreaker) {
                this.circuitBreaker = circuitBreaker;
                toTop();
            }

            @Override
            public void close() {
                // no-op
            }

            @Override
            public Record getRecord() {
                return record;
            }

            @Override
            public boolean hasNext() {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                return ++index < Constants.KEYWORDS.length;
            }

            @Override
            public long preComputedStateSize() {
                return 0;
            }

            @Override
            public long size() {
                return Constants.KEYWORDS.length;
            }

            @Override
            public void toTop() {
                index = -1;
            }

            public class KeywordRecord implements Record {
                @Override
                public CharSequence getStrA(int col) {
                    if (col == KEYWORD_COLUMN) {
                        return Constants.KEYWORDS[index];
                    }
                    return null;
                }

                @Override
                public CharSequence getStrB(int col) {
                    return getStrA(col);
                }

                @Override
                public int getStrLen(int col) {
                    return TableUtils.lengthOf(getStrA(col));
                }
            }
        }
    }


    static {
        KEYWORD_COLUMN = 0;
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("keyword", ColumnType.STRING));
        METADATA = metadata;
    }
}
