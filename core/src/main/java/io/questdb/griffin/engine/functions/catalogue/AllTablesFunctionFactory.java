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
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

public class AllTablesFunctionFactory implements FunctionFactory {
    private static final RecordMetadata METADATA;

    @Override
    public int getExecutionRequirements() {
        // lists only the objects the caller may see, see SqlExecutionRequirements
        return SqlExecutionRequirements.DISCLOSES_OBJECTS;
    }

    @Override
    public String getSignature() {
        return "all_tables()";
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
        return new CursorFunction(new AllTablesCursorFactory(configuration)) {
            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        };
    }

    public static class AllTablesCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        public static final Log LOG = LogFactory.getLog(AllTablesCursorFactory.class);
        private final CatalogueRecordCursor cursor;

        public AllTablesCursorFactory(CairoConfiguration configuration) {
            super(METADATA);
            cursor = new CatalogueRecordCursor(new AllTablesRows(configuration));
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("all_tables");
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            return cursor.of(executionContext);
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
            sink.type("all_tables()");
        }

        @Override
        protected void _close() {
            cursor.free();
        }

        /**
         * The names of the tables the caller may see.
         */
        private static class AllTablesRows implements CatalogueRows {
            private final AllTablesRecord record = new AllTablesRecord();
            private final VisibleTablesSnapshot tables;
            private int iteratorIdx = -1;

            private AllTablesRows(CairoConfiguration configuration) {
                tables = new VisibleTablesSnapshot(configuration);
            }

            @Override
            public Record getRow() {
                return record;
            }

            @Override
            public boolean next() {
                if (iteratorIdx < tables.size() - 1) {
                    record.of(tables.getQuick(++iteratorIdx));
                    return true;
                }
                return false;
            }

            @Override
            public void open(SqlExecutionContext executionContext) {
                tables.refresh(executionContext);
                toTop();
            }

            @Override
            public void release() {
            }

            @Override
            public void toTop() {
                iteratorIdx = -1;
            }

            private static class AllTablesRecord implements Record {
                private CairoTable table;

                @Override
                public CharSequence getStrA(int col) {
                    return table.getTableName();
                }

                @Override
                public CharSequence getStrB(int col) {
                    return getStrA(col);
                }

                @Override
                public int getStrLen(int col) {
                    return getStrA(col).length();
                }

                public void of(CairoTable table) {
                    this.table = table;
                }
            }
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("table_name", ColumnType.STRING));
        METADATA = metadata;
    }
}
