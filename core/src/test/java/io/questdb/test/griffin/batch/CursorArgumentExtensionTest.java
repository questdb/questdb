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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.SingleValueRecordCursor;
import io.questdb.griffin.engine.functions.SelectedFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

public class CursorArgumentExtensionTest extends AbstractCairoTest {
    @Test
    public void testScalarComparisonBorrowsExtensionCursor() throws Exception {
        check("select x = raw_cursor() from long_sequence(2)", ColumnType.LONG);
    }

    @Test
    public void testSymbolMembershipBorrowsExtensionCursor() throws Exception {
        for (int type : new int[]{ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR}) {
            check("select (case when x = 1 then '東京' else 'absent' end)::symbol in raw_cursor() from long_sequence(2)", type);
        }
    }

    private void check(String sql, int type) throws Exception {
        assertMemoryLeak(() -> {
            final RawCursorFactory factory = new RawCursorFactory(type);
            try (var db = new CairoEngine(configuration) {
                @Override
                public Iterable<FunctionFactory> getFunctionFactories() {
                    final List<FunctionFactory> factories = new ArrayList<>();
                    super.getFunctionFactories().forEach(factories::add);
                    factories.add(factory);
                    return factories;
                }
            }; var context = TestUtils.createSqlExecutionCtx(db)) {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    context.setQueryEngine(mode);
                    final int opens = factory.opens;
                    try (var select = db.select(sql, context)) {
                        Assert.assertEquals(sql, opens, factory.opens);
                        for (int i = 0; i < 2; i++) {
                            try (var cursor = select.getCursor(context)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(cursor.getRecord().getBool(0));
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertFalse(cursor.getRecord().getBool(0));
                                Assert.assertFalse(cursor.hasNext());
                            }
                            Assert.assertEquals(sql, opens + i + 1, factory.opens);
                            Assert.assertEquals(sql, factory.opens, factory.closes);
                        }
                        if (type == ColumnType.LONG) {
                            factory.many = true;
                            try {
                                try (var cursor = select.getCursor(context)) {
                                    while (cursor.hasNext()) {
                                        cursor.getRecord().getBool(0);
                                    }
                                    Assert.fail(sql);
                                }
                            } catch (SqlException ex) {
                                TestUtils.assertContains(ex.getFlyweightMessage(), "scalar sub-query returned more than one row");
                            } finally {
                                factory.many = false;
                            }
                            Assert.assertEquals(sql, factory.opens, factory.closes);
                            try (var cursor = select.getCursor(context)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertTrue(cursor.getRecord().getBool(0));
                            }
                        }
                    }
                    Assert.assertEquals(sql, factory.opens, factory.closes);
                    Assert.assertEquals(sql, factory.instances, factory.released);
                }
            }
        });
    }

    private static final class RawCursorFactory implements FunctionFactory {
        private static final Utf8String TEXT = new Utf8String("東京");
        private final GenericRecordMetadata metadata = new GenericRecordMetadata();
        private int closes;
        private int instances;
        private boolean many;
        private int opens;
        private int released;

        private RawCursorFactory(int type) {
            metadata.add(new TableColumnMetadata("value", type, IndexType.NONE, 0, false, null));
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.CURSOR;
        }

        @Override
        public String getSignature() {
            return "raw_cursor()";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            instances++;
            final RecordCursorFactory factory = new AbstractRecordCursorFactory(metadata) {
                @Override
                public RecordCursor getCursor(SqlExecutionContext executionContext) {
                    opens++;
                    return new SingleValueRecordCursor(new Record() {
                        private int reads;

                        @Override
                        public long getLong(int col) {
                            Assert.assertEquals("only the scalar's first value is demanded", 1, ++reads);
                            return 1;
                        }

                        @Override
                        public CharSequence getStrA(int col) {
                            return "東京";
                        }

                        @Override
                        public CharSequence getSymA(int col) {
                            return "東京";
                        }

                        @Override
                        public Utf8Sequence getVarcharA(int col) {
                            return TEXT;
                        }
                    }) {
                        private boolean closed;
                        private int row;

                        @Override
                        public void close() {
                            Assert.assertFalse(closed);
                            closed = true;
                            closes++;
                        }

                        @Override
                        public boolean hasNext() {
                            Assert.assertTrue("cardinality is known at the second row", row < 2);
                            return ++row <= (many ? 2 : 1);
                        }
                    };
                }

                @Override
                public boolean recordCursorSupportsRandomAccess() {
                    return false;
                }
            };
            // The extension exposes the cursor factory it owns through the public Function contract.
            return new SelectedFunction() {
                private boolean closed;

                @Override
                public void close() {
                    Assert.assertFalse(closed);
                    closed = true;
                    factory.close();
                    released++;
                }

                @Override
                public RecordCursorFactory getRecordCursorFactory() {
                    return factory;
                }

                @Override
                public int getType() {
                    return ColumnType.CURSOR;
                }

                @Override
                public boolean isThreadSafe() {
                    return false;
                }

                @Override
                protected Function select(Record record) {
                    throw new AssertionError("only the cursor factory is read");
                }
            };
        }
    }
}
