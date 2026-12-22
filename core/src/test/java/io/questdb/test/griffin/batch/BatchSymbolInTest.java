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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ExplainNode;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils.CursorFunctionFactory;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

public class BatchSymbolInTest extends AbstractCairoTest {
    // the dictionary of each batch: one value, another appended, the two reordered under a new generation, the same
    // without a generation, and reordered back without one
    private static final DictionaryStep[] CHANGING_STEPS = {
            dictionary -> dictionary.values = new String[]{"first"},
            dictionary -> dictionary.values = new String[]{"first", "late"},
            dictionary -> {
                dictionary.values = new String[]{"late", "first"};
                dictionary.generation++;
            },
            dictionary -> dictionary.generation = StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION,
            dictionary -> dictionary.values = new String[]{"first", "late"}
    };
    // the rows of CHANGING_STEPS that hold 'late'
    private static final boolean[] CHANGING_LATE = {false, false, true, true, false, true, false, false, true};

    @Test
    public void testMutableDictionaryKeepsMembershipByValue() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("changing_symbols", new ObjList<>(new FunctionFactoryDescriptor(new CursorFunctionFactory() {
                @Override
                public String getSignature() {
                    return "changing_symbols()";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                            CairoConfiguration configuration, SqlExecutionContext context) {
                    return new CursorFunction(new ChangingSymbols(metadata, new Dictionary(), CHANGING_STEPS));
                }
            })));
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (var factory = select("select sym in ('late', 'other') from changing_symbols()");
                 var cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch result = ResultBatch.of(cursor);
                Assert.assertNotNull(result);
                for (boolean expected : new boolean[]{false, false, true, true, false, true, false, false, true}) {
                    Assert.assertTrue(result.ensureRows());
                    Assert.assertEquals(expected, result.nextRow().getBool(0));
                }
                Assert.assertFalse(result.ensureRows());
            } finally {
                factories.remove("changing_symbols");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    @Test
    public void testOperandTextSymbolKeysFollowTheDictionaryOfEachBatch() throws Exception {
        // a comparison of a SYMBOL column with a constant or a bind variable, and a pattern over it, translates its
        // value into keys of each batch's dictionary, which here changes from batch to batch
        assertMemoryLeak(() -> {
            final boolean[] notLate = new boolean[CHANGING_LATE.length];
            final boolean[] none = new boolean[CHANGING_LATE.length];
            for (int i = 0; i < notLate.length; i++) {
                notLate[i] = !CHANGING_LATE[i];
            }
            final Dictionary dictionary = new Dictionary();
            withChangingSymbols(dictionary, CHANGING_STEPS, () -> {
                assertBools("select sym = 'late' from changing_symbols()", CHANGING_LATE);
                assertBools("select 'late' = sym from changing_symbols()", CHANGING_LATE);
                assertBools("select sym <> 'late' from changing_symbols()", notLate);
                assertBools("select sym = 'none' from changing_symbols()", none);
                assertBools("select sym like 'la%' from changing_symbols()", CHANGING_LATE);
                assertBools("select sym ~ 'at' from changing_symbols()", CHANGING_LATE);
                bindVariableService.clear();
                bindVariableService.setStr(0, "late");
                assertBools("select sym = $1 from changing_symbols()", CHANGING_LATE);
                bindVariableService.setStr(0, "first");
                assertBools("select sym = $1 from changing_symbols()", notLate);
                bindVariableService.clear();
            });
        });
    }

    @Test
    public void testOperandTextSymbolConstantTranslatesOncePerDictionary() throws Exception {
        // a SYMBOL column equal to a constant looks the constant up once for each dictionary its batches bring, not
        // once per batch: six batches bring one dictionary, a seventh appends a value to it. An engine that looks nothing
        // up compares each value of the dictionary with the constant, once
        assertMemoryLeak(() -> {
            final DictionaryStep same = dictionary -> dictionary.values = new String[]{"first", "late"};
            final DictionaryStep[] steps = {same, same, same, same, same, same, dictionary -> dictionary.values = new String[]{"first", "late", "third"}};
            final boolean[] expected = new boolean[15];
            for (int i = 1; i < 15; i += 2) {
                expected[i] = true;
            }
            final Dictionary dictionary = new Dictionary();
            withChangingSymbols(dictionary, steps, () -> {
                dictionary.lookups = 0;
                dictionary.reads = 0;
                assertBools("select sym = 'late' from changing_symbols()", expected);
                if (dictionary.lookups > 0) {
                    Assert.assertEquals(2, dictionary.lookups);
                } else {
                    Assert.assertEquals(3, dictionary.reads);
                }
            });
            // a bind variable's value changes between two executions of one factory, whose dictionary does not change
            withChangingSymbols(dictionary, new DictionaryStep[]{same, same}, () -> {
                bindVariableService.clear();
                try (var factory = select("select sym = $1 from changing_symbols()")) {
                    bindVariableService.setStr(0, "late");
                    assertBools(factory, new boolean[]{false, true, false, true});
                    bindVariableService.setStr(0, "first");
                    assertBools(factory, new boolean[]{true, false, true, false});
                } finally {
                    bindVariableService.clear();
                }
            });
        });
    }

    private static void assertBools(String sql, boolean[] expected) throws Exception {
        try (var factory = select(sql)) {
            assertBools(factory, expected);
        }
    }

    private static void assertBools(RecordCursorFactory factory, boolean[] expected) throws Exception {
        try (var cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = ResultBatch.of(cursor);
            Assert.assertNotNull(result);
            for (int i = 0; i < expected.length; i++) {
                Assert.assertTrue(result.ensureRows());
                Assert.assertEquals("row " + i, expected[i], result.nextRow().getBool(0));
            }
            Assert.assertFalse(result.ensureRows());
        }
    }

    private static void withChangingSymbols(Dictionary dictionary, DictionaryStep[] steps, ChangingSymbolsUse use) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
        final var factories = engine.getFunctionFactoryCache().getFactories();
        factories.put("changing_symbols", new ObjList<>(new FunctionFactoryDescriptor(new CursorFunctionFactory() {
            @Override
            public String getSignature() {
                return "changing_symbols()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                        CairoConfiguration configuration, SqlExecutionContext context) {
                return new CursorFunction(new ChangingSymbols(metadata, dictionary, steps));
            }
        })));
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            use.run();
        } finally {
            factories.remove("changing_symbols");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        }
    }

    @FunctionalInterface
    private interface ChangingSymbolsUse {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface DictionaryStep {
        void apply(Dictionary dictionary);
    }

    private static final class ChangingSymbols extends AbstractRecordCursorFactory implements BatchSourceProvider {
        private final Dictionary dictionary;
        private final DictionaryStep[] steps;

        ChangingSymbols(GenericRecordMetadata metadata, Dictionary dictionary, DictionaryStep[] steps) {
            super(metadata);
            this.dictionary = dictionary;
            this.steps = steps;
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Changing symbols");
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext context) {
            throw new AssertionError("expected batch source");
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            Assert.assertEquals(1, columnIndexes.size());
            return new BatchSource() {
                private final BatchView batch = new BatchView(1, 2);
                private int step;

                @Override
                public void close() {
                    batch.close();
                    ChangingSymbols.this.close();
                }

                @Override
                public SymbolTable getSymbolTable(int columnIndex) {
                    return dictionary;
                }

                @Override
                public BatchView next() {
                    if (step == steps.length) {
                        return null;
                    }
                    steps[step++].apply(dictionary);
                    final ColumnBuffer column = batch.getBuffer(0, ColumnType.SYMBOL);
                    column.clear();
                    for (int i = 0; i < dictionary.values.length; i++) {
                        column.append(IntConstant.newInstance(i), null);
                    }
                    column.publish(batch.getColumn(0), dictionary);
                    batch.setRowCount(dictionary.values.length);
                    return batch;
                }

                @Override
                public void beginOpen(BatchOpen batchOpen) {
                    final SqlExecutionContext context = batchOpen.getExecutionContext();
                    step = 0;
                    dictionary.generation = 0;
                    dictionary.values = new String[]{"first"};
                    batch.open(context.getMemoryTracker());
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    try {
                        batch.release();
                        return failure;
                    } catch (Throwable th) {
                        return Misc.foldCleanupFailure(failure, th);
                    }
                }
            };
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }
    }

    private static class Dictionary implements StaticSymbolTable {
        private long generation;
        private int lookups;
        private int reads;
        private String[] values = {"first"};

        @Override
        public boolean containsNullValue() {
            return false;
        }

        @Override
        public int getSymbolCount() {
            return values.length;
        }

        @Override
        public long getSymbolTableGeneration() {
            return generation;
        }

        @Override
        public int keyOf(CharSequence value) {
            lookups++;
            for (int key = 0; key < values.length; key++) {
                if (values[key].contentEquals(value)) {
                    return key;
                }
            }
            return VALUE_NOT_FOUND;
        }

        @Override
        public CharSequence valueBOf(int key) {
            return valueOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            reads++;
            return values[key];
        }
    }
}
