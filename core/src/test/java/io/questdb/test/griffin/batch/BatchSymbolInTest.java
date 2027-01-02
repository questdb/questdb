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
import io.questdb.cairo.CursorPrinter;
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
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TestUtils.CursorFunctionFactory;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;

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
    public void testLookupsAreOncePerDictionary() throws Exception {
        // wherever a query compares a SYMBOL column with values that no row changes, it asks the dictionary for the key of
        // each once: three batches bring one dictionary and a fourth adds a value to it. NULL needs no lookup, and neither
        // does a list of more values than the comparisons of all keys take
        assertMemoryLeak(() -> {
            final DictionaryStep same = dictionary -> dictionary.values = new String[]{"first", "late"};
            final DictionaryStep[] steps = {same, same, same, dictionary -> dictionary.values = new String[]{"first", "late", "third"}};
            final StringBuilder longList = new StringBuilder("'late'");
            for (int i = 0; i < 99; i++) {
                longList.append(", 'none").append(i).append('\'');
            }
            final Object[][] cases = {
                    // the query, the number it returns, the lookups in each of the two dictionaries
                    {"SELECT count() FROM changing_symbols() WHERE sym = 'late'", 4, 1},
                    {"SELECT count() FROM changing_symbols() WHERE 'late' <> sym", 5, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym = 'none'", 0, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym <> 'none'", 9, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym = 'f'", 0, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym = 'late'::VARCHAR", 4, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym = NULL", 0, 0},
                    {"SELECT count() FROM changing_symbols() WHERE sym IN ('late', 'third', 'none')", 5, 3},
                    {"SELECT count() FROM changing_symbols() WHERE sym NOT IN ('late', NULL)", 5, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym = 'late' OR sym = 'third'", 5, 2},
                    {"SELECT count() FROM changing_symbols() WHERE sym = $1 OR sym = $2", 5, 2},
                    {"SELECT count() FROM changing_symbols() WHERE sym IN ($1, 'first')", 8, 2},
                    {"SELECT count() FROM changing_symbols() WHERE sym IN (SELECT 'third'::SYMBOL FROM long_sequence(1))", 1, 1},
                    {"SELECT count() FROM changing_symbols() WHERE sym = (SELECT 'third' FROM long_sequence(1))", 1, 1},
                    {"SELECT sum(CASE WHEN sym = 'late' THEN 1 WHEN sym IN ('third', 'none') THEN 10 ELSE 100 END) FROM changing_symbols()", 414, 3},
                    {"SELECT count() FILTER (WHERE sym IN ('first', 'third')) FROM changing_symbols()", 5, 2},
                    {"SELECT count() FROM changing_symbols() WHERE sym IN (" + longList + ")", 4, 0},
                    {"SELECT count() FROM changing_symbols() WHERE sym NOT IN (" + longList + ")", 5, 0},
            };
            final Dictionary dictionary = new Dictionary();
            withChangingSymbols(dictionary, steps, () -> {
                bindVariableService.clear();
                bindVariableService.setStr(0, "late");
                bindVariableService.setVarchar(1, new Utf8String("third"));
                for (Object[] row : cases) {
                    final String sql = (String) row[0];
                    dictionary.lookups = 0;
                    TestUtils.assertEquals(sql, row[1] + "\n", rows(sql));
                    Assert.assertEquals(sql, 2 * (int) row[2], dictionary.lookups);
                }
                bindVariableService.clear();
            });
        });
    }

    @Test
    public void testLookupsFollowTheSymbolsOfATable() throws Exception {
        // a factory that runs again finds the symbols that a WAL transaction added, a truncated table under new keys, and
        // each branch of a UNION with the keys of its own table
        assertMemoryLeak(() -> {
            for (String wal : new String[]{"WAL", "BYPASS WAL"}) {
                execute("CREATE TABLE t (id LONG, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + wal);
                execute("CREATE TABLE u (id LONG, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + wal);
                execute("INSERT INTO t SELECT x, CASE x % 4 WHEN 0 THEN NULL WHEN 1 THEN 'one' ELSE 'two' END, (x * 60_000_000)::TIMESTAMP FROM long_sequence(3_000)");
                execute("INSERT INTO u SELECT x, CASE x % 3 WHEN 0 THEN 'two' WHEN 1 THEN 'new' ELSE 'one' END, (x * 60_000_000)::TIMESTAMP FROM long_sequence(3_000)");
                drainWalQueue();
                final String both = "(SELECT id, s FROM t UNION ALL SELECT id + 10_000 id, s FROM u)";
                final ObjList<String> queries = new ObjList<>();
                for (String condition : new String[]{"s = 'new'", "s <> 'new'", "s IN ('new', 'two')", "s NOT IN ('new', 'two', NULL)", "s = NULL", "s IN ($1, 'x')", "s <> $1"}) {
                    queries.add("SELECT id, s FROM t WHERE " + condition + " ORDER BY id");
                    queries.add("SELECT id, s FROM " + both + " WHERE " + condition + " ORDER BY id");
                    queries.add("SELECT id % 7 k, sum(CASE WHEN " + condition + " THEN id END) a, count() FILTER (WHERE " + condition + ") b FROM " + both + " ORDER BY k");
                }
                bindVariableService.clear();
                bindVariableService.setStr(0, "new");
                final ObjList<RecordCursorFactory> factories = new ObjList<>();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        factories.add(select(queries.getQuick(i)));
                    }
                    assertExpectedRows(queries, factories, 0, "new");
                    execute("INSERT INTO t SELECT x + 3_000, CASE x % 3 WHEN 0 THEN NULL WHEN 1 THEN 'new' ELSE 'two' END, ((x + 3_000) * 60_000_000)::TIMESTAMP FROM long_sequence(3_000)");
                    drainWalQueue();
                    assertExpectedRows(queries, factories, 1, "new");
                    bindVariableService.setStr(0, "one");
                    assertExpectedRows(queries, factories, 1, "one");
                    bindVariableService.setStr(0, null);
                    assertExpectedRows(queries, factories, 1, null);
                    bindVariableService.setStr(0, "new");
                    execute("TRUNCATE TABLE t");
                    execute("INSERT INTO t SELECT x, CASE x % 3 WHEN 0 THEN 'new' WHEN 1 THEN 'two' ELSE 'one' END, (x * 60_000_000)::TIMESTAMP FROM long_sequence(3_000)");
                    drainWalQueue();
                    assertExpectedRows(queries, factories, 2, "new");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    bindVariableService.clear();
                    Misc.freeObjList(factories);
                }
                execute("DROP TABLE t");
                execute("DROP TABLE u");
                drainWalQueue();
            }
        });
    }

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
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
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
                sqlExecutionContext.setQueryEngine(previousEngine);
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

    /**
     * Asserts that each compiled factory in {@code factories} produces the exact rows independently derived from
     * table state {@code state} and bind variable {@code bind}.
     */
    private static void assertExpectedRows(ObjList<String> queries, ObjList<RecordCursorFactory> factories, int state, @Nullable String bind) throws Exception {
        final int tCount = state == 1 ? 6_000 : 3_000;
        final String[] tSyms = new String[tCount];
        for (int id = 1; id <= tCount; id++) {
            tSyms[id - 1] = symbolOfT(state, id);
        }
        final String[] uSyms = new String[3_000];
        for (int id = 1; id <= 3_000; id++) {
            uSyms[id - 1] = switch (id % 3) {
                case 0 -> "two";
                case 1 -> "new";
                default -> "one";
            };
        }
        final StringSink expected = new StringSink();
        for (int i = 0, n = queries.size(); i < n; i++) {
            final int cond = i / 3;
            final int shape = i % 3;
            expected.clear();
            if (shape == 0) {
                for (int id = 1; id <= tCount; id++) {
                    final String s = tSyms[id - 1];
                    if (matchesSymbolCondition(cond, s, bind)) {
                        expected.put(id).put('\t').put(s).put('\n');
                    }
                }
            } else if (shape == 1) {
                for (int id = 1; id <= tCount; id++) {
                    final String s = tSyms[id - 1];
                    if (matchesSymbolCondition(cond, s, bind)) {
                        expected.put(id).put('\t').put(s).put('\n');
                    }
                }
                for (int id = 1; id <= 3_000; id++) {
                    final String s = uSyms[id - 1];
                    if (matchesSymbolCondition(cond, s, bind)) {
                        expected.put(id + 10_000).put('\t').put(s).put('\n');
                    }
                }
            } else {
                final long[] sums = new long[7];
                final long[] counts = new long[7];
                for (int id = 1; id <= tCount; id++) {
                    if (matchesSymbolCondition(cond, tSyms[id - 1], bind)) {
                        final int k = id % 7;
                        sums[k] += id;
                        counts[k]++;
                    }
                }
                for (int id = 1; id <= 3_000; id++) {
                    if (matchesSymbolCondition(cond, uSyms[id - 1], bind)) {
                        final int uid = id + 10_000;
                        final int k = uid % 7;
                        sums[k] += uid;
                        counts[k]++;
                    }
                }
                for (int k = 0; k < 7; k++) {
                    expected.put(k).put('\t').put(counts[k] > 0 ? sums[k] : Numbers.LONG_NULL).put('\t').put(counts[k]).put('\n');
                }
            }
            TestUtils.assertEquals(queries.getQuick(i), expected.toString(), rows(factories.getQuick(i)));
        }
    }

    private static boolean matchesSymbolCondition(int cond, @Nullable String s, @Nullable String bind) {
        return switch (cond) {
            case 0 -> "new".equals(s);
            case 1 -> !"new".equals(s);
            case 2 -> "new".equals(s) || "two".equals(s);
            case 3 -> s != null && !"new".equals(s) && !"two".equals(s);
            case 4 -> s == null;
            case 5 -> Objects.equals(s, bind) || "x".equals(s);
            case 6 -> !Objects.equals(s, bind);
            default -> throw new AssertionError("unexpected condition index: " + cond);
        };
    }

    private static @Nullable String symbolOfT(int state, int id) {
        if (state == 2) {
            return switch (id % 3) {
                case 0 -> "new";
                case 1 -> "two";
                default -> "one";
            };
        }
        if (id <= 3_000) {
            return switch (id % 4) {
                case 0 -> null;
                case 1 -> "one";
                default -> "two";
            };
        }
        return switch ((id - 3_000) % 3) {
            case 0 -> null;
            case 1 -> "new";
            default -> "two";
        };
    }

    private static String rows(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            return rows(factory);
        }
    }

    private static String rows(RecordCursorFactory factory) throws Exception {
        final StringSink rows = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), rows, false, false);
        }
        return rows.toString();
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
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            use.run();
        } finally {
            factories.remove("changing_symbols");
            sqlExecutionContext.setQueryEngine(previousEngine);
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
