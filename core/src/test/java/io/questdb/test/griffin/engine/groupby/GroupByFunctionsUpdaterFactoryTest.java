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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.groupby.ApproxCountDistinctLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeLongGroupByFunction;
import io.questdb.griffin.engine.groupby.FastGroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.cairo.TestRecord;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class GroupByFunctionsUpdaterFactoryTest {

    @Test
    public void testFallbackUpdaterForManyFunctions() {
        // When there are many group by functions, the factory should return
        // SimpleGroupByFunctionUpdater to avoid "Bytecode is too long" error.
        // See issue #3326.
        final int functionCount = 6000;
        ObjList<GroupByFunction> functions = new ObjList<>();
        for (int i = 0; i < functionCount; i++) {
            functions.add(new TestGroupByFunction());
        }

        // Verify that getInstanceClass returns the fallback class
        Class<? extends GroupByFunctionsUpdater> clazz = GroupByFunctionsUpdaterFactory.getInstanceClass(
                new BytecodeAssembler(),
                functionCount
        );
        Assert.assertEquals("SimpleGroupByFunctionUpdater", clazz.getSimpleName());

        // Verify the updater works correctly
        GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(clazz, functions);

        try (
                SimpleMapValue value = new SimpleMapValue(2);
                SimpleMapValue destValue = new SimpleMapValue(2);
                SimpleMapValue srcValue = new SimpleMapValue(2)
        ) {
            Record record = new TestRecord();

            updater.updateNew(value, record, 42);
            Assert.assertEquals(1, value.getLong(0));
            Assert.assertEquals(42, value.getLong(1));

            updater.updateExisting(value, record, 43);
            Assert.assertEquals(1 + functionCount, value.getLong(0));
            Assert.assertEquals(43, value.getLong(1));

            updater.updateRetained(value, record, 44);
            Assert.assertEquals(1 + 3 * functionCount, value.getLong(0));
            Assert.assertEquals(44, value.getLong(1));

            updater.updateEmpty(value);
            Assert.assertEquals(-1, value.getLong(0));
            Assert.assertEquals(-1, value.getLong(1));

            destValue.putLong(0, 0);
            destValue.putLong(1, 0);

            srcValue.putLong(0, 42);
            srcValue.putLong(1, 1);
            updater.merge(destValue, srcValue);
            Assert.assertEquals(42, destValue.getLong(0));
            Assert.assertEquals(0, destValue.getLong(1));
        }
    }

    @Test
    public void testSmoke() {
        ObjList<GroupByFunction> functions = new ObjList<>();
        functions.add(new TestGroupByFunction());
        functions.add(new TestGroupByFunction());
        functions.add(new TestGroupByFunction());
        GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(new BytecodeAssembler(), functions);

        try (
                SimpleMapValue value = new SimpleMapValue(2);
                SimpleMapValue destValue = new SimpleMapValue(2);
                SimpleMapValue srcValue = new SimpleMapValue(2)
        ) {
            Record record = new TestRecord();

            updater.updateNew(value, record, 42);
            Assert.assertEquals(1, value.getLong(0));
            Assert.assertEquals(42, value.getLong(1));

            updater.updateExisting(value, record, 43);
            Assert.assertEquals(1 + functions.size(), value.getLong(0));
            Assert.assertEquals(43, value.getLong(1));

            updater.updateRetained(value, record, 44);
            Assert.assertEquals(1 + 3 * functions.size(), value.getLong(0));
            Assert.assertEquals(44, value.getLong(1));

            updater.updateEmpty(value);
            Assert.assertEquals(-1, value.getLong(0));
            Assert.assertEquals(-1, value.getLong(1));

            destValue.putLong(0, 0);
            destValue.putLong(1, 0);

            srcValue.putLong(0, 42);
            srcValue.putLong(1, 1);
            updater.merge(destValue, srcValue);
            Assert.assertEquals(42, destValue.getLong(0));
            Assert.assertEquals(0, destValue.getLong(1));
        }
    }

    @Test
    public void testUpdateNewResetsToEmptyOnExceptionAsm() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1 function -> single-call try range (first == last).
            assertUpdateNewResetsToEmptyOnException(1, 0, false);
            // 4 functions -> handlerPc < 64 (same_locals_1_stack_item_frame).
            assertUpdateNewResetsToEmptyOnException(4, 0, false);
            assertUpdateNewResetsToEmptyOnException(4, 1, false);
            assertUpdateNewResetsToEmptyOnException(4, 3, false);
            // 10 functions -> handlerPc >= 64 (same_locals_1_stack_item_frame_extended).
            assertUpdateNewResetsToEmptyOnException(10, 0, false);
            assertUpdateNewResetsToEmptyOnException(10, 9, false);
        });
    }

    @Test
    public void testUpdateNewResetsToEmptyOnExceptionFallback() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 34 functions (> 32 threshold) -> SimpleGroupByFunctionUpdater.
            assertUpdateNewResetsToEmptyOnException(34, 0, true);
            assertUpdateNewResetsToEmptyOnException(34, 1, true);
            assertUpdateNewResetsToEmptyOnException(34, 33, true);
        });
    }

    @Test
    public void testUpdateNewZeroFunctionsAsm() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            ObjList<GroupByFunction> functions = new ObjList<>();
            GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(new BytecodeAssembler(), functions);
            try (SimpleMapValue value = new SimpleMapValue(1)) {
                value.putLong(0, 123);
                updater.updateNew(value, new TestRecord(), 1);
                Assert.assertEquals(123, value.getLong(0));
            }
        });
    }

    @Test
    public void testUpdateRetainedKeepsGroupOnException() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertUpdateRetainedKeepsGroupOnException(1, 0, false);
            assertUpdateRetainedKeepsGroupOnException(4, 0, false);
            assertUpdateRetainedKeepsGroupOnException(4, 2, false);
            assertUpdateRetainedKeepsGroupOnException(34, 2, true);
            assertUpdateRetainedKeepsGroupOnException(34, 33, true);
        });
    }

    private static void assertUpdateNewResetsToEmptyOnException(int functionCount, int failingIndex, boolean useFallback) {
        final SwitchableVarcharArg validArg = new SwitchableVarcharArg(new Utf8String("42"));
        final SwitchableVarcharArg failingArg = new SwitchableVarcharArg(new Utf8String("s1"));
        final ObjList<GroupByFunction> functions = newFunctions(functionCount, failingIndex, validArg, failingArg);
        final ArrayColumnTypes valueTypes = valueTypesOf(functions);
        final GroupByFunctionsUpdater updater = newUpdater(functions, useFallback);
        try (
                GroupByAllocator allocator = new FastGroupByAllocator(1024, 1024 * 1024);
                SimpleMapValue value = new SimpleMapValue(valueTypes.getColumnCount())
        ) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).setAllocator(allocator);
            }

            // Fill every slot with a poison non-zero pointer (simulating uninitialized OrderedMap heap).
            final long poison = 0xdeadbeefcafebabeL;
            for (int i = 0, n = valueTypes.getColumnCount(); i < n; i++) {
                value.putLong(i, poison);
            }

            final Record record = new TestRecord();
            try {
                updater.updateNew(value, record, 1);
                Assert.fail("expected ImplicitCastException");
            } catch (ImplicitCastException e) {
                Assert.assertTrue(e.getMessage().contains("inconvertible value: `s1` [VARCHAR -> LONG]"));
            }

            // Every function's pointer/count slot must be reset to its empty state, never poison.
            for (int i = 0, n = functions.size(); i < n; i++) {
                final GroupByFunction fn = functions.getQuick(i);
                switch (i % 3) {
                    case 0 -> Assert.assertEquals(0L, value.getLong(fn.getValueIndex() + 1)); // HLL ptr
                    case 1 -> {
                        Assert.assertEquals(0L, value.getLong(fn.getValueIndex()));     // count
                        Assert.assertEquals(0L, value.getLong(fn.getValueIndex() + 1)); // set ptr
                    }
                    default -> Assert.assertEquals(0L, value.getLong(fn.getValueIndex())); // mode map ptr
                }
            }

            // Subsequent updateExisting() with a valid value must work cleanly without crashing.
            failingArg.setValue(new Utf8String("5"));
            updater.updateExisting(value, record, 2);
            for (int i = 0, n = functions.size(); i < n; i++) {
                final GroupByFunction fn = functions.getQuick(i);
                final long expected = i % 3 == 2 ? (i == failingIndex ? 5L : 42L) : 1L;
                Assert.assertEquals(expected, fn.getLong(value));
            }
        }
    }

    private static void assertUpdateRetainedKeepsGroupOnException(int functionCount, int failingIndex, boolean useFallback) {
        final SwitchableVarcharArg validArg = new SwitchableVarcharArg(new Utf8String("42"));
        final SwitchableVarcharArg failingArg = new SwitchableVarcharArg(new Utf8String("42"));
        final ObjList<GroupByFunction> functions = newFunctions(functionCount, failingIndex, validArg, failingArg);
        final GroupByFunctionsUpdater updater = newUpdater(functions, useFallback);
        try (
                GroupByAllocator allocator = new FastGroupByAllocator(1024, 1024 * 1024);
                SimpleMapValue value = new SimpleMapValue(valueTypesOf(functions).getColumnCount())
        ) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).setAllocator(allocator);
            }
            final Record record = new TestRecord();
            updater.updateNew(value, record, 1);

            failingArg.setValue(new Utf8String("s1"));
            try {
                updater.updateRetained(value, record, 2);
                Assert.fail("expected ImplicitCastException");
            } catch (ImplicitCastException e) {
                Assert.assertTrue(e.getMessage().contains("inconvertible value: `s1` [VARCHAR -> LONG]"));
            }
            for (int i = 0, n = functions.size(); i < n; i++) {
                Assert.assertEquals(i % 3 == 2 ? 42L : 1L, functions.getQuick(i).getLong(value));
            }

            failingArg.setValue(new Utf8String("5"));
            updater.updateRetained(value, record, 3);
            for (int i = 0, n = functions.size(); i < n; i++) {
                final long expected = i % 3 == 2 ? (i == failingIndex ? 5L : 42L) : 1L;
                Assert.assertEquals(expected, functions.getQuick(i).getLong(value));
            }
        }
    }

    private static ObjList<GroupByFunction> newFunctions(
            int functionCount,
            int failingIndex,
            SwitchableVarcharArg validArg,
            SwitchableVarcharArg failingArg
    ) {
        final CairoConfiguration configuration = new DefaultCairoConfiguration(".");
        final ObjList<GroupByFunction> functions = new ObjList<>();
        for (int i = 0; i < functionCount; i++) {
            final SwitchableVarcharArg arg = i == failingIndex ? failingArg : validArg;
            final GroupByFunction fn = switch (i % 3) {
                case 0 -> new ApproxCountDistinctLongGroupByFunction(arg);
                case 1 -> new CountDistinctLongGroupByFunction(arg, 4, 0.5);
                default -> new ModeLongGroupByFunction(configuration, arg);
            };
            functions.add(fn);
        }
        return functions;
    }

    private static GroupByFunctionsUpdater newUpdater(ObjList<GroupByFunction> functions, boolean useFallback) {
        final Class<? extends GroupByFunctionsUpdater> clazz =
                GroupByFunctionsUpdaterFactory.getInstanceClass(new BytecodeAssembler(), functions.size());
        if (useFallback) {
            Assert.assertEquals("SimpleGroupByFunctionUpdater", clazz.getSimpleName());
        } else {
            Assert.assertNotEquals("SimpleGroupByFunctionUpdater", clazz.getSimpleName());
        }
        return GroupByFunctionsUpdaterFactory.getInstance(clazz, functions);
    }

    private static ArrayColumnTypes valueTypesOf(ObjList<GroupByFunction> functions) {
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).initValueTypes(valueTypes);
        }
        return valueTypes;
    }

    private static class SwitchableVarcharArg extends VarcharFunction {
        private Utf8Sequence value;

        private SwitchableVarcharArg(Utf8Sequence value) {
            this.value = value;
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return value;
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return value;
        }

        public void setValue(Utf8Sequence value) {
            this.value = value;
        }
    }

    private static class TestGroupByFunction extends LongFunction implements GroupByFunction, UnaryFunction {

        @Override
        public void computeFirst(MapValue mapValue, Record record, long rowId) {
            mapValue.putLong(0, 1);
            mapValue.putLong(1, rowId);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            long value = mapValue.getLong(0);
            mapValue.putLong(0, value + 1);
            mapValue.putLong(1, rowId);
        }

        @Override
        public Function getArg() {
            return null;
        }

        @Override
        public long getLong(Record rec) {
            return 0;
        }

        @Override
        public int getValueIndex() {
            return 0;
        }

        @Override
        public void initValueIndex(int valueIndex) {
        }

        @Override
        public void initValueTypes(ArrayColumnTypes columnTypes) {
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            long value = srcValue.getLong(0);
            destValue.putLong(0, value);
            destValue.putLong(1, Math.min(srcValue.getLong(1), destValue.getLong(1)));
        }

        @Override
        public void recomputeFirst(MapValue mapValue, Record record, long rowId) {
            mapValue.putLong(0, mapValue.getLong(0) + 2);
            mapValue.putLong(1, rowId);
        }

        @Override
        public void setNull(MapValue mapValue) {
            mapValue.putLong(0, -1);
            mapValue.putLong(1, -1);
        }

        @Override
        public boolean supportsParallelism() {
            return false;
        }
    }
}