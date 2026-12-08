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
    public void testUpdateNewResetsToEmptyOnExceptionAsm() {
        // 4 functions -> handlerPc < 64 (same_locals_1_stack_item_frame).
        assertUpdateNewResetsToEmptyOnException(0, false);
        // 10 functions -> handlerPc >= 64 (same_locals_1_stack_item_frame_extended).
        assertUpdateNewResetsToEmptyOnException(6, false);
    }

    @Test
    public void testUpdateNewResetsToEmptyOnExceptionFallback() {
        // 34 functions (> 32 threshold) -> SimpleGroupByFunctionUpdater.
        assertUpdateNewResetsToEmptyOnException(30, true);
    }

    @Test
    public void testUpdateNewZeroFunctionsAsm() {
        ObjList<GroupByFunction> functions = new ObjList<>();
        GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(new BytecodeAssembler(), functions);
        try (SimpleMapValue value = new SimpleMapValue(1)) {
            value.putLong(0, 123);
            updater.updateNew(value, new TestRecord(), 1);
            Assert.assertEquals(123, value.getLong(0));
        }
    }

    private static void assertUpdateNewResetsToEmptyOnException(int extraFunctions, boolean useFallback) {
        final CairoConfiguration configuration = new DefaultCairoConfiguration(".");
        final SwitchableVarcharArg goodFirstArg = new SwitchableVarcharArg(new Utf8String("7"));
        final SwitchableVarcharArg failingArg = new SwitchableVarcharArg(new Utf8String("s1"));
        final SwitchableVarcharArg trailingArg = new SwitchableVarcharArg(new Utf8String("42"));

        final ApproxCountDistinctLongGroupByFunction f0 = new ApproxCountDistinctLongGroupByFunction(goodFirstArg);
        final ApproxCountDistinctLongGroupByFunction f1 = new ApproxCountDistinctLongGroupByFunction(failingArg);
        final CountDistinctLongGroupByFunction f2 = new CountDistinctLongGroupByFunction(trailingArg, 4, 0.5);
        final ModeLongGroupByFunction f3 = new ModeLongGroupByFunction(configuration, trailingArg);

        final ObjList<GroupByFunction> functions = new ObjList<>();
        functions.add(f0);
        functions.add(f1);
        functions.add(f2);
        functions.add(f3);
        for (int i = 0; i < extraFunctions; i++) {
            functions.add(new ApproxCountDistinctLongGroupByFunction(trailingArg));
        }

        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).initValueTypes(valueTypes);
        }

        final Class<? extends GroupByFunctionsUpdater> clazz =
                GroupByFunctionsUpdaterFactory.getInstanceClass(new BytecodeAssembler(), functions.size());
        if (useFallback) {
            Assert.assertEquals("SimpleGroupByFunctionUpdater", clazz.getSimpleName());
        } else {
            Assert.assertNotEquals("SimpleGroupByFunctionUpdater", clazz.getSimpleName());
        }

        final GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(clazz, functions);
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
            Assert.assertEquals(0L, value.getLong(f0.getValueIndex() + 1)); // f0 HLL ptr
            Assert.assertEquals(0L, value.getLong(f1.getValueIndex() + 1)); // f1 HLL ptr
            Assert.assertEquals(0L, value.getLong(f2.getValueIndex()));     // f2 count
            Assert.assertEquals(0L, value.getLong(f2.getValueIndex() + 1)); // f2 set ptr
            Assert.assertEquals(0L, value.getLong(f3.getValueIndex()));     // f3 mode map ptr
            for (int i = 4, n = functions.size(); i < n; i++) {
                Assert.assertEquals(0L, value.getLong(functions.getQuick(i).getValueIndex() + 1));
            }

            // Subsequent updateExisting() with a valid value must work cleanly without crashing.
            failingArg.setValue(new Utf8String("5"));
            updater.updateExisting(value, record, 2);
            Assert.assertEquals(1L, f0.getLong(value));
            Assert.assertEquals(1L, f1.getLong(value));
            Assert.assertEquals(1L, f2.getLong(value));
            Assert.assertEquals(42L, f3.getLong(value));
        }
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