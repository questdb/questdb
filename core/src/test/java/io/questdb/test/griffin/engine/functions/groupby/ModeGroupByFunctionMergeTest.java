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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.groupby.ModeDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeStringGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeSymbolGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeVarcharGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.GroupByCharSequenceLongHashMap;
import io.questdb.griffin.engine.groupby.GroupByLongLongHashMap;
import io.questdb.griffin.engine.groupby.GroupByUtf8SequenceLongHashMap;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.std.Numbers.LONG_NULL;

/**
 * Drives {@code merge()} and the result getters of the map-based {@code mode()} functions directly,
 * with every combination of partial results that parallel GROUP BY and HORIZON JOIN can merge:
 * a partial that saw only NULLs holds 0 in the function's slot, one that saw values holds a map
 * pointer. Each partial is built by a function instance over a constant argument; the state lives
 * in the {@link SimpleMapValue}, so instances over different constants share it through one slot.
 */
public class ModeGroupByFunctionMergeTest extends AbstractCairoTest {
    private static final int SLOT = 0;
    // Multi-byte and 4-byte UTF-8 values make merge() copy keys of every encoded width.
    private static final String VALUE_A = "a\u0105\u20ac";
    private static final String VALUE_B = "b\uD83D\uDE00";

    private static final Variant DOUBLE = new Variant("DOUBLE") {
        @Override
        Function arg(int i) {
            return new DoubleConstant(i == 0 ? Double.MIN_VALUE : -Double.MAX_VALUE);
        }

        @Override
        String expected(int i) {
            return String.valueOf(i == 0 ? Double.MIN_VALUE : -Double.MAX_VALUE);
        }

        @Override
        GroupByFunction newFunction(CairoConfiguration configuration, Function arg) {
            return new ModeDoubleGroupByFunction(configuration, arg);
        }

        @Override
        Function nullArg() {
            return DoubleConstant.NULL;
        }

        @Override
        String read(GroupByFunction function, Record record) {
            final double v = function.getDouble(record);
            return Numbers.isNull(v) ? null : String.valueOf(v);
        }
    };

    private static final Variant LONG = new Variant("LONG") {
        @Override
        Function arg(int i) {
            return new LongConstant(i == 0 ? Long.MIN_VALUE + 1 : Long.MAX_VALUE);
        }

        @Override
        String expected(int i) {
            return String.valueOf(i == 0 ? Long.MIN_VALUE + 1 : Long.MAX_VALUE);
        }

        @Override
        GroupByFunction newFunction(CairoConfiguration configuration, Function arg) {
            return new ModeLongGroupByFunction(configuration, arg);
        }

        @Override
        Function nullArg() {
            return LongConstant.NULL;
        }

        @Override
        String read(GroupByFunction function, Record record) {
            final long v = function.getLong(record);
            return v == LONG_NULL ? null : String.valueOf(v);
        }
    };

    private static final Variant STRING = new Variant("STRING") {
        @Override
        Function arg(int i) {
            return new StrConstant(i == 0 ? VALUE_A : VALUE_B);
        }

        @Override
        Function emptyArg() {
            return new StrConstant("");
        }

        @Override
        long emptyMapPtr(GroupByAllocator allocator) {
            final GroupByCharSequenceLongHashMap map = new GroupByCharSequenceLongHashMap(4, 0.7, LONG_NULL, LONG_NULL);
            map.setAllocator(allocator);
            return map.of(0).ptr();
        }

        @Override
        String expected(int i) {
            return i == 0 ? VALUE_A : VALUE_B;
        }

        @Override
        GroupByFunction newFunction(CairoConfiguration configuration, Function arg) {
            return new ModeStringGroupByFunction(configuration, arg);
        }

        @Override
        Function nullArg() {
            return StrConstant.NULL;
        }

        @Override
        boolean isNullResult(GroupByFunction function, Record record) {
            return function.getStrA(record) == null;
        }

        @Override
        String read(GroupByFunction function, Record record) {
            final CharSequence v = function.getStrA(record);
            return v == null ? null : v.toString();
        }
    };

    // Non-zero keys tell a counted key from key 0, the first symbol of a column.
    private static final Variant SYMBOL = new Variant("SYMBOL") {
        @Override
        Function arg(int i) {
            return i == 0 ? new SymbolConstant("a", 3) : new SymbolConstant("b", 5);
        }

        @Override
        String expected(int i) {
            return i == 0 ? "3" : "5";
        }

        @Override
        GroupByFunction newFunction(CairoConfiguration configuration, Function arg) {
            return new ModeSymbolGroupByFunction(configuration, (SymbolConstant) arg);
        }

        @Override
        Function nullArg() {
            return SymbolConstant.NULL;
        }

        @Override
        String read(GroupByFunction function, Record record) {
            final int key = function.getInt(record);
            return key == SymbolTable.VALUE_IS_NULL ? null : String.valueOf(key);
        }
    };

    private static final Variant VARCHAR = new Variant("VARCHAR") {
        @Override
        Function arg(int i) {
            return new VarcharConstant(i == 0 ? VALUE_A : VALUE_B);
        }

        @Override
        Function emptyArg() {
            return new VarcharConstant("");
        }

        @Override
        long emptyMapPtr(GroupByAllocator allocator) {
            final GroupByUtf8SequenceLongHashMap map = new GroupByUtf8SequenceLongHashMap(4, 0.7, LONG_NULL, LONG_NULL);
            map.setAllocator(allocator);
            return map.of(0).ptr();
        }

        @Override
        String expected(int i) {
            return i == 0 ? VALUE_A : VALUE_B;
        }

        @Override
        GroupByFunction newFunction(CairoConfiguration configuration, Function arg) {
            return new ModeVarcharGroupByFunction(configuration, arg);
        }

        @Override
        Function nullArg() {
            return VarcharConstant.NULL;
        }

        @Override
        boolean isNullResult(GroupByFunction function, Record record) {
            return function.getVarcharA(record) == null;
        }

        @Override
        String read(GroupByFunction function, Record record) {
            final Utf8Sequence v = function.getVarcharA(record);
            return v == null ? null : Utf8s.stringFromUtf8Bytes(v);
        }
    };

    @Test
    public void testGetterOnEmptyMapReturnsNull() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue value = new SimpleMapValue(1)
                ) {
                    final GroupByFunction function = variant.create(configuration, variant.nullArg(), allocator);
                    value.putLong(SLOT, variant.emptyMapPtr(allocator));
                    Assert.assertNotEquals(variant.name, 0, value.getLong(SLOT));
                    Assert.assertTrue(variant.name, variant.isNullResult(function, value));
                }
            }
        });
    }

    @Test
    public void testMergeBothNull() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1)
                ) {
                    final GroupByFunction nulls = variant.create(configuration, variant.nullArg(), allocator);
                    nulls.computeFirst(dest, null, 0);
                    nulls.computeNext(dest, null, 1);
                    nulls.computeFirst(src, null, 2);
                    Assert.assertEquals(variant.name, 0, dest.getLong(SLOT));
                    Assert.assertEquals(variant.name, 0, src.getLong(SLOT));

                    final int mallocsBefore = allocator.mallocCount;
                    nulls.merge(dest, src);
                    Assert.assertEquals(variant.name, 0, dest.getLong(SLOT));
                    Assert.assertEquals(variant.name, mallocsBefore, allocator.mallocCount);
                    Assert.assertTrue(variant.name, variant.isNullResult(nulls, dest));
                }
            }
        });
    }

    @Test
    public void testMergeBothValuesDestLarger() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1)
                ) {
                    final GroupByFunction a = variant.create(configuration, variant.arg(0), allocator);
                    final GroupByFunction b = variant.create(configuration, variant.arg(1), allocator);
                    // dest {a: 2, b: 1} holds two keys, src {b: 2} one; b wins 3 to 2 only once merged
                    a.computeFirst(dest, null, 0);
                    a.computeNext(dest, null, 1);
                    b.computeNext(dest, null, 2);
                    b.computeFirst(src, null, 3);
                    b.computeNext(src, null, 4);
                    Assert.assertEquals(variant.name, variant.expected(0), variant.read(a, dest));

                    a.merge(dest, src);
                    Assert.assertEquals(variant.name, variant.expected(1), variant.read(a, dest));
                }
            }
        });
    }

    @Test
    public void testMergeBothValuesSrcLarger() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1)
                ) {
                    final GroupByFunction a = variant.create(configuration, variant.arg(0), allocator);
                    final GroupByFunction b = variant.create(configuration, variant.arg(1), allocator);
                    // dest {a: 2} holds one key, src {a: 1, b: 2} two; a wins 3 to 2 only once merged
                    a.computeFirst(dest, null, 0);
                    a.computeNext(dest, null, 1);
                    a.computeFirst(src, null, 2);
                    b.computeNext(src, null, 3);
                    b.computeNext(src, null, 4);
                    Assert.assertEquals(variant.name, variant.expected(1), variant.read(a, src));

                    a.merge(dest, src);
                    Assert.assertEquals(variant.name, variant.expected(0), variant.read(a, dest));
                }
            }
        });
    }

    @Test
    public void testMergeDestNull() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1)
                ) {
                    final GroupByFunction nulls = variant.create(configuration, variant.nullArg(), allocator);
                    final GroupByFunction b = variant.create(configuration, variant.arg(1), allocator);
                    nulls.computeFirst(dest, null, 0);
                    b.computeFirst(src, null, 1);
                    final long srcPtr = src.getLong(SLOT);

                    final int mallocsBefore = allocator.mallocCount;
                    nulls.merge(dest, src);
                    Assert.assertEquals(variant.name, mallocsBefore, allocator.mallocCount);
                    Assert.assertEquals(variant.name, srcPtr, dest.getLong(SLOT));
                    Assert.assertEquals(variant.name, variant.expected(1), variant.read(nulls, dest));
                }
            }
        });
    }

    @Test
    public void testMergeEmptyStringIsNotNull() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = new ObjList<>();
            variants.add(VARCHAR);
            variants.add(STRING);
            for (int i = 0, n = variants.size(); i < n; i++) {
                final Variant variant = variants.getQuick(i);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1);
                        SimpleMapValue other = new SimpleMapValue(1)
                ) {
                    final GroupByFunction nulls = variant.create(configuration, variant.nullArg(), allocator);
                    final GroupByFunction empty = variant.create(configuration, variant.emptyArg(), allocator);
                    // a partial whose only value is '' merges into a NULL-only partial and stays ''
                    nulls.computeFirst(dest, null, 0);
                    empty.computeFirst(src, null, 1);
                    nulls.merge(dest, src);
                    Assert.assertEquals(variant.name, "", variant.read(nulls, dest));

                    // two '' partials add their counts under the one '' key
                    empty.computeFirst(other, null, 2);
                    empty.computeNext(other, null, 3);
                    nulls.merge(dest, other);
                    Assert.assertEquals(variant.name, "", variant.read(nulls, dest));
                }
            }
        });
    }

    @Test
    public void testMergeSetNullSide() throws Exception {
        // setNull() writes LONG_NULL; merge() treats it like 0, a partial that saw only NULLs.
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1)
                ) {
                    final GroupByFunction a = variant.create(configuration, variant.arg(0), allocator);
                    a.setNull(dest);
                    a.computeFirst(src, null, 0);
                    Assert.assertEquals(variant.name, LONG_NULL, dest.getLong(SLOT));
                    a.merge(dest, src);
                    Assert.assertEquals(variant.name, variant.expected(0), variant.read(a, dest));

                    a.setNull(src);
                    a.merge(dest, src);
                    Assert.assertEquals(variant.name, variant.expected(0), variant.read(a, dest));
                }
            }
        });
    }

    @Test
    public void testMergeSrcNull() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<Variant> variants = variants();
            for (int v = 0, n = variants.size(); v < n; v++) {
                final Variant variant = variants.getQuick(v);
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue dest = new SimpleMapValue(1);
                        SimpleMapValue src = new SimpleMapValue(1)
                ) {
                    final GroupByFunction a = variant.create(configuration, variant.arg(0), allocator);
                    final GroupByFunction nulls = variant.create(configuration, variant.nullArg(), allocator);
                    a.computeFirst(dest, null, 0);
                    nulls.computeFirst(src, null, 1);
                    final long destPtr = dest.getLong(SLOT);

                    final int mallocsBefore = allocator.mallocCount;
                    a.merge(dest, src);
                    Assert.assertEquals(variant.name, mallocsBefore, allocator.mallocCount);
                    Assert.assertEquals(variant.name, destPtr, dest.getLong(SLOT));
                    Assert.assertEquals(variant.name, variant.expected(0), variant.read(a, dest));
                }
            }
        });
    }

    @Test
    public void testNegativeZeroCountsAsZero() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                    SimpleMapValue value = new SimpleMapValue(1)
            ) {
                final GroupByFunction negZero = DOUBLE.create(configuration, new DoubleConstant(-0.0), allocator);
                final GroupByFunction zero = DOUBLE.create(configuration, new DoubleConstant(0.0), allocator);
                final GroupByFunction one = DOUBLE.create(configuration, new DoubleConstant(1.0), allocator);
                // 3 x -0.0 and 2 x 0.0 are five equal values, which outnumber 4 x 1.0
                negZero.computeFirst(value, null, 0);
                negZero.computeNext(value, null, 1);
                negZero.computeNext(value, null, 2);
                zero.computeNext(value, null, 3);
                zero.computeNext(value, null, 4);
                for (int i = 0; i < 4; i++) {
                    one.computeNext(value, null, 5 + i);
                }
                assertPositiveZero(negZero.getDouble(value));
            }
        });
    }

    @Test
    public void testNegativeZeroOnlyGroup() throws Exception {
        // A group of only -0.0 values has the mode 0.0, held under one key.
        assertMemoryLeak(() -> {
            try (
                    CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                    SimpleMapValue value = new SimpleMapValue(1)
            ) {
                final GroupByFunction negZero = DOUBLE.create(configuration, new DoubleConstant(-0.0), allocator);
                final GroupByLongLongHashMap map = new GroupByLongLongHashMap(4, configuration.getSqlFastMapLoadFactor(), LONG_NULL, LONG_NULL);
                map.setAllocator(allocator);
                negZero.computeFirst(value, null, 0);
                negZero.computeNext(value, null, 1);
                negZero.computeNext(value, null, 2);
                map.of(value.getLong(SLOT));
                Assert.assertEquals(1, map.size());
                Assert.assertEquals(3, map.get(0L));
                assertPositiveZero(negZero.getDouble(value));
            }
        });
    }

    @Test
    public void testNegativeZeroMerge() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                    SimpleMapValue dest = new SimpleMapValue(1);
                    SimpleMapValue src = new SimpleMapValue(1)
            ) {
                final GroupByFunction negZero = DOUBLE.create(configuration, new DoubleConstant(-0.0), allocator);
                final GroupByFunction zero = DOUBLE.create(configuration, new DoubleConstant(0.0), allocator);
                final GroupByFunction one = DOUBLE.create(configuration, new DoubleConstant(1.0), allocator);
                // dest {-0.0: 2}, src {0.0: 1, 1.0: 2}: zero wins 3 to 2 once merged
                negZero.computeFirst(dest, null, 0);
                negZero.computeNext(dest, null, 1);
                zero.computeFirst(src, null, 2);
                one.computeNext(src, null, 3);
                one.computeNext(src, null, 4);
                negZero.merge(dest, src);
                assertPositiveZero(negZero.getDouble(dest));
            }
        });
    }

    @Test
    public void testNonFiniteDoubleIsNull() throws Exception {
        assertMemoryLeak(() -> {
            final double[] values = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY};
            for (double v : values) {
                try (
                        CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                        SimpleMapValue value = new SimpleMapValue(1)
                ) {
                    final GroupByFunction function = DOUBLE.create(configuration, new DoubleConstant(v), allocator);
                    function.computeFirst(value, null, 0);
                    function.computeNext(value, null, 1);
                    Assert.assertEquals(String.valueOf(v), 0, value.getLong(SLOT));
                    Assert.assertTrue(String.valueOf(v), Numbers.isNull(function.getDouble(value)));
                }
            }
        });
    }

    @Test
    public void testSymbolGetterOnEmptyMap() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CountingAllocator allocator = new CountingAllocator(GroupByAllocatorFactory.createAllocator(configuration));
                    SimpleMapValue value = new SimpleMapValue(1)
            ) {
                final ModeSymbolGroupByFunction function = (ModeSymbolGroupByFunction) SYMBOL.create(
                        configuration,
                        new SymbolConstant("a", 0),
                        allocator
                );
                value.putLong(SLOT, SYMBOL.emptyMapPtr(allocator));
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, function.getInt(value));
                Assert.assertNull(function.getSymbol(value));
                Assert.assertNull(function.getSymbolB(value));
            }
        });
    }

    private static void assertPositiveZero(double actual) {
        Assert.assertEquals("expected 0.0, got " + actual, 0L, Double.doubleToRawLongBits(actual));
    }

    private static ObjList<Variant> variants() {
        final ObjList<Variant> variants = new ObjList<>();
        variants.add(VARCHAR);
        variants.add(STRING);
        variants.add(SYMBOL);
        variants.add(LONG);
        variants.add(DOUBLE);
        return variants;
    }

    private static final class CountingAllocator implements GroupByAllocator {
        private final GroupByAllocator delegate;
        private int mallocCount;

        private CountingAllocator(GroupByAllocator delegate) {
            this.delegate = delegate;
        }

        @Override
        public long allocated() {
            return delegate.allocated();
        }

        @Override
        public void clear() {
            delegate.clear();
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public void free(long ptr, long size) {
            delegate.free(ptr, size);
        }

        @Override
        public long malloc(long size) {
            mallocCount++;
            return delegate.malloc(size);
        }

        @Override
        public long realloc(long ptr, long oldSize, long newSize) {
            mallocCount++;
            return delegate.realloc(ptr, oldSize, newSize);
        }

        @Override
        public void reopen() {
            delegate.reopen();
        }

        @Override
        public void setMemoryTracker(MemoryTracker tracker) {
            delegate.setMemoryTracker(tracker);
        }
    }

    /**
     * One map-based mode() function: how to build it over a constant argument, two distinct non-NULL
     * argument values, and how to read its result as a string, null for a NULL result.
     * {@link #isNullResult} tells a NULL result without reading the value it points to.
     */
    private abstract static class Variant {
        final String name;

        Variant(String name) {
            this.name = name;
        }

        abstract Function arg(int i);

        GroupByFunction create(CairoConfiguration configuration, Function arg, GroupByAllocator allocator) {
            final GroupByFunction function = newFunction(configuration, arg);
            function.initValueIndex(SLOT);
            function.setAllocator(allocator);
            return function;
        }

        Function emptyArg() {
            throw new UnsupportedOperationException(name);
        }

        long emptyMapPtr(GroupByAllocator allocator) {
            final GroupByLongLongHashMap map = new GroupByLongLongHashMap(4, 0.7, LONG_NULL, LONG_NULL);
            map.setAllocator(allocator);
            return map.of(0).ptr();
        }

        abstract String expected(int i);

        abstract GroupByFunction newFunction(CairoConfiguration configuration, Function arg);

        boolean isNullResult(GroupByFunction function, Record record) {
            return read(function, record) == null;
        }

        abstract Function nullArg();

        abstract String read(GroupByFunction function, Record record);
    }
}
