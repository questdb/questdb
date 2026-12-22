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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.batch.FixedWidthKernel;
import io.questdb.griffin.batch.kernel.ColumnKernels;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.Map;

public class GeneratedColumnKernelTest extends AbstractCairoTest {

    @Test
    public void testConstantKernelWritesNativeWidthsOnce() throws Exception {
        assertMemoryLeak(() -> {
            final long bits = 0xfff80000800000d5L;
            final int count = 4099;
            final int[] reads = {0};
            final FixedWidthKernel constant = new FixedWidthKernel() {
                @Override
                public long get(int row) {
                    Assert.assertEquals(0, row);
                    reads[0]++;
                    return bits;
                }

                @Override
                public boolean isConstant() {
                    return true;
                }
            };
            try (DirectLongList storage = new DirectLongList(count + 2, MemoryTag.NATIVE_DEFAULT)) {
                final long output = storage.getAddress() + Long.BYTES;
                constant.writeFixed(ColumnType.LONG, 0, 0);
                Assert.assertEquals(0, reads[0]);
                for (int type : new int[]{ColumnType.BYTE, ColumnType.SHORT, ColumnType.FLOAT, ColumnType.DOUBLE}) {
                    final int shift = ColumnType.pow2SizeOf(type);
                    final long end = output + ((long) count << shift);
                    Unsafe.putLong(output - Long.BYTES, 17);
                    Unsafe.putLong(end, 23);
                    reads[0] = 0;
                    constant.writeFixed(type, count, output);
                    Assert.assertEquals(1, reads[0]);
                    final long expected = switch (shift) {
                        case 0 -> (byte) bits;
                        case 1 -> (short) bits;
                        case 2 -> (int) bits;
                        default -> bits;
                    };
                    for (int row = 0; row < count; row++) {
                        Assert.assertEquals(expected, readBits(output + ((long) row << shift), type));
                    }
                    Assert.assertEquals(17, Unsafe.getLong(output - Long.BYTES));
                    Assert.assertEquals(23, Unsafe.getLong(end));
                }
            }
        });
    }

    @Test
    public void testEveryLayoutAgainstScalarFactory() throws Exception {
        assertMemoryLeak(() -> {
            final Map<FunctionFactory, ColumnKernels> kernels = new IdentityHashMap<>();
            engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
                for (int i = 0; i < overloads.size(); i++) {
                    final var descriptor = overloads.getQuick(i);
                    final FunctionFactory factory = descriptor.getFactory();
                    final ColumnKernels kernel = kernelOf(descriptor);
                    if (kernel != null) {
                        Assert.assertNull(factory.getSignature(), kernels.put(factory, kernel));
                    }
                }
            });
            Assert.assertEquals(EnumSet.allOf(ColumnKernels.class), EnumSet.copyOf(kernels.values()));
            for (var entry : kernels.entrySet()) {
                final ColumnKernels kernel = entry.getValue();
                final IntList positions = new IntList();
                final ObjList<Function> args = new ObjList<>();
                args.add(FunctionResolver.createColumn(0, 0, kernel.leftType, false));
                positions.add(0);
                if (kernel.rightType != ColumnType.UNDEFINED) {
                    args.add(FunctionResolver.createColumn(1, 1, kernel.rightType, false));
                    positions.add(1);
                } else if (entry.getKey().getSignature().startsWith("cast(")) {
                    // the second argument of a cast is a constant of its target type, which the factory frees
                    args.add(NullConstant.NULL);
                    positions.add(1);
                }
                try (Function scalar = entry.getKey().newInstance(0, args, positions, configuration, sqlExecutionContext)) {
                    verifyLayouts(kernel, scalar);
                }
            }
        });
    }

    @Test
    public void testGeneratedColumnKernels() throws Exception {
        final Path file = Path.of(System.getProperty("basedir", ".")).resolve(ColumnKernelGenerator.PATH);
        final String source = Files.readString(file);
        Assert.assertEquals(ColumnKernelGenerator.generate(source.split("package ", 2)[0]), source);
    }

    @Test
    public void testFilteringSelectedPositionsRetainsPrefixOnError() throws Exception {
        assertMemoryLeak(() -> {
            final IntList evaluated = new IntList();
            final ArithmeticException failure = new ArithmeticException();
            final FixedWidthKernel predicate = row -> {
                evaluated.add(row);
                if (row == 5) {
                    throw failure;
                }
                return row & 1;
            };
            try (DirectIntList rows = new DirectIntList(8, MemoryTag.NATIVE_DEFAULT)) {
                for (int row : new int[]{99, 3, 8, 3, 1, 5, 7}) {
                    rows.add(row);
                }
                try {
                    predicate.filterSelected(rows, 1);
                    Assert.fail();
                } catch (ArithmeticException ex) {
                    Assert.assertSame(failure, ex);
                }
                Assert.assertEquals("[3,8,3,1,5]", evaluated.toString());
                Assert.assertEquals(4, rows.size());
                Assert.assertEquals(99, rows.get(0));
                Assert.assertEquals(3, rows.get(1));
                Assert.assertEquals(3, rows.get(2));
                Assert.assertEquals(1, rows.get(3));
            }
        });
    }

    @Test
    public void testOutOfRangeRoundingScale() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    final var query = assertQuery("select round(2.5d, 2147483647) a, round_half_even(2.5d, 2147483646) b, "
                            + "round(2.5d, scale) c, round_half_even(2.5d, scale) d "
                            + "from (select (2147483648L-x)::int scale from long_sequence(2))")
                            .noLeakCheck().expectSize();
                    if (mode == QueryEngine.BATCH) {
                        query.noRandomAccess();
                    }
                    query.returns("a\tb\tc\td\nnull\tnull\tnull\tnull\nnull\tnull\tnull\tnull\n");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private static void compare(ColumnKernels kernel, Function scalar, long[] left, long[] right, Layout leftLayout, Layout rightLayout) {
        final int pairs = left.length * right.length;
        final int count = pairs * 2;
        final int tag = MemoryTag.NATIVE_DEFAULT;
        try (DirectLongList leftData = new DirectLongList(count, tag);
             DirectLongList rightData = new DirectLongList(count, tag);
             DirectLongList output = new DirectLongList(count, tag);
             DirectIntList selected = new DirectIntList(count, tag);
             DirectIntList filtered = new DirectIntList(2 * count + 1, tag)) {
            final long[] lhs = new long[count];
            final long[] rhs = new long[count];
            for (int i = 0; i < count; i++) {
                lhs[i] = left[i % pairs / right.length];
                rhs[i] = right[i % right.length];
            }
            final Input a = new Input(lhs, leftLayout, leftData.getAddress(), kernel.leftType);
            final Input b = kernel.rightType == ColumnType.UNDEFINED ? null : new Input(rhs, rightLayout, rightData.getAddress(), kernel.rightType);
            final ScalarRow record = new ScalarRow();
            final int resultType = scalar.getType();
            final String message = kernel + " " + leftLayout + "/" + rightLayout;
            for (int ai = 0; ai < (leftLayout == Layout.CONSTANT ? left.length : 1); ai++) {
                a.constant = left[ai];
                for (int bi = 0; bi < (rightLayout == Layout.CONSTANT ? right.length : 1); bi++) {
                    if (b != null) {
                        b.constant = right[bi];
                    }
                    Unsafe.setMemory(output.getAddress(), (long) count << ColumnType.pow2SizeOf(resultType), (byte) 0x55);
                    kernel.run(a, b, 0, output.getAddress(), null);
                    Assert.assertEquals(message, 0x55, Unsafe.getByte(output.getAddress()));
                    kernel.run(a, b, count, output.getAddress(), null);
                    if (resultType == ColumnType.BOOLEAN) {
                        selected.clear();
                        kernel.run(a, b, count, 0, selected);
                    }
                    if (resultType == ColumnType.BOOLEAN) {
                        filtered.clear();
                        filtered.add(-1);
                        for (int row = count - 1; row >= 0; row -= 2) {
                            filtered.add(row);
                            filtered.add(row);
                            filtered.add(count - 1 - row);
                        }
                        kernel.filter(a, b, filtered, 1);
                    }
                    int matches = 0;
                    for (int row = 0; row < count; row++) {
                        record.values[0] = leftLayout == Layout.CONSTANT ? left[ai] : lhs[a.position(row)];
                        record.values[1] = b == null ? 0 : rightLayout == Layout.CONSTANT ? right[bi] : rhs[b.position(row)];
                        final long expected = scalarValue(scalar, record);
                        final long address = output.getAddress() + ((long) row << ColumnType.pow2SizeOf(resultType));
                        long actual = readBits(address, resultType);
                        if (resultType == ColumnType.FLOAT) {
                            actual = Float.floatToIntBits(Float.intBitsToFloat((int) actual));
                        } else if (resultType == ColumnType.DOUBLE) {
                            actual = Double.doubleToLongBits(Double.longBitsToDouble(actual));
                        }
                        Assert.assertEquals(message, expected, actual);
                        if (resultType == ColumnType.BOOLEAN && expected != 0) {
                            Assert.assertEquals(message, row, selected.get(matches++));
                        }
                    }
                    if (resultType == ColumnType.BOOLEAN) {
                        Assert.assertEquals(message, matches, selected.size());
                        Assert.assertEquals(message, -1, filtered.get(0));
                        long kept = 1;
                        for (int row = count - 1; row >= 0; row -= 2) {
                            for (int candidate : new int[]{row, row, count - 1 - row}) {
                                record.values[0] = leftLayout == Layout.CONSTANT ? left[ai] : lhs[a.position(candidate)];
                                record.values[1] = b == null ? 0 : rightLayout == Layout.CONSTANT ? right[bi] : rhs[b.position(candidate)];
                                if (scalarValue(scalar, record) != 0) {
                                    Assert.assertEquals(message, candidate, filtered.get(kept++));
                                }
                            }
                        }
                        Assert.assertEquals(message, kept, filtered.size());
                    }
                }
            }
        }
    }

    /** The generated kernel a registered overload binds with its declared argument types, as the batch binding selects it. */
    private static ColumnKernels kernelOf(FunctionFactoryDescriptor descriptor) {
        final ScalarLowering.Operation operation = descriptor.getScalarLowering();
        if (operation == null || descriptor.isSwapped()) {
            return null;
        }
        final ColumnKernels kernel = operation == ScalarLowering.Operation.CAST
                ? ColumnKernels.conversion(descriptor.getArgType(0), descriptor.getArgType(1))
                : ColumnKernels.of(operation, descriptor.isNegated());
        return kernel != null && kernel.leftType == descriptor.getArgType(0)
                && (kernel.rightType == ColumnType.UNDEFINED || operation == ScalarLowering.Operation.CAST || kernel.rightType == descriptor.getArgType(1))
                ? kernel : null;
    }

    private static long readBits(long address, int type) {
        return switch (ColumnType.pow2SizeOf(type)) {
            case 0 -> Unsafe.getByte(address);
            case 1 -> type == ColumnType.CHAR ? Unsafe.getChar(address) : Unsafe.getShort(address);
            case 2 -> Unsafe.getInt(address);
            case 3 -> Unsafe.getLong(address);
            default -> throw new AssertionError(type);
        };
    }

    private static long scalarValue(Function f, Record r) {
        return switch (f.getType()) {
            case ColumnType.BOOLEAN -> f.getBool(r) ? 1 : 0;
            case ColumnType.BYTE -> f.getByte(r);
            case ColumnType.CHAR -> f.getChar(r);
            case ColumnType.SHORT -> f.getShort(r);
            case ColumnType.INT -> f.getInt(r);
            case ColumnType.LONG -> f.getLong(r);
            case ColumnType.IPv4 -> f.getIPv4(r);
            case ColumnType.FLOAT -> Float.floatToIntBits(f.getFloat(r));
            case ColumnType.DOUBLE -> Double.doubleToLongBits(f.getDouble(r));
            default -> throw new AssertionError(ColumnType.nameOf(f.getType()));
        };
    }

    private static long[] values(int type) {
        return switch (type) {
            case ColumnType.UNDEFINED -> new long[]{0};
            case ColumnType.BOOLEAN -> new long[]{0, 1};
            case ColumnType.CHAR -> new long[]{0, 1, '0', 'a', 'b', Character.MAX_VALUE};
            case ColumnType.BYTE -> new long[]{0, 1, -1, Byte.MIN_VALUE, Byte.MAX_VALUE};
            case ColumnType.SHORT -> new long[]{0, 1, -1, Short.MIN_VALUE, Short.MAX_VALUE};
            case ColumnType.INT, ColumnType.IPv4 -> new long[]{0, 1, -1, Integer.MIN_VALUE, Integer.MIN_VALUE + 1, Integer.MAX_VALUE};
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> new long[]{0, 1, -1, Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE};
            case ColumnType.FLOAT, ColumnType.DOUBLE -> {
                final double tolerance = Numbers.DOUBLE_TOLERANCE;
                final double[] values = {Double.NaN, 0.0, 1, -1, -0.0, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY,
                        -Double.MAX_VALUE, Double.MAX_VALUE, -Float.MAX_VALUE, Float.MAX_VALUE, Double.MIN_VALUE, Float.MIN_VALUE,
                        tolerance, Math.nextDown(tolerance), Math.nextUp(tolerance)};
                final long[] bits = new long[values.length];
                for (int i = 0; i < values.length; i++) {
                    bits[i] = type == ColumnType.FLOAT ? Float.floatToIntBits((float) values[i]) : Double.doubleToLongBits(values[i]);
                }
                yield bits;
            }
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    private static void verifyLayouts(ColumnKernels kernel, Function scalar) {
        final long[] left = values(kernel.leftType);
        final long[] right = values(kernel.rightType);
        for (Layout a : Layout.values()) {
            if (kernel.rightType == ColumnType.UNDEFINED) {
                compare(kernel, scalar, left, right, a, Layout.FLAT);
            } else {
                for (Layout b : Layout.values()) {
                    compare(kernel, scalar, left, right, a, b);
                }
            }
        }
    }

    private enum Layout { FLAT, CONSTANT, MAPPED }

    private static class Input implements FixedWidthKernel {
        private final long address;
        private final Layout layout;
        private final int type;
        private final long[] values;
        private long constant;

        Input(long[] values, Layout layout, long address, int type) {
            this.address = address;
            this.layout = layout;
            this.type = type;
            this.values = values;
            if (layout == Layout.FLAT) {
                for (int i = 0; i < values.length; i++) {
                    switch (ColumnType.pow2SizeOf(type)) {
                        case 0 -> Unsafe.putByte(address + i, (byte) values[i]);
                        case 1 -> Unsafe.putShort(address + ((long) i << 1), (short) values[i]);
                        case 2 -> Unsafe.putInt(address + ((long) i << 2), (int) values[i]);
                        case 3 -> Unsafe.putLong(address + ((long) i << 3), values[i]);
                        default -> throw new AssertionError(type);
                    }
                }
            }
        }

        @Override
        public long flatAddress(int expectedType) {
            return layout == Layout.FLAT && expectedType == type ? address : 0;
        }

        @Override
        public long get(int row) {
            return layout == Layout.CONSTANT ? constant : values[position(row)];
        }

        @Override
        public boolean isConstant() {
            return layout == Layout.CONSTANT;
        }

        private int position(int row) {
            if (layout != Layout.MAPPED) {
                return row;
            }
            final int pairs = values.length / 2;
            return row < pairs ? pairs - 1 - row : pairs - 1 - (row - pairs) / 2 * 2;
        }
    }

    private static class ScalarRow implements Record {
        private final long[] values = new long[2];

        @Override
        public boolean getBool(int col) {
            return values[col] == 1;
        }

        @Override
        public char getChar(int col) {
            return (char) values[col];
        }

        @Override
        public long getDate(int col) {
            return values[col];
        }

        @Override
        public long getTimestamp(int col) {
            return values[col];
        }

        @Override
        public byte getByte(int col) {
            return (byte) values[col];
        }

        @Override
        public double getDouble(int col) {
            return Double.longBitsToDouble(values[col]);
        }

        @Override
        public float getFloat(int col) {
            return Float.intBitsToFloat((int) values[col]);
        }

        @Override
        public int getIPv4(int col) {
            return (int) values[col];
        }

        @Override
        public int getInt(int col) {
            return (int) values[col];
        }

        @Override
        public long getLong(int col) {
            return values[col];
        }

        @Override
        public short getShort(int col) {
            return (short) values[col];
        }
    }
}
