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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.AggregateKernel;
import io.questdb.griffin.batch.AggregateStatisticsKernels;
import io.questdb.griffin.batch.AggregateWideKernels;
import io.questdb.griffin.batch.BatchAggregateCompiler;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ByteFunction;
import io.questdb.griffin.engine.functions.CharFunction;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.DecimalFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.GeoByteFunction;
import io.questdb.griffin.engine.functions.GeoIntFunction;
import io.questdb.griffin.engine.functions.GeoLongFunction;
import io.questdb.griffin.engine.functions.GeoShortFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.IPv4Function;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.ShortFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.decimal.Decimal128Function;
import io.questdb.griffin.engine.functions.decimal.Decimal16Function;
import io.questdb.griffin.engine.functions.decimal.Decimal256Function;
import io.questdb.griffin.engine.functions.decimal.Decimal32Function;
import io.questdb.griffin.engine.functions.decimal.Decimal64Function;
import io.questdb.griffin.engine.functions.decimal.Decimal8Function;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

/**
 * Each generated aggregate kernel against the legacy function it replaces, called directly: the same value sequences
 * build groups keyed, in batches of several sizes, and keyless, merge partial states and finish empty groups, and the
 * kernel's state bytes and results equal the function's map value and result bit for bit. A value is the 64-bit words
 * the kernel reads, one for a type of up to 64 bits, in memory order. A row's token is its place
 * in the sequence, the row id legacy's function is given. A kernel reads its first argument at the rows legacy's
 * function reads it, and the partial states of a kernel that merges by token merge, in either order, to the state of
 * all rows.
 */
public class GeneratedAggregateKernelTest extends AbstractCairoTest {
    private static final int[] BATCH_SIZES = {1, 7, 2048};
    private static final int MAX_ROWS = 3000;

    @Test
    public void testGeneratedSourceIsUpToDate() throws Exception {
        final Path file = Path.of(System.getProperty("basedir", ".")).resolve(AggregateKernelGenerator.PATH);
        final String source = Files.readString(file);
        Assert.assertEquals(AggregateKernelGenerator.generate(source.split("package ", 2)[0]), source);
    }

    @Test
    public void testHistogramKernelsMatchLegacyFunctions() throws Exception {
        // approx_percentile() and approx_median() at one percentile, over LONG and DOUBLE values, at every precision and
        // the default one: the kernel's results and failures equal legacy's function's, called directly, keyed in
        // batches, keyless, and merged where the family's partial states merge, LONG histograms of at most 2 digits
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            int compared = 0;
            for (FunctionFactoryDescriptor overload : histogramOverloads()) {
                final int argumentCount = overload.getSigArgCount();
                final boolean hasPercentile = overload.getFactory().getSignature().startsWith("approx_percentile");
                final boolean hasPrecision = argumentCount == (hasPercentile ? 3 : 2);
                final int type = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0));
                final ObjList<long[]> valueClassSequences = histogramSequences(type, rnd, true);
                final ObjList<long[]> randomSequences = histogramSequences(type, rnd, false);
                for (int precision = hasPrecision ? 0 : 1, maxPrecision = hasPrecision ? 5 : 1; precision <= maxPrecision; precision++) {
                    // the states of every pair of value classes at the median, of random values at the other percentiles
                    for (double percentile : hasPercentile ? new double[]{0.5, 0.0, 0.25, 0.99, 1.0} : new double[]{0.5}) {
                        final String name = overload.getFactory().getSignature() + " at precision " + precision + " and percentile " + percentile;
                        try (HistogramComparison comparison = new HistogramComparison(overload, type, hasPercentile, hasPrecision, precision, percentile)) {
                            final ObjList<long[]> sequences = percentile == 0.5 ? valueClassSequences : randomSequences;
                            for (int i = 0, n = sequences.size(); i < n; i++) {
                                final long[] values = sequences.getQuick(i);
                                comparison.assertKeyless(name, values);
                                if (type == ColumnType.LONG && precision <= 2) {
                                    comparison.assertMerged(name, values, rnd);
                                }
                                for (int batchSize : BATCH_SIZES) {
                                    comparison.assertKeyed(name, values, batchSize, rnd);
                                }
                            }
                        }
                        compared++;
                    }
                }
            }
            // approx_median() of a LONG and of a DOUBLE at the default precision and at six, approx_percentile() of each
            // at five percentiles
            Assert.assertEquals(2 * 7 + 2 * 7 * 5, compared);
        });
    }

    @Test
    public void testKernelLoopsCallNoInstanceMethod() throws Exception {
        // a kernel's loops read and write memory and call static helpers only: no virtual call per row
        final Path file = Path.of(System.getProperty("basedir", ".")).resolve(AggregateKernelGenerator.PATH);
        final Pattern instanceCall = Pattern.compile("\\b(?!Unsafe|Numbers|GroupByUtils|Math|Vect|Double|Float|Long)[A-Za-z_]\\w*\\.[a-z]\\w*\\(");
        int loops = 0;
        boolean isLoop = false;
        for (String line : Files.readAllLines(file)) {
            if (line.contains("for (int ")) {
                isLoop = true;
                loops++;
            } else if (line.equals("        }")) {
                isLoop = false;
            }
            if (isLoop) {
                Assert.assertFalse(line, instanceCall.matcher(line).find());
            }
        }
        Assert.assertTrue(loops > 0);
    }

    @Test
    public void testKernelsMatchLegacyFunctions() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            final EnumSet<AggregateKernels> tested = EnumSet.noneOf(AggregateKernels.class);
            for (FunctionFactoryDescriptor overload : routedOverloads()) {
                // the kernels over text and arrays are hand-written and bind the heap of their aggregation, see
                // testOrderedKernelsOfVariableSizeMatchLegacyFunctions for those of the ordered families
                if (isWide(overload) || isVariableSize(overload)) {
                    continue;
                }
                final AggregateLowering.Family family = overload.getAggregateLowering();
                if (isStatistics(family)) {
                    continue;
                }
                for (int[] types : physicalTypes(overload)) {
                    final AggregateKernel kernel = BatchAggregateCompiler.kernel(family, types[0], types[1]);
                    tested.add((AggregateKernels) kernel);
                    try (Comparison comparison = new Comparison(overload, types, kernel)) {
                        final String name = overload.getFactory().getSignature() + " over " + ColumnType.nameOf(types[0])
                                + (types[1] != ColumnType.UNDEFINED ? ", " + ColumnType.nameOf(types[1]) : "");
                        Assert.assertEquals(name, ColumnTypes.sizeInBytes(comparison.legacyTypes), kernel.mapValueSize());
                        // arg_max() and arg_min() keep the token of their row past legacy's value, see decision D5
                        final boolean isTieTokened = family == AggregateLowering.Family.ARG_MAX || family == AggregateLowering.Family.ARG_MIN;
                        final int extraSize = isTieTokened ? Long.BYTES : isIntegerSum(family, types[0]) ? Byte.BYTES : 0;
                        Assert.assertEquals(name, kernel.mapValueSize() + extraSize, kernel.stateSize());
                        comparison.assertEmpty(name);
                        final ObjList<long[][][]> sequences = sequences(types, rnd);
                        for (int i = 0, n = sequences.size(); i < n; i++) {
                            final long[][][] values = sequences.getQuick(i);
                            comparison.assertKeyless(name, values);
                            comparison.assertMerged(name, values, rnd);
                            for (int batchSize : BATCH_SIZES) {
                                comparison.assertKeyed(name, values, batchSize, rnd);
                            }
                        }
                    }
                }
            }
            Assert.assertEquals(EnumSet.allOf(AggregateKernels.class), tested);
        });
    }

    @Test
    public void testOrderedKernelsOfVariableSizeMatchLegacyFunctions() throws Exception {
        // first(), last() and their _not_null forms over STRING, VARCHAR and arrays of one to three dimensions, and
        // arg_max() and arg_min() of a VARCHAR at each key type, against legacy's functions called directly: sequences of
        // NULL, empty, non-ASCII, 4-byte UTF-8 and long values, and of keys with NULLs, extremes and ties, build groups
        // keyed in batches of several sizes, over ascending and descending tokens, by the demand pass, which lists the
        // rows whose value legacy's function reads, and keyless, and partial states merge in either order to the result
        // of all rows; the results the kernel appends equal the function's byte for byte
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            int compared = 0;
            for (FunctionFactoryDescriptor overload : orderedOverloadsOfVariableSize()) {
                final int[] valueTypes = FunctionFactoryDescriptor.isArray(overload.getArgTypeWithFlags(0))
                        ? new int[]{ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), ColumnType.encodeArrayType(ColumnType.DOUBLE, 2),
                        ColumnType.encodeArrayType(ColumnType.DOUBLE, 3)}
                        : new int[]{FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0))};
                for (int valueType : valueTypes) {
                    final String name = overload.getFactory().getSignature() + " over " + ColumnType.nameOf(valueType);
                    try (VariableSizeComparison comparison = new VariableSizeComparison(overload, valueType)) {
                        comparison.assertEmpty(name);
                        final ObjList<Object[][]> sequences = comparison.sequences(rnd);
                        for (int i = 0, n = sequences.size(); i < n; i++) {
                            final Object[][] sequence = sequences.getQuick(i);
                            comparison.assertKeyless(name, sequence);
                            comparison.assertMerged(name, sequence, rnd);
                            for (int batchSize : BATCH_SIZES) {
                                comparison.assertKeyed(name, sequence, batchSize, rnd, false, false);
                                // tokens that descend, which first() and last() compare as legacy's row ids; legacy's
                                // arg_max() and arg_min() keep the first arrival of a tie rather than its row id
                                if (comparison.keyType == ColumnType.UNDEFINED) {
                                    comparison.assertKeyed(name, sequence, batchSize, rnd, false, true);
                                }
                                if (comparison.kernel.hasDemandPass()) {
                                    comparison.assertKeyed(name, sequence, batchSize, rnd, true, false);
                                }
                            }
                        }
                    }
                    compared++;
                }
            }
            // the four families over STRING, VARCHAR and arrays of three dimensions, arg_max() and arg_min() at four keys
            Assert.assertEquals(4 * 2 + 4 * 3 + 2 * 4, compared);
        });
    }

    @Test
    public void testOrderedKernelsOfArraysRejectOtherDimensions() throws Exception {
        // an array value whose entry carries fewer dimensions than the kernel's type fails the update with the error of the
        // mismatch rather than writing the lengths of the kernel's dimensions into a copy sized for the value's
        assertMemoryLeak(() -> {
            final int planeType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            final int cubeType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 3);
            try (
                    DirectArray plane = new DirectArray();
                    ColumnBuffer values = new ColumnBuffer(planeType, null, 1);
                    GroupByAllocator allocator = GroupByAllocatorFactory.createAllocator(configuration)
            ) {
                plane.setType(planeType);
                plane.setDimLen(0, 1);
                plane.setDimLen(1, 2);
                plane.applyShape();
                final MemoryA memory = plane.startMemoryA();
                memory.putDouble(1.5);
                memory.putDouble(-2.5);
                values.append(new ArrayFunction() {
                    {
                        type = planeType;
                    }

                    @Override
                    public ArrayView getArray(Record rec) {
                        return plane;
                    }
                }, null);
                final long scratch = Unsafe.calloc(32 + 8 + 16 + 8 + 4, MemoryTag.NATIVE_DEFAULT);
                try {
                    final long entries = scratch;
                    final long tokens = scratch + 32;
                    final long table = scratch + 40;
                    final long states = scratch + 56;
                    final long rows = scratch + 64;
                    BatchTestHooks.putEntries(values, 1, entries);
                    Unsafe.putLong(table, entries);
                    Unsafe.putLong(table + 8, tokens);
                    for (AggregateLowering.Family family : new AggregateLowering.Family[]{AggregateLowering.Family.FIRST, AggregateLowering.Family.LAST,
                            AggregateLowering.Family.FIRST_NOT_NULL, AggregateLowering.Family.LAST_NOT_NULL}) {
                        final AggregateKernel kernel = BatchAggregateCompiler.ordered(family, cubeType, ColumnType.UNDEFINED, allocator);
                        final long state = Unsafe.calloc(kernel.stateSize(), MemoryTag.NATIVE_DEFAULT);
                        try {
                            Unsafe.putLong(states, state);
                            for (int mode = 0; mode < 2; mode++) {
                                kernel.first(states, 0, table, rows, 1);
                                try {
                                    if (mode == 0) {
                                        kernel.next(states, 0, table, 1);
                                    } else {
                                        kernel.reduce(state, table, 0, 1);
                                    }
                                    Assert.fail(family + " takes a value of other dimensions");
                                } catch (CairoException e) {
                                    TestUtils.assertEquals("array dimensionality mismatch [expected=DOUBLE[][][], actual=DOUBLE[][]]", e.getFlyweightMessage());
                                }
                            }
                            Assert.assertEquals(family.toString(), 0, Unsafe.getLong(state + Long.BYTES));
                        } finally {
                            Unsafe.free(state, kernel.stateSize(), MemoryTag.NATIVE_DEFAULT);
                        }
                    }
                } finally {
                    Unsafe.free(scratch, 32 + 8 + 16 + 8 + 4, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testWideKernelLoopsCallNoInstanceMethod() throws Exception {
        // the loops of the hand-written kernels read and write memory and call static helpers and the kernel's own
        // methods: no virtual call per row; a loop that finishes groups also appends to its output buffer, a final
        // class, and divides through its scratch decimal
        final Pattern instanceCall = Pattern.compile("\\b(?!output\\.|decimal(?:64|128|256)\\.)[a-z]\\w*\\.[a-z]\\w*\\(");
        int loops = 0;
        for (String path : new String[]{"src/main/java/io/questdb/griffin/batch/AggregateDecimalKernels.java",
                "src/main/java/io/questdb/griffin/batch/AggregateWideKernels.java"}) {
            String loopIndent = null;
            for (String line : Files.readAllLines(Path.of(System.getProperty("basedir", ".")).resolve(path))) {
                if (loopIndent == null && line.trim().startsWith("for (int ")) {
                    loopIndent = line.substring(0, line.indexOf('f'));
                    loops++;
                } else if (loopIndent != null && line.equals(loopIndent + "}")) {
                    loopIndent = null;
                }
                if (loopIndent != null) {
                    Assert.assertFalse(path + ": " + line, instanceCall.matcher(line).find());
                }
            }
        }
        Assert.assertTrue(loops > 0);
    }

    @Test
    public void testStatisticsKernelLoopsCallNoInstanceMethod() throws Exception {
        // the loops of the statistical kernels read and write memory and call static helpers and the methods of their
        // own final classes: no virtual call per row
        final Pattern instanceCall = Pattern.compile("\\b(?!Unsafe|Numbers|Math|Double|HaversineDistDegreeGroupByFunction)[A-Za-z_]\\w*\\.[a-z]\\w*\\(");
        final String path = "src/main/java/io/questdb/griffin/batch/AggregateStatisticsKernels.java";
        int loops = 0;
        String loopIndent = null;
        for (String line : Files.readAllLines(Path.of(System.getProperty("basedir", ".")).resolve(path))) {
            if (loopIndent == null && line.trim().startsWith("for (int ")) {
                loopIndent = line.substring(0, line.indexOf('f'));
                loops++;
            } else if (loopIndent != null && line.equals(loopIndent + "}")) {
                loopIndent = null;
            }
            if (loopIndent != null) {
                Assert.assertFalse(line, instanceCall.matcher(line).find());
            }
        }
        Assert.assertTrue(loops > 0);
    }

    @Test
    public void testStatisticsKernelsMatchLegacyFunctions() throws Exception {
        // the statistical kernels against the legacy functions they replace, as testKernelsMatchLegacyFunctions compares
        // the generated ones: groups keyed in batches of several sizes and keyless, partial states merged with each
        // other and with empty ones, and empty groups
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            final EnumSet<AggregateStatisticsKernels> tested = EnumSet.noneOf(AggregateStatisticsKernels.class);
            for (FunctionFactoryDescriptor overload : routedOverloads()) {
                final AggregateLowering.Family family = overload.getAggregateLowering();
                if (!isStatistics(family) || family == AggregateLowering.Family.GROUPING) {
                    continue;
                }
                final AggregateStatisticsKernels kernel = (AggregateStatisticsKernels) BatchAggregateCompiler.kernel(family, ColumnType.DOUBLE);
                tested.add(kernel);
                Assert.assertEquals(overload.getSigArgCount(), kernel.argumentCount());
                try (StatisticsComparison comparison = new StatisticsComparison(overload, kernel)) {
                    final String name = overload.getFactory().getSignature();
                    Assert.assertEquals(name, ColumnTypes.sizeInBytes(comparison.valueTypes), kernel.stateSize());
                    comparison.assertEmpty(name);
                    final ObjList<long[][]> sequences = statisticsSequences(kernel, rnd);
                    for (int i = 0, n = sequences.size(); i < n; i++) {
                        final long[][] rows = sequences.getQuick(i);
                        comparison.assertKeyless(name, rows);
                        // haversine_dist_deg() has no merge: it runs on one driver
                        if (family != AggregateLowering.Family.HAVERSINE_DIST_DEG) {
                            comparison.assertMerged(name, rows, rnd);
                        }
                        for (int batchSize : BATCH_SIZES) {
                            comparison.assertKeyed(name, rows, batchSize, rnd);
                        }
                    }
                }
            }
            Assert.assertEquals(EnumSet.allOf(AggregateStatisticsKernels.class), tested);
        });
    }

    @Test
    public void testStatisticsMergesOfEqualMeansKeepNoSpread() throws Exception {
        // partial states of 1, 2 and 4 rows of the value 0.1 merge, in order, to a state of no spread: the mean of the
        // first two as legacy's merge weighs it, (0.1 + 2 * 0.1) / 3, is 0.10000000000000002, which shows the third
        // merge a spread the values do not have, so legacy's results of a parallel plan read a skewness and a kurtosis
        // of equal values, which the batch kernels do not
        assertMemoryLeak(() -> {
            final AggregateStatisticsKernels[] kernels = {AggregateStatisticsKernels.StdDevSamp, AggregateStatisticsKernels.SkewnessSamp,
                    AggregateStatisticsKernels.KurtosisSamp, AggregateStatisticsKernels.CovarSamp, AggregateStatisticsKernels.Corr,
                    AggregateStatisticsKernels.WeightedStdDevRel};
            // sqrt(0 / 6), no skewness and no kurtosis of equal values, a covariance of 0, no correlation of constants, sqrt(0 / divisor)
            final double[] expected = {0.0, Double.NaN, Double.NaN, 0.0, Double.NaN, 0.0};
            final long values = Unsafe.malloc(4 * 8, MemoryTag.NATIVE_DEFAULT);
            final long weights = Unsafe.malloc(4 * 8, MemoryTag.NATIVE_DEFAULT);
            final long table = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            final long lists = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            final long rows = Unsafe.calloc(4, MemoryTag.NATIVE_DEFAULT);
            final long states = Unsafe.malloc(3 * 48, MemoryTag.NATIVE_DEFAULT);
            final long output = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < 4; i++) {
                    Unsafe.putDouble(values + i * 8L, 0.1);
                    Unsafe.putDouble(weights + i * 8L, 1.0);
                }
                for (int k = 0; k < kernels.length; k++) {
                    final AggregateStatisticsKernels kernel = kernels[k];
                    // y and x, or a sample and its weight
                    Unsafe.putLong(table, values);
                    Unsafe.putLong(table + 8, kernel == AggregateStatisticsKernels.WeightedStdDevRel ? weights : values);
                    final long input = kernel.argumentCount() == 1 ? values : table;
                    final int[] counts = {1, 2, 4};
                    for (int p = 0; p < 3; p++) {
                        Unsafe.putLong(lists, states + p * 48L);
                        kernel.first(lists, 0, input, rows, 1);
                        kernel.reduce(states + p * 48L, input, 1, counts[p]);
                    }
                    for (int p = 1; p < 3; p++) {
                        Unsafe.putLong(lists, states);
                        Unsafe.putLong(lists + 8, states + p * 48L);
                        kernel.merge(lists, lists + 8, 0, 1);
                    }
                    Unsafe.putLong(lists, states);
                    kernel.finish(lists, 0, 1, output);
                    Assert.assertEquals(kernel.name(), expected[k], Unsafe.getDouble(output), 0.0);
                }
            } finally {
                Unsafe.free(values, 4 * 8, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(weights, 4 * 8, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(table, 16, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(lists, 16, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(rows, 4, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(states, 3 * 48, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(output, 8, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testStatisticsMergesMultiplyCountsAsDoubles() throws Exception {
        // two partial states of 4e9 rows each merge as Chan's formula over real numbers merges them: the product of the
        // counts, 1.6e19, is past LONG's range, where legacy's stddev() and corr() merges wrap (design Appendix A #9)
        assertMemoryLeak(() -> {
            final long count = 4_000_000_000L;
            final long states = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            final long destination = Unsafe.malloc(48, MemoryTag.NATIVE_DEFAULT);
            final long source = Unsafe.malloc(48, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putLong(states, destination);
                Unsafe.putLong(states + 8, source);
                // mean, sum of squared deviations, count: 1.0, 4e9 and 3.0, 4e9 merge to 2.0, 8e9 + 2^2 * 4e9 * 4e9 / 8e9
                putDoubles(destination, 1.0, 4e9);
                Unsafe.putLong(destination + 16, count);
                putDoubles(source, 3.0, 4e9);
                Unsafe.putLong(source + 16, count);
                AggregateStatisticsKernels.VarPop.merge(states, states + 8, 0, 1);
                Assert.assertEquals(2.0, Unsafe.getDouble(destination), 0.0);
                Assert.assertEquals(1.6e10, Unsafe.getDouble(destination + 8), 0.0);
                Assert.assertEquals(2 * count, Unsafe.getLong(destination + 16));
                // meanY, Syy, meanX, Sxx, Sxy, count: deltaY = -2 and deltaX = 2 weigh 4e9 * 4e9 / 8e9 = 2e9
                putDoubles(destination, 1.0, 4e9, 2.0, 4e9, 1e9);
                Unsafe.putLong(destination + 40, count);
                putDoubles(source, 3.0, 4e9, 0.0, 4e9, 1e9);
                Unsafe.putLong(source + 40, count);
                AggregateStatisticsKernels.Corr.merge(states, states + 8, 0, 1);
                Assert.assertEquals(2.0, Unsafe.getDouble(destination), 0.0);
                Assert.assertEquals(1.6e10, Unsafe.getDouble(destination + 8), 0.0);
                Assert.assertEquals(1.0, Unsafe.getDouble(destination + 16), 0.0);
                Assert.assertEquals(1.6e10, Unsafe.getDouble(destination + 24), 0.0);
                Assert.assertEquals(-6e9, Unsafe.getDouble(destination + 32), 0.0);
                Assert.assertEquals(2 * count, Unsafe.getLong(destination + 40));
            } finally {
                Unsafe.free(states, 16, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(destination, 48, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(source, 48, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testWideKernelsMatchLegacyFunctions() throws Exception {
        // the hand-written kernels over DECIMAL, LONG256, UUID, SYMBOL and text arguments against the legacy functions
        // they replace, as testKernelsMatchLegacyFunctions compares the generated ones: an addition or a result that
        // fails fails both, with legacy's error
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            final EnumSet<AggregateWideKernels> tested = EnumSet.noneOf(AggregateWideKernels.class);
            final TreeSet<String> testedClasses = new TreeSet<>();
            for (FunctionFactoryDescriptor overload : routedOverloads()) {
                if (!isWide(overload)) {
                    continue;
                }
                for (int type : widePhysicalTypes(overload)) {
                    for (int scale : wideScales(overload, type)) {
                        try (WideComparison comparison = new WideComparison(overload, type, scale)) {
                            if (comparison.kernel instanceof AggregateWideKernels wide) {
                                tested.add(wide);
                            } else {
                                testedClasses.add(comparison.kernel.getClass().getSimpleName());
                            }
                            final String name = overload.getFactory().getSignature() + " over " + ColumnType.nameOf(type) + (scale < 0 ? "" : " at " + scale);
                            comparison.assertEmpty(name);
                            final ObjList<long[][]> sequences = wideSequences(type, rnd);
                            for (int i = 0, n = sequences.size(); i < n; i++) {
                                final long[][] values = sequences.getQuick(i);
                                comparison.assertKeyless(name, values);
                                comparison.assertMerged(name, values, rnd);
                                for (int batchSize : BATCH_SIZES) {
                                    comparison.assertKeyed(name, values, batchSize, rnd);
                                }
                            }
                        }
                    }
                }
            }
            Assert.assertEquals(EnumSet.allOf(AggregateWideKernels.class), tested);
            Assert.assertEquals("[Avg128, Avg256, Avg256Of128, AvgLong, MinMax128, MinMax256, MinMaxFixed, Sum128, Sum256, Sum256Of128, SumLong]",
                    testedClasses.toString());
        });
    }

    /**
     * Whether the kernel of {@code family} over {@code type} sums integers, which it does unlike legacy's function, see
     * {@link IntegerSumModel}.
     */
    private static boolean isIntegerSum(AggregateLowering.Family family, int type) {
        return family == AggregateLowering.Family.SUM && switch (ColumnType.tagOf(type)) {
            case ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * A function of {@code type} whose value is {@code current[index][0]}, and that counts the times it is read in
     * {@code reads[index]}.
     */
    private static Function argument(int type, long[][] current, int[] reads, int index) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> new BooleanFunction() {
                @Override
                public boolean getBool(Record rec) {
                    reads[index]++;
                    return current[index][0] == 1;
                }
            };
            case ColumnType.BYTE -> new ByteFunction() {
                @Override
                public byte getByte(Record rec) {
                    reads[index]++;
                    return (byte) current[index][0];
                }
            };
            case ColumnType.SHORT -> new ShortFunction() {
                @Override
                public short getShort(Record rec) {
                    reads[index]++;
                    return (short) current[index][0];
                }
            };
            case ColumnType.CHAR -> new CharFunction() {
                @Override
                public char getChar(Record rec) {
                    reads[index]++;
                    return (char) current[index][0];
                }
            };
            case ColumnType.INT -> new IntFunction() {
                @Override
                public int getInt(Record rec) {
                    reads[index]++;
                    return (int) current[index][0];
                }
            };
            case ColumnType.IPv4 -> new IPv4Function() {
                @Override
                public int getIPv4(Record rec) {
                    reads[index]++;
                    return (int) current[index][0];
                }
            };
            case ColumnType.LONG -> new LongFunction() {
                @Override
                public long getLong(Record rec) {
                    reads[index]++;
                    return current[index][0];
                }
            };
            case ColumnType.DATE -> new DateFunction() {
                @Override
                public long getDate(Record rec) {
                    reads[index]++;
                    return current[index][0];
                }
            };
            case ColumnType.TIMESTAMP -> new TimestampFunction(type) {
                @Override
                public long getTimestamp(Record rec) {
                    reads[index]++;
                    return current[index][0];
                }
            };
            case ColumnType.FLOAT -> new FloatFunction() {
                @Override
                public float getFloat(Record rec) {
                    reads[index]++;
                    return Float.intBitsToFloat((int) current[index][0]);
                }
            };
            case ColumnType.DOUBLE -> new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    reads[index]++;
                    return Double.longBitsToDouble(current[index][0]);
                }
            };
            case ColumnType.GEOBYTE -> new GeoByteFunction(type) {
                @Override
                public byte getGeoByte(Record rec) {
                    reads[index]++;
                    return (byte) current[index][0];
                }
            };
            case ColumnType.GEOSHORT -> new GeoShortFunction(type) {
                @Override
                public short getGeoShort(Record rec) {
                    reads[index]++;
                    return (short) current[index][0];
                }
            };
            case ColumnType.GEOINT -> new GeoIntFunction(type) {
                @Override
                public int getGeoInt(Record rec) {
                    reads[index]++;
                    return (int) current[index][0];
                }
            };
            case ColumnType.GEOLONG -> new GeoLongFunction(type) {
                @Override
                public long getGeoLong(Record rec) {
                    reads[index]++;
                    return current[index][0];
                }
            };
            case ColumnType.SYMBOL -> new SymbolFunction() {
                @Override
                public int getInt(Record rec) {
                    reads[index]++;
                    return (int) current[index][0];
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return true;
                }

                @Override
                public CharSequence valueBOf(int key) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence valueOf(int symbolKey) {
                    throw new UnsupportedOperationException();
                }
            };
            case ColumnType.UUID -> new UuidFunction() {
                @Override
                public long getLong128Hi(Record rec) {
                    reads[index]++;
                    return current[index][1];
                }

                @Override
                public long getLong128Lo(Record rec) {
                    reads[index]++;
                    return current[index][0];
                }
            };
            case ColumnType.LONG256 -> new Long256Function() {
                private final Long256Impl value = new Long256Impl();

                @Override
                public void getLong256(Record rec, CharSink<?> sink) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Long256 getLong256A(Record rec) {
                    reads[index]++;
                    value.setAll(current[index][0], current[index][1], current[index][2], current[index][3]);
                    return value;
                }

                @Override
                public Long256 getLong256B(Record rec) {
                    return getLong256A(rec);
                }
            };
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128,
                 ColumnType.DECIMAL256 -> new DecimalFunction(type) {
                @Override
                public void getDecimal128(Record rec, Decimal128 sink) {
                    reads[index]++;
                    sink.ofRaw(current[index][0], current[index][1]);
                }

                @Override
                public short getDecimal16(Record rec) {
                    reads[index]++;
                    return (short) current[index][0];
                }

                @Override
                public void getDecimal256(Record rec, Decimal256 sink) {
                    reads[index]++;
                    sink.ofRaw(current[index][0], current[index][1], current[index][2], current[index][3]);
                }

                @Override
                public int getDecimal32(Record rec) {
                    reads[index]++;
                    return (int) current[index][0];
                }

                @Override
                public long getDecimal64(Record rec) {
                    reads[index]++;
                    return current[index][0];
                }

                @Override
                public byte getDecimal8(Record rec) {
                    reads[index]++;
                    return (byte) current[index][0];
                }
            };
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * The value classes of a histogram's argument and random sequences over them: for a LONG, NULL, zero, values about
     * the initial range of [1, 1000], the extremes, and negative values, which fail; for a DOUBLE, NULL, the infinities,
     * which a histogram skips, both zeros, subnormal values, whose range scales them past the counts, the smallest
     * values with no subnormal range, the largest value a range reaches and the next, which fails, values about the initial dynamic range of 1000, and negative
     * values, which fail: alone, and with {@code isPairs}, as every pair and a run of each. The random sequences draw
     * positive values over spans of up to 12 decimal orders, which shift and grow the ranges, and over one decimal order,
     * and distinct values follow, whose counts turn flat at 3 digits.
     */
    private static ObjList<long[]> histogramSequences(int type, Rnd rnd, boolean isPairs) {
        final boolean isDouble = type == ColumnType.DOUBLE;
        final long[] specials = isDouble ? new long[]{
                Double.doubleToRawLongBits(Double.NaN), Double.doubleToRawLongBits(Double.POSITIVE_INFINITY),
                Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY), Double.doubleToRawLongBits(0.0), Double.doubleToRawLongBits(-0.0),
                Double.doubleToRawLongBits(Double.MIN_VALUE), Double.doubleToRawLongBits(3.9e-311), Double.doubleToRawLongBits(1e-299),
                Double.doubleToRawLongBits(2.5e-300), Double.doubleToRawLongBits(1e-10),
                Double.doubleToRawLongBits(0.5), Double.doubleToRawLongBits(1.0), Double.doubleToRawLongBits(999.5), Double.doubleToRawLongBits(1_000.0),
                Double.doubleToRawLongBits(2_048.0), Double.doubleToRawLongBits(1e6), Double.doubleToRawLongBits(1e17),
                Double.doubleToRawLongBits(Math.scalb(1.0, 1022)), Double.doubleToRawLongBits(Math.nextUp(Math.scalb(1.0, 1022))),
                Double.doubleToRawLongBits(Double.MAX_VALUE), Double.doubleToRawLongBits(-1.0), Double.doubleToRawLongBits(-Double.MIN_VALUE)
        } : new long[]{
                Numbers.LONG_NULL, 0, 1, 2, 999, 1_000, 1_001, 2_047, 2_048, 1L << 40, Long.MAX_VALUE - 1, Long.MAX_VALUE, -1, Long.MIN_VALUE + 1
        };
        final ObjList<long[]> sequences = new ObjList<>();
        for (long a : specials) {
            sequences.add(new long[]{a});
            if (isPairs) {
                sequences.add(new long[]{a, a, a});
                for (long b : specials) {
                    sequences.add(new long[]{a, b});
                }
            }
        }
        for (int length : new int[]{7, 100, MAX_ROWS}) {
            for (int i = 0; i < (isPairs ? 2 : 4); i++) {
                final double lowestOrder = rnd.nextDouble() * 12 - 4;
                final double orders = i == 0 ? 1 : rnd.nextDouble() * 12;
                final long[] values = new long[length];
                for (int j = 0; j < length; j++) {
                    if (rnd.nextInt(50) == 0) {
                        values[j] = specials[rnd.nextInt(specials.length)];
                    } else {
                        final double value = Math.pow(10, lowestOrder + rnd.nextDouble() * orders);
                        values[j] = isDouble ? Double.doubleToRawLongBits(value) : (long) value;
                    }
                }
                sequences.add(values);
            }
        }
        // distinct values dense in the counts of 3 digits, which turn flat
        final long[] dense = new long[MAX_ROWS];
        for (int i = 0; i < MAX_ROWS; i++) {
            dense[i] = isDouble ? Double.doubleToRawLongBits(1.0 + i * 7.0 / MAX_ROWS) : i + 1;
        }
        sequences.add(dense);
        return sequences;
    }

    /**
     * The routed overloads of approx_percentile() and approx_median() at one percentile.
     */
    private static List<FunctionFactoryDescriptor> histogramOverloads() {
        final List<FunctionFactoryDescriptor> overloads = new ArrayList<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, functions) -> {
            for (int i = 0, n = functions.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = functions.getQuick(i);
                final AggregateLowering.Family family = overload.getAggregateLowering();
                if ((family == AggregateLowering.Family.APPROX_MEDIAN || family == AggregateLowering.Family.APPROX_PERCENTILE)
                        && (family == AggregateLowering.Family.APPROX_MEDIAN || !FunctionFactoryDescriptor.isArray(overload.getArgTypeWithFlags(1)))) {
                    overloads.add(overload);
                }
            }
        });
        return overloads;
    }

    /**
     * The physical types the arguments of the overload reach its kernel in, each combination of the types of each
     * argument, UNDEFINED for an argument the overload does not have: the declared type, each GEOHASH width and both
     * timestamp precisions.
     */
    private static List<int[]> physicalTypes(FunctionFactoryDescriptor overload) {
        final List<int[]> combinations = new ArrayList<>();
        for (int first : physicalTypes(overload, 0)) {
            for (int second : physicalTypes(overload, 1)) {
                combinations.add(new int[]{first, second});
            }
        }
        return combinations;
    }

    private static int[] physicalTypes(FunctionFactoryDescriptor overload, int index) {
        if (overload.getSigArgCount() <= index) {
            return new int[]{ColumnType.UNDEFINED};
        }
        final int declared = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(index));
        return switch (declared) {
            case ColumnType.GEOHASH -> new int[]{ColumnType.getGeoHashTypeWithBits(5), ColumnType.getGeoHashTypeWithBits(15),
                    ColumnType.getGeoHashTypeWithBits(30), ColumnType.getGeoHashTypeWithBits(60)};
            case ColumnType.TIMESTAMP -> new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO};
            // a DECIMAL of each width
            case ColumnType.DECIMAL -> new int[]{ColumnType.getDecimalType(2, 1), ColumnType.getDecimalType(4, 2), ColumnType.getDecimalType(9, 3),
                    ColumnType.getDecimalType(18, 4), ColumnType.getDecimalType(38, 5), ColumnType.getDecimalType(76, 6)};
            default -> new int[]{declared};
        };
    }

    /**
     * Whether the kernel of the overload is one of the hand-written kernels of count(), sum(), avg(), min() and max()
     * over the wide, text and DECIMAL types, which {@link #testWideKernelsMatchLegacyFunctions} compares; first(),
     * last() and arg_max() and arg_min() over those types are generated.
     */
    private static boolean isWide(FunctionFactoryDescriptor overload) {
        if (overload.getSigArgCount() == 0) {
            return false;
        }
        final int type = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0));
        return switch (overload.getAggregateLowering()) {
            case COUNT -> switch (type) {
                case ColumnType.DECIMAL, ColumnType.LONG256, ColumnType.UUID, ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR -> true;
                default -> false;
            };
            case AVG, AVG_RESCALE, MAX, MIN -> type == ColumnType.DECIMAL;
            case SUM -> type == ColumnType.DECIMAL || type == ColumnType.LONG256;
            default -> false;
        };
    }

    /**
     * The routed overloads whose kernels the generator writes: the kernels of the families whose state grows with the
     * values of a group are hand-written, bind the heap of their aggregation, and meet legacy in
     * {@code AggregateLoweringTest} and {@code BatchEngineTest}, the histograms of approx_percentile() and
     * approx_median() here too, see {@link #testHistogramKernelsMatchLegacyFunctions}.
     */
    private static List<FunctionFactoryDescriptor> routedOverloads() {
        final EnumSet<AggregateLowering.Family> handWritten = EnumSet.of(AggregateLowering.Family.APPROX_COUNT_DISTINCT,
                AggregateLowering.Family.COUNT_DISTINCT, AggregateLowering.Family.MODE, AggregateLowering.Family.STRING_DISTINCT_AGG,
                AggregateLowering.Family.APPROX_MEDIAN, AggregateLowering.Family.APPROX_PERCENTILE, AggregateLowering.Family.ARRAY_AGG,
                AggregateLowering.Family.ARRAY_ELEM_AVG, AggregateLowering.Family.ARRAY_ELEM_MAX, AggregateLowering.Family.ARRAY_ELEM_MIN,
                AggregateLowering.Family.ARRAY_ELEM_SUM, AggregateLowering.Family.IS_ORDERED, AggregateLowering.Family.PERCENTILE_CONT,
                AggregateLowering.Family.PERCENTILE_DISC, AggregateLowering.Family.SPARKLINE, AggregateLowering.Family.STRING_AGG,
                AggregateLowering.Family.TWAP);
        final List<FunctionFactoryDescriptor> routed = new ArrayList<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, overloads) -> {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final AggregateLowering.Family family = overload.getAggregateLowering();
                if (family != null && !handWritten.contains(family)) {
                    routed.add(overload);
                }
            }
        });
        return routed;
    }

    /**
     * Whether the first argument of {@code overload} is a value of variable size: a STRING, a VARCHAR or an array.
     */
    private static boolean isVariableSize(FunctionFactoryDescriptor overload) {
        if (overload.getSigArgCount() == 0) {
            return false;
        }
        final int flags = overload.getArgTypeWithFlags(0);
        final int type = FunctionFactoryDescriptor.toTypeTag(flags);
        return type == ColumnType.STRING || type == ColumnType.VARCHAR || FunctionFactoryDescriptor.isArray(flags);
    }

    /**
     * The routed overloads of the ordered families over values of variable size: first(), last() and their _not_null
     * forms over text and arrays, and arg_max() and arg_min() of a VARCHAR.
     */
    private static List<FunctionFactoryDescriptor> orderedOverloadsOfVariableSize() {
        final List<FunctionFactoryDescriptor> ordered = new ArrayList<>();
        for (FunctionFactoryDescriptor overload : routedOverloads()) {
            switch (overload.getAggregateLowering()) {
                case ARG_MAX, ARG_MIN, FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL -> {
                    if (isVariableSize(overload)) {
                        ordered.add(overload);
                    }
                }
                default -> {
                }
            }
        }
        return ordered;
    }

    /**
     * The value classes of the physical type, as the bits the kernel reads: NULL, zero, the extremes and one step
     * inside them, the type's special values, and values whose sums wrap or lose bits; a wide type's values also with
     * some words of its NULL, and keys whose words order otherwise as signed and as unsigned values.
     */
    private static long[][] specials(int type) {
        return switch (ColumnType.tagOf(type)) {
            // a UUID's low word, then its high one
            case ColumnType.UUID -> new long[][]{{Numbers.LONG_NULL, Numbers.LONG_NULL}, {0, 0}, {1, 0}, {Numbers.LONG_NULL, 0},
                    {0, Numbers.LONG_NULL}, {-1, -1}, {1, 1}, {-1, 1}, {1, -1}, {Long.MAX_VALUE, Long.MAX_VALUE}, {0, Long.MIN_VALUE + 1}};
            case ColumnType.LONG256 -> new long[][]{{Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL}, {0, 0, 0, 0},
                    {1, 0, 0, 0}, {Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, 0}, {-1, -1, -1, -1}, {0, 0, 0, Long.MIN_VALUE}};
            // a DECIMAL128's high word, then its low one
            case ColumnType.DECIMAL128 -> new long[][]{{Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL}, {0, 0}, {0, 1}, {-1, -1},
                    {Decimals.DECIMAL128_HI_NULL, 1}, {Long.MAX_VALUE, -1}, {0, Long.MIN_VALUE}};
            case ColumnType.DECIMAL256 -> new long[][]{{Decimals.DECIMAL256_HH_NULL, Decimals.DECIMAL256_HL_NULL, Decimals.DECIMAL256_LH_NULL,
                    Decimals.DECIMAL256_LL_NULL}, {0, 0, 0, 0}, {0, 0, 0, 1}, {-1, -1, -1, -1}, {Decimals.DECIMAL256_HH_NULL, 0, 0, 1},
                    {Long.MAX_VALUE, -1, -1, -1}, {0, 0, Long.MIN_VALUE, 0}};
            default -> {
                final long[] bits = bits(type);
                final long[][] words = new long[bits.length][];
                for (int i = 0; i < bits.length; i++) {
                    words[i] = new long[]{bits[i]};
                }
                yield words;
            }
        };
    }

    /**
     * The value classes of a type of up to 64 bits, see {@link #specials}.
     */
    private static long[] bits(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UNDEFINED -> new long[]{0};
            case ColumnType.BOOLEAN -> new long[]{0, 1};
            case ColumnType.BYTE -> new long[]{0, 1, -1, Byte.MIN_VALUE, Byte.MIN_VALUE + 1, Byte.MAX_VALUE, Byte.MAX_VALUE - 1, 0x55};
            case ColumnType.SHORT -> new long[]{0, 1, -1, Short.MIN_VALUE, Short.MIN_VALUE + 1, Short.MAX_VALUE, Short.MAX_VALUE - 1};
            case ColumnType.CHAR -> new long[]{0, 1, 'a', 'Z', 0x7FFF, 0x8000, 0xFFFF};
            case ColumnType.INT -> new long[]{Numbers.INT_NULL, 0, 1, -1, Integer.MIN_VALUE + 1, Integer.MAX_VALUE, Integer.MAX_VALUE - 1, 1_000_000_007,
                    0x80000001, 0x80000002};
            // SymbolTable.VALUE_IS_NULL and keys of a dictionary
            case ColumnType.SYMBOL -> new long[]{Numbers.INT_NULL, 0, 1, 2, 99, 1_000};
            case ColumnType.IPv4 -> new long[]{Numbers.IPv4_NULL, 1, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, 167_772_161, -2};
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> new long[]{Numbers.LONG_NULL, 0, 1, -1, Long.MIN_VALUE + 1,
                    Long.MAX_VALUE, Long.MAX_VALUE - 1, -86_400_000_000L, 1_700_000_000_000_000L, 0x8000000000000001L, 0x8000000000000002L};
            case ColumnType.FLOAT -> new long[]{floatBits(Float.NaN), floatBits(Float.POSITIVE_INFINITY), floatBits(Float.NEGATIVE_INFINITY),
                    floatBits(-0.0f), floatBits(0.0f), floatBits(Float.MIN_VALUE), floatBits(Float.MAX_VALUE), floatBits(-Float.MAX_VALUE),
                    floatBits(1.1f), floatBits(1e-7f), floatBits(3e7f), floatBits(-1f), 0x7FC00001L};
            case ColumnType.DOUBLE -> new long[]{Double.doubleToRawLongBits(Double.NaN), Double.doubleToRawLongBits(Double.POSITIVE_INFINITY),
                    Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY), Double.doubleToRawLongBits(-0.0), Double.doubleToRawLongBits(0.0),
                    Double.doubleToRawLongBits(Double.MIN_VALUE), Double.doubleToRawLongBits(Double.MAX_VALUE),
                    Double.doubleToRawLongBits(-Double.MAX_VALUE), Double.doubleToRawLongBits(0.1), Double.doubleToRawLongBits(1e17),
                    Double.doubleToRawLongBits(1.0), Double.doubleToRawLongBits(-1.0), Double.doubleToRawLongBits(2.5e-300), 0x7FF0000000000001L,
                    Double.doubleToRawLongBits(-0.5)};
            case ColumnType.GEOBYTE -> new long[]{GeoHashes.BYTE_NULL, 0, 1, 31, 17};
            case ColumnType.GEOSHORT -> new long[]{GeoHashes.SHORT_NULL, 0, 1, 32_767, 1_234};
            case ColumnType.GEOINT -> new long[]{GeoHashes.INT_NULL, 0, 1, (1 << 30) - 1, 123_456};
            case ColumnType.GEOLONG -> new long[]{GeoHashes.NULL, 0, 1, (1L << 60) - 1, 123_456_789_012L};
            case ColumnType.DECIMAL8 -> new long[]{Decimals.DECIMAL8_NULL, 0, 1, -1, Byte.MIN_VALUE + 1, Byte.MAX_VALUE, 99, -99};
            case ColumnType.DECIMAL16 -> new long[]{Decimals.DECIMAL16_NULL, 0, 1, -1, Short.MIN_VALUE + 1, Short.MAX_VALUE, 9_999};
            case ColumnType.DECIMAL32 -> new long[]{Decimals.DECIMAL32_NULL, 0, 1, -1, Integer.MIN_VALUE + 1, Integer.MAX_VALUE, 999_999_999};
            case ColumnType.DECIMAL64 -> new long[]{Decimals.DECIMAL64_NULL, 0, 1, -1, Long.MIN_VALUE + 1, Long.MAX_VALUE, 999_999_999_999_999_999L};
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * Whether the kernel of the family is one of the statistical kernels, which
     * {@link #testStatisticsKernelsMatchLegacyFunctions} compares.
     */
    private static boolean isStatistics(AggregateLowering.Family family) {
        return switch (family) {
            case CORR, COVAR_POP, COVAR_SAMP, GROUPING, HAVERSINE_DIST_DEG, KURTOSIS_POP, KURTOSIS_SAMP, REGR_INTERCEPT, REGR_R2, REGR_SLOPE,
                 SKEWNESS_POP, SKEWNESS_SAMP, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP, VWAP, WEIGHTED_AVG, WEIGHTED_STDDEV_FREQ,
                 WEIGHTED_STDDEV_REL -> true;
            default -> false;
        };
    }

    private static void putDoubles(long address, double... values) {
        for (int i = 0; i < values.length; i++) {
            Unsafe.putDouble(address + ((long) i << 3), values[i]);
        }
    }

    /**
     * Argument {@code index} of a statistical function, of {@code type}, a DOUBLE or a TIMESTAMP, which reads its value
     * from {@code current}.
     */
    private static Function statisticsArgument(int type, long[] current, int index) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DOUBLE -> new DoubleFunction() {
                @Override
                public double getDouble(Record rec) {
                    return Double.longBitsToDouble(current[index]);
                }
            };
            case ColumnType.TIMESTAMP -> new TimestampFunction(type) {
                @Override
                public long getTimestamp(Record rec) {
                    return current[index];
                }
            };
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * Row sequences of the kernel's arguments, as the bits it reads: each value class of each argument alone and between
     * rows of ordinary values, ordinary rows, and random rows over the classes, short and longer than a batch. A
     * coordinate takes ordinary values in its range and the DOUBLE classes, a timestamp NULL and instants.
     */
    private static ObjList<long[][]> statisticsSequences(AggregateStatisticsKernels kernel, Rnd rnd) {
        final int argumentCount = kernel.argumentCount();
        final long[][] classes = new long[argumentCount][];
        for (int j = 0; j < argumentCount; j++) {
            classes[j] = ColumnType.tagOf(kernel.argumentType(j)) == ColumnType.TIMESTAMP
                    ? new long[]{Numbers.LONG_NULL, 0, 1, -86_400_000_000L, 1_700_000_000_000_000L, Long.MAX_VALUE}
                    : bits(ColumnType.DOUBLE);
        }
        final ObjList<long[][]> sequences = new ObjList<>();
        for (int j = 0; j < argumentCount; j++) {
            for (long special : classes[j]) {
                final long[][] alone = {statisticsRow(kernel, rnd)};
                alone[0][j] = special;
                sequences.add(alone);
                final long[][] between = {statisticsRow(kernel, rnd), statisticsRow(kernel, rnd), statisticsRow(kernel, rnd), statisticsRow(kernel, rnd)};
                between[1][j] = special;
                sequences.add(between);
            }
        }
        for (int length : new int[]{1, 2, 7, 100, MAX_ROWS}) {
            for (int i = 0; i < 3; i++) {
                final long[][] rows = new long[length][];
                for (int r = 0; r < length; r++) {
                    rows[r] = statisticsRow(kernel, rnd);
                    for (int j = 0; j < argumentCount; j++) {
                        if (i > 0 && rnd.nextInt(4) == 0) {
                            rows[r][j] = classes[j][rnd.nextInt(classes[j].length)];
                        }
                    }
                }
                sequences.add(rows);
            }
        }
        return sequences;
    }

    /**
     * A row of ordinary values of the kernel's arguments: values in [-100, 100), weights and volumes of either sign,
     * coordinates in degrees and ascending instants.
     */
    private static long[] statisticsRow(AggregateStatisticsKernels kernel, Rnd rnd) {
        final long[] row = new long[kernel.argumentCount()];
        for (int j = 0; j < row.length; j++) {
            row[j] = ColumnType.tagOf(kernel.argumentType(j)) == ColumnType.TIMESTAMP
                    ? 1_700_000_000_000_000L + rnd.nextInt(1_000_000)
                    : Double.doubleToRawLongBits(rnd.nextInt(10) == 0 ? rnd.nextInt(3) : rnd.nextDouble() * 200 - 100);
        }
        return row;
    }

    private static long floatBits(float value) {
        return Float.floatToRawIntBits(value);
    }

    /**
     * The value of {@code type} for {@code current}, which holds the limbs of a wide value as the batch lays them out:
     * DECIMAL128 high then low, DECIMAL256 from its highest limb, UUID low then high, LONG256 from its lowest limb; a
     * text value reads as its size.
     */
    private static Function wideArgument(int type, long[] current) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> new Decimal8Function(type) {
                @Override
                public byte getDecimal8(Record rec) {
                    return (byte) current[0];
                }
            };
            case ColumnType.DECIMAL16 -> new Decimal16Function(type) {
                @Override
                public short getDecimal16(Record rec) {
                    return (short) current[0];
                }
            };
            case ColumnType.DECIMAL32 -> new Decimal32Function(type) {
                @Override
                public int getDecimal32(Record rec) {
                    return (int) current[0];
                }
            };
            case ColumnType.DECIMAL64 -> new Decimal64Function(type) {
                @Override
                public long getDecimal64(Record rec) {
                    return current[0];
                }
            };
            case ColumnType.DECIMAL128 -> new Decimal128Function(type) {
                @Override
                public void getDecimal128(Record rec, Decimal128 sink) {
                    sink.ofRaw(current[0], current[1]);
                }
            };
            case ColumnType.DECIMAL256 -> new Decimal256Function(type) {
                @Override
                public void getDecimal256(Record rec, Decimal256 sink) {
                    sink.ofRaw(current[0], current[1], current[2], current[3]);
                }
            };
            case ColumnType.LONG256 -> new Long256Function() {
                private final Long256Impl value = new Long256Impl();

                @Override
                public void getLong256(Record rec, CharSink<?> sink) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Long256 getLong256A(Record rec) {
                    value.setAll(current[0], current[1], current[2], current[3]);
                    return value;
                }

                @Override
                public Long256 getLong256B(Record rec) {
                    return getLong256A(rec);
                }
            };
            case ColumnType.UUID -> new UuidFunction() {
                @Override
                public long getLong128Hi(Record rec) {
                    return current[1];
                }

                @Override
                public long getLong128Lo(Record rec) {
                    return current[0];
                }
            };
            case ColumnType.SYMBOL -> new SymbolFunction() {
                @Override
                public int getInt(Record rec) {
                    return (int) current[0];
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return true;
                }

                @Override
                public CharSequence valueBOf(int key) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence valueOf(int key) {
                    throw new UnsupportedOperationException();
                }
            };
            case ColumnType.STRING -> new StrFunction() {
                @Override
                public CharSequence getStrA(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence getStrB(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int getStrLen(Record rec) {
                    return (int) current[0];
                }
            };
            case ColumnType.VARCHAR -> new VarcharFunction() {
                @Override
                public Utf8Sequence getVarcharA(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Utf8Sequence getVarcharB(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int getVarcharSize(Record rec) {
                    return (int) current[0];
                }
            };
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * The physical types an argument of a wide overload reaches its kernel in: a DECIMAL of each width, at its widest
     * precision with a scale of 0 and with another scale, or the declared type.
     */
    private static int[] widePhysicalTypes(FunctionFactoryDescriptor overload) {
        final int declared = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0));
        if (declared != ColumnType.DECIMAL) {
            return new int[]{declared};
        }
        return new int[]{
                ColumnType.getDecimalType(2, 0), ColumnType.getDecimalType(2, 1), ColumnType.getDecimalType(4, 2), ColumnType.getDecimalType(9, 3),
                ColumnType.getDecimalType(18, 0), ColumnType.getDecimalType(18, 9), ColumnType.getDecimalType(38, 5), ColumnType.getDecimalType(76, 0),
                ColumnType.getDecimalType(76, 20)
        };
    }

    /**
     * The constant scales avg(value, scale) takes over a value of {@code type}: its own, one more, one less and the most
     * the precision allows; -1 alone for the other overloads.
     */
    private static int[] wideScales(FunctionFactoryDescriptor overload, int type) {
        if (overload.getAggregateLowering() != AggregateLowering.Family.AVG_RESCALE) {
            return new int[]{-1};
        }
        final int scale = ColumnType.getDecimalScale(type);
        final int integerDigits = ColumnType.getDecimalPrecision(type) - scale;
        final int widest = Decimals.MAX_PRECISION - integerDigits;
        return IntStream.of(scale, Math.min(scale + 1, widest), Math.max(scale - 1, Math.max(0, 1 - integerDigits)), widest, 0)
                .filter(s -> integerDigits + s >= 1).distinct().toArray();
    }

    /**
     * The value classes of a wide type, each as the limbs of {@link #wideArgument}: NULL, zero, both signs, the extremes
     * of the precision and of the storage and one step inside them, and, for the wide types, a NULL in one limb.
     */
    private static long[][] wideSpecials(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> new long[][]{{Decimals.DECIMAL8_NULL}, {0}, {1}, {-1}, {99}, {-99}, {127}, {-127}, {55}};
            case ColumnType.DECIMAL16 -> new long[][]{{Decimals.DECIMAL16_NULL}, {0}, {1}, {-1}, {9_999}, {-9_999}, {32_767}, {-32_767}};
            case ColumnType.DECIMAL32 -> new long[][]{{Decimals.DECIMAL32_NULL}, {0}, {1}, {-1}, {999_999_999}, {-999_999_999},
                    {Integer.MAX_VALUE}, {Integer.MIN_VALUE + 1}};
            case ColumnType.DECIMAL64 -> new long[][]{{Decimals.DECIMAL64_NULL}, {0}, {1}, {-1}, {999_999_999_999_999_999L},
                    {-999_999_999_999_999_999L}, {Long.MAX_VALUE}, {Long.MIN_VALUE + 1}, {Long.MAX_VALUE - 1}};
            case ColumnType.DECIMAL128 -> new long[][]{{Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL}, {0, 0}, {0, 1}, {-1, -1},
                    limbs(BigInteger.TEN.pow(38).subtract(BigInteger.ONE), 2), limbs(BigInteger.TEN.pow(38).subtract(BigInteger.ONE).negate(), 2),
                    {Long.MAX_VALUE, -1}, {Long.MIN_VALUE, 1}, {0, -1}, {Long.MIN_VALUE, 2}};
            case ColumnType.DECIMAL256 -> new long[][]{{Long.MIN_VALUE, 0, 0, 0}, {0, 0, 0, 0}, {0, 0, 0, 1}, {-1, -1, -1, -1},
                    limbs(BigInteger.TEN.pow(76).subtract(BigInteger.ONE), 4), limbs(BigInteger.TEN.pow(76).subtract(BigInteger.ONE).negate(), 4),
                    {Long.MAX_VALUE, -1, -1, -1}, {Long.MIN_VALUE, 0, 0, 1}, {0, 1, 0, 0}, {Long.MIN_VALUE, 0, 0, 2}};
            case ColumnType.LONG256 -> new long[][]{{Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL}, {0, 0, 0, 0},
                    {1, 0, 0, 0}, {-1, -1, -1, -1}, {Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, 0}, {-1, 0, 0, Long.MIN_VALUE},
                    {0, 0, 0, Long.MAX_VALUE}};
            case ColumnType.UUID -> new long[][]{{Numbers.LONG_NULL, Numbers.LONG_NULL}, {0, 0}, {Numbers.LONG_NULL, 0}, {0, Numbers.LONG_NULL},
                    {1, -1}};
            case ColumnType.SYMBOL -> new long[][]{{SymbolTable.VALUE_IS_NULL}, {0}, {1}, {7}, {SymbolTable.VALUE_NOT_FOUND}};
            default -> new long[][]{{TableUtils.NULL_LEN}, {0}, {1}, {255}};
        };
    }

    /**
     * Each value class alone, three times and after another, every pair in both orders, and random sequences of the
     * classes and of random limbs, short and longer than a batch.
     */
    private static ObjList<long[][]> wideSequences(int type, Rnd rnd) {
        final long[][] specials = wideSpecials(type);
        final ObjList<long[][]> sequences = new ObjList<>();
        for (long[] a : specials) {
            sequences.add(new long[][]{a});
            sequences.add(new long[][]{a, a, a});
            for (long[] b : specials) {
                sequences.add(new long[][]{a, b});
            }
        }
        for (int length : new int[]{2, 7, 100, MAX_ROWS}) {
            for (int i = 0; i < 3; i++) {
                final long[][] values = new long[length][];
                for (int j = 0; j < length; j++) {
                    if (rnd.nextInt(4) == 0) {
                        final long[] value = new long[specials[0].length];
                        for (int k = 0; k < value.length; k++) {
                            value[k] = rnd.nextLong();
                        }
                        // a random value of up to 64 bits keeps within its type's storage
                        if (value.length == 1) {
                            value[0] = WideComparison.signExtend(value[0], ColumnType.isDecimal(type) ? ColumnType.sizeOf(type) : 2);
                        }
                        values[j] = value;
                    } else {
                        values[j] = specials[rnd.nextInt(specials.length)];
                    }
                }
                sequences.add(values);
            }
        }
        return sequences;
    }

    /**
     * The two's-complement limbs of {@code value}, from the highest.
     */
    private static long[] limbs(BigInteger value, int count) {
        final long[] limbs = new long[count];
        for (int i = 0; i < count; i++) {
            limbs[count - 1 - i] = value.shiftRight(64 * i).longValue();
        }
        return limbs;
    }

    /**
     * The values of each argument for the rows of a sequence: of the first argument, each value class alone and after
     * another, every pair in both orders, a run of each value, and random sequences over the classes, short and longer
     * than a batch; of a second argument, every class with every class of the first, every pair of its classes, and
     * random values over few distinct ones, so that rows tie.
     */
    private static ObjList<long[][][]> sequences(int[] types, Rnd rnd) {
        final long[][] specials = specials(types[0]);
        final boolean isPaired = types[1] != ColumnType.UNDEFINED;
        final long[][] keys = isPaired ? specials(types[1]) : new long[][]{{0}};
        final ObjList<long[][][]> sequences = new ObjList<>();
        for (long[] a : specials) {
            for (long[] k : keys) {
                sequences.add(new long[][][]{{a}, {k}});
                sequences.add(new long[][][]{{a, a, a}, {k, k, k}});
            }
            for (long[] b : specials) {
                sequences.add(new long[][][]{{a, b}, {keys[0], keys[keys.length - 1]}});
            }
        }
        if (isPaired) {
            for (long[] k : keys) {
                for (long[] l : keys) {
                    sequences.add(new long[][][]{{specials[rnd.nextInt(specials.length)], specials[rnd.nextInt(specials.length)]}, {k, l}});
                }
            }
        }
        for (int length : new int[]{2, 7, 100, MAX_ROWS}) {
            for (int i = 0; i < 3; i++) {
                final long[][][] values = new long[2][length][];
                final long[][] pool = {keys[rnd.nextInt(keys.length)], keys[rnd.nextInt(keys.length)], random(types[1], rnd)};
                for (int j = 0; j < length; j++) {
                    values[0][j] = rnd.nextInt(4) == 0 ? random(types[0], rnd) : specials[rnd.nextInt(specials.length)];
                    values[1][j] = rnd.nextInt(8) == 0 ? keys[rnd.nextInt(keys.length)] : pool[rnd.nextInt(pool.length)];
                }
                sequences.add(values);
            }
        }
        return sequences;
    }

    /**
     * A random value of {@code type}, its words random over the bits the type's values use.
     */
    private static long[] random(int type, Rnd rnd) {
        final long[] words = new long[words(type)];
        for (int i = 0; i < words.length; i++) {
            words[i] = rnd.nextLong() & mask(type);
        }
        return words;
    }

    /**
     * The 64-bit words of a value of {@code type}.
     */
    private static int words(int type) {
        return Math.max(1, ColumnType.sizeOf(type) / Long.BYTES);
    }

    private static long mask(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> 1;
            case ColumnType.BYTE, ColumnType.GEOBYTE -> 0x1F;
            case ColumnType.SHORT, ColumnType.CHAR, ColumnType.GEOSHORT -> 0x7FFF;
            case ColumnType.INT, ColumnType.IPv4, ColumnType.FLOAT, ColumnType.GEOINT -> 0x3FFFFFFFL;
            case ColumnType.SYMBOL -> 0xFFF;
            case ColumnType.GEOLONG -> (1L << 60) - 1;
            case ColumnType.UNDEFINED -> 0;
            default -> -1L;
        };
    }

    /**
     * Legacy's function of approx_percentile() or approx_median() and the kernel that replaces it, each with an
     * allocator of its own, which every sequence starts over, and native buffers for the values and the state records,
     * the address of a histogram each.
     */
    private static final class HistogramComparison implements AutoCloseable {
        private final long[][] current = {new long[1]};
        private final GroupByFunction function;
        private final AggregateKernel kernel;
        private final GroupByAllocator kernelAllocator;
        private final GroupByAllocator legacyAllocator;
        private final FlyweightPackedMapValue legacyValue;
        private final long output;
        private final long rows;
        private final long sources;
        private final long states;
        private final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private final long values;
        private long kernelStates;
        private long legacyStates;
        private int groupCount;

        HistogramComparison(FunctionFactoryDescriptor overload, int type, boolean hasPercentile, boolean hasPrecision, int precision,
                            double percentile) throws Exception {
            legacyAllocator = GroupByAllocatorFactory.createAllocator(configuration);
            kernelAllocator = GroupByAllocatorFactory.createAllocator(configuration);
            final ObjList<Function> args = new ObjList<>();
            final IntList positions = new IntList();
            args.add(argument(type, current, new int[1], 0));
            positions.add(0);
            if (hasPercentile) {
                args.add(DoubleConstant.newInstance(percentile));
                positions.add(1);
            }
            if (hasPrecision) {
                args.add(IntConstant.newInstance(precision));
                positions.add(2);
            }
            function = (GroupByFunction) overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
            function.initValueTypes(valueTypes);
            function.setAllocator(legacyAllocator);
            function.init(null, sqlExecutionContext);
            legacyValue = new FlyweightPackedMapValue(valueTypes);
            kernel = BatchAggregateCompiler.approxPercentile(type, DoubleConstant.newInstance(percentile), 1, precision, 0, kernelAllocator);
            Assert.assertEquals(Long.BYTES, kernel.stateSize());
            Assert.assertEquals(ColumnTypes.sizeInBytes(valueTypes), kernel.mapValueSize());
            values = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            states = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            sources = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            rows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            output = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public void close() {
            Misc.free(function);
            Misc.freeIfCloseable(kernel);
            freeGroups();
            Misc.free(legacyAllocator);
            Misc.free(kernelAllocator);
            Unsafe.free(values, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(states, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(sources, 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(rows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(output, 8, MemoryTag.NATIVE_DEFAULT);
        }

        /**
         * Rows of {@code values} join one of up to three groups at random, in batches of {@code batchSize}: each batch
         * starts the groups its rows create empty, then adds every row.
         */
        void assertKeyed(String name, long[] sequence, int batchSize, Rnd rnd) throws SqlException {
            final int groupCount = 1 + rnd.nextInt(3);
            startOver(groupCount);
            final int[] groups = new int[sequence.length];
            final boolean[] started = new boolean[groupCount];
            String legacyFailure = null;
            for (int i = 0; i < sequence.length; i++) {
                groups[i] = rnd.nextInt(groupCount);
            }
            for (int i = 0; i < sequence.length && legacyFailure == null; i++) {
                legacyValue.of(legacy(groups[i]));
                current[0][0] = sequence[i];
                try {
                    if (!started[groups[i]]) {
                        started[groups[i]] = true;
                        function.computeFirst(legacyValue, null, i);
                    } else {
                        function.computeNext(legacyValue, null, i);
                    }
                } catch (CairoException e) {
                    legacyFailure = e.getFlyweightMessage().toString();
                }
            }
            final boolean[] kernelStarted = new boolean[groupCount];
            String kernelFailure = null;
            for (int lo = 0; lo < sequence.length && kernelFailure == null; lo += batchSize) {
                final int count = Math.min(batchSize, sequence.length - lo);
                int firstCount = 0;
                for (int row = 0; row < count; row++) {
                    Unsafe.putLong(values + ((long) row << 3), sequence[lo + row]);
                    Unsafe.putLong(states + ((long) row << 3), state(groups[lo + row]));
                    if (!kernelStarted[groups[lo + row]]) {
                        kernelStarted[groups[lo + row]] = true;
                        Unsafe.putInt(rows + ((long) firstCount++ << 2), row);
                    }
                }
                kernel.first(states, 0, values, rows, firstCount);
                try {
                    kernel.next(states, 0, values, count);
                } catch (CairoException e) {
                    kernelFailure = e.getFlyweightMessage().toString();
                }
            }
            Assert.assertEquals(name + " keyed by " + batchSize + " fails", legacyFailure, kernelFailure);
            if (legacyFailure == null) {
                for (int group = 0; group < groupCount; group++) {
                    if (started[group]) {
                        assertResult(name + " keyed by " + batchSize + " group " + group, group);
                    }
                }
            }
        }

        void assertKeyless(String name, long[] sequence) throws SqlException {
            startOver(1);
            legacyValue.of(legacyStates);
            String legacyFailure = null;
            for (int i = 0; i < sequence.length && legacyFailure == null; i++) {
                current[0][0] = sequence[i];
                try {
                    if (i == 0) {
                        function.computeFirst(legacyValue, null, i);
                    } else {
                        function.computeNext(legacyValue, null, i);
                    }
                } catch (CairoException e) {
                    legacyFailure = e.getFlyweightMessage().toString();
                }
            }
            for (int i = 0; i < sequence.length; i++) {
                Unsafe.putLong(values + ((long) i << 3), sequence[i]);
            }
            Unsafe.putLong(states, kernelStates);
            Unsafe.putInt(rows, 0);
            kernel.first(states, 0, values, rows, 1);
            String kernelFailure = null;
            try {
                kernel.reduce(kernelStates, values, 0, sequence.length);
            } catch (CairoException e) {
                kernelFailure = e.getFlyweightMessage().toString();
            }
            Assert.assertEquals(name + " keyless fails", legacyFailure, kernelFailure);
            if (legacyFailure == null) {
                assertResult(name + " keyless", 0);
            }
        }

        /**
         * Two partial states of a split of {@code values}, the second merged into the first, when neither fails.
         */
        void assertMerged(String name, long[] sequence, Rnd rnd) throws SqlException {
            if (sequence.length < 2) {
                return;
            }
            final int split = 1 + rnd.nextInt(sequence.length - 1);
            startOver(2);
            try {
                for (int part = 0; part < 2; part++) {
                    final int lo = part == 0 ? 0 : split;
                    final int hi = part == 0 ? split : sequence.length;
                    legacyValue.of(legacy(part));
                    for (int i = lo; i < hi; i++) {
                        current[0][0] = sequence[i];
                        if (i == lo) {
                            function.computeFirst(legacyValue, null, i);
                        } else {
                            function.computeNext(legacyValue, null, i);
                        }
                        Unsafe.putLong(values + ((long) (i - lo) << 3), sequence[i]);
                    }
                    Unsafe.putLong(states, state(part));
                    Unsafe.putInt(rows, 0);
                    kernel.first(states, 0, values, rows, 1);
                    kernel.reduce(state(part), values, 0, hi - lo);
                }
            } catch (CairoException e) {
                // keyless covers the failure
                return;
            }
            final FlyweightPackedMapValue source = new FlyweightPackedMapValue(valueTypes);
            source.of(legacy(1));
            legacyValue.of(legacy(0));
            function.merge(legacyValue, source);
            Unsafe.putLong(states, state(0));
            Unsafe.putLong(sources, state(1));
            kernel.merge(states, sources, 0, 1);
            assertResult(name + " merged at " + split, 0);
        }

        private void assertResult(String name, int group) {
            Unsafe.putLong(states, state(group));
            kernel.finish(states, 0, 1, output);
            legacyValue.of(legacy(group));
            Assert.assertEquals(name, Double.doubleToRawLongBits(function.getDouble(legacyValue)), Unsafe.getLong(output));
        }

        private void freeGroups() {
            if (groupCount > 0) {
                Unsafe.free(legacyStates, 8L * groupCount, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(kernelStates, 8L * groupCount, MemoryTag.NATIVE_DEFAULT);
                groupCount = 0;
            }
        }

        private long legacy(int group) {
            return legacyStates + 8L * group;
        }

        /**
         * Frees the histograms of the previous sequence: the function forgets its pool, the allocators free their
         * chunks, and the kernel opens for a new execution.
         */
        private void startOver(int count) throws SqlException {
            function.clear();
            legacyAllocator.clear();
            kernelAllocator.clear();
            kernel.open(null, sqlExecutionContext);
            freeGroups();
            legacyStates = Unsafe.calloc(8L * count, MemoryTag.NATIVE_DEFAULT);
            kernelStates = Unsafe.calloc(8L * count, MemoryTag.NATIVE_DEFAULT);
            groupCount = count;
        }

        private long state(int group) {
            return kernelStates + 8L * group;
        }
    }

    /**
     * An array value of a test sequence: its shape and its elements in row-major order.
     */
    private record ArrayValue(int[] shape, double[] elements) {
    }

    /**
     * A legacy function of an ordered family over values of variable size and the kernel that replaces it, with native
     * buffers for the entries of the values, the keys, the rows' tokens, the input table, the state records and the
     * lists the kernel reads. A row of a sequence is its value, a STRING or a VARCHAR as a {@link String}, an
     * {@link ArrayValue}, or null, and the bits of its key, a {@link Long}, for arg_max() and arg_min().
     */
    private static final class VariableSizeComparison implements AutoCloseable {
        private final ColumnBuffer actual;
        private final DirectArray array = new DirectArray();
        private final Object[] current = new Object[1];
        private final long demandedEntries;
        private final long demandedRows;
        private final long descendingTokens;
        private final long entries;
        private final int entryShift;
        private final ColumnBuffer expected;
        private final GroupByFunction function;
        // the rows of the sequence whose value legacy's function read
        private final boolean[] isRead = new boolean[MAX_ROWS];
        private final AggregateKernel kernel;
        private final GroupByAllocator kernelAllocator;
        private final long[][] keyCurrent = new long[2][1];
        private final int keyType;
        private final long keys;
        private final GroupByAllocator legacyAllocator;
        private final int legacySize;
        private final FlyweightPackedMapValue legacyValue;
        private final long rows;
        private final long sources;
        private final long states;
        private final long table;
        private final long tokens;
        private final Function valueFunction;
        private final int valueType;
        private final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private final ColumnBuffer values;
        private int currentRow = -1;
        private int groupCount;
        private long kernelStates;
        private long legacyStates;

        VariableSizeComparison(FunctionFactoryDescriptor overload, int valueType) throws SqlException {
            this.valueType = valueType;
            final AggregateLowering.Family family = overload.getAggregateLowering();
            this.keyType = overload.getSigArgCount() > 1 ? FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(1)) : ColumnType.UNDEFINED;
            legacyAllocator = GroupByAllocatorFactory.createAllocator(configuration);
            kernelAllocator = GroupByAllocatorFactory.createAllocator(configuration);
            valueFunction = valueFunction();
            final ObjList<Function> args = new ObjList<>();
            final IntList positions = new IntList();
            args.add(valueFunction);
            positions.add(0);
            if (keyType != ColumnType.UNDEFINED) {
                args.add(argument(keyType, keyCurrent, new int[2], 1));
                positions.add(1);
            }
            function = (GroupByFunction) overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
            function.initValueTypes(valueTypes);
            function.setAllocator(legacyAllocator);
            legacySize = (int) ColumnTypes.sizeInBytes(valueTypes);
            legacyValue = new FlyweightPackedMapValue(valueTypes);
            kernel = BatchAggregateCompiler.ordered(family, valueType, keyType, kernelAllocator);
            Assert.assertEquals(overload.getFactory().getSignature(), legacySize, kernel.mapValueSize());
            Assert.assertTrue(kernel.isStartedEmpty());
            entryShift = ColumnType.isArray(valueType) ? 5 : 4;
            values = new ColumnBuffer(valueType, null, MAX_ROWS);
            expected = new ColumnBuffer(valueType, null, 1);
            actual = new ColumnBuffer(valueType, null, 1);
            entries = Unsafe.malloc((long) MAX_ROWS << entryShift, MemoryTag.NATIVE_DEFAULT);
            demandedEntries = Unsafe.malloc((long) MAX_ROWS << entryShift, MemoryTag.NATIVE_DEFAULT);
            keys = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            tokens = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            descendingTokens = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < MAX_ROWS; i++) {
                Unsafe.putLong(tokens + 8L * i, i);
                Unsafe.putLong(descendingTokens + 8L * i, MAX_ROWS - i);
            }
            table = Unsafe.malloc(3 * 8L, MemoryTag.NATIVE_DEFAULT);
            states = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            sources = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            rows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            demandedRows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public void close() {
            Misc.free(function);
            freeGroups();
            Misc.free(legacyAllocator);
            Misc.free(kernelAllocator);
            Misc.free(array);
            Misc.free(values);
            Misc.free(expected);
            Misc.free(actual);
            Unsafe.free(entries, (long) MAX_ROWS << entryShift, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(demandedEntries, (long) MAX_ROWS << entryShift, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(descendingTokens, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(keys, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(tokens, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(table, 3 * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(states, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(sources, 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(rows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(demandedRows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
        }

        void assertEmpty(String name) {
            startOver(1);
            legacyValue.of(legacy(0));
            function.setNull(legacyValue);
            kernel.empty(state(0));
            assertResult(name + " empty", 0, 0);
        }

        /**
         * Rows of {@code sequence} join one of up to three groups at random, in batches of {@code batchSize}: each batch
         * starts the groups its rows create empty, then adds every row, or, {@code isDemanded}, lists by the demand pass
         * the rows whose value it reads, which are the rows legacy's function reads, and writes their values. The rows'
         * tokens, legacy's row ids, ascend, or descend when {@code isDescending}.
         */
        void assertKeyed(String name, Object[][] sequence, int batchSize, Rnd rnd, boolean isDemanded, boolean isDescending) {
            final int count = 1 + rnd.nextInt(3);
            startOver(count);
            final int[] groups = new int[sequence.length];
            for (int i = 0; i < sequence.length; i++) {
                groups[i] = rnd.nextInt(count);
            }
            final boolean[] isStarted = new boolean[count];
            for (int i = 0; i < sequence.length; i++) {
                updateLegacy(sequence, i, isDescending ? MAX_ROWS - i : i, groups[i], !isStarted[groups[i]]);
                isStarted[groups[i]] = true;
            }
            fill(sequence);
            final boolean[] isKernelStarted = new boolean[count];
            final String mode = name + (isDemanded ? " demanded" : " keyed") + (isDescending ? " backward" : "") + " by " + batchSize;
            for (int lo = 0; lo < sequence.length; lo += batchSize) {
                final int batchCount = Math.min(batchSize, sequence.length - lo);
                int firstCount = 0;
                for (int row = 0; row < batchCount; row++) {
                    final int group = groups[lo + row];
                    Unsafe.putLong(states + ((long) row << 3), state(group));
                    if (!isKernelStarted[group]) {
                        isKernelStarted[group] = true;
                        Unsafe.putInt(rows + ((long) firstCount++ << 2), row);
                    }
                }
                final long inputs = inputs(lo, isDescending);
                if (isDemanded) {
                    final int demanded = kernel.demand(states, 0, inputs, rows, firstCount, batchCount, demandedRows);
                    final StringBuilder kernelRows = new StringBuilder();
                    for (int i = 0; i < demanded; i++) {
                        final int row = Unsafe.getInt(demandedRows + ((long) i << 2));
                        kernelRows.append(lo + row).append(' ');
                        Vect.memcpy(demandedEntries + ((long) i << entryShift), entries + ((long) (lo + row) << entryShift), 1L << entryShift);
                    }
                    final StringBuilder legacyRows = new StringBuilder();
                    for (int row = lo; row < lo + batchCount; row++) {
                        if (isRead[row]) {
                            legacyRows.append(row).append(' ');
                        }
                    }
                    Assert.assertEquals(mode + " reads", legacyRows.toString(), kernelRows.toString());
                    kernel.apply(states, 0, demandedEntries, demandedRows, demanded);
                } else {
                    kernel.first(states, 0, inputs, rows, firstCount);
                    kernel.next(states, 0, inputs, batchCount);
                }
            }
            for (int group = 0; group < count; group++) {
                if (isStarted[group]) {
                    assertResult(mode + " group " + group, group, group);
                }
            }
        }

        void assertKeyless(String name, Object[][] sequence) {
            startOver(1);
            for (int i = 0; i < sequence.length; i++) {
                updateLegacy(sequence, i, i, 0, i == 0);
            }
            fill(sequence);
            reduce(0, 0, sequence.length);
            assertResult(name + " keyless", 0, 0);
        }

        /**
         * Two partial states of a split of {@code sequence}, merged one into the other in either order, against
         * legacy's state of all the rows: legacy's arg_max() and arg_min() keep the destination's key of a tie, which
         * the kernel breaks by the earlier row, see decision D5.
         */
        void assertMerged(String name, Object[][] sequence, Rnd rnd) {
            if (sequence.length < 2) {
                return;
            }
            final int split = 1 + rnd.nextInt(sequence.length - 1);
            for (int order = 0; order < 2; order++) {
                startOver(3);
                for (int i = 0; i < sequence.length; i++) {
                    updateLegacy(sequence, i, i, 0, i == 0);
                }
                fill(sequence);
                reduce(1, 0, split);
                reduce(2, split, sequence.length);
                final int destination = order == 0 ? 1 : 2;
                Unsafe.putLong(states, state(destination));
                Unsafe.putLong(sources, state(3 - destination));
                kernel.merge(states, sources, 0, 1);
                assertResult(name + " merged at " + split + (order == 0 ? "" : " in reverse"), destination, 0);
            }
        }

        /**
         * The sequences of the comparison: each pair of value classes, each value class at each key class, and random
         * sequences of up to {@link #MAX_ROWS} rows whose keys tie often.
         */
        ObjList<Object[][]> sequences(Rnd rnd) {
            final ObjList<Object> classes = valueClasses();
            final long[] keyClasses = keyType != ColumnType.UNDEFINED ? bits(keyType) : new long[]{0};
            final ObjList<Object[][]> sequences = new ObjList<>();
            for (int i = 0, n = classes.size(); i < n; i++) {
                for (long key : keyClasses) {
                    sequences.add(new Object[][]{{classes.getQuick(i), key}});
                }
                for (int j = 0; j < n; j++) {
                    sequences.add(new Object[][]{{classes.getQuick(i), keyClasses[rnd.nextInt(keyClasses.length)]},
                            {classes.getQuick(j), keyClasses[rnd.nextInt(keyClasses.length)]}});
                }
            }
            for (int s = 0; s < 6; s++) {
                final Object[][] sequence = new Object[1 + rnd.nextInt(MAX_ROWS)][];
                for (int i = 0; i < sequence.length; i++) {
                    final Object value = rnd.nextInt(3) == 0 ? classes.getQuick(rnd.nextInt(classes.size())) : randomValue(rnd);
                    // a key of three values or NULL, or of any class
                    final long key = keyType == ColumnType.UNDEFINED ? 0 : rnd.nextBoolean() ? keyClasses[rnd.nextInt(keyClasses.length)]
                            : rnd.nextInt(4) == 0 ? keyClasses[0] : tieKey(rnd.nextInt(3));
                    sequence[i] = new Object[]{value, key};
                }
                sequences.add(sequence);
            }
            return sequences;
        }

        private ArrayView arrayOf(ArrayValue value) {
            if (value == null) {
                array.ofNull();
                return array;
            }
            array.setType(valueType);
            for (int i = 0; i < value.shape().length; i++) {
                array.setDimLen(i, value.shape()[i]);
            }
            array.applyShape();
            final MemoryA memory = array.startMemoryA();
            for (double element : value.elements()) {
                memory.putDouble(element);
            }
            return array;
        }

        private void assertResult(String name, int group, int legacyGroup) {
            legacyValue.of(legacy(legacyGroup));
            expected.clear();
            expected.append(function, legacyValue);
            actual.clear();
            Unsafe.putLong(states, state(group));
            kernel.finish(states, 0, 1, actual);
            final ColumnView legacyView = new ColumnView();
            final ColumnView kernelView = new ColumnView();
            expected.publish(legacyView, null);
            actual.publish(kernelView, null);
            Assert.assertEquals(name + " aux size", legacyView.getAuxSize(), kernelView.getAuxSize());
            Assert.assertEquals(name + " data size", legacyView.getDataSize(), kernelView.getDataSize());
            for (int i = 0; i < legacyView.getAuxSize(); i++) {
                Assert.assertEquals(name + " aux byte " + i, Unsafe.getByte(legacyView.getAuxAddress() + i), Unsafe.getByte(kernelView.getAuxAddress() + i));
            }
            for (int i = 0; i < legacyView.getDataSize(); i++) {
                Assert.assertEquals(name + " data byte " + i, Unsafe.getByte(legacyView.getDataAddress() + i), Unsafe.getByte(kernelView.getDataAddress() + i));
            }
        }

        /**
         * Writes the entries of the values and the keys of {@code sequence} for the kernel.
         */
        private void fill(Object[][] sequence) {
            values.clear();
            currentRow = -1;
            for (int i = 0; i < sequence.length; i++) {
                current[0] = sequence[i][0];
                values.append(valueFunction, null);
                if (keyType == ColumnType.INT) {
                    Unsafe.putInt(keys + ((long) i << 2), (int) (long) (Long) sequence[i][1]);
                } else {
                    Unsafe.putLong(keys + ((long) i << 3), (Long) sequence[i][1]);
                }
            }
            BatchTestHooks.putEntries(values, sequence.length, entries);
        }

        private void freeGroups() {
            if (groupCount > 0) {
                Unsafe.free(legacyStates, (long) legacySize * groupCount, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(kernelStates, (long) kernel.stateSize() * groupCount, MemoryTag.NATIVE_DEFAULT);
                groupCount = 0;
            }
        }

        /**
         * The input table of the kernel from row {@code rowLo} of the sequence on, whose tokens descend when
         * {@code isDescending}.
         */
        private long inputs(int rowLo, boolean isDescending) {
            final long rowTokens = (isDescending ? descendingTokens : tokens) + 8L * rowLo;
            Unsafe.putLong(table, entries + ((long) rowLo << entryShift));
            if (keyType != ColumnType.UNDEFINED) {
                Unsafe.putLong(table + 8, keys + ((long) rowLo << (keyType == ColumnType.INT ? 2 : 3)));
                Unsafe.putLong(table + 16, rowTokens);
            } else {
                Unsafe.putLong(table + 8, rowTokens);
            }
            return table;
        }

        private long legacy(int group) {
            return legacyStates + (long) legacySize * group;
        }

        private Object randomValue(Rnd rnd) {
            if (ColumnType.isArray(valueType)) {
                final int[] shape = new int[ColumnType.decodeArrayDimensionality(valueType)];
                int cardinality = 1;
                for (int i = 0; i < shape.length; i++) {
                    shape[i] = 1 + rnd.nextInt(3);
                    cardinality *= shape[i];
                }
                final double[] elements = new double[cardinality];
                for (int i = 0; i < cardinality; i++) {
                    elements[i] = rnd.nextInt(5) == 0 ? Double.NaN : rnd.nextDouble() * 100 - 50;
                }
                return new ArrayValue(shape, elements);
            }
            final StringBuilder value = new StringBuilder();
            for (int i = 0, n = rnd.nextInt(40); i < n; i++) {
                value.append(rnd.nextInt(10) == 0 ? 'ü' : (char) ('a' + rnd.nextInt(26)));
            }
            return value.toString();
        }

        /**
         * Adds the rows {@code [lo, hi)} to the kernel's group {@code group}, which starts empty.
         */
        private void reduce(int group, int lo, int hi) {
            Unsafe.putLong(states, state(group));
            Unsafe.putInt(rows, 0);
            kernel.first(states, 0, inputs(lo, false), rows, 1);
            kernel.reduce(state(group), inputs(lo, false), 0, hi - lo);
        }

        private void startOver(int count) {
            function.clear();
            legacyAllocator.clear();
            kernelAllocator.clear();
            freeGroups();
            legacyStates = Unsafe.calloc((long) legacySize * count, MemoryTag.NATIVE_DEFAULT);
            kernelStates = Unsafe.calloc((long) kernel.stateSize() * count, MemoryTag.NATIVE_DEFAULT);
            groupCount = count;
            Arrays.fill(isRead, false);
        }

        private long state(int group) {
            return kernelStates + (long) kernel.stateSize() * group;
        }

        /**
         * The bits of the key of rank {@code rank} of three keys that tie often.
         */
        private long tieKey(int rank) {
            return keyType == ColumnType.DOUBLE ? Double.doubleToRawLongBits(rank * 0.5) : rank;
        }

        /**
         * Gives the row {@code row} of {@code sequence}, of row id {@code rowId}, to legacy's function, in group
         * {@code group}, which it starts when {@code isFirst}.
         */
        private void updateLegacy(Object[][] sequence, int row, long rowId, int group, boolean isFirst) {
            current[0] = sequence[row][0];
            keyCurrent[1][0] = (Long) sequence[row][1];
            currentRow = row;
            legacyValue.of(legacy(group));
            if (isFirst) {
                function.computeFirst(legacyValue, null, rowId);
            } else {
                function.computeNext(legacyValue, null, rowId);
            }
            currentRow = -1;
        }

        /**
         * The classes of the values: NULL, empty, ASCII, non-ASCII, a 4-byte UTF-8 character, a value past the inline
         * part of a VARCHAR and a long one; NULL, empty arrays and arrays of the special values of DOUBLE.
         */
        private ObjList<Object> valueClasses() {
            final ObjList<Object> classes = new ObjList<>();
            classes.add(null);
            if (!ColumnType.isArray(valueType)) {
                for (String value : new String[]{"", "a", "Bc", "ünï", "𝄞", "a value past the inline part", "é".repeat(700)}) {
                    classes.add(value);
                }
                return classes;
            }
            final int dimensions = ColumnType.decodeArrayDimensionality(valueType);
            final int[] empty = new int[dimensions];
            classes.add(new ArrayValue(empty, new double[0]));
            final int[] one = new int[dimensions];
            Arrays.fill(one, 1);
            classes.add(new ArrayValue(one, new double[]{Double.NaN}));
            classes.add(new ArrayValue(one, new double[]{-0.0}));
            final int[] four = one.clone();
            four[dimensions - 1] = 4;
            classes.add(new ArrayValue(four, new double[]{Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.MIN_VALUE, Double.MAX_VALUE}));
            return classes;
        }

        private Function valueFunction() {
            return switch (ColumnType.tagOf(valueType)) {
                case ColumnType.STRING -> new StrFunction() {
                    @Override
                    public CharSequence getStrA(Record rec) {
                        markRead();
                        return (String) current[0];
                    }

                    @Override
                    public CharSequence getStrB(Record rec) {
                        return getStrA(rec);
                    }
                };
                case ColumnType.VARCHAR -> new VarcharFunction() {
                    @Override
                    public Utf8Sequence getVarcharA(Record rec) {
                        markRead();
                        return current[0] == null ? null : new Utf8String((String) current[0]);
                    }

                    @Override
                    public Utf8Sequence getVarcharB(Record rec) {
                        return getVarcharA(rec);
                    }
                };
                default -> new ArrayFunction() {
                    {
                        type = valueType;
                    }

                    @Override
                    public ArrayView getArray(Record rec) {
                        markRead();
                        return arrayOf((ArrayValue) current[0]);
                    }
                };
            };
        }

        private void markRead() {
            if (currentRow >= 0) {
                isRead[currentRow] = true;
            }
        }
    }

    /**
     * A legacy function and the kernel that replaces it over the physical types of its arguments, with native buffers
     * for the values, the rows' tokens, the input table, the state records and the lists the kernel reads.
     */
    private static final class Comparison implements AutoCloseable {
        // the bytes of the widest value
        private static final long VALUE_BYTES = 32;
        // the map value of legacy's function, which differs from valueTypes where a model stands in for it
        final ArrayColumnTypes legacyTypes = new ArrayColumnTypes();
        private final int argumentCount;
        private final long[][] current = new long[2][];
        private final long demandedRows;
        private final long demandedValues;
        private final GroupByFunction function;
        private final AggregateKernel kernel;
        private final FlyweightPackedMapValue legacyValue;
        private final int legacySize;
        private final long output;
        // the times legacy's function read each argument
        private final int[] reads = new int[2];
        private final long rows;
        private final long scratch;
        private final int size;
        private final long sources;
        private final long states;
        private final long table;
        private final long tokens;
        private final int[] types;
        private final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private final long values;
        private final long[] widths = new long[2];
        private long legacyStates;
        private int groupCount;
        private long kernelStates;

        Comparison(FunctionFactoryDescriptor overload, int[] types, AggregateKernel kernel) throws Exception {
            this.types = types;
            this.kernel = kernel;
            argumentCount = overload.getSigArgCount();
            Assert.assertEquals(argumentCount, kernel.argumentCount());
            final ObjList<Function> args = new ObjList<>();
            final IntList positions = new IntList();
            for (int i = 0; i < argumentCount; i++) {
                Assert.assertEquals(ColumnType.tagOf(types[i]), ColumnType.tagOf(kernel.argumentType(i)));
                args.add(argument(types[i], current, reads, i));
                positions.add(i);
                widths[i] = ColumnType.sizeOf(types[i]);
            }
            final GroupByFunction legacy = (GroupByFunction) overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
            legacy.initValueTypes(legacyTypes);
            function = isIntegerSum(overload.getAggregateLowering(), types[0]) ? new IntegerSumModel(args.getQuick(0)) : legacy;
            function.initValueTypes(valueTypes);
            legacyValue = new FlyweightPackedMapValue(valueTypes);
            legacySize = (int) ColumnTypes.sizeInBytes(valueTypes);
            size = Math.max(kernel.stateSize(), 1);
            values = Unsafe.malloc(2 * MAX_ROWS * VALUE_BYTES, MemoryTag.NATIVE_DEFAULT);
            tokens = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            table = Unsafe.malloc(3 * 8L, MemoryTag.NATIVE_DEFAULT);
            states = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            sources = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            rows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            output = Unsafe.malloc(VALUE_BYTES, MemoryTag.NATIVE_DEFAULT);
            scratch = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            demandedRows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            demandedValues = Unsafe.malloc(MAX_ROWS * VALUE_BYTES, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public void close() {
            Misc.free(function);
            freeGroups();
            Unsafe.free(values, 2 * MAX_ROWS * VALUE_BYTES, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(tokens, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(table, 3 * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(states, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(sources, 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(rows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(output, VALUE_BYTES, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(scratch, size, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(demandedRows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(demandedValues, MAX_ROWS * VALUE_BYTES, MemoryTag.NATIVE_DEFAULT);
        }

        void assertEmpty(String name) {
            allocateGroups(1);
            legacyValue.of(legacyStates);
            function.setEmpty(legacyValue);
            kernel.empty(kernelStates);
            assertResult(name + " empty", 0);
        }

        /**
         * Rows of {@code values} join one of up to three groups at random, in batches of {@code batchSize}: each batch
         * starts the groups its rows create, then adds every row, the rows that started a group into a scratch record.
         * A kernel with a demand pass also updates the batches by it: it lists the rows legacy's function reads the
         * value of, and writes their values alone.
         */
        void assertKeyed(String name, long[][][] sequence, int batchSize, Rnd rnd) {
            final int length = sequence[0].length;
            final int groupCount = 1 + rnd.nextInt(3);
            allocateGroups(groupCount);
            final int[] groups = new int[length];
            final boolean[] started = new boolean[groupCount];
            final boolean[] isRead = new boolean[length];
            for (int i = 0; i < length; i++) {
                groups[i] = rnd.nextInt(groupCount);
                legacyValue.of(legacy(groups[i]));
                setCurrent(sequence, i);
                final int read = reads[0];
                if (!started[groups[i]]) {
                    function.computeFirst(legacyValue, null, i);
                    started[groups[i]] = true;
                } else {
                    function.computeNext(legacyValue, null, i);
                }
                isRead[i] = reads[0] > read;
            }
            if (kernel.hasDemandPass()) {
                assertDemandPass(name + " by demand", sequence, batchSize, groups, isRead);
                Vect.memset(kernelStates, (long) size * groupCount, 0);
            }
            final boolean[] kernelStarted = new boolean[groupCount];
            for (int lo = 0; lo < length; lo += batchSize) {
                final int count = Math.min(batchSize, length - lo);
                int firstCount = 0;
                for (int row = 0; row < count; row++) {
                    write(row, sequence, lo + row);
                    Unsafe.putLong(states + ((long) row << 3), state(groups[lo + row]));
                    if (!kernelStarted[groups[lo + row]]) {
                        kernelStarted[groups[lo + row]] = true;
                        Unsafe.putInt(rows + ((long) firstCount++ << 2), row);
                    }
                }
                kernel.first(states, 0, inputs(0), rows, firstCount);
                for (int i = 0; i < firstCount; i++) {
                    Unsafe.putLong(states + ((long) Unsafe.getInt(rows + ((long) i << 2)) << 3), scratch);
                }
                kernel.next(states, 0, inputs(0), count);
            }
            for (int group = 0; group < groupCount; group++) {
                if (started[group]) {
                    assertState(name + " keyed by " + batchSize + " group " + group, legacy(group), group);
                }
            }
        }

        /**
         * One group of every row, row by row: the kernel decides that it reads a row's value of its first argument at
         * exactly the rows legacy's function reads it, then updates by that row; then in one reduction.
         */
        void assertKeyless(String name, long[][][] sequence) {
            final int length = sequence[0].length;
            allocateGroups(1);
            legacyValue.of(legacyStates);
            for (int i = 0; i < length; i++) {
                setCurrent(sequence, i);
                write(i, sequence, i);
                final int read = reads[0];
                if (i == 0) {
                    function.computeFirst(legacyValue, null, i);
                } else {
                    function.computeNext(legacyValue, null, i);
                }
                if (argumentCount > 0) {
                    Assert.assertEquals(name + " reads row " + i, reads[0] > read, kernel.isDemanded(i == 0 ? 0 : kernelStates, inputs(0), i));
                }
                if (i == 0) {
                    Unsafe.putLong(states, kernelStates);
                    Unsafe.putInt(rows, 0);
                    kernel.first(states, 0, inputs(0), rows, 1);
                } else {
                    kernel.reduce(kernelStates, inputs(0), i, i + 1);
                }
            }
            assertState(name + " keyless row by row", legacyStates, 0);
            Unsafe.putLong(states, kernelStates);
            Unsafe.putInt(rows, 0);
            kernel.first(states, 0, inputs(0), rows, 1);
            kernel.reduce(kernelStates, inputs(0), 1, length);
            assertState(name + " keyless", legacyStates, 0);
        }

        /**
         * Two partial states of a split of {@code values}, the second merged into the first; of a kernel that merges
         * by token also the first into the second, which gives the result of all rows as well.
         */
        void assertMerged(String name, long[][][] sequence, Rnd rnd) {
            final int length = sequence[0].length;
            if (length < 2) {
                return;
            }
            final int split = 1 + rnd.nextInt(length - 1);
            allocateGroups(4);
            for (int part = 0; part < 2; part++) {
                final int lo = part == 0 ? 0 : split;
                final int hi = part == 0 ? split : length;
                for (int copy = 0; copy < 4; copy += 2) {
                    legacyValue.of(legacy(part + copy));
                    for (int i = lo; i < hi; i++) {
                        setCurrent(sequence, i);
                        if (i == lo) {
                            function.computeFirst(legacyValue, null, i);
                        } else {
                            function.computeNext(legacyValue, null, i);
                        }
                    }
                }
                for (int i = lo; i < hi; i++) {
                    write(i - lo, sequence, i);
                }
                for (int copy = 0; copy < 4; copy += 2) {
                    Unsafe.putLong(states, state(part + copy));
                    Unsafe.putInt(rows, 0);
                    kernel.first(states, 0, inputs(0), rows, 1);
                    kernel.reduce(state(part + copy), inputs(0), 1, hi - lo);
                }
            }
            final FlyweightPackedMapValue source = new FlyweightPackedMapValue(valueTypes);
            source.of(legacy(1));
            legacyValue.of(legacy(0));
            function.merge(legacyValue, source);
            Unsafe.putLong(states, state(0));
            Unsafe.putLong(sources, state(1));
            kernel.merge(states, sources, 0, 1);
            assertState(name + " merged at " + split, legacy(0), 0);
            if (kernel.readsOrder()) {
                // the earlier rows' state merges into the later rows' to the result of all rows, which the first merge
                // computed, whatever legacy's function keeps of rows that tie
                Unsafe.putLong(states, state(3));
                Unsafe.putLong(sources, state(2));
                kernel.merge(states, sources, 0, 1);
                assertResult(name + " merged in reverse at " + split, legacy(0), 3);
            }
        }

        private void allocateGroups(int count) {
            freeGroups();
            legacyStates = Unsafe.calloc((long) size * count, MemoryTag.NATIVE_DEFAULT);
            kernelStates = Unsafe.calloc((long) size * count, MemoryTag.NATIVE_DEFAULT);
            groupCount = count;
        }

        /**
         * The groups of {@code groups} by the demand pass, in batches of {@code batchSize}: the rows the pass lists are
         * the rows {@code isRead} marks, and the states of the values written equal legacy's.
         */
        private void assertDemandPass(String name, long[][][] sequence, int batchSize, int[] groups, boolean[] isRead) {
            final int length = sequence[0].length;
            final boolean[] kernelStarted = new boolean[groupCount];
            for (int lo = 0; lo < length; lo += batchSize) {
                final int count = Math.min(batchSize, length - lo);
                int firstCount = 0;
                for (int row = 0; row < count; row++) {
                    write(row, sequence, lo + row);
                    Unsafe.putLong(states + ((long) row << 3), state(groups[lo + row]));
                    if (!kernelStarted[groups[lo + row]]) {
                        kernelStarted[groups[lo + row]] = true;
                        Unsafe.putInt(rows + ((long) firstCount++ << 2), row);
                    }
                }
                final int demanded = kernel.demand(states, 0, inputs(0), rows, firstCount, count, demandedRows);
                int listed = 0;
                for (int row = 0; row < count; row++) {
                    if (isRead[lo + row]) {
                        Assert.assertTrue(name + " lists row " + (lo + row), listed < demanded);
                        Assert.assertEquals(name + " lists row " + (lo + row), row, Unsafe.getInt(demandedRows + ((long) listed << 2)));
                        // the value of the listed row, dense in the order of the list
                        put(demandedValues + listed * widths[0], (int) widths[0], sequence[0][lo + row]);
                        listed++;
                    }
                }
                Assert.assertEquals(name + " rows listed", listed, demanded);
                kernel.apply(states, 0, demandedValues, demandedRows, demanded);
            }
            for (int group = 0; group < groupCount; group++) {
                if (kernelStarted[group]) {
                    assertState(name + " by " + batchSize + " group " + group, legacy(group), group);
                }
            }
        }

        /**
         * Asserts that the result of the kernel's state of {@code group} equals the result of legacy's map value at
         * {@code legacyState}.
         */
        private void assertResult(String name, long legacyState, int group) {
            Unsafe.putLong(states, state(group));
            kernel.finish(states, 0, 1, output);
            legacyValue.of(legacyState);
            final long[] expected = switch (ColumnType.tagOf(kernel.resultType())) {
                case ColumnType.LONG -> new long[]{function.getLong(legacyValue)};
                case ColumnType.DATE -> new long[]{function.getDate(legacyValue)};
                case ColumnType.TIMESTAMP -> new long[]{function.getTimestamp(legacyValue)};
                case ColumnType.DOUBLE -> new long[]{Double.doubleToRawLongBits(function.getDouble(legacyValue))};
                case ColumnType.FLOAT -> new long[]{Float.floatToRawIntBits(function.getFloat(legacyValue))};
                case ColumnType.INT, ColumnType.SYMBOL -> new long[]{function.getInt(legacyValue)};
                case ColumnType.IPv4 -> new long[]{function.getIPv4(legacyValue)};
                case ColumnType.SHORT -> new long[]{function.getShort(legacyValue)};
                case ColumnType.BYTE -> new long[]{function.getByte(legacyValue)};
                case ColumnType.CHAR -> new long[]{function.getChar(legacyValue)};
                case ColumnType.BOOLEAN -> new long[]{function.getBool(legacyValue) ? 1 : 0};
                case ColumnType.GEOBYTE -> new long[]{function.getGeoByte(legacyValue)};
                case ColumnType.GEOSHORT -> new long[]{function.getGeoShort(legacyValue)};
                case ColumnType.GEOINT -> new long[]{function.getGeoInt(legacyValue)};
                case ColumnType.GEOLONG -> new long[]{function.getGeoLong(legacyValue)};
                case ColumnType.DECIMAL8 -> new long[]{function.getDecimal8(legacyValue)};
                case ColumnType.DECIMAL16 -> new long[]{function.getDecimal16(legacyValue)};
                case ColumnType.DECIMAL32 -> new long[]{function.getDecimal32(legacyValue)};
                case ColumnType.DECIMAL64 -> new long[]{function.getDecimal64(legacyValue)};
                case ColumnType.DECIMAL128 -> {
                    final Decimal128 value = new Decimal128();
                    function.getDecimal128(legacyValue, value);
                    yield new long[]{value.getHigh(), value.getLow()};
                }
                case ColumnType.DECIMAL256 -> {
                    final Decimal256 value = new Decimal256();
                    function.getDecimal256(legacyValue, value);
                    yield new long[]{value.getHh(), value.getHl(), value.getLh(), value.getLl()};
                }
                case ColumnType.UUID -> new long[]{function.getLong128Lo(legacyValue), function.getLong128Hi(legacyValue)};
                case ColumnType.LONG256 -> {
                    final Long256 value = function.getLong256A(legacyValue);
                    yield new long[]{value.getLong0(), value.getLong1(), value.getLong2(), value.getLong3()};
                }
                default -> throw new AssertionError(ColumnType.nameOf(kernel.resultType()));
            };
            final long[] actual = new long[expected.length];
            if (expected.length > 1) {
                for (int i = 0; i < actual.length; i++) {
                    actual[i] = Unsafe.getLong(output + (long) i * Long.BYTES);
                }
            } else {
                actual[0] = switch (ColumnType.sizeOf(kernel.resultType())) {
                    case 8 -> Unsafe.getLong(output);
                    case 4 -> Unsafe.getInt(output);
                    case 2 -> ColumnType.tagOf(kernel.resultType()) == ColumnType.CHAR ? Unsafe.getChar(output) : Unsafe.getShort(output);
                    default -> Unsafe.getByte(output);
                };
            }
            Assert.assertArrayEquals(name, expected, actual);
            Assert.assertEquals(name, ColumnType.tagOf(function.getType()), ColumnType.tagOf(kernel.resultType()));
        }

        private void assertResult(String name, int group) {
            assertResult(name, legacy(group), group);
        }

        /**
         * Asserts that the kernel's state of {@code group} holds the bytes of legacy's map value at
         * {@code legacyState}, and its result.
         */
        private void assertState(String name, long legacyState, int group) {
            for (int i = 0; i < legacySize; i++) {
                Assert.assertEquals(name + " state byte " + i, Unsafe.getByte(legacyState + i), Unsafe.getByte(state(group) + i));
            }
            assertResult(name, legacyState, group);
        }

        private void freeGroups() {
            if (groupCount > 0) {
                Unsafe.free(legacyStates, (long) size * groupCount, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(kernelStates, (long) size * groupCount, MemoryTag.NATIVE_DEFAULT);
                groupCount = 0;
            }
        }

        /**
         * The inputs of the rows from {@code rowLo} on as the kernel reads them: the values of its only argument, or
         * its input table.
         */
        private long inputs(int rowLo) {
            if (kernel.argumentCount() <= 1 && !kernel.readsOrder()) {
                return values + rowLo * widths[0];
            }
            for (int i = 0; i < argumentCount; i++) {
                Unsafe.putLong(table + (i << 3), values + (long) i * MAX_ROWS * VALUE_BYTES + rowLo * widths[i]);
            }
            Unsafe.putLong(table + ((long) argumentCount << 3), tokens + ((long) rowLo << 3));
            return table;
        }

        private long legacy(int group) {
            return legacyStates + (long) group * size;
        }

        private void setCurrent(long[][][] sequence, int row) {
            for (int i = 0; i < argumentCount; i++) {
                current[i] = sequence[i][row];
            }
        }

        private long state(int group) {
            return kernelStates + (long) group * size;
        }

        /**
         * Writes the values of row {@code from} of {@code sequence}, and its place there as its token, as row
         * {@code row} of the kernel's inputs.
         */
        private void write(int row, long[][][] sequence, int from) {
            Unsafe.putLong(tokens + ((long) row << 3), from);
            for (int i = 0; i < argumentCount; i++) {
                put(values + (long) i * MAX_ROWS * VALUE_BYTES + row * widths[i], (int) widths[i], sequence[i][from]);
            }
        }

        /**
         * Writes {@code value}, of {@code width} bytes, at {@code address}: its words in order, or its low bytes.
         */
        private static void put(long address, int width, long[] value) {
            switch (width) {
                case 1 -> Unsafe.putByte(address, (byte) value[0]);
                case 2 -> Unsafe.putShort(address, (short) value[0]);
                case 4 -> Unsafe.putInt(address, (int) value[0]);
                default -> {
                    for (int i = 0; i < value.length; i++) {
                        Unsafe.putLong(address + (long) i * Long.BYTES, value[i]);
                    }
                }
            }
        }
    }

    /**
     * The sum of the values that are not NULL, modulo 2^64, or NULL without any. Legacy's function computes the same but
     * for a partial sum of {@code Long.MIN_VALUE}, which it takes for NULL: the next value then starts the sum anew.
     */
    private static final class IntegerSumModel extends LongFunction implements GroupByFunction {
        private final Function arg;

        private IntegerSumModel(Function arg) {
            this.arg = arg;
        }

        @Override
        public void computeFirst(MapValue mapValue, Record record, long rowId) {
            setNull(mapValue);
            computeNext(mapValue, record, rowId);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            final long value = arg.getLong(record);
            if (value != Numbers.LONG_NULL) {
                mapValue.putLong(0, mapValue.getLong(0) + value);
                mapValue.putBool(1, true);
            }
        }

        @Override
        public long getLong(Record rec) {
            return rec.getBool(1) ? rec.getLong(0) : Numbers.LONG_NULL;
        }

        @Override
        public int getValueIndex() {
            return 0;
        }

        @Override
        public void initValueIndex(int valueIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void initValueTypes(ArrayColumnTypes columnTypes) {
            columnTypes.add(ColumnType.LONG);
            columnTypes.add(ColumnType.BOOLEAN);
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            if (srcValue.getBool(1)) {
                destValue.putLong(0, destValue.getLong(0) + srcValue.getLong(0));
                destValue.putBool(1, true);
            }
        }

        @Override
        public void setNull(MapValue mapValue) {
            mapValue.putLong(0, 0);
            mapValue.putBool(1, false);
        }
    }

    /**
     * A legacy function and the kernel that replaces it over one physical type of a wide argument, with native buffers
     * for the values, the state records and the lists the kernel reads. A kernel whose addition can fail adds no row that
     * started its group, as {@code AggregateKernelSet} updates it; the others add such a row to a scratch record.
     */
    private static final class WideComparison implements AutoCloseable {
        private final long[] current = new long[4];
        private final ColumnBuffer kernelResult;
        private final ColumnBuffer legacyResult;
        private final AggregateKernel kernel;
        private final FunctionFactoryDescriptor overload;
        private final long rows;
        private final int scale;
        private final long scratch;
        private final int size;
        private final long sources;
        private final long states;
        private final int type;
        private final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private final long values;
        private final int width;
        private int groupCount;
        private long kernelStates;
        private long legacyStates;

        WideComparison(FunctionFactoryDescriptor overload, int type, int scale) throws Exception {
            this.overload = overload;
            this.type = type;
            this.scale = scale;
            final GroupByFunction function = function();
            try {
                function.initValueTypes(valueTypes);
                kernel = BatchAggregateCompiler.kernel(overload.getAggregateLowering(), type, function.getType(), 0);
                Assert.assertEquals(overload.getFactory().getSignature(), ColumnTypes.sizeInBytes(valueTypes), kernel.stateSize());
                Assert.assertEquals(ColumnType.tagOf(function.getType()), ColumnType.tagOf(kernel.resultType()));
                legacyResult = new ColumnBuffer(function.getType(), null, 1);
                kernelResult = new ColumnBuffer(function.getType(), null, 1);
            } finally {
                Misc.free(function);
            }
            // a STRING or VARCHAR value is a text entry, see AggregateArguments, whose header holds its size
            width = ColumnType.isVarcharOrString(type) ? 2 * Long.BYTES : ColumnType.sizeOf(type);
            size = kernel.stateSize();
            values = Unsafe.malloc((long) MAX_ROWS * width, MemoryTag.NATIVE_DEFAULT);
            states = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            sources = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            rows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            scratch = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public void close() {
            freeGroups();
            Misc.free(legacyResult);
            Misc.free(kernelResult);
            Unsafe.free(values, (long) MAX_ROWS * width, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(states, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(sources, 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(rows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(scratch, size, MemoryTag.NATIVE_DEFAULT);
        }

        /**
         * The low {@code bytes} bytes of {@code value}, sign-extended.
         */
        static long signExtend(long value, int bytes) {
            return (value << (64 - 8 * bytes)) >> (64 - 8 * bytes);
        }

        void assertEmpty(String name) throws Exception {
            allocateGroups(1);
            try (GroupByFunction function = function()) {
                final FlyweightPackedMapValue value = new FlyweightPackedMapValue(valueTypes);
                value.of(legacy(0));
                function.setEmpty(value);
                kernel.empty(state(0));
                assertState(name + " empty", function, 0);
            }
        }

        /**
         * Rows of {@code sequence} join one of up to three groups at random, in batches of {@code batchSize}: each batch
         * starts the groups its rows create, then adds the other rows.
         */
        void assertKeyed(String name, long[][] sequence, int batchSize, Rnd rnd) throws Exception {
            final int groupCount = 1 + rnd.nextInt(3);
            allocateGroups(groupCount);
            final int[] groups = new int[sequence.length];
            for (int i = 0; i < sequence.length; i++) {
                groups[i] = rnd.nextInt(groupCount);
            }
            try (GroupByFunction function = function()) {
                final FlyweightPackedMapValue value = new FlyweightPackedMapValue(valueTypes);
                final boolean[] started = new boolean[groupCount];
                String legacyFailure = null;
                try {
                    for (int i = 0; i < sequence.length; i++) {
                        value.of(legacy(groups[i]));
                        System.arraycopy(sequence[i], 0, current, 0, sequence[i].length);
                        if (!started[groups[i]]) {
                            function.computeFirst(value, null, i);
                            started[groups[i]] = true;
                        } else {
                            function.computeNext(value, null, i);
                        }
                    }
                } catch (CairoException e) {
                    legacyFailure = e.getFlyweightMessage().toString();
                }
                final boolean[] kernelStarted = new boolean[groupCount];
                String kernelFailure = null;
                try {
                    for (int lo = 0; lo < sequence.length; lo += batchSize) {
                        final int count = Math.min(batchSize, sequence.length - lo);
                        int firstCount = 0;
                        for (int row = 0; row < count; row++) {
                            write(row, sequence[lo + row]);
                            Unsafe.putLong(states + ((long) row << 3), state(groups[lo + row]));
                            if (!kernelStarted[groups[lo + row]]) {
                                kernelStarted[groups[lo + row]] = true;
                                Unsafe.putInt(rows + ((long) firstCount++ << 2), row);
                            }
                        }
                        kernel.first(states, 0, values, rows, firstCount);
                        if (kernel.isUpdateFallible()) {
                            int from = 0;
                            for (int i = 0; i <= firstCount; i++) {
                                final int to = i < firstCount ? Unsafe.getInt(rows + ((long) i << 2)) : count;
                                if (to > from) {
                                    kernel.next(states + ((long) from << 3), 0, values + (long) from * width, to - from);
                                }
                                from = to + 1;
                            }
                        } else {
                            for (int i = 0; i < firstCount; i++) {
                                Unsafe.putLong(states + ((long) Unsafe.getInt(rows + ((long) i << 2)) << 3), scratch);
                            }
                            kernel.next(states, 0, values, count);
                        }
                    }
                } catch (CairoException e) {
                    kernelFailure = e.getFlyweightMessage().toString();
                }
                Assert.assertEquals(name + " keyed by " + batchSize, legacyFailure, kernelFailure);
                if (legacyFailure == null) {
                    for (int group = 0; group < groupCount; group++) {
                        if (started[group]) {
                            assertState(name + " keyed by " + batchSize + " group " + group, function, group);
                        }
                    }
                }
            }
        }

        void assertKeyless(String name, long[][] sequence) throws Exception {
            allocateGroups(1);
            try (GroupByFunction function = function()) {
                final String legacyFailure = updateLegacy(function, 0, sequence, 0, sequence.length);
                final String kernelFailure = updateKernel(0, sequence, 0, sequence.length);
                Assert.assertEquals(name + " keyless", legacyFailure, kernelFailure);
                if (legacyFailure == null) {
                    assertState(name + " keyless", function, 0);
                }
            }
        }

        /**
         * Two partial states of a split of {@code sequence}, the second merged into the first.
         */
        void assertMerged(String name, long[][] sequence, Rnd rnd) throws Exception {
            if (sequence.length < 2) {
                return;
            }
            final int split = 1 + rnd.nextInt(sequence.length - 1);
            allocateGroups(2);
            try (GroupByFunction function = function()) {
                if (updateLegacy(function, 0, sequence, 0, split) != null || updateLegacy(function, 1, sequence, split, sequence.length) != null) {
                    return;
                }
                Assert.assertNull(name, updateKernel(0, sequence, 0, split));
                Assert.assertNull(name, updateKernel(1, sequence, split, sequence.length));
                final FlyweightPackedMapValue destination = new FlyweightPackedMapValue(valueTypes);
                final FlyweightPackedMapValue source = new FlyweightPackedMapValue(valueTypes);
                destination.of(legacy(0));
                source.of(legacy(1));
                String legacyFailure = null;
                try {
                    function.merge(destination, source);
                } catch (CairoException e) {
                    legacyFailure = e.getFlyweightMessage().toString();
                } catch (NumericException e) {
                    // legacy merges two partial sums past 64 or 128 bits with an addition that checks the precision and
                    // lets its error escape, which no partial sum of a real table reaches: the kernel adds them as wide
                    // sums are added elsewhere
                    return;
                }
                Unsafe.putLong(states, state(0));
                Unsafe.putLong(sources, state(1));
                String kernelFailure = null;
                try {
                    kernel.merge(states, sources, 0, 1);
                } catch (CairoException e) {
                    kernelFailure = e.getFlyweightMessage().toString();
                }
                Assert.assertEquals(name + " merged at " + split, legacyFailure, kernelFailure);
                if (legacyFailure == null) {
                    assertState(name + " merged at " + split, function, 0);
                }
            }
        }

        private void allocateGroups(int count) {
            freeGroups();
            legacyStates = Unsafe.calloc((long) size * count, MemoryTag.NATIVE_DEFAULT);
            kernelStates = Unsafe.calloc((long) size * count, MemoryTag.NATIVE_DEFAULT);
            groupCount = count;
        }

        /**
         * The state bytes of the group and its result: the bytes legacy's getter writes into a buffer of the result's
         * type, or, where the getter fails, a failed cell, which reads as NULL.
         */
        private void assertState(String name, GroupByFunction function, int group) {
            for (int i = 0; i < size; i++) {
                Assert.assertEquals(name + " state byte " + i, Unsafe.getByte(legacy(group) + i), Unsafe.getByte(state(group) + i));
            }
            final FlyweightPackedMapValue value = new FlyweightPackedMapValue(valueTypes);
            value.of(legacy(group));
            legacyResult.clear();
            try {
                legacyResult.append(function, value);
            } catch (CairoException e) {
                legacyResult.clear();
                legacyResult.append(Constants.getNullConstant(function.getType()), null);
            }
            kernelResult.clear();
            Unsafe.putLong(states, state(group));
            kernel.finish(states, 0, 1, kernelResult);
            final ColumnView legacyView = new ColumnView();
            final ColumnView kernelView = new ColumnView();
            legacyResult.publish(legacyView, null);
            kernelResult.publish(kernelView, null);
            Assert.assertEquals(name + " result size", legacyView.getDataSize(), kernelView.getDataSize());
            for (int i = 0; i < legacyView.getDataSize(); i++) {
                Assert.assertEquals(name + " result byte " + i, Unsafe.getByte(legacyView.getDataAddress() + i), Unsafe.getByte(kernelView.getDataAddress() + i));
            }
        }

        private void freeGroups() {
            if (groupCount > 0) {
                Unsafe.free(legacyStates, (long) size * groupCount, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(kernelStates, (long) size * groupCount, MemoryTag.NATIVE_DEFAULT);
                groupCount = 0;
            }
        }

        /**
         * A new legacy function of the overload over {@link #current}, which the caller frees; avg(value, scale) takes
         * {@link #scale}.
         */
        private GroupByFunction function() throws Exception {
            final ObjList<Function> args = new ObjList<>();
            final IntList positions = new IntList();
            args.add(wideArgument(type, current));
            positions.add(0);
            if (scale >= 0) {
                args.add(IntConstant.newInstance(scale));
                positions.add(0);
            }
            final GroupByFunction function = (GroupByFunction) overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
            function.initValueTypes(new ArrayColumnTypes());
            return function;
        }

        private long legacy(int group) {
            return legacyStates + (long) group * size;
        }

        private long state(int group) {
            return kernelStates + (long) group * size;
        }

        /**
         * Adds the values {@code [lo, hi)} of {@code sequence} to the kernel's group, and returns the error of the first
         * that fails, or null.
         */
        private String updateKernel(int group, long[][] sequence, int lo, int hi) {
            for (int i = lo; i < hi; i++) {
                write(i - lo, sequence[i]);
            }
            Unsafe.putLong(states, state(group));
            Unsafe.putInt(rows, 0);
            try {
                kernel.first(states, 0, values, rows, 1);
                kernel.reduce(state(group), values, 1, hi - lo);
            } catch (CairoException e) {
                return e.getFlyweightMessage().toString();
            }
            return null;
        }

        /**
         * Adds the values {@code [lo, hi)} of {@code sequence} to legacy's group, and returns the error of the first that
         * fails, or null.
         */
        private String updateLegacy(GroupByFunction function, int group, long[][] sequence, int lo, int hi) {
            final FlyweightPackedMapValue value = new FlyweightPackedMapValue(valueTypes);
            value.of(legacy(group));
            try {
                for (int i = lo; i < hi; i++) {
                    System.arraycopy(sequence[i], 0, current, 0, sequence[i].length);
                    if (i == lo) {
                        function.computeFirst(value, null, i);
                    } else {
                        function.computeNext(value, null, i);
                    }
                }
            } catch (CairoException e) {
                return e.getFlyweightMessage().toString();
            }
            return null;
        }

        private void write(int row, long[] value) {
            final long address = values + (long) row * width;
            if (ColumnType.tagOf(type) == ColumnType.VARCHAR) {
                Unsafe.putInt(address, value[0] == TableUtils.NULL_LEN ? VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL : (int) value[0] << 4);
                return;
            }
            if (ColumnType.tagOf(type) == ColumnType.STRING) {
                Unsafe.putInt(address, (int) value[0]);
                return;
            }
            switch (width) {
                case 1 -> Unsafe.putByte(address, (byte) value[0]);
                case 2 -> Unsafe.putShort(address, (short) value[0]);
                case 4 -> Unsafe.putInt(address, (int) value[0]);
                case 8 -> Unsafe.putLong(address, value[0]);
                default -> {
                    for (int i = 0; i < value.length; i++) {
                        Unsafe.putLong(address + 8L * i, value[i]);
                    }
                }
            }
        }
    }

    /**
     * A statistical legacy function and the kernel that replaces it, with native buffers for the values of each
     * argument, the input table, the state records and the lists the kernel reads.
     */
    private static final class StatisticsComparison implements AutoCloseable {
        private final int argumentCount;
        private final long columns;
        private final long[] current;
        private final GroupByFunction function;
        // what the kernel reads: the values of its only argument or its input table
        private final long input;
        private final AggregateKernel kernel;
        private final FlyweightPackedMapValue legacyValue;
        private final long output;
        private final long rows;
        private final long scratch;
        private final int size;
        private final long sources;
        private final long states;
        private final long table;
        private final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private long legacyStates;
        private int groupCount;
        private long kernelStates;

        StatisticsComparison(FunctionFactoryDescriptor overload, AggregateKernel kernel) throws Exception {
            this.kernel = kernel;
            argumentCount = kernel.argumentCount();
            current = new long[argumentCount];
            final ObjList<Function> args = new ObjList<>();
            final IntList positions = new IntList();
            for (int j = 0; j < argumentCount; j++) {
                args.add(statisticsArgument(kernel.argumentType(j), current, j));
                positions.add(0);
            }
            function = (GroupByFunction) overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
            function.initValueTypes(valueTypes);
            legacyValue = new FlyweightPackedMapValue(valueTypes);
            size = kernel.stateSize();
            columns = Unsafe.malloc(MAX_ROWS * 8L * argumentCount, MemoryTag.NATIVE_DEFAULT);
            table = Unsafe.malloc(8L * argumentCount, MemoryTag.NATIVE_DEFAULT);
            for (int j = 0; j < argumentCount; j++) {
                Unsafe.putLong(table + 8L * j, column(j));
            }
            input = argumentCount == 1 ? columns : table;
            states = Unsafe.malloc(MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            sources = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            rows = Unsafe.malloc(MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            output = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
            scratch = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public void close() {
            Misc.free(function);
            freeGroups();
            Unsafe.free(columns, MAX_ROWS * 8L * argumentCount, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(table, 8L * argumentCount, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(states, MAX_ROWS * 8L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(sources, 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(rows, MAX_ROWS * 4L, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(output, 8, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(scratch, size, MemoryTag.NATIVE_DEFAULT);
        }

        void assertEmpty(String name) {
            allocateGroups(1);
            legacyValue.of(legacyStates);
            function.setEmpty(legacyValue);
            kernel.empty(kernelStates);
            assertState(name + " empty", 0);
        }

        /**
         * Rows join one of up to three groups at random, in batches of {@code batchSize}: each batch starts the groups
         * its rows create, then adds every row, the rows that started a group into a scratch record.
         */
        void assertKeyed(String name, long[][] sequence, int batchSize, Rnd rnd) {
            final int groupCount = 1 + rnd.nextInt(3);
            allocateGroups(groupCount);
            final int[] groups = new int[sequence.length];
            final boolean[] started = new boolean[groupCount];
            for (int i = 0; i < sequence.length; i++) {
                groups[i] = rnd.nextInt(groupCount);
                legacyValue.of(legacy(groups[i]));
                setCurrent(sequence[i]);
                if (!started[groups[i]]) {
                    function.computeFirst(legacyValue, null, i);
                    started[groups[i]] = true;
                } else {
                    function.computeNext(legacyValue, null, i);
                }
            }
            final boolean[] kernelStarted = new boolean[groupCount];
            for (int lo = 0; lo < sequence.length; lo += batchSize) {
                final int count = Math.min(batchSize, sequence.length - lo);
                int firstCount = 0;
                for (int row = 0; row < count; row++) {
                    write(row, sequence[lo + row]);
                    Unsafe.putLong(states + ((long) row << 3), state(groups[lo + row]));
                    if (!kernelStarted[groups[lo + row]]) {
                        kernelStarted[groups[lo + row]] = true;
                        Unsafe.putInt(rows + ((long) firstCount++ << 2), row);
                    }
                }
                kernel.first(states, 0, input, rows, firstCount);
                for (int i = 0; i < firstCount; i++) {
                    Unsafe.putLong(states + ((long) Unsafe.getInt(rows + ((long) i << 2)) << 3), scratch);
                }
                kernel.next(states, 0, input, count);
            }
            for (int group = 0; group < groupCount; group++) {
                if (started[group]) {
                    assertState(name + " keyed by " + batchSize + " group " + group, group);
                }
            }
        }

        void assertKeyless(String name, long[][] sequence) {
            allocateGroups(1);
            accumulate(0, sequence, 0, sequence.length);
            assertState(name + " keyless", 0);
        }

        /**
         * Two partial states of a split of the rows, the second merged into the first, and the partial state of all of
         * them merged into an empty state and the other way around. Where the two partial states hold equal means, the
         * kernel's merge keeps the mean, which legacy's merge can move by a unit in the last place.
         */
        void assertMerged(String name, long[][] sequence, Rnd rnd) {
            final FlyweightPackedMapValue source = new FlyweightPackedMapValue(valueTypes);
            allocateGroups(2);
            if (sequence.length > 1) {
                final int split = 1 + rnd.nextInt(sequence.length - 1);
                accumulate(0, sequence, 0, split);
                accumulate(1, sequence, split, sequence.length);
                final long keptMeans = equalMeans();
                final long[] means = new long[size >> 3];
                for (int i = 0; i < means.length; i++) {
                    means[i] = Unsafe.getLong(state(0) + ((long) i << 3));
                }
                merge(source, 0, 1);
                assertState(name + " merged at " + split, 0, keptMeans, means);
            }
            for (int into = 0; into < 2; into++) {
                accumulate(into, sequence, 0, sequence.length);
                legacyValue.of(legacy(1 - into));
                function.setEmpty(legacyValue);
                kernel.empty(state(1 - into));
                merge(source, 0, 1);
                assertState(name + (into == 0 ? " merged with an empty state" : " merged into an empty state"), 0);
            }
        }

        /**
         * The offsets of the means of the state, which a merge of partial states of equal means keeps.
         */
        private int[] meanOffsets() {
            return switch ((AggregateStatisticsKernels) kernel) {
                case StdDevPop, StdDevSamp, VarPop, VarSamp, SkewnessPop, SkewnessSamp, KurtosisPop, KurtosisSamp -> new int[]{0};
                case CovarPop, CovarSamp -> new int[]{0, 8};
                case Corr, RegrIntercept, RegrR2, RegrSlope -> new int[]{0, 16};
                case WeightedStdDevFreq, WeightedStdDevRel -> new int[]{16};
                case HaversineDistDeg, Vwap, WeightedAvg -> new int[0];
            };
        }

        /**
         * The means of the kernel's partial states of groups 0 and 1 that are equal, a bit per byte offset in the state.
         */
        private long equalMeans() {
            long equal = 0;
            for (int offset : meanOffsets()) {
                if (Unsafe.getDouble(state(0) + offset) == Unsafe.getDouble(state(1) + offset)) {
                    equal |= 1L << offset;
                }
            }
            return equal;
        }

        /**
         * Group {@code group} of the rows {@code [lo, hi)} of {@code sequence}, keyless: the first row starts it and
         * the others reduce into it.
         */
        private void accumulate(int group, long[][] sequence, int lo, int hi) {
            legacyValue.of(legacy(group));
            for (int i = lo; i < hi; i++) {
                setCurrent(sequence[i]);
                if (i == lo) {
                    function.computeFirst(legacyValue, null, i);
                } else {
                    function.computeNext(legacyValue, null, i);
                }
                write(i - lo, sequence[i]);
            }
            Unsafe.putLong(states, state(group));
            Unsafe.putInt(rows, 0);
            kernel.first(states, 0, input, rows, 1);
            kernel.reduce(state(group), input, 1, hi - lo);
        }

        private void allocateGroups(int count) {
            freeGroups();
            legacyStates = Unsafe.calloc((long) size * count, MemoryTag.NATIVE_DEFAULT);
            kernelStates = Unsafe.calloc((long) size * count, MemoryTag.NATIVE_DEFAULT);
            groupCount = count;
        }

        /**
         * The state of {@code group} equals legacy's field by field, and so does its result; a NaN equals a NaN whatever
         * its payload, which an operation that produces it, such as the sine of an infinity, sets as the compiler
         * that runs it sets it.
         */
        private void assertState(String name, int group) {
            for (int i = 0; i < size; i += Long.BYTES) {
                final long expected = Unsafe.getLong(legacy(group) + i);
                final long actual = Unsafe.getLong(state(group) + i);
                if (!Double.isNaN(Double.longBitsToDouble(expected)) || !Double.isNaN(Double.longBitsToDouble(actual))) {
                    Assert.assertEquals(name + " state field at " + i, expected, actual);
                }
            }
            Unsafe.putLong(states, state(group));
            kernel.finish(states, 0, 1, output);
            legacyValue.of(legacy(group));
            Assert.assertEquals(name, Double.doubleToLongBits(function.getDouble(legacyValue)), Double.doubleToLongBits(Unsafe.getDouble(output)));
        }

        /**
         * The merged state of {@code group} holds, at the offsets of {@code keptMeans}, see {@link #equalMeans()}, the
         * means the destination held before the merge, of which {@code means} has the bits by field, and otherwise
         * equals legacy's merged state, whose result over those means is the kernel's result.
         */
        private void assertState(String name, int group, long keptMeans, long[] means) {
            for (int i = 0; i < means.length; i++) {
                if ((keptMeans & (1L << (i << 3))) != 0) {
                    Assert.assertEquals(name + " kept mean at " + (i << 3), means[i], Unsafe.getLong(state(group) + ((long) i << 3)));
                    Unsafe.putLong(legacy(group) + ((long) i << 3), means[i]);
                }
            }
            assertState(name, group);
        }

        private long column(int index) {
            return columns + MAX_ROWS * 8L * index;
        }

        private void freeGroups() {
            if (groupCount > 0) {
                Unsafe.free(legacyStates, (long) size * groupCount, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(kernelStates, (long) size * groupCount, MemoryTag.NATIVE_DEFAULT);
                groupCount = 0;
            }
        }

        private long legacy(int group) {
            return legacyStates + (long) group * size;
        }

        private void merge(FlyweightPackedMapValue source, int destination, int from) {
            source.of(legacy(from));
            legacyValue.of(legacy(destination));
            function.merge(legacyValue, source);
            Unsafe.putLong(states, state(destination));
            Unsafe.putLong(sources, state(from));
            kernel.merge(states, sources, 0, 1);
        }

        private void setCurrent(long[] row) {
            System.arraycopy(row, 0, current, 0, argumentCount);
        }

        private long state(int group) {
            return kernelStates + (long) group * size;
        }

        private void write(int row, long[] values) {
            for (int j = 0; j < argumentCount; j++) {
                Unsafe.putLong(column(j) + ((long) row << 3), values[j]);
            }
        }
    }
}
