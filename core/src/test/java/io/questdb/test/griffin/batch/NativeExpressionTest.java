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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.expr.NativeProgramWriter;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativePipelines;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.engine.functions.conditional.CaseFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;

/**
 * Compares the Rust expression engine with the scalar function of every registered overload whose operation it
 * implements over fixed-width values: every combination of the special values of the argument types, NULL included,
 * as columns of one batch. A row the scalar function rejects must fail in Rust with the same message, and leave NULL.
 */
public class NativeExpressionTest extends AbstractCairoTest {
    /**
     * The operations of the generated kernels the engine must implement for every overload of fixed-width types.
     */
    private static final Set<String> REQUIRED = Set.of(
            "ABS_INT", "ABS_LONG", "ABS_SHORT", "ABS_DOUBLE", "ADD_DOUBLE", "ADD_FLOAT", "ADD_INT", "ADD_LONG", "AND",
            "BITWISE_AND_INT", "BITWISE_AND_IPV4", "BITWISE_AND_LONG", "BITWISE_NOT_INT", "BITWISE_NOT_IPV4", "BITWISE_NOT_LONG",
            "BITWISE_OR_INT", "BITWISE_OR_IPV4", "BITWISE_OR_LONG", "BITWISE_XOR_INT", "BITWISE_XOR_LONG", "CEIL_DOUBLE", "CEIL_FLOAT",
            "DEGREES", "DIV_DOUBLE", "DIV_FLOAT", "DIV_INT", "DIV_LONG", "EQ_DOUBLE", "EQ_INT", "EQ_LONG", "FLOOR_DOUBLE", "FLOOR_FLOAT",
            "INT_PLUS_IPV4", "IPV4_MINUS_INT", "IPV4_MINUS_IPV4", "IPV4_PLUS_INT", "LT_DOUBLE", "LT_INT", "LT_LONG", "MUL_DOUBLE",
            "MUL_FLOAT", "MUL_INT", "MUL_LONG", "NEG_BYTE", "NEG_DOUBLE", "NEG_FLOAT", "NEG_INT", "NEG_LONG", "NEG_SHORT", "NOT", "OR",
            "RADIANS", "REM_DOUBLE", "REM_FLOAT", "REM_INT", "REM_LONG", "SIGN_BYTE", "SIGN_DOUBLE", "SIGN_FLOAT", "SIGN_INT",
            "SIGN_LONG", "SIGN_SHORT", "SQRT", "SUB_DOUBLE", "SUB_FLOAT", "SUB_INT", "SUB_LONG",
            "EQ_BOOLEAN", "EQ_BYTE", "EQ_CANONICAL_DOUBLE_KEY", "EQ_CHAR", "EQ_DATE", "EQ_DOUBLE_KEY", "EQ_IPV4", "EQ_LONG_CHAR", "EQ_SHORT", "EQ_TIMESTAMP",
            "EQ_TIMESTAMP_KEY", "LT_CHAR", "LT_DATE", "LT_IPV4", "LT_TIMESTAMP",
            "MID_PRICE", "NULLIF", "SPREAD", "SPREAD_BPS", "ROUND_DOUBLE", "ROUND_DOWN_DOUBLE", "ROUND_HALF_EVEN_DOUBLE", "ROUND_UP_DOUBLE",
            "ACOS", "ASIN", "ATAN", "ATAN2", "COS", "COT", "EXP", "LN", "LOG", "POWER", "SIN", "TAN",
            "ADD_TIMESTAMP_LONG", "DAY", "DAYS_IN_MONTH", "DAY_OF_WEEK", "DAY_OF_WEEK_SUNDAY_FIRST", "HOUR", "IS_END_OF_MONTH",
            "IS_LEAP_YEAR", "MICROS", "MILLIS", "MINUTE", "MONTH", "NANOS", "SECOND", "WEEK_OF_YEAR", "YEAR"
    );

    /**
     * The roundings of a DOUBLE to a scale of decimal places.
     */
    private static final Set<String> ROUNDING = Set.of("ROUND_DOUBLE", "ROUND_DOWN_DOUBLE", "ROUND_HALF_EVEN_DOUBLE", "ROUND_UP_DOUBLE");
    /**
     * Operations whose value depends on more than their arguments: execution values the engine sets, or effects.
     */
    private static final Set<String> IMPURE = Set.of("CANCEL_QUERY", "TIMESTAMP_SEQUENCE");
    /**
     * The column types an argument takes.
     */
    private static final int[] CANDIDATES = {
            ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT, ColumnType.LONG, ColumnType.DATE,
            ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.IPv4
    };

    @Test
    public void testDescriptorLayoutsMatchRust() {
        Assert.assertEquals(NativeExpressions.COLUMN_DESC_SIZE, NativeExpressions.columnDescSize());
        Assert.assertEquals(NativeExpressions.LOOKUP_DESC_SIZE, NativeExpressions.lookupDescSize());
        Assert.assertEquals(NativeExpressions.OUTPUT_DESC_SIZE, NativeExpressions.outputDescSize());
        Assert.assertEquals(NativeExpressions.CELL_ERROR_SIZE, NativeExpressions.cellErrorSize());
        Assert.assertEquals(NativeExpressions.SLOT_DESC_SIZE, NativeExpressions.slotDescSize());
        Assert.assertEquals(NativeExpressions.SYMBOLS_DESC_SIZE, NativeExpressions.symbolsDescSize());
        Assert.assertEquals(NativeExpressions.VALUES_DESC_SIZE, NativeExpressions.valuesDescSize());
        Assert.assertEquals(NativeRowBatch.DESC_SIZE, NativeRowBatch.descSize());
        Assert.assertEquals(NativePipelines.STEP_SIZE, NativePipelines.stepSize());
    }

    @Test
    public void testEveryPortedOverloadAgainstScalarFactory() throws Exception {
        assertMemoryLeak(() -> {
            final Set<String> compared = new TreeSet<>();
            final Set<String> unported = new TreeSet<>();
            // overloads, rows and failed rows compared
            final long[] counts = new long[3];
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                final ObjList<FunctionFactoryDescriptor> overloads = fixedWidthOverloads();
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                    final int[] declared = argumentTypes(overload);
                    try (Function scalar = scalarOf(overload, declared)) {
                        if (scalar == null || !isPrimitive(scalar.getType())) {
                            continue;
                        }
                        final String name = overload.getScalarLowering().name();
                        switch (compare(writer, overload, declared, scalar, label(overload, declared), true, counts)) {
                            case MATCHED -> compared.add(name);
                            case REJECTED -> unported.add(name);
                            case SKIPPED -> {
                            }
                        }
                    }
                }
            }
            Assert.assertTrue("compared overloads " + counts[0], counts[0] >= 243);
            Assert.assertTrue("failed rows " + counts[2], counts[2] > 0);
            final Set<String> missing = new TreeSet<>(REQUIRED);
            missing.removeAll(compared);
            Assert.assertEquals("operations the engine must implement", Set.of(), missing);
            System.out.println("native expressions: " + counts[0] + " overloads, " + counts[1] + " rows, " + counts[2]
                    + " failed rows; compared " + compared + ", not yet ported " + unported);
        });
    }

    /**
     * Evaluates every ported overload where the engine takes another way to its rows than for columns read as a whole, and
     * compares them with the scalar function all the same: with an argument that is a constant of the program, and under
     * a CASE, which reads the call on the rows that choose it. No row that leaves the call out fails.
     */
    @Test
    public void testEveryPortedOverloadWithConstantsAndUnderAChoice() throws Exception {
        assertMemoryLeak(() -> {
            final Set<String> compared = new TreeSet<>();
            final long[] counts = new long[3];
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                final ObjList<FunctionFactoryDescriptor> overloads = fixedWidthOverloads();
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                    final int[] types = argumentTypes(overload);
                    if (types.length == 0 || !supports(writer, overload, types)) {
                        continue;
                    }
                    final String label = label(overload, types);
                    final int type;
                    try (Function scalar = scalarOf(overload, types)) {
                        type = scalar.getType();
                        if (!isPrimitive(type)) {
                            continue;
                        }
                    }
                    for (int at = 0; at < types.length; at++) {
                        final int constantCount = compareConstants(writer, overload, types, label, at, counts);
                        Assert.assertTrue(label + " has no constant " + at, constantCount > 0 || types.length == 1);
                    }
                    try (Function choice = choiceOf(overload, types)) {
                        // the call evaluates at every row, or only at those that choose it, many or few
                        for (boolean isApart : new boolean[]{false, true}) {
                            compareChosen(writer, overload, types, type, choice, label, isApart, new long[]{0, 1}, counts);
                            compareChosen(writer, overload, types, type, choice, label, isApart, new long[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, counts);
                        }
                    }
                    compared.add(overload.getScalarLowering().name());
                }
            }
            final Set<String> missing = new TreeSet<>(REQUIRED);
            missing.removeAll(compared);
            Assert.assertEquals("operations not compared", Set.of(), missing);
            Assert.assertTrue("failed rows " + counts[2], counts[2] > 0);
        });
    }

    /**
     * Passes every argument of every ported overload as a column of each fixed-width type the binder converts to the
     * declared type, and compares the rows with the scalar function, which reads the argument through the getter of
     * its declared type. Fails on a conversion the engine rejects.
     */
    @Test
    public void testImplicitConversionsAgainstScalarFactory() throws Exception {
        assertMemoryLeak(() -> {
            final Set<String> gaps = new TreeSet<>();
            final long[] counts = new long[3];
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                final ObjList<FunctionFactoryDescriptor> overloads = fixedWidthOverloads();
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                    if (overload.getScalarLowering() == ScalarLowering.Operation.CAST) {
                        // the batch engine casts a value from its own type: the scalar CAST of another declared type reads it
                        // through an implicit conversion first, so it is no reference
                        continue;
                    }
                    final int[] declared = argumentTypes(overload);
                    final int[] types = declared.clone();
                    final int variants = (int) Math.pow(CANDIDATES.length, declared.length);
                    for (int v = 0; v < variants; v++) {
                        boolean isDeclared = true;
                        for (int k = 0, x = v; k < declared.length; k++, x /= CANDIDATES.length) {
                            types[k] = CANDIDATES[x % CANDIDATES.length];
                            isDeclared &= types[k] == declared[k];
                        }
                        if (isDeclared || !isBindable(types, declared)) {
                            continue;
                        }
                        if (declared.length == 2
                                && ColumnType.isTimestamp(declared[0])
                                && ColumnType.isTimestamp(declared[1])
                                && !ColumnType.isTimestamp(ColumnType.getHigherPrecisionTimestampType(
                                ColumnType.getTimestampType(types[0]),
                                ColumnType.getTimestampType(types[1])))) {
                            continue;
                        }
                        if ((overload.getScalarLowering() == ScalarLowering.Operation.ADD_TIMESTAMP_LONG
                                || overload.getScalarLowering() == ScalarLowering.Operation.SUB_TIMESTAMP_LONG)
                                && !ColumnType.isTimestamp(ColumnType.getTimestampType(types[0]))) {
                            continue;
                        }
                        try (Function scalar = scalarOf(overload, types)) {
                            if (scalar == null || !isPrimitive(scalar.getType()) || !readsEveryRow(scalar, types)) {
                                continue;
                            }
                            final String label = label(overload, types);
                            if (compare(writer, overload, types, scalar, label, false, counts) == Outcome.REJECTED
                                    && supports(writer, overload, declared)) {
                                gaps.add(label);
                            }
                        }
                    }
                }
            }
            Assert.assertTrue("compared variants " + counts[0], counts[0] > 0);
            Assert.assertEquals("conversions the engine must implement", Set.of(), gaps);
            System.out.println("native conversions: " + counts[0] + " variants, " + counts[1] + " rows, " + counts[2]
                    + " failed rows; rejected " + gaps.size() + ": " + gaps);
        });
    }

    /**
     * COALESCE, GREATEST and LEAST take any number of values: compares each over every pair of fixed-width types, and over
     * three values of each type, where past two values a FLOAT or DOUBLE that is not finite reads as NULL.
     */
    @Test
    public void testChoicesAgainstScalarFactory() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<FunctionFactoryDescriptor> all = new ObjList<>();
            engine.getFunctionFactoryCache().getFactories().forEach((name, list) -> all.addAll(list));
            final ObjList<FunctionFactoryDescriptor> choices = new ObjList<>();
            for (int i = 0, n = all.size(); i < n; i++) {
                final ScalarLowering.Operation operation = all.getQuick(i).getScalarLowering();
                if (operation == ScalarLowering.Operation.COALESCE || isExtreme(operation)) {
                    choices.add(all.getQuick(i));
                }
            }
            Assert.assertEquals(3, choices.size());
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                for (int i = 0; i < choices.size(); i++) {
                    final FunctionFactoryDescriptor choice = choices.getQuick(i);
                    final long[] counts = new long[3];
                    final Set<String> rejected = new TreeSet<>();
                    for (int left : CANDIDATES) {
                        for (int right : CANDIDATES) {
                            // the one pair that differs on purpose, see NativeTimeExpressionTest#testExtremesOfDatesOutOfRange
                            final boolean isDateOfNanos = left == ColumnType.DATE && right == ColumnType.TIMESTAMP_NANO
                                    || left == ColumnType.TIMESTAMP_NANO && right == ColumnType.DATE;
                            if (!isDateOfNanos || !isExtreme(choice.getScalarLowering())) {
                                compareChoice(writer, choice, new int[]{left, right}, counts, rejected);
                            }
                        }
                        compareChoice(writer, choice, new int[]{left, left, left}, counts, rejected);
                    }
                    final String name = choice.getScalarLowering().name();
                    Assert.assertEquals(name + " of these types", Set.of(), rejected);
                    // every pair and triple of one type, and the pairs whose types fold into one; GREATEST and LEAST take
                    // no BOOLEAN, CHAR or IPv4
                    final int typeCount = isExtreme(choice.getScalarLowering()) ? CANDIDATES.length - 3 : CANDIDATES.length;
                    Assert.assertTrue("compared " + name + " variants " + counts[0], counts[0] >= 2L * typeCount);
                }
            }
        });
    }

    /**
     * Rounds DOUBLE values, ties and long fractions included, to every scale in and around the range each rounding
     * takes, NULL and the extremes of INT included: as a column, and as a constant, which the scalar factory folds into
     * a NULL constant, the rounding to an integer or a rounding of a fixed scale. A CHAR constant is the scale its digit
     * spells.
     */
    @Test
    public void testRoundToEveryScale() throws Exception {
        assertMemoryLeak(() -> {
            final long[] doubles = values(ColumnType.DOUBLE);
            final double[] ties = {1.25, -1.35, 0.125, 2.675, 1.005, 123.456_789, 1e-5, 0.5e-15, 9.999_999_999_999_999e17, -4.5e-7};
            final long[] values = Arrays.copyOf(doubles, doubles.length + ties.length);
            for (int i = 0; i < ties.length; i++) {
                values[doubles.length + i] = Double.doubleToRawLongBits(ties[i]);
            }
            final long[] scales = new long[44];
            for (int i = 0; i < 41; i++) {
                scales[i] = i - 20;
            }
            scales[41] = Numbers.INT_NULL;
            scales[42] = Numbers.INT_NULL + 1;
            scales[43] = Integer.MAX_VALUE;
            final int[] types = {ColumnType.DOUBLE, ColumnType.INT};
            final Set<String> seen = new TreeSet<>();
            final long[] counts = new long[3];
            try (NativeProgramWriter writer = new NativeProgramWriter()) {
                final ObjList<FunctionFactoryDescriptor> overloads = fixedWidthOverloads();
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                    final String name = overload.getScalarLowering().name();
                    if (!ROUNDING.contains(name) || !Arrays.equals(types, argumentTypes(overload))) {
                        continue;
                    }
                    try (Function scalar = scalarOf(overload, types)) {
                        Assert.assertNotNull(name, scalar);
                        writer.clear();
                        final long program = program(writer, overload, types, types, scalar.getType());
                        Assert.assertNotEquals(name, 0, program);
                        run(program, types, new long[][]{values, scales}, scalar, label(overload, types), true, counts);
                    }
                    for (long scale : scales) {
                        compareConstantScale(writer, overload, values, IntConstant.newInstance((int) scale), counts);
                    }
                    for (char digit = '0'; digit <= '9'; digit++) {
                        compareConstantScale(writer, overload, values, CharConstant.newInstance(digit), counts);
                    }
                    compareConstantScale(writer, overload, values, NullConstant.NULL, counts);
                    seen.add(name);
                }
            }
            Assert.assertEquals(ROUNDING, seen);
            Assert.assertTrue("compared rounding variants " + counts[0], counts[0] >= ROUNDING.size() * (scales.length + 12L));
        });
    }

    /**
     * Compares a rounding of a DOUBLE column to the constant scale {@code scale} with the scalar factory's function.
     */
    private static void compareConstantScale(NativeProgramWriter writer, FunctionFactoryDescriptor overload, long[] values, Function scale,
                                             long[] counts) throws SqlException {
        final ObjList<Function> args = new ObjList<>();
        args.add(FunctionResolver.createColumn(0, 0, ColumnType.DOUBLE, false));
        args.add(scale);
        final IntList positions = new IntList();
        positions.add(0);
        positions.add(1);
        final String name = overload.getScalarLowering().name();
        final int scaleType = scale.getType();
        final boolean isNull = ColumnType.tagOf(scaleType) == ColumnType.NULL;
        final long bits = isNull ? 0 : ColumnType.isChar(scaleType) ? scale.getChar(null) : scale.getInt(null);
        final String label = name + " (DOUBLE, " + ColumnType.nameOf(scaleType) + " constant " + (isNull ? "NULL" : bits) + ")";
        // the factory takes over the scale
        try (Function scalar = overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext)) {
            writer.clear();
            writer.argument(writer.column(0, ColumnType.DOUBLE), ColumnType.DOUBLE);
            writer.argument(writer.constant(scaleType, bits, 0), ColumnType.INT);
            writer.root(writer.call(name, 0, scalar.getType(), 2));
            final long program = NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), writer.program(),
                    writer.size());
            run(program, new int[]{ColumnType.DOUBLE}, new long[][]{values}, scalar, label, true, counts);
        }
    }

    /**
     * Compares the overload under a CASE that chooses it where one more argument, a BOOLEAN of {@code flags}, is true, with
     * the CASE of the scalar functions. With {@code isApart} another condition makes it too much work to evaluate
     * everything at every row.
     */
    private static void compareChosen(NativeProgramWriter writer, FunctionFactoryDescriptor overload, int[] types, int callType, Function choice,
                                      String label, boolean isApart, long[] flags, long[] counts) {
        final int arity = types.length;
        final int resultType = choice.getType();
        final int[] allTypes = Arrays.copyOf(types, arity + 1);
        allTypes[arity] = ColumnType.BOOLEAN;
        final long[][] values = new long[arity + 1][];
        for (int i = 0; i < arity; i++) {
            values[i] = values(types[i]);
        }
        values[arity] = flags;
        writer.clear();
        writer.argument(writer.column(arity, ColumnType.BOOLEAN), ColumnType.BOOLEAN);
        final int[] args = new int[arity];
        for (int i = 0; i < arity; i++) {
            args[i] = writer.column(i, types[i]);
        }
        writer.argument(call(writer, overload, types, args, callType), resultType);
        if (isApart) {
            int condition = writer.column(arity, ColumnType.BOOLEAN);
            for (int i = 0; i < 11; i++) {
                writer.argument(condition, ColumnType.BOOLEAN);
                condition = writer.call("NOT", 0, ColumnType.BOOLEAN, 1);
            }
            writer.argument(condition, ColumnType.BOOLEAN);
            writer.argument(writer.constant(resultType, nullBits(resultType), 0), resultType);
        }
        writer.root(writer.call("CASE", 0, resultType, isApart ? 4 : 2));
        final long program = NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), writer.program(), writer.size());
        run(program, allTypes, values, choice, label + (isApart ? " chosen apart of " : " chosen of ") + flags.length, false, counts);
    }

    private static void compareChoice(NativeProgramWriter writer, FunctionFactoryDescriptor choice, int[] types, long[] counts,
                                      Set<String> rejected) {
        try (Function scalar = scalarOf(choice, types)) {
            // the scalar factory rejects types that fold into no common type
            if (scalar == null || !isPrimitive(scalar.getType())) {
                return;
            }
            final String label = label(choice, types);
            if (compare(writer, choice, types, scalar, label, true, counts) == Outcome.REJECTED) {
                rejected.add(label);
            }
        }
    }

    /**
     * {@code CASE WHEN flag THEN f(..) END} of the scalar functions, where the flag is the column after those of f.
     */
    private static Function choiceOf(FunctionFactoryDescriptor overload, int[] types) throws SqlException {
        final ObjList<Function> args = new ObjList<>();
        args.add(FunctionResolver.createColumn(0, types.length, ColumnType.BOOLEAN, false));
        args.add(scalarOf(overload, types));
        final IntList positions = new IntList();
        positions.add(0);
        positions.add(0);
        return new CaseFunctionFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
    }

    /**
     * Compares the overload with argument {@code at} as a constant, for each of its values, and the others as columns. The
     * scalar factory gets the constant too, which some of them read as they build their function.
     */
    private static int compareConstants(NativeProgramWriter writer, FunctionFactoryDescriptor overload, int[] types, String label, int at,
                                        long[] counts) {
        final int arity = types.length;
        final long[][] values = new long[arity][];
        for (int i = 0; i < arity; i++) {
            values[i] = values(types[i]);
        }
        final int[] fixed = new int[arity];
        final int[] args = new int[arity];
        int constantCount = 0;
        for (int k = 0; k < values[at].length; k++) {
            Arrays.fill(fixed, -1);
            fixed[at] = k;
            try (Function scalar = scalarOf(overload, types, at, values[at][k])) {
                // the binder folds the calls that the factory folds, see FunctionFactory.getConstness()
                if (scalar == null || scalar instanceof ConstantFunction || !isPrimitive(scalar.getType())) {
                    continue;
                }
                writer.clear();
                for (int i = 0; i < arity; i++) {
                    args[i] = i == at ? writer.constant(types[i], values[i][k], 0) : writer.column(i, types[i]);
                }
                writer.root(call(writer, overload, types, args, scalar.getType()));
                final long program = NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), writer.program(), writer.size());
                long state = 0;
                try {
                    state = NativeExpressions.createState(program, Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT));
                    evaluate(state, types, values, fixed, false, scalar, label + " constant", counts);
                    constantCount++;
                } finally {
                    NativeExpressions.destroyState(state);
                    NativeExpressions.destroyProgram(program);
                }
            }
        }
        return constantCount;
    }

    /**
     * The constant of {@code type} that a column of the type reads for {@code bits}, as {@link FunctionInstantiator} builds it.
     */
    private static Function constantOf(int type, long bits) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> BooleanConstant.of(bits == 1);
            case ColumnType.BYTE -> ByteConstant.newInstance((byte) bits);
            case ColumnType.SHORT -> ShortConstant.newInstance((short) bits);
            case ColumnType.CHAR -> CharConstant.newInstance((char) bits);
            case ColumnType.INT -> IntConstant.newInstance((int) bits);
            case ColumnType.LONG -> LongConstant.newInstance(bits);
            case ColumnType.DATE -> DateConstant.newInstance(bits);
            case ColumnType.TIMESTAMP -> TimestampConstant.newInstance(bits, type);
            case ColumnType.FLOAT -> new FloatConstant(Float.intBitsToFloat((int) bits));
            case ColumnType.DOUBLE -> new DoubleConstant(Double.longBitsToDouble(bits));
            case ColumnType.IPv4 -> IPv4Constant.newInstance((int) bits);
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    private static int[] argumentTypes(FunctionFactoryDescriptor overload) {
        final int arity = overload.getScalarLowering() == ScalarLowering.Operation.CAST ? 1 : overload.getSigArgCount();
        final int[] types = new int[arity];
        for (int i = 0; i < arity; i++) {
            types[i] = overload.getArgType(i);
        }
        return types;
    }

    /**
     * Whether the operation is GREATEST or LEAST.
     */
    private static boolean isExtreme(ScalarLowering.Operation operation) {
        return operation == ScalarLowering.Operation.GREATEST || operation == ScalarLowering.Operation.LEAST;
    }

    /**
     * The registered overloads of an operation over fixed-width arguments.
     */
    private static ObjList<FunctionFactoryDescriptor> fixedWidthOverloads() {
        final ObjList<FunctionFactoryDescriptor> all = new ObjList<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, list) -> all.addAll(list));
        final ObjList<FunctionFactoryDescriptor> result = new ObjList<>();
        for (int i = 0, n = all.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = all.getQuick(i);
            final ScalarLowering.Operation operation = overload.getScalarLowering();
            if (operation != null && !IMPURE.contains(operation.name()) && isFixedWidthOverload(overload, operation)) {
                result.add(overload);
            }
        }
        return result;
    }

    private static String label(FunctionFactoryDescriptor overload, int[] types) {
        final StringBuilder sink = new StringBuilder(overload.getScalarLowering().name());
        sink.append(overload.isNegated() ? "!" : "").append(overload.isSwapped() ? "~" : "").append(' ')
                .append(overload.getFactory().getSignature()).append(" (");
        for (int i = 0; i < types.length; i++) {
            sink.append(i > 0 ? ", " : "").append(ColumnType.nameOf(types[i]));
        }
        return sink.append(')').toString();
    }

    /**
     * The call of the overload over the instructions {@code args}, which returns its own.
     */
    private static int call(NativeProgramWriter writer, FunctionFactoryDescriptor overload, int[] declared, int[] args, int resultType) {
        // the arguments in the order of the operation
        final boolean isSwapped = overload.isSwapped() && args.length == 2;
        for (int i = 0; i < args.length; i++) {
            final int at = isSwapped ? 1 - i : i;
            writer.argument(args[at], declared[at]);
        }
        return writer.call(overload.getScalarLowering().name(), overload.isNegated() ? NativeExpressions.FLAG_NEGATED : 0, resultType, args.length);
    }

    /**
     * Whether the binder passes arguments of {@code types} to an overload of {@code declared} types.
     */
    private static boolean isBindable(int[] types, int[] declared) {
        for (int i = 0; i < types.length; i++) {
            if (ColumnType.overloadDistance((short) types[i], (short) declared[i]) == ColumnType.OVERLOAD_NONE) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the scalar function reads every value of its argument types, as the binder lets it.
     */
    private static boolean readsEveryRow(Function scalar, int[] types) {
        final ScalarRow record = new ScalarRow();
        final long[][] values = new long[types.length][];
        for (int i = 0; i < types.length; i++) {
            values[i] = values(types[i]);
        }
        try {
            for (int i = 0; i < types.length; i++) {
                for (long value : values[i]) {
                    for (int j = 0; j < types.length; j++) {
                        record.values[j] = canonicalArgument(j == i ? value : values[j][0], types[j]);
                    }
                    try {
                        scalarValue(scalar, record);
                    } catch (ImplicitCastException | CairoException ignore) {
                        // a value it rejects, which the engine must reject too
                    }
                }
            }
            return true;
        } catch (UnsupportedOperationException e) {
            return false;
        }
    }

    /**
     * Whether the engine runs the overload over its declared types.
     */
    private static boolean supports(NativeProgramWriter writer, FunctionFactoryDescriptor overload, int[] declared) {
        writer.clear();
        final long program;
        try (Function scalar = scalarOf(overload, declared)) {
            if (scalar == null) {
                return false;
            }
            program = program(writer, overload, declared, declared, scalar.getType());
        }
        if (program == 0) {
            return false;
        }
        NativeExpressions.destroyProgram(program);
        return true;
    }

    /**
     * The engine's program of the overload over columns of {@code types}, or 0 when it rejects it.
     */
    private static long program(NativeProgramWriter writer, FunctionFactoryDescriptor overload, int[] declared, int[] types, int resultType) {
        final int[] args = new int[declared.length];
        for (int i = 0; i < args.length; i++) {
            args[i] = writer.column(i, types[i]);
        }
        writer.root(call(writer, overload, declared, args, resultType));
        try {
            return NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT), writer.program(), writer.size());
        } catch (CairoException e) {
            if (!Chars.contains(e.getFlyweightMessage(), "unsupported ")) {
                throw e;
            }
            return 0;
        }
    }

    /**
     * Evaluates the overload over columns of {@code types}, every combination of their values, and compares each row
     * with the scalar function. With {@code isEveryLayout}, also with each argument the same value on every row, for
     * each of its values, and with every argument read through an index.
     */
    private static Outcome compare(NativeProgramWriter writer, FunctionFactoryDescriptor overload, int[] types, Function scalar, String label,
                                   boolean isEveryLayout, long[] counts) {
        final int arity = types.length;
        final long[][] values = new long[arity][];
        for (int i = 0; i < arity; i++) {
            values[i] = values(types[i]);
        }
        writer.clear();
        final long program = program(writer, overload, isVariadic(overload) ? types : argumentTypes(overload), types, scalar.getType());
        if (program == 0) {
            return Outcome.REJECTED;
        }
        run(program, types, values, scalar, label, isEveryLayout, counts);
        return Outcome.MATCHED;
    }

    /**
     * Evaluates {@code program}, which it destroys, over columns of {@code types}, every combination of their
     * {@code values}, and compares each row with the scalar function; with {@code isEveryLayout} also each layout
     * {@link #compare} describes.
     */
    private static void run(long program, int[] types, long[][] values, Function scalar, String label, boolean isEveryLayout,
                            long[] counts) {
        final int arity = types.length;
        long state = 0;
        try {
            state = NativeExpressions.createState(program, Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT));
            final int[] fixed = new int[arity];
            Arrays.fill(fixed, -1);
            evaluate(state, types, values, fixed, false, scalar, label, counts);
            if (isEveryLayout) {
                evaluate(state, types, values, fixed, true, scalar, label, counts);
                for (int i = 0; i < arity; i++) {
                    for (int k = 0; k < values[i].length; k++) {
                        fixed[i] = k;
                        evaluate(state, types, values, fixed, false, scalar, label, counts);
                    }
                    fixed[i] = -1;
                }
            }
            counts[0]++;
        } finally {
            NativeExpressions.destroyState(state);
            NativeExpressions.destroyProgram(program);
        }
    }

    /**
     * Evaluates one batch: the rows of the combinations of the values of the arguments whose {@code fixed} value is
     * -1, each other argument the value {@code fixed} names on every row, read as a column with step 0. With
     * {@code isIndexed}, each varying argument reads its rows backwards through an index.
     */
    private static void evaluate(long state, int[] types, long[][] values, int[] fixed, boolean isIndexed, Function scalar, String label,
                                 long[] counts) {
        final int arity = types.length;
        int rows = 1;
        for (int i = 0; i < arity; i++) {
            if (fixed[i] < 0) {
                rows *= values[i].length;
            }
        }
        final String where0 = label + (isIndexed ? " indexed" : "") + " fixed " + Arrays.toString(fixed);
        final long[] columns = new long[arity];
        final long[] sizes = new long[arity];
        final long descs = Unsafe.malloc((long) NativeExpressions.COLUMN_DESC_SIZE * Math.max(arity, 1), MemoryTag.NATIVE_DEFAULT);
        final long index = isIndexed ? Unsafe.malloc((long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT) : 0;
        try {
            for (int row = 0; isIndexed && row < rows; row++) {
                Unsafe.putInt(index + (long) row * Integer.BYTES, rows - 1 - row);
            }
            final long[][] logical = new long[arity][rows];
            for (int i = 0; i < arity; i++) {
                final int width = ColumnType.sizeOf(types[i]);
                int stride = 1;
                for (int j = i + 1; j < arity; j++) {
                    if (fixed[j] < 0) {
                        stride *= values[j].length;
                    }
                }
                for (int row = 0; row < rows; row++) {
                    logical[i][row] = fixed[i] < 0 ? values[i][row / stride % values[i].length] : values[i][fixed[i]];
                }
                final long desc = descs + (long) i * NativeExpressions.COLUMN_DESC_SIZE;
                Unsafe.setMemory(desc, NativeExpressions.COLUMN_DESC_SIZE, (byte) 0);
                Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, NativeExpressions.LAYOUT_FIXED);
                Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, types[i]);
                if (fixed[i] >= 0) {
                    // every value of the type, the row reads the one at `fixed`
                    sizes[i] = (long) values[i].length * width;
                    columns[i] = Unsafe.malloc(sizes[i], MemoryTag.NATIVE_DEFAULT);
                    for (int k = 0; k < values[i].length; k++) {
                        writeBits(columns[i] + (long) k * width, width, values[i][k]);
                    }
                    Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, fixed[i]);
                    Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 0);
                } else {
                    sizes[i] = (long) rows * width;
                    columns[i] = Unsafe.malloc(sizes[i], MemoryTag.NATIVE_DEFAULT);
                    for (int row = 0; row < rows; row++) {
                        // an indexed column holds row r at physical row rows - 1 - r
                        writeBits(columns[i] + (long) (isIndexed ? rows - 1 - row : row) * width, width, logical[i][row]);
                    }
                    if (isIndexed) {
                        Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, index);
                    } else {
                        Unsafe.putInt(desc + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
                    }
                }
                Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_DATA_OFFSET, columns[i]);
                Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, sizes[i]);
            }
            NativeExpressions.evaluate(state, descs, arity, rows);
            final int resultType = scalar.getType();
            final long output = NativeExpressions.outputs(state);
            final int outputRows = Unsafe.getInt(output + NativeExpressions.OUTPUT_DESC_ROWS_OFFSET);
            final long data = Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_DATA_OFFSET);
            final int width = ColumnType.sizeOf(resultType);
            Assert.assertEquals(where0, NativeExpressions.LAYOUT_FIXED, Unsafe.getInt(output + NativeExpressions.OUTPUT_DESC_LAYOUT_OFFSET));
            // a result every row shares holds one value
            Assert.assertTrue(where0 + " rows " + outputRows, outputRows == rows || outputRows == 1);
            final int errorCount = NativeExpressions.errorCount(state);
            final long errors = NativeExpressions.errors(state);
            int nextError = 0;
            final ScalarRow record = new ScalarRow();
            final StringSink actualMessage = new StringSink();
            for (int row = 0; row < rows; row++) {
                for (int i = 0; i < arity; i++) {
                    record.values[i] = canonicalArgument(logical[i][row], types[i]);
                }
                final String where = where0 + " " + describe(record.values, types);
                String expectedError = null;
                long expected = 0;
                try {
                    expected = scalarValue(scalar, record);
                } catch (ImplicitCastException | CairoException e) {
                    expectedError = e.getFlyweightMessage().toString();
                }
                final long error = errors + (long) nextError * NativeExpressions.CELL_ERROR_SIZE;
                final boolean hasError = nextError < errorCount && Unsafe.getInt(error + NativeExpressions.CELL_ERROR_ROW_OFFSET) == row;
                if (expectedError != null) {
                    Assert.assertTrue(where + " should fail with " + expectedError, hasError);
                    Assert.assertEquals(where, 0, Unsafe.getShort(error + NativeExpressions.CELL_ERROR_ROOT_OFFSET));
                    final RuntimeException exception = NativeExpressions.cellError(error);
                    actualMessage.clear();
                    actualMessage.put(exception instanceof CairoException c ? c.getFlyweightMessage() : ((ImplicitCastException) exception).getFlyweightMessage());
                    Assert.assertEquals(where, expectedError, actualMessage.toString());
                    nextError++;
                    // the failed row holds NULL
                    if (outputRows == rows && width >= 4) {
                        Assert.assertEquals(where, canonical(nullBits(resultType), resultType),
                                canonical(readBits(data + (long) row * width, resultType), resultType));
                    }
                    continue;
                }
                Assert.assertFalse(where + " should not fail", hasError);
                final long actual = canonical(readBits(data + (long) (outputRows == 1 ? 0 : row) * width, resultType), resultType);
                final int ulps = ulpTolerance(label);
                if (ulps > 0 && resultType == ColumnType.DOUBLE && expected != actual
                        && Numbers.isFinite(Double.longBitsToDouble(expected)) && Numbers.isFinite(Double.longBitsToDouble(actual))) {
                    // both finite: the same sign, at most the tolerance apart
                    Assert.assertTrue(where + " expected " + Double.longBitsToDouble(expected) + " but was " + Double.longBitsToDouble(actual),
                            (expected ^ actual) >= 0 && Math.abs(expected - actual) <= ulps);
                    continue;
                }
                Assert.assertEquals(where, expected, actual);
            }
            Assert.assertEquals(where0, errorCount, nextError);
            counts[1] += rows;
            counts[2] += errorCount;
        } finally {
            for (int i = 0; i < arity; i++) {
                if (columns[i] != 0) {
                    Unsafe.free(columns[i], sizes[i], MemoryTag.NATIVE_DEFAULT);
                }
            }
            if (index != 0) {
                Unsafe.free(index, (long) rows * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            Unsafe.free(descs, (long) NativeExpressions.COLUMN_DESC_SIZE * Math.max(arity, 1), MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * The ulps a DOUBLE result may differ from Java's: the Java functions of these operations call {@code Math}, which
     * HotSpot may replace with intrinsics that differ from {@code StrictMath} by an ulp, and the engine computes them
     * as {@code StrictMath} does. COT inverts such a result, which may double the difference.
     */
    private static int ulpTolerance(String label) {
        final String name = label.substring(0, Math.max(label.indexOf(' '), 0));
        return switch (name) {
            case "EXP", "LN", "LOG", "ATAN2", "POWER" -> 1;
            case "COT" -> 2;
            default -> 0;
        };
    }

    /**
     * The bits a column of {@code type} reads for {@code bits}, as {@link #readBits} returns them.
     */
    private static long canonicalArgument(long bits, int type) {
        return switch (ColumnType.sizeOf(type)) {
            case 1 -> (byte) bits;
            case 2 -> type == ColumnType.CHAR ? (char) bits : (short) bits;
            case 4 -> (int) bits;
            default -> bits;
        };
    }

    private static long nullBits(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.INT -> Numbers.INT_NULL;
            case ColumnType.IPv4 -> Numbers.IPv4_NULL;
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> Numbers.LONG_NULL;
            case ColumnType.FLOAT -> Float.floatToIntBits(Float.NaN);
            case ColumnType.DOUBLE -> Double.doubleToLongBits(Double.NaN);
            default -> 0;
        };
    }

    private static long canonical(long bits, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.FLOAT -> Float.floatToIntBits(Float.intBitsToFloat((int) bits));
            case ColumnType.DOUBLE -> Double.doubleToLongBits(Double.longBitsToDouble(bits));
            default -> bits;
        };
    }

    private static String describe(long[] values, int[] types) {
        final StringBuilder sink = new StringBuilder("[");
        for (int i = 0; i < types.length; i++) {
            if (i > 0) {
                sink.append(", ");
            }
            sink.append(ColumnType.nameOf(types[i])).append(' ');
            switch (ColumnType.tagOf(types[i])) {
                case ColumnType.FLOAT -> sink.append(Float.intBitsToFloat((int) values[i]));
                case ColumnType.DOUBLE -> sink.append(Double.longBitsToDouble(values[i]));
                case ColumnType.CHAR -> sink.append((int) values[i]);
                default -> sink.append(values[i]);
            }
        }
        return sink.append(']').toString();
    }

    /**
     * Whether every argument the overload evaluates and its result are fixed-width primitives.
     */
    private static boolean isVariadic(FunctionFactoryDescriptor overload) {
        final int count = overload.getSigArgCount();
        return count > 0 && overload.getArgType(count - 1) == ColumnType.VAR_ARG;
    }

    private static boolean isFixedWidthOverload(FunctionFactoryDescriptor overload, ScalarLowering.Operation operation) {
        final int count = overload.getSigArgCount();
        final boolean isCast = operation == ScalarLowering.Operation.CAST;
        if (count < 1 || count > 2 || isCast && count != 2) {
            return false;
        }
        for (int i = 0, n = isCast ? 1 : count; i < n; i++) {
            final int mask = overload.getArgTypeWithFlags(i);
            if (FunctionFactoryDescriptor.isConstant(mask) || FunctionFactoryDescriptor.isArray(mask) || !isPrimitive(overload.getArgType(i))) {
                return false;
            }
        }
        return !isCast || !FunctionFactoryDescriptor.isArray(overload.getArgTypeWithFlags(1)) && isPrimitive(overload.getArgType(1));
    }

    private static boolean isPrimitive(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.DATE,
                 ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.IPv4 -> true;
            default -> false;
        };
    }

    private static long readBits(long address, int type) {
        return switch (ColumnType.sizeOf(type)) {
            case 1 -> Unsafe.getByte(address);
            case 2 -> type == ColumnType.CHAR ? Unsafe.getChar(address) : Unsafe.getShort(address);
            case 4 -> Unsafe.getInt(address);
            case 8 -> Unsafe.getLong(address);
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /**
     * The scalar function of the overload over columns of {@code types}, or null when it needs other arguments. A
     * CAST's second argument, its target type, is a column of the type.
     */
    private static Function scalarOf(FunctionFactoryDescriptor overload, int[] types) {
        return scalarOf(overload, types, -1, 0);
    }

    /**
     * As {@link #scalarOf(FunctionFactoryDescriptor, int[])}, with argument {@code constantAt}, unless it is -1, the constant {@code bits}.
     */
    private static Function scalarOf(FunctionFactoryDescriptor overload, int[] types, int constantAt, long bits) {
        final ObjList<Function> args = new ObjList<>();
        final IntList positions = new IntList();
        try {
            for (int i = 0, n = isVariadic(overload) ? types.length : overload.getSigArgCount(); i < n; i++) {
                args.add(i == constantAt ? constantOf(types[i], bits)
                        : FunctionResolver.createColumn(i, i, i < types.length ? types[i] : overload.getArgType(i), false));
                positions.add(i);
            }
            return overload.getFactory().newInstance(0, args, positions, configuration, sqlExecutionContext);
        } catch (SqlException | RuntimeException e) {
            // the factory takes no arguments of these types, which the binder never passes it
            return null;
        }
    }

    private static long scalarValue(Function f, Record r) {
        return switch (ColumnType.tagOf(f.getType())) {
            case ColumnType.BOOLEAN -> f.getBool(r) ? 1 : 0;
            case ColumnType.BYTE -> f.getByte(r);
            case ColumnType.CHAR -> f.getChar(r);
            case ColumnType.SHORT -> f.getShort(r);
            case ColumnType.INT -> f.getInt(r);
            case ColumnType.LONG -> f.getLong(r);
            case ColumnType.DATE -> f.getDate(r);
            case ColumnType.TIMESTAMP -> f.getTimestamp(r);
            case ColumnType.IPv4 -> f.getIPv4(r);
            case ColumnType.FLOAT -> Float.floatToIntBits(f.getFloat(r));
            case ColumnType.DOUBLE -> Double.doubleToLongBits(f.getDouble(r));
            default -> throw new AssertionError(ColumnType.nameOf(f.getType()));
        };
    }

    /**
     * The special values of {@code type}, NULL included, as the bits a column of the type holds.
     */
    private static long[] values(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> new long[]{0, 1};
            case ColumnType.CHAR -> new long[]{0, 1, '0', '1', '9', 'a', 'f', 'F', 't', 'T', 'x', Character.MAX_VALUE};
            case ColumnType.BYTE -> new long[]{0, 1, -1, Byte.MIN_VALUE, Byte.MIN_VALUE + 1, Byte.MAX_VALUE};
            case ColumnType.SHORT -> new long[]{0, 1, -1, Short.MIN_VALUE, Short.MIN_VALUE + 1, Short.MAX_VALUE, 'a'};
            case ColumnType.INT, ColumnType.IPv4 ->
                    new long[]{0, 1, -1, 7, -7, Integer.MIN_VALUE, Integer.MIN_VALUE + 1, Integer.MAX_VALUE};
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> new long[]{0, 1, -1, 7, -7, 1_000_000_007L,
                    Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE, Long.MAX_VALUE / 1000 + 1, -(Long.MAX_VALUE / 1000) - 1,
                    Long.MAX_VALUE / 1_000_000 + 1, Integer.MAX_VALUE + 1L, Integer.MIN_VALUE};
            case ColumnType.FLOAT, ColumnType.DOUBLE -> {
                final double tolerance = Numbers.DOUBLE_TOLERANCE;
                final double[] values = {Double.NaN, 0.0, 1, -1, -0.0, 0.5, -0.5, 1.5, 2.5, -2.5, 7.75, 3e9, -3e9, 1e19, -1e19,
                        Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, -Double.MAX_VALUE, Double.MAX_VALUE, -Float.MAX_VALUE,
                        Float.MAX_VALUE, Double.MIN_VALUE, Float.MIN_VALUE, tolerance, Math.nextDown(tolerance), Math.nextUp(tolerance),
                        Integer.MAX_VALUE, Long.MAX_VALUE, 65_535.5, 128.5};
                final long[] bits = new long[values.length];
                for (int i = 0; i < values.length; i++) {
                    bits[i] = type == ColumnType.FLOAT ? Float.floatToRawIntBits((float) values[i]) : Double.doubleToRawLongBits(values[i]);
                }
                yield bits;
            }
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    private static void writeBits(long address, int width, long bits) {
        switch (width) {
            case 1 -> Unsafe.putByte(address, (byte) bits);
            case 2 -> Unsafe.putShort(address, (short) bits);
            case 4 -> Unsafe.putInt(address, (int) bits);
            case 8 -> Unsafe.putLong(address, bits);
            default -> throw new AssertionError(width);
        }
    }

    private enum Outcome {
        MATCHED,
        REJECTED,
        SKIPPED
    }

    private static class ScalarRow implements Record {
        // those of the function, and the flag that chooses it
        private final long[] values = new long[4];

        @Override
        public boolean getBool(int col) {
            return values[col] == 1;
        }

        @Override
        public byte getByte(int col) {
            return (byte) values[col];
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

        @Override
        public long getTimestamp(int col) {
            return values[col];
        }
    }
}
