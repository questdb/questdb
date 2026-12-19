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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionFlags;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.Long128Constant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;

/**
 * Checks that every scalar function factory of a function factory cache declares exactly the constness of the functions
 * it builds, see {@link FunctionFactory#getConstness}: plan paranoia checks it on every call, and a rewrite derives the
 * flags of a call from it. The audit builds every scalar overload of the cache over constants of its parameter types,
 * trying sample values until one builds, and checks the function built; then over bind variables, runtime constants,
 * wherever the bind variable service holds the type of a parameter the signature does not declare constant, and checks
 * the function of every overload that builds so. A cursor parameter takes a sub-query, as the binder passes it, over
 * each of CURSOR_SAMPLES: the column a sub-query returns decides which function a factory builds, so the audit checks
 * the function of every sub-query that builds one. It leaves out what a declaration does not cover: aggregates and
 * window functions, which read rows, a record parameter, a cursor result, and the overloads the caller lists as
 * unbuildable. The samples try values that decide nothing alone first: a value of a constant parameter that folds a call
 * whatever its other arguments, as text no INT spells folds the = of an INT with it, or an empty IN list, folds it where
 * it binds, before any rewrite reads a declaration.
 * <p>
 * The caller runs it in dev mode, which builds the functions some test factories build only there, with a table named
 * {@code tab}, which one sample text and one sub-query name, and frees no function it built: the audit frees them.
 */
public final class FunctionConstnessAudit {
    /**
     * The sub-queries a cursor parameter takes: a column of each type a cursor parameter of the registered functions
     * reads, as a constant and as a bind variable, see {@link #defineCursorVariables}, a NULL column, and a scan of the
     * table {@code tab}, whose page frames a function may read.
     */
    private static final String[] CURSOR_SAMPLES = {
            "SELECT 'a' s", "SELECT :s s", "SELECT 'a'::SYMBOL s", "SELECT :s::SYMBOL s", "SELECT 'a'::VARCHAR s",
            "SELECT :s::VARCHAR s", "SELECT 1 s", "SELECT :i s", "SELECT 1L s", "SELECT :l s", "SELECT 1.5 s", "SELECT :d s",
            "SELECT '2024-01-01'::TIMESTAMP s", "SELECT :t s", "SELECT null s", "SELECT * FROM tab"
    };
    private static final int[][] NO_VARIADIC = {{}};
    // text that the parameters of the registered functions read: a number, a word, a zone, a date, JSON and its path,
    // a table, a format, a unit, an offset, an IPv4 address and subnet, a UUID, an array, a part of a date, a class
    private static final String[] SAMPLE_TEXTS = {
            "1", "a", "UTC", "2024-01-01", "{\"a\":1}", ".a", "tab", "yyyy-MM-dd", "d", "00:00", "1.2.3.4", "1.2.3.0/24",
            "11111111-1111-1111-1111-111111111111", "{1}", "year", "pg_class"
    };
    /**
     * {signature, why no sample constants build it}, for the overloads of the engine of this repository.
     */
    public static final String[][] UNBUILDABLE = {
            {"cast(Su)", "no text casts to BINARY: the overload exists to report that"},
            {"test_worker_clone(TD)", "it builds only in dev mode, on a thread a test armed before it compiles"},
            {"import_files()", "the test configuration sets no copy root"},
            {"glob(s)", "the test configuration sets no copy root"}
    };
    // the variadic tails tried, as column types, the ARRAY one a DOUBLE array, an empty tail last
    private static final int[][] VARIADIC_SAMPLES = {
            {ColumnType.STRING}, {ColumnType.INT}, {ColumnType.DOUBLE}, {ColumnType.ARRAY}, {ColumnType.GEOHASH},
            {ColumnType.STRING, ColumnType.STRING}, {ColumnType.INT, ColumnType.INT}, {ColumnType.STRING, ColumnType.DOUBLE},
            {ColumnType.DOUBLE, ColumnType.DOUBLE, ColumnType.DOUBLE}, {ColumnType.STRING, ColumnType.STRING, ColumnType.STRING}, {}
    };

    private FunctionConstnessAudit() {
    }

    /**
     * Audits every scalar overload of the cache, building functions with the configuration and the execution context,
     * whose bind variable service it clears, and returns what it found; {@code unbuildable} lists, as
     * {signature, reason}, the overloads no sample constants build.
     */
    public static Result audit(
            FunctionFactoryCache cache,
            CairoConfiguration configuration,
            SqlExecutionContext executionContext,
            String[][] unbuildable
    ) throws SqlException {
        final Result result = new Result();
        final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = cache.getFactories();
        final ObjList<CharSequence> names = factories.keys();
        final StringSink failure = new StringSink();
        final ObjList<Function> args = new ObjList<>();
        final boolean[] argumentConstness = new boolean[3];
        for (int i = 0, n = names.size(); i < n; i++) {
            final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
            for (int k = 0, m = overloads.size(); k < m; k++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                final FunctionFactory factory = overload.getFactory();
                final String signature = factory.getSignature();
                if (factory.isGroupBy() || factory.isWindow() || factory.isCursor() || hasParameter(overload, ColumnType.RECORD)) {
                    continue;
                }
                final int cursorCount = hasParameter(overload, ColumnType.CURSOR) ? CURSOR_SAMPLES.length : 1;
                passes:
                for (boolean isRuntime : new boolean[]{false, true}) {
                    boolean isBuilt = false;
                    for (int c = 0; c < cursorCount; c++) {
                        final String cursorQuery = cursorCount > 1 ? CURSOR_SAMPLES[c] : null;
                        final Function function = buildOverSamples(overload, isRuntime, cursorQuery, args, argumentConstness, failure,
                                configuration, executionContext);
                        try {
                            if (function == null) {
                                continue;
                            }
                            isBuilt = true;
                            if (ColumnType.isCursor(function.getType()) || isRuntime && !argumentConstness[2]) {
                                // a cursor result, or no parameter takes a bind variable
                                break passes;
                            }
                            if (isRuntime) {
                                result.runtimeConstantCount++;
                            } else {
                                result.constantCount++;
                            }
                            if (cursorQuery != null) {
                                result.cursorCount++;
                            }
                            final int declared = factory.getConstness().flagsOf(argumentConstness[0], argumentConstness[1]);
                            final int built = constnessOf(function);
                            if (built != declared) {
                                result.failures.put(signature).put(isRuntime ? " over runtime constants" : " over constants");
                                if (cursorQuery != null) {
                                    result.failures.put(" and ").put(cursorQuery);
                                }
                                result.failures.put(": declares ").put(factory.getConstness().name()).put(", builds ")
                                        .put(constnessName(built)).put('\n');
                            }
                        } finally {
                            Misc.free(function);
                            Misc.freeObjList(args);
                            args.clear();
                        }
                    }
                    if (!isRuntime) {
                        final boolean isListed = isUnbuildable(unbuildable, signature);
                        if (!isBuilt && !isListed) {
                            result.failures.put(signature).put(": no sample constants build it, the last failing with ").put(failure).put('\n');
                        } else if (isBuilt && isListed) {
                            result.failures.put(signature).put(": builds, so the unbuildable list should not hold it\n");
                        }
                    }
                    if (!isBuilt) {
                        break;
                    }
                }
            }
        }
        executionContext.getBindVariableService().clear();
        return result;
    }

    /**
     * Builds the overload over constants of its parameter types, or, when {@code isRuntime}, over bind variables for
     * every parameter that takes one that is not constant and whose type the bind variable service holds, and
     * constants elsewhere, and a cursor parameter over the sub-query {@code cursorQuery}, see {@link #sampleCursor}, or
     * returns null when no sample builds it, putting the error of the last sample in {@code failure}, and whether every
     * argument is constant, whether every one is constant or runtime constant, and whether a parameter takes a bind
     * variable in {@code argumentConstness}. Numbers grow with the position of the parameter, so a range reads low
     * to high, and then fall with it, over arrays of one dimension and then two, and intervals of timestamps and then
     * raw ones; text parameters take every combination of SAMPLE_TEXTS up to the third, and a variadic tail every
     * pattern of VARIADIC_SAMPLES. The caller frees the arguments the last sample left in {@code args}.
     */
    private static Function buildOverSamples(
            FunctionFactoryDescriptor overload,
            boolean isRuntime,
            String cursorQuery,
            ObjList<Function> args,
            boolean[] argumentConstness,
            StringSink failure,
            CairoConfiguration configuration,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindVariableService bindVariableService = executionContext.getBindVariableService();
        final int count = overload.getSigArgCount();
        final boolean hasVariadic = hasVariadic(overload);
        // a variadic tail takes the text of the last combination digit
        int textCount = hasVariadic ? 1 : 0;
        for (int a = 0; a < count; a++) {
            if (isText(FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(a)))) {
                textCount++;
            }
        }
        final int digits = Math.min(textCount, 3);
        final int combinations = pow(SAMPLE_TEXTS.length, digits);
        final IntList positions = new IntList();
        for (int[] variadic : hasVariadic ? VARIADIC_SAMPLES : NO_VARIADIC) {
            for (int sample = 0; sample < 8; sample++) {
                final boolean isDescending = (sample & 1) != 0;
                final int arrayDimensions = 1 + (sample >> 1 & 1);
                final int intervalType = (sample & 4) == 0 ? ColumnType.INTERVAL_TIMESTAMP_MICRO : ColumnType.INTERVAL_RAW;
                for (int combination = 0; combination < combinations; combination++) {
                    Misc.freeObjList(args);
                    args.clear();
                    positions.clear();
                    bindVariableService.clear();
                    int textIndex = 0;
                    for (int a = 0; a < count; a++) {
                        final int typeWithFlags = overload.getArgTypeWithFlags(a);
                        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        if (tag == ColumnType.CURSOR) {
                            args.add(sampleCursor(cursorQuery, executionContext));
                            positions.add(0);
                            continue;
                        }
                        if (tag == ColumnType.VAR_ARG) {
                            final int text = combination / pow(SAMPLE_TEXTS.length, digits - 1) % SAMPLE_TEXTS.length;
                            for (int v = 0; v < variadic.length; v++) {
                                args.add(sampleArgument((short) variadic[v], variadic[v] == ColumnType.ARRAY, a + v, text, arrayDimensions,
                                        intervalType, isRuntime && !FunctionFactoryDescriptor.isConstant(typeWithFlags), args.size(), bindVariableService));
                                positions.add(0);
                            }
                            continue;
                        }
                        int text = 0;
                        if (isText(tag)) {
                            text = textIndex < digits ? combination / pow(SAMPLE_TEXTS.length, textIndex) % SAMPLE_TEXTS.length : 0;
                            textIndex++;
                        }
                        args.add(sampleArgument(tag, FunctionFactoryDescriptor.isArray(typeWithFlags), isDescending ? count - a : a, text,
                                arrayDimensions, intervalType, isRuntime && !FunctionFactoryDescriptor.isConstant(typeWithFlags), args.size(),
                                bindVariableService));
                        positions.add(0);
                    }
                    argumentConstness[0] = true;
                    argumentConstness[1] = true;
                    for (int a = 0, n = args.size(); a < n; a++) {
                        argumentConstness[0] &= args.getQuick(a).isConstant();
                        argumentConstness[1] &= args.getQuick(a).isConstant() || args.getQuick(a).isRuntimeConstant();
                    }
                    argumentConstness[2] = bindVariableService.getIndexedVariableCount() > 0;
                    try {
                        return overload.getFactory().newInstance(0, args, positions, configuration, executionContext);
                    } catch (Throwable th) {
                        failure.clear();
                        failure.put(th.getMessage());
                    }
                }
            }
        }
        return null;
    }

    private static String constnessName(int constness) {
        return switch (constness) {
            case BoundExpression.CONSTANT -> "a constant";
            case BoundExpression.RUNTIME_CONSTANT -> "a runtime constant";
            default -> "neither";
        };
    }

    // the constness a function reports, a constant that also reports itself runtime constant being a constant
    private static int constnessOf(Function function) {
        final int flags = FunctionFlags.of(function);
        return (flags & BoundExpression.CONSTANT) != 0 ? BoundExpression.CONSTANT : flags & BoundExpression.RUNTIME_CONSTANT;
    }

    /**
     * Defines the bind variables the sub-queries of CURSOR_SAMPLES read, one of each type they read.
     */
    private static void defineCursorVariables(BindVariableService bindVariableService) throws SqlException {
        bindVariableService.setStr("s", "a");
        bindVariableService.setInt("i", 1);
        bindVariableService.setLong("l", 1);
        bindVariableService.setDouble("d", 1.5);
        bindVariableService.setTimestamp("t", 1_000_000L);
    }

    private static boolean hasParameter(FunctionFactoryDescriptor overload, short tag) {
        for (int a = 0, c = overload.getSigArgCount(); a < c; a++) {
            if (FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(a)) == tag) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasVariadic(FunctionFactoryDescriptor overload) {
        final int count = overload.getSigArgCount();
        return count > 0 && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(count - 1)) == ColumnType.VAR_ARG;
    }

    private static boolean isText(short tag) {
        return tag == ColumnType.STRING || tag == ColumnType.VARCHAR || tag == ColumnType.SYMBOL || tag == ColumnType.CHAR;
    }

    private static int pow(int base, int exponent) {
        int result = 1;
        for (int i = 0; i < exponent; i++) {
            result *= base;
        }
        return result;
    }

    // a bind variable of the type at the index, when isRuntime and the bind variable service holds the type, holding
    // the value sampleConstant() gives, otherwise that constant
    private static Function sampleArgument(
            short tag,
            boolean isArray,
            int position,
            int text,
            int arrayDimensions,
            int intervalType,
            boolean isRuntime,
            int index,
            BindVariableService bindVariableService
    ) throws SqlException {
        if (isRuntime && !isArray) {
            final String value = SAMPLE_TEXTS[text];
            final int number = position + 1;
            switch (tag) {
                case ColumnType.BOOLEAN -> bindVariableService.setBoolean(index, true);
                case ColumnType.BYTE -> bindVariableService.setByte(index, (byte) number);
                case ColumnType.SHORT -> bindVariableService.setShort(index, (short) number);
                case ColumnType.CHAR -> bindVariableService.setChar(index, value.charAt(0));
                case ColumnType.INT -> bindVariableService.setInt(index, number);
                case ColumnType.LONG -> bindVariableService.setLong(index, number);
                case ColumnType.FLOAT -> bindVariableService.setFloat(index, number);
                case ColumnType.DOUBLE -> bindVariableService.setDouble(index, number);
                case ColumnType.STRING -> bindVariableService.setStr(index, value);
                case ColumnType.VARCHAR -> bindVariableService.setVarchar(index, new Utf8String(value));
                case ColumnType.TIMESTAMP -> bindVariableService.setTimestamp(index, number * 1_000_000L);
                case ColumnType.DATE -> bindVariableService.setDate(index, number * 1_000L);
                case ColumnType.UUID -> bindVariableService.setUuid(index, number, 2);
                case ColumnType.IPv4 -> bindVariableService.setIPv4(index, number);
                case ColumnType.LONG256 -> bindVariableService.setLong256(index, number, 2, 3, 4);
                default -> {
                    return sampleConstant(tag, false, position, text, arrayDimensions, intervalType);
                }
            }
            return bindVariableService.getFunction(index);
        }
        return sampleConstant(tag, isArray, position, text, arrayDimensions, intervalType);
    }

    // the sub-query a cursor parameter takes, as the binder passes it: a cursor function that owns its factory
    private static Function sampleCursor(String query, SqlExecutionContext executionContext) throws SqlException {
        defineCursorVariables(executionContext.getBindVariableService());
        return new CursorFunction(executionContext.getCairoEngine().select(query, executionContext));
    }

    // a constant of the type, the number growing with the position of its parameter, and text the text sample
    private static Function sampleConstant(short tag, boolean isArray, int position, int text, int arrayDimensions, int intervalType) {
        if (isArray) {
            return arrayDimensions == 1 ? new ArrayConstant(new double[]{1, 2}) : new ArrayConstant(new double[][]{{1, 2}, {3, 4}});
        }
        final String value = SAMPLE_TEXTS[text];
        final int number = position + 1;
        return switch (tag) {
            case ColumnType.BOOLEAN -> BooleanConstant.TRUE;
            case ColumnType.BYTE -> ByteConstant.newInstance((byte) number);
            case ColumnType.SHORT -> ShortConstant.newInstance((short) number);
            case ColumnType.CHAR -> CharConstant.newInstance(value.charAt(0));
            case ColumnType.INT -> IntConstant.newInstance(number);
            case ColumnType.LONG -> LongConstant.newInstance(number);
            case ColumnType.FLOAT -> FloatConstant.newInstance(number);
            case ColumnType.DOUBLE -> DoubleConstant.newInstance(number);
            case ColumnType.STRING -> StrConstant.newInstance(value);
            case ColumnType.VARCHAR -> new VarcharConstant(value);
            case ColumnType.SYMBOL -> new SymbolConstant(value, 0);
            case ColumnType.TIMESTAMP -> TimestampConstant.newInstance(number * 1_000_000L, ColumnType.TIMESTAMP_MICRO);
            case ColumnType.DATE -> DateConstant.newInstance(number * 1_000L);
            case ColumnType.UUID -> new UuidConstant(number, 2);
            case ColumnType.IPv4 -> IPv4Constant.newInstance(number);
            case ColumnType.LONG256 -> new Long256Constant(number, 2, 3, 4);
            case ColumnType.LONG128 -> new Long128Constant(number, 2);
            case ColumnType.GEOHASH -> Constants.getGeoHashConstant(number, 5);
            case ColumnType.INTERVAL -> new IntervalConstant(number, number + 1, intervalType);
            case ColumnType.DECIMAL -> new Decimal64Constant(number, ColumnType.getDecimalType(10, 2));
            default -> Constants.getNullConstant(tag);
        };
    }

    private static boolean isUnbuildable(String[][] unbuildables, String signature) {
        for (String[] unbuildable : unbuildables) {
            if (unbuildable[0].equals(signature)) {
                return true;
            }
        }
        return false;
    }

    /**
     * What an audit found: a line per overload whose function differs from its declaration, or that builds when listed
     * unbuildable, or that no sample builds when not listed, and how many functions it checked over constants, over
     * runtime constants, and, of either, over a sub-query.
     */
    public static final class Result {
        public final StringSink failures = new StringSink();
        public int constantCount;
        public int cursorCount;
        public int runtimeConstantCount;
    }
}
