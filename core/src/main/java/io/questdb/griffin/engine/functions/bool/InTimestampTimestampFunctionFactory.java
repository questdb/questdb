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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.IntervalTextConstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.DateExpressionEvaluator;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.model.IntervalUtils.isInIntervals;

public class InTimestampTimestampFunctionFactory implements FunctionFactory {
    private static final int LIST_CONSTANT = 0;
    private static final int LIST_INTERVAL = 1;
    private static final int LIST_RUNTIME_CONSTANT = 2;
    private static final int LIST_VARIABLE = 3;
    private static final FiberLocal<StringSink> VETTED_SINK = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<LongList> VETTED_VALUES = new FiberLocal<>(LongList::new);
    private final boolean isLenient;

    public InTimestampTimestampFunctionFactory() {
        this(false);
    }

    private InTimestampTimestampFunctionFactory(boolean isLenient) {
        this.isLenient = isLenient;
    }

    public static boolean containsDateVariable(CharSequence seq) {
        return DateExpressionEvaluator.containsDateVariable(seq, 0, seq.length());
    }

    /**
     * The factory whose functions read text that spells no timestamp as NULL text, which an EXPIRE ROWS policy binds,
     * see {@link FunctionFactory#getPolicyVariant}.
     */
    @Override
    public FunctionFactory getPolicyVariant() {
        return isLenient ? this : new InTimestampTimestampFunctionFactory(true);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "in(NV)";
    }

    /**
     * Keeps a tick expression with date variables built: vetting it would compile it once more. The intervals the
     * binder parsed need no vetting.
     */
    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) throws SqlException {
        final int listKind = listKind(args, argPositions);
        if (listKind != LIST_CONSTANT) {
            return listKind != LIST_INTERVAL;
        }
        final int timestampType = ColumnType.getTimestampType(args.getQuick(0).getType());
        final IntervalSearch search = boundIntervalSearch(args, timestampType);
        if (search != null) {
            return search.getCompiledExpr() == null;
        }
        final LongList values = VETTED_VALUES.get();
        values.clear();
        if (!hasSingleText(args)) {
            parseElements(timestampType, args, argPositions, configuration, values);
            return true;
        }
        final CharSequence right = args.getQuick(1).getStrA(null);
        if (right != null && containsDateVariable(right)) {
            return false;
        }
        final StringSink sink = VETTED_SINK.get();
        sink.clear();
        IntervalUtils.parseTickExprAndIntersect(ColumnType.getTimestampDriver(timestampType), configuration, right, values, argPositions.getQuick(1), sink);
        return true;
    }

    /**
     * A single constant text after the key is the interval text {@code ts IN '2024-01'} searches, and each text element
     * of a longer TIMESTAMP list may spell an interval too.
     */
    @Override
    public boolean isIntervalSearch() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext) throws SqlException {
        final int listKind = listKind(args, argPositions);
        if (listKind == LIST_INTERVAL) {
            return new InTimestampIntervalFunctionFactory.Func(args.getQuick(0), args.getQuick(1));
        }

        boolean intervalSearch = hasSingleText(args);
        int timestampType = ColumnType.getTimestampType(args.getQuick(0).getType());
        assert ColumnType.isTimestamp(timestampType);
        if (listKind == LIST_CONSTANT) {
            final IntervalSearch search = boundIntervalSearch(args, timestampType);
            if (search != null) {
                final CompiledTickExpression compiledExpr = search.getCompiledExpr();
                return compiledExpr != null ? new EqTimestampCompiledTickExprFunction(args.getQuick(0), compiledExpr, timestampType)
                        : new EqTimestampStrConstantFunction(args.getQuick(0), search.getIntervals());
            }
            if (intervalSearch) {
                Function rightFn = args.getQuick(1);
                CharSequence right = rightFn.getStrA(null);
                if (right != null && DateExpressionEvaluator.containsDateVariable(right, 0, right.length())) {
                    TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                    CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                            driver, configuration, right, 0, right.length(), argPositions.getQuick(1));
                    return new EqTimestampCompiledTickExprFunction(args.getQuick(0), compiled, timestampType);
                }
                final EqTimestampStrConstantFunction func = new EqTimestampStrConstantFunction(
                        args.getQuick(0),
                        timestampType,
                        right,
                        argPositions.getQuick(1),
                        configuration
                );
                if (func.intervals.size() == 0) {
                    // The expression holds no instant, e.g. '2024-01-06#workday', where the day
                    // filter drops the only day, a Saturday. No row matches, NULL included. A
                    // constant lets the parser fold the enclosing AND, OR and NOT, and lets the
                    // code generator skip the scan or the filter.
                    Misc.free(func);
                    return BooleanConstant.FALSE;
                }
                return func;
            }
            final LongList values = new LongList(args.size() - 1);
            if (parseElements(timestampType, args, argPositions, configuration, values)) {
                return new EqTimestampStrConstantFunction(args.getQuick(0), values);
            }
            return new InTimestampConstFunction(args.getQuick(0), values);
        }

        if (listKind == LIST_RUNTIME_CONSTANT) {
            if (intervalSearch) {
                return new InTimestampRuntimeConstIntervalFunction(
                        args.getQuick(0),
                        args.getQuick(1),
                        args.getQuick(0).getType(),
                        argPositions.getQuick(1),
                        isLenient
                );

            }
            return new InTimestampManyRuntimeConstantsFunction(new ObjList<>(args), new IntList(argPositions), timestampType, isLenient);
        }

        if (intervalSearch) {
            return new EqTimestampStrFunction(args.get(0), args.get(1), args.get(0).getType(), configuration);
        }

        // have to copy, args is mutable
        return new InTimestampVarFunction(new ObjList<>(args), new IntList(argPositions), timestampType, isLenient);
    }

    /**
     * Adds the element's value at the column's precision; an element no column value equals adds nothing. Text that
     * spells no timestamp fails at {@code position}, see {@link IntervalUtils#parseTimestampText}, or, when
     * {@code isLenient}, adds what NULL text does.
     */
    private static void addElement(LongList values, Function func, Record rec, TimestampDriver driver, int position, boolean isLenient) {
        switch (ColumnType.tagOf(func.getType())) {
            case ColumnType.DATE -> values.add(driver.fromDate(func.getDate(rec)));
            case ColumnType.TIMESTAMP -> addValue(values, func.getTimestamp(rec), func.getType(), driver);
            case ColumnType.LONG, ColumnType.INT -> values.add(func.getTimestamp(rec));
            case ColumnType.STRING, ColumnType.SYMBOL -> {
                final CharSequence text = func.getStrA(rec);
                final int textTimestampType = IntervalUtils.timestampTextType(driver, text);
                if (isLenient) {
                    final long value = parseTextQuiet(text, textTimestampType);
                    addValue(values, value, value == Numbers.LONG_NULL ? driver.getTimestampType() : textTimestampType, driver);
                } else {
                    addValue(values, IntervalUtils.parseTimestampText(driver, textTimestampType, text, func.getType(), position), textTimestampType, driver);
                }
            }
            case ColumnType.VARCHAR -> {
                final Utf8Sequence text = func.getVarcharA(rec);
                final int textTimestampType = IntervalUtils.timestampTextType(driver, text);
                if (isLenient) {
                    final long value = parseTextQuiet(text, textTimestampType);
                    addValue(values, value, value == Numbers.LONG_NULL ? driver.getTimestampType() : textTimestampType, driver);
                } else {
                    addValue(values, IntervalUtils.parseTimestampText(driver, textTimestampType, text, position), textTimestampType, driver);
                }
            }
            default -> values.add(Numbers.LONG_NULL);
        }
    }

    private static void addValue(LongList values, long value, int type, TimestampDriver driver) {
        if (driver.isExactFrom(value, type)) {
            values.add(driver.ceilFrom(value, type));
        }
    }

    /**
     * The intervals the binder parsed from the text of an interval search at the key's precision, or null when the
     * right operand carries none, as in a call the legacy planner builds.
     */
    private static @Nullable IntervalSearch boundIntervalSearch(ObjList<Function> args, int timestampType) {
        if (args.size() == 2 && args.getQuick(1) instanceof IntervalTextConstant text) {
            final IntervalSearch search = text.getIntervalSearch();
            assert search.getTimestampType() == timestampType : "interval search parsed at another precision";
            return search;
        }
        return null;
    }

    /**
     * Sorts the elements of an IN list, the arguments after its key: the intervals of the text elements that spell
     * intervals, which the binder parsed, see {@link IntervalTextConstant}, go to {@code elementIntervals} as one sorted
     * union, and the indexes of the other elements, which read as instants, to {@code pointIndexes}.
     */
    private static void collectElementIntervals(ObjList<Function> args, LongList elementIntervals, IntList pointIndexes) {
        for (int i = 1, n = args.size(); i < n; i++) {
            if (args.getQuick(i) instanceof IntervalTextConstant text) {
                elementIntervals.add(text.getIntervalSearch().getIntervals());
            } else {
                pointIndexes.add(i);
            }
        }
        IntervalUtils.sortAndUnionInPlace(elementIntervals, 0);
    }

    private static boolean hasSingleText(ObjList<Function> args) {
        if (args.size() != 2) {
            return false;
        }
        Function rightFn = args.getQuick(1);
        return ColumnType.isVarcharOrString(rightFn.getType());
    }

    /**
     * Whether the element equals {@code ts}. Text that spells no timestamp fails at {@code position}, or, when
     * {@code isLenient}, equals what NULL text does.
     */
    private static boolean isElementEqual(Function func, Record rec, long ts, TimestampDriver driver, int position, boolean isLenient) {
        return switch (ColumnType.tagOf(func.getType())) {
            case ColumnType.DATE -> driver.fromDate(func.getDate(rec)) == ts;
            case ColumnType.TIMESTAMP -> isValueEqual(func.getTimestamp(rec), func.getType(), ts, driver);
            case ColumnType.LONG, ColumnType.INT -> func.getTimestamp(rec) == ts;
            case ColumnType.STRING, ColumnType.SYMBOL -> {
                final CharSequence text = func.getStrA(rec);
                final int textTimestampType = IntervalUtils.timestampTextType(driver, text);
                if (isLenient) {
                    final long value = parseTextQuiet(text, textTimestampType);
                    yield isValueEqual(value, value == Numbers.LONG_NULL ? driver.getTimestampType() : textTimestampType, ts, driver);
                }
                yield isValueEqual(IntervalUtils.parseTimestampText(driver, textTimestampType, text, func.getType(), position), textTimestampType, ts, driver);
            }
            case ColumnType.VARCHAR -> {
                final Utf8Sequence text = func.getVarcharA(rec);
                final int textTimestampType = IntervalUtils.timestampTextType(driver, text);
                if (isLenient) {
                    final long value = parseTextQuiet(text, textTimestampType);
                    yield isValueEqual(value, value == Numbers.LONG_NULL ? driver.getTimestampType() : textTimestampType, ts, driver);
                }
                yield isValueEqual(IntervalUtils.parseTimestampText(driver, textTimestampType, text, position), textTimestampType, ts, driver);
            }
            default -> ts == Numbers.LONG_NULL;
        };
    }


    private static boolean isValueEqual(long value, int type, long ts, TimestampDriver driver) {
        return driver.ceilFrom(value, type) == ts && driver.floorFrom(value, type) == ts;
    }

    /**
     * The kind of IN list the call builds over: an INTERVAL element, constants, constants mixed with runtime
     * constants, or anything else. Raises the error for any element that does not compare with TIMESTAMP.
     */
    private static int listKind(ObjList<Function> args, IntList argPositions) throws SqlException {
        if (args.size() == 2 && ColumnType.isInterval(args.getQuick(1).getType())) {
            return LIST_INTERVAL;
        }
        boolean allConst = true;
        boolean allRuntimeConst = true;
        for (int i = 1, n = args.size(); i < n; i++) {
            Function func = args.getQuick(i);
            switch (ColumnType.tagOf(func.getType())) {
                case ColumnType.NULL:
                case ColumnType.DATE:
                case ColumnType.TIMESTAMP:
                case ColumnType.LONG:
                case ColumnType.INT:
                case ColumnType.STRING:
                case ColumnType.SYMBOL:
                case ColumnType.VARCHAR:
                case ColumnType.UNDEFINED:
                    break;
                default:
                    throw SqlException.position(argPositions.getQuick(i))
                            .put("cannot compare TIMESTAMP with type ")
                            .put(ColumnType.nameOf(func.getType()));
            }
            if (!func.isConstant()) {
                allConst = false;

                // allRuntimeConst can mean a mix of constants and runtime constants
                if (!func.isRuntimeConstant()) {
                    allRuntimeConst = false;
                }
            }
        }
        return allConst ? LIST_CONSTANT : allRuntimeConst ? LIST_RUNTIME_CONSTANT : LIST_VARIABLE;
    }

    /**
     * The value of the text at the precision it spells, or NULL for text that spells no timestamp. A failed parse
     * throws only the flyweight {@link NumericException}.
     */
    private static long parseTextQuiet(@Nullable CharSequence text, int textTimestampType) {
        try {
            return IntervalUtils.parseTimestampText(textTimestampType, text);
        } catch (NumericException e) {
            return Numbers.LONG_NULL;
        }
    }

    private static long parseTextQuiet(@Nullable Utf8Sequence text, int textTimestampType) {
        try {
            return ColumnType.getTimestampDriver(textTimestampType).parseFloorLiteral(text);
        } catch (NumericException e) {
            return Numbers.LONG_NULL;
        }
    }

    /**
     * Parses the elements of a constant list into its sorted values. When an element is text that spells intervals
     * rather than a timestamp, which carries the intervals the binder parsed, see {@link IntervalTextConstant}, the list
     * holds instead the union of the element intervals, each value spelling the interval of itself, and the method
     * returns true.
     */
    private static boolean parseElements(
            int timestampType,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            LongList res
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        LongList intervals = null;
        LongList parsed = null;
        StringSink sink = null;
        for (int i = 1, n = args.size(); i < n; i++) {
            final Function func = args.getQuick(i);
            if (func instanceof IntervalTextConstant text) {
                if (intervals == null) {
                    intervals = new LongList();
                }
                intervals.add(text.getIntervalSearch().getIntervals());
                continue;
            }
            switch (ColumnType.tagOf(func.getType())) {
                case ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.LONG, ColumnType.INT, ColumnType.STRING,
                     ColumnType.SYMBOL, ColumnType.NULL, ColumnType.VARCHAR -> {
                }
                default -> throw SqlException.inconvertibleTypes(argPositions.getQuick(i), func.getType(),
                        ColumnType.nameOf(func.getType()), timestampType,
                        ColumnType.nameOf(timestampType));
            }
            try {
                addElement(res, func, null, driver, argPositions.getQuick(i), false);
            } catch (ImplicitCastException e) {
                // the element of a call the legacy planner builds carries no intervals, see IntervalTextConstant
                final CharSequence text = func.getStrA(null);
                if (intervals == null) {
                    intervals = new LongList();
                }
                if (parsed == null) {
                    parsed = new LongList();
                    sink = new StringSink();
                }
                if (text == null || !parseLegacyIntervalElement(driver, configuration, text, parsed, sink)) {
                    throw SqlException.invalidDate(text, argPositions.getQuick(i));
                }
                intervals.add(parsed);
            }
        }
        if (intervals == null) {
            res.sort();
            return false;
        }
        for (int i = 0, n = res.size(); i < n; i++) {
            intervals.add(res.getQuick(i), res.getQuick(i));
        }
        IntervalUtils.sortAndUnionInPlace(intervals, 0);
        res.clear();
        res.add(intervals);
        return true;
    }

    // Parses into out, which it clears first, the intervals a text element of a list the legacy planner builds spells;
    // false when the text spells no interval free of date variables.
    private static boolean parseLegacyIntervalElement(TimestampDriver driver, CairoConfiguration configuration, CharSequence text, LongList out, StringSink sink) {
        out.clear();
        if (DateExpressionEvaluator.containsDateVariable(text, 0, text.length())) {
            return false;
        }
        try {
            IntervalUtils.parseTickExpr(driver, configuration, text, 0, text.length(), 0, out, sink, true, driver.getTimestampType());
            return true;
        } catch (SqlException e) {
            out.clear();
            return false;
        }
    }

    private static class EqTimestampCompiledTickExprFunction extends NegatableBooleanFunction implements UnaryFunction {
        private final CompiledTickExpression compiledExpr;
        private final LongList intervals = new LongList();
        private final Function left;
        private final int timestampType;

        public EqTimestampCompiledTickExprFunction(Function left, CompiledTickExpression compiledExpr, int timestampType) {
            this.left = left;
            this.compiledExpr = compiledExpr;
            this.timestampType = timestampType;
        }

        @Override
        public Function getArg() {
            return left;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isInIntervals(intervals, left.getTimestamp(rec));
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            UnaryFunction.super.init(symbolTableSource, executionContext);
            intervals.clear();
            compiledExpr.evaluate(intervals, executionContext.getNow(timestampType));
        }

        /**
         * The intervals follow the clock, so a constant key makes the IN constant within an execution only, never a
         * value to fold before {@link #init} evaluates them.
         */
        @Override
        public boolean isConstant() {
            return false;
        }

        @Override
        public boolean isRuntimeConstant() {
            return left.isConstant() || left.isRuntimeConstant();
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(left);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(intervals);
        }
    }

    private static class EqTimestampStrConstantFunction extends NegatableBooleanFunction implements UnaryFunction {
        private final LongList intervals = new LongList();
        private final Function left;

        public EqTimestampStrConstantFunction(Function left, LongList intervals) {
            this.left = left;
            this.intervals.add(intervals);
        }

        public EqTimestampStrConstantFunction(
                Function left,
                int leftTimestampType,
                CharSequence right,
                int rightPosition,
                CairoConfiguration configuration
        ) throws SqlException {
            this.left = left;
            final StringSink sink = new StringSink();
            IntervalUtils.parseTickExprAndIntersect(ColumnType.getTimestampDriver(leftTimestampType), configuration, right, intervals, rightPosition, sink);
        }

        @Override
        public Function getArg() {
            return left;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isInIntervals(intervals, left.getTimestamp(rec));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(left);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(intervals);
        }
    }

    private static class EqTimestampStrFunction extends NegatableBooleanFunction implements BinaryFunction {
        private final CairoConfiguration configuration;
        private final LongList intervals = new LongList();
        private final int keyType;
        private final Function left;
        private final Function right;
        private final StringSink sink = new StringSink();

        public EqTimestampStrFunction(Function left, Function right, int keyType, CairoConfiguration configuration) {
            this.left = left;
            this.right = right;
            this.keyType = keyType;
            this.configuration = configuration;
        }

        @Override
        public boolean getBool(Record rec) {
            long ts = left.getTimestamp(rec);
            if (ts == Numbers.LONG_NULL) {
                return negated;
            }
            CharSequence timestampAsString = right.getStrA(rec);
            if (timestampAsString == null) {
                return negated;
            }
            intervals.clear();
            try {
                // we are ignoring exception contents here, so we do not need the exact position
                IntervalSearch.parseIntervals(keyType, configuration, timestampAsString, false, 0, intervals, sink);
            } catch (SqlException e) {
                return negated;
            }
            return negated != isInIntervals(intervals, ts);
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(left);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(right);
        }
    }

    private static class InTimestampConstFunction extends NegatableBooleanFunction implements UnaryFunction {
        private final LongList inList;
        private final Function tsFunc;

        public InTimestampConstFunction(Function tsFunc, LongList longList) {
            this.tsFunc = tsFunc;
            this.inList = longList;
        }

        @Override
        public Function getArg() {
            return tsFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            long ts = tsFunc.getTimestamp(rec);
            return negated != inList.binarySearch(ts, Vect.BIN_SEARCH_SCAN_UP) >= 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(tsFunc);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(inList);
        }
    }

    /**
     * An IN list of constants and runtime constants. A text element that spells intervals searches the intervals the
     * binder parsed, see {@link IntervalTextConstant}, and any other element the instant {@link #addElement} reads when
     * the cursor opens, which merges both into one sorted list of intervals for the rows to search.
     */
    private static class InTimestampManyRuntimeConstantsFunction extends NegatableBooleanFunction
            implements MultiArgFunction {
        private final ObjList<Function> args;
        private final TimestampDriver driver;
        // the intervals of the elements that spell intervals, which hold for every execution
        private final LongList elementIntervals = new LongList();
        private final LongList intervals = new LongList();
        private final boolean isLenient;
        // the indexes of the elements that read as instants
        private final IntList pointIndexes = new IntList();
        private final LongList points = new LongList();
        private final IntList positions;

        public InTimestampManyRuntimeConstantsFunction(ObjList<Function> args, IntList positions, int timestampType, boolean isLenient) {
            this.args = args;
            this.positions = positions;
            this.driver = ColumnType.getTimestampDriver(timestampType);
            this.isLenient = isLenient;
            collectElementIntervals(args, elementIntervals, pointIndexes);
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != isInIntervals(intervals, args.getQuick(0).getTimestamp(rec));
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext)
                throws SqlException {
            MultiArgFunction.super.init(symbolTableSource, executionContext);
            points.clear();
            for (int i = 0, n = pointIndexes.size(); i < n; i++) {
                final int index = pointIndexes.getQuick(i);
                addElement(points, args.getQuick(index), null, driver, positions.getQuick(index), isLenient);
            }
            intervals.clear();
            intervals.add(elementIntervals);
            for (int i = 0, n = points.size(); i < n; i++) {
                intervals.add(points.getQuick(i), points.getQuick(i));
            }
            IntervalUtils.sortAndUnionInPlace(intervals, 0);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(args.getQuick(0));
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ");
            sink.val(args, 1);
        }
    }

    private static class InTimestampRuntimeConstIntervalFunction extends NegatableBooleanFunction
            implements BinaryFunction {
        private final Function intervalFunc;
        private final int intervalFuncPos;
        private final LongList intervals = new LongList();
        private final boolean isLenient;
        private final int keyType;
        private final Function left;
        private final StringSink sink = new StringSink();

        public InTimestampRuntimeConstIntervalFunction(Function left, Function intervalFunc, int keyType, int intervalFuncPos, boolean isLenient) {
            this.left = left;
            this.intervalFunc = intervalFunc;
            this.intervalFuncPos = intervalFuncPos;
            this.keyType = keyType;
            this.isLenient = isLenient;
        }

        /**
         * NULL text searches NULL, as {@link IntervalSearch} reads constant text: its intervals hold the NULL point
         * alone, and the intervals of any other text never hold it.
         */
        @Override
        public boolean getBool(Record rec) {
            return negated != isInIntervals(intervals, left.getTimestamp(rec));
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return intervalFunc;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext)
                throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            intervals.clear();
            // This is a specific function, which accepts "in interval" as bind variable.
            // For this reason, only STRING and VARCHAR bind variables are supported. Other
            // types,
            // such as INT, LONG etc. will require two or move values to represent the
            // interval
            switch (intervalFunc.getType()) {
                case ColumnType.STRING:
                case ColumnType.VARCHAR:
                    final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
                    try {
                        IntervalSearch.parseIntervals(keyType, configuration, intervalFunc.getStrA(null), false, intervalFuncPos, intervals, sink);
                    } catch (SqlException e) {
                        if (!isLenient) {
                            throw e;
                        }
                        // text that spells no interval searches what NULL text does
                        intervals.clear();
                        IntervalSearch.parseIntervals(keyType, configuration, null, false, intervalFuncPos, intervals, sink);
                    }
                    break;
                default:
                    throw SqlException
                            .$(intervalFuncPos, "unsupported bind variable type [")
                            .put(ColumnType.nameOf(intervalFunc.getType()))
                            .put("] expected one of [STRING or VARCHAR]");
            }
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(left);
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ").val(intervalFunc);
        }
    }

    /**
     * An IN list with an element that varies by row. A text element that spells intervals searches the intervals the
     * binder parsed, see {@link IntervalTextConstant}, and any other element the instant {@link #isElementEqual} reads
     * from the row.
     */
    private static class InTimestampVarFunction extends NegatableBooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;
        private final TimestampDriver driver;
        // the intervals of the elements that spell intervals
        private final LongList elementIntervals = new LongList();
        private final boolean isLenient;
        // the indexes of the elements that read as instants
        private final IntList pointIndexes = new IntList();
        private final IntList positions;

        public InTimestampVarFunction(ObjList<Function> args, IntList positions, int timestampType, boolean isLenient) {
            this.args = args;
            this.positions = positions;
            this.driver = ColumnType.getTimestampDriver(timestampType);
            this.isLenient = isLenient;
            collectElementIntervals(args, elementIntervals, pointIndexes);
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            final long ts = args.getQuick(0).getTimestamp(rec);
            return negated != (isInIntervals(elementIntervals, ts) || isPointEqual(rec, ts));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(args.getQuick(0));
            if (negated) {
                sink.val(" not");
            }
            sink.val(" in ");
            sink.val(args, 1);
        }

        private boolean isPointEqual(Record rec, long ts) {
            for (int i = 0, n = pointIndexes.size(); i < n; i++) {
                final int index = pointIndexes.getQuick(i);
                if (isElementEqual(args.getQuick(index), rec, ts, driver, positions.getQuick(index), isLenient)) {
                    return true;
                }
            }
            return false;
        }
    }
}
