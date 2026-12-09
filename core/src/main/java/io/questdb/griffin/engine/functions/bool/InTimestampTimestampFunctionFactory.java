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
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.IntervalTextConstant;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.DateExpressionEvaluator;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Vect;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.model.IntervalUtils.isInIntervals;

public class InTimestampTimestampFunctionFactory implements FunctionFactory {
    private static final FiberLocal<TextElementReader> CONSTANT_TEXT_READER = new FiberLocal<>(TextElementReader::new);
    private static final int LIST_CONSTANT = 0;
    private static final int LIST_INTERVAL = 1;
    private static final int LIST_RUNTIME_CONSTANT = 2;
    private static final int LIST_VARIABLE = 3;
    private static final FiberLocal<LongList> VETTED_VALUES = new FiberLocal<>(LongList::new);
    private final boolean isLenient;

    public InTimestampTimestampFunctionFactory() {
        this(false);
    }

    private InTimestampTimestampFunctionFactory(boolean isLenient) {
        this.isLenient = isLenient;
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int listKind = boundListKind(args, argPositions);
        if (listKind != LIST_CONSTANT) {
            return null;
        }
        final int keyType = args.getQuick(0).getDataType();
        if (args.size() == 2 && args.getQuick(1) instanceof ConstantExpression c && c.getIntervalSearch() != null) {
            final IntervalSearch search = c.getIntervalSearch();
            if (search.getCompiledExpr() == null && search.getIntervals().size() == 0) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
            return null;
        }
        if (IntervalSearch.isSingleIntervalText(args.size(), args.getQuick(1).getDataType())) {
            final ConstantExpression rightExpr = (ConstantExpression) args.getQuick(1);
            final CharSequence right = rightExpr.getText();
            final int timestampType = ColumnType.getTimestampType(keyType);
            if (right != null && containsDateVariable(right)) {
                IntervalUtils.compileTickExpr(
                        ColumnType.getTimestampDriver(timestampType),
                        configuration,
                        right,
                        0,
                        right.length(),
                        argPositions.getQuick(1)
                );
                return null;
            }
            final LongList values = VETTED_VALUES.get();
            values.clear();
            IntervalUtils.parseTickExprAndIntersect(
                    ColumnType.getTimestampDriver(timestampType),
                    configuration,
                    right,
                    values,
                    argPositions.getQuick(1),
                    Misc.getThreadLocalSink()
            );
            if (values.size() == 0) {
                return bindContext.nextConstant().ofBoolean(false, position);
            }
            return null;
        }
        final LongList values = VETTED_VALUES.get();
        values.clear();
        final TextElementReader reader = CONSTANT_TEXT_READER.get();
        for (int i = 1, n = args.size(); i < n; i++) {
            final ConstantExpression elem = (ConstantExpression) args.getQuick(i);
            if (elem.getIntervalSearch() != null) {
                continue;
            }
            switch (ColumnType.tagOf(elem.getDataType())) {
                case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR ->
                        reader.read(keyType, configuration, elem.getText(), argPositions.getQuick(i), values);
                default -> {
                }
            }
        }
        return null;
    }

    /**
     * Each element is compared with the key.
     */
    @Override
    public int getComparedTimestampIndex(int index) {
        return index > 0 ? 0 : -1;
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
     * An element matches the key only when it spells the key's value.
     */
    @Override
    public TemporalReading getTemporalReading(int index) {
        return TemporalReading.EXACT;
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
        final int keyType = args.getQuick(0).getType();
        final IntervalSearch search = boundIntervalSearch(args, ColumnType.getTimestampType(keyType));
        if (search != null) {
            return search.getCompiledExpr() == null;
        }
        // the binder attaches the intervals of a single text, which only a call the legacy planner builds lacks, and the
        // legacy planner constructs every call
        assert !IntervalSearch.isSingleIntervalText(args.size(), args.getQuick(1).getType()) : "single interval text without its search";
        final LongList values = VETTED_VALUES.get();
        values.clear();
        parseElements(keyType, args, argPositions, configuration, values, CONSTANT_TEXT_READER.get());
        return true;
    }

    /**
     * A single STRING or VARCHAR text after the key is the interval text {@code ts IN '2024-01'} searches, and each text
     * element of a longer list may spell intervals too, see {@link IntervalSearch#parseElement}.
     */
    @Override
    public boolean isIntervalSearch() {
        return true;
    }

    @Override
    public boolean isMembershipTest() {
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

        final Function key = args.getQuick(0);
        final int keyType = key.getType();
        final int timestampType = ColumnType.getTimestampType(keyType);
        assert ColumnType.isTimestamp(timestampType);
        final boolean isSingleText = IntervalSearch.isSingleIntervalText(args.size(), args.getQuick(1).getType());
        if (listKind == LIST_CONSTANT) {
            final IntervalSearch search = boundIntervalSearch(args, timestampType);
            if (search != null) {
                final CompiledTickExpression compiledExpr = search.getCompiledExpr();
                Misc.free(args.getQuick(1));
                return compiledExpr != null ? new EqTimestampCompiledTickExprFunction(key, compiledExpr, timestampType)
                        : new EqTimestampStrConstantFunction(key, search.getIntervals());
            }
            if (isSingleText) {
                // the text of a call the legacy planner builds, which carries no intervals, see IntervalTextConstant
                final CharSequence right = args.getQuick(1).getStrA(null);
                if (right != null && containsDateVariable(right)) {
                    final CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                            ColumnType.getTimestampDriver(timestampType), configuration, right, 0, right.length(), argPositions.getQuick(1));
                    Misc.free(args.getQuick(1));
                    return new EqTimestampCompiledTickExprFunction(key, compiled, timestampType);
                }
                final EqTimestampStrConstantFunction func = new EqTimestampStrConstantFunction(
                        key,
                        timestampType,
                        right,
                        argPositions.getQuick(1),
                        configuration
                );
                Misc.free(args.getQuick(1));
                if (func.intervals.size() == 0) {
                    // The expression holds no instant, e.g. '2024-01-06#workday', where the day
                    // filter drops the only day, a Saturday. No row matches, NULL included.
                    Misc.free(func);
                    return BooleanConstant.FALSE;
                }
                return func;
            }
            final LongList values = new LongList(args.size() - 1);
            final boolean hasIntervals = parseElements(keyType, args, argPositions, configuration, values, CONSTANT_TEXT_READER.get());
            for (int i = 1, n = args.size(); i < n; i++) {
                Misc.free(args.getQuick(i));
            }
            if (hasIntervals) {
                return new EqTimestampStrConstantFunction(key, values);
            }
            return new InTimestampConstFunction(key, values);
        }

        if (listKind == LIST_RUNTIME_CONSTANT) {
            if (isSingleText) {
                return new InTimestampRuntimeConstIntervalFunction(key, args.getQuick(1), keyType, argPositions.getQuick(1), isLenient);
            }
            return new InTimestampManyRuntimeConstantsFunction(new ObjList<>(args), new IntList(argPositions), keyType, configuration, isLenient);
        }

        if (isSingleText) {
            return new EqTimestampStrFunction(key, args.getQuick(1), keyType, configuration);
        }

        // have to copy, args is mutable
        return new InTimestampVarFunction(new ObjList<>(args), new IntList(argPositions), keyType, configuration, isLenient);
    }

    /**
     * Appends to {@code out} what the element spells for a key of {@code keyType}, at the precision of the key's
     * intervals: the point of its value, nothing for a value no key value equals, or the intervals of text, see
     * {@link TextElementReader}.
     */
    private static void addElement(
            LongList out,
            Function func,
            Record rec,
            int keyType,
            CairoConfiguration configuration,
            int position,
            boolean isLenient,
            TextElementReader reader
    ) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(keyType));
        switch (ColumnType.tagOf(func.getType())) {
            case ColumnType.DATE -> addPoint(out, driver.fromDate(func.getDate(rec)));
            case ColumnType.TIMESTAMP -> {
                final long value = func.getTimestamp(rec);
                if (driver.isExactFrom(value, func.getType())) {
                    addPoint(out, driver.ceilFrom(value, func.getType()));
                }
            }
            case ColumnType.LONG, ColumnType.INT -> addPoint(out, func.getTimestamp(rec));
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR ->
                    reader.read(keyType, configuration, func, rec, position, isLenient, out);
            default -> addPoint(out, Numbers.LONG_NULL);
        }
    }

    private static void addPoint(LongList out, long value) {
        out.add(value, value);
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
     * union, and the indexes of the other elements to {@code pointIndexes}.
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

    private static boolean containsDateVariable(CharSequence seq) {
        return DateExpressionEvaluator.containsDateVariable(seq, 0, seq.length());
    }

    private static int boundListKind(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        if (args.size() == 2 && ColumnType.isInterval(args.getQuick(1).getDataType())) {
            return LIST_INTERVAL;
        }
        boolean allConst = true;
        boolean allRuntimeConst = true;
        for (int i = 1, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            final int type = arg.getDataType();
            switch (ColumnType.tagOf(type)) {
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
                            .put(ColumnType.nameOf(type));
            }
            if (!(arg instanceof ConstantExpression)) {
                allConst = false;
                if (!arg.isRuntimeConstant()) {
                    allRuntimeConst = false;
                }
            }
        }
        return allConst ? LIST_CONSTANT : allRuntimeConst ? LIST_RUNTIME_CONSTANT : LIST_VARIABLE;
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
     * Parses the elements of a constant list into its sorted values. When an element spells intervals, the intervals
     * the binder parsed, see {@link IntervalTextConstant}, or those the text of an element of a call the legacy planner
     * builds spells, see {@link TextElementReader}, the list holds instead the union of the intervals, each value
     * spelling the interval of itself, and the method returns true.
     */
    private static boolean parseElements(
            int keyType,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            LongList res,
            TextElementReader reader
    ) throws SqlException {
        boolean hasIntervals = false;
        for (int i = 1, n = args.size(); i < n; i++) {
            final Function func = args.getQuick(i);
            if (func instanceof IntervalTextConstant text) {
                res.add(text.getIntervalSearch().getIntervals());
                hasIntervals = true;
                continue;
            }
            switch (ColumnType.tagOf(func.getType())) {
                case ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.LONG, ColumnType.INT, ColumnType.NULL ->
                        addElement(
                                res, func, null, keyType, configuration, argPositions.getQuick(i), false, reader);
                case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR ->
                        hasIntervals |= reader.read(keyType, configuration, func.getStrA(null), argPositions.getQuick(i), res);
                default -> throw new IllegalStateException("an IN element of a type listKind() rejects");
            }
        }
        if (hasIntervals) {
            IntervalUtils.sortAndUnionInPlace(res, 0);
            return true;
        }
        int points = 0;
        for (int i = 0, n = res.size(); i < n; i += 2) {
            res.setQuick(points++, res.getQuick(i));
        }
        res.setPos(points);
        res.sort();
        return false;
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

        // the text of a call the legacy planner builds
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

    /**
     * An interval IN over text that varies by row, which it parses for each row as constant text parses: NULL text
     * searches NULL, see {@link IntervalSearch#parseIntervals}, and text that spells no interval matches no row.
     */
    private static class EqTimestampStrFunction extends NegatableBooleanFunction implements BinaryFunction {
        private final CairoConfiguration configuration;
        private final ComparedInstant instant = new ComparedInstant();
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
            intervals.clear();
            try {
                // we are ignoring exception contents here, so we do not need the exact position
                IntervalSearch.parseIntervals(keyType, configuration, right.getStrA(rec), 0, instant, intervals, sink);
            } catch (SqlException e) {
                return negated;
            }
            return negated != isInIntervals(intervals, left.getTimestamp(rec));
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
     * binder parsed, see {@link IntervalTextConstant}, and any other element what {@link #addElement} reads when the
     * cursor opens, into one sorted list of intervals for the rows to search.
     */
    private static class InTimestampManyRuntimeConstantsFunction extends NegatableBooleanFunction
            implements MultiArgFunction {
        private final ObjList<Function> args;
        private final CairoConfiguration configuration;
        // the intervals of the elements that spell intervals, which hold for every execution
        private final LongList elementIntervals = new LongList();
        private final LongList intervals = new LongList();
        private final boolean isLenient;
        private final int keyType;
        // the indexes of the elements read when the cursor opens
        private final IntList pointIndexes = new IntList();
        private final IntList positions;
        private final TextElementReader reader = new TextElementReader();

        public InTimestampManyRuntimeConstantsFunction(
                ObjList<Function> args,
                IntList positions,
                int keyType,
                CairoConfiguration configuration,
                boolean isLenient
        ) {
            this.args = args;
            this.positions = positions;
            this.keyType = keyType;
            this.configuration = configuration;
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
            intervals.clear();
            intervals.add(elementIntervals);
            for (int i = 0, n = pointIndexes.size(); i < n; i++) {
                final int index = pointIndexes.getQuick(i);
                addElement(intervals, args.getQuick(index), null, keyType, configuration, positions.getQuick(index), isLenient, reader);
            }
            IntervalUtils.sortAndUnionInPlace(intervals, 0);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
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
        private final ComparedInstant instant = new ComparedInstant();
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
                        IntervalSearch.parseIntervals(keyType, configuration, intervalFunc.getStrA(null), intervalFuncPos, instant, intervals, sink);
                    } catch (SqlException e) {
                        if (!isLenient) {
                            throw e;
                        }
                        // text that spells no interval searches what NULL text does
                        intervals.clear();
                        IntervalSearch.parseIntervals(keyType, configuration, null, intervalFuncPos, instant, intervals, sink);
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
     * binder parsed, see {@link IntervalTextConstant}, and any other element what {@link #addElement} reads from the
     * row.
     */
    private static class InTimestampVarFunction extends NegatableBooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;
        private final CairoConfiguration configuration;
        // the intervals of the elements that spell intervals
        private final LongList elementIntervals = new LongList();
        private final boolean isLenient;
        private final int keyType;
        // what an element read from the row matches
        private final LongList matched = new LongList();
        // the indexes of the elements read from each row
        private final IntList pointIndexes = new IntList();
        private final IntList positions;
        private final TextElementReader reader = new TextElementReader();

        public InTimestampVarFunction(ObjList<Function> args, IntList positions, int keyType, CairoConfiguration configuration, boolean isLenient) {
            this.args = args;
            this.positions = positions;
            this.keyType = keyType;
            this.configuration = configuration;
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
            return negated != (isInIntervals(elementIntervals, ts) || isElementMatched(rec, ts));
        }

        @Override
        public boolean isThreadSafe() {
            return false;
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

        private boolean isElementMatched(Record rec, long ts) {
            for (int i = 0, n = pointIndexes.size(); i < n; i++) {
                final int index = pointIndexes.getQuick(i);
                matched.clear();
                addElement(matched, args.getQuick(index), rec, keyType, configuration, positions.getQuick(index), isLenient, reader);
                if (isInIntervals(matched, ts)) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Reads the text of an element of a list that the list reads itself, which the binder has not read: runtime text,
     * and the text of a call the legacy planner builds, by the rule the binder reads a literal element by, see
     * {@link IntervalSearch#parseElement}, so the text and the same text written as a literal read alike. It keeps the
     * state the reading reuses, so a list reads its elements without allocating.
     */
    private static final class TextElementReader {
        private final ComparedInstant instant = new ComparedInstant();
        private final StringSink sink = new StringSink();
        private final StringSink utf16Sink = new StringSink();

        /**
         * Appends to {@code out} what the text spells for a key of {@code keyType}: the point of its instant, see
         * {@link IntervalSearch#addInstant}, or its intervals.
         *
         * @return true when the text spells intervals
         * @throws SqlException at {@code position} when the text spells neither
         */
        boolean read(int keyType, CairoConfiguration configuration, @Nullable CharSequence text, int position, LongList out) throws SqlException {
            if (IntervalSearch.parseElement(keyType, configuration, text, position, instant, out, sink)) {
                IntervalSearch.addInstant(keyType, instant, out);
                return false;
            }
            return true;
        }

        /**
         * Appends to {@code out} what the text element spells when the list runs, see
         * {@link #read(int, CairoConfiguration, CharSequence, int, LongList)}. Text that spells neither an instant nor
         * intervals fails with {@code inconvertible value} at {@code position}, or, when {@code isLenient}, reads as
         * NULL text.
         */
        void read(int keyType, CairoConfiguration configuration, Function func, Record rec, int position, boolean isLenient, LongList out) {
            final CharSequence text = textOf(func, rec);
            final int size = out.size();
            try {
                read(keyType, configuration, text, position, out);
            } catch (SqlException | ImplicitCastException e) {
                out.setPos(size);
                if (!isLenient) {
                    throw ImplicitCastException.inconvertibleValue(text, func.getType(), keyType).position(position);
                }
                addPoint(out, Numbers.LONG_NULL);
            }
        }

        private @Nullable CharSequence textOf(Function func, Record rec) {
            if (!ColumnType.isVarchar(func.getType())) {
                return func.getStrA(rec);
            }
            final Utf8Sequence text = func.getVarcharA(rec);
            if (text == null || text.isAscii()) {
                return text == null ? null : text.asAsciiCharSequence();
            }
            utf16Sink.clear();
            Utf8s.utf8ToUtf16(text, utf16Sink);
            return utf16Sink;
        }
    }
}
