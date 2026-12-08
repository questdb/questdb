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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.PageFrameReduceJob;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.ExpiryPolicyFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.NegatableBooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.DateExpressionEvaluator;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.TimestampMonotonicInverter;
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

    @Override
    public String getSignature() {
        return "in(NV)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return newInstance0(args, argPositions, configuration, sqlExecutionContext, null);
    }

    /**
     * Instantiates {@code in(NV)}, letting a primary residual filter claim {@code sharedInverter}
     * to reuse its compiled TICK expression and per-open raw intervals.
     */
    public Function newInstanceWithSharedTick(
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext,
            @Nullable TimestampMonotonicInverter sharedInverter
    ) throws SqlException {
        return newInstance0(args, argPositions, configuration, sqlExecutionContext, sharedInverter);
    }

    private static boolean isIntervalSearch(ObjList<Function> args) {
        if (args.size() != 2) {
            return false;
        }
        Function rightFn = args.getQuick(1);
        return ColumnType.isVarcharOrString(rightFn.getType());
    }

    private static Function newInstance0(
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext,
            @Nullable TimestampMonotonicInverter sharedInverter
    ) throws SqlException {
        boolean allConst = true;
        boolean allRuntimeConst = true;
        for (int i = 1, n = args.size(); i < n && (allConst || allRuntimeConst); i++) {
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
                case ColumnType.INTERVAL:
                    for (int j = 2; j < n; j++) {
                        Misc.free(args.getQuick(j));
                    }
                    return new InTimestampIntervalFunctionFactory.Func(args.getQuick(0), args.getQuick(1));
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

        boolean intervalSearch = isIntervalSearch(args);
        int timestampType = ColumnType.getTimestampType(args.getQuick(0).getType());
        assert ColumnType.isTimestamp(timestampType);
        if (allConst) {
            if (intervalSearch) {
                Function rightFn = args.getQuick(1);
                CharSequence right = rightFn.getStrA(null);
                if (right != null && DateExpressionEvaluator.containsDateVariable(right, 0, right.length())) {
                    TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                    if (sqlExecutionContext.isCompilingWorkerClone()) {
                        // The primary compile already validated and authorized this identical AST.
                        // Defer TICK IR compilation so worker clones that inherit intervals via
                        // offerStateTo() skip compileTickExpr(), while clones whose ancestor does
                        // not propagate offerStateTo() compile lazily on first init().
                        assert sqlExecutionContext.allowNonDeterministicFunctions();
                        final Function result = new EqTimestampCompiledTickExprFunction(
                                args.getQuick(0),
                                driver,
                                configuration,
                                right.toString(),
                                argPositions.getQuick(1)
                        );
                        Misc.free(rightFn);
                        return result;
                    }
                    final boolean isSharing = sharedInverter != null && sharedInverter.canClaimForResidual(timestampType, right);
                    final CompiledTickExpression compiled;
                    if (isSharing) {
                        compiled = sharedInverter.getTickExpr();
                    } else {
                        compiled = IntervalUtils.compileTickExpr(
                                driver,
                                configuration,
                                right,
                                0,
                                right.length(),
                                argPositions.getQuick(1),
                                sqlExecutionContext.getCircuitBreaker()
                        );
                    }
                    if (!sqlExecutionContext.isBackgroundJob() && (!isSharing || !sharedInverter.isTickValidated())) {
                        // the SQL that the engine runs on its own was validated when its user compiled it
                        try {
                            compiled.validate(sqlExecutionContext);
                        } catch (Throwable th) {
                            if (!isSharing) {
                                Misc.free(compiled);
                            }
                            throw th;
                        }
                        if (isSharing) {
                            sharedInverter.markTickValidated();
                        }
                    }
                    if (!sqlExecutionContext.allowNonDeterministicFunctions()) {
                        if (!isSharing) {
                            Misc.free(compiled);
                        }
                        final String dateVar = DateExpressionEvaluator.firstDateVariableName(right, 0, right.length());
                        throw SqlException.nonDeterministicColumn(
                                argPositions.getQuick(1),
                                dateVar != null ? dateVar : "$now",
                                sqlExecutionContext.isLiveViewCompile() ? "live view" : "materialized view"
                        );
                    }
                    final Function result = isSharing
                            ? new EqTimestampCompiledTickExprFunction(args.getQuick(0), sharedInverter)
                            : new EqTimestampCompiledTickExprFunction(args.getQuick(0), compiled);
                    Misc.free(rightFn);
                    return result;
                }
                final EqTimestampStrConstantFunction func = new EqTimestampStrConstantFunction(
                        args.getQuick(0),
                        timestampType,
                        right,
                        argPositions.getQuick(1),
                        configuration,
                        sqlExecutionContext.getCircuitBreaker()
                );
                Misc.free(rightFn);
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
            final LongList values = parseDiscreteTimestampValues(timestampType, args, argPositions);
            for (int i = 1, n = args.size(); i < n; i++) {
                Misc.free(args.getQuick(i));
            }
            return new InTimestampConstFunction(args.getQuick(0), values);
        }

        if (allRuntimeConst) {
            if (intervalSearch) {
                return new InTimestampRuntimeConstIntervalFunction(
                        args.getQuick(0),
                        args.getQuick(1),
                        timestampType,
                        argPositions.getQuick(1)
                );

            }
            return new InTimestampManyRuntimeConstantsFunction(new ObjList<>(args), timestampType);
        }

        if (intervalSearch) {
            return new EqTimestampStrFunction(
                    args.get(0),
                    args.get(1),
                    timestampType,
                    argPositions.getQuick(1),
                    configuration,
                    sqlExecutionContext.isCompilingWorkerClone()
            );
        }

        // have to copy, args is mutable
        return new InTimestampVarFunction(new ObjList<>(args), timestampType);
    }

    private static LongList parseDiscreteTimestampValues(int timestampType, ObjList<Function> args, IntList argPositions)
            throws SqlException {
        TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        LongList res = new LongList(args.size() - 1);
        res.extendAndSet(args.size() - 2, 0);

        for (int i = 1, n = args.size(); i < n; i++) {
            Function func = args.getQuick(i);
            long val;
            int funcType = func.getType();
            val = switch (ColumnType.tagOf(funcType)) {
                case ColumnType.DATE -> driver.fromDate(func.getDate(null));
                case ColumnType.TIMESTAMP -> driver.from(func.getTimestamp(null), funcType);
                case ColumnType.LONG, ColumnType.INT -> func.getTimestamp(null);
                case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.NULL ->
                        parseFloorOrDie(driver, func.getStrA(null), argPositions.getQuick(i));
                case ColumnType.VARCHAR -> parseFloorOrDie(driver, func.getVarcharA(null), argPositions.getQuick(i));
                default -> throw SqlException.inconvertibleTypes(argPositions.getQuick(i), func.getType(),
                        ColumnType.nameOf(func.getType()), timestampType,
                        ColumnType.nameOf(timestampType));
            };
            res.setQuick(i - 1, val);
        }

        res.sort();
        return res;
    }

    private static long parseFloorOrDie(TimestampDriver driver, CharSequence value) {
        try {
            return driver.parseFloorLiteral(value);
        } catch (NumericException e) {
            throw CairoException.nonCritical().put("Invalid timestamp: ").put(value);
        }
    }

    private static long parseFloorOrDie(TimestampDriver driver, Utf8Sequence value) {
        try {
            return driver.parseFloorLiteral(value);
        } catch (NumericException e) {
            throw CairoException.nonCritical().put("Invalid timestamp: ").put(value);
        }
    }

    private static long parseFloorOrDie(TimestampDriver driver, CharSequence seq, int position) throws SqlException {
        try {
            return driver.parseFloorLiteral(seq);
        } catch (NumericException e) {
            throw SqlException.invalidDate(seq, position);
        }
    }

    private static long parseFloorOrDie(TimestampDriver driver, Utf8Sequence seq, int position) throws SqlException {
        try {
            return driver.parseFloorLiteral(seq);
        } catch (NumericException e) {
            throw SqlException.invalidDate(seq, position);
        }
    }

    private static class EqTimestampCompiledTickExprFunction extends NegatableBooleanFunction implements UnaryFunction, ExpiryPolicyFunction {
        private final CairoConfiguration configuration;
        private final TimestampDriver driver;
        private final String expression;
        private final LongList intervals = new LongList();
        private final Function left;
        private final int rightPosition;
        private final TimestampMonotonicInverter sharedInverter;
        private CompiledTickExpression compiledExpr;
        private boolean isExpiryPolicy;
        private boolean isStateInherited;

        public EqTimestampCompiledTickExprFunction(Function left, CompiledTickExpression compiledExpr) {
            assert compiledExpr != null;
            this.left = left;
            this.compiledExpr = compiledExpr;
            this.sharedInverter = null;
            this.driver = null;
            this.configuration = null;
            this.expression = null;
            this.rightPosition = 0;
        }

        public EqTimestampCompiledTickExprFunction(Function left, TimestampMonotonicInverter sharedInverter) {
            assert sharedInverter != null;
            this.left = left;
            this.sharedInverter = sharedInverter;
            this.driver = null;
            this.configuration = null;
            this.expression = null;
            this.rightPosition = 0;
            sharedInverter.claimResidual(intervals);
        }

        public EqTimestampCompiledTickExprFunction(
                Function left,
                TimestampDriver driver,
                CairoConfiguration configuration,
                String expression,
                int rightPosition
        ) {
            assert driver != null && configuration != null && expression != null;
            this.left = left;
            this.sharedInverter = null;
            this.driver = driver;
            this.configuration = configuration;
            this.expression = expression;
            this.rightPosition = rightPosition;
        }

        @Override
        public void close() {
            if (sharedInverter != null) {
                sharedInverter.releaseResidual(intervals);
            } else {
                Misc.free(compiledExpr);
            }
            UnaryFunction.super.close();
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
            final boolean inherited = isStateInherited;
            isStateInherited = false;
            UnaryFunction.super.init(symbolTableSource, executionContext);
            if (!inherited) {
                if (sharedInverter != null) {
                    sharedInverter.ensureRawTickIntervals(intervals, executionContext);
                    return;
                }
                intervals.clear();
                if (compiledExpr == null) {
                    final CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                            driver, configuration, expression, 0, expression.length(), rightPosition, executionContext.getCircuitBreaker());
                    if (isExpiryPolicy) {
                        compiled.setExpiryPolicy(true);
                    }
                    compiledExpr = compiled;
                }
                compiledExpr.evaluate(intervals, executionContext);
            }
        }

        // Override required: UnaryFunction.isConstant() delegates to left.isConstant(),
        // which would fold constant-LHS date-variable TICK expressions at compile time
        // before init() populates intervals.
        @Override
        public boolean isConstant() {
            return false;
        }

        // Override required: UnaryFunction.isEquivalentTo() compares only left, which
        // would merge distinct TICK expressions over the same LHS in batch WINDOW JOINs.
        @Override
        public boolean isEquivalentTo(Function other) {
            return this == other;
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isRuntimeConstant() {
            return left.isConstantOrRuntimeConstant();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof EqTimestampCompiledTickExprFunction target) {
                target.intervals.clear();
                target.intervals.addAll(intervals);
                target.isStateInherited = true;
            }
            UnaryFunction.super.offerStateTo(that);
        }

        @Override
        public void setExpiryPolicy(boolean isExpiryPolicy) {
            this.isExpiryPolicy = isExpiryPolicy;
            if (sharedInverter != null) {
                sharedInverter.getTickExpr().setExpiryPolicy(isExpiryPolicy);
            } else if (compiledExpr != null) {
                compiledExpr.setExpiryPolicy(isExpiryPolicy);
            }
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

        public EqTimestampStrConstantFunction(
                Function left,
                int leftTimestampType,
                CharSequence right,
                int rightPosition,
                CairoConfiguration configuration,
                SqlExecutionCircuitBreaker circuitBreaker
        ) throws SqlException {
            this.left = left;
            final StringSink sink = new StringSink();
            final TimestampDriver driver = ColumnType.getTimestampDriver(leftTimestampType);
            IntervalUtils.parseTickExprAndIntersect(
                    driver,
                    configuration,
                    right,
                    intervals,
                    rightPosition,
                    sink,
                    driver.getTicks(),
                    IntervalUtils.TICK_CHECK_ALL,
                    circuitBreaker
            );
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

    private static class EqTimestampStrFunction extends NegatableBooleanFunction implements BinaryFunction, ExpiryPolicyFunction {
        private final CairoConfiguration configuration;
        private final LongList intervals = new LongList();
        private final boolean isWorkerClone;
        private final Function left;
        private final Function right;
        private final int rightPosition;
        private final StringSink sink = new StringSink();
        private final TimestampDriver timestampDriver;
        private int checks = IntervalUtils.TICK_CHECK_ALL;
        private SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        // see setExpiryPolicy()
        private boolean isExpiryPolicy;
        // set where IntervalUtils.isTickEvaluationLenient() holds, and for the values of an EXPIRE ROWS
        // policy: a value that does not parse acts as null there instead of failing
        private boolean isLenient;
        private long now;

        public EqTimestampStrFunction(
                Function left,
                Function right,
                int timestampType,
                int rightPosition,
                CairoConfiguration configuration,
                boolean isWorkerClone
        ) {
            this.left = left;
            this.right = right;
            this.rightPosition = rightPosition;
            this.timestampDriver = ColumnType.getTimestampDriver(timestampType);
            this.configuration = configuration;
            this.isWorkerClone = isWorkerClone;
        }

        @Override
        public void close() {
            circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            BinaryFunction.super.close();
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
                IntervalUtils.parseTickExprAndIntersect(timestampDriver, configuration, timestampAsString, intervals, rightPosition, sink, now, checks, circuitBreaker);
            } catch (SqlException e) {
                if (isLenient) {
                    // An engine job has no caller to report to, and WAL apply would suspend the table
                    // on an UPDATE that the client was told succeeded. A cursor that the compiler
                    // holds to inspect a query hands nobody its rows. A reader of a table can change
                    // neither its EXPIRE ROWS policy nor its rows. The value acts as null, as NOT IN,
                    // which negates IN, then agrees with a null value too.
                    return negated;
                }
                // A value that does not parse fails the query, the way a literal does. The parser can
                // point into the value, which is not part of the SQL text. In strict WAL partition
                // apply, EqTimestampStrFunction throws partitionManipulationRecoverable() so
                // filterPartitions() aborts with 0 partitions changed without suspending the table.
                throw ((checks & IntervalUtils.TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER) != 0
                        ? CairoException.partitionManipulationRecoverable()
                        : CairoException.nonCritical())
                        .position(rightPosition).put(e.getFlyweightMessage());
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
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            BinaryFunction.super.init(symbolTableSource, executionContext);
            final SqlExecutionCircuitBreaker cb = executionContext.getCircuitBreaker();
            if (executionContext.isUninterruptible()) {
                circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
            } else if (isWorkerClone && !cb.isThreadSafe()) {
                circuitBreaker = PageFrameReduceJob.WORKER_REDUCER_CIRCUIT_BREAKER;
            } else {
                circuitBreaker = cb;
            }
            // a value resolves its date variables against the "now" of the query, as a literal does
            now = executionContext.getNow(timestampDriver.getTimestampType());
            // the values of an EXPIRE ROWS policy evaluate leniently, see ExpiryPolicyFunction
            isLenient = isExpiryPolicy || IntervalUtils.isTickEvaluationLenient(executionContext);
            final boolean checkRangeOrder = !isExpiryPolicy && IntervalUtils.isTickRangeOrderChecked(executionContext);
            // the interval limit still applies, as nothing checked the value before;
            // contexts that disallow non-deterministic functions (materialized/live view refresh)
            // have no query "now" and must not resolve date variables against epoch 0
            final int disallowDateVars = !isExpiryPolicy && !executionContext.allowNonDeterministicFunctions()
                    ? IntervalUtils.TICK_CHECK_NO_DATE_VARIABLES
                    : 0;
            checks = (checkRangeOrder ? IntervalUtils.TICK_CHECK_ALL : IntervalUtils.TICK_CHECK_INTERVAL_LIMIT)
                    | disallowDateVars
                    | IntervalUtils.tickWalRecoverableRangeOrderFlag(executionContext);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void setExpiryPolicy(boolean isExpiryPolicy) {
            this.isExpiryPolicy = isExpiryPolicy;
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

    private static class InTimestampManyRuntimeConstantsFunction extends NegatableBooleanFunction
            implements MultiArgFunction {
        private final ObjList<Function> args;
        private final TimestampDriver driver;
        private final LongList timestampValues;

        public InTimestampManyRuntimeConstantsFunction(ObjList<Function> args, int timestampType) {
            this.args = args;
            this.timestampValues = new LongList(args.size());
            this.driver = ColumnType.getTimestampDriver(timestampType);
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            long ts = args.getQuick(0).getTimestamp(rec);
            for (int i = 0, n = timestampValues.size(); i < n; i++) {
                long val = timestampValues.getQuick(i);
                if (val == ts) {
                    return !negated;
                }
            }
            return negated;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext)
                throws SqlException {
            MultiArgFunction.super.init(symbolTableSource, executionContext);
            timestampValues.clear();
            for (int i = 1, n = args.size(); i < n; i++) {
                Function func = args.getQuick(i);
                long val = Numbers.LONG_NULL;
                int funcType = func.getType();
                val = switch (ColumnType.tagOf(funcType)) {
                    case ColumnType.DATE -> driver.fromDate(func.getDate(null));
                    case ColumnType.TIMESTAMP -> driver.from(func.getTimestamp(null), funcType);
                    case ColumnType.LONG, ColumnType.INT -> func.getTimestamp(null);
                    case ColumnType.STRING, ColumnType.SYMBOL -> parseFloorOrDie(driver, func.getStrA(null));
                    case ColumnType.VARCHAR -> parseFloorOrDie(driver, func.getVarcharA(null));
                    default -> val;
                };
                timestampValues.add(val);
            }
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
            implements BinaryFunction, ExpiryPolicyFunction {
        private final TimestampDriver driver;
        private final Function intervalFunc;
        private final int intervalFuncPos;
        private final LongList intervals = new LongList();
        private final Function left;
        private final StringSink sink = new StringSink();
        // see setExpiryPolicy()
        private boolean isExpiryPolicy;

        public InTimestampRuntimeConstIntervalFunction(Function left, Function intervalFunc, int timestampType, int intervalFuncPos) {
            this.left = left;
            this.intervalFunc = intervalFunc;
            this.intervalFuncPos = intervalFuncPos;
            this.driver = ColumnType.getTimestampDriver(timestampType);
        }

        @Override
        public boolean getBool(Record rec) {
            final long ts = left.getTimestamp(rec);
            return ts == Numbers.LONG_NULL ? negated : negated != isInIntervals(intervals, ts);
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
                    // The value resolves its date variables against the "now" of the query, as a
                    // literal does. In an engine job, and in a cursor that the compiler holds to
                    // inspect a query, see IntervalUtils.isTickEvaluationLenient(), a range that
                    // starts after it ends adds no interval, and a value that does not parse acts as
                    // null rather than failing: WAL apply would otherwise suspend the table on an
                    // UPDATE that the client was told succeeded. So does a value that an EXPIRE ROWS
                    // policy computes, see ExpiryPolicyFunction. The interval limit still applies,
                    // as nothing checked the value.
                    final boolean isLenient = isExpiryPolicy || IntervalUtils.isTickEvaluationLenient(executionContext);
                    final boolean checkRangeOrder = !isExpiryPolicy && IntervalUtils.isTickRangeOrderChecked(executionContext);
                    final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
                    final long now = executionContext.getNow(driver.getTimestampType());
                    final int disallowDateVars = !isExpiryPolicy && !executionContext.allowNonDeterministicFunctions()
                            ? IntervalUtils.TICK_CHECK_NO_DATE_VARIABLES
                            : 0;
                    final int checks = (checkRangeOrder ? IntervalUtils.TICK_CHECK_ALL : IntervalUtils.TICK_CHECK_INTERVAL_LIMIT)
                            | disallowDateVars
                            | IntervalUtils.tickWalRecoverableRangeOrderFlag(executionContext);
                    try {
                        IntervalUtils.parseTickExprAndIntersect(
                                driver,
                                configuration,
                                intervalFunc.getStrA(null),
                                intervals,
                                intervalFuncPos,
                                sink,
                                now,
                                checks,
                                executionContext.getCircuitBreaker()
                        );
                    } catch (SqlException e) {
                        if (isLenient) {
                            intervals.clear();
                            IntervalUtils.parseTickExprAndIntersect(driver, configuration, null, intervals, intervalFuncPos, sink, now, checks);
                            break;
                        }
                        // the parser can point into the value, which is not part of the SQL text
                        e.setPosition(intervalFuncPos);
                        if (e.isTickEvalLimit() && (checks & IntervalUtils.TICK_CHECK_WAL_RECOVERABLE_RANGE_ORDER) != 0) {
                            e.setWalRecoverable();
                        }
                        throw e;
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
        public void setExpiryPolicy(boolean isExpiryPolicy) {
            this.isExpiryPolicy = isExpiryPolicy;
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

    private static class InTimestampVarFunction extends NegatableBooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;
        private final TimestampDriver driver;

        public InTimestampVarFunction(ObjList<Function> args, int timestampType) {
            this.args = args;
            this.driver = ColumnType.getTimestampDriver(timestampType);
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            long ts = args.getQuick(0).getTimestamp(rec);

            for (int i = 1, n = args.size(); i < n; i++) {
                Function func = args.getQuick(i);
                long val = Numbers.LONG_NULL;
                int funcType = func.getType();
                val = switch (ColumnType.tagOf(funcType)) {
                    case ColumnType.DATE -> driver.fromDate(func.getDate(rec));
                    case ColumnType.TIMESTAMP -> driver.from(func.getTimestamp(rec), funcType);
                    case ColumnType.LONG, ColumnType.INT -> func.getTimestamp(rec);
                    case ColumnType.STRING, ColumnType.SYMBOL -> parseFloorOrDie(driver, func.getStrA(rec));
                    case ColumnType.VARCHAR -> parseFloorOrDie(driver, func.getVarcharA(rec));
                    default -> val;
                };
                if (val == ts) {
                    return !negated;
                }
            }
            return negated;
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
}
