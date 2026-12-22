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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.math.LateralLimitFunctionFactory;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.functions.catalogue.CursorDereferenceFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndFunctionFactory;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * Compiles a bound expression into a {@link BatchExpression}. A compiler lives for one compile: it holds the compile's
 * state, and the kernel families and the {@link BatchKernelFactory} extensions read their arguments through it. The
 * parts a kernel creates register with {@link #register} as they are created, so that each registers after the parts
 * it reads.
 * <p>
 * Whether a row of the expression can fail is declared as the compile lowers it: a call by the routing table, see
 * {@link BatchScalarCompiler#canFail}, a conversion by the conversion table, see {@link #fallible}, and the value of a
 * function as fallible, see {@link #bindInput}. A read of a column or a constant declares no failure: a column whose
 * cell holds an error raises it as the expression reads the batch, see {@link BatchExpression#bind}.
 * <p>
 * A plan reads what lowering decides before any execution builds the kernel, see {@link BatchExpression.Facts}: the
 * compile of a plan, see {@link #planColumn} and {@link #planPredicate}, lowers the expression as a build does, under
 * the plan data of the node that holds it, which records the facts, and creates none of the functions the kernel reads:
 * its parts create theirs as they prepare, see {@link BatchKernel.Preparable}, which only a build does. So it evaluates
 * no more than constants and reads no sub-query. A build follows the facts its node records.
 */
public final class BatchExpressionCompiler {
    private static final Log LOG = LogFactory.getLog(BatchExpressionCompiler.class);
    private final CairoConfiguration configuration;
    private final SqlExecutionContext context;
    // the facts the plan of the node decided for the expression, which a build follows, or null where it decided none
    private final @Nullable BatchExpression.Facts decided;
    private final BatchExpression expression;
    private final ObjList<BatchOperands.FunctionInput> functionInputs = new ObjList<>();
    private final OutputSchema input;
    private final FunctionInstantiator instantiator;
    // the compile of a plan, which instantiates no function, see #planColumn
    private final boolean isPlanning;
    private final boolean mayWait;
    private final @Nullable RecordMetadata metadata;
    private final ObjList<BatchKernel.Preparable> preparations = new ObjList<>();
    private final @Nullable ObjList<MemoizerFunction> saved;
    private final boolean scoped;
    private final int type;
    private final @Nullable FunctionExpression waitingRoot;
    private int callStart;
    // a row of the expression can fail, see the class comment
    private boolean canFail;
    private FunctionExpression extensionCall;
    private boolean observesInput;
    private FunctionExpression parent;
    // the expression reads or computes text, see canReadAhead
    private boolean readsText;

    private BatchExpressionCompiler(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata, FunctionInstantiator instantiator,
                                    SqlExecutionContext context, boolean scoped, @Nullable ObjList<MemoizerFunction> saved, boolean ownsSavedArguments,
                                    boolean mayWait, boolean isPlanning) {
        this.isPlanning = isPlanning;
        this.input = input;
        this.metadata = metadata;
        this.instantiator = instantiator;
        this.context = context;
        this.configuration = context.getCairoEngine().getConfiguration();
        this.scoped = scoped;
        this.saved = saved;
        this.mayWait = mayWait;
        this.waitingRoot = mayWait && expression instanceof FunctionExpression call ? call : null;
        this.type = expression.getDataType();
        final ExpressionPlanData planData = isPlanning || scoped ? null : instantiator.getBatchPlanData();
        this.decided = planData != null ? planData.factsOf(expression) : null;
        this.expression = new BatchExpression(expression.getFunctionFlags(), scoped, saved != null, ownsSavedArguments ? saved : null);
    }

    static BatchExpression booleanColumn(int index) {
        final BatchExpression expression = new BatchExpression(0, false, false, null);
        final BatchOperands.Column column = new BatchOperands.Column(index, ColumnType.BOOLEAN);
        expression.addPart(column, 0);
        expression.complete(column, null, null, true, false);
        return expression;
    }

    static @Nullable BatchExpression compile(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata,
                                             FunctionInstantiator instantiator, SqlExecutionContext context, boolean scoped,
                                             @Nullable ObjList<MemoizerFunction> saved, boolean predicate) throws SqlException {
        return compile(expression, input, metadata, instantiator, context, scoped, saved, predicate, false);
    }

    private static @Nullable BatchExpression compile(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata,
                                                     FunctionInstantiator instantiator, SqlExecutionContext context, boolean scoped,
                                                     @Nullable ObjList<MemoizerFunction> saved, boolean predicate, boolean isPlanning)
            throws SqlException {
        final FunctionExpression call = expression instanceof FunctionExpression fn ? fn : null;
        final boolean constant = (expression.getFunctionFlags() & BoundExpression.CONSTANT) != 0;
        if (!predicate && (call == null || constant) || call != null && (call.isAggregate() || call.isWindow() || call.getDataType() == ColumnType.CURSOR)) {
            return null;
        }
        final boolean mayWait = SqlExecutionRequirements.requiresLiveWalProgress(expression);
        if (mayWait && !scoped && saved == null) {
            return null;
        }
        return new BatchExpressionCompiler(expression, input, metadata, instantiator, context, scoped, saved, predicate, mayWait, isPlanning)
                .compileRoot(expression, call, constant);
    }

    /**
     * The expression's kernel: a call's, the reader of a column of the input in its own type, or, for a constant, a bind
     * variable or another value no row changes, the reader of its value class over its function. A CAST of a column to
     * its own type binds to the column, see {@link ColumnExpression#isCast}, which reads as the column.
     */
    static BatchExpression compileColumn(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata,
                                         FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return compileColumn(expression, input, metadata, instantiator, context, false);
    }

    /**
     * What {@link #compileColumn} decides for {@code expression}, for the plan that holds it, see the class comment.
     */
    static BatchExpression.Facts planColumn(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata,
                                            FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return facts(compileColumn(expression, input, metadata, instantiator, context, true));
    }

    /**
     * What {@link #compileResumableColumn} decides for the predicate {@code expression}, for the plan that holds it,
     * see the class comment.
     */
    static BatchExpression.Facts planPredicate(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                               FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return facts(compileResumableColumn(expression, input, metadata, instantiator, context, true));
    }

    private static BatchExpression compileColumn(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata,
                                                 FunctionInstantiator instantiator, SqlExecutionContext context, boolean isPlanning) throws SqlException {
        if (expression instanceof ColumnExpression) {
            return new BatchExpressionCompiler(expression, input, metadata, instantiator, context, false, null, false, false, isPlanning)
                    .compileRoot(expression, null, false);
        }
        final BatchExpression kernel = compile(expression, input, metadata, instantiator, context, false, null, false, isPlanning);
        if (kernel != null) {
            return kernel;
        }
        // a projection evaluates no aggregate, window or cursor, and an expression that waits evaluates in a lazy projection
        assert !(expression instanceof FunctionExpression call) || (call.getFunctionFlags() & BoundExpression.CONSTANT) != 0 : expression;
        return new BatchExpressionCompiler(expression, input, metadata, instantiator, context, false, null, false, false, isPlanning)
                .compileValue(expression);
    }

    /**
     * The facts of {@code planned}, an expression the compile of a plan lowered, which it frees.
     */
    private static BatchExpression.Facts facts(BatchExpression planned) {
        try {
            return planned.facts();
        } finally {
            planned.close();
        }
    }

    /** The input of an aggregate converted to the type its kernel reads. */
    static BatchExpression compileConvertedColumn(BoundExpression value, int target, OutputSchema input, RecordMetadata metadata,
                                                FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return compileConvertedColumn(value, target, input, metadata, instantiator, context, false);
    }

    static BatchExpression compileConvertedColumn(BoundExpression value, int target, OutputSchema input, RecordMetadata metadata,
                                                FunctionInstantiator instantiator, SqlExecutionContext context, boolean deferRuntimeConversion) throws SqlException {
        return compileConvertedColumn(value, target, input, metadata, instantiator, context, deferRuntimeConversion, false);
    }

    static BatchExpression compileConvertedColumn(BoundExpression value, int target, OutputSchema input, RecordMetadata metadata,
                                                FunctionInstantiator instantiator, SqlExecutionContext context, boolean deferRuntimeConversion,
                                                boolean repeatedTimestampParameter) throws SqlException {
        final boolean runtimeGetter = deferRuntimeConversion && (value.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0
                && (ColumnType.isTimestamp(target) || value instanceof BindVariableExpression)
                && BatchConversions.parsesAggregateText(value.getDataType(), target);
        // A bind variable may change after opening a cursor. Keep its live function in a row-independent conversion.
        final boolean liveParameters = runtimeGetter && hasNoInputRow(value);
        final boolean waits = SqlExecutionRequirements.requiresLiveWalProgress(value);
        final ObjList<MemoizerFunction> saved = waits ? new ObjList<>() : null;
        final BatchExpressionCompiler compiler = new BatchExpressionCompiler(value, input, metadata, instantiator, context, liveParameters, saved, true, waits,
                false);
        try {
            final BatchKernel result;
            if ((target == ColumnType.STRING || target == ColumnType.VARCHAR) && ColumnType.isSymbolOrStringOrVarchar(value.getDataType())) {
                // Text columns append either encoding directly. A computed symbol may append a dictionary key.
                result = value instanceof ColumnExpression column && !column.isCast()
                        ? compiler.text(value, input) : BatchTextCast.compile(value, target, input, compiler);
            } else if (runtimeGetter) {
                // A group with no winning score may never read its runtime value.
                final TextKernel text = compiler.text(value, input);
                final boolean repeated = repeatedTimestampParameter || liveParameters && value instanceof FunctionExpression
                        && ColumnType.isVarcharOrString(value.getDataType());
                result = compiler.fallible(repeated ? repeatedTimestamp(text, value.getDataType()) : BatchConversions.parseAggregateText(text, value.getDataType(), target));
            } else {
                result = compiler.argument(value, target, input);
            }
            return compiler.complete(result, target, null);
        } catch (Throwable th) {
            Misc.free(compiler.expression, th);
            throw th;
        }
    }

    static BatchExpression compileResumableColumn(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                            FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return compileResumableColumn(expression, input, metadata, instantiator, context, false);
    }

    private static BatchExpression compileResumableColumn(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                                          FunctionInstantiator instantiator, SqlExecutionContext context, boolean isPlanning)
            throws SqlException {
        final ObjList<MemoizerFunction> saved = SqlExecutionRequirements.requiresLiveWalProgress(expression) ? new ObjList<>() : null;
        final BatchExpression kernel = compile(expression, input, metadata, instantiator, context, false, saved, true, isPlanning);
        // A row expression is a scalar value.
        assert kernel != null;
        return kernel;
    }

    /**
     * The argument at {@code index} of {@code call}, which the overload's signature requires to be a constant: binding
     * folds it into a {@link ConstantExpression}.
     */
    static ConstantExpression constantArgument(FunctionExpression call, int index) {
        final FunctionFactoryDescriptor overload = call.getOverload();
        assert FunctionFactoryDescriptor.isConstant(overload.getArgTypeWithFlags(Math.min(index, overload.getSigArgCount() - 1))) : call.getSignature();
        return (ConstantExpression) call.argumentAt(index);
    }

    static @Nullable Function recordArgument(BoundExpression arg, OutputSchema input, @Nullable RecordMetadata metadata,
                                             FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        if (!(arg instanceof FunctionExpression) || !canReplaceArgument(arg)) {
            return null;
        }
        return recordFunction(arg, input, metadata, instantiator, context, saved);
    }

    static Function recordFunction(BoundExpression expression, OutputSchema input, @Nullable RecordMetadata metadata,
                                   FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        if (expression instanceof FunctionExpression call) {
            // a value no batch argument holds, which only the call's own function computes, is that function
            if (call.isAggregate() || call.isWindow() || call.getDataType() == ColumnType.CURSOR
                    || (expression.getFunctionFlags() & BoundExpression.CONSTANT) == 0 && !BatchFunctionArgument.accepts(call.getDataType())) {
                return instantiator.instantiateWithArguments(call, input, metadata, context, saved,
                        arg -> recordArgument(arg, input, metadata, instantiator, context, saved));
            }
            if ((expression.getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
                final BatchExpression kernel = compile(expression, input, metadata, instantiator, context, true, saved, false);
                assert kernel != null;
                try {
                    return new BatchFunctionArgument(kernel, expression.getDataType(), null).get();
                } catch (Throwable th) {
                    Misc.free(kernel, th);
                    throw th;
                }
            }
        }
        return instantiator.instantiateBatchExpression(expression, input, metadata, context, saved);
    }

    static SqlException wrongResult(FunctionExpression call) {
        return SqlException.$(call.getPosition(), "unexpected batch kernel result for ").put(call.getSignature())
                .put(" returning ").put(ColumnType.nameOf(call.getDataType()));
    }

    private static boolean canReplaceArgument(BoundExpression expression) {
        return (expression.getFunctionFlags() & BoundExpression.CONSTANT) == 0;
    }

    /** The index in {@code input} of a column operand. */
    private static int column(BoundExpression arg, OutputSchema input) {
        final int index = input.getColumnIndexById(((ColumnExpression) arg).getColumnId());
        // the binder resolves a column of the input in its type
        assert index >= 0 && input.getColumnType(index) == arg.getDataType() : arg;
        return index;
    }

    /** The reader of the value class of {@code type} that reads the value of {@code function}, a value no row changes. */
    private static BatchKernel functionValue(BatchOperands.FunctionInput function, int type) {
        return switch (ValueFamily.of(type)) {
            case PRIMITIVE, GEOHASH, FIXED_DECIMAL -> function;
            case TEXT, SYMBOL, BINARY -> TextOperands.function(type, function);
            case VALUE128 -> new BatchWideInput.Call128(function);
            case LONG256 -> new BatchWideInput.Call256(function);
            case DECIMAL -> new BatchDecimalInput.CallDecimal(function);
            case INTERVAL -> new BatchWideInput.CallInterval(function);
            case ARRAY -> new BatchArrayOperand.CallArray(function, type);
            case NULL, FUNCTION -> new BatchOperands.FunctionResult(function);
        };
    }

    /**
     * Whether {@code kernel} is a result of {@code type} that is neither fixed-width nor text: the kernel of the type's
     * value protocol, or a function's value of a type no kernel family holds.
     */
    private static boolean isWideResult(int type, BatchKernel kernel) {
        return switch (ValueFamily.of(type)) {
            case VALUE128 -> kernel instanceof Value128Kernel;
            case LONG256 -> kernel instanceof Long256Kernel;
            case DECIMAL -> kernel instanceof DecimalKernel;
            case INTERVAL -> kernel instanceof IntervalKernel;
            case ARRAY -> kernel instanceof ArrayKernel;
            // NULL has no value to read
            case NULL -> true;
            case FUNCTION -> kernel instanceof BatchOperands.FunctionResult;
            case PRIMITIVE, GEOHASH, FIXED_DECIMAL, TEXT, SYMBOL, BINARY -> false;
        };
    }

    /**
     * Reads the argument the way a getter of the overload's declared {@code target} type reads it, see
     * {@link BatchConversions.Mode#IMPLICIT}.
     */
    public FixedWidthKernel argument(BoundExpression arg, int target, OutputSchema input) throws SqlException {
        return BatchConversions.of(arg, target, BatchConversions.Mode.IMPLICIT, input, this);
    }

    /**
     * The argument in its own type, for the kernel of a factory whose {@code newInstance} returns that argument as the
     * call.
     */
    public BatchKernel argumentValue(BoundExpression arg, OutputSchema input) throws SqlException {
        return switch (ValueFamily.of(arg.getDataType())) {
            case TEXT, BINARY -> text(arg, input);
            // the argument's values, as keys of a dictionary of their own
            case SYMBOL -> BatchSymbolCast.compile(arg, arg.getPosition(), input, this);
            case VALUE128 -> value128(arg, input);
            case LONG256 -> long256(arg, input);
            case DECIMAL -> decimal(arg, input);
            case INTERVAL -> interval(arg, input);
            case ARRAY -> array(arg, input);
            case PRIMITIVE, GEOHASH, FIXED_DECIMAL -> value(arg, input);
            // NULL has no value to read
            case NULL -> new BatchOperands.Constant(0);
            // no factory that returns its argument takes a value no kernel family holds
            case FUNCTION -> throw new AssertionError("argument of a type no kernel family holds: " + ColumnType.nameOf(arg.getDataType()));
        };
    }

    /**
     * Reads an array argument: a column of the input from each batch, a bind variable when the expression opens, the
     * kernel of a call, and any other operand through its function. NULL, and a cast of NULL, read the NULL array.
     */
    public ArrayKernel array(BoundExpression arg, OutputSchema input) throws SqlException {
        final int type = arg.getDataType();
        if (BatchArrayOperand.isNull(arg)) {
            return new BatchArrayOperand.NullArray(type);
        }
        return switch (source(arg)) {
            case COLUMN -> add(new BatchArrayOperand.ColumnArray(column(arg, input), type));
            // a bind variable of no type holds an array of DOUBLE of the dimensions its value has
            case ROW_INDEPENDENT -> independent(arg, new BatchArrayOperand.ValueArray(type == ColumnType.UNDEFINED
                    ? ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true) : type));
            case KERNEL -> kernel((FunctionExpression) arg, input, ArrayKernel.class);
            case FUNCTION -> new BatchArrayOperand.CallArray(bindInput(arg), type);
        };
    }

    /**
     * Reads a decimal argument of any width, or an integer one, as {@link DecimalKernel#load} loads it: a column of the
     * input from each batch, a constant at compile, a bind variable when the expression opens, the kernel of a call, and
     * any other operand through its function.
     */
    public DecimalKernel decimal(BoundExpression arg, OutputSchema input) throws SqlException {
        final int type = arg.getDataType();
        if (type == ColumnType.NULL) {
            return (row, sink) -> sink.ofRawNull();
        }
        if (!ColumnType.isDecimal(type)) {
            final FixedWidthKernel bits = value(arg, input);
            assert bits != null : "not a decimal or integer argument: " + ColumnType.nameOf(type);
            return (row, sink) -> BatchDecimalInput.load(bits.get(row), type, sink);
        }
        return switch (source(arg)) {
            case COLUMN -> add(new BatchDecimalInput.ColumnDecimal(column(arg, input), type));
            case ROW_INDEPENDENT -> independent(arg, new BatchDecimalInput.ValueDecimal());
            case KERNEL -> {
                final FunctionExpression call = (FunctionExpression) arg;
                final BatchKernel kernel = call(call, input);
                if (kernel instanceof DecimalKernel decimal) {
                    yield new BatchDecimalInput.KernelDecimal(decimal, type);
                }
                // a narrow decimal the call's function computes
                if (kernel instanceof FixedWidthKernel bits && ValueFamily.of(type) == ValueFamily.FIXED_DECIMAL) {
                    yield (row, sink) -> BatchDecimalInput.load(bits.get(row), type, sink);
                }
                throw wrongResult(call);
            }
            case FUNCTION -> arg instanceof CursorExpression cursor && PlanRules.isScalarValue(cursor) ? new BatchScalarValue(cursor, this).decimal()
                    : new BatchDecimalInput.CallDecimal(bindInput(arg));
        };
    }

    /**
     * Reads an INTERVAL argument: a column of the input from each batch, a constant at compile, a bind variable when the
     * expression opens, the kernel of a call, and any other operand through its function.
     */
    public IntervalKernel interval(BoundExpression arg, OutputSchema input) throws SqlException {
        if (arg.getDataType() == ColumnType.NULL) {
            return new BatchWideInput.ValueInterval();
        }
        return switch (source(arg)) {
            case COLUMN -> add(new BatchWideInput.ColumnInterval(column(arg, input)));
            case ROW_INDEPENDENT -> independent(arg, new BatchWideInput.ValueInterval());
            case KERNEL -> kernel((FunctionExpression) arg, input, IntervalKernel.class);
            case FUNCTION -> new BatchWideInput.CallInterval(bindInput(arg));
        };
    }

    /**
     * Reads a LONG256 argument: a column of the input from each batch, a constant at compile, a bind variable when the
     * expression opens, the kernel of a call, and any other operand through its function. NULL reads the NULL LONG256.
     */
    public Long256Kernel long256(BoundExpression arg, OutputSchema input) throws SqlException {
        if (arg.getDataType() == ColumnType.NULL) {
            return new BatchWideInput.Value256();
        }
        return switch (source(arg)) {
            case COLUMN -> add(new BatchWideInput.Column256(column(arg, input)));
            case ROW_INDEPENDENT -> independent(arg, new BatchWideInput.Value256());
            case KERNEL -> kernel((FunctionExpression) arg, input, Long256Kernel.class);
            case FUNCTION -> new BatchWideInput.Call256(bindInput(arg));
        };
    }

    /**
     * Reads a UUID or LONG128 argument: a column of the input from each batch, a constant at compile, a bind variable
     * when the expression opens, the kernel of a call, and any other operand through its function. NULL reads both
     * halves NULL.
     */
    public Value128Kernel value128(BoundExpression arg, OutputSchema input) throws SqlException {
        if (arg.getDataType() == ColumnType.NULL) {
            return new BatchWideInput.Value128();
        }
        return switch (source(arg)) {
            case COLUMN -> add(new BatchWideInput.Column128(column(arg, input)));
            case ROW_INDEPENDENT -> independent(arg, new BatchWideInput.Value128());
            case KERNEL -> kernel((FunctionExpression) arg, input, Value128Kernel.class);
            case FUNCTION -> new BatchWideInput.Call128(bindInput(arg));
        };
    }

    /**
     * Evaluates the function the binder prepared for the call a {@link BatchKernelFactory} compiles against the input
     * record of each row, for an extension whose value observes that record, as a test hook does, see
     * {@link #functionValue()}.
     */
    public FixedWidthKernel function(RowFunction reader) {
        final BatchOperands.FunctionInput call = callFunction();
        return row -> reader.get(call.function, call.record(row));
    }

    /**
     * The value the function the binder prepared for the call a {@link BatchKernelFactory} compiles computes for the
     * input record of each row, read through the reader of the call's value class: the kernel of an extension whose
     * value only its own function computes. The expression adopts the function and initializes, rewinds and closes it.
     * Only an extension evaluates a call so: each factory of the registry declares a route of its own, see
     * {@link BatchScalarCompiler#compile}.
     */
    public BatchKernel functionValue() {
        return functionValue(callFunction(), extensionCall.getDataType());
    }

    /**
     * The configuration the factory's {@code newInstance} receives, for a kernel that mirrors a decision
     * {@code newInstance} makes from it, such as returning one of its arguments.
     */
    public CairoConfiguration getConfiguration() {
        return configuration;
    }

    /**
     * Registers a part the expression owns, once, after the parts it reads: the expression binds a
     * {@link BatchKernel.Bound} part to each batch; opens, rewinds, releases and closes a {@link BatchKernel.State}; closes
     * any other {@link Closeable}; and the compile prepares a {@link BatchKernel.Preparable} at its end. A part that
     * fails to register is closed.
     */
    public <T> T register(T part) {
        return expression.hasPart(part) ? part : add(part);
    }

    /**
     * Reads the argument as a timestamp in {@link ColumnType#getImplicitTimestampType its own unit}, the way a
     * timestamp getter reads it.
     */
    public FixedWidthKernel timestamp(BoundExpression arg, OutputSchema input) throws SqlException {
        return argument(arg, ColumnType.getImplicitTimestampType(arg.getDataType()), input);
    }

    /**
     * Reads a STRING, VARCHAR, SYMBOL, BINARY or NULL argument as text through the reader of its source, see
     * {@link TextOperands}, and a CHAR argument as its function's text getters read it, see
     * {@link BatchConversions#charText}.
     */
    public TextKernel text(BoundExpression arg, OutputSchema input) throws SqlException {
        final int type = arg.getDataType();
        readsText = true;
        if (type == ColumnType.CHAR) {
            return BatchConversions.charText(arg, input, this);
        }
        // the binder casts an argument of another type that a text parameter accepts, a UUID, IPv4 or INTERVAL, to text
        assert ValueFamily.of(type).isText() || type == ColumnType.NULL : "not a text argument: " + ColumnType.nameOf(type);
        return switch (source(arg)) {
            case COLUMN -> add(TextOperands.column(column(arg, input), type));
            case ROW_INDEPENDENT -> independent(arg, TextOperands.value(type));
            case KERNEL -> textKernel((FunctionExpression) arg, input);
            case FUNCTION -> TextOperands.function(type, bindInput(arg));
        };
    }

    /** Reads a fixed-width operand by its source, see {@link OperandSource}. */
    public FixedWidthKernel value(BoundExpression arg, OutputSchema input) throws SqlException {
        if (!(arg instanceof FunctionExpression call)) {
            return lower(arg, input);
        }
        final FunctionExpression outer = parent;
        final FixedWidthKernel result = lower(arg, input);
        final int flags = call.getFunctionFlags();
        if (outer != null && call.getArgumentCount() > 0
                && (flags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION))
                == (BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION)
                && RuntimeConstFunction.isFoldableType(call.getDataType()) && FunctionResolver.hasMixedRuntimeConstants(outer)
                && isRowIndependent(call)) {
            if (result instanceof BatchOperands.FunctionInput adapter) {
                adapter.fold = true;
            } else {
                return cacheDeferred(result);
            }
        }
        // an extension's kernel can read its operand for all the rows of a batch
        if (outer != null && outer.getOverload().getImplementation() instanceof BatchKernelFactory<?>) {
            return bulkOperand(result, call.getDataType());
        }
        return result;
    }

    /**
     * The operand of a kernel that reads it for all the rows of a batch, see {@link FixedWidthKernel#forBatch}: a
     * generated kernel's, see {@link BatchArithmetic#of}, or an extension's. An operand the expression computes, other
     * than a column, a constant or a function's value, reads through a buffer of its values for the batch, which the
     * kernel reads densely; the expression evaluates it ahead of its consumer only while it can, see
     * {@link BatchExpression#canPrepareOperands}, so an expression that cannot, as its plan decided or, where none did, as
     * far as the compile has lowered it, buffers nothing.
     */
    FixedWidthKernel bulkOperand(FixedWidthKernel operand, int type) {
        if (operand instanceof BatchOperands.Column || operand instanceof BatchOperands.FunctionInput || operand instanceof BatchOperands.BufferedOperand
                || operand.isConstant() || !(decided != null ? decided.canReadAhead() : canReadAhead())
                || (expression.flags & (BoundExpression.STABLE_WITHIN_EXECUTION | BoundExpression.RANDOM)) != BoundExpression.STABLE_WITHIN_EXECUTION) {
            return operand;
        }
        return add(new BatchOperands.BufferedOperand(expression, operand, type));
    }

    /**
     * The reader of the value of {@code expression}'s function, which the expression instantiates at the end of the
     * compile; the value can fail, as the getter of any function can.
     */
    BatchOperands.FunctionInput bindInput(BoundExpression expression) {
        canFail = true;
        return addInput(expression);
    }

    /**
     * The reader of the cursor of the sub-query of {@code operand}, whichever value the operand reads of it, which the
     * scalar cursor that opens it reads, see {@link BatchScalarCursor}.
     */
    BatchOperands.FunctionInput bindSubquery(BoundExpression operand) {
        return addInput(operand instanceof CursorExpression cursor && cursor.getDataType() != ColumnType.CURSOR
                ? new CursorExpression().of(cursor.getSubquery(), cursor.getPosition()) : operand);
    }

    /**
     * The value of a kernel that reads no row, evaluated once when the expression opens, before any batch is bound;
     * see {@link #isRowIndependent}.
     */
    FixedWidthKernel cache(FixedWidthKernel source) {
        final BatchOperands.Constant cached = new BatchOperands.Constant(0);
        onOpen((symbols, executionContext) -> cached.value = source.get(0));
        return cached;
    }

    /**
     * As {@link #cache(FixedWidthKernel)}, except a deferrable runtime error raised while evaluating at open is
     * withheld until a row reaches the operand, matching {@link RuntimeConstFunction#isDeferrableRuntimeError}.
     */
    FixedWidthKernel cacheDeferred(FixedWidthKernel source) {
        final DeferredCache cached = new DeferredCache(source);
        onOpen((symbols, executionContext) -> cached.open());
        return cached;
    }

    /**
     * The kernel of {@code call}, which declares whether a row of the call itself can fail before its operands lower.
     */
    BatchKernel call(FunctionExpression call, OutputSchema input) throws SqlException {
        canFail |= BatchScalarCompiler.canFail(call);
        final FunctionExpression outer = parent;
        final int outerStart = callStart;
        parent = call;
        callStart = expression.partCount();
        try {
            final BatchKernel kernel = BatchScalarCompiler.compile(call, input, this);
            // each route compiles every argument shape the binder accepts
            assert kernel != null : call.getSignature();
            return kernel;
        } finally {
            parent = outer;
            callStart = outerStart;
        }
    }

    BoundExpression cast(BoundExpression from, int to) throws SqlException {
        return BatchExpression.selectOverload(instantiator, from, to, ExpressionPlanData.CAST,
                () -> instantiator.bindCast(from, to, from.getPosition(), context));
    }

    BatchKernel cast(FunctionExpression call, OutputSchema input) throws SqlException {
        final int type = call.getDataType();
        switch (ValueFamily.of(type)) {
            case TEXT, SYMBOL -> {
                if (ColumnType.isArray(call.argumentAt(0).getDataType())) {
                    return BatchArrayTransform.text(call, input, this);
                }
                return type == ColumnType.SYMBOL ? BatchSymbolCast.compile(call.argumentAt(0), call.getPosition(), input, this) : BatchTextCast.compile(call.argumentAt(0), type, input, this);
            }
            case ARRAY -> {
                return BatchArrayTransform.compile(call, input, this);
            }
            case FIXED_DECIMAL, DECIMAL -> {
                return BatchDecimalCast.toDecimal(call, input, this);
            }
            case GEOHASH, BINARY, VALUE128, LONG256, INTERVAL, NULL -> {
                return BatchWideCast.compile(call, input, this);
            }
            case PRIMITIVE, FUNCTION -> {
            }
        }
        final BoundExpression operand = call.argumentAt(0);
        final int from = FunctionFactoryDescriptor.toTypeTag(call.getOverload().getArgTypeWithFlags(0));
        if (from == ColumnType.LONG256) {
            return BatchWideCast.number(operand, type, input, this);
        }
        if (ColumnType.isDecimal(from)) {
            return BatchDecimalCast.toNumber(operand, type, call.getPosition(), input, this);
        }
        final boolean regclass = FunctionFactoryDescriptor.toTypeTag(call.getOverload().getArgTypeWithFlags(1)) == ColumnType.REGCLASS;
        return BatchConversions.cast(operand, from, regclass ? ColumnType.REGCLASS : type, input, this);
    }

    /**
     * The kernel of {@code call}, compiled by the {@link BatchKernelFactory} its overload implements. An exception
     * the factory throws by mistake fails the compile at the call, as one that creates a function does.
     */
    BatchKernel extension(FunctionExpression call, OutputSchema input, BatchKernelFactory<?> extension) throws SqlException {
        final Operands operands = operands(call);
        final FunctionExpression outer = extensionCall;
        extensionCall = call;
        final BatchKernel kernel;
        try {
            kernel = extension.compileValue(this, input, call.getPosition(), operands.list(), operands.isNegated());
        } catch (SqlException | ImplicitCastException e) {
            throw e;
        } catch (Throwable e) {
            if (e instanceof CairoException ce && FunctionResolver.isPassthroughFactoryError(ce)) {
                throw ce;
            }
            LOG.error().$("exception in function factory: ").$(e).$();
            throw SqlException.factoryFailure(call.getPosition(), e);
        } finally {
            extensionCall = outer;
        }
        if (kernel == null) {
            throw new AssertionError("batch kernel factory compiled no kernel: " + call.getOverload().getFactory().getSignature());
        }
        if (kernel instanceof BatchKernel.State || kernel instanceof BatchKernel.Bound) {
            register(kernel);
        }
        return kernel;
    }

    /** Declares that a row of the expression can fail. */
    void declareFallible() {
        canFail = true;
    }

    /**
     * Declares that a row of {@code conversion}, a conversion of the conversion table, can fail, see
     * {@link BatchConversions}, and returns it.
     */
    FixedWidthKernel fallible(FixedWidthKernel conversion) {
        canFail = true;
        return conversion;
    }

    /**
     * Reads an INT field of a RECORD: of a column, from the batch; of any other record, a scoped column's or the call
     * of an extension, from the record its function returns, as the dereference's function reads it. A field the record
     * does not have fails the compile, or, where only the function knows the record's fields, its build.
     */
    FixedWidthKernel field(FunctionExpression call, OutputSchema input) throws SqlException {
        final BoundExpression record = call.argumentAt(0);
        final String name = constantArgument(call, 1).getStrValue();
        final int position = call.getArgumentPosition(1);
        if (source(record) == OperandSource.COLUMN) {
            final int column = column(record, input);
            final OutputSchema fields = input.getMetadata(column);
            final int index = CursorDereferenceFunctionFactory.checkField(fields.getColumnIndexQuiet(name), fields::getColumnType, name, position);
            return add(BatchOperands.Column.field(column, index));
        }
        final BatchOperands.FunctionInput records = bindInput(record);
        final class Field implements FixedWidthKernel, BatchKernel.Preparable {
            private int index;

            @Override
            public long get(int row) {
                return records.function.extendedOps().getRecord(records.record(row)).getInt(index);
            }

            @Override
            public void prepare(BatchExpressionCompiler compiler) throws SqlException {
                final RecordMetadata fields = records.function.getMetadata();
                index = CursorDereferenceFunctionFactory.checkField(fields.getColumnIndexQuiet(name), fields::getColumnType, name, position);
            }
        }
        return add(new Field());
    }

    /** The context of the compile, for a kernel that compiles a value the context fixes. */
    SqlExecutionContext getExecutionContext() {
        return context;
    }

    /** The input of the compile, which a part reads as it prepares. */
    OutputSchema getInput() {
        return input;
    }

    FunctionInstantiator getInstantiator() {
        return instantiator;
    }

    @Nullable RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Whether a wait in the expression may suspend on a task wait: the operator that evaluates it resumes it from
     * saved values. Otherwise the wait waits in place.
     */
    boolean hasSavedWaits() {
        return saved != null;
    }

    /** Reads the start, or with {@code end} the end, of an INTERVAL operand, see {@link #interval}. */
    FixedWidthKernel intervalEndpoint(BoundExpression arg, OutputSchema input, boolean end) throws SqlException {
        if (source(arg) == OperandSource.COLUMN) {
            return add(BatchOperands.Column.endpoint(column(arg, input), end));
        }
        final IntervalKernel value = interval(arg, input);
        return end ? row -> value.interval(row).getHi() : row -> value.interval(row).getLo();
    }

    /**
     * Whether {@code expression} reads no row of the input, so that it evaluates before any batch is bound: none of
     * its leaves is a column, and a call without arguments is a constant or a runtime constant. A value that folds for
     * an execution and a function that reads no record are those of such an expression.
     */
    boolean isRowIndependent(BoundExpression expression) {
        return hasNoInputRow(expression);
    }

    /** A live bind may mutate in place between joined ranges. Cache only a bounded copy of a successfully parsed value. */
    private static FixedWidthKernel repeatedTimestamp(TextKernel text, int source) {
        final int maxRetainedLength = 64;
        if (source == ColumnType.VARCHAR) {
            return new FixedWidthKernel() {
                private Utf8String previous;
                private long timestamp;

                @Override
                public long get(int row) {
                    final Utf8Sequence value = text.varchar(row, false);
                    if (value == null) {
                        return Numbers.LONG_NULL;
                    }
                    if (previous != null && Utf8s.equals(previous, value)) {
                        return timestamp;
                    }
                    final long parsed = NanosTimestampDriver.INSTANCE.implicitCastVarchar(value);
                    if (value.size() <= maxRetainedLength) {
                        previous = Utf8String.newInstance(value);
                        timestamp = parsed;
                    }
                    return parsed;
                }
            };
        }
        return new FixedWidthKernel() {
            private String previous;
            private long timestamp;

            @Override
            public long get(int row) {
                final CharSequence value = text.borrowedString(row);
                if (value == null) {
                    return Numbers.LONG_NULL;
                }
                if (previous != null && Chars.equals(previous, value)) {
                    return timestamp;
                }
                final long parsed = NanosTimestampDriver.INSTANCE.implicitCast(value);
                // A short timestamp spelling may be retained. Larger inputs still run the same conversion on demand.
                if (value.length() <= maxRetainedLength) {
                    previous = Chars.toString(value);
                    timestamp = parsed;
                }
                return parsed;
            }
        };
    }

    private static boolean hasNoInputRow(BoundExpression expression) {
        if (expression instanceof FunctionExpression call) {
            if ((call.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
                return true;
            }
            final int count = call.getArgumentCount();
            if (count == 0) {
                return (call.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0;
            }
            for (int i = 0; i < count; i++) {
                if (!hasNoInputRow(call.argumentAt(i))) {
                    return false;
                }
            }
            return true;
        }
        return !(expression instanceof ColumnExpression) && !(expression instanceof OuterColumnExpression);
    }

    FixedWidthKernel lateralLimit(FunctionExpression call, OutputSchema input) throws SqlException {
        final FixedWidthKernel limit = argument(call.argumentAt(0), ColumnType.LONG, input);
        final FixedWidthKernel defaultLimit = argument(call.argumentAt(1), ColumnType.LONG, input);
        return row -> {
            final long n = limit.get(row);
            return n == Numbers.LONG_NULL ? defaultLimit.get(row) : LateralLimitFunctionFactory.checkLimit(n);
        };
    }

    /** Registers {@code part}, an action the expression runs when it opens. */
    void onOpen(BatchKernel.State part) {
        add(part);
    }

    /** The arguments of {@code call} in the order of its operation, see {@link Operands}. */
    Operands operands(FunctionExpression call) {
        return new Operands(call);
    }

    /**
     * Prepares a part from the values of the row-independent arguments {@code from} to {@code to} of {@code call}: at
     * compile when each of them is a constant, otherwise when the expression opens, after the functions of the others
     * open. {@code preparation} receives the function of each of those arguments in its slot, which reads no record,
     * and the positions of all the arguments.
     */
    void prepare(FunctionExpression call, int from, int to, Preparation preparation) throws SqlException {
        final int count = call.getArgumentCount();
        final ObjList<Function> values = new ObjList<>(count);
        values.setPos(count);
        final IntList positions = new IntList(count);
        for (int i = 0; i < count; i++) {
            positions.add(call.getArgumentPosition(i));
        }
        final ObjList<BatchOperands.FunctionInput> readers = new ObjList<>(count);
        readers.setPos(count);
        boolean isConstant = true;
        for (int i = from; i < to; i++) {
            final BoundExpression argument = call.argumentAt(i);
            assert isRowIndependent(argument) : argument;
            if (argument instanceof ConstantExpression literal) {
                values.setQuick(i, FunctionInstantiator.constantFunction(literal));
            } else {
                isConstant = false;
                readers.setQuick(i, bindInput(argument));
            }
        }
        if (isConstant) {
            preparation.prepare(values, positions);
            return;
        }
        onOpen((symbols, executionContext) -> {
            for (int i = from; i < to; i++) {
                final BatchOperands.FunctionInput reader = readers.getQuick(i);
                if (reader != null) {
                    values.setQuick(i, reader.function);
                }
            }
            preparation.prepare(values, positions);
        });
    }

    /**
     * The function of {@code expression}, which reads no record. The compile of a plan evaluates constants alone: a part
     * creates any other function as it prepares.
     */
    Function prepareConstant(BoundExpression expression, OutputSchema input) throws SqlException {
        assert !isPlanning || (expression.getFunctionFlags() & BoundExpression.CONSTANT) != 0 : expression;
        return instantiator.instantiateBatchExpression(expression, input, null, context, null);
    }

    /** The generator of {@code call}, a call of a random function, which its kernel draws from. */
    <T extends RndFunctionFactory.Generator> BatchRandomSource<T> random(FunctionExpression call) {
        return add(new BatchRandomSource<>(call));
    }

    /**
     * Whether the expression is scoped, so that it reads a column and a bind variable through their functions, see
     * {@link OperandSource}.
     */
    boolean readsRecord() {
        return scoped;
    }

    boolean saves(BoundExpression expression) {
        return waitingRoot != null && expression != waitingRoot && expression instanceof FunctionExpression;
    }

    /** The read of the sub-query of {@code operand} that {@code cursor} shares with the other drivers of the stage, or null. */
    @Nullable BatchScalarCursor.Shared shareScalar(BoundExpression operand, BatchScalarCursor cursor) {
        return BatchExpression.shareScalar(instantiator, operand, cursor);
    }

    /**
     * Classifies {@code operand} by where its value comes from: every reader of every value class reads an operand
     * through its source, see {@link OperandSource}.
     */
    OperandSource source(BoundExpression operand) {
        if (operand instanceof ColumnExpression) {
            return scoped ? OperandSource.FUNCTION : OperandSource.COLUMN;
        }
        if (operand instanceof BindVariableExpression) {
            return scoped ? OperandSource.FUNCTION : OperandSource.ROW_INDEPENDENT;
        }
        if (operand instanceof ConstantExpression) {
            return OperandSource.ROW_INDEPENDENT;
        }
        return operand instanceof FunctionExpression call && !saves(call) ? OperandSource.KERNEL : OperandSource.FUNCTION;
    }

    FixedWidthKernel symbolPattern(FunctionExpression call, TextOperands.SymbolColumn symbol, OutputSchema input) {
        return add(new BatchSymbolPattern(call, symbol, column(call.argumentAt(0), input)));
    }

    private BatchOperands.FunctionInput addInput(BoundExpression expression) {
        final BatchOperands.FunctionInput input = add(new BatchOperands.FunctionInput(this.expression, expression, isRowIndependent(expression)));
        functionInputs.add(input);
        return input;
    }

    private <T> T add(T part) {
        assert part instanceof BatchKernel.Bound || part instanceof BatchKernel.State || part instanceof BatchKernel.Preparable
                || part instanceof Closeable : "a part without a role: " + part;
        try {
            if (part instanceof BatchKernel.Preparable preparation) {
                preparations.add(preparation);
            }
            readsText |= part instanceof TextKernel;
            expression.addPart(part, callStart);
        } catch (Throwable th) {
            if (part instanceof Closeable closeable) {
                Misc.free(closeable, th);
            }
            throw th;
        }
        return part;
    }

    /** The reader of the function of the extension's call, over the arguments the expression computes. */
    private BatchOperands.FunctionInput callFunction() {
        final BatchOperands.FunctionInput call = bindInput(extensionCall);
        call.isCall = true;
        observesInput = true;
        return call;
    }

    /**
     * Whether the expression can evaluate a row before its consumer reads it: no row of it can fail and it reads no
     * text. A text kernel declares no failure of its own, so an expression that reads text evaluates only the rows its
     * consumer reads, a conservative rule.
     */
    private boolean canReadAhead() {
        return !canFail && !readsText;
    }

    private BatchExpression compileRoot(BoundExpression root, @Nullable FunctionExpression call, boolean constant) throws SqlException {
        try {
            final BatchKernel result;
            if (call == null) {
                // a column, a constant or a bind variable in its own type: a predicate's is a BOOLEAN, a projection's a
                // column of any type
                result = argumentValue(root, input);
            } else if (constant) {
                result = bindInput(root);
            } else if (ValueFamily.of(type).isFixedWidth()) {
                result = value(root, input);
            } else {
                result = call(call, input);
            }
            return complete(result, type, call);
        } catch (Throwable th) {
            Misc.free(expression, th);
            throw th;
        }
    }

    /**
     * The expression of a value no row of the input changes: a constant, a bind variable, a scalar sub-query or a
     * column of an outer query, see {@link #compileColumn}, which reads a column of the input through its kernel.
     */
    private BatchExpression compileValue(BoundExpression value) throws SqlException {
        assert isRowIndependent(value) || value instanceof OuterColumnExpression : value;
        try {
            return complete(functionValue(bindInput(value), type), type, null);
        } catch (Throwable th) {
            Misc.free(expression, th);
            throw th;
        }
    }

    /** Completes the expression with {@code result}, the root kernel of the value class of the result type. */
    private BatchExpression complete(BatchKernel result, int resultType, @Nullable FunctionExpression call) throws SqlException {
        FixedWidthKernel fixed = null;
        TextKernel text = null;
        BatchKernel wide = null;
        if (result instanceof FixedWidthKernel kernel && ValueFamily.of(resultType).isFixedWidth()) {
            fixed = kernel;
        } else if (result instanceof TextKernel kernel) {
            text = kernel;
        } else if (isWideResult(resultType, result)) {
            wide = result;
        } else if (result instanceof BatchSymbolKeys keys) {
            text = TextOperands.symbolKeys(keys);
        } else {
            assert call != null : "a function's value reads through the reader of its value class";
            throw wrongResult(call);
        }
        // the compile of a plan creates no function, and the parts prepare from the functions
        if (!isPlanning) {
            for (int i = 0, n = functionInputs.size(); i < n; i++) {
                instantiate(functionInputs.getQuick(i));
            }
            for (int i = 0, n = preparations.size(); i < n; i++) {
                preparations.getQuick(i).prepare(this);
            }
        }
        expression.complete(fixed, text, wide, canReadAhead(), observesInput);
        assert decided == null || decided.equals(expression.facts()) : "a build lowered an expression to other facts than its plan";
        return expression;
    }

    /**
     * Instantiates the function of {@code adapter} once its expression is compiled, before any part prepares: the
     * parts read the functions.
     */
    private void instantiate(BatchOperands.FunctionInput adapter) throws SqlException {
        final BoundExpression arg = adapter.expression;
        if (adapter.isCall) {
            final ObjList<MemoizerFunction> waits = mayWait ? saved : null;
            adapter.function = instantiator.instantiateWithArguments((FunctionExpression) arg, input, metadata, context, waits,
                    child -> recordArgument(child, input, metadata, instantiator, context, waits));
        } else if (scoped) {
            adapter.function = recordFunction(arg, input, metadata, instantiator, context, mayWait ? saved : null);
        } else if (arg instanceof FunctionExpression && BatchFunctionArgument.accepts(arg.getDataType())
                && (arg.getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
            adapter.function = nativeChild(adapter, arg);
        } else {
            // a call that reads rows reads through its kernel, see nativeChild, unless only its function computes its value:
            // a value no kernel family holds, as an extension's call computes
            assert !(arg instanceof FunctionExpression) || isRowIndependent(arg) || !BatchFunctionArgument.accepts(arg.getDataType()) : arg;
            adapter.function = instantiator.instantiateBatchExpression(arg, input, metadata, context, null);
        }
        if (mayWait && saved != null && !(arg instanceof ColumnExpression) && !adapter.function.isConstant()) {
            final MemoizerFunction memo = MemoizerFunction.newInstance(adapter.function);
            if (memo != null) {
                adapter.function = memo;
                saved.add(memo);
            }
        }
        if (adapter.fold && RuntimeConstFunction.isFoldable(adapter.function, arg.getFunctionFlags())
                && !SqlExecutionRequirements.requiresLiveWalProgress(arg)) {
            adapter.function = RuntimeConstFunction.newInstance(adapter.function);
        }
        adapter.expression = null;
    }

    /** Reads a row-independent operand into {@code value}: a constant at compile, a bind variable as the expression opens. */
    private <T extends RowIndependentValue> T independent(BoundExpression arg, T value) throws SqlException {
        if (arg instanceof ConstantExpression constant) {
            value.read(FunctionInstantiator.constantFunction(constant));
            return value;
        }
        final BindParameter parameter = BindParameter.of((BindVariableExpression) arg);
        onOpen((symbols, executionContext) -> value.read(parameter.open(symbols, executionContext)));
        return value;
    }

    /** The kernel of {@code call}, which a reader of the value class of {@code protocol} reads. */
    private <T> T kernel(FunctionExpression call, OutputSchema input, Class<T> protocol) throws SqlException {
        final BatchKernel kernel = call(call, input);
        if (protocol.isInstance(kernel)) {
            return protocol.cast(kernel);
        }
        throw wrongResult(call);
    }

    /** The fixed-width reader of {@code arg} by its source. */
    private FixedWidthKernel lower(BoundExpression arg, OutputSchema input) throws SqlException {
        final OperandSource source = source(arg);
        if (source == OperandSource.KERNEL) {
            final FunctionExpression call = (FunctionExpression) arg;
            final BatchKernel kernel = call(call, input);
            if (kernel instanceof FixedWidthKernel fixed) {
                return fixed;
            }
            // a decimal operation computes a narrow decimal in full, and a fixed-width reader reads its bits
            if (kernel instanceof DecimalKernel decimal && ValueFamily.of(arg.getDataType()) == ValueFamily.FIXED_DECIMAL) {
                return BatchDecimalInput.bits(decimal, arg.getDataType());
            }
            throw wrongResult(call);
        }
        final int type = arg.getDataType();
        // a family reads an operand of another value class through the reader of that class
        assert ValueFamily.of(type).isFixedWidth() : "not a fixed-width operand: " + ColumnType.nameOf(type);
        if (scoped && metadata != null && arg instanceof ColumnExpression column) {
            // A column over fixed metadata reads the record the callback supplies. An unbound column may still move.
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index >= 0 && input.getColumnType(index) == type && metadata.getColumnType(index) == type) {
                return fallible(row -> FixedBits.read(expression.record(row), index, type));
            }
        }
        return switch (source) {
            case COLUMN -> add(new BatchOperands.Column(column(arg, input), type));
            case ROW_INDEPENDENT -> arg instanceof ConstantExpression constant ? new BatchOperands.Constant(constant.getLongValue())
                    : independent(arg, new BatchOperands.Parameter(type));
            default -> arg instanceof CursorExpression cursor && PlanRules.isScalarValue(cursor) ? new BatchScalarValue(cursor, this).fixedBits()
                    : bindInput(arg);
        };
    }

    private Function nativeChild(BatchOperands.FunctionInput adapter, BoundExpression argument) throws SqlException {
        final BatchExpression child = compile(argument, input, metadata, instantiator, context, false, saved, false);
        if (child == null) {
            return null;
        }
        try {
            final Function function = new BatchFunctionArgument(child, argument.getDataType(), ignored -> adapter.currentRow).get();
            observesInput |= child.observesInput;
            adapter.child = child;
            return function;
        } catch (Throwable th) {
            Misc.free(child, th);
            throw th;
        }
    }

    /** The text kernel of a call of a text type, or of a SYMBOL kernel's keys. */
    private TextKernel textKernel(FunctionExpression call, OutputSchema input) throws SqlException {
        final BatchKernel kernel = call(call, input);
        if (kernel instanceof TextKernel text) {
            return text;
        }
        if (kernel instanceof BatchSymbolKeys keys) {
            return TextOperands.symbolKeys(keys);
        }
        throw wrongResult(call);
    }

    /** Prepares a part from the values of row-independent arguments, see {@link #prepare}. */
    @FunctionalInterface
    interface Preparation {
        void prepare(ObjList<Function> values, IntList positions) throws SqlException;
    }

    /** Reads one row's value from a function evaluated against that row's input record. */
    @FunctionalInterface
    public interface RowFunction {
        long get(Function function, Record record);
    }

    /**
     * The arguments of a call in the order its operation reads them, and whether the overload negates the operation's
     * result: a swapped overload declares its operation over its two arguments reversed.
     */
    static final class Operands {
        private final FunctionExpression call;
        private final boolean isNegated;
        private final boolean isSwapped;

        private Operands(FunctionExpression call) {
            this.call = call;
            this.isNegated = call.getOverload().isNegated();
            this.isSwapped = call.getOverload().isSwapped();
        }

        /** The operand at {@code index} of the operation. */
        BoundExpression at(int index) {
            return call.argumentAt(index(index));
        }

        /** The type the overload declares for the operand at {@code index}. */
        int declaredType(int index) {
            return call.getOverload().getArgType(index(index));
        }

        /** The argument of the call that is the operand at {@code index}. */
        int index(int index) {
            return isSwapped ? 1 - index : index;
        }

        boolean isNegated() {
            return isNegated;
        }

        ObjList<BoundExpression> list() {
            if (!isSwapped) {
                return call.getArguments();
            }
            final ObjList<BoundExpression> arguments = new ObjList<>(2);
            arguments.add(call.argumentAt(1));
            arguments.add(call.argumentAt(0));
            return arguments;
        }
    }

    /**
     * Caches a row-independent kernel once at open, deferring any error {@link RuntimeConstFunction#isDeferrableRuntimeError}
     * allows until a row actually evaluates the operand.
     */
    private static final class DeferredCache implements FixedWidthKernel {
        private final FixedWidthKernel source;
        private boolean hasInitError;
        private long value;

        private DeferredCache(FixedWidthKernel source) {
            this.source = source;
        }

        @Override
        public long get(int row) {
            return hasInitError ? source.get(row) : value;
        }

        void open() {
            hasInitError = false;
            try {
                value = source.get(0);
            } catch (RuntimeException e) {
                if (RuntimeConstFunction.isDeferrableRuntimeError(e)) {
                    hasInitError = true;
                    return;
                }
                throw e;
            }
        }
    }
}
