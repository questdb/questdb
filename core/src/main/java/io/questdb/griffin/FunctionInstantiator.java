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

package io.questdb.griffin;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.batch.BatchExpression;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ExpressionPlanData;
import io.questdb.griffin.batch.SubqueryPlan;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.DeferredScalarBooleanFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.functions.ScalarSubQueryBoundRefFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryDecimalFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.bool.BooleanSubQueryFunction;
import io.questdb.griffin.engine.functions.columns.RecordColumn;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal128Constant;
import io.questdb.griffin.engine.functions.constants.Decimal16Constant;
import io.questdb.griffin.engine.functions.constants.Decimal256Constant;
import io.questdb.griffin.engine.functions.constants.Decimal32Constant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.Decimal8Constant;
import io.questdb.griffin.engine.functions.constants.DecimalTypeConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.GeoHashTypeConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.IntervalStrConstant;
import io.questdb.griffin.engine.functions.constants.IntervalSymbolConstant;
import io.questdb.griffin.engine.functions.constants.IntervalVarcharConstant;
import io.questdb.griffin.engine.functions.constants.Long128Constant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullBinConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.groupby.FirstGeoHashGroupByFunctionShort;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.QuietCloseable;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * Turns bound expressions into executable functions for the generator from their selected overloads under the final
 * input layout, evaluates constant calls for the binder, and generates sub-queries on demand.
 */
public final class FunctionInstantiator implements Mutable {
    // the plan data of the described expressions the batch kernels compile for, innermost last, with the scalar copies
    // of each, see #enterBatchPlanData
    private final ObjList<ExpressionPlanData> batchPlanData = new ObjList<>();
    private final QuietCloseable batchPlanDataExit = this::exitBatchPlanData;
    private final ObjList<ExpressionPlanData.ScalarCopies> batchScalarCopies = new ObjList<>();
    private final MonotonicTimestampFunctionFactory.ConstantArguments constantArguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
    // the arguments the function of a call discards, see FunctionFactory.markDiscardedArguments()
    private final BitSet discardedArguments = new BitSet(BitSet.BITS_PER_WORD);
    private final ObjectPool<InstantiationArguments> instantiations;
    // A declined sub-query bound waits for the residual of its scan, whose output is its scope, to adopt it.
    private final CursorScopeMap<Function> parkedSubqueries = new CursorScopeMap<>();
    private final FunctionResolver resolver;
    // A pruning bound publishes its value to the consumers of the same sub-query over the output of its scan only.
    private final CursorScopeMap<ScalarTimestampBoundHolder> sharedBounds = new CursorScopeMap<>();
    private final SubqueryCompiler subqueryCompiler;
    private final ObjList<FunctionExpression> walWaitCalls = new ObjList<>();
    private BatchSubqueryPreparer batchSubqueryPreparer;
    private CairoEngine engine;
    private TableFunctionSources functionSources;
    private boolean hasOversizedInstantiationFrame;
    private ObjList<WaitWalFunction.Target> walTargets;
    // the functions built now are never evaluated, and their sub-queries stand in, see #beginSubqueryStandIns
    private int standInDepth;
    // learns the sub-queries that stand in, see #beginSubqueryStandIns
    private @Nullable SubqueryReads standInReads;
    private int workerCloneDepth;

    /**
     * Instantiates bound expressions for the planner; a query generates at the nesting depth the scope stack enters.
     */
    public FunctionInstantiator(SubqueryCompiler subqueryCompiler, FunctionResolver resolver, int minRetainedInstantiations) {
        this.subqueryCompiler = subqueryCompiler;
        this.instantiations = new ObjectPool<>(InstantiationArguments::new, 8, minRetainedInstantiations);
        this.resolver = resolver;
    }

    /**
     * Configures the window context of {@code executionContext} for a function of the window {@code spec}, whose rows
     * arrive in {@code scanDirection}: the partitioning and order of the spec, the partition keys of {@code keyTypes},
     * which {@code partitionRecord} computes and {@code partitionSink} copies, both null when binding or without keys,
     * then the frame of the window, over an input whose designated timestamp is column {@code timestampIndex} of
     * {@code timestampType}.
     */
    public static void configureWindowContext(
            SqlExecutionContext executionContext,
            WindowSpec spec,
            @Nullable VirtualRecord partitionRecord,
            @Nullable RecordSink partitionSink,
            @Transient ColumnTypes keyTypes,
            int scanDirection,
            int timestampIndex,
            int timestampType
    ) throws SqlException {
        final boolean isPartitioned = spec.getPartitionBy().size() > 0;
        final boolean isOrdered = spec.getOrderByColumnIds().size() > 0;
        executionContext.configureWindowContext(isPartitioned, partitionRecord, partitionSink, keyTypes, isOrdered, scanDirection,
                isOrdered ? spec.getOrderByPositions().getQuick(0) : -1, spec.getFramingMode(),
                spec.getRowsLo(), spec.getRowsLoExprTimeUnit(), spec.getRowsLoExprPos(), spec.getRowsLoKindPos(),
                spec.getRowsHi(), spec.getRowsHiExprTimeUnit(), spec.getRowsHiExprPos(), spec.getRowsHiKindPos(),
                spec.getExclusionKind(), spec.getExclusionKindPos(), timestampIndex, timestampType, spec.isIgnoreNulls(),
                spec.getNullsDescPos());
    }

    /**
     * The constant function the generator builds for a bound constant; the right operand of an interval IN, and an IN
     * list element that spells intervals, keep the intervals the binder parsed.
     */
    public static Function constantFunction(ConstantExpression constant) {
        final IntervalSearch search = constant.getIntervalSearch();
        if (search != null) {
            return switch (ColumnType.tagOf(constant.getDataType())) {
                case ColumnType.STRING -> new IntervalStrConstant(constant.getStrValue(), search);
                case ColumnType.VARCHAR -> new IntervalVarcharConstant(constant.getVarcharValue(), search);
                default -> new IntervalSymbolConstant(constant.getStrValue(), search);
            };
        }
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.ARRAY_STRING -> constant.getStringArrayValue();
            case ColumnType.TIMESTAMP -> TimestampConstant.newInstance(constant.getLongValue(), constant.getDataType());
            case ColumnType.STRING -> StrConstant.fromValue(constant.getStrValue());
            case ColumnType.SYMBOL -> SymbolConstant.fromValue(constant.getStrValue());
            case ColumnType.VARCHAR -> VarcharConstant.fromValue(constant.getVarcharValue());
            case ColumnType.BYTE -> ByteConstant.newInstance((byte) constant.getLongValue());
            case ColumnType.SHORT -> ShortConstant.newInstance((short) constant.getLongValue());
            case ColumnType.DATE -> DateConstant.newInstance(constant.getLongValue());
            case ColumnType.IPv4 -> IPv4Constant.newInstance((int) constant.getLongValue());
            case ColumnType.CHAR -> CharConstant.newInstance((char) constant.getLongValue());
            case ColumnType.BOOLEAN -> BooleanConstant.of(constant.getLongValue() != 0);
            case ColumnType.INT -> IntConstant.newInstance((int) constant.getLongValue());
            case ColumnType.LONG -> LongConstant.newInstance(constant.getLongValue());
            case ColumnType.LONG256 -> new Long256Constant(constant.getLong256Value());
            case ColumnType.UUID -> new UuidConstant(constant.getLong128Lo(), constant.getLong128Hi());
            case ColumnType.LONG128 -> new Long128Constant(constant.getLong128Lo(), constant.getLong128Hi());
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    Constants.getGeoHashConstantWithType(constant.getLongValue(), constant.getDataType());
            case ColumnType.FLOAT -> new FloatConstant(constant.getFloatValue());
            case ColumnType.DOUBLE -> new DoubleConstant(constant.getDoubleValue());
            case ColumnType.NULL -> NullConstant.NULL;
            case ColumnType.DECIMAL8 -> new Decimal8Constant((byte) constant.getLongValue(), constant.getDataType());
            case ColumnType.DECIMAL16 -> new Decimal16Constant((short) constant.getLongValue(), constant.getDataType());
            case ColumnType.DECIMAL32 -> new Decimal32Constant((int) constant.getLongValue(), constant.getDataType());
            case ColumnType.DECIMAL64 -> new Decimal64Constant(constant.getLongValue(), constant.getDataType());
            case ColumnType.DECIMAL128 ->
                    new Decimal128Constant(constant.getDecimalLh(), constant.getLongValue(), constant.getDataType());
            case ColumnType.DECIMAL256 -> new Decimal256Constant(constant.getDecimalHh(), constant.getDecimalHl(),
                    constant.getDecimalLh(), constant.getLongValue(), constant.getDataType());
            case ColumnType.INTERVAL ->
                    new IntervalConstant(constant.getLongValue(), constant.getIntervalHi(), constant.getDataType());
            case ColumnType.BINARY -> NullBinConstant.INSTANCE;
            default -> throw new IllegalStateException("unexpected constant type");
        };
    }

    public static Function createColumnFunction(int position, int index, int type, boolean isSymbolTableStatic) throws SqlException {
        return FunctionResolver.createColumn(position, index, type, isSymbolTableStatic);
    }

    public static Function createColumnFunction(int position, int index, int type, OutputSchema input) throws SqlException {
        if (ColumnType.tagOf(type) != ColumnType.RECORD) {
            return createColumnFunction(position, index, type, input.isSymbolTableStatic(index));
        }
        final OutputSchema record = input.getMetadata(index);
        if (record == null) {
            throw new IllegalStateException("record column has no metadata");
        }
        return new RecordColumn(index, recordMetadata(record));
    }

    /**
     * The metadata of the fields of a RECORD whose fields {@code schema} describes, as the function that reads a RECORD
     * column reports it, see {@link RecordColumn#getMetadata()}.
     */
    public static RecordMetadata recordMetadata(OutputSchema schema) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            final OutputSchema fields = schema.getMetadata(i);
            metadata.add(new TableColumnMetadata(Chars.toString(schema.getColumnName(i)), schema.getColumnType(i), IndexType.NONE, 0,
                    schema.isSymbolTableStatic(i), fields != null ? recordMetadata(fields) : null));
        }
        metadata.setTimestampIndex(schema.getTimestampIndex());
        return metadata;
    }

    /**
     * Builds every sub-query of the functions built until {@link #endSubqueryStandIns} as a stand-in that never opens
     * and generates nothing: nothing evaluates those functions, such as the bounds of runtime intervals that a planner
     * extracts only to record their template, from which each execution builds its own. {@code reads} learns each
     * sub-query that stands in, which the executions read.
     */
    public void beginSubqueryStandIns(SubqueryReads reads) {
        assert standInDepth == 0 || standInReads == reads : "nested stand-ins report to another reader";
        standInReads = reads;
        standInDepth++;
    }

    public void beginWorkerClones() {
        workerCloneDepth++;
    }

    @Override
    public void clear() {
        clear(true);
    }

    /**
     * Binds {@code wait} to the WAL target of {@code call} for the execution. The plan binds a call of the statement
     * more than once, as the scan's intervals and the SAMPLE BY bucket read one FROM: the bound copies of a call, which
     * keep its position, share its target.
     */
    public void bindWalWait(FunctionExpression call, WaitWalFunction wait) {
        int index = -1;
        for (int i = 0, n = walWaitCalls.size(); i < n; i++) {
            final FunctionExpression bound = walWaitCalls.getQuick(i);
            if (bound.getPosition() == call.getPosition() && LogicalPlans.isSameExpression(bound, call)) {
                index = i;
                break;
            }
        }
        if (index < 0) {
            index = walWaitCalls.size();
            walWaitCalls.add(call);
            if (walTargets == null) {
                walTargets = new ObjList<>();
            }
            walTargets.add(new WaitWalFunction.Target());
        }
        wait.enableSavedWait(walTargets.getQuick(index));
    }

    public ObjList<WaitWalFunction.Target> takeWalTargets() {
        final ObjList<WaitWalFunction.Target> targets = walTargets;
        walTargets = null;
        walWaitCalls.clear();
        return targets;
    }

    /**
     * Releases per-expression state without ending the statement's retention window.
     */
    public void reset() {
        clear(false);
    }

    void setBatchSupport(CairoEngine engine, TableFunctionSources functionSources, BatchSubqueryPreparer batchSubqueryPreparer) {
        this.engine = engine;
        this.functionSources = functionSources;
        this.batchSubqueryPreparer = batchSubqueryPreparer;
    }

    private void clear(boolean isEndOfStatement) {
        Throwable failure = null;
        for (int i = 0, n = parkedSubqueries.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, parkedSubqueries.set(i, null));
        }
        parkedSubqueries.clear();
        if (isEndOfStatement) {
            instantiations.clear();
            if (hasOversizedInstantiationFrame) {
                boolean isStillOversized = false;
                for (int i = 0, n = instantiations.getCapacity(); i < n; i++) {
                    isStillOversized |= instantiations.peekQuick(i).trim();
                }
                hasOversizedInstantiationFrame = isStillOversized;
            }
        } else {
            instantiations.rewind(0);
        }
        sharedBounds.clear();
        takeWalTargets();
        standInDepth = 0;
        standInReads = null;
        workerCloneDepth = 0;
        CairoException.rethrowCleanupFailure(failure);
    }

    public void endSubqueryStandIns() {
        if (--standInDepth == 0) {
            standInReads = null;
        }
    }

    public void endWorkerClones() {
        workerCloneDepth--;
    }

    /**
     * The plan of the sub-query {@code cursor} reads, which the batch plan that reads it prepares before it describes
     * its consumers, read as its consumer reads it, as page frames with {@code pageFrames}; see
     * {@link io.questdb.griffin.batch.BatchPlanGenerator#prepareSubquery}.
     */
    public SubqueryPlan prepareBatchSubquery(CursorExpression cursor, SqlExecutionContext context, boolean pageFrames) throws SqlException {
        assert batchSubqueryPreparer != null : "the instantiator prepares no batch sub-query";
        final boolean previous = context.isPageFrameRead();
        final int cloneDepth = workerCloneDepth;
        context.setPageFrameRead(pageFrames);
        workerCloneDepth = 0;
        try {
            return batchSubqueryPreparer.prepare(cursor.getSubquery(), context);
        } finally {
            workerCloneDepth = cloneDepth;
            context.setPageFrameRead(previous);
        }
    }

    /**
     * Evaluates a call whose arguments are all compile-time constants or type constants, folds its result into a
     * constant function, and returns it for the caller to convert and close.
     */
    public Function evaluateConstantCall(
            FunctionFactoryDescriptor overload,
            int position,
            CharSequence name,
            @Nullable @Transient ObjList<BoundExpression> arguments,
            @Nullable @Transient IntList positions,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return evaluateConstantCall(overload, position, name, arguments, positions, input, executionContext, false);
    }

    /**
     * Evaluates the call as {@link #evaluateConstantCall} does, but returns the function itself when its constant
     * would read another value than the function reads as an argument of an instantiated expression, see
     * {@link #isValueKeptByConstant}.
     */
    public Function evaluateConstantCallAsInstantiated(
            FunctionFactoryDescriptor overload,
            int position,
            CharSequence name,
            @Nullable @Transient ObjList<BoundExpression> arguments,
            @Nullable @Transient IntList positions,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return evaluateConstantCall(overload, position, name, arguments, positions, input, executionContext, true);
    }

    /**
     * An owned factory of the sub-query for a consumer that reads it directly. The sub-query owns the functions it
     * generates, also when a worker clone generates it.
     */
    public RecordCursorFactory generateSubquery(CursorExpression cursor, SqlExecutionContext executionContext) throws SqlException {
        final int cloneDepth = workerCloneDepth;
        workerCloneDepth = 0;
        try {
            return subqueryCompiler.generateSubquery(cursor.getSubquery(), executionContext);
        } finally {
            workerCloneDepth = cloneDepth;
        }
    }

    /**
     * The engine of the compiler the instantiator builds functions for.
     */
    public CairoEngine getEngine() {
        return engine;
    }

    /**
     * An owned factory of the table function source {@code plan}: the one binding created, once, and then a new one
     * from the source's call for each execution that builds the source again.
     */
    public RecordCursorFactory takeSourceFactory(FunctionSourcePlan plan, SqlExecutionContext executionContext) throws SqlException {
        return functionSources.takeSourceFactory(plan, executionContext);
    }

    /**
     * The mark of the scalar bounds the scans generated so far share, which {@link #releaseSharedBounds} takes.
     */
    public int getSharedBoundMark() {
        return sharedBounds.size();
    }

    /**
     * Builds an independent closure from selected overloads under the given input layout; the caller owns the returned
     * root.
     */
    public Function instantiate(BoundExpression expression, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        return instantiate(expression, input, null, executionContext);
    }

    Function instantiateRecordExpression(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                         SqlExecutionContext context) throws SqlException {
        return instantiateRecordExpression(expression, input, metadata, context, null);
    }

    /**
     * {@code saved}: the memoizers of a batch kernel whose waits register with the task-wait sink it runs under, or null.
     */
    private Function instantiateRecordExpression(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                                 SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        if (context.getQueryEngine() == QueryEngine.BATCH) {
            final Function kernel = BatchExpression.recordArgument(expression, input, metadata, this, context, saved);
            if (kernel != null) {
                return kernel;
            }
        }
        return instantiate(expression, input, metadata, context);
    }

    Function instantiateScanBound(BoundExpression expression, OutputSchema input, RecordMetadata metadata, SqlExecutionContext context,
                                  @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        return (expression.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0
                ? instantiateRecordExpression(expression, input, metadata, context, saved) : instantiate(expression, input, metadata, context);
    }

    /**
     * Final metadata determines dictionary capabilities of the selected physical input.
     */
    public Function instantiate(
            BoundExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (metadata != null && metadata.getColumnCount() != input.getColumnCount()) {
            throw new IllegalStateException("bound function input metadata has changed");
        }
        checkAdministrativeCalls(expression, executionContext);
        final int mark = instantiations.getPos();
        try {
            return instantiateNew(expression, input, metadata, executionContext);
        } finally {
            instantiations.rewind(mark);
        }
    }

    /**
     * Builds aggregates with native column accessors after the physical layout is final, preserving direct-input and
     * static-symbol optimizations. The caller owns the returned root; metadata is borrowed only during construction.
     */
    public Function instantiateAggregate(
            FunctionExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final FunctionFactoryDescriptor overload = expression.getOverload();
        assert expression.isAggregate();
        if (overload.isRowCount()) {
            return instantiate(expression, input, executionContext);
        }
        if (metadata == null || metadata.getColumnCount() != input.getColumnCount()) {
            throw new IllegalStateException("bound aggregate input metadata has changed");
        }
        checkAdministrativeCalls(expression, executionContext);
        final int mark = instantiations.getPos();
        try {
            final ChildCompiler children = executionContext.getQueryEngine() == QueryEngine.BATCH
                    ? arg -> BatchExpression.recordArgument(arg, input, metadata, this, executionContext, null) : null;
            return instantiateNew(expression, input, metadata, executionContext, null, children);
        } finally {
            instantiations.rewind(mark);
        }
    }

    /**
     * Builds the call over the arguments {@code arguments} compiles, which can read values another stage computed for
     * them. The bound flags of the call describe its arguments as bound, so they are not checked against the result.
     */
    public Function instantiateCall(FunctionExpression call, ChildCompiler arguments, SqlExecutionContext executionContext) throws SqlException {
        final int count = call.getArgumentCount();
        final ObjList<Function> args = new ObjList<>(count);
        final IntList positions = new IntList(count);
        try {
            for (int i = 0; i < count; i++) {
                args.add(arguments.compile(call.argumentAt(i)));
                positions.add(call.getArgumentPosition(i));
            }
            FunctionResolver.wrapRuntimeConstants(call, args, executionContext);
            final FunctionFactoryDescriptor overload = call.getOverload();
            return resolver.createFunction(overload, call.getPosition(), overload.getName(), count == 0 ? null : args,
                    count == 0 ? null : positions, executionContext);
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        }
    }

    public FunctionExpression bindCast(BoundExpression from, int to, int position, SqlExecutionContext context) throws SqlException {
        final ObjList<Function> probes = new ObjList<>(2);
        probes.add(FunctionResolver.createColumn(position, 0, from.getDataType(), false));
        probes.add(typeConstant(to));
        final IntList positions = new IntList(2);
        positions.add(position);
        positions.add(position);
        final FunctionFactoryDescriptor factory = resolver.selectOverload("cast", position, probes, positions, context);
        final ObjList<BoundExpression> args = new ObjList<>(2);
        args.add(from);
        args.add(new TypeExpression().of(to, position));
        return new FunctionExpression().of(factory, args, positions, to, from.getFunctionFlags(), position);
    }

    /**
     * A FILL value for a column of {@code targetType}: cast when the column is an array, while a value of another
     * type converts through its getters, as legacy's fill reads it. The caller owns the returned root.
     */
    public Function instantiateFillValue(BoundExpression value, int targetType, OutputSchema input, RecordMetadata metadata,
                                         SqlExecutionContext executionContext) throws SqlException {
        return convertFillValue(value, targetType, instantiate(value, input, metadata, executionContext), executionContext);
    }

    public Function convertFillValue(BoundExpression value, int targetType, Function fill, SqlExecutionContext executionContext) throws SqlException {
        if (fill.getType() == targetType || !ColumnType.isArray(targetType)) {
            return fill;
        }
        final Function cast = resolver.createImplicitCast(value.getPosition(), fill, targetType, executionContext);
        if (cast == null) {
            // legacy fills with the value as it is and fails reading an array from it
            final int type = fill.getType();
            Misc.free(fill);
            throw SqlException.$(value.getPosition(), "fill value of type ").put(ColumnType.nameOf(type))
                    .put(" cannot fill column of type ").put(ColumnType.nameOf(targetType));
        }
        return cast;
    }

    public Function instantiateUpdateAssignment(BoundExpression expression, int targetType, OutputSchema input,
                                                RecordMetadata metadata, SqlExecutionContext executionContext) throws SqlException {
        return instantiateUpdateAssignment(expression, targetType, input, metadata, executionContext, null);
    }

    public Function instantiateUpdateAssignment(BoundExpression expression, int targetType, OutputSchema input, RecordMetadata metadata,
                                                SqlExecutionContext executionContext, @Nullable ChildCompiler compiler) throws SqlException {
        if (metadata.getColumnCount() != input.getColumnCount()) {
            throw new IllegalStateException("bound function input metadata has changed");
        }
        if (compiler != null) {
            final Function compiled = compiler.compile(expression);
            if (compiled != null) {
                return convertUpdateFunction(compiled, targetType, expression.getPosition(), executionContext);
            }
        }
        return convertUpdateFunction(instantiate(expression, input, metadata, executionContext), targetType,
                expression.getPosition(), executionContext);
    }

    /**
     * Reconstructs a window under the caller's final WindowContext and physical
     * input layout. The returned window owns its arguments and partition functions.
     * On failure the caller still closes the context's partition function list.
     */
    public WindowFunction instantiateWindow(
            FunctionExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return instantiateWindow(expression, input, metadata, executionContext, null);
    }

    public WindowFunction instantiateWindow(
            FunctionExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            @Nullable ObjList<MemoizerFunction> saved
    ) throws SqlException {
        return instantiateWindow(expression, input, metadata, executionContext, saved, null);
    }

    public WindowFunction instantiateWindow(
            FunctionExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            @Nullable ObjList<MemoizerFunction> saved,
            @Nullable ChildCompiler children
    ) throws SqlException {
        assert expression.isWindow();
        if (executionContext.getWindowContext().isEmpty()) {
            throw SqlException.emptyWindowContext(expression.getPosition());
        }
        if (metadata == null || metadata.getColumnCount() != input.getColumnCount()) {
            throw new IllegalStateException("bound window input metadata has changed");
        }
        checkAdministrativeCalls(expression, executionContext);
        final int mark = instantiations.getPos();
        try {
            return (WindowFunction) instantiateNew(expression, input, metadata, executionContext, saved, children);
        } finally {
            instantiations.rewind(mark);
        }
    }

    /**
     * Builds one aggregate list per worker, aligned with the owners: a worker shares a thread-safe
     * owner and owns its own clone of any other. Returns null when every owner is thread-safe; on
     * failure closes the clones built so far.
     */
    public ObjList<ObjList<GroupByFunction>> instantiateWorkerAggregates(
            ObjList<FunctionExpression> expressions,
            OutputSchema input,
            RecordMetadata metadata,
            ObjList<GroupByFunction> owners,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return instantiateWorkerLists(owners, workerCount, (index, owner) -> {
            final GroupByFunction function = (GroupByFunction) instantiateAggregate(expressions.getQuick(index), input, metadata, executionContext);
            function.initValueIndex(owner.getValueIndex());
            return function;
        });
    }

    /**
     * Builds one function list per worker, aligned with the owners: a worker shares a thread-safe
     * owner and owns its own clone of any other. Returns null when every owner is thread-safe; on
     * failure closes the clones built so far.
     */
    public ObjList<ObjList<Function>> instantiateWorkerFunctions(
            ObjList<BoundExpression> expressions,
            OutputSchema input,
            RecordMetadata metadata,
            ObjList<Function> owners,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return instantiateWorkerLists(
                owners,
                workerCount,
                (index, owner) -> instantiate(expressions.getQuick(index), input, metadata, executionContext)
        );
    }

    /**
     * Builds one owned clone of the owner per worker. Returns null when the owner is thread-safe;
     * on failure frees the clones built so far.
     */
    public ObjList<Function> instantiateWorkers(
            BoundExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            Function owner,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (workerCount <= 0 || owner.isThreadSafe()) {
            return null;
        }
        final ObjList<Function> workers = new ObjList<>(workerCount);
        beginWorkerClones();
        try {
            for (int i = 0; i < workerCount; i++) {
                workers.add(instantiate(expression, input, metadata, executionContext));
            }
            return workers;
        } catch (Throwable th) {
            Misc.freeObjList(workers, th);
            throw th;
        } finally {
            endWorkerClones();
        }
    }

    /**
     * Validates an UPDATE assignment expression against {@code targetType} and returns the type the converted
     * assignment produces, without leaving any constructed function open.
     */
    /**
     * Frees the declined sub-query bounds that the residual of the scan whose output is {@code scope} did not adopt;
     * returns {@code failure} with any failure to free them folded in.
     */
    public @Nullable Throwable releaseParkedSubqueries(@Nullable Throwable failure, OutputSchema scope) {
        for (int i = parkedSubqueries.size() - 1; i >= 0; i--) {
            if (parkedSubqueries.scopeAt(i) == scope) {
                failure = Misc.freeBestEffort(failure, parkedSubqueries.remove(i));
            }
        }
        return failure;
    }

    /**
     * Ends the sharing of the scalar bounds the scans shared since {@code mark}, see {@link #getSharedBoundMark}: the
     * generation that built the scans and their consumers is over.
     */
    public void releaseSharedBounds(int mark) {
        assert mark <= sharedBounds.size() : "shared scalar bounds released out of order";
        sharedBounds.truncate(mark);
    }

    public int resolveUpdateAssignmentType(
            BoundExpression expression,
            int targetType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (expression instanceof ConstantExpression constant) {
            final Function converted = convertUpdateFunction(constantFunction(constant), targetType, expression.getPosition(), executionContext);
            try {
                return converted.getType();
            } finally {
                Misc.free(converted);
            }
        }
        final int fromType = expression.getDataType();
        if (!LogicalPlans.isUpdateCast(fromType, targetType)) {
            return fromType;
        }
        return FunctionResolver.hasImplicitCast(fromType, targetType) ? targetType : fromType;
    }

    /**
     * Rejects the first administrative call, see {@link FunctionExpression#getAdministrativeFact()}, that code
     * generation would adopt or build for the expression while it generates a view's PIVOT IN subquery, before any
     * call of the expression runs. Binding admits one only in a sub-query nested in that subquery, which runs only the
     * calls its generated plan keeps, as master constructs only those scalars while the subquery is flagged
     * (cd8749a10a); see FunctionBinder.bindSubquery(). The description names the calls master builds in the order it
     * builds them, a call a fold removed included, see {@link RequirementFact#firstAdministrative}.
     */
    private static void checkAdministrativeCalls(BoundExpression expression, SqlExecutionContext executionContext) throws SqlException {
        if (executionContext.isViewMetadataSubquery()) {
            SqlExecutionRequirements.checkViewMetadataSubquery(RequirementFact.firstAdministrative(expression));
        }
    }

    private static Function typeConstant(int dataType) {
        if (ColumnType.isGeoHash(dataType)) {
            return GeoHashTypeConstant.getInstanceByPrecision(ColumnType.getGeoHashBits(dataType));
        }
        if (ColumnType.isDecimal(dataType)) {
            return new DecimalTypeConstant(ColumnType.getDecimalPrecision(dataType), ColumnType.getDecimalScale(dataType));
        }
        return Constants.getTypeConstant(dataType);
    }

    private static Function deferScalar(Function function, CursorExpression cursor, SqlExecutionContext executionContext) {
        return executionContext.getQueryEngine() == QueryEngine.BATCH && function instanceof DeferredScalarBooleanFunction.Scalar scalar
                && SqlExecutionRequirements.requiresLiveWalProgress(cursor) ? new DeferredScalarBooleanFunction(scalar) : function;
    }

    /**
     * Makes the batch kernels this instantiator compiles select their overloads through {@code planData}, the plan data
     * of a described expression, and share the results of scalar sub-queries through {@code copies}, or none for null,
     * until the returned scope closes; scopes nest.
     */
    public QuietCloseable enterBatchPlanData(ExpressionPlanData planData, @Nullable ExpressionPlanData.ScalarCopies copies) {
        batchPlanData.add(planData);
        batchScalarCopies.add(copies);
        return batchPlanDataExit;
    }

    public @Nullable ExpressionPlanData getBatchPlanData() {
        final int n = batchPlanData.size();
        return n > 0 ? batchPlanData.getQuick(n - 1) : null;
    }

    public @Nullable ExpressionPlanData.ScalarCopies getBatchScalarCopies() {
        final int n = batchScalarCopies.size();
        return n > 0 ? batchScalarCopies.getQuick(n - 1) : null;
    }

    private static void closeWorkers(ObjList<? extends ObjList<? extends Function>> workers, Throwable primary) {
        for (int i = 0, n = workers.size(); i < n; i++) {
            PerWorkerFunctionList.close(workers.getQuick(i), primary);
        }
    }

    /**
     * The constness a function of {@code flags} reports, {@link BoundExpression#CONSTANT},
     * {@link BoundExpression#RUNTIME_CONSTANT} or neither: a constant that also reports itself runtime constant is a
     * constant.
     */
    private static int constnessOf(int flags) {
        return (flags & BoundExpression.CONSTANT) != 0 ? BoundExpression.CONSTANT : flags & BoundExpression.RUNTIME_CONSTANT;
    }

    private static boolean isThreadSafe(ObjList<? extends Function> functions) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (!functions.getQuick(i).isThreadSafe()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the constant {@link FunctionResolver#functionToConstant} folds the constant {@code function} into reads
     * the value the function reads: a DOUBLE or FLOAT constant reads an infinity as NULL.
     */
    private static boolean isValueKeptByConstant(Function function) {
        final int tag = ColumnType.tagOf(function.getType());
        if (tag != ColumnType.DOUBLE && tag != ColumnType.FLOAT) {
            return true;
        }
        final double value = function.getDouble(null);
        return Double.isNaN(value) || Numbers.isFinite(value);
    }

    /**
     * Consumes the input and returns its only owning root.
     */
    private Function convertUpdateFunction(Function function, int targetType, int position, SqlExecutionContext executionContext) throws SqlException {
        if (LogicalPlans.isUpdateCast(function.getType(), targetType)) {
            final Function cast = resolver.createImplicitCast(position, function, targetType, executionContext);
            if (cast != null) {
                function = cast;
            }
        }
        return targetType == ColumnType.SYMBOL && function instanceof NullConstant ? SymbolConstant.NULL : function;
    }

    private void exitBatchPlanData() {
        batchPlanData.popLast();
        batchScalarCopies.popLast();
    }

    private Function evaluateConstantCall(
            FunctionFactoryDescriptor overload,
            int position,
            CharSequence name,
            @Nullable @Transient ObjList<BoundExpression> arguments,
            @Nullable @Transient IntList positions,
            OutputSchema input,
            SqlExecutionContext executionContext,
            boolean isValueKept
    ) throws SqlException {
        final int mark = instantiations.getPos();
        try {
            final InstantiationArguments frame = instantiations.next();
            final int count = arguments == null ? 0 : arguments.size();
            if (frame.prepare(count)) {
                hasOversizedInstantiationFrame = true;
            }
            try {
                for (int i = 0; i < count; i++) {
                    frame.functions.setQuick(i, instantiateNew(arguments.getQuick(i), input, null, executionContext));
                    frame.positions.setQuick(i, positions.getQuick(i));
                }
                final Function function = resolver.createFunction(
                        overload,
                        position,
                        name,
                        count == 0 ? null : frame.functions,
                        count == 0 ? null : frame.positions,
                        executionContext
                );
                final boolean isFolded;
                try {
                    isFolded = function.isConstant() && (!isValueKept || isValueKeptByConstant(function));
                } catch (Throwable th) {
                    Misc.free(function, th);
                    throw th;
                }
                return isFolded ? resolver.functionToConstant(function, position) : function;
            } catch (Throwable th) {
                Misc.freeObjList(frame.functions, th);
                throw th;
            } finally {
                frame.clear();
            }
        } finally {
            instantiations.rewind(mark);
        }
    }

    private boolean hasSharedBoundArgument(FunctionExpression call, OutputSchema input) {
        if (sharedBounds.size() > 0) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (call.argumentAt(i) instanceof CursorExpression cursor && sharedBounds.indexOf(cursor, input) >= 0) {
                    return true;
                }
            }
        }
        return false;
    }

    public Function instantiateBatchExpression(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                               SqlExecutionContext executionContext, ObjList<MemoizerFunction> saved) throws SqlException {
        final Function function;
        if (saved == null || !SqlExecutionRequirements.requiresLiveWalProgress(expression)) {
            function = instantiate(expression, input, metadata, executionContext);
        } else {
            final int mark = instantiations.getPos();
            try {
                function = instantiateNew(expression, input, metadata, executionContext, saved, null);
            } finally {
                instantiations.rewind(mark);
            }
        }
        return expression.getDataType() == ColumnType.CURSOR
                ? BatchRecordCursorFactory.cursorArgument(function, expression, executionContext) : function;
    }

    public Function instantiateWithArguments(FunctionExpression expression, OutputSchema input, RecordMetadata metadata,
                                             SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved, ChildCompiler children) throws SqlException {
        final boolean mayWait = saved != null && SqlExecutionRequirements.requiresLiveWalProgress(expression);
        final int mark = instantiations.getPos();
        try {
            return instantiateNew(expression, input, metadata, context, mayWait ? saved : null, children);
        } finally {
            instantiations.rewind(mark);
        }
    }

    private Function instantiateCall(
            FunctionExpression call,
            InstantiationArguments frame,
            OutputSchema input,
            SqlExecutionContext executionContext,
            @Nullable ObjList<MemoizerFunction> saved
    ) throws SqlException {
        final int count = call.getArgumentCount();
        FunctionFactoryDescriptor overload = call.getOverload();
        final boolean hasSharedBound = hasSharedBoundArgument(call, input);
        if (hasSharedBound) {
            resolver.wrapRuntimeConstants(frame.functions, executionContext);
            overload = sharedBoundOverload(overload);
        } else {
            FunctionResolver.wrapRuntimeConstants(call, frame.functions, executionContext);
        }
        assert FunctionResolver.isTemporalTextConverted(overload, frame.functions) : "bound call does not record the conversion of its text";
        // The resolver empties the argument list once the factory consumes it.
        final int timestampIndex = call.getTimestampArgumentIndex();
        final Function timestampArgument = ParanoiaState.PLAN_PARANOIA_MODE && timestampIndex >= 0 ? frame.functions.getQuick(timestampIndex) : null;
        final int declaredConstness = ParanoiaState.PLAN_PARANOIA_MODE ? declaredConstness(call, overload, frame.functions) : -1;
        Function function = resolver.createFunction(overload, call.getPosition(), overload.getName(),
                count == 0 ? null : frame.functions, count == 0 ? null : frame.positions, executionContext);
        if (hasSharedBound) {
            return function;
        }
        if (ColumnType.isArray(function.getType()) && function.isConstant()) {
            function = resolver.functionToConstant(function, call.getPosition());
        }
        try {
            // The binder may type a function whose own type is undefined, such as an empty array a CAST types
            // without a cast node or an array function an UPDATE assignment types; the rebuilt function takes
            // the type the binding records, as a bind variable does.
            if (ColumnType.isUndefined(function.getType()) && !ColumnType.isUndefined(call.getDataType())) {
                function.assignType(call.getDataType(), executionContext.getBindVariableService());
            }
            // Optimiser-built calls may record a weaker stability than the built function proves; the bound
            // flags stay the conservative ones optimisations relied on. The function does not report the binding's
            // designated timestamp and ordered input flags, nor the vector implementation the binder records, and
            // static symbol table capability follows the final input metadata (verified against generated factories
            // by SqlCodeGenerator.physicalPropertyMismatch).
            final int ignored = BoundExpression.DESIGNATED_TIMESTAMP
                    | BoundExpression.ORDERED_INPUT
                    | BoundExpression.STATIC_SYMBOL_TABLE
                    | BoundExpression.VECTOR_AGGREGATE;
            final int flags = call.getFunctionFlags() & ~ignored;
            final int actualFlags = FunctionFlags.of(function) & ~BoundExpression.STATIC_SYMBOL_TABLE;
            if (function.getType() != call.getDataType() || ParanoiaState.PLAN_PARANOIA_MODE
                    && (actualFlags & (flags | ~BoundExpression.STABLE_WITHIN_EXECUTION)) != flags) {
                throw new IllegalStateException("bound function semantics have changed [sig="
                        + overload.getFactory().getSignature()
                        + ", type=" + ColumnType.nameOf(function.getType())
                        + ", expectedType=" + ColumnType.nameOf(call.getDataType())
                        + ", flags=" + actualFlags
                        + ", expectedFlags=" + flags + ']');
            }
            if (ParanoiaState.PLAN_PARANOIA_MODE && !isDeclaredTimestampOrder(call, function, timestampArgument)) {
                throw new IllegalStateException("declared timestamp order differs from the built function");
            }
            if (ParanoiaState.PLAN_PARANOIA_MODE && declaredConstness >= 0 && constnessOf(FunctionFlags.of(function)) != declaredConstness) {
                throw new IllegalStateException("declared constness differs from the built function: " + overload.getFactory().getSignature());
            }
            if (ParanoiaState.PLAN_PARANOIA_MODE && function instanceof GroupByFunction groupBy
                    && !(groupBy instanceof FirstGeoHashGroupByFunctionShort)
                    && groupBy.getSampleByFlags() != overload.getFactory().getSampleByFlags()) {
                throw new IllegalStateException("declared sample by flags differ from the built function: " + overload.getFactory().getSignature());
            }
            if (saved != null && function instanceof WaitWalFunction wait) {
                bindWalWait(call, wait);
            }
            if (count == 2 && call.argumentAt(1) instanceof CursorExpression cursor) {
                return deferScalar(function, cursor, executionContext);
            }
            return function;
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    private Function instantiateLeaf(
            BoundExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (expression instanceof ColumnExpression column) {
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index < 0 || input.getColumnType(index) != column.getDataType()) {
                throw new IllegalStateException("bound function input has changed");
            }
            if (metadata != null) {
                if (metadata.getColumnType(index) != column.getDataType()) {
                    throw new IllegalStateException("bound aggregate input type has changed");
                }
                return FunctionResolver.createColumn(column.getPosition(), index, metadata);
            }
            return createColumnFunction(column.getPosition(), index, column.getDataType(), input);
        }
        if (expression instanceof OuterColumnExpression outer) {
            return createColumnFunction(outer.getPosition(), 0, outer.getDataType(), outer.isSymbolTableStatic());
        }
        if (expression instanceof ConstantExpression constant) {
            return constantFunction(constant);
        }
        if (expression instanceof TypeExpression type) {
            return typeConstant(type.getDataType());
        }
        if (expression instanceof CursorExpression cursor) {
            final int shared = sharedBounds.indexOf(cursor, input);
            if (shared >= 0) {
                return new ScalarSubQueryBoundRefFunction(sharedBounds.valueAt(shared));
            }
            final Function function = instantiateSubquery(cursor, input, executionContext);
            try {
                if (cursor.isBoolean()) {
                    assert GenerationFault.SUBQUERY.isClear();
                    return deferScalar(BooleanSubQueryFunction.maybeWrap(function, cursor.getPosition()), cursor, executionContext);
                }
                if (ColumnType.isTimestamp(cursor.getDataType())) {
                    assert GenerationFault.SUBQUERY.isClear();
                    return new ScalarSubQueryTimestampFunction(function, cursor.getPosition(), cursor.getDataType());
                }
                if (ColumnType.isDecimal(cursor.getDataType())) {
                    return new ScalarSubQueryDecimalFunction(function, cursor.getPosition(), cursor.getDataType());
                }
                return function;
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
        }
        if (expression instanceof BindVariableExpression parameter) {
            final Function function = resolver.createBindVariable(parameter.getPosition(), parameter.getName(), executionContext);
            try {
                if (function.isUndefined()) {
                    function.assignType(parameter.getDataType(), executionContext.getBindVariableService());
                }
                if (function.getType() != parameter.getDataType()) {
                    throw SqlException.$(parameter.getPosition(), "bind variable type has changed: ").put(parameter.getName());
                }
                return function;
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
        }
        throw new IllegalStateException("unexpected bound expression");
    }

    private Function instantiateNew(
            BoundExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return instantiateNew(expression, input, metadata, executionContext, null, null);
    }

    /**
     * Builds the function of a bound expression, its arguments first. A call nests as deep as the
     * configured expression depth allows, so only this method recurses, and its frame stays small: the
     * leaves and the construction of a call happen in methods off the recursion.
     */
    private Function instantiateNew(
            BoundExpression expression,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            @Nullable ObjList<MemoizerFunction> saved,
            @Nullable ChildCompiler children
    ) throws SqlException {
        if (!(expression instanceof FunctionExpression call)) {
            return instantiateLeaf(expression, input, metadata, executionContext);
        }
        final InstantiationArguments frame = instantiations.next();
        final int count = call.getArgumentCount();
        if (frame.prepare(count)) {
            hasOversizedInstantiationFrame = true;
        }
        try {
            final boolean isPageFrameRead = call.getOverload().getFactory().isCursorArgumentReadAsPageFrames();
            for (int i = 0; i < count; i++) {
                // Reserve every slot before construction; each returned child is
                // immediately owned by this frame until its factory consumes it.
                final BoundExpression argument = call.argumentAt(i);
                final boolean mayWait = saved != null && SqlExecutionRequirements.requiresLiveWalProgress(argument);
                // the factory reads the page frames of the sub-query that generates for this argument
                final boolean isFrameArgument = isPageFrameRead && argument instanceof CursorExpression;
                final boolean wasPageFrameRead = executionContext.isPageFrameRead();
                if (isFrameArgument) {
                    executionContext.setPageFrameRead(true);
                }
                Function child;
                try {
                    child = children != null ? children.compile(argument) : null;
                    if (child == null) {
                        child = instantiateNew(argument, input, metadata, executionContext, mayWait ? saved : null, children);
                    }
                } finally {
                    if (isFrameArgument) {
                        executionContext.setPageFrameRead(wasPageFrameRead);
                    }
                }
                frame.functions.setQuick(i, child);
                if (saved != null && !child.isConstant() && !(argument instanceof ColumnExpression)
                        && !ColumnType.isCursor(child.getType())) {
                    final MemoizerFunction memo = MemoizerFunction.newInstance(child);
                    if (memo != null) {
                        frame.functions.setQuick(i, memo);
                        saved.add(memo);
                    }
                }
                frame.positions.setQuick(i, call.getArgumentPosition(i));
            }
            return instantiateCall(call, frame, input, executionContext, saved);
        } catch (Throwable th) {
            Misc.freeObjList(frame.functions, th);
            throw th;
        } finally {
            frame.clear();
        }
    }

    private <F extends Function> ObjList<ObjList<F>> instantiateWorkerLists(
            ObjList<F> owners,
            int workerCount,
            WorkerClone<F> clone
    ) throws SqlException {
        if (workerCount <= 0 || isThreadSafe(owners)) {
            return null;
        }
        final ObjList<ObjList<F>> workers = new ObjList<>(workerCount);
        beginWorkerClones();
        try {
            for (int w = 0; w < workerCount; w++) {
                final PerWorkerFunctionList<F> functions = new PerWorkerFunctionList<>(owners.size());
                workers.add(functions);
                for (int i = 0, n = owners.size(); i < n; i++) {
                    final F owner = owners.getQuick(i);
                    if (owner.isThreadSafe()) {
                        functions.add(owner, false);
                    } else {
                        functions.add(clone.of(i, owner), true);
                    }
                }
            }
            return workers;
        } catch (Throwable th) {
            closeWorkers(workers, th);
            throw th;
        } finally {
            endWorkerClones();
        }
    }

    /**
     * The constness a scalar call's factory declares over the functions it receives, see
     * {@link FunctionFactory#getConstness}, which every function it builds holds exactly, as a rewrite that derives the
     * flags of a call from the declaration relies on; -1, no declaration, for an aggregate or a window function, which
     * reads rows, and for a cursor.
     */
    private int declaredConstness(FunctionExpression call, FunctionFactoryDescriptor overload, ObjList<Function> args) {
        if (call.isAggregate() || call.isWindow() || ColumnType.isCursor(call.getDataType())) {
            return -1;
        }
        final boolean hasDiscarded = overload.getFactory().markDiscardedArguments(call.getArguments(), discardedArguments);
        boolean isConstant = true;
        boolean isFixed = true;
        for (int i = 0, n = args.size(); i < n; i++) {
            if (hasDiscarded && discardedArguments.get(i)) {
                continue;
            }
            final Function arg = args.getQuick(i);
            isConstant &= arg.isConstant();
            isFixed &= arg.isConstant() || arg.isRuntimeConstant();
        }
        return overload.getFactory().getConstness(call.getArguments()).flagsOf(isConstant, isFixed);
    }

    /**
     * Whether the timestamp order a monotonic timestamp factory declares for the call holds for the function built for
     * it, whose timestamp argument the factory received as {@code timestampArgument}: the order facts the binder
     * recorded are the declared ones, see {@link MonotonicTimestampFunctionFactory#isOrderFactsRecorded}, a declared
     * identity is the built timestamp argument itself, see {@link MonotonicTimestampFunctionFactory#isIdentity}, a
     * declared order holds for the built function, see {@link MonotonicTimestampFunctionFactory#preservesTimestampOrder},
     * and when every argument but the timestamp argument is a constant, the declaration answers as the built function
     * does.
     */
    private boolean isDeclaredTimestampOrder(FunctionExpression call, Function function, Function timestampArgument) {
        if (!MonotonicTimestampFunctionFactory.isOrderFactsRecorded(call, constantArguments)) {
            return false;
        }
        if (MonotonicTimestampFunctionFactory.of(call) == null) {
            return true;
        }
        final int timestampIndex = call.getTimestampArgumentIndex();
        if (call.isOrderIdentity() && function != timestampArgument) {
            return false;
        }
        if (!(function instanceof MonotonicTimestampFunction monotonic)) {
            return true;
        }
        final boolean isDeclared = MonotonicTimestampFunctionFactory.declaresTimestampOrder(call, constantArguments);
        final boolean isBuilt = monotonic.preservesTimestampOrder();
        if (isDeclared && !isBuilt) {
            return false;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (i != timestampIndex && !(argument instanceof ConstantExpression) && !(argument instanceof TypeExpression)) {
                return true;
            }
        }
        return isDeclared == isBuilt;
    }

    // A shared bound reads a TIMESTAMP value, so select the same operator's timestamp overload.
    private FunctionFactoryDescriptor sharedBoundOverload(FunctionFactoryDescriptor overload) {
        final ObjList<FunctionFactoryDescriptor> candidates = resolver.getFunctionFactoryCache().getOverloadList(overload.getName());
        final int count = overload.getSigArgCount();
        for (int i = 0, n = candidates.size(); i < n; i++) {
            final FunctionFactoryDescriptor candidate = candidates.getQuick(i);
            if (candidate.getSigArgCount() != count) {
                continue;
            }
            boolean isMatch = true;
            for (int j = 0; j < count && isMatch; j++) {
                final short type = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(j));
                isMatch = FunctionFactoryDescriptor.toTypeTag(candidate.getArgTypeWithFlags(j))
                        == (type == ColumnType.CURSOR ? ColumnType.TIMESTAMP : type);
            }
            if (isMatch) {
                return candidate;
            }
        }
        throw new IllegalStateException("shared scalar bound has no timestamp overload");
    }

    Function instantiateSubquery(CursorExpression cursor, OutputSchema scope, SqlExecutionContext executionContext) throws SqlException {
        if (standInDepth > 0) {
            assert standInReads != null;
            standInReads.onRead(cursor.getSubquery(), executionContext.isPageFrameRead());
            return new CursorFunction(new SubqueryOutputFactory(cursor.getSubquery().getBoundOutput()));
        }
        final int parked = parkedSubqueries.indexOf(cursor, scope);
        if (parked >= 0) {
            return parkedSubqueries.remove(parked);
        }
        if (workerCloneDepth > 0) {
            // A worker clone inherits its owner's sub-query value and never opens the sub-query.
            return new CursorFunction(new SubqueryOutputFactory(cursor.getSubquery().getBoundOutput()));
        }
        return new CursorFunction(generateSubquery(cursor, executionContext));
    }

    /**
     * The next consumer of the cursor over the output of the scan {@code scope} adopts this generated sub-query; the
     * scan frees it when it ends unadopted, see {@link #releaseParkedSubqueries}.
     */
    void parkSubquery(CursorExpression cursor, OutputSchema scope, Function subquery) {
        final int index = parkedSubqueries.indexOf(cursor, scope);
        if (index < 0) {
            parkedSubqueries.add(cursor, scope, subquery);
        } else {
            Misc.free(parkedSubqueries.set(index, subquery));
        }
    }

    /**
     * Later consumers of the cursor over the output of the scan {@code scope} read the value its pruning bound
     * publishes once per execution, until the generation that built the scan releases the bound, see
     * {@link #releaseSharedBounds}.
     */
    void shareScalarBound(CursorExpression cursor, OutputSchema scope, ScalarTimestampBoundHolder holder) {
        final int index = sharedBounds.indexOf(cursor, scope);
        if (index < 0) {
            sharedBounds.add(cursor, scope, holder);
        } else {
            sharedBounds.set(index, holder);
        }
    }

    /**
     * Values under a sub-query cursor and the output of the scan the cursor reads over, in the order they were added.
     * The map reuses the entries it removes.
     */
    private static final class CursorScopeMap<T> implements Mutable {
        private final ObjList<Entry<T>> entries = new ObjList<>();
        private final ObjList<Entry<T>> freeEntries = new ObjList<>();

        @Override
        public void clear() {
            truncate(0);
        }

        void add(CursorExpression cursor, OutputSchema scope, T value) {
            final Entry<T> entry = freeEntries.size() > 0 ? freeEntries.popLast() : new Entry<>();
            entry.cursor = cursor;
            entry.scope = scope;
            entry.value = value;
            entries.add(entry);
        }

        int indexOf(CursorExpression cursor, OutputSchema scope) {
            for (int i = 0, n = entries.size(); i < n; i++) {
                final Entry<T> entry = entries.getQuick(i);
                if (entry.cursor == cursor && entry.scope == scope) {
                    return i;
                }
            }
            return -1;
        }

        T remove(int index) {
            final Entry<T> entry = entries.getQuick(index);
            final T value = entry.value;
            entries.remove(index);
            release(entry);
            return value;
        }

        OutputSchema scopeAt(int index) {
            return entries.getQuick(index).scope;
        }

        T set(int index, T value) {
            final Entry<T> entry = entries.getQuick(index);
            final T previous = entry.value;
            entry.value = value;
            return previous;
        }

        int size() {
            return entries.size();
        }

        void truncate(int size) {
            for (int i = size, n = entries.size(); i < n; i++) {
                release(entries.getQuick(i));
            }
            entries.setPos(size);
        }

        T valueAt(int index) {
            return entries.getQuick(index).value;
        }

        private void release(Entry<T> entry) {
            entry.cursor = null;
            entry.scope = null;
            entry.value = null;
            freeEntries.add(entry);
        }

        private static final class Entry<T> {
            private CursorExpression cursor;
            private OutputSchema scope;
            private T value;
        }
    }

    private static final class InstantiationArguments implements Mutable {
        private static final int MIN_RETAINED_CAPACITY = 64;
        private static final int MAX_IDLE_CAPACITY = MIN_RETAINED_CAPACITY * 2;
        private final ObjList<Function> functions = new ObjList<>();
        private final IntList positions = new IntList();
        private final RetainedCapacity retainedCapacity = new RetainedCapacity(MIN_RETAINED_CAPACITY);
        private int peakCount;

        @Override
        public void clear() {
            functions.clear();
            positions.clear();
        }

        boolean prepare(int count) {
            peakCount = Math.max(peakCount, count);
            functions.setPos(count);
            positions.setPos(count);
            return functions.capacity() > MAX_IDLE_CAPACITY || positions.capacity() > MAX_IDLE_CAPACITY;
        }

        boolean trim() {
            final int keep = retainedCapacity.endUse(peakCount);
            peakCount = 0;
            final int maxCapacity = Math.max(MAX_IDLE_CAPACITY, keep * 2);
            if (functions.capacity() > maxCapacity) {
                functions.restoreInitialCapacity();
            }
            if (positions.capacity() > maxCapacity) {
                positions.restoreInitialCapacity();
            }
            return functions.capacity() > MAX_IDLE_CAPACITY || positions.capacity() > MAX_IDLE_CAPACITY;
        }
    }

    /**
     * Learns the sub-queries that the functions built as stand-ins read, see {@link #beginSubqueryStandIns}: those an
     * execution generates, read as page frames with {@code pageFrames}.
     */
    @FunctionalInterface
    public interface SubqueryReads {
        void onRead(Subquery subquery, boolean pageFrames);
    }

    @FunctionalInterface
    interface BatchSubqueryPreparer {
        SubqueryPlan prepare(Subquery subquery, SqlExecutionContext executionContext) throws SqlException;
    }

    @FunctionalInterface
    public interface ChildCompiler {
        Function compile(BoundExpression expression) throws SqlException;
    }

    @FunctionalInterface
    private interface WorkerClone<F extends Function> {
        F of(int index, F owner) throws SqlException;
    }
}
