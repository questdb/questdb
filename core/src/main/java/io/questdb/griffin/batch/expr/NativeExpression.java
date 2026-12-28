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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.plan.BatchFallibility;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeDateLocales;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.BitSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Expressions over the rows of one input as a plan holds them: one program of the Rust expression engine, see
 * {@link NativeExpressionLowering}, whose roots are the expressions, so that a batch evaluates them together. The program
 * never changes, and every driver of every execution evaluates it through a {@link NativeExpressionState} of its own,
 * which keeps the program for as long as it lives.
 */
public final class NativeExpression implements QuietCloseable {
    // what the program reads besides the columns of the input, which each execution provides
    private final NativeBindings bindings;
    // see #canDeferOpen
    private final boolean canDeferOpen;
    // whether evaluating a row can fail on a value, draw random values, or call Java server functions (excluding pure symbol interning)
    private final boolean canFailRows;
    // see #canReplay
    private final boolean canReplay;
    private final ObjList<BoundExpression> expressions;
    // the columns of the input the program reads, and the server columns, which follow them, and their types
    private final IntList columnTypes;
    private final IntList columns;
    // see #evaluation
    private final BatchTraits.Evaluation evaluation;
    // see #hasCostlyRows
    private final boolean hasCostlyRows;
    // whether the program computes a SYMBOL, whose keys the drivers of an execution take from one dictionary
    private final boolean hasDictionaries;
    // see #hasFixedSizeOutputs
    private final boolean hasFixedSizeOutputs;
    // see #shouldDeferFilterOpen
    private final boolean hasVarSizeValueSlot;
    // the schema of the plan that the program is of, which the compiler may reuse once the plan is made
    private final OutputSchema input;
    private final int inputColumnCount;
    // whether an expression draws random numbers
    private final boolean isVolatile;
    // the node of the plan, and the states of the drivers of any execution, which may outlive it
    private final AtomicInteger references = new AtomicInteger(1);
    // which roots allow compact 64-bit decimal output, or null when none does
    private final @Nullable BitSet compactRoots;
    // the types the program gives the expressions
    private final IntList types;
    // whether custom-clock calls were routed to server columns in this program
    private final boolean usesCustomClock;
    private long program;

    private NativeExpression(ObjList<BoundExpression> expressions, long program, OutputSchema input, IntList columns, IntList columnTypes, IntList types,
                             @Nullable BitSet compactRoots, NativeBindings bindings, boolean usesCustomClock) {
        this.expressions = expressions;
        this.program = program;
        this.input = input;
        this.inputColumnCount = input.getColumnCount();
        this.columns = columns;
        this.columnTypes = columnTypes;
        this.types = types;
        this.compactRoots = compactRoots;
        this.bindings = bindings;
        this.usesCustomClock = usesCustomClock;
        boolean hasCostlyRows = bindings.hasServerColumns();
        boolean hasDictionaries = false;
        boolean isVolatile = false;
        boolean isFixedSize = true;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            hasDictionaries |= ColumnType.isSymbol(types.getQuick(i));
            hasCostlyRows |= !expressions.getQuick(i).walk(NativeExpression::visitCheap);
            isVolatile |= expressions.getQuick(i).isVolatile();
            isFixedSize &= ColumnView.layoutOf(types.getQuick(i), false) == ColumnView.LAYOUT_FIXED;
        }
        final boolean canFail = NativeExpressions.canFail(program);
        boolean hasOnlyInfallibleValueSlots = true;
        boolean hasVarSizeValueSlot = false;
        final ObjList<NativeSlot> slots = bindings.getSlots();
        for (int i = 0, n = slots.size(); i < n; i++) {
            final NativeSlot slot = slots.getQuick(i);
            if (!slot.isValue() || !areOperandsInfallible(slot.getOperands())) {
                hasOnlyInfallibleValueSlots = false;
                break;
            }
            hasVarSizeValueSlot |= ColumnType.isVarSize(slot.getType());
        }
        this.canDeferOpen = !isVolatile && !hasDictionaries && !canFail && !bindings.hasServerColumns()
                && areOperandsInfallible(expressions) && hasOnlyInfallibleValueSlots;
        this.hasVarSizeValueSlot = this.canDeferOpen && hasVarSizeValueSlot;
        this.canReplay = !isVolatile;
        this.hasCostlyRows = hasCostlyRows;
        this.hasDictionaries = hasDictionaries;
        this.hasFixedSizeOutputs = isFixedSize;
        this.isVolatile = isVolatile;
        this.canFailRows = isVolatile || bindings.hasServerColumns() || NativeExpressions.canFailRow(program);
        this.evaluation = isVolatile || bindings.hasServerColumns() ? BatchTraits.Evaluation.IN_ORDER
                : canFail ? BatchTraits.Evaluation.FROM_TAIL : BatchTraits.Evaluation.AHEAD;
    }

    /**
     * The program of {@code expressions} over rows of {@code input}, whose columns each batch holds in the order of the
     * schema. The program gives expression {@code i} the type {@code types[i]}, which reads a value of another type as
     * the getter of that type does, a time in the units of its own type, and makes a text a SYMBOL; {@code types} is null when every expression keeps its own. {@code instantiator}
     * and {@code context}: see {@link NativeLoweringScope}. No expression waits for WAL progress: a program evaluates the
     * rows of a batch together, and cannot stop at a row to wait, see {@link RowPredicate} and
     * {@link BatchLazyProjection}.
     */
    static NativeExpression of(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                               FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return of(expressions, types, null, input, instantiator, context);
    }

    static NativeExpression of(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                               FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return of(expressions, types, compactRoots, input, instantiator, context, true);
    }

    static NativeExpression of(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                               FunctionInstantiator instantiator, SqlExecutionContext context, boolean isCustomClockPerRow) throws SqlException {
        assert !BatchOpen.canSuspend(expressions);
        NativeDateLocales.register();
        final boolean usesCustomClock = isCustomClockPerRow && hasCustomClock(expressions, context);
        final NativeBindings bindings = new NativeBindings();
        bindings.findServerExpressions(expressions, usesCustomClock ? context : null);
        final ObjList<BoundExpression> serverExpressions = bindings.getServerExpressions();
        final IntList rootTypes = new IntList(expressions.size());
        try (NativeProgramWriter writer = new NativeProgramWriter()) {
            final NativeLoweringScope scope = new NativeLoweringScope(input, writer, bindings, instantiator, context);
            int serverCount = 0;
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final int type = typeOf(expressions, types, i);
                final BoundExpression expression = expressions.getQuick(i);
                final int value = serverExpressions.getQuiet(serverCount) == expression
                        ? serverColumn(expression, input.getColumnCount() + serverCount++, writer) : scope.lower(expression);
                rootTypes.add(type);
                final int valueType = NativeExpressionLowering.valueType(type);
                if (writer.typeOf(value) != valueType) {
                    // a text read as a time needs the zones, as a call does
                    NativeDateLocales.register();
                }
                final int root = ColumnType.isSymbol(type) && !ColumnType.isSymbol(writer.typeOf(value))
                        ? NativeExpressionLowering.toSymbol(value, 0, writer)
                        : NativeExpressionLowering.read(value, valueType, writer);
                writer.root(root, compactRoots != null && compactRoots.get(i));
            }
            final IntList columns = new IntList();
            final IntList columnTypes = new IntList();
            for (int i = 0, n = writer.getColumns().size(); i < n; i++) {
                final int column = writer.getColumns().getQuick(i);
                final int server = column - input.getColumnCount();
                // the fields of RECORD columns follow, which each batch describes on its own
                if (server < serverCount) {
                    columns.add(column);
                    columnTypes.add(server < 0 ? input.getColumnType(column) : ServerColumns.typeOf(serverExpressions.getQuick(server).getDataType()));
                }
            }
            final long program = NativeExpressions.createProgram(Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM), writer.program(), writer.size());
            try {
                final BitSet ownedCompactRoots = copyCompactRoots(compactRoots, expressions.size());
                return new NativeExpression(new ObjList<>(expressions), program, input, columns, columnTypes, rootTypes, ownedCompactRoots, bindings, usesCustomClock);
            } catch (Throwable th) {
                NativeExpressions.destroyProgram(program);
                throw th;
            }
        }
    }

    @Override
    public void close() {
        if (references.decrementAndGet() == 0) {
            NativeExpressions.destroyProgram(program);
            program = 0;
        }
    }

    /**
     * Adds the columns of the input that the program reads to {@code columns}; false when Java computes values for it,
     * which reads columns that the program does not name.
     */
    boolean addInputColumns(IntHashSet columns) {
        if (bindings.hasServerColumns()) {
            return false;
        }
        columns.addAll(this.columns);
        for (int i = 0, n = bindings.getFieldCount(); i < n; i++) {
            columns.add(bindings.getFieldColumn(i));
        }
        return true;
    }

    /**
     * Whether opening the native state and reading slot values can be deferred until the first non-empty batch
     * arrives, after slot functions have been initialized at open time.
     */
    boolean canDeferOpen() {
        return canDeferOpen;
    }

    /** Whether evaluating a row can fail on data or trigger volatile/server-side effects (excluding pure symbol interning). */
    boolean canFailRows() {
        return canFailRows;
    }

    /** Whether the program can evaluate a row before its consumer reads it: no row fails or shows that it ran. */
    public boolean canReadAhead() {
        return evaluation == BatchTraits.Evaluation.AHEAD;
    }

    /** Whether a second evaluation of a row gives the values of the first. */
    boolean canReplay() {
        return canReplay;
    }

    /**
     * Whether the program computes {@code expressions} over rows of {@code input} as values of {@code types}, see
     * {@link #of}: it is that of the same nodes of the plan in the same order, or of equal ones when none of its rows
     * fails, as an error names the positions of the nodes a program is of.
     */
    boolean computes(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                     boolean usesCustomClock) {
        if (this.usesCustomClock != usesCustomClock) {
            return false;
        }
        final int n = this.expressions.size();
        if (n != expressions.size()) {
            return false;
        }
        final boolean canBeEqual = canReadAhead() && input == this.input;
        for (int i = 0; i < n; i++) {
            final boolean isOwnCompact = this.compactRoots != null && this.compactRoots.get(i);
            final boolean isCompact = compactRoots != null && compactRoots.get(i);
            if (isOwnCompact != isCompact) {
                return false;
            }
            final BoundExpression own = this.expressions.getQuick(i);
            final BoundExpression expression = expressions.getQuick(i);
            if (this.types.getQuick(i) != typeOf(expressions, types, i)
                    || own != expression && !(canBeEqual && LogicalPlans.isSameExpression(own, expression))) {
                return false;
            }
        }
        return true;
    }

    /** Which rows the program may evaluate before others. */
    BatchTraits.Evaluation evaluation() {
        return evaluation;
    }

    public NativeBindings getBindings() {
        return bindings;
    }

    /**
     * The types of the columns {@link #getColumns} names, in its order.
     */
    public IntList getColumnTypes() {
        return columnTypes;
    }

    /**
     * The columns of the input the program reads, and the {@link ServerColumns server columns}, which follow them.
     */
    public IntList getColumns() {
        return columns;
    }

    int getExpressionCount() {
        return types.size();
    }

    int getInputColumnCount() {
        return inputColumnCount;
    }

    long getProgram() {
        assert program != 0;
        return program;
    }

    int getType(int expression) {
        return types.getQuick(expression);
    }

    /**
     * Whether a row takes many times as long as in most programs: Java computes a value of it, or the program reads JSON
     * or matches a regular expression.
     */
    boolean hasCostlyRows() {
        return hasCostlyRows;
    }

    /** Whether the values of every expression take the same bytes each. */
    boolean hasFixedSizeOutputs() {
        return hasFixedSizeOutputs;
    }

    /**
     * The state of one driver of an execution that evaluates {@code expressions}, as values of {@code types}, see
     * {@link #of}, over rows of {@code input}, which the caller owns, over the program of the node whose build compiles
     * its expressions with {@code instantiator}, see {@link ExpressionPlanData}, and which shares the dictionaries of its
     * SYMBOL results with the other drivers; a build outside a plan's node creates a program of its own. {@code memory}:
     * that of the state, which stays for the next execution then, or null.
     */
    public static NativeExpressionState newState(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                                          FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ExecutionMemory memory) throws SqlException {
        return newState(expressions, types, null, input, instantiator, context, memory);
    }

    /** Whether any expression calls a volatile clock function under a non-system execution clock. */
    static boolean hasCustomClock(ObjList<BoundExpression> expressions, @Nullable SqlExecutionContext context) {
        if (context == null) {
            return false;
        }
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (NativeExecutionLowering.hasCustomClockCall(expressions.getQuick(i), context)) {
                return true;
            }
        }
        return false;
    }

    /** Whether deferring a filter's slot evaluation and state creation avoids eager variable-size allocations. */
    boolean shouldDeferFilterOpen() {
        return hasVarSizeValueSlot;
    }

    public static NativeExpressionState newState(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                                          FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ExecutionMemory memory) throws SqlException {
        return newState(expressions, types, compactRoots, input, instantiator, context, memory, true);
    }

    public static NativeExpressionState newState(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                                          FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ExecutionMemory memory,
                                          boolean isCustomClockPerRow) throws SqlException {
        final ExpressionPlanData planData = instantiator.getBatchPlanData();
        if (planData != null) {
            return planData.program(expressions, types, compactRoots, input, instantiator, context, isCustomClockPerRow)
                    .newState(instantiator, input, context, memory);
        }
        try (NativeExpression program = of(expressions, types, compactRoots, input, instantiator, context, isCustomClockPerRow)) {
            return program.newState(instantiator, input, context, memory);
        }
    }

    /**
     * Whether the program reads the columns of its input alone, and nothing that Java computes or lends for each batch:
     * no value of a server function, no field of a RECORD and no random number.
     */
    public boolean isSelfContained() {
        return !bindings.hasServerColumns() && bindings.getFieldCount() == 0 && !bindings.isRandom();
    }

    /** Whether the program, or a server function whose values it reads, draws random numbers. */
    boolean isVolatile() {
        return isVolatile;
    }

    /**
     * Adds the scan column indexes whose Parquet dictionaries can decide a top-level conjunct of the single expression
     * of this program, see {@link NativeExpressions#testableColumns}.
     */
    void addTestableColumns(IntHashSet target) {
        if (expressions.size() != 1) {
            return;
        }
        final ObjList<BoundExpression> conjuncts = new ObjList<>();
        LogicalPlans.collectConjuncts(expressions.getQuick(0), conjuncts);
        final int count = conjuncts.size();
        if (count == 0) {
            return;
        }
        final long size = (long) count * Integer.BYTES;
        final long cols = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            NativeExpressions.testableColumns(program, inputColumnCount, cols, count);
            for (int i = 0; i < count; i++) {
                final int column = Unsafe.getInt(cols + (long) i * Integer.BYTES);
                if (column >= 0) {
                    target.add(column);
                }
            }
        } finally {
            Unsafe.free(cols, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Keeps of {@code conjuncts}, the operands of the ANDs at the top of the only expression in the order of the query,
     * those that the dictionary of a column of the input can decide in a Parquet file, see
     * {@link NativeExpressions#testableColumns}.
     */
    public void keepTestable(ObjList<BoundExpression> conjuncts) {
        final int count = conjuncts.size();
        if (count == 0) {
            return;
        }
        final long size = (long) count * Integer.BYTES;
        final long columns = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            NativeExpressions.testableColumns(program, inputColumnCount, columns, count);
            int kept = 0;
            for (int i = 0; i < count; i++) {
                if (Unsafe.getInt(columns + (long) i * Integer.BYTES) >= 0) {
                    conjuncts.setQuick(kept++, conjuncts.getQuick(i));
                }
            }
            conjuncts.setPos(kept);
        } finally {
            Unsafe.free(columns, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Adds a holder, which closes the expression too: the program goes with the last of them.
     */
    NativeExpression retain() {
        references.incrementAndGet();
        return this;
    }

    /**
     * A state whose functions {@code instantiator} builds in {@code context}, which holds the expression.
     */
    private NativeExpressionState newState(FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context,
                                           @Nullable ExecutionMemory memory) throws SqlException {
        final ExpressionShares shares = instantiator.getBatchShares();
        final SharedDictionaries shared = !hasDictionaries ? null : shares != null ? shares.getDictionaries(this) : new SharedDictionaries();
        return new NativeExpressionState(this, shared, new NativeExecutionValues(bindings, instantiator, input, context), memory);
    }

    /**
     * Defensively copies bits {@code 0..count} of {@code compactRoots}, returning {@code null} when no bit is set.
     */
    private static @Nullable BitSet copyCompactRoots(@Nullable BitSet compactRoots, int count) {
        if (compactRoots == null) {
            return null;
        }
        BitSet copy = null;
        for (int i = 0; i < count; i++) {
            if (compactRoots.get(i)) {
                if (copy == null) {
                    copy = new BitSet(count);
                }
                copy.set(i);
            }
        }
        return copy;
    }

    /** Writes the read of the column {@code index} that Java computes for {@code expression}. */
    private static int serverColumn(BoundExpression expression, int index, NativeProgramWriter writer) {
        final int type = expression.getDataType();
        final int previous = writer.at(expression.getPosition());
        final int column = writer.column(index, ServerColumns.typeOf(type));
        final int value = ColumnType.isSymbol(type) ? NativeExpressionLowering.toSymbol(column, 0, writer) : column;
        writer.at(previous);
        return value;
    }

    private static int typeOf(ObjList<BoundExpression> expressions, @Nullable IntList types, int index) {
        return types != null ? types.getQuick(index) : expressions.getQuick(index).getDataType();
    }

    /** Whether none of {@code operands} can fail when evaluated at open time. */
    private static boolean areOperandsInfallible(ObjList<BoundExpression> operands) {
        for (int i = 0, n = operands.size(); i < n; i++) {
            if (!operands.getQuick(i).walk(NativeExpression::visitInfallible)) {
                return false;
            }
        }
        return true;
    }

    private static TreeWalk visitInfallible(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression call)) {
            return TreeWalk.CONTINUE;
        }
        if (call.getOverload().getImplementation() instanceof TemporalTextFunctionFactory
                || BatchFallibility.canCallFail(call)
                || !Fallibility.areArgumentsInfallible(call)) {
            return TreeWalk.STOP;
        }
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation != null) {
            switch (operation) {
                case BASE64, ILIKE, INTERVAL, IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL, IPV4_CONTAINS,
                     IPV4_CONTAINS_OR_EQUAL, LIKE, SPLIT_PART, TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC,
                     TO_TIMEZONE, TO_UTC, WITHIN_GEOHASH -> {
                    return TreeWalk.STOP;
                }
                default -> {
                }
            }
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression operand = call.argumentAt(i);
            final boolean isSameTypeCoalesce = operation == ScalarLowering.Operation.COALESCE && operand.getDataType() == call.getDataType();
            if ((operand.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                    && !isSameTypeCoalesce
                    && !BatchFallibility.readsWithoutConversion(call, i)
                    && !BatchFallibility.convertsWithoutFailure(operand.getDataType())) {
                return TreeWalk.STOP;
            }
        }
        return TreeWalk.CONTINUE;
    }

    /** Stops at a call that makes the rows of a program costly, see {@link #hasCostlyRows}. */
    private static TreeWalk visitCheap(BoundExpression expression) {
        final ScalarLowering.Operation operation = expression instanceof FunctionExpression call ? call.getOverload().getScalarLowering() : null;
        return switch (operation) {
            case JSON_EXTRACT, REGEXP_REPLACE -> TreeWalk.STOP;
            // the program matches the texts of a dictionary once
            case MATCH, NOT_MATCH -> ColumnType.isSymbol(((FunctionExpression) expression).argumentAt(0).getDataType()) ? TreeWalk.CONTINUE : TreeWalk.STOP;
            case null, default -> TreeWalk.CONTINUE;
        };
    }
}
