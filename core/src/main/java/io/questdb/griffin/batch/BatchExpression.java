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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * A compiled expression: the kernel of its result and the parts the kernel reads, which {@link BatchExpressionCompiler}
 * registers in the order it creates them, each after the parts it reads. The expression binds the
 * {@link BatchKernel.Bound} parts to each batch, and opens, rewinds and releases the {@link BatchKernel.State} parts
 * for each execution; it closes every part it holds.
 */
public final class BatchExpression implements QuietCloseable {
    final int flags;
    // for each part, the number of parts the expression held when the compile entered the call that registered it, see toTop
    private final IntList callStarts = new IntList();
    private final ObjList<Object> parts = new ObjList<>();
    // the memoized arguments of a predicate that saves its waits, see compilePredicate
    private final @Nullable ObjList<MemoizerFunction> savedArguments;
    // whether the operator that evaluates the expression resumes its waits from saved values
    private final boolean savesWaits;
    private final boolean scoped;
    boolean observesInput;
    private boolean canReadAhead;
    private boolean hasBufferedOperands;
    private boolean hasFunctionInputs;
    private @Nullable BatchRecord inputRecord;
    private int openedParts;
    private boolean readsFallibleValues;
    private @Nullable FixedWidthKernel root;
    private Record scope;
    private @Nullable TextKernel textResult;
    // the result of a value class that is neither fixed-width nor text: a wide value, or a value only a function computes
    private @Nullable BatchKernel wideResult;

    BatchExpression(int flags, boolean scoped, boolean savesWaits, @Nullable ObjList<MemoizerFunction> savedArguments) {
        this.flags = flags;
        this.scoped = scoped;
        this.savesWaits = savesWaits;
        this.savedArguments = savedArguments;
    }

    public static @Nullable Function recordArgument(BoundExpression arg, OutputSchema input, RecordMetadata metadata,
                                                    FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        return BatchExpressionCompiler.recordArgument(arg, input, metadata, instantiator, context, saved);
    }

    public static Function recordFunction(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                          FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        return BatchExpressionCompiler.recordFunction(expression, input, metadata, instantiator, context, saved);
    }

    static BatchExpression booleanColumn(int index) {
        return BatchExpressionCompiler.booleanColumn(index);
    }

    static @Nullable BatchExpression compile(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                             FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return BatchExpressionCompiler.compile(expression, input, metadata, instantiator, context, false, null, false);
    }

    /**
     * The kernel of a computed column of a projection over rows of {@code input}, or of an aggregate's argument: a column's
     * kernel reads the column, and a constant's the constant, see {@link #isConstant}.
     */
    static BatchExpression compileColumn(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                         FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return BatchExpressionCompiler.compileColumn(expression, input, metadata, instantiator, context);
    }

    /**
     * The kernel of a predicate over rows of {@code input}. A predicate that can wait for WAL progress saves its waits,
     * see {@link #hasSavedWaits}: the operator that evaluates it evaluates one row at a time, clears the saved arguments
     * once a row evaluates, see {@link #clearSavedArguments}, and evaluates the row a wait interrupted again, from the
     * arguments it saved.
     */
    static BatchExpression compilePredicate(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                                            FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return BatchExpressionCompiler.compileResumableColumn(expression, input, metadata, instantiator, context);
    }

    /**
     * What {@link #compileColumn} decides for {@code expression}, for the plan of the node that holds it, see
     * {@link Facts}.
     */
    static Facts planColumn(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                            FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return BatchExpressionCompiler.planColumn(expression, input, metadata, instantiator, context);
    }

    /**
     * What {@link #compilePredicate} decides for {@code expression}, for the plan of the node that holds it, see
     * {@link Facts}.
     */
    static Facts planPredicate(BoundExpression expression, OutputSchema input, RecordMetadata metadata,
                               FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return BatchExpressionCompiler.planPredicate(expression, input, metadata, instantiator, context);
    }

    /**
     * The call {@code resolution} resolves for {@code argument} at {@code type}, of {@code kind}: the one the node whose
     * expressions {@code instantiator} lowers resolved before, see {@link ExpressionPlanData#resolve}, or a new one.
     */
    static FunctionExpression selectOverload(FunctionInstantiator instantiator, BoundExpression argument, int type, int kind,
                                             ExpressionPlanData.Resolution resolution) throws SqlException {
        final BatchTestHooks.CompileObserver observer = instantiator.getEngine().getBatchTestHooks().getCompileObserver();
        final Runnable onResolve = observer != null ? observer::onOverloadSelection : null;
        final ExpressionPlanData calls = instantiator.getBatchPlanData();
        if (calls != null) {
            return calls.resolve(argument, type, kind, resolution, onResolve);
        }
        // an expression lowered outside the build of a node resolves its call each time
        if (onResolve != null) {
            onResolve.run();
        }
        return resolution.resolve();
    }

    /**
     * The read of the scalar sub-query of {@code operand} that {@code cursor} shares with the other drivers of the stage
     * whose expressions {@code instantiator} lowers, see {@link ExpressionPlanData.ScalarCopies}, or null.
     */
    static @Nullable BatchScalarCursor.Shared shareScalar(FunctionInstantiator instantiator, BoundExpression operand, BatchScalarCursor cursor) {
        final ExpressionPlanData.ScalarCopies copies = instantiator.getBatchScalarCopies();
        return copies == null ? null : copies.share(operand, cursor);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        for (int i = 0, n = parts.size(); i < n; i++) {
            if (parts.getQuick(i) instanceof Closeable part) {
                failure = Misc.freeBestEffort(failure, part);
            }
        }
        failure = Misc.freeBestEffort(failure, inputRecord);
        inputRecord = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Adds a part the compiler created or adopted, see {@link BatchExpressionCompiler#register}; {@code callStart} is the
     * number of parts the expression held when the compile entered the call that registers the part.
     */
    void addPart(Object part, int callStart) {
        callStarts.add(callStart);
        parts.add(part);
        hasBufferedOperands |= part instanceof BatchOperands.BufferedOperand;
        // of the drivers that share the read of a scalar sub-query, only the first binds it, see BatchScalarCursor
        hasFunctionInputs |= part instanceof BatchOperands.FunctionInput || part instanceof BatchScalarCursor;
    }

    /**
     * Appends the value of row {@code row} as row {@code row} of {@code buffer}; a value that fails is an error of its
     * cell, see {@link ColumnBuffer#appendFailedValue}.
     */
    void append(int row, ColumnBuffer buffer) {
        try {
            result().append(row, buffer);
        } catch (RuntimeException e) {
            buffer.appendFailedValue(row, e);
        }
    }

    void bind(BatchView input) {
        // the planner lowers a stage over the rows of a deferred projection to a lazy projection, which reads them
        // through their records, so an expression reads only batches whose columns hold their values
        assert input.deferredProjection == null;
        // a read of an input cell that holds an error raises it, so the kernel writes the rows one by one
        readsFallibleValues = !canReadAhead || input.hasRowErrors();
        if (inputRecord != null) {
            inputRecord.of(input);
        }
        for (int i = 0, n = parts.size(); i < n; i++) {
            if (parts.getQuick(i) instanceof BatchKernel.Bound part) {
                part.bind(input);
            }
        }
    }

    boolean canPrepareOperands() {
        return !readsFallibleValues && (flags & (BoundExpression.STABLE_WITHIN_EXECUTION | BoundExpression.RANDOM)) == BoundExpression.STABLE_WITHIN_EXECUTION;
    }

    boolean canReadAhead() {
        return canReadAhead;
    }

    /**
     * Clears the arguments a predicate that saves its waits memoized for the row it evaluated, before it evaluates
     * another row, see {@link #compilePredicate}.
     */
    void clearSavedArguments() {
        if (savedArguments != null) {
            for (int i = 0, n = savedArguments.size(); i < n; i++) {
                savedArguments.getQuick(i).clearMemo();
            }
        }
    }

    /**
     * Completes the compile with the result kernel of its value class. {@code canReadAhead}: the expression can evaluate
     * a row before its consumer reads it, see {@link BatchExpressionCompiler}; one that cannot writes its rows one by
     * one, and keeps the error of a row that fails in the row's cell.
     */
    void complete(@Nullable FixedWidthKernel root, @Nullable TextKernel textResult, @Nullable BatchKernel wideResult,
                  boolean canReadAhead, boolean observesInput) {
        this.root = root;
        this.textResult = textResult;
        this.wideResult = wideResult;
        this.observesInput = observesInput;
        this.canReadAhead = canReadAhead;
        if (!scoped && (hasFunctionInputs || observesInput)) {
            inputRecord = new BatchRecord();
        }
    }

    long get(int row) {
        return root.get(row);
    }

    /**
     * What lowering decided for the expression that its plan reads, see {@link Facts}.
     */
    Facts facts() {
        return new Facts(canReadAhead, hasFunctionInputs, isSymbolCast());
    }

    boolean hasBoundInputs() {
        return hasFunctionInputs;
    }

    boolean hasPart(Object part) {
        for (int i = 0, n = parts.size(); i < n; i++) {
            if (parts.getQuick(i) == part) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a wait in the expression may suspend on a task wait: the operator that evaluates it resumes it from
     * saved values. Otherwise the wait waits in place.
     */
    boolean hasSavedWaits() {
        return savesWaits;
    }

    /**
     * Whether the expression is a constant, the same value for every row of every execution, which a projection writes
     * once for a batch, see {@link BatchExpressionCompiler#compileColumn}.
     */
    boolean isConstant() {
        return (flags & BoundExpression.CONSTANT) != 0;
    }

    boolean isFixedWidth() {
        return root != null;
    }

    /**
     * Whether the expression is a cast to SYMBOL, which can write its text instead of its keys.
     */
    boolean isSymbolCast() {
        return root == null && textResult instanceof BatchSymbolCast;
    }

    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        for (int i = 0, n = parts.size(); i < n; i++) {
            if (parts.getQuick(i) instanceof BatchKernel.State part) {
                openedParts = i + 1;
                part.open(input, context);
            }
        }
    }

    int partCount() {
        return parts.size();
    }

    Record record(int row) {
        return scoped ? scope : inputRecord.at(row);
    }

    Throwable release(Throwable failure) {
        return release(failure, false);
    }

    /**
     * Ends the execution of the parts; with {@code retainScratch} they keep the scratch memory a repeated execution would
     * allocate again, see {@link LiveViewWalInput.ScratchRetaining#releaseScratch}.
     */
    Throwable release(Throwable failure, boolean retainScratch) {
        for (int i = 0; i < openedParts; i++) {
            if (parts.getQuick(i) instanceof BatchKernel.State part) {
                try {
                    part.cursorClosed(retainScratch);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        openedParts = 0;
        if (inputRecord != null) {
            inputRecord.of(null);
        }
        scope = null;
        for (int i = 0, n = parts.size(); i < n; i++) {
            if (parts.getQuick(i) instanceof BatchKernel.Bound part) {
                try {
                    part.release();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        return failure;
    }

    void select(BatchView input, DirectIntList selected) {
        if (input.getRowCount() > 0) {
            bind(input);
            final int count = input.getRowCount();
            batchRoot(count).select(count, selected);
        }
    }

    void setScope(Record record) {
        scope = record;
    }

    void shareSymbolKeysFrom(BatchExpression owner) {
        for (int i = 0, j = 0, n = parts.size(); i < n; i++) {
            if (parts.getQuick(i) instanceof BatchSymbolPattern pattern) {
                while (!(owner.parts.getQuick(j) instanceof BatchSymbolPattern)) {
                    j++;
                }
                pattern.shareKeysFrom((BatchSymbolPattern) owner.parts.getQuick(j++));
            }
        }
    }

    BatchSymbolKeys symbol() {
        return (BatchSymbolKeys) textResult;
    }

    TextKernel textResult() {
        return textResult;
    }

    /**
     * Rewinds the parts as the function of the expression rewinds its arguments: a part whose call rewinds alone, see
     * {@link BatchKernel.State#isRewindingArguments}, keeps the state of the parts registered for its arguments, which the
     * compile registers before it.
     */
    void toTop() {
        for (int i = parts.size() - 1; i >= 0; i--) {
            if (parts.getQuick(i) instanceof BatchKernel.State part) {
                part.toTop();
                if (!part.isRewindingArguments()) {
                    i = callStarts.getQuick(i);
                }
            }
        }
    }

    BatchKernel wideResult() {
        return wideResult;
    }

    int write(BatchView input, int count, ColumnBuffer buffer, AsyncQueryErrorState error) {
        if (count == 0) {
            return 0;
        }
        bind(input);
        return root == null ? result().write(count, buffer, error)
                : batchRoot(count).write(count, buffer, readsFallibleValues ? error : null);
    }

    private FixedWidthKernel batchRoot(int count) {
        return hasBufferedOperands && canPrepareOperands() ? root.forBatch(count) : root;
    }

    private BatchKernel result() {
        if (root != null) {
            return root;
        }
        return textResult != null ? textResult : wideResult;
    }

    /**
     * What lowering an expression decides that the plan of its node reads before any execution builds the kernel, see
     * {@link BatchExpressionCompiler#planColumn}: {@code canReadAhead}, the expression can evaluate a row before its
     * consumer reads it, see {@link #canReadAhead()}; {@code hasBoundInputs}, the kernel reads the value of a function
     * row by row, or of a scalar sub-query, see {@link #hasBoundInputs()}; {@code isSymbolCast}, the expression is a cast
     * to SYMBOL, see {@link #isSymbolCast()}. The plan data of the node records them, and every build of the node follows
     * them as it lowers the expression, to a kernel of the same facts, see {@link ExpressionPlanData#factsOf}.
     */
    record Facts(boolean canReadAhead, boolean hasBoundInputs, boolean isSymbolCast) {
    }
}
