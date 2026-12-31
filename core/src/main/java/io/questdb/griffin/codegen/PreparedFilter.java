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

package io.questdb.griffin.codegen;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.BoolList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * The filter the generator prepares, without building a filter factory, for the consumer that steals it from a
 * filter node, a parallel operator or a HORIZON JOIN over its slave: the filter function over the factory under the
 * node, with the pattern and residual a symbol pattern filter builds its per-worker clones from, and, once
 * {@link FilterFactoryGenerator#prepareParallel} ran, the column set it reads, its per-worker clones and its compiled
 * JIT filter with the bind variables it reads, and, for a partial JIT filter, the residual filter of the conjuncts the
 * JIT left out and its clones, which borrow those conjuncts from the filter and its clones; a parallel HORIZON JOIN sets only the clones. It owns every resource
 * it holds until the consumer's constructor adopts them as one value, see {@link #adopt()}; {@link #close()} frees
 * what it still holds.
 */
final class PreparedFilter implements Closeable {
    // The positions, in written order, of the conjuncts of the predicate the JIT declined, see setResidualConjuncts().
    private final IntList residualConjuncts = new IntList();
    private ObjList<Function> bindVarFunctions;
    private MemoryCARW bindVarMemory;
    private IntHashSet columns;
    private CompiledCountOnlyFilter compiledCountOnlyFilter;
    private CompiledFilter compiledFilter;
    private Function filter;
    private OutputSchema input;
    private boolean isJitAllowed;
    private FunctionExpression pattern;
    private BoundExpression patternResidual;
    private BoundExpression predicate;
    private Function residual;
    private int residualConjunctCount;
    private ObjList<Function> residualWorkers;
    private ObjList<Function> workers;

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, workers);
        failure = Misc.freeObjListBestEffort(failure, residualWorkers);
        failure = Misc.freeBestEffort(failure, residual);
        failure = Misc.freeBestEffort(failure, compiledFilter);
        failure = Misc.freeBestEffort(failure, compiledCountOnlyFilter);
        failure = Misc.freeBestEffort(failure, bindVarMemory);
        failure = Misc.freeObjListBestEffort(failure, bindVarFunctions);
        failure = Misc.freeBestEffort(failure, filter);
        forget();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Hands every resource to the constructor that consumes them, including on its failure, as the value it takes them
     * from.
     */
    AsyncFilterResources adopt() {
        final AsyncFilterResources resources = new AsyncFilterResources(compiledFilter, compiledCountOnlyFilter, bindVarMemory,
                bindVarFunctions, filter, columns, workers, residual, residualWorkers);
        forget();
        return resources;
    }

    /**
     * Frees the JIT filters, the bind variables they read and the residual filter of a partial one, best effort, and
     * returns the failure to free them.
     */
    Throwable freeJit() {
        Throwable failure = Misc.freeObjListBestEffort(null, residualWorkers);
        failure = Misc.freeBestEffort(failure, residual);
        failure = Misc.freeBestEffort(failure, compiledFilter);
        failure = Misc.freeBestEffort(failure, compiledCountOnlyFilter);
        failure = Misc.freeObjListBestEffort(failure, bindVarFunctions);
        compiledFilter = null;
        compiledCountOnlyFilter = null;
        bindVarFunctions = null;
        residual = null;
        residualConjuncts.clear();
        residualConjunctCount = 0;
        residualWorkers = null;
        return failure;
    }

    ObjList<Function> getBindVarFunctions() {
        return bindVarFunctions;
    }

    IntHashSet getColumns() {
        return columns;
    }

    CompiledFilter getCompiledFilter() {
        return compiledFilter;
    }

    Function getFilter() {
        return filter;
    }

    OutputSchema getInput() {
        return input;
    }

    FunctionExpression getPattern() {
        return pattern;
    }

    BoundExpression getPatternResidual() {
        return patternResidual;
    }

    BoundExpression getPredicate() {
        return predicate;
    }

    Function getResidual() {
        return residual;
    }

    int getResidualConjunctCount() {
        return residualConjunctCount;
    }

    IntList getResidualConjuncts() {
        return residualConjuncts;
    }

    ObjList<Function> getWorkers() {
        return workers;
    }

    boolean isJitAllowed() {
        return isJitAllowed;
    }

    /**
     * Takes the filter function, which the holder owns from here on.
     */
    void of(BoundExpression predicate, OutputSchema input, Function filter, boolean isJitAllowed) {
        assert this.filter == null;
        this.predicate = predicate;
        this.input = input;
        this.filter = filter;
        this.isJitAllowed = isJitAllowed;
    }

    /**
     * Takes the symbol pattern filter of {@code pattern} and {@code residual}, which the holder owns from here on.
     */
    void ofPattern(
            BoundExpression predicate,
            OutputSchema input,
            AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter filter,
            FunctionExpression pattern,
            @Nullable BoundExpression residual
    ) {
        of(predicate, input, filter, false);
        this.pattern = pattern;
        this.patternResidual = residual;
    }

    void setBindVarMemory(MemoryCARW bindVarMemory) {
        this.bindVarMemory = bindVarMemory;
    }

    void setColumns(IntHashSet columns) {
        this.columns = columns;
    }

    void setJit(CompiledFilter compiledFilter, CompiledCountOnlyFilter compiledCountOnlyFilter, ObjList<Function> bindVarFunctions) {
        this.compiledFilter = compiledFilter;
        this.compiledCountOnlyFilter = compiledCountOnlyFilter;
        this.bindVarFunctions = bindVarFunctions;
    }

    /**
     * Takes the residual filter of a partial JIT filter, see {@link CompiledFilter#isPartial}, and its per-worker
     * clones: the conjuncts the JIT declined, which it borrows from the filter and its clones, see
     * {@link #setResidualConjuncts}.
     */
    void setResidual(Function residual, @Nullable ObjList<Function> residualWorkers) {
        this.residual = residual;
        this.residualWorkers = residualWorkers;
    }

    /**
     * Records which of the {@code verdicts.size()} conjuncts of the predicate the JIT declined, a false verdict, in
     * the written order of the conjuncts.
     */
    void setResidualConjuncts(BoolList verdicts) {
        residualConjuncts.clear();
        for (int i = 0, n = verdicts.size(); i < n; i++) {
            if (!verdicts.get(i)) {
                residualConjuncts.add(i);
            }
        }
        residualConjunctCount = verdicts.size();
    }

    void setWorkers(ObjList<Function> workers) {
        this.workers = workers;
    }

    private void forget() {
        bindVarFunctions = null;
        bindVarMemory = null;
        columns = null;
        compiledCountOnlyFilter = null;
        compiledFilter = null;
        filter = null;
        input = null;
        isJitAllowed = false;
        pattern = null;
        patternResidual = null;
        predicate = null;
        residual = null;
        residualConjuncts.clear();
        residualConjunctCount = 0;
        residualWorkers = null;
        workers = null;
    }
}
