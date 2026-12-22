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

import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What the builds of a plan node share besides the plan itself: the programs of the Rust expression engine that evaluate
 * the node's expressions, see {@link NativeExpression}, and the calls that evaluate an aggregate with a FILTER, see
 * {@link AggregateFilters#masked}. A build lowers its expressions inside the scope it enters the data with, see
 * {@link ExecutionScope#enter}. Whoever needs a program or a call first creates it, the planner as it constructs the node
 * or a build of any execution on any thread, and every later build reads the same one. The node frees its programs as the
 * plan closes.
 */
public final class ExpressionPlanData implements QuietCloseable {
    // null before the first aggregate with a FILTER: most nodes have none
    private @Nullable ObjObjHashMap<FunctionExpression, FunctionExpression> maskedCalls;
    // null before the first program; a node has few
    private @Nullable ObjList<NativeExpression> programs;

    @Override
    public synchronized void close() {
        Misc.freeObjListAndClear(programs);
    }

    /**
     * The call that evaluates {@code call}, an aggregate with a FILTER over {@code base}, the call without it, see
     * {@link AggregateFilters#masked}.
     */
    synchronized FunctionExpression maskedCall(FunctionExpression call, FunctionExpression base) {
        if (maskedCalls == null) {
            maskedCalls = new ObjObjHashMap<>();
        }
        FunctionExpression masked = maskedCalls.get(call);
        if (masked == null) {
            masked = AggregateFilters.masked(call, base);
            maskedCalls.put(call, masked);
        }
        return masked;
    }

    /**
     * The program of {@code expressions} over rows of {@code input} as values of {@code types}, see
     * {@link NativeExpression#of}: a program the node has that computes them, see {@link NativeExpression#computes}, or a
     * new one, which the node keeps and owns. Builds on several threads may create the same program at once; they all
     * return the one the first of them kept.
     */
    NativeExpression program(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                             FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final NativeExpression known = findProgram(expressions, types, input);
        if (known != null) {
            return known;
        }
        final BatchTestHooks.CompileObserver observer = context.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onNativeProgram();
        }
        final NativeExpression created = NativeExpression.of(expressions, types, input, instantiator, context);
        final NativeExpression kept = keepProgram(expressions, types, input, created);
        if (kept != created) {
            Misc.free(created);
        }
        return kept;
    }

    private synchronized @Nullable NativeExpression findProgram(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input) {
        for (int i = 0, n = programs != null ? programs.size() : 0; i < n; i++) {
            if (programs.getQuick(i).computes(expressions, types, input)) {
                return programs.getQuick(i);
            }
        }
        return null;
    }

    private synchronized NativeExpression keepProgram(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                                                      NativeExpression program) {
        final NativeExpression known = findProgram(expressions, types, input);
        if (known != null) {
            return known;
        }
        if (programs == null) {
            programs = new ObjList<>(1);
        }
        programs.add(program);
        return program;
    }

    /**
     * What the drivers of one stage of an execution share, so that the stage computes it once: the values of the slots of
     * their programs, such as those of scalar sub-queries, and the sub-queries that their functions read.
     */
    public static final class ScalarResults {
        // by the expression of the predicate that reads the sub-queries
        private final ObjObjHashMap<BoundExpression, DeferredScalarPredicate.SharedRead> reads = new ObjObjHashMap<>();
        // by the sub-query
        private final ObjObjHashMap<CursorExpression, ResumableSubquery.Rows> rows = new ObjObjHashMap<>();
        // by the bindings of the program
        private final ObjObjHashMap<NativeBindings, NativeSlotValues> values = new ObjObjHashMap<>();

        /** The rows of {@code subquery} for the functions of the drivers, null before the build of the first of them. */
        public @Nullable ResumableSubquery.Rows findRows(CursorExpression subquery) {
            return rows.get(subquery);
        }

        public void keepRows(CursorExpression subquery, ResumableSubquery.Rows read) {
            rows.put(subquery, read);
        }

        /**
         * The values of the slots of the program of {@code bindings}: those the build of an earlier driver created, or new
         * ones over functions {@code instantiator} builds.
         */
        NativeSlotValues share(NativeBindings bindings, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
            NativeSlotValues shared = values.get(bindings);
            if (shared == null) {
                shared = new NativeSlotValues(bindings.getSlots(), instantiator, input, context);
                values.put(bindings, shared);
            }
            return shared;
        }

        /** The read of the sub-queries of {@code predicate}, the one the build of an earlier driver created, or a new one. */
        DeferredScalarPredicate.SharedRead shareRead(BoundExpression predicate) {
            DeferredScalarPredicate.SharedRead read = reads.get(predicate);
            if (read == null) {
                read = new DeferredScalarPredicate.SharedRead();
                reads.put(predicate, read);
            }
            return read;
        }
    }
}
