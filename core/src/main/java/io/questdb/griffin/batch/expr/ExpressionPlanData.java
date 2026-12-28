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

import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.ResumableSubquery;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What the builds of a plan node share besides the plan itself: the programs of the Rust expression engine that evaluate
 * the node's expressions, see {@link NativeExpression}. A build lowers its expressions inside the scope it enters the data
 * with, see {@link ExecutionScope#enter}. Whoever needs a program first creates it, the planner as it constructs the node
 * or a build of any execution on any thread, and every later build reads the same one. The node frees its programs as the
 * plan closes.
 */
public final class ExpressionPlanData implements QuietCloseable {
    // what the drivers of the node share in an execution, see ExecutionScope#shareScalarResults
    private final Handle<ScalarResults> scalarResults = new Handle<>("scalar results of a stage");
    // null before the first program, as most nodes compute nothing; a node has few
    private volatile @Nullable ObjList<NativeExpression> programs;

    @Override
    public void close() {
        if (programs != null) {
            synchronized (this) {
                Misc.freeObjListAndClear(programs);
            }
        }
    }

    public Handle<ScalarResults> getScalarResults() {
        return scalarResults;
    }

    /**
     * The program of {@code expressions} over rows of {@code input} as values of {@code types}, see
     * {@link NativeExpression#of}: a program the node has that computes them, see {@link NativeExpression#computes}, or a
     * new one, which the node keeps and owns. Builds on several threads may create the same program at once; they all
     * return the one the first of them kept.
     */
    public NativeExpression program(ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input,
                             FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return program(expressions, types, null, input, instantiator, context);
    }

    public NativeExpression program(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                             FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return program(expressions, types, compactRoots, input, instantiator, context, true);
    }

    public NativeExpression program(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                             FunctionInstantiator instantiator, SqlExecutionContext context, boolean isCustomClockPerRow) throws SqlException {
        final boolean usesCustomClock = isCustomClockPerRow && NativeExpression.hasCustomClock(expressions, context);
        final NativeExpression known = findProgram(expressions, types, compactRoots, input, usesCustomClock);
        if (known != null) {
            return known;
        }
        final BatchTestHooks.CompileObserver observer = context.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onNativeProgram();
        }
        final NativeExpression created = NativeExpression.of(expressions, types, compactRoots, input, instantiator, context, isCustomClockPerRow);
        final NativeExpression kept = keepProgram(expressions, types, compactRoots, input, usesCustomClock, created);
        if (kept != created) {
            Misc.free(created);
        }
        return kept;
    }

    private synchronized @Nullable NativeExpression findProgram(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots,
                                                                OutputSchema input, boolean usesCustomClock) {
        for (int i = 0, n = programs != null ? programs.size() : 0; i < n; i++) {
            if (programs.getQuick(i).computes(expressions, types, compactRoots, input, usesCustomClock)) {
                return programs.getQuick(i);
            }
        }
        return null;
    }

    private synchronized NativeExpression keepProgram(ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots, OutputSchema input,
                                                      boolean usesCustomClock, NativeExpression program) {
        final NativeExpression known = findProgram(expressions, types, compactRoots, input, usesCustomClock);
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
     * What the functions of the drivers of one stage share in an execution, so that the stage reads a sub-query once. The
     * programs of an execution share more, see {@link ExpressionShares}.
     */
    public static final class ScalarResults {
        // by the expression of the predicate that reads the sub-queries, null before the first
        private @Nullable ObjObjHashMap<BoundExpression, DeferredScalarPredicate.SharedRead> reads;
        // by the sub-query, null before the first
        private @Nullable ObjObjHashMap<CursorExpression, ResumableSubquery.Rows> rows;

        /** The rows of {@code subquery} for the functions of the drivers, null before the build of the first of them. */
        public @Nullable ResumableSubquery.Rows findRows(CursorExpression subquery) {
            return rows != null ? rows.get(subquery) : null;
        }

        public void keepRows(CursorExpression subquery, ResumableSubquery.Rows read) {
            if (rows == null) {
                rows = new ObjObjHashMap<>();
            }
            rows.put(subquery, read);
        }

        /** The read of the sub-queries of {@code predicate}, the one the build of an earlier driver created, or a new one. */
        DeferredScalarPredicate.SharedRead shareRead(BoundExpression predicate) {
            if (reads == null) {
                reads = new ObjObjHashMap<>();
            }
            DeferredScalarPredicate.SharedRead read = reads.get(predicate);
            if (read == null) {
                read = new DeferredScalarPredicate.SharedRead();
                reads.put(predicate, read);
            }
            return read;
        }
    }
}
