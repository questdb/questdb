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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * What a node's expressions read as they lower, besides the plan nodes themselves: the facts the planner decided for
 * them, the calls lowering resolves for an implicit conversion, the cast of an argument or the equality of a CASE key
 * with a value, and the scalar results the drivers of one stage share, see {@link ScalarCopies}. A build lowers its
 * expressions inside the scope it enters the data with, see {@link ExecutionScope#enter}.
 * <p>
 * The planner decides the facts of an expression as it constructs the node, see {@link ExecutionScope#planColumn}, and
 * every build follows them: none changes after the node exists.
 * <p>
 * The resolved calls are a cache of the node, by the argument and type each is resolved for: whichever build lowers an
 * expression first resolves its call, and every later build, of any execution on any thread, reads the same call, so
 * the object graphs of all executions agree, and an execution after the first resolves no overload. A miss resolves
 * the call that a hit would have returned, so the cache never changes what a build produces.
 */
public final class ExpressionPlanData {
    static final int CAST = 0;
    static final int EQUALITY = 1;
    // null before the first resolution: most nodes resolve none
    private @Nullable ObjObjHashMap<BoundExpression, Resolved> calls;
    // null for a node whose planner reads no fact of its expressions
    private @Nullable ObjObjHashMap<BoundExpression, BatchExpression.Facts> facts;

    /** Records {@code decided}, the facts of {@code expression}, one of the node the planner constructs, for its builds. */
    void decide(BoundExpression expression, BatchExpression.Facts decided) {
        if (facts == null) {
            facts = new ObjObjHashMap<>();
        }
        facts.put(expression, decided);
    }

    /** The facts the planner decided for {@code expression}, or null where the node reads none. */
    @Nullable BatchExpression.Facts factsOf(BoundExpression expression) {
        return facts != null ? facts.get(expression) : null;
    }

    /**
     * The call resolved for {@code argument} at {@code type}, of {@code kind}: the one an earlier build resolved, or the
     * one {@code resolution} resolves now, which the node keeps for later builds. Builds on several threads may resolve
     * the same call at once; they all return the call the first of them kept.
     */
    FunctionExpression resolve(BoundExpression argument, int type, int kind, Resolution resolution, @Nullable Runnable onResolve)
            throws SqlException {
        final FunctionExpression known = find(argument, type, kind);
        if (known != null) {
            return known;
        }
        if (onResolve != null) {
            onResolve.run();
        }
        return keep(argument, type, kind, resolution.resolve());
    }

    private synchronized @Nullable FunctionExpression find(BoundExpression argument, int type, int kind) {
        for (Resolved resolved = calls != null ? calls.get(argument) : null; resolved != null; resolved = resolved.next) {
            if (resolved.type == type && resolved.kind == kind) {
                return resolved.call;
            }
        }
        return null;
    }

    private synchronized FunctionExpression keep(BoundExpression argument, int type, int kind, FunctionExpression call) {
        final FunctionExpression known = find(argument, type, kind);
        if (known != null) {
            return known;
        }
        if (calls == null) {
            calls = new ObjObjHashMap<>();
        }
        calls.put(argument, new Resolved(type, kind, call, calls.get(argument)));
        return call;
    }

    /**
     * Resolves the call of an implicit conversion, as the binder resolves an overload.
     */
    @FunctionalInterface
    interface Resolution {
        FunctionExpression resolve() throws SqlException;
    }

    /**
     * A call resolved for an argument, and the one resolved for it before at another type or kind, or null.
     */
    private record Resolved(int type, int kind, FunctionExpression call, @Nullable Resolved next) {
    }

    /**
     * The scalar sub-query results of one stage of an execution as the build of one of its drivers shares them, see
     * {@link ScalarResults}.
     */
    public static final class ScalarCopies {
        private final int driver;
        private final ScalarResults results;

        ScalarCopies(ScalarResults results, int driver) {
            this.results = results;
            this.driver = driver;
        }

        /** The read of the sub-query of {@code operand} that {@code cursor}, the driver's cursor of the operand, shares. */
        BatchScalarCursor.Shared share(BoundExpression operand, BatchScalarCursor cursor) {
            BatchScalarCursor.Shared shared = results.reads.get(operand);
            if (shared == null) {
                shared = new BatchScalarCursor.Shared();
                results.reads.put(operand, shared);
            }
            if (driver == 0) {
                shared.readBy(cursor);
            }
            return shared;
        }
    }

    /**
     * The reads of the scalar sub-queries the drivers of one stage of an execution share, keyed by the operand each
     * driver compiles: the cursor of the first driver, which every execution opens, reads each, whatever the order the
     * execution builds the drivers in.
     */
    public static final class ScalarResults {
        private final ObjObjHashMap<BoundExpression, BatchScalarCursor.Shared> reads = new ObjObjHashMap<>();
    }
}
