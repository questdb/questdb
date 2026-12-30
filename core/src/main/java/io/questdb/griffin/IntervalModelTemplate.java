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

import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The runtime intervals of a scan as an extraction built them for the scan of a plan's first execution, from which each
 * later execution builds a model of its own without extracting the intervals again: the encoded intervals, and for each
 * dynamic interval the calls of the bound source that built the function of its bound, which an instantiation makes
 * again on a bound source of its own, see {@link InstantiatedIntervalBounds#beginTemplate}. Building the model
 * evaluates nothing: the scan evaluates its bounds as it opens.
 */
public final class IntervalModelTemplate {
    private final @Nullable IntList cursorFunctionPositions;
    // the bound of each dynamic interval, null for a static one
    private final ObjList<Bound> dynamicBounds;
    private final boolean isSuspendable;
    private final int partitionBy;
    private final LongList staticIntervals;
    private final TimestampDriver timestampDriver;

    IntervalModelTemplate(TimestampDriver timestampDriver, int partitionBy, LongList staticIntervals, ObjList<Bound> dynamicBounds,
                          @Nullable IntList cursorFunctionPositions, boolean isSuspendable) {
        this.timestampDriver = timestampDriver;
        this.partitionBy = partitionBy;
        this.staticIntervals = staticIntervals;
        this.dynamicBounds = dynamicBounds;
        this.cursorFunctionPositions = cursorFunctionPositions;
        this.isSuspendable = isSuspendable;
    }

    /**
     * Builds the model of an execution with functions {@code instantiator} builds, which the caller owns.
     */
    public RuntimeIntrinsicIntervalModel instantiate(FunctionInstantiator instantiator, SqlExecutionContext executionContext) throws SqlException {
        final InstantiatedIntervalBounds bounds = new InstantiatedIntervalBounds(instantiator, true);
        final ObjList<Function> functions = new ObjList<>(dynamicBounds.size());
        try {
            for (int i = 0, n = dynamicBounds.size(); i < n; i++) {
                final Bound bound = dynamicBounds.getQuick(i);
                functions.add(bound != null ? bound.build(bounds, executionContext) : null);
            }
            return new RuntimeIntervalModel(timestampDriver, partitionBy, new LongList(staticIntervals), functions,
                    cursorFunctionPositions != null ? new IntList(cursorFunctionPositions) : null);
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /**
     * Whether the scan evaluates the bounds in a step of its open that can suspend, see
     * {@link InstantiatedIntervalBounds#takeSuspendable()}.
     */
    public boolean isSuspendable() {
        return isSuspendable;
    }

    /**
     * How the function of a bound builds: a call of the bound source that the extraction made.
     */
    sealed interface Bound {
        Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) throws SqlException;
    }

    record Expression(BoundExpression expression, OutputSchema input) implements Bound {
        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) throws SqlException {
            return bounds.instantiate(expression, input, executionContext);
        }
    }

    record Inverter(Bound head, @Nullable Bound lo, short loAdjustment, long loValue, @Nullable Bound hi,
                    short hiAdjustment, long hiValue,
                    boolean isBetween, boolean isNullBoundMatching, TimestampDriver timestampDriver) implements Bound {
        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) throws SqlException {
            final Function headFunction = head.build(bounds, executionContext);
            Function loFunction = null;
            Function hiFunction = null;
            try {
                loFunction = lo != null ? lo.build(bounds, executionContext) : null;
                // the extraction passes one function for a bound that is both, which the inverter frees once
                hiFunction = hi == lo ? loFunction : hi != null ? hi.build(bounds, executionContext) : null;
                return bounds.newMonotonicInverter(headFunction, loFunction, loAdjustment, loValue, hiFunction, hiAdjustment, hiValue, isBetween,
                        isNullBoundMatching, timestampDriver);
            } catch (Throwable th) {
                Misc.free(headFunction, th);
                Misc.free(loFunction, th);
                if (hiFunction != loFunction) {
                    Misc.free(hiFunction, th);
                }
                throw th;
            }
        }
    }

    /**
     * A bind variable that the execution context links the bound to, such as an end of the range of a materialized
     * view refresh: each execution links one of its own.
     */
    record Parameter(int variableIndex, int type, int position) implements Bound {
        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) {
            return new IndexedParameterLinkFunction(variableIndex, type, position);
        }
    }

    /**
     * A sub-query bound whose value later consumers of the sub-query, such as the residual of the scan, read: each
     * execution shares the bound it builds with the consumers it builds after it, see
     * {@link IntervalBoundSource#publishScalarBound}.
     */
    record SharedCursor(TimestampCursor cursor, @Nullable OutputSchema input) implements Bound {
        SharedCursor(TimestampCursor cursor) {
            this(cursor, cursor.input());
        }

        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) throws SqlException {
            final Function function = cursor.build(bounds, executionContext);
            try {
                bounds.publishScalarBound(cursor.cursor(), input, function);
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
            return function;
        }
    }

    record Text(Bound text, int timestampType, int position) implements Bound {
        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) throws SqlException {
            final Function function = text.build(bounds, executionContext);
            try {
                return bounds.timestampText(function, timestampType, position);
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
        }
    }

    record TickExpression(CompiledTickExpression expression) implements Bound {
        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) {
            return expression.copy();
        }
    }

    record TimestampCursor(CursorExpression cursor, @Nullable OutputSchema input) implements Bound {
        TimestampCursor(CursorExpression cursor) {
            this(cursor, null);
        }

        @Override
        public Function build(IntervalBoundSource bounds, SqlExecutionContext executionContext) throws SqlException {
            return bounds.instantiateTimestampCursor(cursor, input, executionContext);
        }
    }
}
