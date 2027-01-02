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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds the runtime bounds of interval extraction with a {@link FunctionInstantiator} and inverts monotonic
 * operands through the functions it builds. Between {@link #beginTemplate} and {@link #takeTemplate} it records how it
 * built each function, from which each later execution of a plan builds the bounds again, see
 * {@link IntervalModelTemplate}.
 */
public final class InstantiatedIntervalBounds implements IntervalBoundSource {
    private final FunctionInstantiator instantiator;
    // the scans of the batch engine evaluate bounds that wait for WAL progress in a step of the open that can suspend
    private final boolean isSuspendable;
    // the calls that built the functions the extraction holds, by function, while the bound source records them
    private final ObjList<IntervalModelTemplate.Bound> recordedBounds = new ObjList<>();
    private final ObjList<Function> recordedFunctions = new ObjList<>();
    private boolean hasWaitingBound;
    // the bound source records the calls of a template, which a bound it cannot replay, a shared one, ends
    private boolean isRecording;

    public InstantiatedIntervalBounds(FunctionInstantiator instantiator) {
        this(instantiator, false);
    }

    /**
     * {@code isSuspendable}: a bound that waits for WAL progress registers its waits with the task-wait sink it is
     * evaluated under, see {@link #takeSuspendable}.
     */
    public InstantiatedIntervalBounds(FunctionInstantiator instantiator, boolean isSuspendable) {
        this.instantiator = instantiator;
        this.isSuspendable = isSuspendable;
    }

    /**
     * Starts recording the calls that build the bounds of the extraction that follows, see {@link #takeTemplate}.
     */
    public void beginTemplate() {
        recordedFunctions.clear();
        recordedBounds.clear();
        isRecording = true;
    }

    @Override
    public Function instantiate(BoundExpression expression, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        final Function function;
        if (isSuspendable && BatchOpen.canSuspend(expression, null)) {
            hasWaitingBound = true;
            function = instantiator.instantiateScanBound(expression, input, null, executionContext, new ObjList<>());
        } else {
            function = instantiator.instantiateScanBound(expression, input, null, executionContext, null);
        }
        return record(function, isRecording ? new IntervalModelTemplate.Expression(expression, input) : null);
    }

    @Override
    public Function instantiateTimestampCursor(CursorExpression cursor, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        // the bound reads the sub-query in place once its open completes, in a step that suspends at that open's waits
        if (isSuspendable && BatchOpen.canSuspend(cursor, null)) {
            hasWaitingBound = true;
        }
        Function function = instantiator.instantiateSharedTimestamp(cursor, input, executionContext);
        if (function != null) {
            return record(function, isRecording ? new IntervalModelTemplate.TimestampCursor(cursor, input) : null);
        }
        function = instantiator.instantiateSubquery(cursor, input, executionContext);
        try {
            return record(ColumnType.isTimestamp(cursor.getDataType())
                    ? new ScalarSubQueryTimestampFunction(function, cursor.getPosition(), cursor.getDataType())
                    : new ScalarSubQueryTimestampFunction(function, cursor.getPosition()), isRecording ? new IntervalModelTemplate.TimestampCursor(cursor, input) : null);
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    /**
     * The template of the intervals of {@code model}, which the extraction since {@link #beginTemplate} built, over
     * partitions of {@code partitionBy}; null when it holds a bound that the recorded calls cannot build again. Ends the
     * recording.
     */
    public @Nullable IntervalModelTemplate takeTemplate(@Nullable RuntimeIntrinsicIntervalModel model, int partitionBy, boolean isSuspendable) {
        try {
            if (!isRecording || !(model instanceof RuntimeIntervalModel intervals)) {
                return null;
            }
            final ObjList<Function> functions = intervals.getDynamicRangeList();
            final ObjList<IntervalModelTemplate.Bound> bounds = new ObjList<>(functions.size());
            for (int i = 0, n = functions.size(); i < n; i++) {
                final Function function = functions.getQuick(i);
                if (function == null) {
                    bounds.add(null);
                    continue;
                }
                final IntervalModelTemplate.Bound bound = templateBound(function);
                // a function the model holds twice would be freed twice
                if (bound == null || indexOf(functions, function) != i) {
                    return null;
                }
                bounds.add(bound);
            }
            final IntList positions = intervals.getCursorFunctionPositions();
            return new IntervalModelTemplate(intervals.getTimestampDriver(), partitionBy, new LongList(intervals.getStaticIntervals()), bounds,
                    positions != null ? new IntList(positions) : null, isSuspendable);
        } finally {
            isRecording = false;
            recordedFunctions.clear();
            recordedBounds.clear();
        }
    }

    @Override
    public Function timestampText(Function text, int timestampType, int position) {
        final IntervalModelTemplate.Bound bound = isRecording ? recordedBound(text) : null;
        return record(IntervalBoundSource.super.timestampText(text, timestampType, position),
                bound != null ? new IntervalModelTemplate.Text(bound, timestampType, position) : null);
    }

    /**
     * Whether a scan can evaluate the bounds built since the previous call in a step of the open that can suspend: one
     * of them waits for WAL progress, see {@link BatchOpen#canSuspend}.
     */
    public boolean takeSuspendable() {
        final boolean isWaiting = hasWaitingBound;
        hasWaitingBound = false;
        return isWaiting;
    }

    @Override
    public int invertMonotonic(BoundExpression operand, Function head, Interval io) {
        int soundness = MonotonicTimestampFunction.EXACT;
        while (head instanceof MonotonicTimestampFunction function) {
            final int grade = function.invertTimestampInterval(io);
            if (grade == MonotonicTimestampFunction.NONE) {
                return grade;
            }
            soundness = Math.min(soundness, grade);
            if (io.getLo() > io.getHi()) {
                break;
            }
            head = function.getTimestampArg();
        }
        return soundness;
    }

    @Override
    public int monotonicColumnId(BoundExpression operand, Function head) {
        operand = LogicalPlans.skipIdentities(operand);
        while (head instanceof MonotonicTimestampFunction monotonic) {
            if (!(operand instanceof FunctionExpression call)) {
                return -1;
            }
            final int index = call.getTimestampArgumentIndex();
            if (index < 0) {
                return -1;
            }
            head = monotonic.getTimestampArg();
            operand = LogicalPlans.skipIdentities(call.argumentAt(index));
        }
        return head instanceof ColumnFunction && ColumnType.isTimestamp(head.getType()) && operand instanceof ColumnExpression column
                ? column.getColumnId() : -1;
    }

    @Override
    public Function newMonotonicInverter(Function head, Function lo, short loAdjustment, long loValue, Function hi, short hiAdjustment,
                                         long hiValue, boolean isBetween, boolean isNullBoundMatching, TimestampDriver timestampDriver) {
        IntervalModelTemplate.Bound bound = null;
        if (isRecording) {
            final IntervalModelTemplate.Bound headBound = recordedBound(head);
            final IntervalModelTemplate.Bound loBound = lo != null ? recordedBound(lo) : null;
            final IntervalModelTemplate.Bound hiBound = hi == lo ? loBound : hi != null ? recordedBound(hi) : null;
            if (headBound != null && (lo == null || loBound != null) && (hi == null || hiBound != null)) {
                bound = new IntervalModelTemplate.Inverter(headBound, loBound, loAdjustment, loValue, hiBound, hiAdjustment, hiValue, isBetween,
                        isNullBoundMatching, timestampDriver);
            }
        }
        return record(new TimestampMonotonicInverter(head, lo, loAdjustment, loValue, hi, hiAdjustment, hiValue, isBetween, isNullBoundMatching,
                timestampDriver), bound);
    }

    @Override
    public Function parkDeclinedBound(BoundExpression bound, OutputSchema input, Function function) {
        if (bound instanceof CursorExpression cursor && function instanceof ScalarSubQueryTimestampFunction owner) {
            instantiator.parkSubquery(cursor, input, owner.releaseCursorFunction());
            owner.close();
            return null;
        }
        return function;
    }

    /**
     * Shares the value of the bound with the later consumers of its sub-query, which each instantiation of a template
     * shares again, see {@link IntervalModelTemplate.SharedCursor}.
     */
    @Override
    public void publishScalarBound(BoundExpression bound, OutputSchema input, Function function) {
        if (bound instanceof CursorExpression cursor && function instanceof ScalarTimestampBoundHolder.Owner owner) {
            final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(owner.getType());
            owner.setPublishHolder(holder);
            instantiator.shareScalarBound(cursor, input, holder);
            if (isRecording) {
                final int index = indexOf(recordedFunctions, function);
                if (index >= 0 && recordedBounds.getQuick(index) instanceof IntervalModelTemplate.TimestampCursor recorded) {
                    recordedBounds.setQuick(index, new IntervalModelTemplate.SharedCursor(recorded, input));
                } else {
                    isRecording = false;
                }
            }
        }
    }

    private static int indexOf(ObjList<Function> functions, Function function) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (functions.getQuick(i) == function) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Records {@code bound} as the call that built {@code function}, unless it is null, which ends the template: a
     * function the recorded calls cannot build.
     */
    private Function record(Function function, @Nullable IntervalModelTemplate.Bound bound) {
        if (isRecording) {
            if (bound == null) {
                isRecording = false;
            } else {
                recordedFunctions.add(function);
                recordedBounds.add(bound);
            }
        }
        return function;
    }

    private @Nullable IntervalModelTemplate.Bound recordedBound(Function function) {
        final int index = indexOf(recordedFunctions, function);
        return index < 0 ? null : recordedBounds.getQuick(index);
    }

    /**
     * How the dynamic bound {@code function} of the model builds again: the call recorded for it, or, for a bound the
     * execution context added, such as the range of a materialized view refresh, the bind variable it links to.
     */
    private @Nullable IntervalModelTemplate.Bound templateBound(Function function) {
        final IntervalModelTemplate.Bound bound = recordedBound(function);
        if (bound == null && function instanceof IndexedParameterLinkFunction link) {
            return new IntervalModelTemplate.Parameter(link.getVariableIndex(), link.getType(), link.getPosition());
        }
        if (bound == null && function instanceof CompiledTickExpression tick) {
            return new IntervalModelTemplate.TickExpression(tick);
        }
        return bound;
    }
}
