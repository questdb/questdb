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

package io.questdb.cairo.lv;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.LiveViewInputProjection;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.griffin.batch.window.WindowAccumulatorGroup;
import io.questdb.griffin.engine.functions.window.LiveViewWindowFunctionPlan;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Owns the batch stage and the checkpointable functions compiled for one live view. When every call of the view's window
 * has a kernel and a checkpoint codec, see {@link LiveViewWindowKernels#isRouted}, the stage refreshes the view on the
 * kernels, and the state of each call, see {@link LiveViewKernelCall}, stands in for its function everywhere the view
 * reads its window functions; otherwise the stage evaluates the functions row by row.
 */
public final class BatchLiveViewWindowFactory extends AbstractRecordCursorFactory implements IncrementalWindowFactory {
    private final @Nullable LiveViewAnchor anchor;
    private final ObjList<WindowFunction> anchorable;
    private final RecordCursorFactory base;
    // the column of each call of the window, in the order of the window's calls
    private final IntList callColumns;
    private final ObjList<Function> columns;
    private final ObjList<WindowFunction> functions = new ObjList<>();
    private final @Nullable LiveViewCheckpointKeyProjector keyProjector;
    private final LiveViewCheckpointRangePlan rangePlan;
    private final LiveViewCheckpointRowsPlan rowsPlan;
    private final BatchLiveViewWindow window;
    private boolean closed;
    private LiveViewInputProjection inputProjection;
    private LiveViewWindowKernels kernels;
    private boolean opened;
    private @Nullable LiveViewWindowStatePlan windowStatePlan;

    public BatchLiveViewWindowFactory(
            RecordCursorFactory base,
            RecordMetadata metadata,
            ObjList<Function> columns,
            IntList callColumns,
            @Nullable ObjList<WindowFunction> anchorable,
            @Nullable LiveViewCheckpointKeyProjector keyProjector,
            @Nullable LiveViewCheckpointRangePlan rangePlan,
            @Nullable LiveViewCheckpointRowsPlan rowsPlan,
            @Nullable LiveViewWindowStatePlan windowStatePlan,
            @Nullable LiveViewAnchor anchor
    ) {
        super(metadata);
        this.base = base;
        this.columns = columns;
        this.callColumns = callColumns;
        this.anchorable = anchorable;
        this.keyProjector = keyProjector;
        this.rangePlan = rangePlan;
        this.rowsPlan = rowsPlan;
        this.windowStatePlan = windowStatePlan;
        this.anchor = anchor;
        try {
            for (int i = 0; i < columns.size(); i++) {
                if (columns.getQuick(i) instanceof WindowFunction function) {
                    functions.add(function);
                }
            }
            window = new BatchLiveViewWindow(columns, functions);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    @Override
    public ObjList<WindowFunction> getAnchorableWindowFunctions() {
        return anchorable;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public BatchLiveViewWindow getBatchWindow() {
        return window;
    }

    @Override
    public @Nullable LiveViewCheckpointKeyProjector getCheckpointKeyProjector() {
        return keyProjector;
    }

    @Override
    public LiveViewCheckpointRangePlan getCheckpointRangePlan() {
        return rangePlan;
    }

    @Override
    public LiveViewCheckpointRowsPlan getCheckpointRowsPlan() {
        return rowsPlan;
    }

    @Override
    public @Nullable LiveViewWindowStatePlan getCheckpointWindowStatePlan() {
        return windowStatePlan;
    }

    @Override
    public @Nullable LiveViewAnchor getLiveViewAnchor() {
        return anchor;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext context) throws SqlException {
        if (opened) {
            CairoException.rethrowCleanupFailure(resetState(null));
        }
        window.setResetOnClose(this);
        try {
            return getIncrementalCursor(openAppliedInput(LiveViewCompiledPlan.of(this, 0), context, Numbers.LONG_NULL, Long.MAX_VALUE), context);
        } catch (Throwable th) {
            window.setResetOnClose(null);
            throw th;
        }
    }

    public RecordCursor openAppliedInput(LiveViewCompiledPlan plan, SqlExecutionContext context, long lo, long hi) throws SqlException {
        return openAppliedInput(plan, null, context, lo, hi);
    }

    public RecordCursor openAppliedInput(
            LiveViewCompiledPlan plan,
            @Nullable LiveViewWindow anchorWindow,
            SqlExecutionContext context,
            long lo,
            long hi
    ) throws SqlException {
        final LiveViewBatchInput input = new LiveViewBatchInput();
        final LiveViewFrameScan frames = new LiveViewFrameScan();
        try {
            frames.ofAppliedRange(getInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, lo, hi),
                    true, Long.MAX_VALUE, context);
            input.of(frames, context);
            input.ownFrames();
            if (anchorWindow != null) {
                input.project(null, anchorWindow, context);
            }
        } catch (Throwable th) {
            Misc.free(frames, th);
            throw th;
        }
        return input;
    }

    /**
     * The input of the stage, which the batch planner built for the view, see {@link LiveViewInputProjection}.
     */
    public LiveViewInputProjection getInputProjection() {
        assert inputProjection != null;
        return inputProjection;
    }

    public void setInputProjection(LiveViewInputProjection projection) {
        assert inputProjection == null;
        inputProjection = projection;
    }

    public void setOutputProjection(BatchOperator projection, RecordMetadata metadata) {
        window.setOutputProjection(projection, metadata, getMetadata().getTimestampIndex());
    }

    /**
     * Installs the kernels and replaces the compiled function in each owning column and anchorable slot.
     * Each kernel takes the compiler metadata and resources needed by its call.
     */
    public void setWindowKernels(CairoConfiguration configuration, LiveViewWindowKernels kernels) {
        assert this.kernels == null && !opened;
        this.kernels = kernels;
        final ObjList<LiveViewKernelCall> calls = new ObjList<>(kernels.getCallCount());
        for (int i = 0, n = kernels.getCallCount(); i < n; i++) {
            final int column = callColumns.getQuick(i);
            final WindowFunction binding = getCallBinding(i);
            if (binding.isCheckpointStateless()) {
                final WindowFunction current = LiveViewWindowFunctionPlan.takeCurrentBinding(binding);
                if (current != null) {
                    replaceBinding(column, binding, current);
                    Misc.free(binding);
                }
                calls.add(null);
                continue;
            }
            final WindowAccumulatorGroup group = kernels.getGroup(i);
            final LiveViewKernelCall owner = group != null && group.getContributorCall() != i ? calls.getQuick(group.getContributorCall()) : null;
            final LiveViewKernelCall call = new LiveViewKernelCall(configuration, binding, kernels, i, getMetadata().getColumnType(column), window, owner);
            replaceBinding(column, binding, call);
            calls.add(call);
            call.releaseCompilerBinding(binding);
        }
        functions.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) instanceof WindowFunction function) {
                functions.add(function);
            }
        }
        window.setKernels(kernels, calls, callColumns);
    }

    @Override
    public ObjList<Function> getFunctions() {
        return columns;
    }

    @Override
    public boolean hasAdvancedWindowState() {
        return window.hasAdvancedWindowState();
    }

    @Override
    public RecordCursor getIncrementalCursor(RecordCursor source, SqlExecutionContext context, long rowBudget) throws SqlException {
        final boolean firstOpen = !opened;
        try {
            final LiveViewBatchInput input = (LiveViewBatchInput) source;
            window.of(input, context, rowBudget);
            input.toTop();
            if (firstOpen) {
                openForLiveViewRestore(context);
                Function.init(columns, source, context, null);
            } else {
                for (int i = 0; i < columns.size(); i++) {
                    final Function column = columns.getQuick(i);
                    if (column instanceof WindowFunction function) {
                        function.initPartitionBy(source, context);
                    } else {
                        column.init(source, context);
                    }
                }
            }
            return window;
        } catch (Throwable th) {
            if (firstOpen && opened) {
                resetState(th);
            }
            Misc.free(window, th);
            throw th;
        }
    }

    /**
     * The bound function of the logical window call, independent of the output projection order.
     */
    public WindowFunction getCallBinding(int call) {
        return (WindowFunction) columns.getQuick(callColumns.getQuick(call));
    }

    @Override
    public ObjList<WindowFunction> getWindowFunctions() {
        return functions;
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public void openForLiveViewRestore(SqlExecutionContext context) {
        if (!opened) {
            opened = true;
            try {
                for (int i = 0; i < functions.size(); i++) {
                    functions.getQuick(i).setMemoryTracker(context.getMemoryTracker());
                }
                for (int i = 0; i < columns.size(); i++) {
                    if (columns.getQuick(i) instanceof Reopenable reopenable) {
                        reopenable.reopen();
                    }
                }
            } catch (Throwable th) {
                resetState(th);
                throw th;
            }
        }
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsWindowStateFusion() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Batch Live View Window").optAttr("functions", functions, true).child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    @Override
    protected void _close() {
        if (!closed) {
            closed = true;
            Throwable failure = window == null ? null : window.destroy(null);
            failure = Misc.freeBestEffort(failure, inputProjection);
            failure = Misc.freeBestEffort(failure, base);
            failure = Misc.freeObjListBestEffort(failure, columns);
            failure = Misc.freeBestEffort(failure, kernels);
            // The rows plan first: it frees its key projector only when it compiled one of its own.
            failure = Misc.freeBestEffort(failure, rowsPlan);
            failure = Misc.freeBestEffort(failure, keyProjector);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, anchor));
        }
    }

    private void replaceBinding(int column, WindowFunction compiled, WindowFunction replacement) {
        columns.setQuick(column, replacement);
        if (anchorable != null) {
            final int index = anchorable.indexOf(compiled);
            if (index >= 0) {
                anchorable.setQuick(index, replacement);
            }
        }
        if (windowStatePlan != null) {
            windowStatePlan.replaceFunction(compiled, replacement);
        }
    }

    @Nullable Throwable resetState(@Nullable Throwable failure) {
        opened = false;
        for (int i = 0; i < functions.size(); i++) {
            final WindowFunction function = functions.getQuick(i);
            try {
                function.reset();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                function.setMemoryTracker(null);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }
}
