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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The EXPLAIN renderer retained by a native live-view call after its scalar window function is released.
 */
public final class LiveViewWindowFunctionPlan implements Plannable, QuietCloseable {
    private final @Nullable Function argument;
    private final @Nullable ObjList<? extends Function> keys;
    private final boolean ownsKeys;
    private final Renderer renderer;
    private final @Nullable Function secondArgument;

    LiveViewWindowFunctionPlan(Renderer renderer, @Nullable Function argument, @Nullable ObjList<? extends Function> compiledKeys,
                               @Nullable ObjList<? extends Function> nativeKeys) {
        this(renderer, argument, null, compiledKeys, nativeKeys);
    }

    LiveViewWindowFunctionPlan(Renderer renderer, @Nullable Function argument, @Nullable Function secondArgument,
                               @Nullable ObjList<? extends Function> compiledKeys, @Nullable ObjList<? extends Function> nativeKeys) {
        this.renderer = renderer;
        this.argument = argument;
        this.secondArgument = secondArgument;
        if (compiledKeys != null && (nativeKeys == null || needsCompiledKeys(compiledKeys, nativeKeys))) {
            this.ownsKeys = true;
            // The batch expression adapter reads a computed value but has no plan for the scalar overload.
            this.keys = new ObjList<>(compiledKeys);
            compiledKeys.clear();
        } else {
            this.ownsKeys = false;
            this.keys = nativeKeys;
        }
    }

    /**
     * A current-row kernel reads its output directly and needs only the compiler's dependency and plan.
     */
    public static @Nullable WindowFunction takeCurrentBinding(WindowFunction binding) {
        assert binding.isCheckpointStateless();
        if (binding instanceof Partitioned compiled) {
            return new PartitionedCurrentRow(compiled);
        }
        if (binding instanceof UnpartitionedCurrent compiled) {
            final UnpartitionedCurrentRow current = new UnpartitionedCurrentRow(compiled);
            compiled.hasTransferredArgument = true;
            return current;
        }
        return null;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, argument);
        failure = Misc.freeBestEffort(failure, secondArgument);
        if (ownsKeys) {
            failure = Misc.freeObjListBestEffort(failure, keys);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void toPlan(PlanSink sink) {
        renderer.toPlan(sink, argument, secondArgument, keys);
    }

    // Capture the bounds without tying the renderer to a scalar window.
    static Renderer ring(String name, boolean range, long lo, boolean includesCurrent, long hi) {
        return ring(name, range, lo, includesCurrent, hi, null);
    }

    static Renderer ring(String name, boolean range, long lo, boolean includesCurrent, long hi, @Nullable String argumentSuffix) {
        return ring(name, range, lo, includesCurrent, hi, argumentSuffix, false);
    }

    static Renderer ring(String name, boolean range, long lo, boolean includesCurrent, long hi, @Nullable String argumentSuffix, boolean ignoreNulls) {
        return (sink, arg, second, keys) -> {
            sink.val(name);
            if (arg != null) {
                sink.val('(').val(arg);
                if (argumentSuffix != null) {
                    sink.val(argumentSuffix);
                }
                sink.val(')');
            } else {
                sink.val(range ? "(*)" : "*");
            }
            if (ignoreNulls) {
                sink.val(" ignore nulls");
            }
            sink.val(" over (");
            if (keys != null) {
                sink.val("partition by ").val(keys).val(' ');
            }
            sink.val(range ? "range between " : "rows between ");
            if (lo == Long.MIN_VALUE) {
                sink.val("unbounded");
            } else {
                sink.val(lo);
            }
            sink.val(" preceding and ");
            if (includesCurrent) {
                sink.val("current row");
            } else {
                sink.val(hi).val(" preceding");
            }
            sink.val(')');
        };
    }

    static Renderer runningFirst(String name, boolean ignoreNulls, boolean spaceBeforeClose) {
        return (sink, arg, second, keys) -> {
            sink.val(name).val('(').val(arg).val(')');
            if (ignoreNulls) {
                sink.val(" ignore nulls");
            }
            sink.val(" over (partition by ").val(keys).val(" rows between unbounded preceding and current row");
            if (spaceBeforeClose) {
                sink.val(' ');
            }
            sink.val(')');
        };
    }

    static Renderer lag(String name, long offset, boolean ignoreNulls) {
        return (sink, arg, fallback, keys) -> {
            sink.val(name).val('(').val(arg).val(", ").val(offset).val(", ");
            if (fallback != null) {
                sink.val(fallback);
            } else {
                sink.val("NULL");
            }
            sink.val(')');
            if (ignoreNulls) {
                sink.val(" ignore nulls");
            }
            sink.val(" over (");
            if (keys != null) {
                sink.val("partition by ").val(keys);
            }
            sink.val(')');
        };
    }

    static Renderer partitioned(String name) {
        return (sink, arg, second, keys) -> {
            sink.val(name).val('(');
            if (arg != null) {
                sink.val(arg);
            }
            sink.val(") over (partition by ").val(keys).val(')');
        };
    }

    static Renderer exponential(String name, CharSequence kind, double parameter) {
        return (sink, arg, weight, keys) -> {
            sink.val(name).val('(').val(arg).val(", '").val(kind).val("', ").val(parameter);
            if (weight != null) {
                sink.val(", ").val(weight);
            }
            sink.val(") over (partition by ").val(keys).val(" rows between unbounded preceding and current row)");
        };
    }

    static Renderer running(String name) {
        return (sink, arg, second, keys) -> {
            sink.val(name);
            if (arg == null) {
                sink.val("(*)");
            } else {
                sink.val('(').val(arg);
                if (second != null) {
                    sink.val(',').val(second);
                }
                sink.val(')');
            }
            sink.val(" over (");
            if (keys != null && keys.size() > 0) {
                sink.val("partition by ").val(keys).val(' ');
            }
            sink.val("rows between unbounded preceding and current row)");
        };
    }

    private static boolean needsCompiledKeys(ObjList<? extends Function> compiled, ObjList<? extends Function> nativeKeys) {
        for (int i = 0; i < compiled.size(); i++) {
            if (!(compiled.getQuick(i) instanceof ColumnFunction scalarColumn)
                    || !(nativeKeys.getQuick(i) instanceof ColumnFunction nativeColumn)
                    || scalarColumn.getColumnIndex() != nativeColumn.getColumnIndex()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The native live-view call takes the compiled plan and can take a layout-compatible partition map.
     */
    public interface Binding extends WindowFunction {
        LiveViewWindowFunctionPlan takeWindowPlan(ObjList<? extends Function> nativeKeys);

        /**
         * Returns the owned closed map when its physical value slots match the native pointer and tombstone.
         */
        default @Nullable Map takePartitionMap() {
            return null;
        }
    }

    abstract static class Partitioned extends BasePartitionedWindowFunction implements Binding {
        private boolean hasTransferredArguments;

        protected Partitioned(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, @Nullable Function arg) {
            super(map, partitionByRecord, partitionBySink, arg);
        }

        @Override
        public void close() {
            if (hasTransferredArguments) {
                closePartitions();
            } else {
                super.close();
            }
            closeWindowMemory();
            if (!hasTransferredArguments) {
                Misc.free(secondPlanArgument());
            }
        }

        protected void closeWindowMemory() {
        }

        @Override
        public LiveViewWindowFunctionPlan takeWindowPlan(@Nullable ObjList<? extends Function> nativeKeys) {
            final LiveViewWindowFunctionPlan plan = new LiveViewWindowFunctionPlan(planRenderer(), arg, secondPlanArgument(), partitionByRecord.getFunctions(), nativeKeys);
            hasTransferredArguments = true;
            return plan;
        }

        @Override
        public void toPlan(PlanSink sink) {
            planRenderer().toPlan(sink, arg, secondPlanArgument(), partitionByRecord.getFunctions());
        }

        protected abstract Renderer planRenderer();

        protected @Nullable Function secondPlanArgument() {
            return null;
        }
    }

    /**
     * A scalar 64-bit value followed by a tombstone has the native pointer map's layout.
     */
    abstract static class PartitionedLongValue extends Partitioned {
        protected PartitionedLongValue(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, @Nullable Function arg) {
            super(map, partitionByRecord, partitionBySink, arg);
        }

        @Override
        public Map takePartitionMap() {
            assert map != null && !map.isOpen();
            final Map owned = map;
            map = null;
            return owned;
        }
    }

    private abstract static class CurrentRow extends BaseWindowFunction {
        private final String name;
        private final int resultType;

        private CurrentRow(WindowFunction compiled, @Nullable Function arg) {
            super(arg);
            name = compiled.getName();
            resultType = compiled.getType();
            setCheckpointCompilerMetadata(compiled.checkpointFunctionIdentity(), compiled.checkpointDependency());
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public int getPassCount() {
            return ZERO_PASS;
        }

        @Override
        public int getType() {
            return resultType;
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            return true;
        }

        @Override
        public boolean isCheckpointStateless() {
            return true;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class PartitionedCurrentRow extends CurrentRow {
        private final LiveViewWindowFunctionPlan plan;

        private PartitionedCurrentRow(Partitioned compiled) {
            super(compiled, null);
            // The native fold never evaluates PARTITION BY. EXPLAIN owns the original expressions.
            plan = compiled.takeWindowPlan(null);
        }

        @Override
        public void close() {
            Misc.free(plan);
        }

        @Override
        public void toPlan(PlanSink sink) {
            plan.toPlan(sink);
        }
    }

    abstract static class UnpartitionedCurrent extends BaseWindowFunction {
        private final long lowerBound;
        private final boolean range;
        private boolean hasTransferredArgument;

        protected UnpartitionedCurrent(Function arg, long rowsLo, boolean range) {
            super(arg);
            this.lowerBound = Math.abs(rowsLo);
            this.range = range;
        }

        @Override
        public void close() {
            if (!hasTransferredArgument) {
                super.close();
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            ring(getName(), range, lowerBound, true, 0, null, isIgnoreNulls()).toPlan(sink, arg, null, null);
        }
    }

    private static final class UnpartitionedCurrentRow extends CurrentRow {
        private final long lowerBound;
        private final boolean range;

        private UnpartitionedCurrentRow(UnpartitionedCurrent compiled) {
            super(compiled, compiled.arg);
            lowerBound = compiled.lowerBound;
            range = compiled.range;
        }

        @Override
        public void toPlan(PlanSink sink) {
            ring(getName(), range, lowerBound, true, 0).toPlan(sink, arg, null, null);
        }
    }

    @FunctionalInterface
    interface Renderer {
        void toPlan(PlanSink sink, @Nullable Function arg, @Nullable Function second, @Nullable ObjList<? extends Function> partitionBy);
    }
}
