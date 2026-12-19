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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The calls that read one accumulator, with their output addresses for the current batch. Each execution driver owns
 * its groups. The contributor writes its own output and each projection reads the same state before the next update.
 */
public final class WindowAccumulatorGroup {
    private final Member contributor;
    private final int contributorCall;
    private final ObjList<Projection> projections = new ObjList<>(3);

    private WindowAccumulatorGroup(Member contributor, int contributorCall) {
        this.contributor = contributor;
        this.contributorCall = contributorCall;
    }

    public int getContributorCall() {
        return contributorCall;
    }

    public int getProjectionCall(int index) {
        return projections.getQuick(index).call;
    }

    public int getProjectionCount() {
        return projections.size();
    }

    public void setProjectionAddress(int index, long address) {
        projections.getQuick(index).address = address;
    }

    static @Nullable WindowAccumulatorGroup[] compile(WindowPlan plan, ObjList<WindowKernel> kernels, boolean allowPartialState) {
        WindowAccumulatorGroup[] groups = null;
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            if (!(kernels.getQuick(i) instanceof Member candidate)) {
                continue;
            }
            final Family family = candidate.sharedFamily();
            final boolean readsCount = allowPartialState && candidate instanceof WindowFrameKernels.Accumulate count && count.isRunningDoubleCount();
            if (family == null && !readsCount) {
                continue;
            }
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            // A projection of a wider state's count may precede its contributor in the SELECT list. Choose the
            // first compatible wider call: it also owns any subsequent identical accumulators.
            for (int j = 0, limit = readsCount ? n : i; j < limit; j++) {
                if (!(kernels.getQuick(j) instanceof Member previous)
                        || (groups != null && groups[j] != null && groups[j].contributorCall != j)) {
                    continue;
                }
                final int offset = projectionOffset(previous, family);
                if (offset < 0 || !sameInputs(call, plan.getFunctions().getQuick(j))
                        || !sameWindow(spec, plan.getSpecs().getQuick(j))
                        || !sameBounds(candidate, previous, spec, plan.getSpecs().getQuick(j))) {
                    continue;
                }
                if (groups == null) {
                    groups = new WindowAccumulatorGroup[n];
                }
                if (groups[j] == null) {
                    groups[j] = new WindowAccumulatorGroup(previous, j);
                }
                groups[i] = groups[j];
                groups[j].projections.add(new Projection(i, candidate, offset));
                break;
            }
        }
        return groups;
    }

    long getProjectionAddress(int index) {
        return projections.getQuick(index).address;
    }

    int stream(WindowKernel.Batch batch, long output, int projectionLo) {
        return contributor.stream(batch, output, this, projectionLo);
    }

    void write(long state, long offset) {
        for (int i = 0, n = projections.size(); i < n; i++) {
            final Projection projection = projections.getQuick(i);
            projection.kernel.write(state + projection.stateOffset, projection.address + offset);
        }
    }

    private static int projectionOffset(Member contributor, @Nullable Family family) {
        if (family != null) {
            return family == contributor.sharedFamily() ? 0 : -1;
        }
        // Only a running count of finite inputs enters the search without a complete shared family.
        return contributor instanceof WindowFrameKernels.Accumulate wider ? wider.runningFiniteCountOffset() : -1;
    }

    private static boolean sameAnchor(WindowSpec a, WindowSpec b) {
        if (!a.isAnchored()) {
            return !b.isAnchored();
        }
        // Two inline anchors can reset different rows even when partition, order and frame match.
        final String first = a.getCheckpointWindowName();
        return b.isAnchored() && first != null && !first.isEmpty() && first.equals(b.getCheckpointWindowName());
    }

    private static boolean sameBounds(Member a, Member b, WindowSpec first, WindowSpec second) {
        if (a instanceof WindowFrameKernels.Accumulate x && b instanceof WindowFrameKernels.Accumulate y) {
            return x.shape == y.shape && x.lo == y.lo && x.hi == y.hi;
        }
        // ROW_NUMBER ignores its frame. Only an identical frame can share the running COUNT(*) kernel.
        return first.getRowsLo() == second.getRowsLo() && first.getRowsHi() == second.getRowsHi()
                && first.getRowsLoExprTimeUnit() == second.getRowsLoExprTimeUnit() && first.getRowsHiExprTimeUnit() == second.getRowsHiExprTimeUnit();
    }

    private static boolean sameInputs(FunctionExpression a, FunctionExpression b) {
        if (a.getArgumentCount() != b.getArgumentCount()) {
            return false;
        }
        for (int i = 0, n = a.getArgumentCount(); i < n; i++) {
            if (!(a.argumentAt(i) instanceof ColumnExpression x && b.argumentAt(i) instanceof ColumnExpression y
                    && x.getDataType() == ColumnType.DOUBLE && y.getDataType() == ColumnType.DOUBLE && !x.isCast() && !y.isCast()
                    && x.getColumnId() == y.getColumnId())) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameWindow(WindowSpec a, WindowSpec b) {
        return a.getFramingMode() == b.getFramingMode() && a.getExclusionKind() == b.getExclusionKind()
                && a.isIgnoreNulls() == b.isIgnoreNulls() && a.isSubsampleKeepFlag() == b.isSubsampleKeepFlag()
                && a.getOrderByColumnIds().equals(b.getOrderByColumnIds()) && a.getOrderByDirections().equals(b.getOrderByDirections())
                && WindowKernels.isSameKeys(a.getPartitionBy(), b.getPartitionBy()) && sameAnchor(a, b);
    }

    enum Family {
        ROW_COUNT, SUM_COUNT, WELFORD, BIVARIATE
    }

    interface Member extends WindowKernel {
        @Nullable
        Family sharedFamily();

        int stream(Batch batch, long output, @Nullable WindowAccumulatorGroup group, int projectionLo);

        void write(long state, long output);
    }

    private static final class Projection {
        private final int call;
        private final Member kernel;
        private final int stateOffset;
        private long address;

        private Projection(int call, Member kernel, int stateOffset) {
            this.call = call;
            this.kernel = kernel;
            this.stateOffset = stateOffset;
        }
    }
}
