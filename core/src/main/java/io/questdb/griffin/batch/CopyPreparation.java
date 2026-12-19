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

import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The start of a join's driver segment whose block joins share copies of their inputs: the segment's hash builds
 * complete first, as a hash join builds before it reads its master, then the copies in step order. A copy that its
 * share of the query memory limit cannot hold reads its input again by block, on one driver of the segment and of
 * each segment of its unmatched rows, see {@link UnmatchedRows}. When an empty build ends the probe, only the copies of
 * the steps that unmatched rows of a RIGHT or FULL step after it reach are copied, as legacy reads no row of the
 * others.
 */
final class CopyPreparation implements SegmentSpec.Preparation {
    // the step of each build, in build order
    private final @Nullable IntList buildSteps;
    private final @Nullable BatchHashBuilds builds;
    private final ObjList<BatchBlockJoin.Table> copies;
    // the step of each copy
    private final IntList copySteps;
    // the RIGHT and FULL steps, whose unmatched rows follow every row before them, in step order
    private final IntList outerSteps;
    // the specs of the segment over the input and of each segment of unmatched rows, through which a copy that
    // reads its input again runs them on one driver
    private final ObjList<SegmentSpec> segments;
    private int copied;

    CopyPreparation(@Nullable BatchHashBuilds builds, @Nullable IntList buildSteps, ObjList<BatchBlockJoin.Table> copies, IntList copySteps,
                    IntList outerSteps, ObjList<SegmentSpec> segments) {
        this.builds = builds;
        this.buildSteps = buildSteps;
        this.copies = copies;
        this.copySteps = copySteps;
        this.outerSteps = outerSteps;
        this.segments = segments;
    }

    @Override
    public void open(SqlExecutionContext context) {
        if (builds != null) {
            builds.open(context);
        }
        copied = 0;
    }

    @Override
    public boolean prepare() {
        final boolean canProbe = builds == null || builds.prepare();
        final int reached = canProbe ? 0 : reachedStep();
        for (int n = copies.size(); copied < n; copied++) {
            if (copySteps.getQuick(copied) >= reached && copies.getQuick(copied).prepare()) {
                for (int i = 0, m = segments.size(); i < m; i++) {
                    segments.getQuick(i).useOwner();
                }
            }
        }
        return canProbe;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (builds != null) {
            builds.readEvidence(sink);
        }
    }

    /**
     * The first step a row reaches once an empty build ended the probe: the first RIGHT or FULL step after the
     * empty build's, whose unmatched rows pass the steps after it, or none.
     */
    private int reachedStep() {
        assert builds != null && buildSteps != null;
        final int emptyStep = buildSteps.getQuick(builds.getEndingBuild());
        for (int i = 0, n = outerSteps.size(); i < n; i++) {
            if (outerSteps.getQuick(i) > emptyStep) {
                return outerSteps.getQuick(i);
            }
        }
        return Integer.MAX_VALUE;
    }
}
