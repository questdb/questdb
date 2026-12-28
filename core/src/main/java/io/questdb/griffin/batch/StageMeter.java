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

import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * Counts the rows and times the work of the source and the stages of one chain in an execution that EXPLAIN ANALYZE runs,
 * see {@link PlanAnalysis}: a {@link StageChain} makes one as it opens, and calls it around each call of its source and of
 * its stages. One thread at a time runs a chain, so the meter counts its rows without a lock.
 */
final class StageMeter {
    // the source's place in the arrays; stage i has place i + 1
    private static final int SOURCE = 0;
    private final PlanAnalysis analysis;
    private final long[] rows;
    private final int[] rowSteps;
    private final int[] steps;

    PlanAnalysis getAnalysis() {
        return analysis;
    }

    /**
     * {@code source}: the object that the plan describes the source of the chain as.
     */
    StageMeter(PlanAnalysis analysis, Object source, ObjList<BatchOperator> operators) {
        final int size = operators.size() + 1;
        this.analysis = analysis;
        this.rows = new long[size];
        this.rowSteps = new int[size];
        this.steps = new int[size];
        for (int i = size - 1; i >= 0; i--) {
            final Object object = i == SOURCE ? source : operators.getQuick(i - 1);
            final int step = analysis.stepOf(object);
            // a stage without a step of its own works for the one that reads its rows
            steps[i] = step < 0 && i < size - 1 ? steps[i + 1] : step;
            rowSteps[i] = analysis.rowStepOf(object);
        }
        analysis.addMeter(this);
    }

    /**
     * Counts the rows of {@code batch}, an output of stage {@code stage}, or of the source where that is -1.
     */
    void addRows(int stage, @Nullable BatchView batch) {
        if (batch != null) {
            rows[stage + 1] += batch.getRowCount();
        }
    }

    void addRows(int stage, long count) {
        rows[stage + 1] += count;
    }

    void addRowsTo(PlanAnalysis analysis) {
        for (int i = 0; i < rows.length; i++) {
            analysis.addRows(rowSteps[i], rows[i]);
        }
    }

    /**
     * The current thread works for stage {@code stage}, or for the source where that is -1, until it {@link #leave leaves}.
     */
    int enter(int stage) {
        return analysis.enter(steps[stage + 1]);
    }

    void leave(int caller) {
        analysis.leave(caller);
    }

    /**
     * Forgets the rows of a pass that only counted them: the chain reads its input again.
     */
    void rewind() {
        Arrays.fill(rows, 0);
    }
}
