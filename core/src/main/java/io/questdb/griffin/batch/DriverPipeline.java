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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * The stages of one driver of a driver segment over the morsels its source claims, see {@link BatchDriver}: each
 * advance runs them over the next batch of the morsel, or resumes the stage that has more output first, and ends with
 * the morsel. Its output goes to a lease the driver publishes, or to the local sink of the driver's lane. The stages
 * run until the input of a morsel ends: none ends its output early, which the segment checks as it builds its drivers,
 * see {@link BatchTraits#hasEarlyEnd()}, and none finishes, as the consumer of the segment merges what the drivers
 * keep. Once the input of a morsel ended, the stages end the morsel in order, each emitting through the stages after it
 * what it carried across the batches of the morsel, see {@link BatchOperator#endMorsel}, and the advance after the last
 * of them ends with the morsel.
 */
final class DriverPipeline extends StageChain {
    // the stage that ends the morsel next once its input ended, or -1 while the morsel has input
    private int endingStage = -1;

    /**
     * The pipeline of {@code operators} over {@code source}, of which it owns the first {@code ownedCount}, writing
     * through stage outputs of its own when it delivers to a local sink, with {@code ownsOutputs}.
     */
    DriverPipeline(DriverSource source, ObjList<BatchOperator> operators, int ownedCount, boolean ownsOutputs) {
        super(source, operators, ownedCount, ownsOutputs);
    }

    /**
     * Publishes the next output batch of the driver, written through {@code outputs}, into {@code lease}.
     */
    Step advance(StageOutputs outputs, BatchLease lease) {
        final Step step = drive(lease, outputs.getViews());
        if (step == Step.OUTPUT) {
            outputs.finishPublish(pendingInputs.size() == 0);
        }
        return step;
    }

    /**
     * Hands the next output batch of the driver to {@code sink}, the local sink of its lane.
     */
    Step advanceLocal(Consumer<BatchView> sink) {
        assert outputs.size() == operators.size();
        return drive(sink, outputs) == Step.END ? Step.END : Step.NO_OUTPUT;
    }

    void beginOpen(BatchOpen open) throws SqlException {
        endingStage = -1;
        beginChain(open);
    }

    /**
     * Tells the stages that the driver opens the morsel of {@code ordinal}, see {@link BatchOperator#openMorsel}.
     */
    void openMorsel(int ordinal) {
        for (int i = 0, n = operators.size(); i < n; i++) {
            operators.getQuick(i).openMorsel(ordinal);
        }
    }

    void release() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        endingStage = -1;
        return releaseChain(failure, false);
    }

    @Override
    @Nullable ScanAccess scanAccess(int stage) {
        // a driver reads one morsel at a time, which no stage reads the scan of
        return null;
    }

    private Step drive(Consumer<BatchView> sink, ObjList<BatchView> stageOutputs) {
        final int stageCount = operators.size();
        if (needsInputCheck) {
            for (int i = prepareStage; i >= 0; i = --prepareStage) {
                final boolean hasInput = operators.getQuick(i).prepareInput();
                assert hasInput : "an operator of a driver ended its output early";
            }
            needsInputCheck = false;
        }
        demand = Long.MAX_VALUE;
        final TaskWait.Sink waitSink = TaskWait.current();
        final int stage;
        BatchView input;
        if (resumableStages.notEmpty()) {
            stage = resumableStages.pop();
            input = pendingInputs.popLast();
        } else if (endingStage >= 0) {
            return endMorsel(sink, stageOutputs, stageCount, waitSink);
        } else {
            stage = 0;
            source.demand(tellDemand(0, stageCount));
            ProgressWait.injectPending(pendingInjection, this, waitSink, -1);
            input = source.next();
            if (input == null) {
                endingStage = 0;
                return endMorsel(sink, stageOutputs, stageCount, waitSink);
            }
        }
        return deliver(sink, runStages(stage, input, stageOutputs, stageCount, waitSink), stageCount, waitSink);
    }

    /**
     * Hands {@code output}, the output of the last stage or null for none, to {@code sink}.
     */
    private Step deliver(Consumer<BatchView> sink, @Nullable BatchView output, int stageCount, @Nullable TaskWait.Sink waitSink) {
        assert finishStage < 0 : "an operator of a driver ended its output early";
        if (output == null) {
            return Step.NO_OUTPUT;
        }
        try {
            ProgressWait.injectPending(pendingInjection, this, waitSink, stageCount);
            sink.accept(output);
        } catch (QueryPendingException pending) {
            resumableStages.push(stageCount);
            pendingInputs.add(output);
            throw pending;
        }
        return Step.OUTPUT;
    }

    /**
     * Has the stages from {@link #endingStage} on end the morsel whose input ended, the output of each going through the
     * stages after it, and ends with the morsel once the last ended it. A stage that meets a wait ends the morsel again
     * on the next advance.
     */
    private Step endMorsel(Consumer<BatchView> sink, ObjList<BatchView> stageOutputs, int stageCount, @Nullable TaskWait.Sink waitSink) {
        while (endingStage < stageCount) {
            final int stage = endingStage;
            final BatchView output = stageOutputs.getQuick(stage);
            ProgressWait.injectPending(pendingInjection, this, waitSink, stage);
            tellDemand(stage, stageCount);
            if (operators.getQuick(stage).endMorsel(output) == BatchOperator.Progress.NEED_INPUT) {
                endingStage++;
            }
            if (output.getRowCount() > 0) {
                return deliver(sink, runStages(stage + 1, output, stageOutputs, stageCount, waitSink), stageCount, waitSink);
            }
        }
        endingStage = -1;
        return Step.END;
    }

    enum Step {
        OUTPUT, NO_OUTPUT, END
    }
}
