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

package io.questdb.griffin.plan.logical;

import io.questdb.std.Mutable;
import io.questdb.std.ObjList;

/**
 * The join steps the order facts of one physical decision rely on, see {@link PhysicalProperties#orderOf}: those that
 * operator planning has not decided yet, light INNER hash joins and the SEMI and ANTI steps that the leading hint has
 * build their master, see {@link JoinInput#isAlgorithmDecided}, which keep the
 * order, the designated timestamp and the order advice of their master only while the master drives them. A fact adds
 * the steps of each join it passes through and takes them back when it does not hold. A decision opens a proof, see
 * {@link #open}, reads its facts into it and ends it: it pins the steps when it acts on the facts, see {@link #pin},
 * and drops them otherwise, see {@link #drop}. Opening the next proof fails, under assertions, while the last one is
 * still open, so a decision cannot leave its steps to the next. {@link #NONE} records nothing, for a reader that acts
 * on no fact, and opens no proof: it is shared, so opening, ending or clearing it fails under assertions.
 */
public final class OrderProof implements Mutable {
    public static final OrderProof NONE = new OrderProof(false);
    private static final String NONE_DECISION = "OrderProof.NONE records no decision";
    private final boolean isRecording;
    private final ObjList<JoinInput> steps = new ObjList<>();
    private boolean isOpen;

    public OrderProof() {
        this(true);
    }

    private OrderProof(boolean isRecording) {
        this.isRecording = isRecording;
    }

    @Override
    public void clear() {
        assert isRecording : NONE_DECISION;
        steps.clear();
        isOpen = false;
    }

    /**
     * Ends the proof without pinning its steps, as the decision acts on none of its facts.
     */
    public void drop() {
        assert isOpen : "order proof is not open";
        clear();
    }

    /**
     * The steps the facts read so far rely on, which {@link #pin} fixes the master side of.
     */
    public ObjList<JoinInput> getSteps() {
        assert isOpen : "order proof is not open";
        return steps;
    }

    /**
     * Starts the proof of the next decision, which must find the last one ended.
     */
    public OrderProof open() {
        assert isRecording : NONE_DECISION;
        assert !isOpen : "order proof of an earlier decision was neither pinned nor dropped";
        steps.clear();
        isOpen = true;
        return this;
    }

    /**
     * Fixes the master side of every step the proof relies on that operator planning has not decided yet, see
     * {@link BuildSide#FIXED_MASTER}, as the decision acts on its facts, and ends the proof.
     */
    public void pin() {
        assert isOpen : "order proof is not open";
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (!step.isAlgorithmDecided()) {
                step.setBuildSide(BuildSide.FIXED_MASTER);
            }
        }
        clear();
    }

    /**
     * Pins the proof, see {@link #pin}, when the decision acts on its facts, {@code isActed}, and drops it otherwise;
     * returns {@code isActed}.
     */
    public boolean pinIf(boolean isActed) {
        if (isActed) {
            pin();
        } else {
            drop();
        }
        return isActed;
    }

    /**
     * Adds the steps among the first {@code inputCount} ordered inputs of the join that operator planning has not
     * decided yet, see {@link JoinInput#isAlgorithmDecided}, which a fact that passes through the join relies on.
     */
    public void addSteps(JoinPlan join, int inputCount) {
        addSteps(join, 1, inputCount);
    }

    /**
     * As {@link #addSteps(JoinPlan, int)}, from the step at {@code firstStep} of the ordered inputs, at least 1.
     */
    public void addSteps(JoinPlan join, int firstStep, int inputCount) {
        assert firstStep > 0 : "the first ordered input is no step";
        if (isRecording) {
            final ObjList<JoinInput> ordered = join.getOrderedInputs();
            for (int i = firstStep; i < inputCount; i++) {
                final JoinInput step = ordered.getQuick(i);
                if (step.getAlgorithm() != null && !step.isAlgorithmDecided()) {
                    steps.add(step);
                }
            }
        }
    }

    /**
     * Returns {@code isHeld}, taking back the steps added past {@code mark} when it does not hold, so a fact adds the
     * steps it relies on only when it holds.
     */
    boolean holds(boolean isHeld, int mark) {
        if (!isHeld && isRecording) {
            steps.setPos(mark);
        }
        return isHeld;
    }

    /**
     * Whether the proof records the steps facts add; {@link #NONE} does not.
     */
    boolean isRecording() {
        return isRecording;
    }

    /**
     * The position past the steps the proof holds, for {@link #holds}.
     */
    int mark() {
        return steps.size();
    }
}
