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

import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

import java.util.Objects;

/**
 * The HORIZON JOIN record stream: every master row repeated for each horizon offset, with each slave
 * ASOF-matched at the offset timestamp. Output is the master columns, the horizon offset and timestamp,
 * then every slave's columns. The binder records its {@link Consumer}: rows that a projection reads, or a
 * fused aggregate that the AggregatePlan directly above it computes over every row.
 */
public final class HorizonJoinPlan extends LogicalPlan {
    public static final ObjectFactory<HorizonJoinPlan> FACTORY = HorizonJoinPlan::new;
    public static final int HORIZON_COLUMN_COUNT = 2;
    private final LongList offsetValues = new LongList();
    private final ObjList<CharSequence> offsets = new ObjList<>();
    private final ObjList<HorizonJoinSlave> slaves = new ObjList<>();
    private Algorithm algorithm;
    private Consumer consumer;
    private CharSequence horizonAlias;
    private boolean isNarrowed;
    private CharSequence masterAlias;
    private LogicalPlan master;

    @Override
    void ownNames() {
        super.ownNames();
        OutputSchema.ownNames(offsets);
        horizonAlias = Chars.toString(horizonAlias);
        masterAlias = Chars.toString(masterAlias);
    }

    @Override
    public void clear() {
        super.clear();
        offsetValues.clear();
        offsets.clear();
        slaves.clear();
        algorithm = null;
        consumer = null;
        horizonAlias = null;
        isNarrowed = false;
        masterAlias = null;
        master = null;
    }

    /**
     * Rebuilds the output over a master that still carries every column of the previous master output, such as after
     * decorrelation adds carrier columns to it, see {@link #deriveOutput(OutputSchema, int)}.
     */
    public void deriveOutput(OutputSchema scratch) {
        final OutputSchema output = getOutput();
        final OutputSchema masterOutput = master.getOutput();
        int previousMasterCount = 0;
        for (int i = 0, n = output.getColumnCount(); i < n && masterOutput.getColumnIndexById(output.getColumnId(i)) >= 0; i++) {
            previousMasterCount++;
        }
        deriveOutput(scratch, previousMasterCount);
    }

    /**
     * Lays the output out over the current master and slave outputs, keeping the two horizon columns (offset and
     * timestamp) that stood at {@code previousMasterCount} in the previous output, and of the slaves' columns those it
     * held when it is {@link #isNarrowed() narrowed}; {@code scratch} is a temporary schema it leaves empty.
     */
    public void deriveOutput(OutputSchema scratch, int previousMasterCount) {
        checkRewritable("HorizonJoinPlan.deriveOutput");
        final OutputSchema output = getOutput();
        final int timestampId = output.getTimestampColumnId();
        scratch.copyFrom(output);
        output.clear();
        output.addAlignedColumnsFrom(master.getOutput(), scratch);
        for (int i = previousMasterCount, n = previousMasterCount + HORIZON_COLUMN_COUNT; i < n; i++) {
            output.addColumnFrom(scratch, i);
        }
        for (int s = 0, m = slaves.size(); s < m; s++) {
            final HorizonJoinSlave slave = slaves.getQuick(s);
            final OutputSchema slaveOutput = slave.getInput().getOutput();
            if (!isNarrowed) {
                output.addColumnsFrom(slaveOutput, slave.getAlias());
                continue;
            }
            for (int i = 0, n = slaveOutput.getColumnCount(); i < n; i++) {
                final int index = scratch.getColumnIndexById(slaveOutput.getColumnId(i));
                if (index >= 0) {
                    output.addColumnFrom(scratch, index);
                    output.setSymbolTableStatic(output.getColumnCount() - 1, slaveOutput.isSymbolTableStatic(i));
                }
            }
        }
        output.setTimestampColumnId(timestampId);
        scratch.clear();
    }

    public Algorithm getAlgorithm() {
        checkPhysicalRead("HorizonJoinPlan.algorithm");
        return algorithm;
    }

    public Consumer getConsumer() {
        return consumer;
    }

    public CharSequence getHorizonAlias() {
        return horizonAlias;
    }

    public LogicalPlan getMaster() {
        return master;
    }

    public CharSequence getMasterAlias() {
        return masterAlias;
    }

    /**
     * Interval literals: FROM, TO and STEP for RANGE, otherwise the LIST entries in order.
     */
    public ObjList<CharSequence> getOffsets() {
        return offsets;
    }

    /**
     * Horizon offsets in the units of the master's designated timestamp, ascending.
     */
    public LongList getOffsetValues() {
        return offsetValues;
    }

    public ObjList<HorizonJoinSlave> getSlaves() {
        return slaves;
    }

    @Override
    public LogicalPlan inputAt(int index) {
        return index == 0 ? master : slaves.getQuick(index - 1).getInput();
    }

    @Override
    public int inputCount() {
        return slaves.size() + 1;
    }

    /**
     * True when the output leaves out the columns of the slaves that nothing reads after the join, see
     * {@link JoinPlan#isNarrowed()}.
     */
    public boolean isNarrowed() {
        return isNarrowed;
    }

    /**
     * Drops the columns of the slaves from the output that {@code readColumnIds} does not hold; {@code scratch} is a
     * temporary list.
     */
    public void narrowSlaves(IntHashSet readColumnIds, IntList scratch) {
        checkRewritable("HorizonJoinPlan.narrowSlaves");
        final OutputSchema output = getOutput();
        final int slaveStart = master.getOutput().getColumnCount() + HORIZON_COLUMN_COUNT;
        scratch.clear();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (i < slaveStart || readColumnIds.contains(output.getColumnId(i))) {
                scratch.add(i);
            }
        }
        output.retain(scratch);
        isNarrowed = true;
    }

    public HorizonJoinPlan of(LogicalPlan master, CharSequence masterAlias, CharSequence horizonAlias, int position) {
        this.master = Objects.requireNonNull(master);
        this.masterAlias = masterAlias;
        this.horizonAlias = horizonAlias;
        setPosition(position);
        return this;
    }

    @Override
    public void replaceInput(int index, LogicalPlan input) {
        checkRewritable("HorizonJoinPlan.replaceInput");
        if (index == 0) {
            master = Objects.requireNonNull(input);
        } else {
            slaves.getQuick(index - 1).setInput(input);
        }
    }

    public void setAlgorithm(Algorithm algorithm) {
        this.algorithm = algorithm;
    }

    public void setConsumer(Consumer consumer) {
        this.consumer = consumer;
    }

    public void setNarrowed(boolean isNarrowed) {
        this.isNarrowed = isNarrowed;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.facts("offsetValues", offsetValues);
        visitor.facts("offsets", offsets);
        for (int i = 0, n = slaves.size(); i < n; i++) {
            slaves.getQuick(i).visitFacts(visitor);
        }
        visitor.fact("algorithm", algorithm);
        visitor.fact("consumer", consumer);
        visitor.fact("horizonAlias", horizonAlias);
        visitor.fact("isNarrowed", isNarrowed);
        visitor.fact("masterAlias", masterAlias);
    }

    /**
     * The horizon offset, which follows the master columns, reads no column, and the horizon timestamp after it reads
     * the timestamp of the master; a master or slave column passes on.
     */
    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        final int offsetIndex = master.getOutput().getColumnCount();
        if (outputIndex == offsetIndex + 1) {
            final int timestampId = master.getOutput().getTimestampColumnId();
            PlanReads.columnId(timestampId < 0 ? LogicalPlans.unorderedTimestampColumnId(master) : timestampId, -1, visitor);
        } else if (outputIndex != offsetIndex) {
            visitPassedRead(outputIndex, visitor);
        }
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        for (int i = 0, n = slaves.size(); i < n; i++) {
            slaves.getQuick(i).visitReads(visitor);
        }
    }

    /**
     * How the generator reads the master: by row id, or in parallel over its page frames or over the frames under
     * the filter it steals from the master. Only a {@link Consumer#PROJECTION} records one; the fused aggregate
     * records its own on the AggregatePlan.
     */
    public enum Algorithm {
        SERIAL,
        PARALLEL,
        PARALLEL_STOLEN_FILTER;

        public boolean isFilterStolen() {
            return this == PARALLEL_STOLEN_FILTER;
        }

        public boolean isParallel() {
            return this == PARALLEL || this == PARALLEL_STOLEN_FILTER;
        }
    }

    /**
     * What reads the rows of the join: a projection over the row stream, or the AggregatePlan directly above it,
     * which the generator fuses with the join into one factory.
     */
    public enum Consumer {
        PROJECTION,
        AGGREGATE
    }
}
