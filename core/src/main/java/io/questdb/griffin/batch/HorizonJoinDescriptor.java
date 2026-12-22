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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchHorizonJoin} that sweeps its inputs on one driver: the descriptor of its master,
 * the offsets of its horizons and the description of each slave input, see {@link Input}. Each execution builds the
 * slave inputs in order, then the master and the join.
 */
final class HorizonJoinDescriptor extends SourceDescriptor<BatchHorizonJoin> {
    private final ObjList<Input> inputs;
    private final PipelineDescriptor master;
    private final RecordMetadata masterMetadata;
    private final LongList offsets;

    /**
     * The join of the rows of {@code master} at each of {@code offsets} to the latest rows of each of {@code inputs}.
     * Takes the descriptors.
     */
    HorizonJoinDescriptor(PipelineDescriptor master, RecordMetadata masterMetadata, LongList offsets, ObjList<Input> inputs) {
        this.master = master;
        this.masterMetadata = masterMetadata;
        this.offsets = offsets;
        this.inputs = inputs;
    }

    /**
     * What EXPLAIN shows of the join: its labels over the master, then the input of each slave in order.
     */
    @Override
    ExplainNode explain() {
        final ObjList<ExplainNode> shown = new ObjList<>(inputs.size() + 1);
        shown.add(master.explain());
        for (int i = 0, n = inputs.size(); i < n; i++) {
            shown.add(inputs.getQuick(i).explain());
        }
        return explainOver(shown, 0);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, inputs);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, master));
    }

    private static Function function(BoundExpression expression, OutputSchema input, RecordMetadata metadata, ExecutionScope scope) throws SqlException {
        return BatchExpression.recordFunction(expression, input, metadata, scope.getFunctionInstantiator(), scope.getExecutionContext(), null);
    }

    @Override
    BatchHorizonJoin build(ExecutionScope scope, int driver) throws SqlException {
        final ObjList<BatchHorizonJoin.Input> slaves = new ObjList<>(inputs.size());
        BatchPipeline masterInput = null;
        try {
            for (int i = 0, n = inputs.size(); i < n; i++) {
                slaves.add(inputs.getQuick(i).instantiate(scope));
            }
            masterInput = master.instantiate(scope);
            return new BatchHorizonJoin(masterInput, masterMetadata, offsets, slaves);
        } catch (Throwable th) {
            Misc.free(masterInput, th);
            Misc.freeObjList(slaves, th);
            throw th;
        }
    }

    /**
     * The description of a slave input of a horizon join, which each execution builds in the order of the join's
     * slaves.
     */
    abstract static class Input extends Described<BatchHorizonJoin.Input> {
        /**
         * What EXPLAIN shows of the slave's rows.
         */
        abstract ExplainNode explain();
    }

    /**
     * The rows of a table that a filter selects, as {@link BatchFilteredHorizonInput} reads them: each execution builds
     * the scan, the filter and the key check.
     */
    static final class FilteredInput extends Input {
        private final CairoConfiguration configuration;
        private final @Nullable BoundExpression keyCheck;
        private final @Nullable JoinKeys keys;
        private final @Nullable IntList mapping;
        private final RecordMetadata masterMetadata;
        private final OutputSchema masterOutput;
        private final int masterTimestampType;
        private final BoundExpression predicate;
        private final RecordMetadata projected;
        private final JoinScan scan;
        private final OutputSchema scanOutput;

        /**
         * The rows of {@code scan} that {@code predicate} selects over rows of {@code scanOutput}, as columns of
         * {@code projected}, which {@code mapping} selects from the scan's, or all when null, matched by {@code keys},
         * or by time alone when null, and by {@code keyCheck} over master rows of {@code masterOutput}, or null. Takes
         * {@code scan}.
         */
        FilteredInput(CairoConfiguration configuration, JoinScan scan, OutputSchema scanOutput, RecordMetadata projected, @Nullable IntList mapping,
                      int masterTimestampType, BoundExpression predicate, @Nullable BoundExpression keyCheck, OutputSchema masterOutput,
                      RecordMetadata masterMetadata, @Nullable JoinKeys keys) {
            this.configuration = configuration;
            this.scan = scan;
            this.scanOutput = scanOutput;
            this.projected = projected;
            this.mapping = mapping;
            this.masterTimestampType = masterTimestampType;
            this.predicate = predicate;
            this.keyCheck = keyCheck;
            this.masterOutput = masterOutput;
            this.masterMetadata = masterMetadata;
            this.keys = keys;
        }

        @Override
        ExplainNode explain() {
            return scan.explain();
        }

        @Override
        public void close() {
            Misc.free(scan);
        }

        @Override
        BatchHorizonJoin.Input build(ExecutionScope scope, int driver) throws SqlException {
            final FrameTable table = new FrameTable(scan.instantiate(scope));
            Function filter = null;
            final Function check;
            try {
                filter = function(predicate, scanOutput, table.getMetadata(), scope);
                check = keyCheck != null ? function(keyCheck, masterOutput, masterMetadata, scope) : null;
            } catch (Throwable th) {
                Misc.free(filter, th);
                Misc.free(table, th);
                throw th;
            }
            // the input takes the table and the functions, which it frees when it fails to build
            return new BatchFilteredHorizonInput(configuration, table, projected, mapping, masterTimestampType, filter, check,
                    keys != null ? keys.getLayout() : null, JoinKeys.newMasterSink(keys), JoinKeys.newSlaveSink(keys));
        }
    }

    /**
     * The rows of a pipeline, as {@link BatchHorizonJoin.Slave} reads them: each execution builds the pipeline, the map
     * of the latest row of each key and the key check.
     */
    static final class SlaveInput extends Input {
        private final CairoConfiguration configuration;
        private final @Nullable BoundExpression keyCheck;
        private final @Nullable JoinKeys keys;
        private final RecordMetadata masterMetadata;
        private final OutputSchema masterOutput;
        private final int masterTimestampType;
        private final PipelineDescriptor slave;
        private final RecordMetadata slaveMetadata;

        /**
         * The rows of {@code slave} matched by {@code keys}, or by time alone when null, and by {@code keyCheck} over
         * master rows of {@code masterOutput}, or null. Takes {@code slave}.
         */
        SlaveInput(CairoConfiguration configuration, PipelineDescriptor slave, RecordMetadata slaveMetadata, int masterTimestampType,
                   @Nullable JoinKeys keys, @Nullable BoundExpression keyCheck, OutputSchema masterOutput, RecordMetadata masterMetadata) {
            this.configuration = configuration;
            this.slave = slave;
            this.slaveMetadata = slaveMetadata;
            this.masterTimestampType = masterTimestampType;
            this.keys = keys;
            this.keyCheck = keyCheck;
            this.masterOutput = masterOutput;
            this.masterMetadata = masterMetadata;
        }

        @Override
        ExplainNode explain() {
            return slave.explain();
        }

        @Override
        public void close() {
            Misc.free(slave);
        }

        @Override
        BatchHorizonJoin.Input build(ExecutionScope scope, int driver) throws SqlException {
            final Map map = JoinKeys.newSlotMap(configuration, keys);
            Function check = null;
            BatchPipeline input = null;
            try {
                if (keyCheck != null) {
                    check = function(keyCheck, masterOutput, masterMetadata, scope);
                }
                input = slave.instantiate(scope);
                return new BatchHorizonJoin.Slave(input, slaveMetadata, masterTimestampType, map, JoinKeys.newMasterSink(keys), JoinKeys.newSlaveSink(keys),
                        check);
            } catch (Throwable th) {
                Misc.free(map, th);
                Misc.free(check, th);
                Misc.free(input, th);
                throw th;
            }
        }
    }
}
