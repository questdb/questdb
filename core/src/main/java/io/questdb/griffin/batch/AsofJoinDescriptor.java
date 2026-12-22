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
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchAsofJoin}, the sweep of an ASOF or LT join step: the descriptors of its inputs,
 * its keys and its tolerance. Each execution builds its inputs, the maps of the latest slave row of each key, and the
 * function of the step's key check.
 */
final class AsofJoinDescriptor extends SourceDescriptor<BatchAsofJoin> {
    private final CairoConfiguration configuration;
    private final boolean isLt;
    private final @Nullable BoundExpression keyCheck;
    private final @Nullable JoinKeys keys;
    private final PipelineDescriptor master;
    private final RecordMetadata masterMetadata;
    private final OutputSchema masterOutput;
    private final PipelineDescriptor slave;
    private final RecordMetadata slaveMetadata;
    private final long tolerance;

    /**
     * The sweep of {@code master} and {@code slave} by {@code keys}, or by time alone when null, within
     * {@code tolerance}, or any distance when it is {@link Numbers#LONG_NULL}. {@code keyCheck}: the check of two keys
     * of the step that read one slave column, over rows of {@code masterOutput}, or null. Takes the descriptors of the
     * inputs.
     */
    AsofJoinDescriptor(CairoConfiguration configuration, PipelineDescriptor master, PipelineDescriptor slave, RecordMetadata masterMetadata,
                       OutputSchema masterOutput, RecordMetadata slaveMetadata, boolean isLt, @Nullable JoinKeys keys, @Nullable BoundExpression keyCheck,
                       long tolerance) {
        this.configuration = configuration;
        this.master = master;
        this.slave = slave;
        this.masterMetadata = masterMetadata;
        this.masterOutput = masterOutput;
        this.slaveMetadata = slaveMetadata;
        this.isLt = isLt;
        this.keys = keys;
        this.keyCheck = keyCheck;
        this.tolerance = tolerance;
    }

    /**
     * What EXPLAIN shows of the join: its labels over the master, then the slave.
     */
    @Override
    ExplainNode explain() {
        return explainOver(master.explain(), slave.explain());
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(null, master);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, slave));
    }

    @Override
    BatchAsofJoin build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline masterInput = master.instantiate(scope);
        BatchPipeline slaveInput = null;
        Map map = null;
        Map evictionMap = null;
        Function check = null;
        try {
            slaveInput = slave.instantiate(scope);
            map = JoinKeys.newSlotMap(configuration, keys);
            if (map != null && tolerance != Numbers.LONG_NULL) {
                evictionMap = JoinKeys.newSlotMap(configuration, keys);
            }
            if (keyCheck != null) {
                check = BatchExpression.recordFunction(keyCheck, masterOutput, masterMetadata, scope.getFunctionInstantiator(), scope.getExecutionContext(),
                        null);
            }
            return new BatchAsofJoin(masterInput, slaveInput, masterMetadata, slaveMetadata, isLt, map, evictionMap, JoinKeys.newMasterSink(keys),
                    JoinKeys.newSlaveSink(keys), check, tolerance);
        } catch (Throwable th) {
            Misc.free(check, th);
            Misc.free(evictionMap, th);
            Misc.free(map, th);
            Misc.free(slaveInput, th);
            Misc.free(masterInput, th);
            throw th;
        }
    }
}
