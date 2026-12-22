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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchSpliceJoin} step: the descriptors of its inputs and its keys. Each execution builds
 * its inputs and the map of the latest rows of each key.
 */
final class SpliceJoinDescriptor extends SourceDescriptor<BatchSpliceJoin> {
    private final CairoConfiguration configuration;
    private final @Nullable JoinKeys keys;
    private final PipelineDescriptor master;
    private final RecordMetadata masterMetadata;
    private final PipelineDescriptor slave;
    private final RecordMetadata slaveMetadata;

    /**
     * The splice of {@code master} and {@code slave} by {@code keys}, or by time alone when null. Takes the
     * descriptors of the inputs.
     */
    SpliceJoinDescriptor(CairoConfiguration configuration, PipelineDescriptor master, PipelineDescriptor slave, RecordMetadata masterMetadata,
                         RecordMetadata slaveMetadata, @Nullable JoinKeys keys) {
        this.configuration = configuration;
        this.master = master;
        this.slave = slave;
        this.masterMetadata = masterMetadata;
        this.slaveMetadata = slaveMetadata;
        this.keys = keys;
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
    BatchSpliceJoin build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline masterInput = master.instantiate(scope);
        BatchPipeline slaveInput = null;
        Map map = null;
        try {
            slaveInput = slave.instantiate(scope);
            map = JoinKeys.newSlotMap(configuration, keys);
            return new BatchSpliceJoin(masterInput, slaveInput, masterMetadata, slaveMetadata, map, JoinKeys.newMasterSink(keys), JoinKeys.newSlaveSink(keys));
        } catch (Throwable th) {
            Misc.free(map, th);
            Misc.free(slaveInput, th);
            Misc.free(masterInput, th);
            throw th;
        }
    }
}
