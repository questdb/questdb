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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of a {@link BatchMarkoutJoin} step over the rows of its master: the descriptor of the offsets it
 * merges and the columns it reads. Each execution builds the offsets' input and the join.
 */
final class MarkoutJoinDescriptor extends OperatorDescriptor<BatchMarkoutJoin> {
    private final RecordMetadata masterMetadata;
    private final int masterTimestampIndex;
    private final int offsetIndex;
    private final PipelineDescriptor slave;
    private final RecordMetadata slaveMetadata;

    /**
     * Takes {@code slave}.
     */
    MarkoutJoinDescriptor(PipelineDescriptor slave, RecordMetadata masterMetadata, RecordMetadata slaveMetadata, int masterTimestampIndex,
                          int offsetIndex) {
        super(BatchMarkoutJoin.TRAITS);
        this.slave = slave;
        this.masterMetadata = masterMetadata;
        this.slaveMetadata = slaveMetadata;
        this.masterTimestampIndex = masterTimestampIndex;
        this.offsetIndex = offsetIndex;
    }

    /**
     * What EXPLAIN shows of the join: its labels over {@code input}, the master, then the slave.
     */
    @Override
    ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, slave.explain(), workers);
    }

    @Override
    public void close() {
        Misc.free(slave);
    }

    @Override
    BatchMarkoutJoin build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline offsets = slave.instantiate(scope);
        try {
            return new BatchMarkoutJoin(offsets, masterMetadata, slaveMetadata, masterTimestampIndex, offsetIndex);
        } catch (Throwable th) {
            Misc.free(offsets, th);
            throw th;
        }
    }
}
