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

/**
 * The description of the gate of the master side of a RIGHT or FULL join under an OUTER CROSS join, a
 * {@link BatchFilter} over the master's rows, which passes them when the OUTER CROSS join's build input holds rows:
 * each execution builds the gate and its filter, and puts the gate in its scope under {@code gate}, where the OUTER
 * CROSS join, whose master the filter's rows reach, finds it and sets it.
 */
final class RowsGateDescriptor extends OperatorDescriptor<BatchFilter> {
    private final Handle<HashJoinStep.BuildRowsGate> gate;
    private final RecordMetadata metadata;

    RowsGateDescriptor(Handle<HashJoinStep.BuildRowsGate> gate, RecordMetadata metadata) {
        // a gate calls its predicate's function once
        super(BatchFilter.traits(true, false));
        this.gate = gate;
        this.metadata = metadata;
    }

    @Override
    BatchFilter build(ExecutionScope scope, int driver) {
        final HashJoinStep.BuildRowsGate predicate = new HashJoinStep.BuildRowsGate();
        scope.put(gate, predicate);
        return new BatchFilter(predicate, metadata, true);
    }
}
