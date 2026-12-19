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
import io.questdb.cairo.sql.RecordMetadata;

/**
 * The description of the {@link BatchSetFilter} of a SELECT DISTINCT over rows of {@code metadata}, which keeps the
 * first occurrence of each tuple. Each execution builds the filter's tuple set and its sink, whose class the plan's
 * first execution defined.
 */
final class DistinctDescriptor extends OperatorDescriptor<BatchSetFilter> {
    private final CairoConfiguration configuration;
    private final RecordMetadata metadata;
    private final int timestampIndex;

    /**
     * {@code timestampIndex}: see {@link BatchSetFilter#BatchSetFilter(CairoConfiguration, io.questdb.std.BytecodeAssembler, RecordMetadata, int, int)}.
     */
    DistinctDescriptor(CairoConfiguration configuration, RecordMetadata metadata, int timestampIndex) {
        super(BatchTraits.BLOCKING);
        this.configuration = configuration;
        this.metadata = metadata;
        this.timestampIndex = timestampIndex;
    }

    @Override
    BatchSetFilter build(ExecutionScope scope, int driver) {
        return new BatchSetFilter(configuration, scope.getAssembler(), metadata, timestampIndex, scope.getDriverCount());
    }
}
