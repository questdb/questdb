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
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;

/**
 * The description of a {@link BatchFrameFilter}: its predicate over the input it reads. Each execution builds the
 * function of the predicate again.
 */
final class FrameFilterDescriptor extends OperatorDescriptor<BatchFrameFilter> {
    private final OutputSchema input;
    private final RecordMetadata metadata;
    private final BoundExpression predicate;

    /**
     * A filter of rows of {@code metadata} by {@code predicate} over {@code input}, see {@link BatchFrameFilter}.
     */
    FrameFilterDescriptor(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) {
        // a filter that calls its predicate's function evaluates only the rows its consumer reads
        super(BatchFilter.traits(false, false));
        this.predicate = predicate;
        this.input = input;
        this.metadata = metadata;
    }

    @Override
    BatchFrameFilter build(ExecutionScope scope, int driver) throws SqlException {
        // the filter owns the function, also when its construction fails
        return new BatchFrameFilter(metadata, BatchExpression.recordFunction(predicate, input, metadata, scope.getFunctionInstantiator(),
                scope.getExecutionContext(), null));
    }
}
