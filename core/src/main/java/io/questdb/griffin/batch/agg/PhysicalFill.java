/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.SqlException;

/**
 * The description of a {@link BatchFill}, the fill of {@code spec} without a key.
 */
public final class PhysicalFill extends PhysicalOperator<BatchOperator> {
    private final FillSpec spec;

    public PhysicalFill(FillSpec spec) {
        super(BatchFill.TRAITS);
        this.spec = spec;
    }

    @Override
    protected BatchFill build(ExecutionScope scope, int driver) throws SqlException {
        final ExecutionMemory memory = scope.getDriverMemory();
        return new BatchFill(spec.newFill(scope, memory), memory);
    }
}
