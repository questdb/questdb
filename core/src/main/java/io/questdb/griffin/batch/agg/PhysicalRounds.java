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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a single-driver {@link BatchRounds} operator inside a {@link BatchPipeline}.
 */
public final class PhysicalRounds extends PhysicalOperator<BatchOperator> {
    private final @Nullable Handle<DriverSegment> segment;
    private final RoundsSpec spec;

    public PhysicalRounds(RoundsSpec spec, @Nullable Handle<DriverSegment> segment) {
        super(BatchRounds.TRAITS);
        this.spec = spec;
        this.segment = segment;
    }

    @Override
    protected BatchRounds build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment rows = segment != null ? scope.get(segment) : null;
        final RoundsKernel kernel = spec.newKernel(rows, scope);
        try {
            return new BatchRounds(kernel, rows);
        } catch (Throwable th) {
            Misc.free(kernel, th);
            throw th;
        }
    }
}
