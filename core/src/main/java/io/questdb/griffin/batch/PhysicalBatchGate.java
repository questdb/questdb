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

import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of a {@link BatchGate}. Owns the description of its gate.
 */
public final class PhysicalBatchGate extends PhysicalOperator<BatchOperator> {
    private final int columnCount;
    private final PhysicalGate gate;

    public PhysicalBatchGate(PhysicalGate gate, int columnCount) {
        super(BatchGate.sharedTraits());
        this.gate = gate;
        this.columnCount = columnCount;
    }

    @Override
    protected BatchGate build(ExecutionScope scope, int driver) throws SqlException {
        final Gate instance = (Gate) gate.newInstance(scope, driver);
        try {
            return new BatchGate(instance, columnCount);
        } catch (Throwable th) {
            Misc.free(instance, th);
            throw th;
        }
    }

    @Override
    protected void freeOwned() {
        Misc.free(gate);
    }
}
