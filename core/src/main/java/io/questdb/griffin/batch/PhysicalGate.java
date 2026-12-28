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

import io.questdb.std.QuietCloseable;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link Gate}: a predicate that the plan proves has one value for the execution. It reads no row,
 * so each execution builds the function of the predicate.
 */
public final class PhysicalGate extends PhysicalNode<QuietCloseable> {
    private final BoundExpression predicate;
    private final boolean waitsForWal;

    public PhysicalGate(BoundExpression predicate) throws SqlException {
        NativeExpressionLowering.checkBatchRoutes(predicate);
        this.predicate = predicate;
        this.waitsForWal = BatchOpen.canSuspend(predicate, null);
    }

    @Override
    protected Gate build(ExecutionScope scope, int driver) throws SqlException {
        final Function function = scope.getFunctionInstantiator().instantiateBatchExpression(predicate, new OutputSchema(), null,
                scope.getExecutionContext(), waitsForWal ? new ObjList<>() : null);
        try {
            return new Gate(function, waitsForWal);
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    /**
     * Instantiates the gate in {@code scope} and adds it to {@code spec} behind join step {@code step}.
     */
    public void addTo(ExecutionScope scope, SegmentSpec spec, int step) throws SqlException {
        spec.addGate((Gate) instantiate(scope), step);
    }

    /**
     * Whether the predicate can wait for WAL progress, so that the gate does not evaluate it as it opens.
     */
    public boolean waitsForWal() {
        return waitsForWal;
    }
}
