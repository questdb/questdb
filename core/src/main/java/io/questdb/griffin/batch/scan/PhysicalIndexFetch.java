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

package io.questdb.griffin.batch.scan;


import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.PhysicalOperator;

/**
 * The description of a {@link BatchIndexFetch}: each execution finds, under {@code scan}, the scan of the driver segment
 * whose index read delivers its rows in key order, and builds the fetch that keeps the rows the read defers and reads
 * them back, see {@link TableScan#retainIndexRows()}.
 */
public final class PhysicalIndexFetch extends PhysicalOperator<BatchOperator> {
    private final Handle<TableScan> scan;

    public PhysicalIndexFetch(Handle<TableScan> scan) {
        super(BatchIndexFetch.TRAITS);
        this.scan = scan;
    }

    @Override
    protected BatchIndexFetch build(ExecutionScope scope, int driver) {
        return new BatchIndexFetch(scope.get(scan), scope.getDriverMemory());
    }
}
