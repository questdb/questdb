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

/**
 * The description of the {@link HandOut} of each driver that hands its rows to the readers of a shared result, which
 * share the {@link HandedOutRows} of their execution. EXPLAIN shows it as part of the shared result.
 */
public final class PhysicalHandOut extends PhysicalOperator<BatchOperator> {
    private final int columnCount;
    private final Handle<HandedOutRows> handle = new Handle<>("handed out rows");

    /**
     * The stage over rows of {@code columnCount} columns.
     */
    public PhysicalHandOut(int columnCount) {
        super(HandOut.TRAITS);
        this.columnCount = columnCount;
        joinNext();
    }

    @Override
    protected HandOut build(ExecutionScope scope, int driver) {
        return new HandOut(scope.get(handle), driver, columnCount);
    }

    @Override
    public void buildShared(ExecutionScope scope, SegmentSpec spec, int stage) {
        scope.put(handle, new HandedOutRows());
    }

    /**
     * The handle under which the execution finds the rows, once it built the segment of their drivers.
     */
    public Handle<HandedOutRows> getHandle() {
        return handle;
    }
}
