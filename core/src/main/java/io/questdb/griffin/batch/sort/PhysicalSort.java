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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchSort}, the ORDER BY of one driver. It owns the projection that the sort computes over
 * the sorted rows. Over a segment whose scan retains its rows, the sort of the execution keeps them by locator.
 */
public final class PhysicalSort extends PhysicalOperator<BatchOperator> {
    private final PhysicalSortedInput.InputOrder inputOrder;
    private final IntList keys;
    private final @Nullable LimitPlan limit;
    private final RecordMetadata metadata;
    private final @Nullable PhysicalOperator<?> payload;
    private final @Nullable RecordMetadata payloadMetadata;
    // the segment that puts the sort's rows out, whose scan's rows it keeps by locator where the scan retains them, or null
    private final @Nullable Handle<DriverSegment> scan;
    private final PhysicalSortedInput.TieOrder ties;

    /**
     * The full sort of rows of {@code metadata} by {@code keys}, which applies no LIMIT: the sort under a FILL of buckets
     * that no SAMPLE BY computed, and of the right branch of a merge.
     */
    public PhysicalSort(RecordMetadata metadata, IntList keys) {
        super(BatchTraits.BLOCKING);
        this.metadata = metadata;
        this.keys = keys;
        this.limit = null;
        this.inputOrder = PhysicalSortedInput.InputOrder.NONE;
        this.ties = PhysicalSortedInput.TieOrder.INPUT;
        this.scan = null;
        this.payload = null;
        this.payloadMetadata = null;
    }

    /**
     * {@code keys}, {@code limit}, {@code inputOrder} and {@code ties}: see {@link SortedRows#of}. {@code scan}: the driver
     * segment that the sort is the first stage over, or null. {@code payload}: the projection over the sorted rows, whose
     * columns {@code payloadMetadata} describes, or null. Takes the payload.
     */
    public PhysicalSort(RecordMetadata metadata, IntList keys, @Nullable LimitPlan limit, PhysicalSortedInput.InputOrder inputOrder, PhysicalSortedInput.TieOrder ties,
                        @Nullable Handle<DriverSegment> scan, @Nullable PhysicalOperator<?> payload, @Nullable RecordMetadata payloadMetadata) throws SqlException {
        super(limit != null ? BatchSort.LIMITED_TRAITS : BatchTraits.BLOCKING);
        assert (payload == null) == (payloadMetadata == null);
        if (limit != null) {
            PhysicalLimit.checkBounds(limit);
        }
        this.metadata = metadata;
        this.keys = keys;
        this.limit = limit;
        this.inputOrder = inputOrder;
        this.ties = ties;
        this.scan = scan;
        this.payload = payload;
        this.payloadMetadata = payloadMetadata;
    }

    @Override
    protected BatchSort build(ExecutionScope scope, int driver) throws SqlException {
        final BatchOperator projection = payload != null ? payload.instantiate(scope, driver) : null;
        SortedRows rows = null;
        try {
            rows = SortedRows.of(scope, metadata, keys, limit, inputOrder, ties, scan != null ? scope.get(scan) : null, 1);
            return new BatchSort(rows, metadata.getColumnCount(), projection, payloadMetadata);
        } catch (Throwable th) {
            Misc.free(rows, th);
            Misc.free(projection, th);
            throw th;
        }
    }

    @Override
    protected void freeOwned() {
        Misc.free(payload);
    }

    @Override
    public boolean keepsBatches() {
        return true;
    }
}
