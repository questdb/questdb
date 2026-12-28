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
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.sort.PhysicalLimit;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchDistinct}.
 */
public final class PhysicalDistinct extends PhysicalOperator<BatchOperator> {
    private final IntList columns;
    private final @Nullable LimitPlan limit;
    private final RecordMetadata metadata;
    // The feeding segment whose single active driver already deduplicated rows when activeDriverCount <= 1, or null.
    private final @Nullable Handle<DriverSegment> segment;

    /**
     * The first rows of the tuples of {@code columns} in rows of {@code metadata}, as many as {@code limit} reads, or all
     * for null. {@code isInDriver}: each driver of a segment runs one.
     */
    public PhysicalDistinct(RecordMetadata metadata, IntList columns, @Nullable LimitPlan limit, boolean isInDriver) throws SqlException {
        this(metadata, columns, limit, isInDriver, null);
    }

    private PhysicalDistinct(RecordMetadata metadata, IntList columns, @Nullable LimitPlan limit, boolean isInDriver,
                               @Nullable Handle<DriverSegment> segment) throws SqlException {
        super(BatchDistinct.traits(columns, limit != null && !isInDriver));
        if (limit != null) {
            PhysicalLimit.checkBounds(limit);
        }
        this.metadata = metadata;
        this.columns = columns;
        this.limit = limit;
        this.segment = segment;
    }

    /**
     * The first of each set of equal rows of {@code metadata}, as many as {@code limit} reads, or all for null.
     */
    public static PhysicalDistinct ofRows(RecordMetadata metadata, @Nullable LimitPlan limit) throws SqlException {
        return ofRows(metadata, limit, null);
    }

    /**
     * As {@link #ofRows(RecordMetadata, LimitPlan)}, merging partial distinct results from {@code segment}; when
     * {@code segment} executes with a single active driver, this operator bypasses redundant hashing.
     */
    public static PhysicalDistinct ofRows(RecordMetadata metadata, @Nullable LimitPlan limit, @Nullable Handle<DriverSegment> segment) throws SqlException {
        final int columnCount = metadata.getColumnCount();
        final IntList columns = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columns.add(i);
        }
        return new PhysicalDistinct(metadata, columns, limit, false, segment);
    }

    @Override
    protected BatchDistinct build(ExecutionScope scope, int driver) throws SqlException {
        final GroupLimit groupLimit = limit != null
                ? new GroupLimit(PhysicalLimit.bounds(limit, limit.getChild().getOutput(), scope.getFunctionInstantiator(), scope.getExecutionContext()))
                : new GroupLimit(null);
        return new BatchDistinct(metadata, columns, groupLimit, traits(),
                segment != null ? scope.get(segment) : null, scope.getDriverMemory());
    }
}
