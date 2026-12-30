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

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.griffin.IntervalModelTemplate;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of an {@link IndexKeysInput}: the scan whose posting index lists the distinct keys, the facts of its
 * table that planning read, and the template of its runtime intervals. Each execution builds the frames of the scan,
 * over intervals of its own where runtime values bound them, and adds them to its table scans.
 */
public final class PhysicalIndexKeysInput extends PhysicalSegmentInput {
    private final IntList columnIndexes;
    // the template of the runtime intervals of the scan, or null for a scan without them
    private final @Nullable IntervalModelTemplate intervals;
    private final int keyColumnIndex;
    private final int partitionBy;
    private final ScanPlan scan;
    private final TableDescriptor table;

    /**
     * The distinct keys of the posting index of table column {@code keyColumnIndex}, which {@code scan} reads with the
     * columns {@code columnIndexes} of the table {@code table} describes, partitioned by {@code partitionBy}.
     * {@code intervals}: see {@link PhysicalScan#frames}.
     */
    public PhysicalIndexKeysInput(ScanPlan scan, TableDescriptor table, int partitionBy, @Nullable IntervalModelTemplate intervals, int keyColumnIndex,
                                  IntList columnIndexes) {
        this.scan = scan;
        this.table = table;
        this.partitionBy = partitionBy;
        this.intervals = intervals;
        this.keyColumnIndex = keyColumnIndex;
        this.columnIndexes = columnIndexes;
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final PartitionFrameCursorFactory frames = PhysicalScan.frames(scope, scan, table, partitionBy, intervals);
        try {
            scope.addTableScan((AbstractPartitionFrameCursorFactory) frames);
            return new IndexKeysInput(frames, keyColumnIndex, new IntList(columnIndexes));
        } catch (Throwable th) {
            Misc.free(frames, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        return explainOver(null, null);
    }
}
