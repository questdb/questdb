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

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegment;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the rows of an ORDER BY that the drivers of the segment above it read, see {@link SortedInput}:
 * the segment whose drivers collect and order them. EXPLAIN shows the drivers' part of the sort, a partial one, as the
 * last operation of that segment, and the sort over it, or the sort alone where one driver does all of it. Owns the segment.
 */
public final class PhysicalSortedInput extends PhysicalSegmentInput {
    private final InputOrder inputOrder;
    private final IntList keys;
    private final @Nullable LimitPlan limit;
    private final RecordMetadata metadata;
    private final @Nullable ExplainNode partialNode;
    private final PhysicalSegment segment;
    private final TieOrder ties;

    /**
     * {@code keys}, {@code limit}, {@code inputOrder} and {@code ties}: see {@link SortedRows#of}, for rows of
     * {@code metadata} that {@code segment} puts out. {@code partialNode}: what EXPLAIN shows of the drivers' part of the
     * sort, or null for one driver. Takes {@code segment}.
     */
    public PhysicalSortedInput(PhysicalSegment segment, RecordMetadata metadata, IntList keys, @Nullable LimitPlan limit,
                               InputOrder inputOrder, TieOrder ties, @Nullable ExplainNode partialNode) throws SqlException {
        if (limit != null) {
            try {
                PhysicalLimit.checkBounds(limit);
            } catch (Throwable th) {
                Misc.free(segment, th);
                throw th;
            }
        }
        this.segment = segment;
        this.metadata = metadata;
        this.keys = keys;
        this.limit = limit;
        this.inputOrder = inputOrder;
        this.ties = ties;
        this.partialNode = partialNode;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        segment.addTo(graph, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment collecting = segment.instantiate(scope);
        SortedRows rows = null;
        try {
            rows = SortedRows.of(scope, metadata, keys, limit, inputOrder, ties, collecting, scope.getDriverCount());
            // what the drivers do with the rows they push counts for the partial sort, the step that the segment shows as
            scope.onBuild(segment, rows);
            return new SortedInput(collecting, rows, metadata.getColumnCount());
        } catch (Throwable th) {
            Misc.free(rows, th);
            Misc.free(collecting, th);
            throw th;
        }
    }

    @Override
    public boolean countsRows() {
        return limit == null && segment.countsRows();
    }

    @Override
    public ExplainNode explain() {
        final ExplainNode collected = segment.explain();
        if (partialNode == null) {
            final ExplainNode sorted = explainOver(collected, null);
            segment.workFor(sorted);
            return sorted;
        }
        collected.joinSegment();
        return explainOver(segment.showAs(partialNode.copyLabel().child(collected).startSegment()), null);
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(null, segment));
    }

    /**
     * How the rows come by the first key: in its order, in the reverse of it, or in none that the plan proves.
     */
    public enum InputOrder {
        NONE, REVERSED, SORTED
    }

    /**
     * The order of rows with equal keys: that of the ids that their source gave them, or of their places in the input
     * without {@code hasRowIds}. The bits of {@code mask} order these the other way round. {@code isMirrored}: the input
     * comes in the reverse of the order of the sort, rows with equal keys too.
     */
    public record TieOrder(boolean hasRowIds, long mask, boolean isMirrored) {
        public static final TieOrder INPUT = new TieOrder(false, 0, false);
        public static final TieOrder MIRRORED = new TieOrder(false, -1, true);

        /**
         * The order of the ids of {@link TableScan.RowIds#FRAME}, or its reverse with {@code isReversed}. {@code isFlipped}:
         * a backward scan counted the frames, and the order is that of the table.
         */
        public static TieOrder ofIds(boolean isFlipped, boolean isReversed) {
            return new TieOrder(true, (isFlipped ? TableScan.FLIPPED_FRAMES : 0) ^ (isReversed ? -1 : 0), false);
        }

        /**
         * The order of the input, or its reverse with {@code isReversed}.
         */
        public static TieOrder ofInput(boolean isReversed) {
            return isReversed ? new TieOrder(false, -1, false) : INPUT;
        }
    }
}
