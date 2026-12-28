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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.PhysicalFanOutInput;
import io.questdb.griffin.batch.PhysicalGuardedInput;
import io.questdb.griffin.batch.PhysicalUnionInput;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.agg.PhysicalHashGroupsInput;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What a plan describes of the input of a driver segment, see {@link SegmentInput}: the scan of a table, see
 * {@link PhysicalScanInput}, the batches of a serial stage, see {@link PhysicalFanOutInput}, the groups of an
 * aggregation, see {@link PhysicalHashGroupsInput}, rows that several consumers read, see {@link PhysicalSharedResult},
 * the rows of a UNION ALL, see {@link PhysicalUnionInput}, or the read that a guard chooses, see
 * {@link PhysicalGuardedInput}.
 */
public abstract class PhysicalSegmentInput extends PhysicalNode<SegmentInput> {
    /**
     * Adds the pipelines that compute the input to {@code graph}, where the drivers of pipeline {@code reader} read it:
     * none unless a subclass overrides it. {@code isCollected}: these read nothing else and keep the rows that their
     * stages put out, but no batch of the input.
     */
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
    }

    /**
     * Whether an execution tells the number of the rows without reading them.
     */
    public boolean countsRows() {
        return false;
    }

    /**
     * What EXPLAIN shows of the input: its labels over the tree of what produces it.
     */
    public abstract ExplainNode explain();

    /**
     * Has every execution cut the rows into the same morsels, whatever its drivers, so that a consumer that combines a
     * state per morsel in the scan order gives the same result for every number of drivers, see
     * {@link GroupSpec#isMorselOrdered}; false for an input that cannot.
     */
    public boolean fixMorsels() {
        return false;
    }

    /**
     * Tells the input the stages that the drivers of its segment run over its rows, once the plan describes them all.
     */
    public void feed(ObjList<PhysicalOperator<?>> stages) {
    }

    /**
     * Keeps the scans of the input, if any, on the mapped frames of their tables, which {@code reason} requires.
     */
    public void requireFrames(ReadPathPolicy.Reason reason) {
    }

    /**
     * As {@link PhysicalSource#rowIdScan()}, for the rows of the input.
     */
    public @Nullable PhysicalScanInput rowIdScan() {
        return null;
    }
}
