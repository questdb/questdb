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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.QuietCloseable;

/**
 * A scan that a join reads directly, without a pipeline: the probing scan of its drivers, of a table or of a table
 * function whose rows come in page frames, see {@link BatchSegmentPlanner#drivingScan}, the copy of a block join, or the
 * table of a time-frame lookup. The join reads the frames of the scan, which its read path keeps, see
 * {@link ReadPathPolicy.Reason#JOIN_FRAMES}. Each execution builds the scan from its description, see
 * {@link BatchSegmentPlanner#scan}.
 */
final class JoinScan implements QuietCloseable {
    private final TableScanDescriptor described;

    JoinScan(TableScanDescriptor described) {
        this.described = described;
        described.getReadPath().require(ReadPathPolicy.Reason.JOIN_FRAMES);
    }

    /**
     * What EXPLAIN shows of the scan, see {@link #show}.
     */
    ExplainNode explain() {
        return described.explain();
    }

    /**
     * Shows the scan in EXPLAIN as {@code label}, see {@link Described#show}.
     */
    ExplainNode show(ExplainNode label) {
        return described.show(label);
    }

    @Override
    public void close() {
        described.close();
    }

    RecordMetadata getMetadata() {
        return described.getMetadata();
    }

    /**
     * The scan of the execution of {@code scope}, which the caller owns.
     */
    TableScan instantiate(ExecutionScope scope) throws SqlException {
        return described.instantiateFrames(scope);
    }
}
