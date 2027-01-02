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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.scan.PhysicalTableScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.QuietCloseable;

/**
 * A scan that a join reads directly, without a pipeline: the probing scan of its drivers, of a table or of a table
 * function whose rows come in page frames, see {@link BatchPlanGenerator#drivingRows}, the copy of a block join, or the
 * table of a time-frame lookup. The join reads the frames of the scan, which its read path keeps, see
 * {@link ReadPathPolicy.Reason#JOIN_FRAMES}. Each execution builds the scan from its description, see
 * {@code BatchSegmentPlanner#scan}.
 */
public final class JoinScan implements QuietCloseable {
    private final PhysicalTableScan described;

    public JoinScan(PhysicalTableScan described) {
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
     * Shows the scan in EXPLAIN as {@code label}, see {@link PhysicalNode#show}.
     */
    public ExplainNode show(ExplainNode label) {
        return described.show(label);
    }

    @Override
    public void close() {
        described.close();
    }

    public RecordMetadata getMetadata() {
        return described.getMetadata();
    }

    /**
     * Tells the analysis of the execution of {@code scope}, if any, that {@code rows} reads the rows of the scan, each of them
     * in one driver.
     */
    void onRead(ExecutionScope scope, Object rows) {
        scope.onBuild(described, rows);
    }

    /**
     * Whether an execution tells the number of the rows without reading them, see {@link PhysicalTableScan#countsRows()}.
     */
    boolean countsRows() {
        return described.countsRows();
    }

    /**
     * Whether an execution may read Parquet files, see {@link PhysicalTableScan#isParquetRead}.
     */
    boolean isParquetRead() {
        return described.isParquetRead();
    }

    /**
     * Requests a dedicated {@code TableReader} (not sharing partitions with sibling scans of the same table)
     * so per-partition backward index warming and freezing cannot race with another scan.
     */
    public void requirePrivateReader() {
        described.setPrivateReaderRequired(true);
    }

    /**
     * The scan of the execution of {@code scope}, which the caller owns.
     */
    TableScan instantiate(ExecutionScope scope) throws SqlException {
        return described.instantiateFrames(scope);
    }
}
