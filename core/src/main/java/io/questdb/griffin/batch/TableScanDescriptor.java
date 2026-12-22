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

/**
 * The description of the scan that a driver segment reads, from which each execution builds a scan of its own: the
 * scan of a table, see {@link ScanDescriptor}, or of a table function whose rows come in page frames, see
 * {@link ProviderScanDescriptor}. The facts are those of every scan the descriptor builds, which reads the table as its
 * read path chooses, see {@link ReadPathPolicy}.
 */
abstract class TableScanDescriptor extends Described<MorselScan> {
    private final ReadPathPolicy.ReadPath readPath;
    // the scans split a partition into frames as for one driver, see #fixFrames
    private boolean isFrameSplitFixed;

    TableScanDescriptor(ReadPathPolicy.ReadPath readPath) {
        this.readPath = readPath;
    }

    /**
     * Builds the scan of the execution of {@code scope} in the path of the read path, of which it first tells the
     * observer of the test hooks, see {@link BatchTestHooks.CompileObserver#onScanBuild}.
     */
    @Override
    final MorselScan build(ExecutionScope scope, int driver) throws SqlException {
        final BatchTestHooks.CompileObserver observer = scope.getExecutionContext().getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onScanBuild(readPath.getPath(), readPath.getReason());
        }
        return buildScan(scope);
    }

    /**
     * The scan of the execution of {@code scope}, which the caller owns, in the path of the read path.
     */
    abstract MorselScan buildScan(ExecutionScope scope) throws SqlException;

    /**
     * What EXPLAIN shows of the scan: its label, see {@link #show}, with how the drivers of the segment that reads the
     * scan read it, see {@link ReadPathPolicy.ReadPath#explain}.
     */
    final ExplainNode explain() {
        final ExplainNode node = explainOver(null, null);
        readPath.explain(node);
        return node;
    }

    /**
     * Makes the scans the descriptor builds split each partition into frames as for one driver, whatever the drivers
     * of an execution, so that their morsels do not depend on the drivers: a consumer that combines a state per morsel
     * in the scan order then gives the same result for every number of drivers, see {@link BatchPartialAggregate}. The
     * frames of a table function come from its provider. The plan fixes them before it builds any scan.
     */
    final void fixFrames() {
        checkDescribing();
        isFrameSplitFixed = true;
    }

    abstract RecordMetadata getMetadata();

    /**
     * The scan of the execution of {@code scope}, which the caller owns, for a consumer that reads its frames, whose read
     * path keeps it on them, see {@link ReadPathPolicy.Reason#JOIN_FRAMES}.
     */
    final TableScan instantiateFrames(ExecutionScope scope) throws SqlException {
        assert !readPath.isExplicit() : "a consumer reads the frames of a scan of explicit reads";
        return instantiate(scope).getFrameScan();
    }

    /**
     * How the scans the descriptor builds read the table, which the stages over them and the consumer of the plan
     * settle as the plan is described.
     */
    final ReadPathPolicy.ReadPath getReadPath() {
        return readPath;
    }

    /**
     * Whether the scans split a partition into frames as for one driver, see {@link #fixFrames}.
     */
    final boolean isFrameSplitFixed() {
        return isFrameSplitFixed;
    }

    /**
     * See {@link TableScan#isIndexed()}.
     */
    abstract boolean isIndexed();

    /**
     * See {@link TableScan#isRowBackward()}.
     */
    abstract boolean isRowBackward();

    /**
     * See {@link TableScan#isUpdate()}.
     */
    abstract boolean isUpdate();

    /**
     * See {@link TableScan#supportsFilteredRewind()}.
     */
    abstract boolean supportsFilteredRewind();
}
