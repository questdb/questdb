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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What EXPLAIN samples the adaptive indexes of a plan on: the explain tree of the generation that built an execution,
 * and the objects of that execution the tree's handles name, the scans that read the indexes and the executions of the
 * sub-queries whose trees sample their own, see {@link ExplainNode#sampleIndexes}.
 */
final class ExplainSampling {
    private final ObjList<Handle<TableScan>> adaptiveHandles;
    private final ObjList<TableScan> adaptiveScans;
    private final ExplainNode explainRoot;
    private final ObjList<BatchExecution> subqueryExecutions;
    private final ObjList<Handle<BatchExecution>> subqueryHandles;

    /**
     * Pairs the plan's registered adaptive scans and sub-queries with their instances in this execution.
     * A sub-query is included only if the execution built a copy.
     */
    ExplainSampling(ExplainNode explainRoot, ObjList<Handle<TableScan>> adaptiveHandles, ObjList<TableScan> adaptiveScans,
                    ObjList<Handle<BatchExecution>> subqueryHandles, ObjList<BatchExecution> subqueryExecutions) {
        assert adaptiveHandles.size() == adaptiveScans.size() && subqueryHandles.size() == subqueryExecutions.size();
        this.explainRoot = explainRoot;
        this.adaptiveHandles = adaptiveHandles;
        this.adaptiveScans = adaptiveScans;
        this.subqueryHandles = subqueryHandles;
        this.subqueryExecutions = subqueryExecutions;
    }

    /**
     * The scan of the execution that {@code scan} names, whose index read EXPLAIN samples.
     */
    TableScan getAdaptiveScan(Handle<TableScan> scan) {
        return adaptiveScans.getQuick(adaptiveHandles.indexOf(scan));
    }

    /**
     * What EXPLAIN samples the adaptive indexes of the sub-query whose plan {@code subquery} names on, or null for a
     * sub-query whose explain tree samples none or that the execution reads no copy of.
     */
    @Nullable ExplainSampling getSampledSubquery(Handle<BatchExecution> subquery) {
        final int index = subqueryHandles.indexOf(subquery);
        return index < 0 ? null : subqueryExecutions.getQuick(index).getExplainSampling();
    }

    /**
     * The explain tree with the selectivity its adaptive indexes sample on the execution's scans, see
     * {@link ExplainNode#sampleIndexes}. The caller releases the snapshots the sampling takes, see
     * {@link BatchExecution#releaseSnapshots}.
     */
    ExplainNode sampleIndexes(SqlExecutionContext context) throws SqlException {
        return explainRoot.sampleIndexes(context, this);
    }
}
