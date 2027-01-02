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

import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What EXPLAIN samples the adaptive indexes of a plan on: the objects of an execution that the handles of the plan's
 * explain tree name, the scans that read the indexes and the executions of the sub-queries whose trees sample their own,
 * see {@link ExplainNode#sampleIndexes}.
 */
public final class ExplainSampling {
    private final ObjList<Handle<TableScan>> adaptiveHandles;
    private final ObjList<TableScan> adaptiveScans;
    private final ObjList<BatchExecution> subqueryExecutions;
    private final ObjList<Handle<BatchExecution>> subqueryHandles;

    /**
     * Pairs the plan's registered adaptive scans and sub-queries with their instances in this execution.
     * A sub-query is included only if the execution built a copy.
     */
    public ExplainSampling(ObjList<Handle<TableScan>> adaptiveHandles, ObjList<TableScan> adaptiveScans,
                           ObjList<Handle<BatchExecution>> subqueryHandles, ObjList<BatchExecution> subqueryExecutions) {
        assert adaptiveHandles.size() == adaptiveScans.size() && subqueryHandles.size() == subqueryExecutions.size();
        this.adaptiveHandles = adaptiveHandles;
        this.adaptiveScans = adaptiveScans;
        this.subqueryHandles = subqueryHandles;
        this.subqueryExecutions = subqueryExecutions;
    }

    /**
     * The scan of the execution that {@code scan} names, whose index read EXPLAIN samples.
     */
    public TableScan getAdaptiveScan(Handle<TableScan> scan) {
        return adaptiveScans.getQuick(adaptiveHandles.indexOf(scan));
    }

    /**
     * What EXPLAIN samples the adaptive indexes of the sub-query whose plan {@code subquery} names on, or null for a
     * sub-query whose explain tree samples none or that the execution reads no copy of.
     */
    public @Nullable ExplainSampling getSampledSubquery(Handle<BatchExecution> subquery) {
        final int index = subqueryHandles.indexOf(subquery);
        return index < 0 ? null : subqueryExecutions.getQuick(index).getExplainSampling();
    }
}
