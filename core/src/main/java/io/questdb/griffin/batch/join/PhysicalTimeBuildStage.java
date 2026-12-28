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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.SqlException;

/**
 * The description of the {@link TimeBuildStage} of a build, which EXPLAIN shows under the join that reads it.
 */
public final class PhysicalTimeBuildStage extends PhysicalOperator<BatchOperator> {
    private final PhysicalTimeBuild build;
    private final int columnCount;

    /**
     * The stage of {@code build}, which it takes, over rows of {@code columnCount} columns.
     */
    public PhysicalTimeBuildStage(PhysicalTimeBuild build, int columnCount) {
        super(TimeBuildStage.TRAITS);
        this.build = build;
        this.columnCount = columnCount;
        joinNext();
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        build.addTo(graph, reader);
    }

    @Override
    protected TimeBuildStage build(ExecutionScope scope, int driver) throws SqlException {
        return new TimeBuildStage((TimeBuild) build.instantiate(scope), columnCount);
    }

    @Override
    protected void freeOwned() {
        build.close();
    }
}
