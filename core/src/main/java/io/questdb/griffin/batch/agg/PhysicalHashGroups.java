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

import io.questdb.std.QuietCloseable;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.join.JoinBuild;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;

/**
 * The description of the {@link HashGroups} of a GROUP BY, which EXPLAIN shows where the drivers of a segment find them.
 */
public final class PhysicalHashGroups extends PhysicalNode<QuietCloseable> {
    private final GroupSpec spec;

    public PhysicalHashGroups(GroupSpec spec) {
        this.spec = spec;
    }

    @Override
    protected HashGroups build(ExecutionScope scope, int driver) throws SqlException {
        final BuildRowNumbers numbers = spec.getNumbers();
        final ObjList<JoinBuild> builds = new ObjList<>();
        for (int i = 0, n = numbers != null ? numbers.getBuilds().size() : 0; i < n; i++) {
            if (numbers.getBuilds().getQuick(i).hasKeys()) {
                builds.add(scope.get(numbers.getBuilds().getQuick(i).getHandle()));
            }
        }
        return new HashGroups(spec, spec.bind(scope), builds, scope.getMemory());
    }

    /**
     * What EXPLAIN shows of the drivers that find the groups of their rows, over {@code rows}, the top of their segment.
     */
    ExplainNode explainInDrivers(ExplainNode rows) {
        rows.joinSegment();
        return explainOver(rows, null).startSegment();
    }

    public GroupSpec getSpec() {
        return spec;
    }
}
