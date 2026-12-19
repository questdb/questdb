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

import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * The description of the {@link BatchHashBuilds} of a driver segment: its builds, by handle, in build order, the last
 * join step first, as a serial execution builds them, and the progress, by handle, that the builds signal as they
 * collect their first rows. Each execution prepares the builds it instantiated in that order.
 */
final class HashBuildsDescriptor {
    private final ObjList<Handle<HashBuild>> builds;
    private final Handle<AsyncQueryProgressState> progress;
    // the join step of each build
    private final IntList steps;

    /**
     * {@code builds} and their {@code steps} in build order, which signal {@code progress}.
     */
    HashBuildsDescriptor(ObjList<Handle<HashBuild>> builds, IntList steps, Handle<AsyncQueryProgressState> progress) {
        assert builds.size() == steps.size() && builds.size() > 0;
        this.builds = builds;
        this.steps = steps;
        this.progress = progress;
    }

    /**
     * The join step of each build, in build order.
     */
    IntList getSteps() {
        return steps;
    }

    /**
     * The preparation of the builds of the execution of {@code scope}, which instantiated each.
     */
    BatchHashBuilds instantiate(ExecutionScope scope) throws SqlException {
        final ObjList<HashBuild> hashBuilds = new ObjList<>(builds.size());
        for (int i = 0, n = builds.size(); i < n; i++) {
            hashBuilds.add(scope.get(builds.getQuick(i)));
        }
        return new BatchHashBuilds(hashBuilds, scope.shared(progress, AsyncQueryProgressState::new));
    }
}
