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

import io.questdb.std.ObjList;

/**
 * The builds of an execution whose rows a GROUP BY reads by their numbers, when it groups by those of the first one, see
 * {@link BuildRowNumbers}. That takes numbers for the rows of all: where one build has two rows of a key, the join returns
 * the columns of every one.
 */
final class NumberedBuilds {
    private final ObjList<JoinBuild> builds = new ObjList<>();

    void add(JoinBuild build) {
        builds.add(build);
    }

    /**
     * Decides whether the join returns numbers, which is the same whoever asks first. Each driver that probes one of the
     * builds calls it before. A driver that owns the builds completes them all.
     */
    void settle() {
        boolean isNumbered = true;
        for (int i = 0, n = builds.size(); i < n; i++) {
            final JoinBuild build = builds.getQuick(i);
            build.complete();
            isNumbered &= build.hasNumberedKeys();
        }
        for (int i = 0, n = isNumbered ? 0 : builds.size(); i < n; i++) {
            builds.getQuick(i).dropRowNumbers();
        }
    }
}
