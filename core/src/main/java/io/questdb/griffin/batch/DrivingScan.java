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
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * The scan whose drivers run the probes of a join's first step, see {@link BatchSegmentPlanner#drivingScan}: the
 * frames the drivers read, the stages they run over each batch first, the filters and projections of the join's first
 * input, and the rows those stages put out, which the steps probe with. The scan and the stages carry what EXPLAIN shows
 * of them.
 *
 * @param scan         the scan of the frames
 * @param stages       the stages over the scan's batches, first to last
 * @param metadata     the rows of the last stage, or of the scan without stages
 * @param isEvaluating whether a stage evaluates an expression
 */
record DrivingScan(JoinScan scan, ObjList<OperatorDescriptor<?>> stages, RecordMetadata metadata, boolean isEvaluating) implements QuietCloseable {
    @Override
    public void close() {
        Misc.freeObjList(stages);
        Misc.free(scan);
    }
}
