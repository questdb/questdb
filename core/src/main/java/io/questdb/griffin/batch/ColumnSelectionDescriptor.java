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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchProjection} that selects input columns and computes none: the input column of each
 * output column, the output metadata, and the projection's traits, which the build of the plan's first execution
 * found out as the plan was described.
 */
final class ColumnSelectionDescriptor extends OperatorDescriptor<BatchProjection> {
    private final IntList inputIndexes;
    private final RecordMetadata metadata;

    ColumnSelectionDescriptor(RecordMetadata metadata, IntList inputIndexes) {
        super(null);
        this.metadata = metadata;
        this.inputIndexes = inputIndexes;
    }

    @Override
    BatchProjection build(ExecutionScope scope, int driver) {
        return new BatchProjection(metadata, new IntList(inputIndexes));
    }
}
