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

/**
 * The filter of a volatile predicate over the whole frames of a scan, in legacy's order of evaluation: it calls the
 * legacy function of the predicate row by row, never a kernel or a compiled filter, which evaluate an operand for all
 * the rows of a batch before the next operand, so the predicate draws its random values in the order legacy's function
 * draws them, and emits each frame immediately as completion-tracked {@code PageFrameSequence} does.
 */
final class BatchFrameFilter extends BatchFilter {

    BatchFrameFilter(RecordMetadata metadata, Function predicate) {
        super(predicate, metadata, false);
    }
}
