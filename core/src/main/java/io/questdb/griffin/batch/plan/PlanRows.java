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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.QuietCloseable;

/**
 * The rows of a described plan: those that drivers put out, to which whatever reads the rows next can add its stages, see
 * {@link DriverRows}, or those of a pipeline on one driver, see {@link Subplan}. A consumer on one driver takes either
 * as the latter, see {@link #serial}. Owns the physical nodes of the plan until a consumer takes them.
 */
public sealed interface PlanRows extends QuietCloseable permits DriverRows, Subplan {

    /**
     * Adds the stage that computes {@code values} behind the columns of the rows, unless there are none, as part of the
     * operation that reads them.
     */
    PlanRows compute(InputProjection values, ExecutionScope scope) throws SqlException;

    RecordMetadata metadata();

    /**
     * The rows for a consumer on one driver. Takes these rows, on success or failure.
     */
    Subplan serial();
}
