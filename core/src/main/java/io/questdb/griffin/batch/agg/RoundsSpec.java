/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What a plan knows of a stage that a blocking kernel runs, see {@link RoundsKernel}. The drivers that produce its input
 * keep and merge the rows, and as many run the stages above, see {@link BatchPlanGenerator#driven}.
 */
public interface RoundsSpec {

    /**
     * Adds to {@code stages}, which put out the rows of {@link #getBase}, what makes them those that the kernel reads, and
     * returns their metadata.
     */
    RecordMetadata addInput(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException;

    /**
     * Adds to {@code stages}, which put out the rows of {@link #getOutput}, what makes them those of the plan, and returns
     * their metadata.
     */
    RecordMetadata addOutput(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException;

    /**
     * The rows that the stages under the plan put out.
     */
    RecordMetadata getBase();

    /**
     * What an ordered gather of the output restores.
     */
    String getOrder();

    /**
     * The rows that the kernel returns.
     */
    RecordMetadata getOutput();

    /**
     * The kernel of the execution of {@code scope} over the rows of {@code rows} (or null when run directly in a
     * single-driver pipeline), which the caller owns.
     */
    RoundsKernel newKernel(@Nullable DriverSegment rows, ExecutionScope scope) throws SqlException;
}
