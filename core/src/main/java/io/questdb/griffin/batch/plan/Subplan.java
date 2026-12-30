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
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a lowered plan on one driver: its physical pipeline, which owns everything the pipeline runs and shows it in EXPLAIN,
 * see {@link PhysicalPipeline#explain}, and the metadata of its output. {@code localBuild} is the driver segment of
 * the pipeline whose drivers feed the local sinks of the join build that reads the plan, see {@link #ofBuild}, or null.
 */
public record Subplan(PhysicalPipeline pipeline, RecordMetadata metadata,
                      @Nullable PhysicalSegment localBuild) implements PlanRows {

    Subplan(PhysicalPipeline pipeline, RecordMetadata metadata) {
        this(pipeline, metadata, null);
    }

    /**
     * The rows as the build of a join reads them: the drivers that put them out collect them into the build, unless one
     * driver over a serial stage does, which the build reads as it reads a serial stage. Takes {@code rows}, on success or
     * failure.
     */
    static Subplan ofBuild(PlanRows rows) {
        if (!(rows instanceof DriverRows driven) || driven.isSerial() || driven.getDrivers() == 1 && !driven.isShared()) {
            return rows.serial();
        }
        final RecordMetadata metadata = driven.metadata();
        final PhysicalSegment segment = driven.collect();
        return new Subplan(PhysicalPipeline.of(segment, new ObjList<>()), metadata, segment);
    }

    @Override
    public void close() {
        Misc.free(pipeline);
    }

    @Override
    public Subplan compute(InputProjection values, ExecutionScope scope) throws SqlException {
        final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
        values.addTo(stages, scope);
        return new Subplan(PhysicalPipeline.of(pipeline, stages), values.getMetadata(), localBuild);
    }

    @Override
    public Subplan serial() {
        return this;
    }
}
