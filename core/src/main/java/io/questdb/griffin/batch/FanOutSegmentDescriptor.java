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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a driver segment whose drivers are the lanes of a fan-out over the batches of a serial stage,
 * see {@link FanOutInput}: the lanes of a set operation, and the drivers of parallel projections. Each execution builds
 * the serial stage and as many lanes as it runs drivers. The descriptor owns its descriptors.
 */
final class FanOutSegmentDescriptor extends SourceDescriptor<DriverSegment> {
    private final CairoConfiguration configuration;
    private final BatchDelivery delivery;
    // the serial stage behind the fan-out, which owns its input
    private final SourceDescriptor<?> fanIn;
    private final RecordMetadata fanInMetadata;
    private final boolean isLocal;
    private final RecordMetadata metadata;
    private final int @Nullable [] readColumns;
    private final ObjList<OperatorDescriptor<?>> stages;
    // what the stages of a lane declare together
    private final ChainTraits traits;

    /**
     * The segment whose lanes read the batches of {@code fanIn}, rows of {@code fanInMetadata}, of which they read the
     * columns {@code readColumns}, or all when null, and run {@code stages}, whose output, rows of {@code metadata},
     * takes {@code delivery}, or the local sinks of the lanes' last stages with {@code isLocal}. Takes the descriptors.
     */
    FanOutSegmentDescriptor(CairoConfiguration configuration, SourceDescriptor<?> fanIn, RecordMetadata fanInMetadata, int @Nullable [] readColumns,
                            ObjList<OperatorDescriptor<?>> stages, RecordMetadata metadata, BatchDelivery delivery, boolean isLocal) {
        this.configuration = configuration;
        this.fanIn = fanIn;
        this.fanInMetadata = fanInMetadata;
        this.readColumns = readColumns;
        this.stages = stages;
        this.metadata = metadata;
        this.delivery = delivery;
        this.isLocal = isLocal;
        this.traits = ChainTraits.ofDescribed(stages);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, stages), fanIn));
    }

    /**
     * The segment of the execution of {@code scope}, which the caller owns.
     */
    @Override
    DriverSegment build(ExecutionScope scope, int driver) throws SqlException {
        final BatchSource input = fanIn.instantiate(scope);
        try {
            final ObjList<ObjList<BatchOperator>> lanes = SegmentDescriptor.instantiateDrivers(scope, stages, scope.getDriverCount());
            try {
                return new DriverSegment(configuration, new FanOutInput(input, fanInMetadata, readColumns), metadata, lanes, traits, delivery, isLocal,
                        new SegmentSpec());
            } catch (Throwable th) {
                BatchRuntime.freeDriverOperators(lanes, th);
                throw th;
            }
        } catch (Throwable th) {
            Misc.free(input, th);
            throw th;
        }
    }
}
