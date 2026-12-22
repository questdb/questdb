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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchFrameAsof}, the lookup of an ASOF or LT join step in the time frames of its table,
 * which the lookups of the step's drivers share by handle: each execution builds the filter of the table's rows and
 * the keys of each driver's lookup, and the frames, from the table's scan, for the first lookup it builds, see
 * {@link ExecutionScope#shared}; the lookups own the frames, see {@link FrameTable}.
 */
final class FrameLookupDescriptor extends OperatorDescriptor<BatchFrameAsof> {
    private final CairoConfiguration configuration;
    private final @Nullable BoundExpression filter;
    private final @Nullable OutputSchema filterInput;
    private final Handle<FrameTable> frames = new Handle<>("time frames of a lookup table");
    private final boolean isLt;
    private final @Nullable JoinKeys keys;
    private final RecordMetadata masterMetadata;
    private final JoinScan table;
    private final long tolerance;

    /**
     * The lookup of the match of each row of {@code masterMetadata} by {@code keys}, or by time alone when null, within
     * {@code tolerance}, in the frames of the scan {@code table}, among its rows {@code filter} selects over rows of
     * {@code filterInput}, or every row when null. Takes {@code table}.
     */
    FrameLookupDescriptor(CairoConfiguration configuration, RecordMetadata masterMetadata, JoinScan table, boolean isLt, long tolerance,
                          @Nullable BoundExpression filter, @Nullable OutputSchema filterInput, @Nullable JoinKeys keys) {
        super(BatchFrameAsof.TRAITS);
        this.configuration = configuration;
        this.masterMetadata = masterMetadata;
        this.table = table;
        this.isLt = isLt;
        this.tolerance = tolerance;
        this.filter = filter;
        this.filterInput = filterInput;
        this.keys = keys;
    }

    /**
     * What EXPLAIN shows of the lookup: its labels over {@code input}, then the scan of the table it looks up.
     */
    @Override
    ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, table.explain(), workers);
    }

    @Override
    public void close() {
        Misc.free(table);
    }

    @Override
    BatchFrameAsof build(ExecutionScope scope, int driver) throws SqlException {
        final Function slaveFilter = filter != null ? BatchExpression.recordFunction(filter, filterInput, table.getMetadata(), scope.getFunctionInstantiator(),
                scope.getExecutionContext(), null) : null;
        final FrameTable shared;
        try {
            shared = scope.shared(frames, () -> new FrameTable(table.instantiate(scope)));
        } catch (Throwable th) {
            Misc.free(slaveFilter, th);
            throw th;
        }
        // the lookup takes the filter and the frames, which it frees when it fails to build
        return new BatchFrameAsof(configuration, masterMetadata, shared, isLt, tolerance, slaveFilter, keys != null ? keys.getLayout() : null,
                JoinKeys.newMasterSink(keys), JoinKeys.newSlaveSink(keys));
    }
}
