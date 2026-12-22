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
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchHashProbe} of a hash join step: the build it reads, by handle, the expressions it
 * evaluates on its pairs and on its rows' keys, and the sink classes of the keys. Each execution builds the kernels of
 * each driver's probe and the probe, over the execution's build, which the segment of the step builds before its
 * stages and owns, see {@link JoinSegmentDescriptor}, or the serial join's source.
 */
final class HashProbeDescriptor extends OperatorDescriptor<BatchHashProbe> {
    private final Handle<HashBuild> build;
    private final @Nullable Handle<ObjList<BatchHashProbe>> counted;
    private final boolean isCounting;
    private final @Nullable JoinKeys keys;
    // the column of the mark of the rows of the RIGHT or FULL step under an OUTER CROSS step, which its residual reads, or -1
    private final int markColumn;
    private final @Nullable RecordMetadata masterMetadata;
    private final @Nullable BoundExpression masterNullKeyCheck;
    private final @Nullable OutputSchema masterOutput;
    private final RecordMetadata metadata;
    private final @Nullable BoundExpression residual;
    private final @Nullable OutputSchema residualInput;
    private final @Nullable BoundExpression slaveNullKeyCheck;
    private final @Nullable RecordMetadata slaveMetadata;
    private final @Nullable OutputSchema slaveOutput;
    // the build that EXPLAIN shows under the probe, which the segment of the probe owns, or null
    private @Nullable HashBuildDescriptor shownBuild;

    /**
     * A probe of the build under {@code build} that joins rows of {@code metadata}, master columns first, by
     * {@code keys}, or every pair without keys. {@code canJoinReadAhead}: the step keeps the order of the probing
     * input, see {@link HashBuild#canReadAhead()}.
     * {@code residual}: the ON residual over rows of {@code residualInput}, or null; {@code markColumn}: the mark that
     * stands in for the residual of an OUTER CROSS step, or -1. The NULL key checks of the master and of the slave read
     * their input's rows. {@code isCounting}: the probe counts the rows it would join; the probes of the drivers of an
     * execution then list themselves, by driver, under {@code counted}, unless null, for the aggregate over the join
     * that counts their matches.
     */
    HashProbeDescriptor(Handle<HashBuild> build, boolean canJoinReadAhead, boolean isCounting,
                        RecordMetadata metadata, @Nullable BoundExpression residual, @Nullable OutputSchema residualInput, int markColumn,
                        @Nullable BoundExpression masterNullKeyCheck, @Nullable OutputSchema masterOutput, @Nullable RecordMetadata masterMetadata,
                        @Nullable BoundExpression slaveNullKeyCheck, @Nullable OutputSchema slaveOutput, @Nullable RecordMetadata slaveMetadata,
                        @Nullable JoinKeys keys, @Nullable Handle<ObjList<BatchHashProbe>> counted) {
        super(BatchHashProbe.traits(residual != null || markColumn >= 0, canJoinReadAhead));
        assert counted == null || isCounting;
        // a NULL key check compares key columns with NULL, see OperatorPlanning#nullKeyCheck, so it never waits
        assert (masterNullKeyCheck == null || !SqlExecutionRequirements.requiresLiveWalProgress(masterNullKeyCheck))
                && (slaveNullKeyCheck == null || !SqlExecutionRequirements.requiresLiveWalProgress(slaveNullKeyCheck));
        this.build = build;
        this.counted = counted;
        this.isCounting = isCounting;
        this.metadata = metadata;
        this.residual = residual;
        this.residualInput = residualInput;
        this.markColumn = markColumn;
        this.masterNullKeyCheck = masterNullKeyCheck;
        this.masterOutput = masterOutput;
        this.masterMetadata = masterMetadata;
        this.slaveNullKeyCheck = slaveNullKeyCheck;
        this.slaveOutput = slaveOutput;
        this.slaveMetadata = slaveMetadata;
        this.keys = keys;
    }

    /**
     * What EXPLAIN shows of the probe: its labels over {@code input}, then the build it probes, where it shows it.
     */
    @Override
    ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, shownBuild != null ? shownBuild.explain() : null, workers);
    }

    /**
     * Shows {@code build}, the build the probe probes, under the probe's labels in EXPLAIN, which the probe's
     * segment owns.
     */
    void showBuild(HashBuildDescriptor build) {
        checkDescribing();
        shownBuild = build;
    }

    @Override
    BatchHashProbe build(ExecutionScope scope, int driver) throws SqlException {
        final BatchHashProbe probe = newProbe(scope, scope.getFunctionInstantiator(), scope.getExecutionContext());
        if (counted != null) {
            try {
                scope.shareByDriver(counted, driver, probe);
            } catch (Throwable th) {
                Misc.free(probe, th);
                throw th;
            }
        }
        return probe;
    }

    private BatchHashProbe newProbe(ExecutionScope scope, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final HashBuild hashBuild = scope.get(build);
        BatchExpression residualKernel = null;
        BatchExpression masterCheck = null;
        BatchExpression slaveCheck = null;
        try {
            if (residual != null) {
                residualKernel = BatchExpression.compilePredicate(residual, residualInput, metadata, instantiator, context);
            }
            if (masterNullKeyCheck != null) {
                masterCheck = BatchExpression.compilePredicate(masterNullKeyCheck, masterOutput, masterMetadata, instantiator, context);
            }
            if (slaveNullKeyCheck != null) {
                slaveCheck = BatchExpression.compilePredicate(slaveNullKeyCheck, slaveOutput, slaveMetadata, instantiator, context);
            }
            return new BatchHashProbe(hashBuild, isCounting, metadata, residualKernel, markColumn, masterCheck, slaveCheck,
                    JoinKeys.newMasterSink(keys), JoinKeys.newSlaveSink(keys));
        } catch (Throwable th) {
            Misc.free(residualKernel, th);
            Misc.free(masterCheck, th);
            Misc.free(slaveCheck, th);
            throw th;
        }
    }
}
