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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A pipeline the plan describes: the descriptors of a source and of the stages over it, which each execution builds
 * into a {@link BatchPipeline}. Owns the descriptors.
 */
final class PipelineDescriptor extends SourceDescriptor<BatchPipeline> {
    private final ObjList<OperatorDescriptor<?>> operators;
    private final SourceDescriptor<?> source;

    private PipelineDescriptor(SourceDescriptor<?> source, ObjList<OperatorDescriptor<?>> operators) {
        this.source = source;
        this.operators = operators;
    }

    /**
     * The pipeline of {@code stages} over {@code source}, as {@link BatchPipeline#of} builds it: the stages over a
     * pipeline join that pipeline. Takes the descriptors of the stages.
     */
    static PipelineDescriptor of(SourceDescriptor<?> source, ObjList<OperatorDescriptor<?>> stages) {
        if (source instanceof PipelineDescriptor pipeline) {
            pipeline.operators.addAll(stages);
            return pipeline;
        }
        return new PipelineDescriptor(source, new ObjList<>(stages));
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, operators);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, source));
    }

    /**
     * What EXPLAIN shows of the pipeline: the stages over the source, in order.
     */
    @Override
    ExplainNode explain() {
        ExplainNode node = source.explain();
        for (int i = 0, n = operators.size(); i < n; i++) {
            node = operators.getQuick(i).explain(node, 0);
        }
        return node;
    }

    /**
     * The source of a pipeline without stages, or null.
     */
    @Nullable SourceDescriptor<?> getBareSource() {
        return operators.size() == 0 ? source : null;
    }

    @Override
    boolean hasDeferredProjection() {
        boolean isDeferred = source.hasDeferredProjection();
        for (int i = 0, n = operators.size(); i < n; i++) {
            isDeferred = operators.getQuick(i).hasDeferredProjection(isDeferred);
        }
        return isDeferred;
    }

    /**
     * Builds the source, then the stages in order, so that a stage finds the objects its source shares by handle.
     */
    @Override
    BatchPipeline build(ExecutionScope scope, int driver) throws SqlException {
        final BatchSource input = source.instantiate(scope);
        final ObjList<BatchOperator> stages = new ObjList<>(operators.size());
        try {
            for (int i = 0, n = operators.size(); i < n; i++) {
                stages.add(operators.getQuick(i).instantiate(scope));
            }
            return BatchPipeline.of(input, stages);
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(input, th);
            throw th;
        }
    }
}
