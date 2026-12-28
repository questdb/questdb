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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * A pipeline the plan describes: the physical nodes of a source and of the stages over it, which each execution builds
 * into a {@link BatchPipeline}. Owns the physical nodes.
 */
public final class PhysicalPipeline extends PhysicalSource<BatchPipeline> {
    private final ObjList<PhysicalOperator<?>> operators;
    private final PhysicalSource<?> source;

    private PhysicalPipeline(PhysicalSource<?> source, ObjList<PhysicalOperator<?>> operators) {
        this.source = source;
        this.operators = operators;
    }

    /**
     * The pipeline of {@code stages} over {@code source}, as {@link BatchPipeline#of} builds it: the stages over a
     * pipeline join that pipeline. Takes the physical nodes of the stages.
     */
    static PhysicalPipeline of(PhysicalSource<?> source, ObjList<PhysicalOperator<?>> stages) {
        if (source instanceof PhysicalPipeline pipeline) {
            pipeline.checkDescribing();
            pipeline.operators.addAll(stages);
            return pipeline;
        }
        return new PhysicalPipeline(source, new ObjList<>(stages));
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        source.addTo(graph, reader);
        for (int i = 0, n = operators.size(); i < n; i++) {
            operators.getQuick(i).addTo(graph, reader);
        }
    }

    @Override
    protected void freeOwned() {
        final Throwable failure = Misc.freeObjListBestEffort(null, operators);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, source));
    }

    /**
     * What EXPLAIN shows of the pipeline: the stages over the source, in order.
     */
    @Override
    public ExplainNode explain() {
        markExplained();
        ExplainNode node = source.explain();
        for (int i = 0, n = operators.size(); i < n; i++) {
            node = operators.getQuick(i).explain(node, 0);
        }
        return node;
    }

    @TestOnly
    ObjList<PhysicalOperator<?>> getOperators() {
        return operators;
    }

    public PhysicalSource<?> getSource() {
        return source;
    }

    /**
     * The source of a pipeline without stages, or null.
     */
    public @Nullable PhysicalSource<?> getBareSource() {
        return operators.size() == 0 ? source : null;
    }

    @Override
    public boolean hasDeferredProjection() {
        return hasDeferredProjection(source, operators);
    }

    /**
     * Whether a pipeline of {@code operators} over {@code source} would defer a projection.
     */
    public static boolean hasDeferredProjection(PhysicalSource<?> source, ObjList<PhysicalOperator<?>> operators) {
        boolean isDeferred = source.hasDeferredProjection();
        for (int i = 0, n = operators.size(); i < n; i++) {
            isDeferred = operators.getQuick(i).hasDeferredProjection(isDeferred);
        }
        return isDeferred;
    }

    @Override
    public @Nullable PhysicalScanInput rowIdScan() {
        return ChainTraits.ofPhysical(operators).isKeepingRowIds() ? source.rowIdScan() : null;
    }

    /**
     * Builds the source, then the stages in order, so that a stage finds the objects its source shares by handle.
     */
    @Override
    protected BatchPipeline build(ExecutionScope scope, int driver) throws SqlException {
        final BatchSource input = source.instantiate(scope, driver);
        final ObjList<BatchOperator> stages = new ObjList<>(operators.size());
        try {
            for (int i = 0, n = operators.size(); i < n; i++) {
                stages.add(operators.getQuick(i).instantiate(scope, driver));
            }
            return BatchPipeline.of(input, stages, scope.getDriverMemory());
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(input, th);
            throw th;
        }
    }
}
