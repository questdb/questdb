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

package io.questdb.griffin.codegen;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LimitedSizeSortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LongTopKRecordCursorFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.orderby.SortKeyMaterializingRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncTopKRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

final class SortFactoryGenerator {
    private final BytecodeAssembler asm;
    private final SqlCodeGenerator codeGenerator;
    private final CairoConfiguration configuration;
    private final EntityColumnFilter entityColumnFilter;
    private final FilterFactoryGenerator filterGenerator;
    private final ProjectionFactoryGenerator projectionGenerator;
    private final RecordComparatorCompiler recordComparatorCompiler;

    SortFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            FilterFactoryGenerator filterGenerator,
            ProjectionFactoryGenerator projectionGenerator,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            RecordComparatorCompiler recordComparatorCompiler
    ) {
        this.configuration = configuration;
        this.codeGenerator = codeGenerator;
        this.filterGenerator = filterGenerator;
        this.projectionGenerator = projectionGenerator;
        this.asm = asm;
        this.entityColumnFilter = entityColumnFilter;
        this.recordComparatorCompiler = recordComparatorCompiler;
    }

    /**
     * Declares the column at {@code timestampIndex} the designated timestamp of the rows of the input. Consumes the
     * input on entry, including failure.
     */
    private static RecordCursorFactory declareTimestamp(RecordCursorFactory base, int timestampIndex) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final IntList mapping;
        try {
            final RecordMetadata baseMetadata = base.getMetadata();
            mapping = new IntList(baseMetadata.getColumnCount());
            for (int i = 0, n = baseMetadata.getColumnCount(); i < n; i++) {
                metadata.add(baseMetadata.getColumnMetadata(i));
                mapping.add(i);
            }
            metadata.setTimestampIndex(timestampIndex);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return new SelectedRecordCursorFactory(metadata, mapping, base);
    }

    // Consumes the input and limit bounds.
    private static RecordCursorFactory applyLimit(RecordCursorFactory base, @Nullable LimitBounds bounds) {
        return bounds == null ? base : new LimitRecordCursorFactory(base, bounds, null);
    }

    /**
     * Builds the top-K that keeps the first {@code count} rows of the order of the sort's single key. Consumes the
     * input on entry, including failure.
     */
    private static RecordCursorFactory generateLongTopK(SortPlan sort, RecordCursorFactory base, long count) {
        final GenericRecordMetadata metadata;
        try {
            metadata = GenericRecordMetadata.copyOfNew(base.getMetadata());
            metadata.setTimestampIndex(PhysicalProperties.timestampIndex(sort));
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        final int keyIndex = sort.getChild().getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0));
        return new LongTopKRecordCursorFactory(metadata, base, keyIndex, (int) count, sort.getDirections().getQuick(0) != SortDirection.DESCENDING);
    }

    private static int sourceIndex(@Nullable ProjectPlan projection, OutputSchema sorted, OutputSchema source, int sortedIndex) {
        final int columnId = projection == null ? sorted.getColumnId(sortedIndex)
                : ((ColumnExpression) projection.getExpressions().getQuick(sortedIndex)).getColumnId();
        return source.getColumnIndexById(columnId);
    }

    // Consumes the input and optional limit bounds on entry, including failure.
    RecordCursorFactory generate(GenerationFrame frame, SortPlan sort, RecordCursorFactory base, @Nullable LimitBounds bounds) throws SqlException {
        boolean isInputTransferred = false;
        boolean isLimitTransferred = false;
        try {
            final SortPlan.Algorithm algorithm = sort.getAlgorithm();
            if (algorithm.isInputOrder()) {
                isInputTransferred = true;
                final RecordCursorFactory ordered = algorithm == SortPlan.Algorithm.INPUT_ORDER ? base
                        : declareTimestamp(base, PhysicalProperties.timestampIndex(sort));
                isLimitTransferred = true;
                return applyLimit(ordered, bounds);
            }
            final OutputSchema input = sort.getChild().getOutput();
            final ListColumnFilter keys = CodegenSupport.fillSortKeys(
                    frame.listColumnFilterB, sort.getColumnIds(), sort.getDirections(), input
            );
            final int firstKey = keys.getQuick(0);
            final GenericRecordMetadata metadata = GenericRecordMetadata.copyOfNew(base.getMetadata());
            metadata.setTimestampIndex(PhysicalProperties.timestampIndex(sort));
            final long valueMaxBytes = PhysicalProperties.readsStreamRows(sort.getChild()) ? Long.MAX_VALUE : configuration.getSqlSortValueMaxBytes();
            switch (algorithm) {
                case LONG_TOP_K, PARALLEL_FILTERED_TOP_K, PARALLEL_TOP_K ->
                        throw new IllegalStateException("top-K generates under its LIMIT");
                case LIMITED, PRESORTED_LIMITED, COPIED_LIMITED, PRESORTED_COPIED_LIMITED -> {
                    assert bounds != null;
                    final boolean isPresorted = algorithm == SortPlan.Algorithm.PRESORTED_LIMITED
                            || algorithm == SortPlan.Algorithm.PRESORTED_COPIED_LIMITED;
                    isInputTransferred = true;
                    isLimitTransferred = true;
                    return generateSort(metadata, base, keys, algorithm, sort.isEncoded(), bounds, isPresorted ? Math.abs(firstKey) - 1 : -1,
                            sort.isScanAgainstOrder(), valueMaxBytes);
                }
                default -> {
                    isInputTransferred = true;
                    final RecordCursorFactory sorted = generateSort(metadata, base, keys, algorithm, sort.isEncoded(), valueMaxBytes);
                    isLimitTransferred = true;
                    return applyLimit(sorted, bounds);
                }
            }
        } catch (Throwable th) {
            if (!isInputTransferred) {
                Misc.free(base, th);
            }
            if (!isLimitTransferred) {
                Misc.free(bounds, th);
            }
            throw th;
        }
    }

    /**
     * Builds the parallel top-K of the sort under the LIMIT over the page frames of the input of the projection it
     * builds over itself, see {@link PlanToFactoryRules#parallelTopKProjection}, applying the filter it steals from that
     * input when the sort's algorithm says so, and the projection over the top-K.
     */
    RecordCursorFactory generateParallelTopK(GenerationFrame frame, SortPlan sort, LimitPlan limit, SqlExecutionContext executionContext)
            throws SqlException {
        final ProjectPlan projection = PlanToFactoryRules.parallelTopKProjection(sort);
        final LogicalPlan source = PlanToFactoryRules.parallelTopKSource(sort);
        final boolean isFilterStolen = sort.getAlgorithm() == SortPlan.Algorithm.PARALLEL_FILTERED_TOP_K;
        final PreparedFilter prepared = frame.pushPreparedFilter(isFilterStolen);
        final RecordCursorFactory topK;
        RecordCursorFactory leaf = null;
        boolean isLeafTransferred = false;
        Throwable primary = null;
        try {
            leaf = codeGenerator.generateSource(frame, source, prepared, executionContext);
            final long count = LogicalPlans.limitValue((ConstantExpression) limit.getLo());
            assert count > 0 && count <= Integer.MAX_VALUE;
            if (ParanoiaState.PLAN_PARANOIA_MODE && !leaf.supportsPageFrameCursor()) {
                throw new AssertionError("parallel top-K input does not read page frames");
            }
            final OutputSchema sorted = sort.getChild().getOutput();
            final OutputSchema input = source.getOutput();
            final ListColumnFilter keys = new ListColumnFilter();
            for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
                final int index = sourceIndex(projection, sorted, input, sorted.getColumnIndexById(sort.getColumnIds().getQuick(i)));
                keys.add(CodegenSupport.encodedSortKey(index, sort.getDirections().getQuick(i)));
            }
            final RecordMetadata leafMetadata = leaf.getMetadata();
            final GenericRecordMetadata metadata = GenericRecordMetadata.copyOfNew(leafMetadata);
            final int timestampIndex = PhysicalProperties.timestampIndex(sort);
            metadata.setTimestampIndex(timestampIndex < 0 ? -1 : sourceIndex(projection, sorted, input, timestampIndex));
            if (isFilterStolen) {
                filterGenerator.prepareParallel(frame, prepared, leaf, executionContext);
            }
            final AsyncFilterResources filterResources = isFilterStolen ? prepared.adopt() : new AsyncFilterResources();
            isLeafTransferred = true;
            topK = new AsyncTopKRecordCursorFactory(executionContext.getCairoEngine(), configuration, executionContext.getMessageBus(),
                    metadata, leaf, filterResources, recordComparatorCompiler, keys, leafMetadata, count,
                    executionContext.getSharedQueryWorkerCount());
        } catch (Throwable th) {
            primary = th;
            if (!isLeafTransferred) {
                Misc.free(leaf, th);
            }
            throw th;
        } finally {
            frame.popPreparedFilter(isFilterStolen, primary);
        }
        return projection != null ? projectionGenerator.generateProjection(frame, projection, topK,
                PhysicalProperties.timestampIndex(sort), executionContext) : topK;
    }

    /**
     * Consumes the input. Sorts the rows of the input whole by {@code algorithm}: by row id of a random-access input,
     * {@link SortPlan.Algorithm#LIGHT}, or copies of its rows, {@link SortPlan.Algorithm#MATERIALIZED}, comparing encoded
     * keys when {@code isEncoded}, as operator planning records, see {@link SortPlan#isEncoded}. The column filter is
     * borrowed; retained factories receive a private copy.
     */
    RecordCursorFactory generateSort(
            RecordMetadata orderedMetadata,
            RecordCursorFactory base,
            ListColumnFilter keys,
            SortPlan.Algorithm algorithm,
            boolean isEncoded,
            long valueMaxBytes
    ) throws SqlException {
        assert algorithm == SortPlan.Algorithm.LIGHT || algorithm == SortPlan.Algorithm.MATERIALIZED : "sort of whole input is not planned";
        return generateSort(orderedMetadata, base, keys, algorithm, isEncoded, null, -1, false, valueMaxBytes);
    }

    RecordCursorFactory generateSortedLimit(GenerationFrame frame, LogicalPlan plan, LimitPlan limit, SqlExecutionContext executionContext) throws SqlException {
        if (plan instanceof ProjectPlan project) {
            final RecordCursorFactory base = generateSortedLimit(frame, project.getChild(), limit, executionContext);
            return projectionGenerator.generateProjection(frame, project, base, executionContext);
        }
        if (!(plan instanceof SortPlan sort)) {
            throw new IllegalStateException("sorted limit requires a sort under stable projections");
        }
        if (sort.getAlgorithm() == SortPlan.Algorithm.PARALLEL_TOP_K || sort.getAlgorithm() == SortPlan.Algorithm.PARALLEL_FILTERED_TOP_K) {
            return generateParallelTopK(frame, sort, limit, executionContext);
        }
        final RecordCursorFactory base = codeGenerator.generate(frame, sort.getChild(), executionContext);
        if (limit.getApplication() == LimitPlan.Application.INPUT) {
            return generate(frame, sort, base, null);
        }
        if (sort.getAlgorithm() == SortPlan.Algorithm.LONG_TOP_K) {
            return generateLongTopK(sort, base, LogicalPlans.limitValue((ConstantExpression) limit.getLo()));
        }
        return generate(frame, sort, base, codeGenerator.instantiateLimit(limit, base, executionContext));
    }

    /**
     * Consumes the input and optional LIMIT bounds. The bounds select the bounded sort of the rows the LIMIT keeps;
     * without them, the sort sorts the input whole. The sort copies the rows of the input when the algorithm keeps
     * copies, see {@link SortPlan.Algorithm#isRowCopied}, and compares encoded keys when {@code isEncoded}. A bounded
     * sort whose input emits its first key, at {@code preSortedTimestampIndex}, in order reads it against its own order
     * when {@code isScanAgainstOrder}, as operator planning records, see {@link SortPlan#isScanAgainstOrder}.
     */
    private RecordCursorFactory generateSort(
            RecordMetadata orderedMetadata,
            RecordCursorFactory base,
            ListColumnFilter keys,
            SortPlan.Algorithm algorithm,
            boolean isEncoded,
            @Nullable LimitBounds bounds,
            int preSortedTimestampIndex,
            boolean isScanAgainstOrder,
            long valueMaxBytes
    ) throws SqlException {
        final ListColumnFilter retainedKeys;
        final boolean isMaterialized = algorithm.isRowCopied();
        RecordComparator comparator = null;
        RecordSink sink = null;
        IntList indexes = null;
        IntList types = null;
        try {
            final RecordMetadata metadata = base.getMetadata();
            retainedKeys = keys.copy();
            assert !isEncoded || SortKeyEncoder.isSupported(metadata, keys) : "encoded sort keys do not encode";
            if (isMaterialized) {
                sink = CodegenSupport.wholeRowSink(configuration, asm, entityColumnFilter, orderedMetadata);
            }
            // Sort key materialization inspects Function.getComplexity() on the instantiated VirtualRecordCursorFactory
            // because complexity aggregates over the final function tree after projection folding, decorrelation, and
            // overload specialization, which FunctionFactory does not expose to planning; the wrapper preserves all
            // physical properties of the sort's base factory.
            if (bounds == null && !isMaterialized && !isEncoded && base instanceof VirtualRecordCursorFactory virtual) {
                final int threshold = configuration.getSqlSortKeyMaterializationThreshold();
                for (int i = 0, n = keys.size(); i < n; i++) {
                    final int index = Math.abs(keys.getQuick(i)) - 1;
                    final int type = metadata.getColumnType(index);
                    final int tag = ColumnType.tagOf(type);
                    if (ColumnType.isFixedSize(tag) && tag != ColumnType.IPv4
                            && (ColumnType.sizeOf(type) <= Long.BYTES || tag == ColumnType.DECIMAL128 || tag == ColumnType.DECIMAL256)
                            && virtual.getColumnComplexity(index) > threshold) {
                        if (indexes == null) {
                            indexes = new IntList();
                            types = new IntList();
                        }
                        indexes.add(index);
                        types.add(type);
                    }
                }
            }
            if (!isEncoded) {
                comparator = recordComparatorCompiler.newInstance(metadata, keys);
            }
        } catch (Throwable th) {
            Misc.free(base, th);
            Misc.free(bounds, th);
            throw th;
        }
        if (bounds != null) {
            assert isEncoded || sink == null && !isScanAgainstOrder;
            return isEncoded
                    ? new EncodedSortLimitedLightRecordCursorFactory(configuration, orderedMetadata, base, bounds, retainedKeys, preSortedTimestampIndex,
                    isScanAgainstOrder, sink, valueMaxBytes)
                    : new LimitedSizeSortedLightRecordCursorFactory(configuration, orderedMetadata, base, comparator, bounds, retainedKeys, preSortedTimestampIndex);
        }
        if (sink != null) {
            return isEncoded
                    ? new EncodedSortRecordCursorFactory(configuration, orderedMetadata, base, sink, retainedKeys, valueMaxBytes)
                    : new SortedRecordCursorFactory(configuration, orderedMetadata, base, sink, comparator, retainedKeys, valueMaxBytes);
        }
        if (isEncoded) {
            return new EncodedSortLightRecordCursorFactory(configuration, orderedMetadata, base, retainedKeys);
        }
        return new SortedLightRecordCursorFactory(configuration, orderedMetadata,
                indexes == null ? base : new SortKeyMaterializingRecordCursorFactory(configuration, orderedMetadata, base, indexes, types),
                comparator, retainedKeys);
    }
}
