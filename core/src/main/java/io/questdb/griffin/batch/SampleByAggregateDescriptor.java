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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link BatchAggregate} of a SAMPLE BY, by bucket and keys, over rows of {@code base} with
 * their buckets, which a {@link SampleByBucketDescriptor} appends: the plan, and what the descriptor lays out from the
 * plan as the planner constructs it, the output metadata and which aggregates the fill interpolates through more than
 * their results. Its groups come out in the order of their first rows,
 * so buckets ascend and the keys of a bucket follow their first rows in it, which is legacy's order. The aggregate
 * merges the buckets of the partial states the execution holds under {@code partials}, or aggregates its input, and
 * restarts its aggregates at every bucket. It runs on kernels when every call has one, see {@link #isRouted}, and
 * through legacy's functions otherwise. A linear fill interpolates between the values of the groups, which the
 * aggregate appends to the interpolation the execution holds under {@link #getInterpolation()}.
 */
final class SampleByAggregateDescriptor extends OperatorDescriptor<BatchAggregate> {
    private final RecordMetadata base;
    private final GenericRecordMetadata bucketed;
    private final CairoConfiguration configuration;
    private final Handle<BatchInterpolation> interpolation = new Handle<>("sample by interpolation");
    // the aggregation runs on kernels, see isRouted
    private final boolean isRouted;
    // the fill reads each row's bucket, which the output may leave out
    private final boolean isTimestampHidden;
    private final @Nullable Handle<ObjList<BatchPartialAggregate>> partials;
    private final boolean streamsPartialStates;
    private final SampleByPlan plan;
    private final int timestampIndex;
    private final int timestampType;
    // the aggregates interpolate through values other than their results, which the fill reads, see getInterpolation()
    private final boolean hasInterpolation;
    private final RecordMetadata metadata;
    private final BitSet multiValueAggregates;
    // the input column whose symbol table each output column keeps, or -1
    private final IntList symbolColumnIndexes;
    // the first call whose kernel cannot interpolate, which a linear fill names as it fails, or null
    private final @Nullable String unsupportedInterpolationFunction;

    /**
     * {@code partials}: the partial states of the drivers of the input, whose buckets the aggregate merges, or null.
     */
    SampleByAggregateDescriptor(CairoConfiguration configuration, SampleByPlan plan, RecordMetadata base,
                                @Nullable Handle<ObjList<BatchPartialAggregate>> partials) {
        super(BatchTraits.BLOCKING);
        this.configuration = configuration;
        this.plan = plan;
        this.base = base;
        this.partials = partials;
        this.streamsPartialStates = partials != null && BatchAggregatePlanner.streamsSampleStates(plan);
        this.isRouted = BatchAggregateCompiler.isRouted(plan.getAggregates());
        this.timestampIndex = timestampIndex(plan, base);
        this.timestampType = base.getColumnType(timestampIndex);
        this.bucketed = bucketed(base, timestampType);
        boolean hasTimestampKey = false;
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            hasTimestampKey |= keyIndex(plan, i) == timestampIndex;
        }
        // reading first and last values through the index of one key fills nothing
        this.isTimestampHidden = !plan.isFillNone() && !hasTimestampKey;
        // the keys, a SYMBOL of which keeps its input column's dictionary, then the hidden timestamp the fill reads
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        final OutputSchema output = plan.getOutput();
        final int keyCount = plan.getGroupingExpressions().size();
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        final IntList symbolColumns = new IntList(output.getColumnCount() + 1);
        for (int i = 0; i < keyCount; i++) {
            final int index = keyIndex(plan, i);
            final int type = base.getColumnType(index);
            if (index == timestampIndex) {
                laidOut.setTimestampIndex(i);
            }
            laidOut.add(new TableColumnMetadata(Chars.toString(output.getColumnName(i)), type, base.getColumnIndexType(index),
                    base.getIndexValueBlockCapacity(index), base.isSymbolTableStatic(index), base.getMetadata(index)));
            symbolColumns.add(ColumnType.isSymbol(type) ? index : -1);
        }
        if (isTimestampHidden) {
            laidOut.add(new TableColumnMetadata(BatchAggregatePlanner.hiddenName(output, base.getColumnName(timestampIndex)), timestampType));
            laidOut.setTimestampIndex(keyCount);
            symbolColumns.add(-1);
        }
        // The aggregates: a kernel's SYMBOL result keeps the keys of its argument, which the input column's dictionary
        // resolves, or the computed argument's dictionary, which is not static; a legacy function reports the static
        // symbol table the plan records for its column, and holds more than its result unless it keeps a scalar state.
        final BitSet multiValue = new BitSet();
        boolean hasMultiValue = false;
        String unsupported = null;
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final String name = Chars.toString(output.getColumnName(keyCount + i));
            final int type = call.getDataType();
            final boolean isMultiValue;
            if (isRouted) {
                final int symbolColumn = ColumnType.isSymbol(type) ? argumentColumn(plan, call) : -1;
                laidOut.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, symbolColumn >= 0 && base.isSymbolTableStatic(symbolColumn), null));
                symbolColumns.add(symbolColumn);
                isMultiValue = BatchAggregateCompiler.interpolation(call) != BatchAggregateCompiler.Interpolation.RESULT;
                if (unsupported == null) {
                    unsupported = call.getUnsupportedInterpolationFunction();
                }
            } else {
                laidOut.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, output.isSymbolTableStatic(keyCount + i),
                        PlanMetadata.computedFields(type, output, keyCount + i)));
                symbolColumns.add(-1);
                isMultiValue = (call.getFunctionFlags() & BoundExpression.SCALAR_STATE) == 0;
            }
            if (isMultiValue) {
                multiValue.set(i);
                hasMultiValue = true;
            }
        }
        this.metadata = laidOut;
        this.symbolColumnIndexes = symbolColumns;
        this.multiValueAggregates = multiValue;
        this.unsupportedInterpolationFunction = unsupported;
        this.hasInterpolation = plan.isLinearFill() && hasMultiValue;
    }

    /**
     * The rows of {@code base} with the bucket of each, which follows their columns.
     */
    static GenericRecordMetadata bucketed(RecordMetadata base, int timestampType) {
        final GenericRecordMetadata bucketed = GenericRecordMetadata.copyOfNew(base);
        bucketed.add(new TableColumnMetadata(PlanRules.uniqueName(base, "bucket"), timestampType));
        return bucketed;
    }

    /**
     * The partial state of a driver of a SAMPLE BY of {@code plan} over {@code rows}, whose buckets a
     * {@link SampleByBucketDescriptor} appends, which the caller owns: it passes the rows of its new groups on, for the
     * merge to keep the buckets in the order of their first rows.
     */
    static BatchPartialAggregate newPartial(CairoConfiguration configuration, SampleByPlan plan, AggregateRows rows, ExecutionScope scope)
            throws SqlException {
        final GenericRecordMetadata bucketed = bucketed(rows.metadata, rows.metadata.getColumnType(timestampIndex(plan, rows.metadata)));
        final AggregateAssembly assembly = AggregateAssembly.of(configuration, plan, rows, true, true, false, false, scope);
        try {
            // the partial state keeps its groups in an ordered map, as the merge does, whose groups take their values from it
            final AggregateState state = assembly.newBucketState(scope, bucketed, false);
            return new BatchPartialAggregate(state, assembly.columns, bucketed.getColumnCount(), configuration, assembly.keyTypes, assembly.valueTypes,
                    true, false, false, BatchAggregatePlanner.streamsSampleStates(plan));
        } catch (Throwable th) {
            assembly.free(th);
            throw th;
        }
    }

    /**
     * The column of {@code base} that holds the timestamp the SAMPLE BY buckets.
     */
    static int timestampIndex(SampleByPlan plan, RecordMetadata base) {
        return plan.isTimestampRequired() ? base.getTimestampIndex() : plan.getChild().getOutput().getColumnIndexById(plan.getTimestampColumnId());
    }

    /**
     * The interpolation the aggregate fills for a linear fill, under which the execution holds it, or null when the
     * aggregate keeps none: it has no linear fill, or every aggregate interpolates its result.
     */
    @Nullable Handle<BatchInterpolation> getInterpolation() {
        return hasInterpolation ? interpolation : null;
    }

    /**
     * The output keys, including the hidden timestamp a fill reads.
     */
    int getKeyCount() {
        return plan.getGroupingExpressions().size() + (isTimestampHidden ? 1 : 0);
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The aggregates that a linear fill interpolates through more than their results, as legacy's functions that hold
     * more than one value.
     */
    BitSet getMultiValueAggregates() {
        return multiValueAggregates;
    }

    boolean isTimestampHidden() {
        return isTimestampHidden;
    }

    @Override
    BatchAggregate build(ExecutionScope scope, int driver) throws SqlException {
        AggregateAssembly assembly = null;
        BatchInterpolation values = null;
        AggregateInput rows = null;
        GroupFinalizer finalizer = null;
        try {
            // a merge of partial states computes no argument
            assembly = AggregateAssembly.of(configuration, plan, AggregateRows.ofInput(plan, base), partials == null, false, false, false, scope);
            readBuckets(assembly.columns, assembly.valueTypes.getColumnCount() + assembly.keyTypes.getColumnCount());
            assert assembly.isComputedAs(metadata, plan, getKeyCount()) : "sample by built other aggregates than it declares";
            final AggregateState state = assembly.newBucketState(scope, bucketed, partials == null || streamsPartialStates);
            if (hasInterpolation) {
                // the fill opens and frees the interpolation's memory, which holds none before it opens
                values = assembly.newInterpolation(getKeyCount(), multiValueAggregates, unsupportedInterpolationFunction);
                scope.put(interpolation, values);
            }
            rows = newInput();
            finalizer = newFinalizer(scope);
            return new BatchAggregate(metadata, assembly.columns, symbolColumnIndexes, state, rows, finalizer,
                    state.hasSavedArguments() && BatchAggregatePlanner.waitsAtOpen(plan), values, false);
        } catch (Throwable th) {
            Misc.free(finalizer, th);
            Misc.free(rows, th);
            Misc.free(values, th);
            if (assembly != null) {
                assembly.free(th);
            }
            throw th;
        }
    }

    /**
     * The input column of key {@code key} of {@code plan}: the binder admits column keys only.
     */
    private static int keyIndex(SampleByPlan plan, int key) {
        return plan.getChild().getOutput().getColumnIndexById(((ColumnExpression) plan.getGroupingExpressions().getQuick(key)).getColumnId());
    }

    /**
     * The input column that the first argument of {@code call} reads as it is, or -1 for a call over a computed value.
     */
    private static int argumentColumn(SampleByPlan plan, FunctionExpression call) {
        return call.getArgumentCount() > 0 && call.argumentAt(0) instanceof ColumnExpression column && !column.isCast()
                ? plan.getChild().getOutput().getColumnIndexById(column.getColumnId()) : -1;
    }

    /**
     * What gives the groups their values once the input is consumed: the merge of the partial states, or nothing.
     */
    private GroupFinalizer newFinalizer(ExecutionScope scope) {
        return partials != null && !streamsPartialStates ? new GroupFinalizer.Partials(scope.get(partials)) : GroupFinalizer.NONE;
    }

    /**
     * How the aggregate reads its input: the first rows of the groups of the partial states, or its rows bucket by
     * bucket.
     */
    private AggregateInput newInput() {
        return partials != null && !streamsPartialStates ? new AggregateInput.MergeKeys()
                : new AggregateInput.Bucketed(base.getColumnCount(), streamsPartialStates);
    }

    /**
     * Makes the output functions of the timestamp key, and of the hidden timestamp a fill reads, read the bucket, at map
     * slot {@code bucketSlot}, in {@code records}.
     */
    private void readBuckets(ObjList<Function> records, int bucketSlot) {
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            if (keyIndex(plan, i) == timestampIndex) {
                records.setQuick(i, GroupByUtils.createColumnFunction(null, bucketSlot, timestampType, -1));
            }
        }
        if (isTimestampHidden) {
            records.insert(plan.getGroupingExpressions().size(), 1, GroupByUtils.createColumnFunction(null, bucketSlot, timestampType, -1));
        }
    }
}
