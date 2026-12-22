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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.DirectLongList;
import io.questdb.std.Hash;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Uuid;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;


/** Drops rows dominated by an earlier row of the same group in this batch. The ordered consumer reads the values. */
final class BatchTokenCandidates implements BatchOperator {
    private static final BatchTraits TRAITS = BatchTraits.subsetRows().selection();
    private final Descriptor descriptor;
    private final LongList mappingKeys = new LongList();
    private final BatchRecord record = new BatchRecord();
    // A slot packs the first and best input row, each plus one; zero is an empty slot.
    private final @Nullable DirectLongList groups;
    private int mask;
    private SymbolTableSource input;

    private BatchTokenCandidates(Descriptor descriptor) {
        this.descriptor = descriptor;
        groups = descriptor.key < 0 ? null : new DirectLongList(0, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
    }

    static @Nullable Descriptor describe(AggregatePlan plan) {
        if (plan.hasGroupingSets() || plan.getAggregates().size() != 1 || plan.getGroupingExpressions().size() > 1) {
            return null;
        }
        final FunctionExpression call = plan.getAggregates().getQuick(0);
        final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
        if (family != AggregateLowering.Family.FIRST && family != AggregateLowering.Family.ARG_MIN && family != AggregateLowering.Family.ARG_MAX
                || call.getArgumentCount() != (family == AggregateLowering.Family.FIRST ? 1 : 2)
                || call.withoutAggregateFilters() != call || !BatchAggregatePlanner.tokenValueGetterCanFail(call)
                || !directColumn(plan, call.argumentAt(0))) {
            return null;
        }
        final OutputSchema schema = plan.getChild().getOutput();
        int key = -1;
        if (plan.getGroupingExpressions().size() != 0) {
            final BoundExpression group = plan.getGroupingExpressions().getQuick(0);
            final int keyType = group.getDataType();
            if (!directColumn(plan, group) || keyType != ColumnType.INT && keyType != ColumnType.SYMBOL) {
                return null;
            }
            key = schema.getColumnIndexById(((ColumnExpression) group).getColumnId());
        }
        int score = -1;
        int scoreType = 0;
        if (family != AggregateLowering.Family.FIRST) {
            final BoundExpression argument = call.argumentAt(1);
            scoreType = argument.getDataType();
            if (!directColumn(plan, argument) || scoreType != BatchAggregateCompiler.argumentType(call, 1)
                    || scoreType != ColumnType.INT && scoreType != ColumnType.LONG && scoreType != ColumnType.UUID) {
                return null;
            }
            score = schema.getColumnIndexById(((ColumnExpression) argument).getColumnId());
        }
        final BoundExpression value = call.argumentAt(0);
        final int target = BatchAggregateCompiler.argumentType(call, 0);
        final int parsed = score >= 0 && AggregateArguments.parsesText(value.getDataType(), target)
                ? schema.getColumnIndexById(((ColumnExpression) value).getColumnId()) : -1;
        return new Descriptor(schema.getColumnCount(), key, score, scoreType, family == AggregateLowering.Family.ARG_MAX,
                parsed, value.getDataType(), target);
    }

    private static boolean directColumn(AggregatePlan plan, BoundExpression argument) {
        return argument instanceof ColumnExpression column && !column.isCast()
                && LogicalPlans.columnSource(plan.getChild(), column.getColumnId()) instanceof ScanPlan;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        final int count = batch.getRowCount();
        if (batch.deferredProjection != null || count > BatchRuntime.BATCH_ROW_COUNT) {
            output.slice(batch, 0, count);
            return Progress.NEED_INPUT;
        }
        if (count < 2 || groups == null && descriptor.score < 0) {
            output.slice(batch, 0, Math.min(count, 1));
            return Progress.NEED_INPUT;
        }
        final BatchMapping selected = output.getIntList(0);
        selected.clear();
        record.of(batch);
        int groupCount = 1;
        if (groups == null) {
            selected.add(0);
            if (descriptor.scoreType == ColumnType.UUID) {
                int best = 0;
                for (int row = 1; row < count; row++) {
                    if (improvesUuid(best, row)) {
                        selected.add(row);
                        best = row;
                    }
                }
            } else {
                long best = scoreAt(0);
                for (int row = 1; row < count; row++) {
                    final long score = scoreAt(row);
                    if (improves(best, score)) {
                        selected.add(row);
                        best = score;
                    }
                }
            }
        } else {
            groupCount = 0;
            final int slots = Numbers.ceilPow2(count * 2);
            if (groups.getCapacity() < slots) {
                groups.setCapacity(slots);
            }
            assert groups.getCapacity() <= 2L * BatchRuntime.BATCH_ROW_COUNT;
            groups.setPos(slots);
            groups.zero();
            mask = slots - 1;
            for (int row = 0; row < count; row++) {
                final int slot = slotOf(keyAt(row));
                final long entry = groups.get(slot);
                if (entry == 0) {
                    groupCount++;
                    groups.set(slot, Numbers.encodeLowHighInts(row + 1, row + 1));
                    selected.add(row);
                } else if (descriptor.score >= 0 && improvesAt(Numbers.decodeHighInt(entry) - 1, row)) {
                    groups.set(slot, Numbers.encodeLowHighInts(Numbers.decodeLowInt(entry), row + 1));
                    selected.add(row);
                }
            }
        }
        if (descriptor.valueIndex >= 0 && selected.size() > 2L * groupCount) {
            selectValidated(selected);
        }
        if (selected.size() == count) {
            output.slice(batch, 0, count);
        } else {
            BatchFilter.select(batch, selected, output, mappingKeys);
        }
        return Progress.NEED_INPUT;
    }

    private boolean endpoint(int row, int last) {
        if (groups == null) {
            return row == 0 || row == last;
        }
        final long entry = groups.get(slotOf(keyAt(row)));
        return row + 1 == Numbers.decodeLowInt(entry) || row + 1 == Numbers.decodeHighInt(entry);
    }

    private int keyAt(int row) {
        record.setRow(row);
        return record.getInt(descriptor.key);
    }

    /** Parses the value of {@code row} as the aggregate does, which fails where the text holds none. */
    private void parseValue(int row) {
        record.setRow(row);
        final int index = descriptor.valueIndex;
        final int target = descriptor.targetType;
        switch (ColumnType.tagOf(descriptor.valueType)) {
            case ColumnType.SYMBOL -> NanosTimestampDriver.INSTANCE.implicitCast(record.getSymA(index), ColumnType.SYMBOL);
            case ColumnType.VARCHAR -> {
                final Utf8Sequence value = record.getVarcharA(index);
                if (ColumnType.isTimestamp(target)) {
                    NanosTimestampDriver.INSTANCE.implicitCastVarchar(value);
                } else if (target == ColumnType.DOUBLE) {
                    SqlUtil.implicitCastVarcharAsDouble(value);
                } else {
                    SqlUtil.implicitCastVarcharAsLong(value);
                }
            }
            default -> {
                final CharSequence value = record.getStrA(index);
                if (ColumnType.isTimestamp(target)) {
                    NanosTimestampDriver.INSTANCE.implicitCast(value);
                } else if (target == ColumnType.DOUBLE) {
                    SqlUtil.implicitCastStrAsDouble(value);
                } else {
                    SqlUtil.implicitCastStrAsLong(value);
                }
            }
        }
    }

    private long scoreAt(int row) {
        record.setRow(row);
        return descriptor.scoreType == ColumnType.INT ? record.getInt(descriptor.score) : record.getLong(descriptor.score);
    }

    private int slotOf(int key) {
        int slot = (int) Hash.hashInt64(key) & mask;
        for (long entry = groups.get(slot); entry != 0 && keyAt(Numbers.decodeLowInt(entry) - 1) != key; entry = groups.get(slot)) {
            slot = (slot + 1) & mask;
        }
        return slot;
    }

    // A globally improving value that is superseded within this batch may still raise a conversion error.
    // Prove every omitted value converts; on failure, send all candidates to the ordered consumer.
    private void selectValidated(BatchMapping selected) {
        final int n = (int) selected.size();
        final int last = selected.get(n - 1);
        try {
            for (int i = 1; i < n - 1; i++) {
                final int row = selected.get(i);
                if (!endpoint(row, last)) {
                    parseValue(row);
                }
            }
        } catch (ImplicitCastException ex) {
            return;
        }
        int kept = 0;
        for (int i = 0; i < n; i++) {
            final int row = selected.get(i);
            if (endpoint(row, last)) {
                selected.set(kept++, row);
            }
        }
        selected.setPos(kept);
    }

    private boolean improves(long previous, long score) {
        return score != descriptor.nullScore && (previous == descriptor.nullScore || (descriptor.max ? score > previous : score < previous));
    }

    private boolean improvesAt(int previous, int row) {
        return descriptor.scoreType == ColumnType.UUID ? improvesUuid(previous, row) : improves(scoreAt(previous), scoreAt(row));
    }

    private boolean improvesUuid(int previous, int row) {
        record.setRow(row);
        final long lo = record.getLong128Lo(descriptor.score);
        final long hi = record.getLong128Hi(descriptor.score);
        if (Uuid.isNull(lo, hi)) {
            return false;
        }
        record.setRow(previous);
        final long priorLo = record.getLong128Lo(descriptor.score);
        final long priorHi = record.getLong128Hi(descriptor.score);
        if (Uuid.isNull(priorLo, priorHi)) {
            return true;
        }
        final int cmp = Uuid.compare(hi, lo, priorHi, priorLo);
        return descriptor.max ? cmp > 0 : cmp < 0;
    }

    @Override
    public boolean addSelectionColumns(IntHashSet columns) {
        if (descriptor.key >= 0) {
            columns.add(descriptor.key);
        }
        if (descriptor.score >= 0) {
            columns.add(descriptor.score);
        }
        if (descriptor.valueIndex >= 0) {
            columns.add(descriptor.valueIndex);
        }
        return true;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return descriptor.columns;
    }

    @Override
    public SymbolTable getSymbolTable(int index) {
        return input.getSymbolTable(index);
    }

    @Override
    public SymbolTable newSymbolTable(int index) {
        return input.newSymbolTable(index);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long size, BatchOpen open) {
        this.input = input;
        if (groups != null) {
            groups.setMemoryTracker(open.getExecutionContext().getMemoryTracker());
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        record.of(null);
        return Misc.freeBestEffort(failure, groups);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    static final class Descriptor extends OperatorDescriptor<BatchTokenCandidates> {
        private final int columns;
        private final int valueIndex;
        private final int valueType;
        private final int targetType;
        private final int key;
        private final boolean max;
        private final long nullScore;
        private final int score;
        private final int scoreType;

        private Descriptor(int columns, int key, int score, int scoreType, boolean max, int valueIndex, int valueType, int targetType) {
            super(TRAITS);
            this.columns = columns;
            this.valueIndex = valueIndex;
            this.valueType = valueType;
            this.targetType = targetType;
            this.key = key;
            this.score = score;
            this.scoreType = scoreType;
            this.max = max;
            this.nullScore = scoreType == ColumnType.INT ? Numbers.INT_NULL : Numbers.LONG_NULL;
        }

        @Override
        BatchTokenCandidates build(ExecutionScope scope, int driver) {
            return new BatchTokenCandidates(this);
        }
    }
}
