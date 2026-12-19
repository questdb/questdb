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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Passes the input rows a set operation keeps, in input order. INTERSECT and EXCEPT read the right input into a set
 * of tuples on the first input batch, or at the end of an empty input, and keep a row by the membership of its tuple,
 * so the ALL forms emit each left row as often as it occurs; UNION, SELECT DISTINCT and the DISTINCT forms also keep
 * only the first occurrence of each tuple. Tuples compare by value: NULLs are equal, and SYMBOL columns compare by
 * their strings.
 */
public final class BatchSetFilter implements BatchOperator {
    private final Consumer<BatchView> addRightTuples = this::addRightTuples;
    private final BatchKeyPartitions.Action buildTuple = this::buildTuple;
    private final int columnCount;
    private final BatchKeyPartitions.Layout keyLayout;
    private final LongList mappingKeys = new LongList();
    private final SetOperationKind operation;
    // the hash partitions of a large input's tuples, built for an execution of several drivers
    private final @Nullable BatchKeyPartitions partitions;
    private final BatchKeyPartitions.Action probeTuple = this::probeTuple;
    private final BatchRecord record = new BatchRecord();
    private final @Nullable BatchSource right;
    private final Map tuples;
    private final RecordSink sink;
    private final int timestampIndex;
    private SymbolTableSource input;
    private boolean isPartitioned;
    private DirectIntList selected;
    private boolean isRightRead;
    private long timestamp;

    /**
     * The set operation over tuples of {@code layout}, of {@code columnCount} columns, which owns {@code right}, the right
     * input of INTERSECT and EXCEPT, null for UNION, whose input is both branches. {@code workers}: the drivers of the
     * execution, which build hash partitions of a large input's tuples.
     */
    BatchSetFilter(Layout layout, int columnCount, SetOperationKind operation, @Nullable BatchSource right, int workers) {
        this(layout, columnCount, operation, right, -1, workers);
    }

    /**
     * The SELECT DISTINCT over rows in the order of the timestamp at {@code timestampIndex}, which keeps the tuples of
     * one timestamp only, as tuples of different timestamps differ; -1 for rows in another order.
     */
    BatchSetFilter(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata metadata, int timestampIndex, int workers) {
        this(layout(configuration, asm, metadata, SetOperationKind.UNION), metadata.getColumnCount(), SetOperationKind.UNION, null, timestampIndex, workers);
    }

    private BatchSetFilter(Layout layout, int columnCount, SetOperationKind operation, @Nullable BatchSource right, int timestampIndex, int workers) {
        assert operation != SetOperationKind.UNION_ALL && (right == null) == (operation == SetOperationKind.UNION);
        this.operation = operation;
        this.right = right;
        this.timestampIndex = timestampIndex;
        this.columnCount = columnCount;
        sink = layout.sinks().get();
        keyLayout = layout.keys();
        partitions = timestampIndex < 0 && workers > 1 ? new BatchKeyPartitions(keyLayout, workers) : null;
        tuples = MapFactory.createUnorderedMap(keyLayout.configuration(), keyLayout.keys(), keyLayout.values(), true, false);
    }

    static Layout layout(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata metadata, SetOperationKind operation) {
        final int columnCount = metadata.getColumnCount();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final BitSet symbolsAsStrings = new BitSet();
        for (int i = 0; i < columnCount; i++) {
            final int type = metadata.getColumnType(i);
            if (ColumnType.isSymbol(type)) {
                keyTypes.add(ColumnType.STRING);
                symbolsAsStrings.set(i);
            } else {
                keyTypes.add(type);
            }
        }
        final EntityColumnFilter columns = new EntityColumnFilter();
        columns.of(columnCount);
        final Class<RecordSink> sink = RecordSinkFactory.getInstanceClass(configuration, asm, metadata, columns, null, null, symbolsAsStrings, null, null);
        final ArrayColumnTypes values = operation == SetOperationKind.INTERSECT
                ? new ArrayColumnTypes().add(ColumnType.BOOLEAN) : ArrayColumnTypes.EMPTY;
        return new Layout(() -> RecordSinkFactory.getInstance(sink, metadata, columns, null, null, symbolsAsStrings, null, null),
                new BatchKeyPartitions.Layout(configuration, keyTypes, values));
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, partitions);
        failure = Misc.freeBestEffort(failure, right);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (!isRightRead) {
            readRight();
        }
        final int rowCount = input.getRowCount();
        final BatchMapping selection = output.getIntList(0);
        selection.clear();
        if (isPartitioned) {
            if (selection.getCapacity() < rowCount) {
                selection.setCapacity(rowCount);
            }
            selection.setPos(rowCount);
            selected = selection;
            try {
                partitions.dispatch(input, record, sink, probeTuple);
            } finally {
                selected = null;
            }
            int kept = 0;
            for (int i = 0; i < rowCount; i++) {
                if (selection.get(i) != 0) {
                    selection.set(kept++, i);
                }
            }
            selection.setPos(kept);
        } else {
            record.of(input);
            for (int row = 0; row < rowCount; row++) {
                record.setRow(row);
                if (timestampIndex >= 0 && record.getTimestamp(timestampIndex) != timestamp) {
                    timestamp = record.getTimestamp(timestampIndex);
                    tuples.clear();
                }
                final MapKey key = tuples.withKey();
                sink.copy(record, key);
                if (passes(key, 0)) {
                    selection.add(row);
                }
            }
        }
        BatchFilter.select(input, selection, output, mappingKeys);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        // legacy reads the right input whatever the left one holds, so the right input's errors surface alike
        if (!isRightRead) {
            readRight();
        }
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        if (right != null) {
            right.beginOpen(open);
        }
        open.then(next -> {
            isPartitioned = partitions != null && partitions.open(executionContext, inputSize, right != null ? right.reportedSize() : 0);
            if (!isPartitioned) {
                tuples.setMemoryTracker(executionContext.getMemoryTracker());
                tuples.reopen();
            }
        });
        isRightRead = right == null;
        timestamp = Numbers.LONG_NULL;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (right != null) {
            failure = right.release(failure);
        }
        if (partitions != null) {
            failure = partitions.release(failure);
        }
        isPartitioned = false;
        failure = Misc.freeBestEffort(failure, tuples);
        mappingKeys.clear();
        input = null;
        return failure;
    }

    private void addRightTuples(BatchView batch) {
        if (isPartitioned) {
            partitions.start(batch, record, sink, buildTuple);
        } else {
            record.of(batch);
            for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                record.setRow(row);
                final MapKey key = tuples.withKey();
                sink.copy(record, key);
                buildTuple(row, key, 0);
            }
        }
    }

    private void buildTuple(int row, MapKey key, long hash) {
        final MapValue value = create(key, hash);
        if (operation == SetOperationKind.INTERSECT) {
            value.putBool(0, false);
        }
    }

    private MapValue create(MapKey key, long hash) {
        return isPartitioned ? key.createValue(hash) : key.createValue();
    }

    private boolean passes(MapKey key, long hash) {
        return passes(operation, key, hash, isPartitioned);
    }

    static boolean passes(SetOperationKind operation, MapKey key, long hash, boolean prehashed) {
        return switch (operation) {
            case UNION, EXCEPT -> (prehashed ? key.createValue(hash) : key.createValue()).isNew();
            case EXCEPT_ALL -> key.notFound();
            case INTERSECT_ALL -> !key.notFound();
            case INTERSECT -> {
                final MapValue value = key.findValue();
                if (value == null || value.getBool(0)) {
                    yield false;
                }
                value.putBool(0, true);
                yield true;
            }
            default -> throw new AssertionError(operation);
        };
    }

    private void probeTuple(int row, MapKey key, long hash) {
        selected.set(row, passes(key, hash) ? 1 : 0);
    }

    private void readRight() {
        assert right != null;
        if (!isPartitioned) {
            right.drain(addRightTuples);
        } else {
            partitions.drain(right, addRightTuples);
        }
        isRightRead = true;
    }

    record Layout(Supplier<RecordSink> sinks, BatchKeyPartitions.Layout keys) {
    }
}
