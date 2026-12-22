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
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The directory of the partitions of a PARTITION BY: its key reads the PARTITION BY columns or expressions in order and
 * finds the partition's value, one LONG, which a new partition takes from its owner. A streamed window keeps the address
 * of the partition's state record there, a materialized one the partition's dense index. The map takes memory from the
 * execution's tracker, from its open to its release.
 * <p>
 * The directory reads stored columns from the row it looks up, see {@link #valueOf}. The Rust expression engine computes
 * expressions for a batch of rows at once, see {@link #prepare} and {@link #valueAt}. Where the rows that read a key or
 * their order decide its value, or it is a SYMBOL, whose functions keep a dictionary of their own, a function computes
 * it from the row the directory looks up.
 */
final class WindowPartitionKeys implements QuietCloseable {
    // the keys of a batch of rows, or null where the directory reads them from the row it looks up
    private final @Nullable KeyColumns columns;
    private final @Nullable VirtualRecord keys;
    private final int fixedColumn;
    private final int fixedShift;
    private final boolean intKey;
    private final Map map;
    private final @Nullable ObjList<MemoizerFunction> saved;
    private final RecordSink sink;

    private WindowPartitionKeys(CairoConfiguration configuration, ArrayColumnTypes keyTypes, RecordSink sink, @Nullable VirtualRecord keys,
                                @Nullable KeyColumns columns, int directColumn, @Nullable ObjList<MemoizerFunction> saved) {
        this.columns = columns;
        this.saved = saved;
        this.keys = keys;
        this.sink = sink;
        final int width = directColumn >= 0 ? ColumnType.sizeOf(keyTypes.getColumnType(0)) : 0;
        this.fixedColumn = width == Integer.BYTES || width == Long.BYTES ? directColumn : -1;
        this.fixedShift = width == Integer.BYTES ? 2 : 3;
        this.intKey = directColumn >= 0 && keyTypes.getColumnType(0) == ColumnType.INT;
        this.map = MapFactory.createUnorderedMap(configuration, keyTypes, new SingleColumnType(ColumnType.LONG), false, false);
    }

    /**
     * The directory of {@code partitionBy} over rows of {@code base}, which {@code schema} describes, or null for no
     * PARTITION BY. {@code readsByRow}: the window reads its inputs for one row after another.
     */
    static @Nullable WindowPartitionKeys of(CairoConfiguration configuration, ExecutionScope scope, ObjList<BoundExpression> partitionBy,
                                            boolean readsByRow, OutputSchema schema, RecordMetadata base) throws SqlException {
        if (partitionBy.size() == 0) {
            return null;
        }
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ListColumnFilter columns = new ListColumnFilter();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (!(partitionBy.getQuick(i) instanceof ColumnExpression column) || column.isCast()) {
                break;
            }
            final int index = schema.getColumnIndexById(column.getColumnId());
            assert index >= 0;
            columns.add(index + 1);
            keyTypes.add(base.getColumnType(index));
        }
        if (columns.size() == partitionBy.size()) {
            // The sink reads the input record's physical columns directly, in PARTITION BY order.
            final int directColumn = columns.size() == 1 ? columns.getColumnIndexFactored(0) : -1;
            return new WindowPartitionKeys(configuration, keyTypes, RecordSinkFactory.getInstance(configuration, scope.getAssembler(), base, columns), null, null,
                    directColumn, null);
        }
        if (!readsByRow && KeyColumns.computes(partitionBy)) {
            final KeyColumns computed = new KeyColumns(partitionBy, schema, scope);
            try {
                keyTypes.clear();
                for (int i = 0, n = partitionBy.size(); i < n; i++) {
                    final int source = computed.sources.getQuick(i);
                    keyTypes.add(source >= 0 ? base.getColumnType(source) : partitionBy.getQuick(i).getDataType());
                }
                return new WindowPartitionKeys(configuration, keyTypes, keySink(configuration, scope, keyTypes), null, computed, -1, null);
            } catch (Throwable th) {
                Misc.free(computed, th);
                throw th;
            }
        }
        keyTypes.clear();
        ObjList<MemoizerFunction> saved = null;
        for (int i = 0; i < partitionBy.size(); i++) {
            if (SqlExecutionRequirements.requiresLiveWalProgress(partitionBy.getQuick(i))) {
                saved = new ObjList<>();
                break;
            }
        }
        final ObjList<Function> functions = new ObjList<>(partitionBy.size());
        try {
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                final BoundExpression expression = partitionBy.getQuick(i);
                final Function key = scope.getFunctionInstantiator().instantiateBatchExpression(expression, schema, base, scope.getExecutionContext(), saved);
                functions.add(key);
                if (i + 1 < partitionBy.size()) {
                    functions.setQuick(i, memoizeKey(expression, key, saved));
                }
                keyTypes.add(key.getType());
            }
            return new WindowPartitionKeys(configuration, keyTypes, keySink(configuration, scope, keyTypes), new VirtualRecord(functions), null, -1, saved);
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    private static RecordSink keySink(CairoConfiguration configuration, ExecutionScope scope, ArrayColumnTypes keyTypes) {
        final EntityColumnFilter all = new EntityColumnFilter();
        all.of(keyTypes.getColumnCount());
        return RecordSinkFactory.getInstance(configuration, scope.getAssembler(), keyTypes, all);
    }

    /** A later key can suspend after this key already consumed its input. */
    static Function memoizeKey(BoundExpression expression, Function key, @Nullable ObjList<MemoizerFunction> saved) {
        if (saved != null && !(expression instanceof ColumnExpression) && !key.isConstant()) {
            final MemoizerFunction memo = MemoizerFunction.newInstance(key);
            if (memo != null) {
                saved.add(memo);
                return memo;
            }
        }
        return key;
    }

    @Override
    public void close() {
        if (keys != null) {
            Misc.freeObjList(keys.getFunctions());
        }
        Misc.free(columns);
        Misc.free(map);
    }

    /**
     * Whether the directory computes the keys of a batch of rows at once, which {@link #prepare} takes and
     * {@link #valueAt} looks up; otherwise {@link #valueOf} looks up any row.
     */
    boolean computesBatches() {
        return columns != null;
    }

    long contiguousIntKey(BatchView input) {
        return intKey ? contiguousKey(input) : 0;
    }

    long contiguousKey(BatchView input) {
        return fixedColumn < 0 ? 0 : input.getColumn(fixedColumn).contiguousAddress(fixedShift);
    }

    int keyShift() {
        return fixedShift;
    }

    void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        if (keys != null) {
            Function.init(keys.getFunctions(), symbols, context, null);
        }
        if (columns != null) {
            columns.open(symbols, context);
        }
        map.setMemoryTracker(context.getMemoryTracker());
        map.reopen();
    }

    /**
     * Computes the keys of the first {@code rowCount} rows of {@code input}.
     */
    void prepare(BatchView input, int rowCount) {
        assert columns != null;
        columns.compute(input, rowCount);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, map);
        if (columns != null) {
            failure = columns.release(failure);
        }
        return keys == null ? failure : Function.cursorClosed(failure, keys.getFunctions());
    }

    /**
     * As {@link #valueOf}, for row {@code row} of the batch {@link #prepare} took. A row whose key failed raises its error.
     */
    MapValue valueAt(int row) {
        assert columns != null;
        final Record computed = columns.at(row);
        final MapKey key = map.withKey();
        key.put(computed, sink);
        return key.createValue();
    }

    /**
     * The value of the partition of {@code row}, new when the row is the partition's first.
     */
    MapValue valueOf(Record row) {
        assert columns == null;
        final MapKey key = map.withKey();
        if (keys == null) {
            key.put(row, sink);
        } else {
            keys.of(row);
            key.put(keys, sink);
            if (saved != null) {
                for (int i = 0; i < saved.size(); i++) {
                    saved.getQuick(i).clearMemo();
                }
            }
        }
        return key.createValue();
    }

    /**
     * The keys of a batch of rows as columns: the columns of the input that PARTITION BY reads as they are, and those the
     * Rust expression engine computes from the input.
     */
    private static final class KeyColumns implements QuietCloseable {
        private final BatchView columns;
        // the failure that stopped the evaluation before a row's keys, no error of a key
        private final AsyncQueryErrorState error = new AsyncQueryErrorState();
        private final BatchRecord record = new BatchRecord();
        // by key, the column of the input it reads, or -1 - i for the value of expression i of the state
        private final IntList sources;
        private final NativeExpressionState state;
        private boolean isOpen;
        // the rows of the batch before that failure
        private int rowCount;

        private KeyColumns(ObjList<BoundExpression> partitionBy, OutputSchema schema, ExecutionScope scope) throws SqlException {
            final int count = partitionBy.size();
            final ObjList<BoundExpression> computed = new ObjList<>(count);
            this.sources = new IntList(count);
            for (int i = 0; i < count; i++) {
                if (isStored(partitionBy.getQuick(i))) {
                    sources.add(schema.getColumnIndexById(((ColumnExpression) partitionBy.getQuick(i)).getColumnId()));
                } else {
                    computed.add(partitionBy.getQuick(i));
                    sources.add(-computed.size());
                }
            }
            this.columns = new BatchView(count);
            this.state = NativeExpression.newState(computed, null, schema, scope.getFunctionInstantiator(), scope.getExecutionContext());
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeBestEffort(release(null), state);
            failure = Misc.freeBestEffort(failure, columns);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
        }

        /**
         * Whether a batch computes every key of {@code partitionBy} that is not a column of the input.
         */
        private static boolean computes(ObjList<BoundExpression> partitionBy) {
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                if (!isStored(partitionBy.getQuick(i)) && !AggregateRows.isProjected(partitionBy.getQuick(i))) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isStored(BoundExpression key) {
            return key instanceof ColumnExpression column && !column.isCast();
        }

        private Record at(int row) {
            if (row >= rowCount) {
                throw error.buildException();
            }
            record.setRow(row);
            return record;
        }

        private void compute(BatchView input, int count) {
            error.clear();
            rowCount = state.evaluate(input, count, error);
            for (int i = 0, n = sources.size(); i < n; i++) {
                final int source = sources.getQuick(i);
                if (source >= 0) {
                    columns.getColumn(i).copyFrom(input.getColumn(source));
                } else {
                    state.publish(-source - 1, rowCount, columns.getColumn(i));
                }
            }
            columns.setRowCount(rowCount);
            record.of(columns);
        }

        private void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            // an open that a wait interrupted runs again
            if (!isOpen) {
                state.open(symbols, context);
                isOpen = true;
            }
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            error.clear();
            isOpen = false;
            record.of(null);
            return state.release(columns.release(failure));
        }
    }
}
