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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The directory of the partitions of a PARTITION BY: its key reads the PARTITION BY columns or expressions in order and finds the partition's value, one LONG, which a new partition takes from its
 * owner. A streamed window keeps the address of the partition's state record there, a materialized one the
 * partition's dense index. The map takes memory from the execution's tracker, from its open to its release.
 */
final class WindowPartitionKeys implements QuietCloseable {
    private final @Nullable VirtualRecord keys;
    private final int fixedColumn;
    private final int fixedShift;
    private final boolean intKey;
    private final Map map;
    private final @Nullable ObjList<MemoizerFunction> saved;
    private final RecordSink sink;

    private WindowPartitionKeys(CairoConfiguration configuration, ArrayColumnTypes keyTypes, RecordSink sink, @Nullable VirtualRecord keys, int directColumn,
                                @Nullable ObjList<MemoizerFunction> saved) {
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
     * PARTITION BY.
     */
    static @Nullable WindowPartitionKeys of(CairoConfiguration configuration, ExecutionScope scope, ObjList<BoundExpression> partitionBy,
                                            OutputSchema schema, RecordMetadata base) throws SqlException {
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
            return new WindowPartitionKeys(configuration, keyTypes, RecordSinkFactory.getInstance(configuration, scope.getAssembler(), base, columns), null, directColumn, null);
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
                final Function key = BatchExpression.recordFunction(expression, schema, base, scope.getFunctionInstantiator(),
                        scope.getExecutionContext(), saved);
                functions.add(key);
                if (i + 1 < partitionBy.size()) {
                    functions.setQuick(i, memoizeKey(expression, key, saved));
                }
                keyTypes.add(key.getType());
            }
            final EntityColumnFilter all = new EntityColumnFilter();
            all.of(functions.size());
            final RecordSink sink = RecordSinkFactory.getInstance(configuration, scope.getAssembler(), keyTypes, all);
            return new WindowPartitionKeys(configuration, keyTypes, sink, new VirtualRecord(functions), -1, saved);
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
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
        Misc.free(map);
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
        map.setMemoryTracker(context.getMemoryTracker());
        map.reopen();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, map);
        return keys == null ? failure : Function.cursorClosed(failure, keys.getFunctions());
    }

    /**
     * The value of the partition of {@code row}, new when the row is the partition's first.
     */
    MapValue valueOf(Record row) {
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
}
