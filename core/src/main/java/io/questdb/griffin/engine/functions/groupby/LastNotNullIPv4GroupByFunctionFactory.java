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

package io.questdb.griffin.engine.functions.groupby;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;

public class LastNotNullIPv4GroupByFunctionFactory implements LastNotNullAggregate {
    @Override
    public int getGroupByFlags(@Transient ObjList<BoundExpression> args, BindCallContext bindContext) {
        return BoundExpression.SCALAR_STATE
                | BoundExpression.SELF_CONTAINED_STATE
                | BoundExpression.BATCH_COMPUTATION;
    }

    @Override
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_VALUE
                | GroupByFunction.SAMPLE_BY_FILL_NONE
                | GroupByFunction.SAMPLE_BY_FILL_NULL
                | GroupByFunction.SAMPLE_BY_FILL_PREVIOUS;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.IPv4;
    }

    @Override
    public String getSignature() {
        return "last_not_null(X)";
    }

    @Override
    public boolean isGroupBy() {
        return true;
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
        return new Func(args.getQuick(0));
    }

    private static class Func extends LastIPv4GroupByFunction {
        public Func(@NotNull Function arg) {
            super(arg);
        }

        @Override
        public void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId) {
            if (rowCount > 0) {
                long hi = dataAddr + (rowCount - 1) * 4L;
                long offset = rowCount - 1;
                for (; hi >= dataAddr; hi -= 4L) {
                    int value = Unsafe.getInt(hi);
                    if (value != Numbers.IPv4_NULL) {
                        long rowId = startRowId + offset;
                        long existingRowId = mapValue.getLong(valueIndex);
                        if (rowId > existingRowId || existingRowId == Numbers.LONG_NULL || mapValue.getIPv4(valueIndex + 1) == Numbers.IPv4_NULL) {
                            mapValue.putLong(valueIndex, rowId);
                            mapValue.putInt(valueIndex + 1, value);
                        }
                        break;
                    }
                    offset--;
                }
            }
        }

        @Override
        public void computeKeyedBatch(
                PageFrameMemoryRecord record,
                FlyweightPackedMapValue mapValue,
                long baseValueAddr,
                long batchAddr,
                long rowCount,
                long baseRowId
        ) {
            // setEmpty pre-seeds rowId = LONG_NULL and value = IPv4_NULL. Null input is
            // skipped; non-null input wins when the stored value is still null or has an
            // earlier rowId. The inherited LastIPv4 override takes the max rowId and writes
            // its value unconditionally, so a trailing NULL clobbers the real value.
            final long rowIdOffset = mapValue.getOffset(valueIndex);
            final long valueColumnOffset = mapValue.getOffset(valueIndex + 1);
            // Fast path: arg is a direct IPv4 column with data on the current frame.
            // Zero page address means a column top; fall through to the record-based path.
            final long argAddr = argColumnIndex >= 0 ? record.getPageAddress(argColumnIndex) : 0;
            if (argAddr != 0) {
                // Backwards: last-wins, so a forward scan would rewrite a key's entry for every
                // later non-null row. See GroupByFunction.computeKeyedBatch().
                for (long i = rowCount - 1; i >= 0; i--) {
                    final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                    final long rowIndex = Map.decodeBatchRowIndex(encoded);
                    final int value = Unsafe.getInt(argAddr + (rowIndex << 2));
                    // Mirror computeFirst semantics on new entries (write through even for
                    // null values) so the state matches what the per-row path produces.
                    if (value != Numbers.IPv4_NULL || Map.isNewBatchEntry(encoded)) {
                        final long entryBase = baseValueAddr + Map.decodeBatchOffset(encoded);
                        final long rowId = baseRowId + rowIndex;
                        final int existingValue = Unsafe.getInt(entryBase + valueColumnOffset);
                        if (existingValue == Numbers.IPv4_NULL || rowId > Unsafe.getLong(entryBase + rowIdOffset)) {
                            Unsafe.putLong(entryBase + rowIdOffset, rowId);
                            Unsafe.putInt(entryBase + valueColumnOffset, value);
                        }
                    }
                }
            } else {
                // Backwards for the same last-wins reason as the direct-column path above.
                for (long i = rowCount - 1; i >= 0; i--) {
                    final long encoded = Unsafe.getLong(batchAddr + (i << 3));
                    final long rowIndex = Map.decodeBatchRowIndex(encoded);
                    record.setRowIndex(rowIndex);
                    final int value = arg.getIPv4(record);
                    // Mirror computeFirst semantics on new entries (write through even for
                    // null values) so the state matches what the per-row path produces.
                    if (value != Numbers.IPv4_NULL || Map.isNewBatchEntry(encoded)) {
                        final long entryBase = baseValueAddr + Map.decodeBatchOffset(encoded);
                        final long rowId = baseRowId + rowIndex;
                        final int existingValue = Unsafe.getInt(entryBase + valueColumnOffset);
                        if (existingValue == Numbers.IPv4_NULL || rowId > Unsafe.getLong(entryBase + rowIdOffset)) {
                            Unsafe.putLong(entryBase + rowIdOffset, rowId);
                            Unsafe.putInt(entryBase + valueColumnOffset, value);
                        }
                    }
                }
            }
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            int val = arg.getIPv4(record);
            if (val != Numbers.IPv4_NULL) {
                if (mapValue.getIPv4(valueIndex + 1) == Numbers.IPv4_NULL || rowId > mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putInt(valueIndex + 1, val);
                }
            }
        }

        @Override
        public String getName() {
            return "last_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            int srcVal = srcValue.getIPv4(valueIndex + 1);
            if (srcVal == Numbers.IPv4_NULL) {
                return;
            }
            long srcRowId = srcValue.getLong(valueIndex);
            long destRowId = destValue.getLong(valueIndex);
            // Unlike first_not_null, no destRowId == LONG_NULL term is needed: a real srcRowId always exceeds an empty dest's LONG_NULL.
            if (srcRowId > destRowId || destValue.getIPv4(valueIndex + 1) == Numbers.IPv4_NULL) {
                destValue.putLong(valueIndex, srcRowId);
                destValue.putInt(valueIndex + 1, srcVal);
            }
        }
    }
}
