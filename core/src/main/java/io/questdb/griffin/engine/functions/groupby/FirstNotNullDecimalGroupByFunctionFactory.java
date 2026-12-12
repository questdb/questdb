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
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class FirstNotNullDecimalGroupByFunctionFactory implements FirstNotNullAggregate {

    @Override
    public int getGroupByFlags(@Transient ObjList<BoundExpression> args, BindCallContext bindContext) {
        return BoundExpression.SCALAR_STATE | BoundExpression.SELF_CONTAINED_STATE;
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
        return argTypes.getQuick(0);
    }

    @Override
    public String getSignature() {
        return "first_not_null(Ξ)";
    }

    @Override
    public boolean isGroupBy() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function func = args.getQuick(0);
        return switch (ColumnType.tagOf(func.getType())) {
            case ColumnType.DECIMAL8 -> new Decimal8Func(func);
            case ColumnType.DECIMAL16 -> new Decimal16Func(func);
            case ColumnType.DECIMAL32 -> new Decimal32Func(func);
            case ColumnType.DECIMAL64 -> new Decimal64Func(func);
            case ColumnType.DECIMAL128 -> new Decimal128Func(func);
            default -> new Decimal256Func(func);
        };
    }

    private static class Decimal128Func extends FirstDecimalGroupByFunctionFactory.FirstLastDecimal128Func {
        private final Decimal128 storedValue = new Decimal128();

        public Decimal128Func(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            arg.getDecimal128(record, decimal128);
            if (!decimal128.isNull()) {
                // Read the stored value into a separate buffer so decimal128 keeps the arg
                // value, letting the winning branch store it without re-reading arg.
                mapValue.getDecimal128(valueIndex + 1, storedValue);
                if (storedValue.isNull() || rowId < mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putDecimal128(valueIndex + 1, decimal128);
                }
            }
        }

        @Override
        public String getName() {
            return "first_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            srcValue.getDecimal128(valueIndex + 1, decimal128);
            if (!decimal128.isNull()) {
                final long srcRowId = srcValue.getLong(valueIndex);
                final long destRowId = destValue.getLong(valueIndex);
                // srcRowId is non-null at this point since we know that the value is non-null
                destValue.getDecimal128(valueIndex + 1, decimal128);
                if (srcRowId < destRowId || destRowId == Numbers.LONG_NULL || decimal128.isNull()) {
                    destValue.putLong(valueIndex, srcRowId);
                    srcValue.getDecimal128(valueIndex + 1, decimal128);
                    destValue.putDecimal128(valueIndex + 1, decimal128);
                }
            }
        }
    }

    private static class Decimal16Func extends FirstDecimalGroupByFunctionFactory.FirstLastDecimal16Func {

        public Decimal16Func(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            final short value = arg.getDecimal16(record);
            if (value != Decimals.DECIMAL16_NULL) {
                if (mapValue.getDecimal16(valueIndex + 1) == Decimals.DECIMAL16_NULL || rowId < mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putShort(valueIndex + 1, value);
                }
            }
        }

        @Override
        public String getName() {
            return "first_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            final short srcVal = srcValue.getDecimal16(valueIndex + 1);
            if (srcVal != Decimals.DECIMAL16_NULL) {
                final long srcRowId = srcValue.getLong(valueIndex);
                final long destRowId = destValue.getLong(valueIndex);
                // srcRowId is non-null at this point since we know that the value is non-null
                if (srcRowId < destRowId || destRowId == Numbers.LONG_NULL || destValue.getDecimal16(valueIndex + 1) == Decimals.DECIMAL16_NULL) {
                    destValue.putLong(valueIndex, srcRowId);
                    destValue.putShort(valueIndex + 1, srcVal);
                }
            }
        }
    }

    private static class Decimal256Func extends FirstDecimalGroupByFunctionFactory.FirstLastDecimal256Func {
        private final Decimal256 storedValue = new Decimal256();

        public Decimal256Func(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            arg.getDecimal256(record, decimal256);
            if (!decimal256.isNull()) {
                // Read the stored value into a separate buffer so decimal256 keeps the arg
                // value, letting the winning branch store it without re-reading arg.
                mapValue.getDecimal256(valueIndex + 1, storedValue);
                if (storedValue.isNull() || rowId < mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putDecimal256(valueIndex + 1, decimal256);
                }
            }
        }

        @Override
        public String getName() {
            return "first_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            srcValue.getDecimal256(valueIndex + 1, decimal256);
            if (!decimal256.isNull()) {
                final long srcRowId = srcValue.getLong(valueIndex);
                final long destRowId = destValue.getLong(valueIndex);
                // srcRowId is non-null at this point since we know that the value is non-null
                destValue.getDecimal256(valueIndex + 1, decimal256);
                if (srcRowId < destRowId || destRowId == Numbers.LONG_NULL || decimal256.isNull()) {
                    destValue.putLong(valueIndex, srcRowId);
                    srcValue.getDecimal256(valueIndex + 1, decimal256);
                    destValue.putDecimal256(valueIndex + 1, decimal256);
                }
            }
        }
    }

    private static class Decimal32Func extends FirstDecimalGroupByFunctionFactory.FirstLastDecimal32Func {

        public Decimal32Func(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            final int value = arg.getDecimal32(record);
            if (value != Decimals.DECIMAL32_NULL) {
                if (mapValue.getDecimal32(valueIndex + 1) == Decimals.DECIMAL32_NULL || rowId < mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putInt(valueIndex + 1, value);
                }
            }
        }

        @Override
        public String getName() {
            return "first_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            final int srcVal = srcValue.getDecimal32(valueIndex + 1);
            if (srcVal != Decimals.DECIMAL32_NULL) {
                final long srcRowId = srcValue.getLong(valueIndex);
                final long destRowId = destValue.getLong(valueIndex);
                // srcRowId is non-null at this point since we know that the value is non-null
                if (srcRowId < destRowId || destRowId == Numbers.LONG_NULL || destValue.getDecimal32(valueIndex + 1) == Decimals.DECIMAL32_NULL) {
                    destValue.putLong(valueIndex, srcRowId);
                    destValue.putInt(valueIndex + 1, srcVal);
                }
            }
        }
    }

    private static class Decimal64Func extends FirstDecimalGroupByFunctionFactory.FirstLastDecimal64Func {

        public Decimal64Func(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            final long value = arg.getDecimal64(record);
            if (!Decimal64.isNull(value)) {
                if (Decimal64.isNull(mapValue.getDecimal64(valueIndex + 1)) || rowId < mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putLong(valueIndex + 1, value);
                }
            }
        }

        @Override
        public String getName() {
            return "first_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            final long srcVal = srcValue.getDecimal64(valueIndex + 1);
            if (!Decimal64.isNull(srcVal)) {
                final long srcRowId = srcValue.getLong(valueIndex);
                final long destRowId = destValue.getLong(valueIndex);
                // srcRowId is non-null at this point since we know that the value is non-null
                if (srcRowId < destRowId || destRowId == Numbers.LONG_NULL || Decimal64.isNull(destValue.getDecimal64(valueIndex + 1))) {
                    destValue.putLong(valueIndex, srcRowId);
                    destValue.putLong(valueIndex + 1, srcVal);
                }
            }
        }
    }

    private static class Decimal8Func extends FirstDecimalGroupByFunctionFactory.FirstLastDecimal8Func {

        public Decimal8Func(Function arg) {
            super(arg);
        }

        @Override
        public void computeNext(MapValue mapValue, Record record, long rowId) {
            final byte value = arg.getDecimal8(record);
            if (value != Decimals.DECIMAL8_NULL) {
                if (mapValue.getDecimal8(valueIndex + 1) == Decimals.DECIMAL8_NULL || rowId < mapValue.getLong(valueIndex)) {
                    mapValue.putLong(valueIndex, rowId);
                    mapValue.putByte(valueIndex + 1, value);
                }
            }
        }

        @Override
        public String getName() {
            return "first_not_null";
        }

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            final byte srcVal = srcValue.getDecimal8(valueIndex + 1);
            if (srcVal != Decimals.DECIMAL8_NULL) {
                final long srcRowId = srcValue.getLong(valueIndex);
                final long destRowId = destValue.getLong(valueIndex);
                // srcRowId is non-null at this point since we know that the value is non-null
                if (srcRowId < destRowId || destRowId == Numbers.LONG_NULL || destValue.getDecimal8(valueIndex + 1) == Decimals.DECIMAL8_NULL) {
                    destValue.putLong(valueIndex, srcRowId);
                    destValue.putByte(valueIndex + 1, srcVal);
                }
            }
        }
    }
}
