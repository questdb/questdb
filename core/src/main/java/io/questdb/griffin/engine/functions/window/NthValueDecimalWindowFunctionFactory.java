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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.lv.LiveViewCheckpointRangeRingStateReader;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewSnapshotKeyCodec;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

public class NthValueDecimalWindowFunctionFactory extends AbstractWindowFunctionFactory {

    public static final String NAME = "nth_value";
    private static final ArrayColumnTypes NTH_VALUE_DECIMAL128_TYPES;
    // Live-view anchored-unbounded layout (value at native width + row count) plus
    // a trailing tombstone slot. The anchored-unbounded shape is the only one with
    // newCompactionScratch + the count==0 re-anchor sentinel.
    private static final ArrayColumnTypes NTH_VALUE_DECIMAL128_TYPES_LV;
    private static final ArrayColumnTypes NTH_VALUE_DECIMAL256_TYPES;
    private static final ArrayColumnTypes NTH_VALUE_DECIMAL256_TYPES_LV;
    private static final ArrayColumnTypes NTH_VALUE_DECIMAL64_TYPES;
    private static final ArrayColumnTypes NTH_VALUE_DECIMAL64_TYPES_LV;
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_RANGE_TYPES;
    // Live-view RANGE layout shared by every width: the five bookkeeping longs
    // (frameSize, startOffset, size, capacity, firstIdx) plus a trailing tombstone
    // slot. Width-independent (the decimal values live in the native ring).
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV;
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_ROWS_TYPES;
    // Live-view bounded-ROWS layout shared by every width: [loIdx, startOffset,
    // count] plus a trailing tombstone slot. Width-independent (values in the ring).
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV;
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL128_TYPES;
    // Live-view unbounded-ROWS layout (count + locked value at native width) plus a
    // trailing tombstone slot; O(1) state, no native buffer.
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL256_TYPES;
    private static final ArrayColumnTypes NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES;
    private static final String SIGNATURE = NAME + "(ΞL)";

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        WindowContext windowContext = sqlExecutionContext.getWindowContext();
        windowContext.validate(position, supportNullsDesc());

        final int argType = args.get(0).getType();
        final int tag = ColumnType.tagOf(argType);

        Function nFunc = args.get(1);
        if (!nFunc.isConstant()) {
            throw SqlException.$(argPositions.getQuick(1), "n must be a constant");
        }
        long nLong = nFunc.getLong(null);
        if (nFunc.isNullConstant() || nLong == Numbers.LONG_NULL || nLong == Numbers.INT_NULL) {
            throw SqlException.$(argPositions.getQuick(1), "n cannot be NULL");
        }
        if (nLong <= 0 || nLong > Integer.MAX_VALUE) {
            throw SqlException.$(argPositions.getQuick(1), "n must be a positive integer");
        }
        int n = (int) nLong;

        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (rowsHi < rowsLo) {
            boolean isRange = windowContext.getFramingMode() == WindowExpression.FRAMING_RANGE;
            VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();
            final Function result = switch (tag) {
                case ColumnType.DECIMAL8 ->
                        new Decimal8NullFunction(args.get(0), NAME, rowsLo, rowsHi, isRange, partitionByRecord, argType);
                case ColumnType.DECIMAL16 ->
                        new Decimal16NullFunction(args.get(0), NAME, rowsLo, rowsHi, isRange, partitionByRecord, argType);
                case ColumnType.DECIMAL32 ->
                        new Decimal32NullFunction(args.get(0), NAME, rowsLo, rowsHi, isRange, partitionByRecord, argType);
                case ColumnType.DECIMAL64 ->
                        new Decimal64NullFunction(args.get(0), NAME, rowsLo, rowsHi, isRange, partitionByRecord, argType);
                case ColumnType.DECIMAL128 ->
                        new Decimal128NullFunction(args.get(0), NAME, rowsLo, rowsHi, isRange, partitionByRecord, argType);
                default ->
                        new Decimal256NullFunction(args.get(0), NAME, rowsLo, rowsHi, isRange, partitionByRecord, argType);
            };
            Misc.free(nFunc);
            return result;
        }

        final Function result = switch (tag) {
            case ColumnType.DECIMAL8 -> newInstanceDecimal8(position, args, configuration, windowContext, n, argType);
            case ColumnType.DECIMAL16 -> newInstanceDecimal16(position, args, configuration, windowContext, n, argType);
            case ColumnType.DECIMAL32 -> newInstanceDecimal32(position, args, configuration, windowContext, n, argType);
            case ColumnType.DECIMAL64 -> newInstanceDecimal64(position, args, configuration, windowContext, n, argType);
            case ColumnType.DECIMAL128 ->
                    newInstanceDecimal128(position, args, configuration, windowContext, n, argType);
            case ColumnType.DECIMAL256 ->
                    newInstanceDecimal256(position, args, configuration, windowContext, n, argType);
            default ->
                    throw SqlException.$(argPositions.getQuick(0), "nth_value is not yet implemented for ").put(ColumnType.nameOf(tag));
        };
        Misc.free(nFunc);
        return result;
    }

    private Function newInstanceDecimal128(
            int position,
            ObjList<Function> args,
            CairoConfiguration configuration,
            WindowContext windowContext,
            int n,
            int argType
    ) throws SqlException {
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (windowContext.getFramingMode() == WindowExpression.FRAMING_ROWS) {
            if (rowsLo != Long.MIN_VALUE && Math.abs(rowsLo) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsLoKindPos(), "frame start exceeds maximum supported size");
            }
            if (rowsHi != Long.MAX_VALUE && Math.abs(rowsHi) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsHiKindPos(), "frame end exceeds maximum supported size");
            }
        }

        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL128_TYPES);
                    try {
                        return new Decimal128NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL128_TYPES_LV : NTH_VALUE_DECIMAL128_TYPES);
                    try {
                        return new Decimal128NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, true, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV : NTH_VALUE_OVER_PARTITION_RANGE_TYPES);
                    final int initialBufferSize = configuration.getSqlWindowInitialRangeBufferSize();
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal128NthValueOverPartitionRangeFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, initialBufferSize, timestampIndex, n, argType, partitionByKeyTypes, liveView,
                                configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL128_TYPES_LV : NTH_VALUE_DECIMAL128_TYPES);
                    try {
                        return new Decimal128NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, false, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal128NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL128_TYPES);
                    try {
                        return new Decimal128NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE) {
                    // An unbounded frame start carries no live-view layout: the parser
                    // turns the shape away at CREATE, so this arm never checkpoints.
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL128_TYPES);
                    try {
                        return new Decimal128NthValueOverPartitionRowsFrameUnboundedFunction(map, partitionByRecord, partitionBySink, rowsHi, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV : NTH_VALUE_OVER_PARTITION_ROWS_TYPES);
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal128NthValueOverPartitionRowsFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, n, argType, partitionByKeyTypes, liveView);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        } else {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new Decimal128NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal128NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal128NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    return new Decimal128NthValueOverRangeFrameFunction(rowsLo, rowsHi, args.get(0), configuration, timestampIndex, n, argType);
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal128NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal128NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal128NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE) {
                    return new Decimal128NthValueOverRowsFrameUnboundedFunction(args.get(0), rowsHi, n, argType);
                } else {
                    MemoryARW mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    try {
                        return new Decimal128NthValueOverRowsFrameFunction(args.get(0), rowsLo, rowsHi, mem, n, argType);
                    } catch (Throwable t) {
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    private Function newInstanceDecimal16(
            int position,
            ObjList<Function> args,
            CairoConfiguration configuration,
            WindowContext windowContext,
            int n,
            int argType
    ) throws SqlException {
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (windowContext.getFramingMode() == WindowExpression.FRAMING_ROWS) {
            if (rowsLo != Long.MIN_VALUE && Math.abs(rowsLo) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsLoKindPos(), "frame start exceeds maximum supported size");
            }
            if (rowsHi != Long.MAX_VALUE && Math.abs(rowsHi) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsHiKindPos(), "frame end exceeds maximum supported size");
            }
        }

        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal16NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal16NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, true, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV : NTH_VALUE_OVER_PARTITION_RANGE_TYPES);
                    final int initialBufferSize = configuration.getSqlWindowInitialRangeBufferSize();
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal16NthValueOverPartitionRangeFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, initialBufferSize, timestampIndex, n, argType, partitionByKeyTypes, liveView,
                                configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal16NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, false, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal16NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal16NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE) {
                    // An unbounded frame start carries no live-view layout: the parser
                    // turns the shape away at CREATE, so this arm never checkpoints.
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES);
                    try {
                        return new Decimal16NthValueOverPartitionRowsFrameUnboundedFunction(map, partitionByRecord, partitionBySink, rowsHi, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV : NTH_VALUE_OVER_PARTITION_ROWS_TYPES);
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal16NthValueOverPartitionRowsFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, n, argType, partitionByKeyTypes, liveView);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        } else {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new Decimal16NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal16NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal16NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    return new Decimal16NthValueOverRangeFrameFunction(rowsLo, rowsHi, args.get(0), configuration, timestampIndex, n, argType);
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal16NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal16NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal16NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE) {
                    return new Decimal16NthValueOverRowsFrameUnboundedFunction(args.get(0), rowsHi, n, argType);
                } else {
                    MemoryARW mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    try {
                        return new Decimal16NthValueOverRowsFrameFunction(args.get(0), rowsLo, rowsHi, mem, n, argType);
                    } catch (Throwable t) {
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    private Function newInstanceDecimal256(
            int position,
            ObjList<Function> args,
            CairoConfiguration configuration,
            WindowContext windowContext,
            int n,
            int argType
    ) throws SqlException {
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (windowContext.getFramingMode() == WindowExpression.FRAMING_ROWS) {
            if (rowsLo != Long.MIN_VALUE && Math.abs(rowsLo) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsLoKindPos(), "frame start exceeds maximum supported size");
            }
            if (rowsHi != Long.MAX_VALUE && Math.abs(rowsHi) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsHiKindPos(), "frame end exceeds maximum supported size");
            }
        }

        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL256_TYPES);
                    try {
                        return new Decimal256NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL256_TYPES_LV : NTH_VALUE_DECIMAL256_TYPES);
                    try {
                        return new Decimal256NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, true, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV : NTH_VALUE_OVER_PARTITION_RANGE_TYPES);
                    final int initialBufferSize = configuration.getSqlWindowInitialRangeBufferSize();
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal256NthValueOverPartitionRangeFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, initialBufferSize, timestampIndex, n, argType, partitionByKeyTypes, liveView,
                                configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL256_TYPES_LV : NTH_VALUE_DECIMAL256_TYPES);
                    try {
                        return new Decimal256NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, false, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal256NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL256_TYPES);
                    try {
                        return new Decimal256NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE) {
                    // An unbounded frame start carries no live-view layout: the parser
                    // turns the shape away at CREATE, so this arm never checkpoints.
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL256_TYPES);
                    try {
                        return new Decimal256NthValueOverPartitionRowsFrameUnboundedFunction(map, partitionByRecord, partitionBySink, rowsHi, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV : NTH_VALUE_OVER_PARTITION_ROWS_TYPES);
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal256NthValueOverPartitionRowsFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, n, argType, partitionByKeyTypes, liveView);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        } else {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new Decimal256NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal256NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal256NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    return new Decimal256NthValueOverRangeFrameFunction(rowsLo, rowsHi, args.get(0), configuration, timestampIndex, n, argType);
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal256NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal256NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal256NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE) {
                    return new Decimal256NthValueOverRowsFrameUnboundedFunction(args.get(0), rowsHi, n, argType);
                } else {
                    MemoryARW mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    try {
                        return new Decimal256NthValueOverRowsFrameFunction(args.get(0), rowsLo, rowsHi, mem, n, argType);
                    } catch (Throwable t) {
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    private Function newInstanceDecimal32(
            int position,
            ObjList<Function> args,
            CairoConfiguration configuration,
            WindowContext windowContext,
            int n,
            int argType
    ) throws SqlException {
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (windowContext.getFramingMode() == WindowExpression.FRAMING_ROWS) {
            if (rowsLo != Long.MIN_VALUE && Math.abs(rowsLo) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsLoKindPos(), "frame start exceeds maximum supported size");
            }
            if (rowsHi != Long.MAX_VALUE && Math.abs(rowsHi) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsHiKindPos(), "frame end exceeds maximum supported size");
            }
        }

        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal32NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal32NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, true, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV : NTH_VALUE_OVER_PARTITION_RANGE_TYPES);
                    final int initialBufferSize = configuration.getSqlWindowInitialRangeBufferSize();
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal32NthValueOverPartitionRangeFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, initialBufferSize, timestampIndex, n, argType, partitionByKeyTypes, liveView,
                                configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal32NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, false, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal32NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal32NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE) {
                    // An unbounded frame start carries no live-view layout: the parser
                    // turns the shape away at CREATE, so this arm never checkpoints.
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES);
                    try {
                        return new Decimal32NthValueOverPartitionRowsFrameUnboundedFunction(map, partitionByRecord, partitionBySink, rowsHi, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV : NTH_VALUE_OVER_PARTITION_ROWS_TYPES);
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal32NthValueOverPartitionRowsFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, n, argType, partitionByKeyTypes, liveView);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        } else {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new Decimal32NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal32NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal32NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    return new Decimal32NthValueOverRangeFrameFunction(rowsLo, rowsHi, args.get(0), configuration, timestampIndex, n, argType);
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal32NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal32NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal32NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE) {
                    return new Decimal32NthValueOverRowsFrameUnboundedFunction(args.get(0), rowsHi, n, argType);
                } else {
                    MemoryARW mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    try {
                        return new Decimal32NthValueOverRowsFrameFunction(args.get(0), rowsLo, rowsHi, mem, n, argType);
                    } catch (Throwable t) {
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    private Function newInstanceDecimal64(
            int position,
            ObjList<Function> args,
            CairoConfiguration configuration,
            WindowContext windowContext,
            int n,
            int argType
    ) throws SqlException {
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();

        if (windowContext.getFramingMode() == WindowExpression.FRAMING_ROWS) {
            if (rowsLo != Long.MIN_VALUE && Math.abs(rowsLo) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsLoKindPos(), "frame start exceeds maximum supported size");
            }
            if (rowsHi != Long.MAX_VALUE && Math.abs(rowsHi) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsHiKindPos(), "frame end exceeds maximum supported size");
            }
        }

        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal64NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal64NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, true, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV : NTH_VALUE_OVER_PARTITION_RANGE_TYPES);
                    final int initialBufferSize = configuration.getSqlWindowInitialRangeBufferSize();
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal64NthValueOverPartitionRangeFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, initialBufferSize, timestampIndex, n, argType, partitionByKeyTypes, liveView,
                                configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal64NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, false, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal64NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal64NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE) {
                    // An unbounded frame start carries no live-view layout: the parser
                    // turns the shape away at CREATE, so this arm never checkpoints.
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES);
                    try {
                        return new Decimal64NthValueOverPartitionRowsFrameUnboundedFunction(map, partitionByRecord, partitionBySink, rowsHi, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV : NTH_VALUE_OVER_PARTITION_ROWS_TYPES);
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal64NthValueOverPartitionRowsFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, n, argType, partitionByKeyTypes, liveView);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        } else {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new Decimal64NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal64NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal64NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    return new Decimal64NthValueOverRangeFrameFunction(rowsLo, rowsHi, args.get(0), configuration, timestampIndex, n, argType);
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal64NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal64NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal64NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE) {
                    return new Decimal64NthValueOverRowsFrameUnboundedFunction(args.get(0), rowsHi, n, argType);
                } else {
                    MemoryARW mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    try {
                        return new Decimal64NthValueOverRowsFrameFunction(args.get(0), rowsLo, rowsHi, mem, n, argType);
                    } catch (Throwable t) {
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    private Function newInstanceDecimal8(
            int position,
            ObjList<Function> args,
            CairoConfiguration configuration,
            WindowContext windowContext,
            int n,
            int argType
    ) throws SqlException {
        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (windowContext.getFramingMode() == WindowExpression.FRAMING_ROWS) {
            if (rowsLo != Long.MIN_VALUE && Math.abs(rowsLo) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsLoKindPos(), "frame start exceeds maximum supported size");
            }
            if (rowsHi != Long.MAX_VALUE && Math.abs(rowsHi) > Integer.MAX_VALUE) {
                throw SqlException.$(windowContext.getRowsHiKindPos(), "frame end exceeds maximum supported size");
            }
        }

        int framingMode = windowContext.getFramingMode();
        RecordSink partitionBySink = windowContext.getPartitionBySink();
        ColumnTypes partitionByKeyTypes = windowContext.getPartitionByKeyTypes();
        VirtualRecord partitionByRecord = windowContext.getPartitionByRecord();

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal8NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal8NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, true, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV : NTH_VALUE_OVER_PARTITION_RANGE_TYPES);
                    final int initialBufferSize = configuration.getSqlWindowInitialRangeBufferSize();
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal8NthValueOverPartitionRangeFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, initialBufferSize, timestampIndex, n, argType, partitionByKeyTypes, liveView,
                                configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_DECIMAL64_TYPES_LV : NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal8NthValueOverUnboundedPartitionFrameFunction(map, partitionByRecord, partitionBySink, args.get(0), n, false, argType, partitionByKeyTypes, liveView, configuration);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal8NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes, NTH_VALUE_DECIMAL64_TYPES);
                    try {
                        return new Decimal8NthValueOverPartitionFunction(map, partitionByRecord, partitionBySink, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else if (rowsLo == Long.MIN_VALUE) {
                    // An unbounded frame start carries no live-view layout: the parser
                    // turns the shape away at CREATE, so this arm never checkpoints.
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES);
                    try {
                        return new Decimal8NthValueOverPartitionRowsFrameUnboundedFunction(map, partitionByRecord, partitionBySink, rowsHi, args.get(0), n, argType);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                } else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(configuration, partitionByKeyTypes,
                            liveView ? NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV : NTH_VALUE_OVER_PARTITION_ROWS_TYPES);
                    MemoryARW mem;
                    try {
                        mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    } catch (Throwable t) {
                        Misc.free(map);
                        throw t;
                    }
                    try {
                        return new Decimal8NthValueOverPartitionRowsFrameFunction(map, partitionByRecord, partitionBySink,
                                rowsLo, rowsHi, args.get(0), mem, n, argType, partitionByKeyTypes, liveView);
                    } catch (Throwable t) {
                        Misc.free(map);
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        } else {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                if (!windowContext.isOrdered() && windowContext.isDefaultFrame()) {
                    return new Decimal8NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal8NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal8NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }
                    int timestampIndex = windowContext.getTimestampIndex();
                    return new Decimal8NthValueOverRangeFrameFunction(rowsLo, rowsHi, args.get(0), configuration, timestampIndex, n, argType);
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new Decimal8NthValueOverWholeResultSetFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new Decimal8NthValueOverUnboundedRowsFrameFunction(args.get(0), n, argType);
                } else if (rowsLo == 0 && rowsHi == 0) {
                    return new Decimal8NthValueOverCurrentRowFunction(args.get(0), n, argType);
                } else if (rowsLo == Long.MIN_VALUE) {
                    return new Decimal8NthValueOverRowsFrameUnboundedFunction(args.get(0), rowsHi, n, argType);
                } else {
                    MemoryARW mem = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
                    try {
                        return new Decimal8NthValueOverRowsFrameFunction(args.get(0), rowsLo, rowsHi, mem, n, argType);
                    } catch (Throwable t) {
                        Misc.free(mem);
                        throw t;
                    }
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    static class Decimal128NthValueOverCurrentRowFunction extends BaseWindowFunction {

        private final int n;
        private final int type;
        private final Decimal128 value = new Decimal128();

        Decimal128NthValueOverCurrentRowFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            if (n == 1) {
                arg.getDecimal128(record, value);
            } else {
                value.ofRawNull();
            }
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(value);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHigh());
            Unsafe.putLong(addr + Long.BYTES, value.getLow());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    static class Decimal128NthValueOverPartitionFunction extends BasePartitionedWindowFunction {

        private final int n;
        private final Decimal128 scratch = new Decimal128();
        private final int type;

        public Decimal128NthValueOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, int type) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            if (value.isNew()) {
                if (n == 1) {
                    arg.getDecimal128(record, scratch);
                    value.putDecimal128(0, scratch);
                } else {
                    scratch.ofRawNull();
                    value.putDecimal128(0, scratch);
                }
                value.putLong(1, 1);
            } else {
                long count = value.getLong(1) + 1;
                value.putLong(1, count);
                if (count == n) {
                    arg.getDecimal128(record, scratch);
                    value.putDecimal128(0, scratch);
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            assert value != null;
            value.getDecimal128(0, scratch);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, scratch.getHigh());
            Unsafe.putLong(addr + Long.BYTES, scratch.getLow());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }
    }

    public static class Decimal128NthValueOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction {

        protected static final int RECORD_SIZE = Long.BYTES + 16;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        protected final CairoConfiguration configuration;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final int initialBufferSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final Decimal128 nthValue = new Decimal128();
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        protected final Decimal128 scratch = new Decimal128();
        protected final int timestampIndex;
        protected final int type;

        public Decimal128NthValueOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            this.n = n;
            this.configuration = configuration;
            this.frameIncludesCurrentValue = rangeHi == 0;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The two indices name the value
         * layout {@link #computeNext(Record)} reads back: slot 1 is the ring's start offset,
         * slot 3 its capacity, with the frame size ahead of them at slot 0. {@code nth_value}
         * has no IGNORE NULLS spelling, so no subclass shifts the pair.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 1, 3, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;
            long timestamp = record.getTimestamp(timestampIndex);
            arg.getDecimal128(record, scratch);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;
                memory.putLong(startOffset, timestamp);
                memory.putDecimal128(startOffset + Long.BYTES, scratch.getHigh(), scratch.getLow());
                size = 1;
                if (frameIncludesCurrentValue) {
                    frameSize = 1;
                    if (n == 1) {
                        nthValue.copyFrom(scratch);
                    } else {
                        nthValue.ofRawNull();
                    }
                } else {
                    frameSize = 0;
                    nthValue.ofRawNull();
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);

                if (!frameLoBounded && frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    memory.getDecimal128(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
                    return;
                }

                if (frameLoBounded) {
                    long idx = firstIdx;
                    for (long i = 0, nn = size; i < nn; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (frameSize > 0) {
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

                if (size == capacity) {
                    memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                    expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                    capacity = memoryDesc.capacity;
                    startOffset = memoryDesc.startOffset;
                    firstIdx = memoryDesc.firstIdx;
                }
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putDecimal128(slotOffset + Long.BYTES, scratch.getHigh(), scratch.getLow());
                size++;

                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                } else {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                }

                if (frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    memory.getDecimal128(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
                } else {
                    nthValue.ofRawNull();
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_RANGE_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHigh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getLow());
        }

        @Override
        public void reopen() {
            super.reopen();
            freeList.clear();
            nthValue.ofRawNull();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                value.putLong(2, 0L);
                value.putLong(4, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint nth_value RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putLong(0, source.getFrameSize());
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                final long rec = newStartOffset + i * RECORD_SIZE;
                memory.putLong(rec, source.getLong(offset));
                offset += Long.BYTES;
                source.getDecimal128(offset, scratch);
                memory.putDecimal128(rec + Long.BYTES, scratch.getHigh(), scratch.getLow());
                offset += Decimal128.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_DECIMAL128;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // nth_value carries no running aggregate, so the scalar slot goes unused -
            // restore recomputes the emitted value from the ring - and frameSize is the
            // in-frame count restore needs. The ring holds every buffered row including
            // nulls, which the shared reader admits.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(0L, frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(
                        memory.getLong(rec),
                        memory.getLong(rec + Long.BYTES),
                        memory.getLong(rec + 2 * Long.BYTES)
                );
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putLong(memory.getLong(rec));
                memory.getDecimal128(rec + Long.BYTES, scratch);
                sink.putDecimal128(scratch.getHigh(), scratch.getLow());
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's timestamp width refills
            // the ring and the value converges from the output floor on.
            // Only a bounded frame start declares a finite extent; an unbounded start never
            // reaches a live view, so frameLoBounded gates it.
            return frameLoBounded;
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
            freeList.clear();
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab, rebasing firstIdx to zero. Reused across partitions so a restore
         * that walks thousands of them allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.Decimal128RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long hi, long lo) {
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putDecimal128(rec + Long.BYTES, hi, lo);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    public static class Decimal128NthValueOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final MemoryARW memory;
        protected final int n;
        protected final Decimal128 nthValue = new Decimal128();
        protected final Decimal128 scratch = new Decimal128();
        protected final int type;

        public Decimal128NthValueOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            this.excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            this.frameIncludesCurrentValue = rowsHi == 0;
            this.memory = memory;
            this.n = n;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            arg.getDecimal128(record, scratch);

            long loIdx;
            long startOffset;
            long count;

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                count = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Decimal128.BYTES) - memory.getPageAddress(0);
                mapValue.putLong(1, startOffset);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putLong(startOffset + (long) i * Decimal128.BYTES, Decimals.DECIMAL128_HI_NULL);
                    memory.putLong(startOffset + (long) i * Decimal128.BYTES + Long.BYTES, Decimals.DECIMAL128_LO_NULL);
                }
            } else {
                loIdx = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                count = mapValue.getLong(2);
            }

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameSize;
            if (frameIncludesCurrentValue) {
                currentFrameSize = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameSize = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameSize > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        memory.getDecimal128(startOffset + nthIdx * Decimal128.BYTES, nthValue);
                    } else if (n == currentFrameSize + 1) {
                        nthValue.copyFrom(scratch);
                    } else {
                        nthValue.ofRawNull();
                    }
                } else {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        memory.getDecimal128(startOffset + nthIdx * Decimal128.BYTES, nthValue);
                    } else {
                        nthValue.ofRawNull();
                    }
                }
            } else {
                nthValue.ofRawNull();
            }

            count = Math.min(count + 1, bufferSize);
            mapValue.putLong(0, nextRingIndex(loIdx, bufferSize));
            mapValue.putLong(2, count);
            memory.putDecimal128(startOffset + loIdx * Decimal128.BYTES, scratch.getHigh(), scratch.getLow());
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_ROWS_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHigh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getLow());
        }

        @Override
        public void reopen() {
            super.reopen();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.findValue();
            if (mapValue != null) {
                final long startOffset = mapValue.getLong(1);
                mapValue.putLong(0, 0L);
                mapValue.putLong(2, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putLong(startOffset + (long) i * Decimal128.BYTES, Decimals.DECIMAL128_HI_NULL);
                    memory.putLong(startOffset + (long) i * Decimal128.BYTES + Long.BYTES, Decimals.DECIMAL128_LO_NULL);
                }
                if (!mapValue.isNew() && tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Decimal128.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                source.getDecimal128(offset, scratch);
                memory.putDecimal128(newStartOffset + (long) i * Decimal128.BYTES, scratch.getHigh(), scratch.getLow());
                offset += Decimal128.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, partitionCountVal);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(1);
            for (int i = 0; i < bufferSize; i++) {
                memory.getDecimal128(startOffset + (long) i * Decimal128.BYTES, scratch);
                sink.putDecimal128(scratch.getHigh(), scratch.getLow());
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's row look-behind refills
            // the ring and the value converges from the output floor on.
            // This class is only built for a bounded frame start (the unbounded-lo case
            // has its own class), so its extent is always finite.
            return true;
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
        }
    }

    public static class Decimal128NthValueOverPartitionRowsFrameUnboundedFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int n;
        protected final Decimal128 nthValue = new Decimal128();
        protected final Decimal128 scratch = new Decimal128();
        protected final int type;

        public Decimal128NthValueOverPartitionRowsFrameUnboundedFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsHi,
                Function arg,
                int n,
                int type
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            arg.getDecimal128(record, scratch);
            long count;
            if (mapValue.isNew()) {
                count = 0;
                nthValue.ofRawNull();
                mapValue.putDecimal128(1, nthValue);
            } else {
                count = mapValue.getLong(0);
            }
            count++;
            if (count == n) {
                mapValue.putDecimal128(1, scratch);
            }
            if (count >= (long) n + bufferSize) {
                mapValue.getDecimal128(1, nthValue);
            } else {
                nthValue.ofRawNull();
            }
            mapValue.putLong(0, count);
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHigh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getLow());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }
    }

    public static class Decimal128NthValueOverRangeFrameFunction extends BaseWindowFunction implements Reopenable {
        protected static final int RECORD_SIZE = Long.BYTES + 16;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final long initialCapacity;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final Decimal128 nthValue = new Decimal128();
        protected final Decimal128 scratch = new Decimal128();
        protected final int timestampIndex;
        protected final int type;
        protected long capacity;
        protected long firstIdx;
        protected long frameSize;
        protected long size;
        protected long startOffset;

        public Decimal128NthValueOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                int n,
                int type
        ) {
            super(arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            memory = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
            firstIdx = 0;
            frameSize = 0;
            frameIncludesCurrentValue = rangeHi == 0;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (!frameLoBounded && frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                memory.getDecimal128(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
                return;
            }

            long timestamp = record.getTimestamp(timestampIndex);
            arg.getDecimal128(record, scratch);
            if (frameLoBounded) {
                long idx = firstIdx;
                for (long i = 0, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (frameSize > 0) {
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

            if (size == capacity) {
                memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                capacity = memoryDesc.capacity;
                startOffset = memoryDesc.startOffset;
                firstIdx = memoryDesc.firstIdx;
            }
            long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
            memory.putLong(slotOffset, timestamp);
            memory.putDecimal128(slotOffset + Long.BYTES, scratch.getHigh(), scratch.getLow());
            size++;

            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                    if (diff <= maxDiff && diff >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            } else {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            }

            if (frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                memory.getDecimal128(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
            } else {
                nthValue.ofRawNull();
            }
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHigh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getLow());
        }

        @Override
        public void reopen() {
            nthValue.ofRawNull();
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue.ofRawNull();
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }
    }

    public static class Decimal128NthValueOverRowsFrameFunction extends BaseWindowFunction implements Reopenable {
        protected final MemoryARW buffer;
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final int n;
        protected final Decimal128 nthValue = new Decimal128();
        protected final Decimal128 scratch = new Decimal128();
        protected final int type;
        protected long count = 0;
        protected int loIdx = 0;

        public Decimal128NthValueOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, int n, int type) {
            super(arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            arg.getDecimal128(record, scratch);

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameElements;
            if (frameIncludesCurrentValue) {
                currentFrameElements = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameElements = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameElements > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        buffer.getDecimal128(nthIdx * Decimal128.BYTES, nthValue);
                    } else if (n == currentFrameElements + 1) {
                        nthValue.copyFrom(scratch);
                    } else {
                        nthValue.ofRawNull();
                    }
                } else {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        buffer.getDecimal128(nthIdx * Decimal128.BYTES, nthValue);
                    } else {
                        nthValue.ofRawNull();
                    }
                }
            } else {
                nthValue.ofRawNull();
            }

            count = Math.min(count + 1, bufferSize);
            buffer.putDecimal128((long) loIdx * Decimal128.BYTES, scratch.getHigh(), scratch.getLow());
            loIdx = nextRingIndex(loIdx, bufferSize);
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHigh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getLow());
        }

        @Override
        public void reopen() {
            nthValue.ofRawNull();
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            nthValue.ofRawNull();
            loIdx = 0;
            count = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue.ofRawNull();
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putLong((long) i * Decimal128.BYTES, Decimals.DECIMAL128_HI_NULL);
                buffer.putLong((long) i * Decimal128.BYTES + Long.BYTES, Decimals.DECIMAL128_LO_NULL);
            }
        }
    }

    public static class Decimal128NthValueOverRowsFrameUnboundedFunction extends BaseWindowFunction implements Reopenable {
        protected final int bufferSize;
        protected final Decimal128 lockedValue = new Decimal128();
        protected final int n;
        protected final Decimal128 nthValue = new Decimal128();
        protected final Decimal128 scratch = new Decimal128();
        protected final int type;
        protected long totalCount = 0;

        public Decimal128NthValueOverRowsFrameUnboundedFunction(Function arg, long rowsHi, int n, int type) {
            super(arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
            lockedValue.ofRawNull();
            nthValue.ofRawNull();
        }

        @Override
        public void computeNext(Record record) {
            arg.getDecimal128(record, scratch);
            totalCount++;
            if (totalCount == n) {
                lockedValue.copyFrom(scratch);
            }
            if (totalCount >= (long) n + bufferSize) {
                nthValue.copyFrom(lockedValue);
            } else {
                nthValue.ofRawNull();
            }
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHigh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getLow());
        }

        @Override
        public void reopen() {
            nthValue.ofRawNull();
            lockedValue.ofRawNull();
            totalCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            nthValue.ofRawNull();
            lockedValue.ofRawNull();
            totalCount = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue.ofRawNull();
            lockedValue.ofRawNull();
            totalCount = 0;
        }
    }

    static class Decimal128NthValueOverUnboundedPartitionFrameFunction extends BasePartitionedWindowFunction {

        protected final CairoConfiguration configuration;
        protected final boolean isRange;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final int n;
        protected final Decimal128 scratch = new Decimal128();
        protected final int type;
        protected final Decimal128 value = new Decimal128();

        public Decimal128NthValueOverUnboundedPartitionFrameFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, boolean isRange, int type, ColumnTypes partitionByKeyTypes, boolean liveView, CairoConfiguration configuration) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.isRange = isRange;
            this.type = type;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_DECIMAL128_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_DECIMAL128_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            if (mapValue.isNew() && tombstoneValueIndex >= 0) {
                mapValue.putByte(tombstoneValueIndex, (byte) 0);
            }

            if (mapValue.isNew()) {
                if (n == 1) {
                    arg.getDecimal128(record, scratch);
                    mapValue.putDecimal128(0, scratch);
                    value.copyFrom(scratch);
                } else {
                    scratch.ofRawNull();
                    mapValue.putDecimal128(0, scratch);
                    value.ofRawNull();
                }
                mapValue.putLong(1, 1);
            } else {
                long count = mapValue.getLong(1);
                if (count >= n) {
                    mapValue.getDecimal128(0, value);
                } else {
                    count++;
                    mapValue.putLong(1, count);
                    if (count == n) {
                        arg.getDecimal128(record, scratch);
                        mapValue.putDecimal128(0, scratch);
                        value.copyFrom(scratch);
                    } else {
                        value.ofRawNull();
                    }
                }
            }
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(value);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_DECIMAL128_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHigh());
            Unsafe.putLong(addr + Long.BYTES, value.getLow());
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            scratch.ofRawNull();
            mapValue.putDecimal128(0, scratch);
            mapValue.putLong(1, 0L);
            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                mapValue.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            source.getDecimal128(offset, scratch);
            value.putDecimal128(0, scratch);
            offset += Decimal128.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            value.getDecimal128(0, scratch);
            sink.putDecimal128(scratch.getHigh(), scratch.getLow());
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(isRange ? " range" : " rows");
            sink.val(" between unbounded preceding and current row)");
        }
    }

    public static class Decimal128NthValueOverUnboundedRowsFrameFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected final Decimal128 value = new Decimal128();
        protected long count;
        protected boolean isFound;

        public Decimal128NthValueOverUnboundedRowsFrameFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
            value.ofRawNull();
        }

        @Override
        public void computeNext(Record record) {
            if (!isFound) {
                count++;
                if (count == n) {
                    arg.getDecimal128(record, value);
                    isFound = true;
                }
            }
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            sink.copyFrom(value);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHigh());
            Unsafe.putLong(addr + Long.BYTES, value.getLow());
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            isFound = false;
            value.ofRawNull();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            isFound = false;
            value.ofRawNull();
        }
    }

    public static class Decimal128NthValueOverWholeResultSetFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected final Decimal128 value = new Decimal128();
        protected long count;
        protected boolean isFound;

        public Decimal128NthValueOverWholeResultSetFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
            value.ofRawNull();
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (!isFound) {
                count++;
                if (count == n) {
                    arg.getDecimal128(record, value);
                    isFound = true;
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHigh());
            Unsafe.putLong(addr + Long.BYTES, value.getLow());
        }

        @Override
        public void reset() {
            super.reset();
            clearState();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            clearState();
        }

        private void clearState() {
            count = 0;
            isFound = false;
            value.ofRawNull();
        }
    }

    static class Decimal16NthValueOverCurrentRowFunction extends BaseWindowFunction {

        private final int n;
        private final int type;
        private short value;

        Decimal16NthValueOverCurrentRowFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            value = n == 1 ? arg.getDecimal16(record) : Decimals.DECIMAL16_NULL;
        }

        @Override
        public short getDecimal16(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    static class Decimal16NthValueOverPartitionFunction extends BasePartitionedWindowFunction {

        private final int n;
        private final int type;

        public Decimal16NthValueOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, int type) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            if (value.isNew()) {
                if (n == 1) {
                    value.putLong(0, arg.getDecimal16(record));
                } else {
                    value.putLong(0, Decimals.DECIMAL16_NULL);
                }
                value.putLong(1, 1);
            } else {
                long count = value.getLong(1) + 1;
                value.putLong(1, count);
                if (count == n) {
                    value.putLong(0, arg.getDecimal16(record));
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            assert value != null;
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), (short) value.getLong(0));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }
    }

    public static class Decimal16NthValueOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction {

        protected static final int RECORD_SIZE = Long.BYTES + Short.BYTES;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        protected final CairoConfiguration configuration;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final int initialBufferSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        protected final int timestampIndex;
        protected final int type;
        protected short nthValue;

        public Decimal16NthValueOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            this.n = n;
            this.configuration = configuration;
            this.frameIncludesCurrentValue = rangeHi == 0;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The two indices name the value
         * layout {@link #computeNext(Record)} reads back: slot 1 is the ring's start offset,
         * slot 3 its capacity, with the frame size ahead of them at slot 0. {@code nth_value}
         * has no IGNORE NULLS spelling, so no subclass shifts the pair.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 1, 3, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;
            long timestamp = record.getTimestamp(timestampIndex);
            short s = arg.getDecimal16(record);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;
                memory.putLong(startOffset, timestamp);
                memory.putShort(startOffset + Long.BYTES, s);
                size = 1;
                if (frameIncludesCurrentValue) {
                    frameSize = 1;
                    nthValue = n == 1 ? s : Decimals.DECIMAL16_NULL;
                } else {
                    frameSize = 0;
                    nthValue = Decimals.DECIMAL16_NULL;
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);

                if (!frameLoBounded && frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getShort(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                    return;
                }

                if (frameLoBounded) {
                    long idx = firstIdx;
                    for (long i = 0, nn = size; i < nn; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (frameSize > 0) {
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

                if (size == capacity) {
                    memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                    expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                    capacity = memoryDesc.capacity;
                    startOffset = memoryDesc.startOffset;
                    firstIdx = memoryDesc.firstIdx;
                }
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putShort(slotOffset + Long.BYTES, s);
                size++;

                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                } else {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                }

                if (frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getShort(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                } else {
                    nthValue = Decimals.DECIMAL16_NULL;
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
        }

        @Override
        public short getDecimal16(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_RANGE_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
            freeList.clear();
            nthValue = Decimals.DECIMAL16_NULL;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                value.putLong(2, 0L);
                value.putLong(4, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint nth_value RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putLong(0, source.getFrameSize());
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putShort(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getShort(offset));
                offset += Short.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_LONG;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // nth_value carries no running aggregate, so the scalar slot goes unused -
            // restore recomputes the emitted value from the ring - and frameSize is the
            // in-frame count restore needs. The ring holds every buffered row including
            // nulls, which the shared reader admits.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(0L, frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(memory.getLong(rec), memory.getShort(rec + Long.BYTES));
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE));
                sink.putShort(memory.getShort(startOffset + idx * RECORD_SIZE + Long.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's timestamp width refills
            // the ring and the value converges from the output floor on.
            // Only a bounded frame start declares a finite extent; an unbounded start never
            // reaches a live view, so frameLoBounded gates it.
            return frameLoBounded;
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
            freeList.clear();
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab, rebasing firstIdx to zero. Reused across partitions so a restore
         * that walks thousands of them allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putShort(rec + Long.BYTES, (short) valueBits);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    public static class Decimal16NthValueOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final MemoryARW memory;
        protected final int n;
        protected final int type;
        protected short nthValue;

        public Decimal16NthValueOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            this.excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            this.frameIncludesCurrentValue = rowsHi == 0;
            this.memory = memory;
            this.n = n;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            short s = arg.getDecimal16(record);

            long loIdx;
            long startOffset;
            long count;

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                count = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Short.BYTES) - memory.getPageAddress(0);
                mapValue.putLong(1, startOffset);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putShort(startOffset + (long) i * Short.BYTES, Decimals.DECIMAL16_NULL);
                }
            } else {
                loIdx = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                count = mapValue.getLong(2);
            }

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameSize;
            if (frameIncludesCurrentValue) {
                currentFrameSize = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameSize = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameSize > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getShort(startOffset + nthIdx * Short.BYTES);
                    } else if (n == currentFrameSize + 1) {
                        nthValue = s;
                    } else {
                        nthValue = Decimals.DECIMAL16_NULL;
                    }
                } else {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getShort(startOffset + nthIdx * Short.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL16_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL16_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            mapValue.putLong(0, nextRingIndex(loIdx, bufferSize));
            mapValue.putLong(2, count);
            memory.putShort(startOffset + loIdx * Short.BYTES, s);
        }

        @Override
        public short getDecimal16(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_ROWS_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.findValue();
            if (mapValue != null) {
                final long startOffset = mapValue.getLong(1);
                mapValue.putLong(0, 0L);
                mapValue.putLong(2, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putShort(startOffset + (long) i * Short.BYTES, Decimals.DECIMAL16_NULL);
                }
                if (!mapValue.isNew() && tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Short.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                memory.putShort(newStartOffset + (long) i * Short.BYTES, source.getShort(offset));
                offset += Short.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, partitionCountVal);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(1);
            for (int i = 0; i < bufferSize; i++) {
                sink.putShort(memory.getShort(startOffset + (long) i * Short.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's row look-behind refills
            // the ring and the value converges from the output floor on.
            // This class is only built for a bounded frame start (the unbounded-lo case
            // has its own class), so its extent is always finite.
            return true;
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
        }
    }

    public static class Decimal16NthValueOverPartitionRowsFrameUnboundedFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected short nthValue;

        public Decimal16NthValueOverPartitionRowsFrameUnboundedFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsHi,
                Function arg,
                int n,
                int type
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            short s = arg.getDecimal16(record);
            long count;
            if (mapValue.isNew()) {
                count = 0;
                mapValue.putLong(1, Decimals.DECIMAL16_NULL);
            } else {
                count = mapValue.getLong(0);
            }
            count++;
            if (count == n) {
                mapValue.putLong(1, s);
            }
            if (count >= (long) n + bufferSize) {
                nthValue = (short) mapValue.getLong(1);
            } else {
                nthValue = Decimals.DECIMAL16_NULL;
            }
            mapValue.putLong(0, count);
        }

        @Override
        public short getDecimal16(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }
    }

    public static class Decimal16NthValueOverRangeFrameFunction extends BaseWindowFunction implements Reopenable {
        protected static final int RECORD_SIZE = Long.BYTES + Short.BYTES;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final long initialCapacity;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final int timestampIndex;
        protected final int type;
        protected long capacity;
        protected long firstIdx;
        protected long frameSize;
        protected short nthValue;
        protected long size;
        protected long startOffset;

        public Decimal16NthValueOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                int n,
                int type
        ) {
            super(arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            memory = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
            firstIdx = 0;
            frameSize = 0;
            frameIncludesCurrentValue = rangeHi == 0;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (!frameLoBounded && frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getShort(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                return;
            }

            long timestamp = record.getTimestamp(timestampIndex);
            short s = arg.getDecimal16(record);
            if (frameLoBounded) {
                long idx = firstIdx;
                for (long i = 0, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (frameSize > 0) {
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

            if (size == capacity) {
                memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                capacity = memoryDesc.capacity;
                startOffset = memoryDesc.startOffset;
                firstIdx = memoryDesc.firstIdx;
            }
            long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
            memory.putLong(slotOffset, timestamp);
            memory.putShort(slotOffset + Long.BYTES, s);
            size++;

            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                    if (diff <= maxDiff && diff >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            } else {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            }

            if (frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getShort(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
            } else {
                nthValue = Decimals.DECIMAL16_NULL;
            }
        }

        @Override
        public short getDecimal16(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL16_NULL;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL16_NULL;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }
    }

    public static class Decimal16NthValueOverRowsFrameFunction extends BaseWindowFunction implements Reopenable {
        protected final MemoryARW buffer;
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final int n;
        protected final int type;
        protected long count = 0;
        protected int loIdx = 0;
        protected short nthValue;

        public Decimal16NthValueOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, int n, int type) {
            super(arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            short s = arg.getDecimal16(record);

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameElements;
            if (frameIncludesCurrentValue) {
                currentFrameElements = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameElements = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameElements > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getShort(nthIdx * Short.BYTES);
                    } else if (n == currentFrameElements + 1) {
                        nthValue = s;
                    } else {
                        nthValue = Decimals.DECIMAL16_NULL;
                    }
                } else {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getShort(nthIdx * Short.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL16_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL16_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            buffer.putShort((long) loIdx * Short.BYTES, s);
            loIdx = nextRingIndex(loIdx, bufferSize);
        }

        @Override
        public short getDecimal16(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL16_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            nthValue = Decimals.DECIMAL16_NULL;
            loIdx = 0;
            count = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL16_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putShort((long) i * Short.BYTES, Decimals.DECIMAL16_NULL);
            }
        }
    }

    public static class Decimal16NthValueOverRowsFrameUnboundedFunction extends BaseWindowFunction implements Reopenable {
        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected short lockedValue = Decimals.DECIMAL16_NULL;
        protected short nthValue = Decimals.DECIMAL16_NULL;
        protected long totalCount = 0;

        public Decimal16NthValueOverRowsFrameUnboundedFunction(Function arg, long rowsHi, int n, int type) {
            super(arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            short s = arg.getDecimal16(record);
            totalCount++;
            if (totalCount == n) {
                lockedValue = s;
            }
            nthValue = totalCount >= (long) n + bufferSize ? lockedValue : Decimals.DECIMAL16_NULL;
        }

        @Override
        public short getDecimal16(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL16_NULL;
            lockedValue = Decimals.DECIMAL16_NULL;
            totalCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            nthValue = Decimals.DECIMAL16_NULL;
            lockedValue = Decimals.DECIMAL16_NULL;
            totalCount = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL16_NULL;
            lockedValue = Decimals.DECIMAL16_NULL;
            totalCount = 0;
        }
    }

    static class Decimal16NthValueOverUnboundedPartitionFrameFunction extends BasePartitionedWindowFunction {

        protected final CairoConfiguration configuration;
        protected final boolean isRange;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final int n;
        protected final int type;
        protected short value;

        public Decimal16NthValueOverUnboundedPartitionFrameFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, boolean isRange, int type, ColumnTypes partitionByKeyTypes, boolean liveView, CairoConfiguration configuration) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.isRange = isRange;
            this.type = type;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_DECIMAL64_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_DECIMAL64_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            if (mapValue.isNew() && tombstoneValueIndex >= 0) {
                mapValue.putByte(tombstoneValueIndex, (byte) 0);
            }

            if (mapValue.isNew()) {
                if (n == 1) {
                    short s = arg.getDecimal16(record);
                    mapValue.putLong(0, s);
                    value = s;
                } else {
                    mapValue.putLong(0, Decimals.DECIMAL16_NULL);
                    value = Decimals.DECIMAL16_NULL;
                }
                mapValue.putLong(1, 1);
            } else {
                long count = mapValue.getLong(1);
                if (count >= n) {
                    value = (short) mapValue.getLong(0);
                } else {
                    count++;
                    mapValue.putLong(1, count);
                    if (count == n) {
                        short s = arg.getDecimal16(record);
                        mapValue.putLong(0, s);
                        value = s;
                    } else {
                        value = Decimals.DECIMAL16_NULL;
                    }
                }
            }
        }

        @Override
        public short getDecimal16(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_DECIMAL64_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            mapValue.putLong(0, Decimals.DECIMAL16_NULL);
            mapValue.putLong(1, 0L);
            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                mapValue.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putLong(0, source.getLong(offset));
            offset += Long.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(isRange ? " range" : " rows");
            sink.val(" between unbounded preceding and current row)");
        }
    }

    public static class Decimal16NthValueOverUnboundedRowsFrameFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected short value = Decimals.DECIMAL16_NULL;

        public Decimal16NthValueOverUnboundedRowsFrameFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal16(record);
                    isFound = true;
                }
            }
        }

        @Override
        public short getDecimal16(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL16_NULL;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL16_NULL;
        }
    }

    public static class Decimal16NthValueOverWholeResultSetFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected short value = Decimals.DECIMAL16_NULL;

        public Decimal16NthValueOverWholeResultSetFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal16(record);
                    isFound = true;
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putShort(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            clearState();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            clearState();
        }

        private void clearState() {
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL16_NULL;
        }
    }

    static class Decimal256NthValueOverCurrentRowFunction extends BaseWindowFunction {

        private final int n;
        private final int type;
        private final Decimal256 value = new Decimal256();

        Decimal256NthValueOverCurrentRowFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            if (n == 1) {
                arg.getDecimal256(record, value);
            } else {
                value.ofRawNull();
            }
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(value);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHh());
            Unsafe.putLong(addr + Long.BYTES, value.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, value.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, value.getLl());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    static class Decimal256NthValueOverPartitionFunction extends BasePartitionedWindowFunction {

        private final int n;
        private final Decimal256 scratch = new Decimal256();
        private final int type;

        public Decimal256NthValueOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, int type) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            if (value.isNew()) {
                if (n == 1) {
                    arg.getDecimal256(record, scratch);
                    value.putDecimal256(0, scratch);
                } else {
                    scratch.ofRawNull();
                    value.putDecimal256(0, scratch);
                }
                value.putLong(1, 1);
            } else {
                long count = value.getLong(1) + 1;
                value.putLong(1, count);
                if (count == n) {
                    arg.getDecimal256(record, scratch);
                    value.putDecimal256(0, scratch);
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            assert value != null;
            value.getDecimal256(0, scratch);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, scratch.getHh());
            Unsafe.putLong(addr + Long.BYTES, scratch.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, scratch.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, scratch.getLl());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }
    }

    public static class Decimal256NthValueOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction {

        protected static final int RECORD_SIZE = Long.BYTES + 32;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        protected final CairoConfiguration configuration;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final int initialBufferSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final Decimal256 nthValue = new Decimal256();
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        protected final Decimal256 scratch = new Decimal256();
        protected final int timestampIndex;
        protected final int type;

        public Decimal256NthValueOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            this.n = n;
            this.configuration = configuration;
            this.frameIncludesCurrentValue = rangeHi == 0;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The two indices name the value
         * layout {@link #computeNext(Record)} reads back: slot 1 is the ring's start offset,
         * slot 3 its capacity, with the frame size ahead of them at slot 0. {@code nth_value}
         * has no IGNORE NULLS spelling, so no subclass shifts the pair.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 1, 3, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;
            long timestamp = record.getTimestamp(timestampIndex);
            arg.getDecimal256(record, scratch);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;
                memory.putLong(startOffset, timestamp);
                memory.putDecimal256(startOffset + Long.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
                size = 1;
                if (frameIncludesCurrentValue) {
                    frameSize = 1;
                    if (n == 1) {
                        nthValue.copyRaw(scratch);
                    } else {
                        nthValue.ofRawNull();
                    }
                } else {
                    frameSize = 0;
                    nthValue.ofRawNull();
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);

                if (!frameLoBounded && frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    memory.getDecimal256(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
                    return;
                }

                if (frameLoBounded) {
                    long idx = firstIdx;
                    for (long i = 0, nn = size; i < nn; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (frameSize > 0) {
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

                if (size == capacity) {
                    memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                    expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                    capacity = memoryDesc.capacity;
                    startOffset = memoryDesc.startOffset;
                    firstIdx = memoryDesc.firstIdx;
                }
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putDecimal256(slotOffset + Long.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
                size++;

                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                } else {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                }

                if (frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    memory.getDecimal256(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
                } else {
                    nthValue.ofRawNull();
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_RANGE_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, nthValue.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, nthValue.getLl());
        }

        @Override
        public void reopen() {
            super.reopen();
            freeList.clear();
            nthValue.ofRawNull();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                value.putLong(2, 0L);
                value.putLong(4, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint nth_value RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putLong(0, source.getFrameSize());
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                final long rec = newStartOffset + i * RECORD_SIZE;
                memory.putLong(rec, source.getLong(offset));
                offset += Long.BYTES;
                source.getDecimal256(offset, scratch);
                memory.putDecimal256(rec + Long.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
                offset += Decimal256.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_DECIMAL256;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // nth_value carries no running aggregate, so the scalar slot goes unused -
            // restore recomputes the emitted value from the ring - and frameSize is the
            // in-frame count restore needs. The ring holds every buffered row including
            // nulls, which the shared reader admits.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(0L, frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(
                        memory.getLong(rec),
                        memory.getLong(rec + Long.BYTES),
                        memory.getLong(rec + 2 * Long.BYTES),
                        memory.getLong(rec + 3 * Long.BYTES),
                        memory.getLong(rec + 4 * Long.BYTES)
                );
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putLong(memory.getLong(rec));
                memory.getDecimal256(rec + Long.BYTES, scratch);
                sink.putDecimal256(scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's timestamp width refills
            // the ring and the value converges from the output floor on.
            // Only a bounded frame start declares a finite extent; an unbounded start never
            // reaches a live view, so frameLoBounded gates it.
            return frameLoBounded;
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
            freeList.clear();
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab, rebasing firstIdx to zero. Reused across partitions so a restore
         * that walks thousands of them allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.Decimal256RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long hh, long hl, long lh, long ll) {
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putDecimal256(rec + Long.BYTES, hh, hl, lh, ll);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    public static class Decimal256NthValueOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction {
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final MemoryARW memory;
        protected final int n;
        protected final Decimal256 nthValue = new Decimal256();
        protected final Decimal256 scratch = new Decimal256();
        protected final int type;
        private final Decimal256 nullScratch = new Decimal256();

        public Decimal256NthValueOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            this.excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            this.frameIncludesCurrentValue = rowsHi == 0;
            this.memory = memory;
            this.n = n;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            arg.getDecimal256(record, scratch);

            long loIdx;
            long startOffset;
            long count;

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                count = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Decimal256.BYTES) - memory.getPageAddress(0);
                mapValue.putLong(1, startOffset);
                nullScratch.ofRawNull();
                for (int i = 0; i < bufferSize; i++) {
                    memory.putDecimal256(startOffset + (long) i * Decimal256.BYTES, nullScratch.getHh(), nullScratch.getHl(), nullScratch.getLh(), nullScratch.getLl());
                }
            } else {
                loIdx = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                count = mapValue.getLong(2);
            }

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameSize;
            if (frameIncludesCurrentValue) {
                currentFrameSize = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameSize = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameSize > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        memory.getDecimal256(startOffset + nthIdx * Decimal256.BYTES, nthValue);
                    } else if (n == currentFrameSize + 1) {
                        nthValue.copyRaw(scratch);
                    } else {
                        nthValue.ofRawNull();
                    }
                } else {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        memory.getDecimal256(startOffset + nthIdx * Decimal256.BYTES, nthValue);
                    } else {
                        nthValue.ofRawNull();
                    }
                }
            } else {
                nthValue.ofRawNull();
            }

            count = Math.min(count + 1, bufferSize);
            mapValue.putLong(0, nextRingIndex(loIdx, bufferSize));
            mapValue.putLong(2, count);
            memory.putDecimal256(startOffset + loIdx * Decimal256.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_ROWS_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, nthValue.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, nthValue.getLl());
        }

        @Override
        public void reopen() {
            super.reopen();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.findValue();
            if (mapValue != null) {
                final long startOffset = mapValue.getLong(1);
                mapValue.putLong(0, 0L);
                mapValue.putLong(2, 0L);
                nullScratch.ofRawNull();
                for (int i = 0; i < bufferSize; i++) {
                    memory.putDecimal256(startOffset + (long) i * Decimal256.BYTES, nullScratch.getHh(), nullScratch.getHl(), nullScratch.getLh(), nullScratch.getLl());
                }
                if (!mapValue.isNew() && tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Decimal256.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                source.getDecimal256(offset, scratch);
                memory.putDecimal256(newStartOffset + (long) i * Decimal256.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
                offset += Decimal256.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, partitionCountVal);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(1);
            for (int i = 0; i < bufferSize; i++) {
                memory.getDecimal256(startOffset + (long) i * Decimal256.BYTES, scratch);
                sink.putDecimal256(scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's row look-behind refills
            // the ring and the value converges from the output floor on.
            // This class is only built for a bounded frame start (the unbounded-lo case
            // has its own class), so its extent is always finite.
            return true;
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
        }
    }

    public static class Decimal256NthValueOverPartitionRowsFrameUnboundedFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int n;
        protected final Decimal256 nthValue = new Decimal256();
        protected final Decimal256 scratch = new Decimal256();
        protected final int type;

        public Decimal256NthValueOverPartitionRowsFrameUnboundedFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsHi,
                Function arg,
                int n,
                int type
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            arg.getDecimal256(record, scratch);
            long count;
            if (mapValue.isNew()) {
                count = 0;
                nthValue.ofRawNull();
                mapValue.putDecimal256(1, nthValue);
            } else {
                count = mapValue.getLong(0);
            }
            count++;
            if (count == n) {
                mapValue.putDecimal256(1, scratch);
            }
            if (count >= (long) n + bufferSize) {
                mapValue.getDecimal256(1, nthValue);
            } else {
                nthValue.ofRawNull();
            }
            mapValue.putLong(0, count);
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, nthValue.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, nthValue.getLl());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }
    }

    public static class Decimal256NthValueOverRangeFrameFunction extends BaseWindowFunction implements Reopenable {
        protected static final int RECORD_SIZE = Long.BYTES + 32;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final long initialCapacity;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final Decimal256 nthValue = new Decimal256();
        protected final Decimal256 scratch = new Decimal256();
        protected final int timestampIndex;
        protected final int type;
        protected long capacity;
        protected long firstIdx;
        protected long frameSize;
        protected long size;
        protected long startOffset;

        public Decimal256NthValueOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                int n,
                int type
        ) {
            super(arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            memory = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
            firstIdx = 0;
            frameSize = 0;
            frameIncludesCurrentValue = rangeHi == 0;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (!frameLoBounded && frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                memory.getDecimal256(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
                return;
            }

            long timestamp = record.getTimestamp(timestampIndex);
            arg.getDecimal256(record, scratch);
            if (frameLoBounded) {
                long idx = firstIdx;
                for (long i = 0, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (frameSize > 0) {
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

            if (size == capacity) {
                memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                capacity = memoryDesc.capacity;
                startOffset = memoryDesc.startOffset;
                firstIdx = memoryDesc.firstIdx;
            }
            long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
            memory.putLong(slotOffset, timestamp);
            memory.putDecimal256(slotOffset + Long.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
            size++;

            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                    if (diff <= maxDiff && diff >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            } else {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            }

            if (frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                memory.getDecimal256(startOffset + nthIdx * RECORD_SIZE + Long.BYTES, nthValue);
            } else {
                nthValue.ofRawNull();
            }
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, nthValue.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, nthValue.getLl());
        }

        @Override
        public void reopen() {
            nthValue.ofRawNull();
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue.ofRawNull();
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }
    }

    public static class Decimal256NthValueOverRowsFrameFunction extends BaseWindowFunction implements Reopenable {
        protected final MemoryARW buffer;
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final int n;
        protected final Decimal256 nthValue = new Decimal256();
        protected final Decimal256 scratch = new Decimal256();
        protected final int type;
        private final Decimal256 nullScratch = new Decimal256();
        protected long count = 0;
        protected int loIdx = 0;

        public Decimal256NthValueOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, int n, int type) {
            super(arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            arg.getDecimal256(record, scratch);

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameElements;
            if (frameIncludesCurrentValue) {
                currentFrameElements = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameElements = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameElements > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        buffer.getDecimal256(nthIdx * Decimal256.BYTES, nthValue);
                    } else if (n == currentFrameElements + 1) {
                        nthValue.copyRaw(scratch);
                    } else {
                        nthValue.ofRawNull();
                    }
                } else {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        buffer.getDecimal256(nthIdx * Decimal256.BYTES, nthValue);
                    } else {
                        nthValue.ofRawNull();
                    }
                }
            } else {
                nthValue.ofRawNull();
            }

            count = Math.min(count + 1, bufferSize);
            buffer.putDecimal256((long) loIdx * Decimal256.BYTES, scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
            loIdx = nextRingIndex(loIdx, bufferSize);
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, nthValue.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, nthValue.getLl());
        }

        @Override
        public void reopen() {
            nthValue.ofRawNull();
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            nthValue.ofRawNull();
            loIdx = 0;
            count = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue.ofRawNull();
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        private void initBuffer() {
            nullScratch.ofRawNull();
            for (int i = 0; i < bufferSize; i++) {
                buffer.putDecimal256((long) i * Decimal256.BYTES, nullScratch.getHh(), nullScratch.getHl(), nullScratch.getLh(), nullScratch.getLl());
            }
        }
    }

    public static class Decimal256NthValueOverRowsFrameUnboundedFunction extends BaseWindowFunction implements Reopenable {
        protected final int bufferSize;
        protected final Decimal256 lockedValue = new Decimal256();
        protected final int n;
        protected final Decimal256 nthValue = new Decimal256();
        protected final Decimal256 scratch = new Decimal256();
        protected final int type;
        protected long totalCount = 0;

        public Decimal256NthValueOverRowsFrameUnboundedFunction(Function arg, long rowsHi, int n, int type) {
            super(arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
            lockedValue.ofRawNull();
            nthValue.ofRawNull();
        }

        @Override
        public void computeNext(Record record) {
            arg.getDecimal256(record, scratch);
            totalCount++;
            if (totalCount == n) {
                lockedValue.copyRaw(scratch);
            }
            if (totalCount >= (long) n + bufferSize) {
                nthValue.copyRaw(lockedValue);
            } else {
                nthValue.ofRawNull();
            }
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(nthValue);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, nthValue.getHh());
            Unsafe.putLong(addr + Long.BYTES, nthValue.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, nthValue.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, nthValue.getLl());
        }

        @Override
        public void reopen() {
            nthValue.ofRawNull();
            lockedValue.ofRawNull();
            totalCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            nthValue.ofRawNull();
            lockedValue.ofRawNull();
            totalCount = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue.ofRawNull();
            lockedValue.ofRawNull();
            totalCount = 0;
        }
    }

    static class Decimal256NthValueOverUnboundedPartitionFrameFunction extends BasePartitionedWindowFunction {

        protected final CairoConfiguration configuration;
        protected final boolean isRange;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final int n;
        protected final Decimal256 scratch = new Decimal256();
        protected final int type;
        protected final Decimal256 value = new Decimal256();

        public Decimal256NthValueOverUnboundedPartitionFrameFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, boolean isRange, int type, ColumnTypes partitionByKeyTypes, boolean liveView, CairoConfiguration configuration) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.isRange = isRange;
            this.type = type;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_DECIMAL256_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_DECIMAL256_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            if (mapValue.isNew() && tombstoneValueIndex >= 0) {
                mapValue.putByte(tombstoneValueIndex, (byte) 0);
            }

            if (mapValue.isNew()) {
                if (n == 1) {
                    arg.getDecimal256(record, scratch);
                    mapValue.putDecimal256(0, scratch);
                    value.copyRaw(scratch);
                } else {
                    scratch.ofRawNull();
                    mapValue.putDecimal256(0, scratch);
                    value.ofRawNull();
                }
                mapValue.putLong(1, 1);
            } else {
                long count = mapValue.getLong(1);
                if (count >= n) {
                    mapValue.getDecimal256(0, value);
                } else {
                    count++;
                    mapValue.putLong(1, count);
                    if (count == n) {
                        arg.getDecimal256(record, scratch);
                        mapValue.putDecimal256(0, scratch);
                        value.copyRaw(scratch);
                    } else {
                        value.ofRawNull();
                    }
                }
            }
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(value);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_DECIMAL256_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHh());
            Unsafe.putLong(addr + Long.BYTES, value.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, value.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, value.getLl());
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            scratch.ofRawNull();
            mapValue.putDecimal256(0, scratch);
            mapValue.putLong(1, 0L);
            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                mapValue.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            source.getDecimal256(offset, scratch);
            value.putDecimal256(0, scratch);
            offset += Decimal256.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            value.getDecimal256(0, scratch);
            sink.putDecimal256(scratch.getHh(), scratch.getHl(), scratch.getLh(), scratch.getLl());
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(isRange ? " range" : " rows");
            sink.val(" between unbounded preceding and current row)");
        }
    }

    public static class Decimal256NthValueOverUnboundedRowsFrameFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected final Decimal256 value = new Decimal256();
        protected long count;
        protected boolean isFound;

        public Decimal256NthValueOverUnboundedRowsFrameFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
            value.ofRawNull();
        }

        @Override
        public void computeNext(Record record) {
            if (!isFound) {
                count++;
                if (count == n) {
                    arg.getDecimal256(record, value);
                    isFound = true;
                }
            }
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            sink.copyRaw(value);
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHh());
            Unsafe.putLong(addr + Long.BYTES, value.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, value.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, value.getLl());
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            isFound = false;
            value.ofRawNull();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            isFound = false;
            value.ofRawNull();
        }
    }

    public static class Decimal256NthValueOverWholeResultSetFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected final Decimal256 value = new Decimal256();
        protected long count;
        protected boolean isFound;

        public Decimal256NthValueOverWholeResultSetFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
            value.ofRawNull();
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (!isFound) {
                count++;
                if (count == n) {
                    arg.getDecimal256(record, value);
                    isFound = true;
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            long addr = spi.getAddress(recordOffset, columnIndex);
            Unsafe.putLong(addr, value.getHh());
            Unsafe.putLong(addr + Long.BYTES, value.getHl());
            Unsafe.putLong(addr + 2 * Long.BYTES, value.getLh());
            Unsafe.putLong(addr + 3 * Long.BYTES, value.getLl());
        }

        @Override
        public void reset() {
            super.reset();
            clearState();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            clearState();
        }

        private void clearState() {
            count = 0;
            isFound = false;
            value.ofRawNull();
        }
    }

    static class Decimal32NthValueOverCurrentRowFunction extends BaseWindowFunction {

        private final int n;
        private final int type;
        private int value;

        Decimal32NthValueOverCurrentRowFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            value = n == 1 ? arg.getDecimal32(record) : Decimals.DECIMAL32_NULL;
        }

        @Override
        public int getDecimal32(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    static class Decimal32NthValueOverPartitionFunction extends BasePartitionedWindowFunction {

        private final int n;
        private final int type;

        public Decimal32NthValueOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, int type) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            if (value.isNew()) {
                if (n == 1) {
                    value.putLong(0, arg.getDecimal32(record));
                } else {
                    value.putLong(0, Decimals.DECIMAL32_NULL);
                }
                value.putLong(1, 1);
            } else {
                long count = value.getLong(1) + 1;
                value.putLong(1, count);
                if (count == n) {
                    value.putLong(0, arg.getDecimal32(record));
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            assert value != null;
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), (int) value.getLong(0));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }
    }

    public static class Decimal32NthValueOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction {

        protected static final int RECORD_SIZE = Long.BYTES + Integer.BYTES;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        protected final CairoConfiguration configuration;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final int initialBufferSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        protected final int timestampIndex;
        protected final int type;
        protected int nthValue;

        public Decimal32NthValueOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            this.n = n;
            this.configuration = configuration;
            this.frameIncludesCurrentValue = rangeHi == 0;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int j = 0, len = partitionByKeyTypes.getColumnCount(); j < len; j++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(j));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int j = 0, len = NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnCount(); j < len; j++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnType(j));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The two indices name the value
         * layout {@link #computeNext(Record)} reads back: slot 1 is the ring's start offset,
         * slot 3 its capacity, with the frame size ahead of them at slot 0. {@code nth_value}
         * has no IGNORE NULLS spelling, so no subclass shifts the pair.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 1, 3, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;
            long timestamp = record.getTimestamp(timestampIndex);
            int v = arg.getDecimal32(record);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;
                memory.putLong(startOffset, timestamp);
                memory.putInt(startOffset + Long.BYTES, v);
                size = 1;
                if (frameIncludesCurrentValue) {
                    frameSize = 1;
                    nthValue = n == 1 ? v : Decimals.DECIMAL32_NULL;
                } else {
                    frameSize = 0;
                    nthValue = Decimals.DECIMAL32_NULL;
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);

                if (!frameLoBounded && frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getInt(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                    return;
                }

                if (frameLoBounded) {
                    long idx = firstIdx;
                    for (long i = 0, nn = size; i < nn; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (frameSize > 0) {
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

                if (size == capacity) {
                    memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                    expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                    capacity = memoryDesc.capacity;
                    startOffset = memoryDesc.startOffset;
                    firstIdx = memoryDesc.firstIdx;
                }
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putInt(slotOffset + Long.BYTES, v);
                size++;

                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                } else {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                }

                if (frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getInt(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                } else {
                    nthValue = Decimals.DECIMAL32_NULL;
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
        }

        @Override
        public int getDecimal32(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_RANGE_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
            freeList.clear();
            nthValue = Decimals.DECIMAL32_NULL;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                value.putLong(2, 0L);
                value.putLong(4, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint nth_value RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putLong(0, source.getFrameSize());
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putInt(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getInt(offset));
                offset += Integer.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_LONG;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // nth_value carries no running aggregate, so the scalar slot goes unused -
            // restore recomputes the emitted value from the ring - and frameSize is the
            // in-frame count restore needs. The ring holds every buffered row including
            // nulls, which the shared reader admits.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(0L, frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(memory.getLong(rec), memory.getInt(rec + Long.BYTES));
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE));
                sink.putInt(memory.getInt(startOffset + idx * RECORD_SIZE + Long.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's timestamp width refills
            // the ring and the value converges from the output floor on.
            // Only a bounded frame start declares a finite extent; an unbounded start never
            // reaches a live view, so frameLoBounded gates it.
            return frameLoBounded;
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
            freeList.clear();
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab, rebasing firstIdx to zero. Reused across partitions so a restore
         * that walks thousands of them allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putInt(rec + Long.BYTES, (int) valueBits);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    public static class Decimal32NthValueOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final MemoryARW memory;
        protected final int n;
        protected final int type;
        protected int nthValue;

        public Decimal32NthValueOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            this.excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            this.frameIncludesCurrentValue = rowsHi == 0;
            this.memory = memory;
            this.n = n;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int j = 0, len = partitionByKeyTypes.getColumnCount(); j < len; j++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(j));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int j = 0, len = NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnCount(); j < len; j++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnType(j));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            int v = arg.getDecimal32(record);

            long loIdx;
            long startOffset;
            long count;

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                count = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Integer.BYTES) - memory.getPageAddress(0);
                mapValue.putLong(1, startOffset);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putInt(startOffset + (long) i * Integer.BYTES, Decimals.DECIMAL32_NULL);
                }
            } else {
                loIdx = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                count = mapValue.getLong(2);
            }

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameSize;
            if (frameIncludesCurrentValue) {
                currentFrameSize = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameSize = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameSize > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getInt(startOffset + nthIdx * Integer.BYTES);
                    } else if (n == currentFrameSize + 1) {
                        nthValue = v;
                    } else {
                        nthValue = Decimals.DECIMAL32_NULL;
                    }
                } else {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getInt(startOffset + nthIdx * Integer.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL32_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL32_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            mapValue.putLong(0, nextRingIndex(loIdx, bufferSize));
            mapValue.putLong(2, count);
            memory.putInt(startOffset + loIdx * Integer.BYTES, v);
        }

        @Override
        public int getDecimal32(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_ROWS_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.findValue();
            if (mapValue != null) {
                final long startOffset = mapValue.getLong(1);
                mapValue.putLong(0, 0L);
                mapValue.putLong(2, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putInt(startOffset + (long) i * Integer.BYTES, Decimals.DECIMAL32_NULL);
                }
                if (!mapValue.isNew() && tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Integer.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                memory.putInt(newStartOffset + (long) i * Integer.BYTES, source.getInt(offset));
                offset += Integer.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, partitionCountVal);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(1);
            for (int i = 0; i < bufferSize; i++) {
                sink.putInt(memory.getInt(startOffset + (long) i * Integer.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's row look-behind refills
            // the ring and the value converges from the output floor on.
            // This class is only built for a bounded frame start (the unbounded-lo case
            // has its own class), so its extent is always finite.
            return true;
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
        }
    }

    public static class Decimal32NthValueOverPartitionRowsFrameUnboundedFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected int nthValue;

        public Decimal32NthValueOverPartitionRowsFrameUnboundedFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsHi,
                Function arg,
                int n,
                int type
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            int v = arg.getDecimal32(record);
            long count;
            if (mapValue.isNew()) {
                count = 0;
                mapValue.putLong(1, Decimals.DECIMAL32_NULL);
            } else {
                count = mapValue.getLong(0);
            }
            count++;
            if (count == n) {
                mapValue.putLong(1, v);
            }
            if (count >= (long) n + bufferSize) {
                nthValue = (int) mapValue.getLong(1);
            } else {
                nthValue = Decimals.DECIMAL32_NULL;
            }
            mapValue.putLong(0, count);
        }

        @Override
        public int getDecimal32(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }
    }

    public static class Decimal32NthValueOverRangeFrameFunction extends BaseWindowFunction implements Reopenable {
        protected static final int RECORD_SIZE = Long.BYTES + Integer.BYTES;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final long initialCapacity;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final int timestampIndex;
        protected final int type;
        protected long capacity;
        protected long firstIdx;
        protected long frameSize;
        protected int nthValue;
        protected long size;
        protected long startOffset;

        public Decimal32NthValueOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                int n,
                int type
        ) {
            super(arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            memory = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
            firstIdx = 0;
            frameSize = 0;
            frameIncludesCurrentValue = rangeHi == 0;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (!frameLoBounded && frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getInt(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                return;
            }

            long timestamp = record.getTimestamp(timestampIndex);
            int v = arg.getDecimal32(record);
            if (frameLoBounded) {
                long idx = firstIdx;
                for (long i = 0, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (frameSize > 0) {
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

            if (size == capacity) {
                memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                capacity = memoryDesc.capacity;
                startOffset = memoryDesc.startOffset;
                firstIdx = memoryDesc.firstIdx;
            }
            long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
            memory.putLong(slotOffset, timestamp);
            memory.putInt(slotOffset + Long.BYTES, v);
            size++;

            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                    if (diff <= maxDiff && diff >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            } else {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            }

            if (frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getInt(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
            } else {
                nthValue = Decimals.DECIMAL32_NULL;
            }
        }

        @Override
        public int getDecimal32(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL32_NULL;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL32_NULL;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }
    }

    public static class Decimal32NthValueOverRowsFrameFunction extends BaseWindowFunction implements Reopenable {
        protected final MemoryARW buffer;
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final int n;
        protected final int type;
        protected long count = 0;
        protected int loIdx = 0;
        protected int nthValue;

        public Decimal32NthValueOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, int n, int type) {
            super(arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            int v = arg.getDecimal32(record);

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameElements;
            if (frameIncludesCurrentValue) {
                currentFrameElements = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameElements = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameElements > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getInt(nthIdx * Integer.BYTES);
                    } else if (n == currentFrameElements + 1) {
                        nthValue = v;
                    } else {
                        nthValue = Decimals.DECIMAL32_NULL;
                    }
                } else {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getInt(nthIdx * Integer.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL32_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL32_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            buffer.putInt((long) loIdx * Integer.BYTES, v);
            loIdx = nextRingIndex(loIdx, bufferSize);
        }

        @Override
        public int getDecimal32(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL32_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            nthValue = Decimals.DECIMAL32_NULL;
            loIdx = 0;
            count = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL32_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putInt((long) i * Integer.BYTES, Decimals.DECIMAL32_NULL);
            }
        }
    }

    public static class Decimal32NthValueOverRowsFrameUnboundedFunction extends BaseWindowFunction implements Reopenable {
        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected int lockedValue = Decimals.DECIMAL32_NULL;
        protected int nthValue = Decimals.DECIMAL32_NULL;
        protected long totalCount = 0;

        public Decimal32NthValueOverRowsFrameUnboundedFunction(Function arg, long rowsHi, int n, int type) {
            super(arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            int v = arg.getDecimal32(record);
            totalCount++;
            if (totalCount == n) {
                lockedValue = v;
            }
            nthValue = totalCount >= (long) n + bufferSize ? lockedValue : Decimals.DECIMAL32_NULL;
        }

        @Override
        public int getDecimal32(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL32_NULL;
            lockedValue = Decimals.DECIMAL32_NULL;
            totalCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            nthValue = Decimals.DECIMAL32_NULL;
            lockedValue = Decimals.DECIMAL32_NULL;
            totalCount = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL32_NULL;
            lockedValue = Decimals.DECIMAL32_NULL;
            totalCount = 0;
        }
    }

    static class Decimal32NthValueOverUnboundedPartitionFrameFunction extends BasePartitionedWindowFunction {

        protected final CairoConfiguration configuration;
        protected final boolean isRange;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final int n;
        protected final int type;
        protected int value;

        public Decimal32NthValueOverUnboundedPartitionFrameFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, boolean isRange, int type, ColumnTypes partitionByKeyTypes, boolean liveView, CairoConfiguration configuration) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.isRange = isRange;
            this.type = type;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int j = 0, len = partitionByKeyTypes.getColumnCount(); j < len; j++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(j));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int j = 0, len = NTH_VALUE_DECIMAL64_TYPES_LV.getColumnCount(); j < len; j++) {
                    valueTypesCopy.add(NTH_VALUE_DECIMAL64_TYPES_LV.getColumnType(j));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            if (mapValue.isNew() && tombstoneValueIndex >= 0) {
                mapValue.putByte(tombstoneValueIndex, (byte) 0);
            }

            if (mapValue.isNew()) {
                if (n == 1) {
                    int v = arg.getDecimal32(record);
                    mapValue.putLong(0, v);
                    value = v;
                } else {
                    mapValue.putLong(0, Decimals.DECIMAL32_NULL);
                    value = Decimals.DECIMAL32_NULL;
                }
                mapValue.putLong(1, 1);
            } else {
                long count = mapValue.getLong(1);
                if (count >= n) {
                    value = (int) mapValue.getLong(0);
                } else {
                    count++;
                    mapValue.putLong(1, count);
                    if (count == n) {
                        int v = arg.getDecimal32(record);
                        mapValue.putLong(0, v);
                        value = v;
                    } else {
                        value = Decimals.DECIMAL32_NULL;
                    }
                }
            }
        }

        @Override
        public int getDecimal32(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_DECIMAL64_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            mapValue.putLong(0, Decimals.DECIMAL32_NULL);
            mapValue.putLong(1, 0L);
            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                mapValue.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putLong(0, source.getLong(offset));
            offset += Long.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(isRange ? " range" : " rows");
            sink.val(" between unbounded preceding and current row)");
        }
    }

    public static class Decimal32NthValueOverUnboundedRowsFrameFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected int value = Decimals.DECIMAL32_NULL;

        public Decimal32NthValueOverUnboundedRowsFrameFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal32(record);
                    isFound = true;
                }
            }
        }

        @Override
        public int getDecimal32(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL32_NULL;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL32_NULL;
        }
    }

    public static class Decimal32NthValueOverWholeResultSetFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected int value = Decimals.DECIMAL32_NULL;

        public Decimal32NthValueOverWholeResultSetFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal32(record);
                    isFound = true;
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putInt(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            clearState();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            clearState();
        }

        private void clearState() {
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL32_NULL;
        }
    }

    static class Decimal64NthValueOverCurrentRowFunction extends BaseWindowFunction {

        private final int n;
        private final int type;
        private long value;

        Decimal64NthValueOverCurrentRowFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            value = n == 1 ? arg.getDecimal64(record) : Decimals.DECIMAL64_NULL;
        }

        @Override
        public long getDecimal64(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    static class Decimal64NthValueOverPartitionFunction extends BasePartitionedWindowFunction {

        private final int n;
        private final int type;

        public Decimal64NthValueOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, int type) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            if (value.isNew()) {
                if (n == 1) {
                    value.putLong(0, arg.getDecimal64(record));
                } else {
                    value.putLong(0, Decimals.DECIMAL64_NULL);
                }
                value.putLong(1, 1);
            } else {
                long count = value.getLong(1) + 1;
                value.putLong(1, count);
                if (count == n) {
                    value.putLong(0, arg.getDecimal64(record));
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            assert value != null;
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), value.getLong(0));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }
    }

    public static class Decimal64NthValueOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction {

        protected static final int RECORD_SIZE = 2 * Long.BYTES;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        protected final CairoConfiguration configuration;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final int initialBufferSize;
        // Deep copy of the partition-by key column types; null outside live-view mode.
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        // Full value layout (incl. tombstone slot) for the snapshot codec; null outside live-view mode.
        protected final ArrayColumnTypes mapValueTypes;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        protected final int timestampIndex;
        protected final int type;
        protected long nthValue;

        public Decimal64NthValueOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            this.n = n;
            this.configuration = configuration;
            this.frameIncludesCurrentValue = rangeHi == 0;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The two indices name the value
         * layout {@link #computeNext(Record)} reads back: slot 1 is the ring's start offset,
         * slot 3 its capacity, with the frame size ahead of them at slot 0. {@code nth_value}
         * has no IGNORE NULLS spelling, so no subclass shifts the pair.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 1, 3, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;
            long timestamp = record.getTimestamp(timestampIndex);
            long d = arg.getDecimal64(record);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;
                memory.putLong(startOffset, timestamp);
                memory.putLong(startOffset + Long.BYTES, d);
                size = 1;
                if (frameIncludesCurrentValue) {
                    frameSize = 1;
                    nthValue = n == 1 ? d : Decimals.DECIMAL64_NULL;
                } else {
                    frameSize = 0;
                    nthValue = Decimals.DECIMAL64_NULL;
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);

                if (!frameLoBounded && frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getLong(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                    return;
                }

                if (frameLoBounded) {
                    long idx = firstIdx;
                    for (long i = 0, nn = size; i < nn; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (frameSize > 0) {
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

                if (size == capacity) {
                    memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                    expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                    capacity = memoryDesc.capacity;
                    startOffset = memoryDesc.startOffset;
                    firstIdx = memoryDesc.firstIdx;
                }
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putLong(slotOffset + Long.BYTES, d);
                size++;

                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                } else {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                }

                if (frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getLong(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                } else {
                    nthValue = Decimals.DECIMAL64_NULL;
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
        }

        @Override
        public long getDecimal64(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_RANGE_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
            freeList.clear();
            nthValue = Decimals.DECIMAL64_NULL;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                value.putLong(2, 0L);
                value.putLong(4, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint nth_value RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putLong(0, source.getFrameSize());
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putLong(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getLong(offset));
                offset += Long.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_LONG;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // nth_value carries no running aggregate, so the scalar slot goes unused -
            // restore recomputes the emitted value from the ring - and frameSize is the
            // in-frame count restore needs. The ring holds every buffered row including
            // nulls, which the shared reader admits.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(0L, frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(memory.getLong(rec), memory.getLong(rec + Long.BYTES));
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE));
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE + Long.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's timestamp width refills
            // the ring and the value converges from the output floor on.
            // Only a bounded frame start declares a finite extent; an unbounded start never
            // reaches a live view, so frameLoBounded gates it.
            return frameLoBounded;
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
            freeList.clear();
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab, rebasing firstIdx to zero. Reused across partitions so a restore
         * that walks thousands of them allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putLong(rec + Long.BYTES, valueBits);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    public static class Decimal64NthValueOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final MemoryARW memory;
        protected final int n;
        protected final int type;
        protected long nthValue;

        public Decimal64NthValueOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            this.excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            this.frameIncludesCurrentValue = rowsHi == 0;
            this.memory = memory;
            this.n = n;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long d = arg.getDecimal64(record);

            long loIdx;
            long startOffset;
            long count;

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                count = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Long.BYTES) - memory.getPageAddress(0);
                mapValue.putLong(1, startOffset);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putLong(startOffset + (long) i * Long.BYTES, Decimals.DECIMAL64_NULL);
                }
            } else {
                loIdx = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                count = mapValue.getLong(2);
            }

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameSize;
            if (frameIncludesCurrentValue) {
                currentFrameSize = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameSize = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameSize > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getLong(startOffset + nthIdx * Long.BYTES);
                    } else if (n == currentFrameSize + 1) {
                        nthValue = d;
                    } else {
                        nthValue = Decimals.DECIMAL64_NULL;
                    }
                } else {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getLong(startOffset + nthIdx * Long.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL64_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL64_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            mapValue.putLong(0, nextRingIndex(loIdx, bufferSize));
            mapValue.putLong(2, count);
            memory.putLong(startOffset + loIdx * Long.BYTES, d);
        }

        @Override
        public long getDecimal64(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_ROWS_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.findValue();
            if (mapValue != null) {
                final long startOffset = mapValue.getLong(1);
                mapValue.putLong(0, 0L);
                mapValue.putLong(2, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putLong(startOffset + (long) i * Long.BYTES, Decimals.DECIMAL64_NULL);
                }
                if (!mapValue.isNew() && tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Long.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                memory.putLong(newStartOffset + (long) i * Long.BYTES, source.getLong(offset));
                offset += Long.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, partitionCountVal);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(1);
            for (int i = 0; i < bufferSize; i++) {
                sink.putLong(memory.getLong(startOffset + (long) i * Long.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's row look-behind refills
            // the ring and the value converges from the output floor on.
            // This class is only built for a bounded frame start (the unbounded-lo case
            // has its own class), so its extent is always finite.
            return true;
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
        }
    }

    public static class Decimal64NthValueOverPartitionRowsFrameUnboundedFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected long nthValue;

        public Decimal64NthValueOverPartitionRowsFrameUnboundedFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsHi,
                Function arg,
                int n,
                int type
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long d = arg.getDecimal64(record);
            long count;
            if (mapValue.isNew()) {
                count = 0;
                mapValue.putLong(1, Decimals.DECIMAL64_NULL);
            } else {
                count = mapValue.getLong(0);
            }
            count++;
            if (count == n) {
                mapValue.putLong(1, d);
            }
            if (count >= (long) n + bufferSize) {
                nthValue = mapValue.getLong(1);
            } else {
                nthValue = Decimals.DECIMAL64_NULL;
            }
            mapValue.putLong(0, count);
        }

        @Override
        public long getDecimal64(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }
    }

    public static class Decimal64NthValueOverRangeFrameFunction extends BaseWindowFunction implements Reopenable {
        protected static final int RECORD_SIZE = 2 * Long.BYTES;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final long initialCapacity;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final int timestampIndex;
        protected final int type;
        protected long capacity;
        protected long firstIdx;
        protected long frameSize;
        protected long nthValue;
        protected long size;
        protected long startOffset;

        public Decimal64NthValueOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                int n,
                int type
        ) {
            super(arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            memory = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
            firstIdx = 0;
            frameSize = 0;
            frameIncludesCurrentValue = rangeHi == 0;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (!frameLoBounded && frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getLong(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                return;
            }

            long timestamp = record.getTimestamp(timestampIndex);
            long d = arg.getDecimal64(record);
            if (frameLoBounded) {
                long idx = firstIdx;
                for (long i = 0, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (frameSize > 0) {
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

            if (size == capacity) {
                memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                capacity = memoryDesc.capacity;
                startOffset = memoryDesc.startOffset;
                firstIdx = memoryDesc.firstIdx;
            }
            long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
            memory.putLong(slotOffset, timestamp);
            memory.putLong(slotOffset + Long.BYTES, d);
            size++;

            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                    if (diff <= maxDiff && diff >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            } else {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            }

            if (frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getLong(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
            } else {
                nthValue = Decimals.DECIMAL64_NULL;
            }
        }

        @Override
        public long getDecimal64(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL64_NULL;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL64_NULL;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }
    }

    public static class Decimal64NthValueOverRowsFrameFunction extends BaseWindowFunction implements Reopenable {
        protected final MemoryARW buffer;
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final int n;
        protected final int type;
        protected long count = 0;
        protected int loIdx = 0;
        protected long nthValue;

        public Decimal64NthValueOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, int n, int type) {
            super(arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            long d = arg.getDecimal64(record);

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameElements;
            if (frameIncludesCurrentValue) {
                currentFrameElements = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameElements = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameElements > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getLong(nthIdx * Long.BYTES);
                    } else if (n == currentFrameElements + 1) {
                        nthValue = d;
                    } else {
                        nthValue = Decimals.DECIMAL64_NULL;
                    }
                } else {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getLong(nthIdx * Long.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL64_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL64_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            buffer.putLong((long) loIdx * Long.BYTES, d);
            loIdx = nextRingIndex(loIdx, bufferSize);
        }

        @Override
        public long getDecimal64(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL64_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            nthValue = Decimals.DECIMAL64_NULL;
            loIdx = 0;
            count = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL64_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putLong((long) i * Long.BYTES, Decimals.DECIMAL64_NULL);
            }
        }
    }

    public static class Decimal64NthValueOverRowsFrameUnboundedFunction extends BaseWindowFunction implements Reopenable {
        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected long lockedValue = Decimals.DECIMAL64_NULL;
        protected long nthValue = Decimals.DECIMAL64_NULL;
        protected long totalCount = 0;

        public Decimal64NthValueOverRowsFrameUnboundedFunction(Function arg, long rowsHi, int n, int type) {
            super(arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            long d = arg.getDecimal64(record);
            totalCount++;
            if (totalCount == n) {
                lockedValue = d;
            }
            nthValue = totalCount >= (long) n + bufferSize ? lockedValue : Decimals.DECIMAL64_NULL;
        }

        @Override
        public long getDecimal64(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL64_NULL;
            lockedValue = Decimals.DECIMAL64_NULL;
            totalCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            nthValue = Decimals.DECIMAL64_NULL;
            lockedValue = Decimals.DECIMAL64_NULL;
            totalCount = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL64_NULL;
            lockedValue = Decimals.DECIMAL64_NULL;
            totalCount = 0;
        }
    }

    static class Decimal64NthValueOverUnboundedPartitionFrameFunction extends BasePartitionedWindowFunction {

        protected final CairoConfiguration configuration;
        protected final boolean isRange;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        // Full value layout (incl. tombstone slot) for newCompactionScratch + the snapshot codec; null outside live-view mode.
        protected final ArrayColumnTypes mapValueTypes;
        protected final int n;
        protected final int type;
        protected long value;

        public Decimal64NthValueOverUnboundedPartitionFrameFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, boolean isRange, int type, ColumnTypes partitionByKeyTypes, boolean liveView, CairoConfiguration configuration) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.isRange = isRange;
            this.type = type;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_DECIMAL64_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_DECIMAL64_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            if (mapValue.isNew() && tombstoneValueIndex >= 0) {
                mapValue.putByte(tombstoneValueIndex, (byte) 0);
            }

            if (mapValue.isNew()) {
                if (n == 1) {
                    long d = arg.getDecimal64(record);
                    mapValue.putLong(0, d);
                    value = d;
                } else {
                    mapValue.putLong(0, Decimals.DECIMAL64_NULL);
                    value = Decimals.DECIMAL64_NULL;
                }
                mapValue.putLong(1, 1);
            } else {
                long count = mapValue.getLong(1);
                if (count >= n) {
                    value = mapValue.getLong(0);
                } else {
                    count++;
                    mapValue.putLong(1, count);
                    if (count == n) {
                        long d = arg.getDecimal64(record);
                        mapValue.putLong(0, d);
                        value = d;
                    } else {
                        value = Decimals.DECIMAL64_NULL;
                    }
                }
            }
        }

        @Override
        public long getDecimal64(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_DECIMAL64_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            mapValue.putLong(0, Decimals.DECIMAL64_NULL);
            mapValue.putLong(1, 0L);
            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                mapValue.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putLong(0, source.getLong(offset));
            offset += Long.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(isRange ? " range" : " rows");
            sink.val(" between unbounded preceding and current row)");
        }
    }

    public static class Decimal64NthValueOverUnboundedRowsFrameFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected long value = Decimals.DECIMAL64_NULL;

        public Decimal64NthValueOverUnboundedRowsFrameFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal64(record);
                    isFound = true;
                }
            }
        }

        @Override
        public long getDecimal64(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL64_NULL;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL64_NULL;
        }
    }

    public static class Decimal64NthValueOverWholeResultSetFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected long value = Decimals.DECIMAL64_NULL;

        public Decimal64NthValueOverWholeResultSetFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal64(record);
                    isFound = true;
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putLong(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            clearState();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            clearState();
        }

        private void clearState() {
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL64_NULL;
        }
    }

    static class Decimal8NthValueOverCurrentRowFunction extends BaseWindowFunction {

        private final int n;
        private final int type;
        private byte value;

        Decimal8NthValueOverCurrentRowFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            value = n == 1 ? arg.getDecimal8(record) : Decimals.DECIMAL8_NULL;
        }

        @Override
        public byte getDecimal8(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    static class Decimal8NthValueOverPartitionFunction extends BasePartitionedWindowFunction {

        private final int n;
        private final int type;

        public Decimal8NthValueOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, int type) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            if (value.isNew()) {
                if (n == 1) {
                    value.putLong(0, arg.getDecimal8(record));
                } else {
                    value.putLong(0, Decimals.DECIMAL8_NULL);
                }
                value.putLong(1, 1);
            } else {
                long count = value.getLong(1) + 1;
                value.putLong(1, count);
                if (count == n) {
                    value.putLong(0, arg.getDecimal8(record));
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            assert value != null;
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), (byte) value.getLong(0));
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(')');
        }
    }

    public static class Decimal8NthValueOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction {

        protected static final int RECORD_SIZE = Long.BYTES + Byte.BYTES;
        // Retained for the live-view frontier sweep, which sizes both of its scratch
        // containers - the state map and the ring arena - from it.
        protected final CairoConfiguration configuration;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final int initialBufferSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        protected final int timestampIndex;
        protected final int type;
        protected byte nthValue;

        public Decimal8NthValueOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            this.n = n;
            this.configuration = configuration;
            this.frameIncludesCurrentValue = rangeHi == 0;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 5;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        /**
         * Enrols this function in the live-view frontier sweep. The two indices name the value
         * layout {@link #computeNext(Record)} reads back: slot 1 is the ring's start offset,
         * slot 3 its capacity, with the frame size ahead of them at slot 0. {@code nth_value}
         * has no IGNORE NULLS spelling, so no subclass shifts the pair.
         */
        @Override
        protected void copyRingSlab(MapValue srcValue, MapValue dstValue, MemoryARW scratch) {
            AbstractWindowFunctionFactory.copyRingSlab(srcValue, dstValue, memory, scratch, 1, 3, RECORD_SIZE);
        }

        @Override
        public MemoryARW getRingArena() {
            return memory;
        }

        @Override
        protected LongList getRingFreeList() {
            return freeList;
        }

        @Override
        protected MemoryARW newCompactionRingScratch() {
            return Vm.getCARWInstance(
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(),
                    MemoryTag.NATIVE_CIRCULAR_BUFFER
            );
        }

        @Override
        protected Map newCompactionScratch() {
            // Outside live-view mode the layout copies were never taken, and nothing calls the
            // sweep either; keep the opt-out rather than dereference a null layout.
            return liveView ? MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes) : null;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            long frameSize;
            long startOffset;
            long size;
            long capacity;
            long firstIdx;
            long timestamp = record.getTimestamp(timestampIndex);
            byte b = arg.getDecimal8(record);

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                capacity = initialBufferSize;
                startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
                firstIdx = 0;
                memory.putLong(startOffset, timestamp);
                memory.putByte(startOffset + Long.BYTES, b);
                size = 1;
                if (frameIncludesCurrentValue) {
                    frameSize = 1;
                    nthValue = n == 1 ? b : Decimals.DECIMAL8_NULL;
                } else {
                    frameSize = 0;
                    nthValue = Decimals.DECIMAL8_NULL;
                }
            } else {
                frameSize = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                size = mapValue.getLong(2);
                capacity = mapValue.getLong(3);
                firstIdx = mapValue.getLong(4);

                if (!frameLoBounded && frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getByte(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                    return;
                }

                if (frameLoBounded) {
                    long idx = firstIdx;
                    for (long i = 0, nn = size; i < nn; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (frameSize > 0) {
                                frameSize--;
                            }
                            idx = nextRingIndex(idx, capacity);
                            size--;
                        } else {
                            break;
                        }
                    }
                    firstIdx = idx;
                }

                if (size == capacity) {
                    memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                    expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                    capacity = memoryDesc.capacity;
                    startOffset = memoryDesc.startOffset;
                    firstIdx = memoryDesc.firstIdx;
                }
                long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
                memory.putLong(slotOffset, timestamp);
                memory.putByte(slotOffset + Long.BYTES, b);
                size++;

                if (frameLoBounded) {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                        if (diff <= maxDiff && diff >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                } else {
                    long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                    for (long i = frameSize; i < size; i++) {
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                            frameSize++;
                            idx = nextRingIndex(idx, capacity);
                        } else {
                            break;
                        }
                    }
                }

                if (frameSize >= n) {
                    long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                    nthValue = memory.getByte(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                } else {
                    nthValue = Decimals.DECIMAL8_NULL;
                }
            }

            mapValue.putLong(0, frameSize);
            mapValue.putLong(1, startOffset);
            mapValue.putLong(2, size);
            mapValue.putLong(3, capacity);
            mapValue.putLong(4, firstIdx);
        }

        @Override
        public byte getDecimal8(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_RANGE_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
            freeList.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
            freeList.clear();
            nthValue = Decimals.DECIMAL8_NULL;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putLong(0, 0L);
                value.putLong(2, 0L);
                value.putLong(4, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(0)
                        .put("live view checkpoint nth_value RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putLong(0, source.getFrameSize());
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long frameSize = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putByte(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getByte(offset));
                offset += Byte.BYTES;
            }
            value.putLong(0, frameSize);
            value.putLong(1, newStartOffset);
            value.putLong(2, size);
            value.putLong(3, capacity);
            value.putLong(4, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointRingValueKind() {
            return LiveViewCheckpointRangeRingStateReader.VALUE_KIND_LONG;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            // nth_value carries no running aggregate, so the scalar slot goes unused -
            // restore recomputes the emitted value from the ring - and frameSize is the
            // in-frame count restore needs. The ring holds every buffered row including
            // nulls, which the shared reader admits.
            final long frameSize = value.getLong(0);
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putScalarState(0L, frameSize);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(memory.getLong(rec), memory.getByte(rec + Long.BYTES));
            }
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            final long startOffset = value.getLong(1);
            final long size = value.getLong(2);
            final long capacity = value.getLong(3);
            final long firstIdx = value.getLong(4);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long idx = (firstIdx + i) % capacity;
                sink.putLong(memory.getLong(startOffset + idx * RECORD_SIZE));
                sink.putByte(memory.getByte(startOffset + idx * RECORD_SIZE + Long.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's timestamp width refills
            // the ring and the value converges from the output floor on.
            // Only a bounded frame start declares a finite extent; an unbounded start never
            // reaches a live view, so frameLoBounded gates it.
            return frameLoBounded;
        }

        @Override
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
            freeList.clear();
        }

        /**
         * Writes restored ring rows straight into the partition's freshly sized
         * slab, rebasing firstIdx to zero. Reused across partitions so a restore
         * that walks thousands of them allocates nothing per partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putByte(rec + Long.BYTES, (byte) valueBits);
                rows++;
            }

            private void of(long startOffset) {
                this.startOffset = startOffset;
                this.rows = 0;
            }
        }
    }

    public static class Decimal8NthValueOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final MemoryARW memory;
        protected final int n;
        protected final int type;
        protected byte nthValue;

        public Decimal8NthValueOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                int n,
                int type,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            this.excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            this.frameIncludesCurrentValue = rowsHi == 0;
            this.memory = memory;
            this.n = n;
            this.type = type;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            byte b = arg.getDecimal8(record);

            long loIdx;
            long startOffset;
            long count;

            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
                loIdx = 0;
                count = 0;
                startOffset = memory.appendAddressFor((long) bufferSize * Byte.BYTES) - memory.getPageAddress(0);
                mapValue.putLong(1, startOffset);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putByte(startOffset + (long) i * Byte.BYTES, Decimals.DECIMAL8_NULL);
                }
            } else {
                loIdx = mapValue.getLong(0);
                startOffset = mapValue.getLong(1);
                count = mapValue.getLong(2);
            }

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameSize;
            if (frameIncludesCurrentValue) {
                currentFrameSize = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameSize = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameSize > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getByte(startOffset + nthIdx * Byte.BYTES);
                    } else if (n == currentFrameSize + 1) {
                        nthValue = b;
                    } else {
                        nthValue = Decimals.DECIMAL8_NULL;
                    }
                } else {
                    if (n <= currentFrameSize) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = memory.getByte(startOffset + nthIdx * Byte.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL8_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL8_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            mapValue.putLong(0, nextRingIndex(loIdx, bufferSize));
            mapValue.putLong(2, count);
            memory.putByte(startOffset + loIdx * Byte.BYTES, b);
        }

        @Override
        public byte getDecimal8(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_OVER_PARTITION_ROWS_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void onCheckpointRestoreBegin() {
            super.onCheckpointRestoreBegin();
            memory.jumpTo(0);
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            super.reopen();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.findValue();
            if (mapValue != null) {
                final long startOffset = mapValue.getLong(1);
                mapValue.putLong(0, 0L);
                mapValue.putLong(2, 0L);
                for (int i = 0; i < bufferSize; i++) {
                    memory.putByte(startOffset + (long) i * Byte.BYTES, Decimals.DECIMAL8_NULL);
                }
                if (!mapValue.isNew() && tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long ringBytes = (long) bufferSize * Byte.BYTES;
            final long loIdx = source.getLong(offset);
            offset += Long.BYTES;
            final long partitionCountVal = source.getLong(offset);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                memory.putByte(newStartOffset + (long) i * Byte.BYTES, source.getByte(offset));
                offset += Byte.BYTES;
            }
            value.putLong(0, loIdx);
            value.putLong(1, newStartOffset);
            value.putLong(2, partitionCountVal);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            super.setMemoryTracker(tracker);
            memory.setMemoryTracker(tracker);
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(1);
            for (int i = 0; i < bufferSize; i++) {
                sink.putByte(memory.getByte(startOffset + (long) i * Byte.BYTES));
            }
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // The ring holds the frame's own rows and nth_value emits the k-th element from
            // the frame start, always inside it, so a warm-up over the frame's row look-behind refills
            // the ring and the value converges from the output floor on.
            // This class is only built for a bounded frame start (the unbounded-lo case
            // has its own class), so its extent is always finite.
            return true;
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            memory.truncate();
        }
    }

    public static class Decimal8NthValueOverPartitionRowsFrameUnboundedFunction extends BasePartitionedWindowFunction {

        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected byte nthValue;

        public Decimal8NthValueOverPartitionRowsFrameUnboundedFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsHi,
                Function arg,
                int n,
                int type
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            byte b = arg.getDecimal8(record);
            long count;
            if (mapValue.isNew()) {
                count = 0;
                mapValue.putLong(1, Decimals.DECIMAL8_NULL);
            } else {
                count = mapValue.getLong(0);
            }
            count++;
            if (count == n) {
                mapValue.putLong(1, b);
            }
            if (count >= (long) n + bufferSize) {
                nthValue = (byte) mapValue.getLong(1);
            } else {
                nthValue = Decimals.DECIMAL8_NULL;
            }
            mapValue.putLong(0, count);
        }

        @Override
        public byte getDecimal8(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }
    }

    public static class Decimal8NthValueOverRangeFrameFunction extends BaseWindowFunction implements Reopenable {
        protected static final int RECORD_SIZE = Long.BYTES + Byte.BYTES;
        protected final boolean frameIncludesCurrentValue;
        protected final boolean frameLoBounded;
        protected final LongList freeList = new LongList();
        protected final long initialCapacity;
        protected final long maxDiff;
        protected final MemoryARW memory;
        protected final RingBufferDesc memoryDesc = new RingBufferDesc();
        protected final long minDiff;
        protected final int n;
        protected final int timestampIndex;
        protected final int type;
        protected long capacity;
        protected long firstIdx;
        protected long frameSize;
        protected byte nthValue;
        protected long size;
        protected long startOffset;

        public Decimal8NthValueOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                int n,
                int type
        ) {
            super(arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Math.abs(rangeHi);
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            initialCapacity = configuration.getSqlWindowStorePageSize() / RECORD_SIZE;
            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            memory = Vm.getCARWInstance(configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowStoreMaxPages(), MemoryTag.NATIVE_CIRCULAR_BUFFER);
            firstIdx = 0;
            frameSize = 0;
            frameIncludesCurrentValue = rangeHi == 0;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            if (!frameLoBounded && frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getByte(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
                return;
            }

            long timestamp = record.getTimestamp(timestampIndex);
            byte b = arg.getDecimal8(record);
            if (frameLoBounded) {
                long idx = firstIdx;
                for (long i = 0, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (frameSize > 0) {
                            frameSize--;
                        }
                        idx = nextRingIndex(idx, capacity);
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = idx;
            }

            if (size == capacity) {
                memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                capacity = memoryDesc.capacity;
                startOffset = memoryDesc.startOffset;
                firstIdx = memoryDesc.firstIdx;
            }
            long slotOffset = startOffset + wrapRingIndex(firstIdx + size, capacity) * RECORD_SIZE;
            memory.putLong(slotOffset, timestamp);
            memory.putByte(slotOffset + Long.BYTES, b);
            size++;

            if (frameLoBounded) {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);
                    if (diff <= maxDiff && diff >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            } else {
                long idx = wrapRingIndex(firstIdx + frameSize, capacity);
                for (long i = frameSize, nn = size; i < nn; i++) {
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) >= minDiff) {
                        frameSize++;
                        idx = nextRingIndex(idx, capacity);
                    } else {
                        break;
                    }
                }
            }

            if (frameSize >= n) {
                long nthIdx = wrapRingIndex(firstIdx + n - 1, capacity);
                nthValue = memory.getByte(startOffset + nthIdx * RECORD_SIZE + Long.BYTES);
            } else {
                nthValue = Decimals.DECIMAL8_NULL;
            }
        }

        @Override
        public byte getDecimal8(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL8_NULL;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            memory.setMemoryTracker(tracker);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("range between ");
            if (frameLoBounded) {
                sink.val(maxDiff).val(" preceding");
            } else {
                sink.val("unbounded preceding");
            }
            sink.val(" and ");
            if (minDiff == 0) {
                sink.val("current row");
            } else {
                sink.val(minDiff).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL8_NULL;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            frameSize = 0;
            size = 0;
            freeList.clear();
        }
    }

    public static class Decimal8NthValueOverRowsFrameFunction extends BaseWindowFunction implements Reopenable {
        protected final MemoryARW buffer;
        protected final int bufferSize;
        protected final int excludeCount;
        protected final boolean frameIncludesCurrentValue;
        protected final int frameSize;
        protected final int n;
        protected final int type;
        protected long count = 0;
        protected int loIdx = 0;
        protected byte nthValue;

        public Decimal8NthValueOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, int n, int type) {
            super(arg);
            assert rowsLo > Long.MIN_VALUE;
            frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
            bufferSize = (int) Math.abs(rowsLo);
            excludeCount = rowsHi < 0 ? (int) Math.abs(rowsHi) : 0;
            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
            this.n = n;
            this.type = type;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            checkRowsBufferSize(bufferSize);
            byte b = arg.getDecimal8(record);

            long effectiveCount = Math.min(count, bufferSize);
            long currentFrameElements;
            if (frameIncludesCurrentValue) {
                currentFrameElements = Math.min(effectiveCount, frameSize);
            } else {
                currentFrameElements = Math.clamp(count + 1 - excludeCount, 0, frameSize);
            }

            if (currentFrameElements > 0 || (count == 0 && frameIncludesCurrentValue)) {
                long frameStartIdx = wrapRingIndex(loIdx + bufferSize - effectiveCount, bufferSize);
                if (frameIncludesCurrentValue) {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getByte(nthIdx * Byte.BYTES);
                    } else if (n == currentFrameElements + 1) {
                        nthValue = b;
                    } else {
                        nthValue = Decimals.DECIMAL8_NULL;
                    }
                } else {
                    if (n <= currentFrameElements) {
                        long nthIdx = wrapRingIndex(frameStartIdx + n - 1, bufferSize);
                        nthValue = buffer.getByte(nthIdx * Byte.BYTES);
                    } else {
                        nthValue = Decimals.DECIMAL8_NULL;
                    }
                }
            } else {
                nthValue = Decimals.DECIMAL8_NULL;
            }

            count = Math.min(count + 1, bufferSize);
            buffer.putByte((long) loIdx * Byte.BYTES, b);
            loIdx = nextRingIndex(loIdx, bufferSize);
        }

        @Override
        public byte getDecimal8(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL8_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            nthValue = Decimals.DECIMAL8_NULL;
            loIdx = 0;
            count = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between ");
            sink.val(bufferSize);
            sink.val(" preceding and ");
            if (frameIncludesCurrentValue) {
                sink.val("current row");
            } else {
                sink.val(excludeCount).val(" preceding");
            }
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL8_NULL;
            loIdx = 0;
            initBuffer();
            count = 0;
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putByte((long) i * Byte.BYTES, Decimals.DECIMAL8_NULL);
            }
        }
    }

    public static class Decimal8NthValueOverRowsFrameUnboundedFunction extends BaseWindowFunction implements Reopenable {
        protected final int bufferSize;
        protected final int n;
        protected final int type;
        protected byte lockedValue = Decimals.DECIMAL8_NULL;
        protected byte nthValue = Decimals.DECIMAL8_NULL;
        protected long totalCount = 0;

        public Decimal8NthValueOverRowsFrameUnboundedFunction(Function arg, long rowsHi, int n, int type) {
            super(arg);
            assert rowsHi < 0 && rowsHi != Long.MIN_VALUE;
            this.bufferSize = (int) Math.abs(rowsHi);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            byte b = arg.getDecimal8(record);
            totalCount++;
            if (totalCount == n) {
                lockedValue = b;
            }
            nthValue = totalCount >= (long) n + bufferSize ? lockedValue : Decimals.DECIMAL8_NULL;
        }

        @Override
        public byte getDecimal8(Record rec) {
            return nthValue;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), nthValue);
        }

        @Override
        public void reopen() {
            nthValue = Decimals.DECIMAL8_NULL;
            lockedValue = Decimals.DECIMAL8_NULL;
            totalCount = 0;
        }

        @Override
        public void reset() {
            super.reset();
            nthValue = Decimals.DECIMAL8_NULL;
            lockedValue = Decimals.DECIMAL8_NULL;
            totalCount = 0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val(" rows between unbounded preceding and ");
            sink.val(bufferSize).val(" preceding");
            sink.val(')');
        }

        @Override
        public void toTop() {
            super.toTop();
            nthValue = Decimals.DECIMAL8_NULL;
            lockedValue = Decimals.DECIMAL8_NULL;
            totalCount = 0;
        }
    }

    static class Decimal8NthValueOverUnboundedPartitionFrameFunction extends BasePartitionedWindowFunction {

        protected final CairoConfiguration configuration;
        protected final boolean isRange;
        protected final ArrayColumnTypes keyColumnTypes;
        protected final boolean liveView;
        protected final ArrayColumnTypes mapValueTypes;
        protected final int n;
        protected final int type;
        protected byte value;

        public Decimal8NthValueOverUnboundedPartitionFrameFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, int n, boolean isRange, int type, ColumnTypes partitionByKeyTypes, boolean liveView, CairoConfiguration configuration) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.n = n;
            this.isRange = isRange;
            this.type = type;
            this.liveView = liveView;
            this.configuration = configuration;
            this.keyColumnTypes = new ArrayColumnTypes();
            for (int i = 0, len = partitionByKeyTypes.getColumnCount(); i < len; i++) {
                this.keyColumnTypes.add(partitionByKeyTypes.getColumnType(i));
            }
            if (liveView) {
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, len = NTH_VALUE_DECIMAL64_TYPES_LV.getColumnCount(); i < len; i++) {
                    valueTypesCopy.add(NTH_VALUE_DECIMAL64_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 2;
            } else {
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        @Override
        public void computeNext(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            if (mapValue.isNew() && tombstoneValueIndex >= 0) {
                mapValue.putByte(tombstoneValueIndex, (byte) 0);
            }

            if (mapValue.isNew()) {
                if (n == 1) {
                    byte b = arg.getDecimal8(record);
                    mapValue.putLong(0, b);
                    value = b;
                } else {
                    mapValue.putLong(0, Decimals.DECIMAL8_NULL);
                    value = Decimals.DECIMAL8_NULL;
                }
                mapValue.putLong(1, 1);
            } else {
                long count = mapValue.getLong(1);
                if (count >= n) {
                    value = (byte) mapValue.getLong(0);
                } else {
                    count++;
                    mapValue.putLong(1, count);
                    if (count == n) {
                        byte b = arg.getDecimal8(record);
                        mapValue.putLong(0, b);
                        value = b;
                    } else {
                        value = Decimals.DECIMAL8_NULL;
                    }
                }
            }
        }

        @Override
        public byte getDecimal8(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : NTH_VALUE_DECIMAL64_TYPES.getColumnCount();
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void resetPartition(Record record) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();
            mapValue.putLong(0, Decimals.DECIMAL8_NULL);
            mapValue.putLong(1, 0L);
            if (mapValue.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    mapValue.putByte(tombstoneValueIndex, (byte) 0);
                }
            } else if (tombstoneValueIndex >= 0 && mapValue.getByte(tombstoneValueIndex) != 1) {
                mapValue.putByte(tombstoneValueIndex, (byte) 1);
                tombstoneCount++;
            }
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            value.putLong(0, source.getLong(offset));
            offset += Long.BYTES;
            value.putLong(1, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putLong(value.getLong(0));
            sink.putLong(value.getLong(1));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (");
            sink.val("partition by ");
            sink.val(partitionByRecord.getFunctions());
            sink.val(isRange ? " range" : " rows");
            sink.val(" between unbounded preceding and current row)");
        }
    }

    public static class Decimal8NthValueOverUnboundedRowsFrameFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected byte value = Decimals.DECIMAL8_NULL;

        public Decimal8NthValueOverUnboundedRowsFrameFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public void computeNext(Record record) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal8(record);
                    isFound = true;
                }
            }
        }

        @Override
        public byte getDecimal8(Record rec) {
            return value;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL8_NULL;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL8_NULL;
        }
    }

    public static class Decimal8NthValueOverWholeResultSetFunction extends BaseWindowFunction {
        protected final int n;
        protected final int type;
        protected long count;
        protected boolean isFound;
        protected byte value = Decimals.DECIMAL8_NULL;

        public Decimal8NthValueOverWholeResultSetFunction(Function arg, int n, int type) {
            super(arg);
            this.n = n;
            this.type = type;
        }

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.TWO_PASS;
        }

        @Override
        public int getType() {
            return type;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            if (!isFound) {
                count++;
                if (count == n) {
                    value = arg.getDecimal8(record);
                    isFound = true;
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putByte(spi.getAddress(recordOffset, columnIndex), value);
        }

        @Override
        public void reset() {
            super.reset();
            clearState();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(',').val(n).val(')');
            sink.val(" over ()");
        }

        @Override
        public void toTop() {
            super.toTop();
            clearState();
        }

        private void clearState() {
            count = 0;
            isFound = false;
            value = Decimals.DECIMAL8_NULL;
        }
    }

    static {
        NTH_VALUE_DECIMAL128_TYPES = new ArrayColumnTypes();
        NTH_VALUE_DECIMAL128_TYPES.add(ColumnType.DECIMAL128);
        NTH_VALUE_DECIMAL128_TYPES.add(ColumnType.LONG);

        NTH_VALUE_DECIMAL128_TYPES_LV = new ArrayColumnTypes();
        NTH_VALUE_DECIMAL128_TYPES_LV.add(ColumnType.DECIMAL128); // slot 0: captured value
        NTH_VALUE_DECIMAL128_TYPES_LV.add(ColumnType.LONG);       // slot 1: row count within partition
        NTH_VALUE_DECIMAL128_TYPES_LV.add(ColumnType.BYTE);       // slot 2: tombstone (anchor-driven compaction)

        NTH_VALUE_DECIMAL256_TYPES = new ArrayColumnTypes();
        NTH_VALUE_DECIMAL256_TYPES.add(ColumnType.DECIMAL256);
        NTH_VALUE_DECIMAL256_TYPES.add(ColumnType.LONG);

        NTH_VALUE_DECIMAL256_TYPES_LV = new ArrayColumnTypes();
        NTH_VALUE_DECIMAL256_TYPES_LV.add(ColumnType.DECIMAL256); // slot 0: captured value
        NTH_VALUE_DECIMAL256_TYPES_LV.add(ColumnType.LONG);       // slot 1: row count within partition
        NTH_VALUE_DECIMAL256_TYPES_LV.add(ColumnType.BYTE);       // slot 2: tombstone (anchor-driven compaction)
    }

    static {
        NTH_VALUE_DECIMAL64_TYPES = new ArrayColumnTypes();
        NTH_VALUE_DECIMAL64_TYPES.add(ColumnType.LONG);
        NTH_VALUE_DECIMAL64_TYPES.add(ColumnType.LONG);

        NTH_VALUE_DECIMAL64_TYPES_LV = new ArrayColumnTypes();
        NTH_VALUE_DECIMAL64_TYPES_LV.add(ColumnType.LONG); // slot 0: captured value
        NTH_VALUE_DECIMAL64_TYPES_LV.add(ColumnType.LONG); // slot 1: row count within partition
        NTH_VALUE_DECIMAL64_TYPES_LV.add(ColumnType.BYTE); // slot 2: tombstone (anchor-driven compaction)

        NTH_VALUE_OVER_PARTITION_RANGE_TYPES = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES.add(ColumnType.LONG);

        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.add(ColumnType.LONG); // slot 0: frameSize
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.add(ColumnType.LONG); // slot 1: startOffset
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.add(ColumnType.LONG); // slot 2: size
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.add(ColumnType.LONG); // slot 3: capacity
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.add(ColumnType.LONG); // slot 4: firstIdx
        NTH_VALUE_OVER_PARTITION_RANGE_TYPES_LV.add(ColumnType.BYTE); // slot 5: tombstone (anchor-driven compaction)

        NTH_VALUE_OVER_PARTITION_ROWS_TYPES = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES.add(ColumnType.LONG);

        NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.add(ColumnType.LONG); // slot 0: loIdx
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.add(ColumnType.LONG); // slot 1: startOffset
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.add(ColumnType.LONG); // slot 2: count
        NTH_VALUE_OVER_PARTITION_ROWS_TYPES_LV.add(ColumnType.BYTE); // slot 3: tombstone (anchor-driven compaction)

        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_NARROW_TYPES.add(ColumnType.LONG);

        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL128_TYPES = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL128_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL128_TYPES.add(ColumnType.DECIMAL128);

        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL256_TYPES = new ArrayColumnTypes();
        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL256_TYPES.add(ColumnType.LONG);
        NTH_VALUE_OVER_PARTITION_ROWS_UNBOUNDED_DECIMAL256_TYPES.add(ColumnType.DECIMAL256);
    }
}
