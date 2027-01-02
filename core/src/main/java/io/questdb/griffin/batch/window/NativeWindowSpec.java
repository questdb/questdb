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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.batch.kernel.NativeSort;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import org.jetbrains.annotations.Nullable;

/**
 * Lowers the calls of a window that share a PARTITION BY to a specification of {@link NativeWindow}, over an input whose
 * columns hold every value that the calls read: the keys, the arguments in the types that
 * {@link BatchWindowCompiler#argumentType} names, and the designated timestamp.
 * <p>
 * Rows that compare equal in an ORDER BY have the order of the input, and LEGACY sorts for lead() and for last_value()
 * over the partition by the reverse of the ORDER BY, equal rows still in the order of the input. Over an ORDER BY that
 * takes a sort these calls therefore become lag() and first_value() over its reverse.
 */
public final class NativeWindowSpec implements QuietCloseable {
    private static final int CALL_ARGS = 2;
    private static final int CALL_ARG_COUNT = 3;
    private static final int CALL_EXCLUSION = 7;
    private static final int CALL_FAMILY = 0;
    private static final int CALL_FRAME_MODE = 4;
    private static final int CALL_HI_KIND = 6;
    private static final int CALL_INTS = 11;
    private static final int CALL_IS_IGNORING_NULLS = 8;
    private static final int CALL_LO_KIND = 5;
    private static final int CALL_ORDER = 9;
    private static final int CALL_POSITION = 10;
    private static final int CALL_RESULT = 1;
    private static final int FRAME_LONGS = 8;
    // the family of the aggregates of a GROUP BY, see create.rs
    private static final String GROUP = "GROUP";
    // the family that checks the total bytes of string_agg() results, see create.rs
    private static final String TEXT_LIMIT = "TEXT_LIMIT";
    // the order of a call that asks for the rows in the order of the input and nothing else
    private static final int INPUT_ORDER = -1;
    private static final int KEPT_COLUMN = 0;
    private static final int KEPT_INTS = 3;
    private static final int KEPT_IS_OUTPUT = 2;
    private static final int KEPT_TYPE = 1;
    private static final int ORDER_DELIVERED_KEYS = 2;
    private static final int ORDER_HAS_EXACT_PEERS = 3;
    private static final int ORDER_INTS = 4;
    private static final int ORDER_KEYS = 0;
    private static final int ORDER_KEY_COUNT = 1;
    private final IntList args = new IntList();
    private final IntList calls = new IntList();
    // the bounds of the frame of each call
    private final LongList frames = new LongList();
    // the input column of each kept column, its type, and whether the window puts it out
    private final IntList kept = new IntList();
    // the input column of each key of the PARTITION BY, and its type
    private final IntList keys = new IntList();
    // the kept column of each key of an ORDER BY, and the flags of the key
    private final IntList orderKeys = new IntList();
    private final IntList orders = new IntList();
    // the constants of each call
    private final ObjList<LongList> parameters = new ObjList<>();
    // what an execution sets among the constants of each call, or null
    private final ObjList<SubsampleParameters> subsampleParameters = new ObjList<>();
    // the kept columns that a call or an order reads, which come before those that the window puts out alone
    private int readCount;
    private int time = -1;

    NativeWindowSpec() {
    }

    /**
     * Adds {@code call} over the window of {@code spec} and its {@code frame}. {@code arguments}: the input columns of the
     * values it reads, the default of lag() and lead() among them, each with its type. {@code constants}: see
     * {@link BatchWindowCompiler#nativeParameters}. {@code subsample}: what each execution sets among them, or null; the
     * specification owns it. {@code orderBy}: the input columns of the ORDER BY, each with its type.
     * {@code deliveredKeys}: leading ORDER BY keys delivered by the input (+n forward, -n reverse, 0 none).
     * {@code hasExactPeers}: rows are peers only when the bytes of their keys are equal.
     */
    void addCall(FunctionExpression call, WindowSpec spec, WindowFrame frame, IntList arguments, LongList constants,
                 @Nullable SubsampleParameters subsample, IntList orderBy, int deliveredKeys, boolean hasExactPeers) {
        subsampleParameters.add(subsample);
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        final int keyCount = orderBy.size() / 2;
        final boolean isSorted = keyCount > 0 && !spec.isOrderDelivered();
        final WindowLowering.Family mirrored = isSorted ? mirror(family, frame, constants) : family;
        final boolean isReversed = mirrored != family;
        final int effectiveDelivered = isSorted ? (isReversed ? -deliveredKeys : deliveredKeys) : keyCount;
        final int firstArg = args.size();
        for (int i = 0, n = arguments.size(); i < n; i += 2) {
            args.add(keep(arguments.getQuick(i), arguments.getQuick(i + 1)));
        }
        calls.add(call.isAggregate() ? codeOfGroup() : codeOf(mirrored));
        calls.add(call.getDataType());
        calls.add(firstArg);
        calls.add(args.size() - firstArg);
        calls.add(frame.frameMode);
        calls.add(frame.loKind);
        calls.add(frame.hiKind);
        calls.add(frame.exclusion);
        calls.add(frame.isIgnoreNulls ? 1 : 0);
        calls.add(isSorted || BatchWindowCompiler.readsPeers(call, frame) || frame.isGenericRange()
                ? order(spec, orderBy, effectiveDelivered, isReversed, hasExactPeers) : INPUT_ORDER);
        calls.add(BatchWindowCompiler.errorPosition(call));
        frames.add(frame.loL0);
        frames.add(frame.loL1);
        frames.add(frame.loL2);
        frames.add(frame.loL3);
        frames.add(frame.hiL0);
        frames.add(frame.hiL1);
        frames.add(frame.hiL2);
        frames.add(frame.hiL3);
        parameters.add(constants);
        readCount = getKeptCount();
    }

    /**
     * Adds a key of the PARTITION BY, input column {@code column} of {@code type}.
     */
    void addKey(int column, int type) {
        keys.add(column);
        keys.add(type);
    }

    /**
     * Adds a running limit of {@code maxBytes} bytes on the texts of input column {@code column} of {@code type}, whose
     * failure points at {@code position}.
     */
    void addTextLimit(int column, int type, long maxBytes, int position) {
        subsampleParameters.add(null);
        final int firstArg = args.size();
        args.add(keep(column, type));
        calls.add(codeOfTextLimit());
        calls.add(ColumnType.LONG);
        calls.add(firstArg);
        calls.add(1);
        calls.add(NativeWindow.FRAME_MODE_ROWS);
        calls.add(NativeWindow.BOUND_UNBOUNDED_PRECEDING);
        calls.add(NativeWindow.BOUND_CURRENT_ROW);
        calls.add(NativeWindow.EXCLUSION_NO_OTHERS);
        calls.add(0);
        calls.add(INPUT_ORDER);
        calls.add(position);
        for (int k = 0; k < FRAME_LONGS; k++) {
            frames.add(0);
        }
        final LongList constants = new LongList(1);
        constants.add(maxBytes);
        parameters.add(constants);
        readCount = getKeptCount();
    }

    /**
     * Has the window put out no column of its input, see {@link #putOut}.
     */
    void clearOutputs() {
        kept.setPos(readCount * KEPT_INTS);
        for (int i = 0; i < readCount; i++) {
            kept.setQuick(i * KEPT_INTS + KEPT_IS_OUTPUT, 0);
        }
    }

    @Override
    public void close() {
        Misc.freeObjListAndClear(subsampleParameters);
    }

    /**
     * The specification for the execution of {@code executionContext}, which the caller destroys.
     */
    long create(SqlExecutionContext executionContext) throws SqlException {
        for (int i = 0, n = parameters.size(); i < n; i++) {
            final SubsampleParameters subsample = subsampleParameters.getQuick(i);
            if (subsample != null) {
                subsample.read(executionContext, parameters.getQuick(i));
            }
        }
        int inputOrder = -1;
        final int callCount = calls.size() / CALL_INTS;
        for (int i = 0; i < callCount; i++) {
            if (calls.getQuick(i * CALL_INTS + CALL_ORDER) == INPUT_ORDER) {
                inputOrder = inputOrder();
                break;
            }
        }
        final int orderCount = orders.size() / ORDER_INTS;
        final int keptCount = getKeptCount();
        final int columnBytes = keys.size() * Integer.BYTES + keptCount * NativeWindow.KEPT_SIZE;
        final int orderKeyBytes = orderKeys.size() / 2 * NativeSort.KEY_SIZE;
        int paramCount = 0;
        for (int i = 0; i < callCount; i++) {
            paramCount += parameters.getQuick(i).size();
        }
        // the descriptions in the order of their alignment
        final long size = NativeWindow.SPEC_SIZE + (long) callCount * NativeWindow.CALL_SIZE + (long) orderCount * NativeWindow.ORDER_SIZE
                + (long) paramCount * Long.BYTES + orderKeyBytes + columnBytes + (long) args.size() * Integer.BYTES;
        final long address = Unsafe.calloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            final long callAddress = address + NativeWindow.SPEC_SIZE;
            final long orderAddress = callAddress + (long) callCount * NativeWindow.CALL_SIZE;
            final long paramAddress = orderAddress + (long) orderCount * NativeWindow.ORDER_SIZE;
            final long orderKeyAddress = paramAddress + (long) paramCount * Long.BYTES;
            final long keyAddress = orderKeyAddress + orderKeyBytes;
            final long keptAddress = keyAddress + (long) keys.size() * Integer.BYTES;
            final long argAddress = keptAddress + (long) keptCount * NativeWindow.KEPT_SIZE;
            Unsafe.putLong(address + NativeWindow.SPEC_KEYS_OFFSET, keyAddress);
            Unsafe.putLong(address + NativeWindow.SPEC_KEY_COUNT_OFFSET, keys.size() / 2);
            Unsafe.putLong(address + NativeWindow.SPEC_KEPT_OFFSET, keptAddress);
            Unsafe.putLong(address + NativeWindow.SPEC_KEPT_COUNT_OFFSET, keptCount);
            Unsafe.putLong(address + NativeWindow.SPEC_ORDERS_OFFSET, orderAddress);
            Unsafe.putLong(address + NativeWindow.SPEC_ORDER_COUNT_OFFSET, orderCount);
            Unsafe.putLong(address + NativeWindow.SPEC_CALLS_OFFSET, callAddress);
            Unsafe.putLong(address + NativeWindow.SPEC_CALL_COUNT_OFFSET, callCount);
            Unsafe.putLong(address + NativeWindow.SPEC_TIME_OFFSET, time);
            BatchRuntime.putInts(keyAddress, keys);
            BatchRuntime.putInts(argAddress, args);
            for (int i = 0; i < keptCount; i++) {
                final long column = keptAddress + (long) i * NativeWindow.KEPT_SIZE;
                final int ints = i * KEPT_INTS;
                Unsafe.putInt(column + NativeWindow.KEPT_COLUMN_OFFSET, kept.getQuick(ints + KEPT_COLUMN));
                Unsafe.putInt(column + NativeWindow.KEPT_TYPE_OFFSET, kept.getQuick(ints + KEPT_TYPE));
                Unsafe.putInt(column + NativeWindow.KEPT_IS_OUTPUT_OFFSET, kept.getQuick(ints + KEPT_IS_OUTPUT));
            }
            for (int i = 0, n = orderKeys.size() / 2; i < n; i++) {
                final long key = orderKeyAddress + (long) i * NativeSort.KEY_SIZE;
                final int column = orderKeys.getQuick(2 * i);
                Unsafe.putInt(key + NativeSort.KEY_COLUMN_OFFSET, column);
                Unsafe.putInt(key + NativeSort.KEY_TYPE_OFFSET, kept.getQuick(column * KEPT_INTS + KEPT_TYPE));
                Unsafe.putInt(key + NativeSort.KEY_FLAGS_OFFSET, orderKeys.getQuick(2 * i + 1));
            }
            for (int i = 0; i < orderCount; i++) {
                final long order = orderAddress + (long) i * NativeWindow.ORDER_SIZE;
                final int ints = i * ORDER_INTS;
                Unsafe.putLong(order + NativeWindow.ORDER_KEYS_OFFSET, orderKeyAddress + (long) orders.getQuick(ints + ORDER_KEYS) * NativeSort.KEY_SIZE);
                Unsafe.putLong(order + NativeWindow.ORDER_KEY_COUNT_OFFSET, orders.getQuick(ints + ORDER_KEY_COUNT));
                Unsafe.putInt(order + NativeWindow.ORDER_DELIVERED_KEYS_OFFSET, orders.getQuick(ints + ORDER_DELIVERED_KEYS));
                Unsafe.putInt(order + NativeWindow.ORDER_HAS_EXACT_PEERS_OFFSET, orders.getQuick(ints + ORDER_HAS_EXACT_PEERS));
            }
            long params = paramAddress;
            for (int i = 0; i < callCount; i++) {
                final LongList constants = parameters.getQuick(i);
                final long call = callAddress + (long) i * NativeWindow.CALL_SIZE;
                final int ints = i * CALL_INTS;
                final int order = calls.getQuick(ints + CALL_ORDER);
                Unsafe.putInt(call + NativeWindow.CALL_FAMILY_OFFSET, calls.getQuick(ints + CALL_FAMILY));
                Unsafe.putInt(call + NativeWindow.CALL_RESULT_OFFSET, calls.getQuick(ints + CALL_RESULT));
                Unsafe.putLong(call + NativeWindow.CALL_ARGS_OFFSET, argAddress + (long) calls.getQuick(ints + CALL_ARGS) * Integer.BYTES);
                Unsafe.putLong(call + NativeWindow.CALL_ARG_COUNT_OFFSET, calls.getQuick(ints + CALL_ARG_COUNT));
                Unsafe.putLong(call + NativeWindow.CALL_PARAMS_OFFSET, params);
                Unsafe.putLong(call + NativeWindow.CALL_PARAM_COUNT_OFFSET, constants.size());
                for (int p = 0, n = constants.size(); p < n; p++, params += Long.BYTES) {
                    Unsafe.putLong(params, constants.getQuick(p));
                }
                final int frameBase = i * FRAME_LONGS;
                Unsafe.putLong(call + NativeWindow.CALL_LO_OFFSET, frames.getQuick(frameBase));
                Unsafe.putLong(call + NativeWindow.CALL_LO_OFFSET + Long.BYTES, frames.getQuick(frameBase + 1));
                Unsafe.putLong(call + NativeWindow.CALL_LO_OFFSET + 2 * Long.BYTES, frames.getQuick(frameBase + 2));
                Unsafe.putLong(call + NativeWindow.CALL_LO_OFFSET + 3 * Long.BYTES, frames.getQuick(frameBase + 3));
                Unsafe.putLong(call + NativeWindow.CALL_HI_OFFSET, frames.getQuick(frameBase + 4));
                Unsafe.putLong(call + NativeWindow.CALL_HI_OFFSET + Long.BYTES, frames.getQuick(frameBase + 5));
                Unsafe.putLong(call + NativeWindow.CALL_HI_OFFSET + 2 * Long.BYTES, frames.getQuick(frameBase + 6));
                Unsafe.putLong(call + NativeWindow.CALL_HI_OFFSET + 3 * Long.BYTES, frames.getQuick(frameBase + 7));
                Unsafe.putByte(call + NativeWindow.CALL_FRAME_MODE_OFFSET, (byte) calls.getQuick(ints + CALL_FRAME_MODE));
                Unsafe.putByte(call + NativeWindow.CALL_LO_KIND_OFFSET, (byte) calls.getQuick(ints + CALL_LO_KIND));
                Unsafe.putByte(call + NativeWindow.CALL_HI_KIND_OFFSET, (byte) calls.getQuick(ints + CALL_HI_KIND));
                Unsafe.putByte(call + NativeWindow.CALL_EXCLUSION_OFFSET, (byte) calls.getQuick(ints + CALL_EXCLUSION));
                Unsafe.putInt(call + NativeWindow.CALL_IS_IGNORING_NULLS_OFFSET, calls.getQuick(ints + CALL_IS_IGNORING_NULLS));
                Unsafe.putInt(call + NativeWindow.CALL_ORDER_OFFSET, order == INPUT_ORDER ? inputOrder : order);
                Unsafe.putInt(call + NativeWindow.CALL_POSITION_OFFSET, calls.getQuick(ints + CALL_POSITION));
            }
            return NativeWindow.createSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * The input column of kept column {@code index}.
     */
    int getKept(int index) {
        return kept.getQuick(index * KEPT_INTS + KEPT_COLUMN);
    }

    int getKeptCount() {
        return kept.size() / KEPT_INTS;
    }

    /**
     * Whether any call carries runtime subsample parameters that must be re-evaluated on each execution.
     */
    boolean hasSubsampleParameters() {
        for (int i = 0, n = subsampleParameters.size(); i < n; i++) {
            if (subsampleParameters.getQuick(i) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the distinct input column indices read by Rust (partition keys and kept columns).
     */
    IntList readColumns() {
        final IntList cols = new IntList(keys.size() / 2 + getKeptCount());
        for (int i = 0, n = keys.size(); i < n; i += 2) {
            final int col = keys.getQuick(i);
            if (cols.indexOf(col, 0, cols.size()) < 0) {
                cols.add(col);
            }
        }
        for (int i = 0, n = getKeptCount(); i < n; i++) {
            final int col = getKept(i);
            if (cols.indexOf(col, 0, cols.size()) < 0) {
                cols.add(col);
            }
        }
        return cols;
    }

    /**
     * The number of an output column among those the native window puts out, the kept columns and then the results:
     * {@code source} is an input column that {@link #putOut} named, or {@code -1 - i} for the result of call {@code i}.
     */
    int outputOf(int source) {
        final int output = source >= 0 ? placeOf(source) : getKeptCount() - source - 1;
        assert output >= 0;
        return output;
    }

    /**
     * Has the window put out input column {@code column} of {@code type}, once every call is there.
     */
    void putOut(int column, int type) {
        kept.setQuick(keep(column, type) * KEPT_INTS + KEPT_IS_OUTPUT, 1);
    }

    /**
     * Names the designated timestamp, input column {@code column} of {@code type}, for the calls that count time.
     */
    void setTime(int column, int type) {
        time = keep(column, type);
    }

    /**
     * Whether input column {@code inputColumn} is a variable-width pass-through output column not read by any call,
     * partition key, order key, or designated timestamp.
     */
    boolean isShareableOutput(int inputColumn) {
        final int place = placeOf(inputColumn);
        if (place < readCount || place == time || kept.getQuick(place * KEPT_INTS + KEPT_IS_OUTPUT) == 0) {
            return false;
        }
        if (!ColumnType.isVarSize(kept.getQuick(place * KEPT_INTS + KEPT_TYPE))) {
            return false;
        }
        for (int i = 0, n = keys.size(); i < n; i += 2) {
            if (keys.getQuick(i) == inputColumn) {
                return false;
            }
        }
        return true;
    }

    public static int codeOf(WindowLowering.Family family) {
        return FamilyCodes.FAMILIES[family.ordinal()];
    }

    public static int codeOfGroup() {
        return FamilyCodes.GROUP;
    }

    public static int codeOfTextLimit() {
        return FamilyCodes.TEXT_LIMIT;
    }

    private static final class FamilyCodes {
        private static final int[] FAMILIES;
        private static final int GROUP;
        private static final int TEXT_LIMIT;

        static {
            final WindowLowering.Family[] values = WindowLowering.Family.values();
            final int[] codes = new int[values.length];
            try (DirectUtf8Sink name = new DirectUtf8Sink(32)) {
                for (int i = 0; i < values.length; i++) {
                    codes[i] = lookupCode(name, values[i].name());
                }
                GROUP = lookupCode(name, NativeWindowSpec.GROUP);
                TEXT_LIMIT = lookupCode(name, NativeWindowSpec.TEXT_LIMIT);
            }
            FAMILIES = codes;
        }

        private static int lookupCode(DirectUtf8Sink sink, String family) {
            sink.clear();
            sink.putAscii(family);
            return NativeWindow.familyOf(sink.ptr(), sink.size());
        }
    }

    private static WindowLowering.Family mirror(WindowLowering.Family family, WindowFrame frame, LongList constants) {
        return switch (family) {
            case LAST_VALUE -> frame.isUnexcludedWhole() ? WindowLowering.Family.FIRST_VALUE : family;
            case LEAD -> constants.getQuick(0) > 0 ? WindowLowering.Family.LAG : family;
            default -> family;
        };
    }

    // the place of the input column among the kept ones, or -1
    private int placeOf(int column) {
        for (int i = 0, n = getKeptCount(); i < n; i++) {
            if (getKept(i) == column) {
                return i;
            }
        }
        return -1;
    }

    // the order that INPUT_ORDER stands for: any that the input has, as one alone lets a stream compute the calls
    private int inputOrder() {
        for (int i = 0, n = orders.size(); i < n; i += ORDER_INTS) {
            if (orders.getQuick(i + ORDER_DELIVERED_KEYS) == orders.getQuick(i + ORDER_KEY_COUNT)) {
                return i / ORDER_INTS;
            }
        }
        orders.add(0);
        orders.add(0);
        orders.add(0);
        orders.add(0);
        return orders.size() / ORDER_INTS - 1;
    }

    // the place of the order by the keys of orderBy, or by their reverse
    private int order(WindowSpec spec, IntList orderBy, int deliveredKeys, boolean isReversed, boolean hasExactPeers) {
        final int first = orderKeys.size() / 2;
        final int count = orderBy.size() / 2;
        for (int i = 0; i < count; i++) {
            final int type = orderBy.getQuick(2 * i + 1);
            final boolean isDescending = (spec.getOrderByDirections().getQuick(i) == SortDirection.DESCENDING) != isReversed;
            int flags = (isDescending ? NativeSort.KEY_IS_DESC : 0) | (ColumnType.isSymbol(type) ? NativeSort.KEY_IS_RANKED : 0);
            final NullPlacement nullPlacement = spec.getOrderByNullPlacement(i);
            if (nullPlacement != null) {
                final NullPlacement effective = isReversed ? nullPlacement.reverse() : nullPlacement;
                flags |= NativeSort.KEY_HAS_NULL_ORDER | (effective == NullPlacement.FIRST ? NativeSort.KEY_IS_NULLS_FIRST : 0);
            }
            orderKeys.add(keep(orderBy.getQuick(2 * i), type));
            orderKeys.add(flags);
        }
        final int isExact = hasExactPeers ? 1 : 0;
        for (int i = 0, n = orders.size(); i < n; i += ORDER_INTS) {
            if (orders.getQuick(i + ORDER_DELIVERED_KEYS) == deliveredKeys && orders.getQuick(i + ORDER_HAS_EXACT_PEERS) == isExact
                    && orders.getQuick(i + ORDER_KEY_COUNT) == count && hasKeys(orders.getQuick(i + ORDER_KEYS), first, count)) {
                orderKeys.setPos(2 * first);
                return i / ORDER_INTS;
            }
        }
        orders.add(first);
        orders.add(count);
        orders.add(deliveredKeys);
        orders.add(isExact);
        return orders.size() / ORDER_INTS - 1;
    }

    // the place of the input column among the kept ones, which it joins if it is not there
    private int keep(int column, int type) {
        final int place = placeOf(column);
        if (place >= 0) {
            return place;
        }
        kept.add(column);
        kept.add(NativeExpressionLowering.valueType(type));
        kept.add(0);
        return getKeptCount() - 1;
    }

    private boolean hasKeys(int a, int b, int count) {
        for (int i = 0; i < 2 * count; i++) {
            if (orderKeys.getQuick(2 * a + i) != orderKeys.getQuick(2 * b + i)) {
                return false;
            }
        }
        return true;
    }
}
