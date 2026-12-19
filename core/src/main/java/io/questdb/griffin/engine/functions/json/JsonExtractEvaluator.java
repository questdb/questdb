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

package io.questdb.griffin.engine.functions.json;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.json.SimdJsonNumberType;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonType;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

public final class JsonExtractEvaluator implements QuietCloseable {
    private static final int INITIAL_DEST_SINK_CAPACITY = 128;
    private final TimestampDriver driver;
    private final int maxSize;
    private final JsonExtractSupportingState stateA;
    private final @Nullable JsonExtractSupportingState stateB;
    private DirectUtf8Sink pointer;

    public JsonExtractEvaluator(int targetType, int maxSize) {
        this.maxSize = maxSize;
        driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(targetType));
        final int initialSinkCapacity = Math.min(INITIAL_DEST_SINK_CAPACITY, maxSize);
        final int tag = ColumnType.tagOf(targetType);
        final boolean varchar = tag == ColumnType.VARCHAR;
        final boolean buffersText = varchar || tag == ColumnType.IPv4 || tag == ColumnType.DATE || tag == ColumnType.TIMESTAMP;
        // C++ extraction caps date, timestamp, and IPv4 string copies at INITIAL_DEST_SINK_CAPACITY,
        // which fits every valid literal without growing the sink per doc.
        stateA = new JsonExtractSupportingState(buffersText ? new DirectUtf8Sink(initialSinkCapacity, false) : null, varchar);
        try {
            stateB = varchar ? new JsonExtractSupportingState(new DirectUtf8Sink(initialSinkCapacity, false), true) : null;
        } catch (Throwable th) {
            Misc.free(stateA, th);
            throw th;
        }
    }

    public void bindPath(Utf8Sequence path) {
        pointer = Misc.free(pointer);
        pointer = JsonExtractSupportingState.varcharConstantToJsonPointer(path);
    }

    public void bindPath(Utf8Sequence path, SqlExecutionContext executionContext) {
        bindPath(path);
        init(executionContext);
    }

    @Override
    public void close() {
        Misc.free(stateA);
        Misc.free(stateB);
        pointer = Misc.free(pointer);
    }

    public void deflate() {
        stateA.deflate();
        if (stateB != null) {
            stateB.deflate();
        }
        pointer = Misc.free(pointer);
    }

    public void deflateIfOversized(long maxBytes) {
        stateA.deflateIfOversized(maxBytes);
        if (stateB != null) {
            stateB.deflateIfOversized(maxBytes);
        }
    }

    public void init(SqlExecutionContext executionContext) {
        stateA.init(executionContext);
        if (stateB != null) {
            stateB.init(executionContext);
        }
    }

    public boolean readBool(Utf8Sequence jsonSeq) {
        if (jsonSeq == null || pointer == null) {
            return false;
        }
        return stateA.parser.queryPointerBoolean(stateA.initPaddedJson(jsonSeq), pointer, stateA.simdJsonResult);
    }

    public long readDate(Utf8Sequence jsonInput) {
        if ((jsonInput == null) || (pointer == null)) {
            return Numbers.LONG_NULL;
        }

        final long res = queryPointerValue(jsonInput);
        switch (stateA.simdJsonResult.getType()) {
            case SimdJsonType.STRING:
                assert stateA.destUtf8Sink != null;
                if (stateA.simdJsonResult.isTruncated()) {
                    return Numbers.LONG_NULL;
                }
                try {
                    return MillisTimestampDriver.INSTANCE.implicitCastVarchar(stateA.destUtf8Sink);
                } catch (ImplicitCastException e) {
                    return Numbers.LONG_NULL;
                }
            case SimdJsonType.NUMBER: {
                return extractLongFromJsonNumber(res);
            }
            default:
                return Numbers.LONG_NULL;
        }
    }

    public double readDouble(Utf8Sequence jsonSeq) {
        if (jsonSeq == null || pointer == null) {
            return Double.NaN;
        }
        final double d = stateA.parser.queryPointerDouble(
                stateA.initPaddedJson(jsonSeq),
                pointer,
                stateA.simdJsonResult
        );
        if (stateA.simdJsonResult.getError() == 0) {
            return d;
        }
        return Double.NaN;
    }

    public int readIPv4(Utf8Sequence jsonInput) {
        if ((jsonInput == null) || (pointer == null)) {
            return Numbers.IPv4_NULL;
        }
        final long res = queryPointerValue(jsonInput);
        return switch (stateA.simdJsonResult.getType()) {
            case SimdJsonType.STRING -> {
                assert stateA.destUtf8Sink != null;
                yield stateA.simdJsonResult.isTruncated()
                        ? Numbers.IPv4_NULL
                        : Numbers.parseIPv4Quiet(stateA.destUtf8Sink.asAsciiCharSequence());
            }
            case SimdJsonType.NUMBER -> {
                if (stateA.simdJsonResult.getNumberType() == SimdJsonNumberType.SIGNED_INTEGER) {
                    final int asInt = (int) res;
                    if (asInt == res) {  // precision is intact
                        yield asInt;
                    }
                }
                yield Numbers.IPv4_NULL;
            }
            default -> Numbers.IPv4_NULL;
        };
    }

    public int readInt(Utf8Sequence jsonSeq) {
        if (jsonSeq == null || pointer == null) {
            return Numbers.INT_NULL;
        }
        return stateA.parser.queryPointerInt(
                stateA.initPaddedJson(jsonSeq),
                pointer,
                stateA.simdJsonResult
        );
    }

    public long readLong(Utf8Sequence jsonSeq) {
        if (jsonSeq == null || pointer == null) {
            return Numbers.LONG_NULL;
        }
        return stateA.parser.queryPointerLong(stateA.initPaddedJson(jsonSeq), pointer, stateA.simdJsonResult);
    }

    public short readShort(Utf8Sequence jsonSeq) {
        if (jsonSeq == null || pointer == null) {
            return 0;
        }
        return stateA.parser.queryPointerShort(
                stateA.initPaddedJson(jsonSeq),
                pointer,
                stateA.simdJsonResult
        );
    }

    public long readTimestamp(Utf8Sequence jsonInput) {
        if ((jsonInput == null) || (pointer == null)) {
            return Numbers.LONG_NULL;
        }
        final long res = queryPointerValue(jsonInput);
        switch (stateA.simdJsonResult.getType()) {
            case SimdJsonType.STRING:
                assert stateA.destUtf8Sink != null;
                if (stateA.simdJsonResult.isTruncated()) {
                    return Numbers.LONG_NULL;
                }
                try {
                    return driver.parseFloorLiteral(stateA.destUtf8Sink);
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            case SimdJsonType.NUMBER: {
                return extractLongFromJsonNumber(res);
            }
            default:
                return Numbers.LONG_NULL;
        }
    }

    public @Nullable Utf8Sequence readVarchar(Utf8Sequence json, boolean secondary) {
        final JsonExtractSupportingState state = secondary ? stateB : stateA;
        assert state != null;
        return extractVarchar(json, state);
    }

    CharSequence decode(Utf8Sequence utf8seq, boolean secondary) {
        if (utf8seq == null) {
            return null;
        }
        if (utf8seq.isAscii()) {
            return utf8seq.asAsciiCharSequence();
        }
        final JsonExtractSupportingState state = secondary ? stateB : stateA;
        assert state != null;
        assert state.destUtf16Sink != null;
        state.destUtf16Sink.clear();
        Utf8s.utf8ToUtf16(utf8seq, state.destUtf16Sink);
        return state.destUtf16Sink;
    }

    private long extractLongFromJsonNumber(long res) {
        switch (stateA.simdJsonResult.getNumberType()) {
            case SimdJsonNumberType.SIGNED_INTEGER:
                return res;
            case SimdJsonNumberType.FLOATING_POINT_NUMBER: {
                final double d = Double.longBitsToDouble(res);
                if (d >= Long.MIN_VALUE && d <= Long.MAX_VALUE) {
                    return (long) d;
                }
                break;
            }
        }
        return Numbers.LONG_NULL;
    }

    private @Nullable DirectUtf8Sink extractVarchar(Utf8Sequence json, JsonExtractSupportingState state) {
        if (json != null && pointer != null) {
            final int effectiveMaxSize = Math.min(json.size(), maxSize);
            // Keep SIMDJSON_PADDING tail room when below maxSize so downstream JsonUnnestSource or
            // nested json_extract() keeps its zero-copy initPaddedJson() fast path without pushing
            // the power-of-two capacity past maxSize.
            final int reserveCapacity = effectiveMaxSize <= maxSize - SimdJsonParser.SIMDJSON_PADDING
                    ? effectiveMaxSize + SimdJsonParser.SIMDJSON_PADDING
                    : maxSize;
            final DirectUtf8Sink dest = state.prepareDestUtf8Sink(reserveCapacity);
            state.parser.queryPointerUtf8(
                    state.initPaddedJson(json),
                    pointer,
                    state.simdJsonResult,
                    dest,
                    effectiveMaxSize
            );

            if (state.simdJsonResult.hasValue()) {
                return dest;
            }
        }
        return null;
    }

    private long queryPointerValue(Utf8Sequence jsonInput) {
        final int effectiveMaxSize = Math.min(Math.min(jsonInput.size(), maxSize), INITIAL_DEST_SINK_CAPACITY);
        final DirectUtf8Sink dest = stateA.prepareDestUtf8Sink(effectiveMaxSize);
        return stateA.parser.queryPointerValue(
                stateA.initPaddedJson(jsonInput),
                pointer,
                stateA.simdJsonResult,
                dest,
                effectiveMaxSize
        );
    }
}
