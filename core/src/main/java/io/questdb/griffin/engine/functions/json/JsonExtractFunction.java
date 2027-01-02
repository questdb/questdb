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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.json.SimdJsonNumberType;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonType;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class JsonExtractFunction implements BinaryFunction {
    private static final int INITIAL_DEST_SINK_CAPACITY = 128;
    private static final boolean defaultBool = false;
    private final TimestampDriver driver;
    private final Function json;
    private final int maxSize;
    private final Function path;
    private final @NotNull JsonExtractSupportingState stateA;
    // Only set for VARCHAR
    private final @Nullable JsonExtractSupportingState stateB;
    private final int targetType;
    private DirectUtf8Sink pointer;

    public JsonExtractFunction(
            int targetType,
            Function json,
            Function path,
            int maxSize
    ) {
        this.targetType = targetType;
        this.json = json;
        this.path = path;
        this.maxSize = maxSize;
        final int initialSinkCapacity = Math.min(INITIAL_DEST_SINK_CAPACITY, maxSize);
        switch (ColumnType.tagOf(targetType)) {
            case ColumnType.IPv4:
            case ColumnType.DATE:
            case ColumnType.TIMESTAMP:
                // C++ extraction caps string copies at INITIAL_DEST_SINK_CAPACITY, which fits
                // every valid date, timestamp, and IPv4 literal without growing the sink per doc.
                stateA = new JsonExtractSupportingState(new DirectUtf8Sink(initialSinkCapacity, false), false);
                stateB = null;
                break;
            case ColumnType.VARCHAR:
                stateA = new JsonExtractSupportingState(new DirectUtf8Sink(initialSinkCapacity, false), true);
                try {
                    stateB = new JsonExtractSupportingState(new DirectUtf8Sink(initialSinkCapacity, false), true);
                } catch (Throwable th) {
                    Misc.free(stateA, th);
                    throw th;
                }
                break;
            default:
                stateA = new JsonExtractSupportingState(null, false);
                stateB = null;
                break;
        }
        driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(targetType));
    }

    @Override
    public void close() {
        Misc.free(stateA);
        Misc.free(stateB);
        pointer = Misc.free(pointer);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, json), path));
    }

    @Override
    public void cursorClosed() {
        this.stateA.deflate();
        if (this.stateB != null) {
            this.stateB.deflate();
        }
        pointer = Misc.free(pointer);
        json.cursorClosed();
        path.cursorClosed();
    }

    @Override
    public ArrayView getArray(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public BinarySequence getBin(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getBinLen(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean getBool(Record rec) {
        final Utf8Sequence jsonSeq = json.getVarcharA(rec);
        if (jsonSeq == null || pointer == null) {
            return defaultBool;
        }
        return stateA.parser.queryPointerBoolean(stateA.initPaddedJson(jsonSeq), pointer, stateA.simdJsonResult);
    }

    @Override
    public byte getByte(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public char getChar(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getOwnComplexity() {
        return COMPLEXITY_JSON;
    }

    @Override
    public long getDate(Record rec) {
        final Utf8Sequence jsonInput = json.getVarcharA(rec);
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

    @Override
    public void getDecimal128(Record rec, Decimal128 sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public short getDecimal16(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void getDecimal256(Record rec, Decimal256 sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getDecimal32(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getDecimal64(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public byte getDecimal8(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public double getDouble(Record rec) {
        final Utf8Sequence jsonSeq = json.getVarcharA(rec);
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

    @Override
    public float getFloat(Record rec) {
        return (float) getDouble(rec);
    }

    @Override
    public byte getGeoByte(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getGeoInt(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getGeoLong(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public short getGeoShort(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getIPv4(Record rec) {
        final Utf8Sequence jsonInput = json.getVarcharA(rec);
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

    @Override
    public int getInt(Record rec) {
        final Utf8Sequence jsonSeq = json.getVarcharA(rec);
        if (jsonSeq == null || pointer == null) {
            return Numbers.INT_NULL;
        }
        return stateA.parser.queryPointerInt(
                stateA.initPaddedJson(jsonSeq),
                pointer,
                stateA.simdJsonResult
        );
    }

    @Override
    public @NotNull Interval getInterval(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Function getLeft() {
        return json;
    }

    @Override
    public long getLong(Record rec) {
        final Utf8Sequence jsonSeq = json.getVarcharA(rec);
        if (jsonSeq == null || pointer == null) {
            return Numbers.LONG_NULL;
        }
        return stateA.parser.queryPointerLong(stateA.initPaddedJson(jsonSeq), pointer, stateA.simdJsonResult);
    }

    @Override
    public long getLong128Hi(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getLong128Lo(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void getLong256(Record rec, CharSink<?> sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Long256 getLong256A(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Long256 getLong256B(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public String getName() {
        return JsonExtractSupportingState.EXTRACT_FUNCTION_NAME;
    }

    @Override
    public RecordCursorFactory getRecordCursorFactory() {
        throw new UnsupportedOperationException();
    }

    @Override
    public Function getRight() {
        return path;
    }

    @Override
    public short getShort(Record rec) {
        final Utf8Sequence jsonSeq = json.getVarcharA(rec);
        if (jsonSeq == null || pointer == null) {
            return 0;
        }
        return stateA.parser.queryPointerShort(
                stateA.initPaddedJson(jsonSeq),
                pointer,
                stateA.simdJsonResult
        );
    }

    @Override
    public CharSequence getStrA(Record rec) {
        Utf8Sequence utf8seq = getVarcharA(rec);
        if (utf8seq == null) {
            return null;
        }
        if (utf8seq.isAscii()) {
            return utf8seq.asAsciiCharSequence();
        }
        assert stateA.destUtf16Sink != null;
        stateA.destUtf16Sink.clear();
        Utf8s.utf8ToUtf16(utf8seq, stateA.destUtf16Sink);
        return stateA.destUtf16Sink;
    }

    @Override
    public CharSequence getStrB(Record rec) {
        Utf8Sequence utf8seq = getVarcharB(rec);
        if (utf8seq == null) {
            return null;
        }
        if (utf8seq.isAscii()) {
            return utf8seq.asAsciiCharSequence();
        }
        assert stateB != null;
        assert stateB.destUtf16Sink != null;
        stateB.destUtf16Sink.clear();
        Utf8s.utf8ToUtf16(utf8seq, stateB.destUtf16Sink);
        return stateB.destUtf16Sink;
    }

    @Override
    public int getStrLen(Record rec) {
        return TableUtils.lengthOf(getStrA(rec));
    }

    @Override
    public final CharSequence getSymbol(Record rec) {
        return getStrA(rec);
    }

    public final CharSequence getSymbolB(Record rec) {
        return getStrB(rec);
    }

    @Override
    public long getTimestamp(Record rec) {
        final Utf8Sequence jsonInput = json.getVarcharA(rec);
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

    @Override
    public final int getType() {
        return targetType;
    }

    // Widened from DirectUtf8Sink so a subclass whose value is not a slice of the JSON - the BOOLEAN
    // one, which renders true/false - can override it.
    @Override
    public @Nullable Utf8Sequence getVarcharA(Record rec) {
        return extractVarchar(json.getVarcharA(rec), stateA);
    }

    @Override
    public @Nullable Utf8Sequence getVarcharB(Record rec) {
        assert stateB != null;
        return extractVarchar(json.getVarcharB(rec), stateB);
    }

    @Override
    public int getVarcharSize(Record rec) {
        final Utf8Sequence utf8seq = getVarcharA(rec);
        if (utf8seq == null) {
            return TableUtils.NULL_LEN;
        }
        return utf8seq.size();
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        json.init(symbolTableSource, executionContext);
        path.init(symbolTableSource, executionContext);
        pointer = Misc.free(pointer);
        pointer = JsonExtractSupportingState.varcharConstantToJsonPointer(path.getVarcharA(null));
        stateA.init(executionContext);
        if (stateB != null) {
            stateB.init(executionContext);
        }
    }

    @Override
    public boolean isConstant() {
        // 'pointer' is populated in init(), so never constant-fold before init() runs.
        return false;
    }

    @Override
    public boolean isNonDeterministic() {
        return json.isNonDeterministic() || path.isNonDeterministic();
    }

    @Override
    public boolean isRandom() {
        return json.isRandom() || path.isRandom();
    }

    @Override
    public boolean isRuntimeConstant() {
        // 'path' is frozen into 'pointer' at init(), so per-row variability comes only from 'json', and the
        // value is known once init() has run when 'json' is constant or runtime constant, as the factories
        // declare. Derive the report from 'json' (not the init-populated 'pointer') so it is stable from
        // compile time on: a per-row column reports false, keeping callers that fold/cache the value once via
        // getXxx(null) - the runtime-const wrapper and the half-runtime-const eq factories - reading it
        // per row instead of dereferencing a null record.
        return json.isConstant() || json.isRuntimeConstant();
    }

    @Override
    public boolean isStableWithinExecution() {
        return json.isStableWithinExecution() && path.isStableWithinExecution();
    }

    @Override
    public boolean supportsParallelism() {
        return json.supportsParallelism() && path.supportsParallelism();
    }

    @Override
    public boolean supportsRandomAccess() {
        return json.supportsRandomAccess() && path.supportsRandomAccess();
    }

    @Override
    public void offerStateTo(Function that) {
        if (that instanceof JsonExtractFunction other) {
            json.offerStateTo(other.json);
            path.offerStateTo(other.path);
        }
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public void releaseOversizedBuffers(long maxBytes) {
        this.stateA.deflateIfOversized(maxBytes);
        if (this.stateB != null) {
            this.stateB.deflateIfOversized(maxBytes);
        }
        json.releaseOversizedBuffers(maxBytes);
        path.releaseOversizedBuffers(maxBytes);
    }

    @Override
    public boolean shouldMemoize() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(getName()).val("()");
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
