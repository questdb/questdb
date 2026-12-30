/*******************************************************************************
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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlUtil;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.bytes.NativeByteSink;
import io.questdb.std.json.SimdJsonError;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.json.SimdJsonResult;
import io.questdb.std.json.SimdJsonType;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * UnnestSource implementation for JSON arrays. Wraps a VARCHAR-producing
 * function (typically json_extract() or a string literal) and exposes
 * declared columns from each JSON array element.
 * <p>
 * For object arrays, each element's fields are accessed by name via JSON
 * Pointer (e.g., /3/price). For scalar arrays, the element itself is
 * accessed directly (e.g., /3).
 * <p>
 * Uses bulk native extraction: parses the JSON document once for all
 * elements in a single JNI call, storing all results in a pre-sized
 * matrix. String data (VARCHAR/TIMESTAMP) is appended to a shared
 * buffer with packed (offset, length) references in each result.
 */
public class JsonUnnestSource implements UnnestSource, QuietCloseable {
    public static final int DEFAULT_MAX_JSON_UNNEST_VALUE_SIZE = 4096;
    // column_desc_t layout (32 bytes, packed):
    //   [0..7]   field_name ptr (long)
    //   [8..15]  field_name_len (long)
    //   [16..19] column_type (int)
    //   [20..23] max_size (int)
    //   [24..31] sink ptr (long): bulk extraction writes every string value to one sink and does not read it, so
    //            that of the first column receives the string capacity the extraction requests
    static final int COLUMN_DESC_COLUMN_TYPE_OFFSET = 16;
    static final int COLUMN_DESC_FIELD_NAME_LEN_OFFSET = 8;
    static final int COLUMN_DESC_FIELD_NAME_OFFSET = 0;
    static final int COLUMN_DESC_MAX_SIZE_OFFSET = 20;
    static final int COLUMN_DESC_SINK_OFFSET = 24;
    static final int COLUMN_DESC_SIZE = 32;
    // column_result_t layout (24 bytes, packed):
    //   [0..7]   value (long)
    //   [8..11]  error (int)
    //   [12..15] type (int)
    //   [16..19] number_type (int)
    //   [20..23] truncated (int)
    static final int COLUMN_RESULT_ERROR_OFFSET = 8;
    static final int COLUMN_RESULT_SIZE = 24;
    static final int COLUMN_RESULT_TRUNCATED_OFFSET = 20;
    static final int COLUMN_RESULT_TYPE_OFFSET = 12;
    static final int COLUMN_RESULT_VALUE_OFFSET = 0;
    private static final int INITIAL_BULK_RESULTS_CAPACITY = 16;
    // UTF-8 BOM (0xEF, 0xBB, 0xBF) packed in little-endian byte order to match zeroPaddedSixPrefix().
    private static final long UTF8_BOM_LE = 0xBF_BB_EFL;
    private final int columnCount;
    private final DirectUtf8Sink[] columnNameSinks;
    private final boolean countOnly;
    private final Function function;
    private final int maxJsonValueSize;
    private final SimdJsonParser parser;
    private final SimdJsonResult result;
    // Flyweight views for returning STRING values (UTF-16 conversion of VARCHAR data).
    private final StringSink strSinkA = new StringSink();
    private final StringSink strSinkB = new StringSink();
    // Shared buffer for all VARCHAR/TIMESTAMP string data from bulk extraction.
    // Each column_result_t stores (offset << 32 | length) into this buffer.
    private final DirectUtf8Sink stringBuf;
    // Flyweight views into stringBuf for returning VARCHAR values.
    private final DirectUtf8String varcharViewA = new DirectUtf8String();
    private final DirectUtf8String varcharViewB = new DirectUtf8String();
    private int bulkResultsCapacity;
    private long bulkResultsPtr;
    private int currentElementCount;
    private long descsPtr;
    private DirectUtf8Sequence jsonSeq;
    private DirectUtf8Sink jsonSink;
    private @Nullable MemoryTracker memoryTracker;
    // the documents that init() or count() handed to simdjson, see getNativeParseCount()
    private long nativeParseCount;
    private @Nullable ValueTooLargeException overflowError;

    public JsonUnnestSource(
            Function function,
            ObjList<CharSequence> columnNames,
            IntList columnTypes,
            int maxJsonValueSize
    ) {
        this.function = function;
        this.maxJsonValueSize = maxJsonValueSize;
        this.columnCount = columnTypes.size();
        if (columnCount == 0 || columnNames.size() != columnCount) {
            throw new IllegalArgumentException("JSON UNNEST requires a name and type for each output column");
        }
        this.countOnly = false;
        this.jsonSink = null;
        this.columnNameSinks = new DirectUtf8Sink[columnCount];
        this.parser = new SimdJsonParser(true);
        this.result = new SimdJsonResult(true);
        this.stringBuf = new DirectUtf8Sink(maxJsonValueSize, false);

        try {
            // Allocate native memory for column names (stable pointers for C++ access).
            // The parser keeps protective quotes on a dotted COLUMNS field name (e.g. "a.b")
            // so its dots stay content for display; the JSON extraction key must strip them,
            // or the C++ matcher looks up a field literally spelled "a.b" and never matches
            // the JSON key a.b, silently returning NULL.
            for (int i = 0; i < columnCount; i++) {
                CharSequence name = SqlUtil.toColumnName(columnNames.getQuick(i));
                @SuppressWarnings("resource") DirectUtf8Sink nameSink = new DirectUtf8Sink(name.length());
                columnNameSinks[i] = nameSink;
                nameSink.put(name);
            }

            this.descsPtr = Unsafe.calloc(
                    (long) columnCount * COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT
            );
            for (int i = 0; i < columnCount; i++) {
                long base = descsPtr + (long) i * COLUMN_DESC_SIZE;
                Unsafe.putLong(base + COLUMN_DESC_FIELD_NAME_OFFSET, columnNameSinks[i].ptr());
                Unsafe.putLong(base + COLUMN_DESC_FIELD_NAME_LEN_OFFSET, columnNameSinks[i].size());
                // Map STRING to VARCHAR (both extract UTF-8 strings) and DATE to LONG
                // (both extract epoch as a long) for C++ extraction.
                int colType = ColumnType.tagOf(columnTypes.getQuick(i));
                int nativeType = switch (colType) {
                    case ColumnType.STRING -> ColumnType.VARCHAR;
                    case ColumnType.DATE -> ColumnType.LONG;
                    default -> colType;
                };
                Unsafe.putInt(base + COLUMN_DESC_COLUMN_TYPE_OFFSET, nativeType);
                Unsafe.putInt(base + COLUMN_DESC_MAX_SIZE_OFFSET, maxJsonValueSize);
                Unsafe.putLong(base + COLUMN_DESC_SINK_OFFSET, 0);
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    private JsonUnnestSource(Function function) {
        this.function = function;
        this.maxJsonValueSize = 0;
        this.columnCount = 0;
        this.countOnly = true;
        this.columnNameSinks = null;
        this.parser = new SimdJsonParser(true);
        this.result = new SimdJsonResult(true);
        this.stringBuf = null;
        this.jsonSink = null;
    }

    /**
     * Creates a lightweight count-only source for parallel fan-out counting under negative LIMIT.
     * Allocates no native memory up front and never allocates bulk extraction buffers.
     */
    public static JsonUnnestSource newCountOnly(Function function) {
        return new JsonUnnestSource(function);
    }

    @Override
    public void clear() {
        currentElementCount = 0;
        jsonSeq = null;
        // the reader of the execution may still hold it
        overflowError = null;
        Throwable failure = null;
        if (bulkResultsPtr != 0) {
            try {
                bulkResultsPtr = Unsafe.free(
                        bulkResultsPtr,
                        (long) bulkResultsCapacity * columnCount * COLUMN_RESULT_SIZE,
                        MemoryTag.NATIVE_DEFAULT,
                        memoryTracker
                );
            } catch (Throwable th) {
                failure = th;
            }
            bulkResultsCapacity = 0;
        }
        failure = Misc.freeBestEffort(failure, stringBuf);
        failure = Misc.freeBestEffort(failure, jsonSink);
        failure = Misc.freeBestEffort(failure, parser);
        failure = Misc.freeBestEffort(failure, result);
        setMemoryTracker(null);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        Throwable failure = null;
        try {
            clear();
        } catch (Throwable th) {
            failure = th;
        }
        if (columnNameSinks != null) {
            for (int i = 0, n = columnNameSinks.length; i < n; i++) {
                failure = Misc.freeBestEffort(failure, columnNameSinks[i]);
                columnNameSinks[i] = null;
            }
        }
        if (descsPtr != 0) {
            try {
                descsPtr = Unsafe.free(descsPtr, (long) columnCount * COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
            } catch (Throwable th) {
                if (failure == null) {
                    failure = th;
                } else if (failure != th) {
                    failure.addSuppressed(th);
                }
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public int count(Record baseRecord) {
        this.jsonSeq = null;
        this.currentElementCount = 0;
        Utf8Sequence json = function.getVarcharA(baseRecord);
        if (json == null || json.size() == 0 || hasNoArrayElements(json)) {
            return 0;
        }
        initPaddedJson(json);
        result.reopen();
        nativeParseCount++;
        final int count = parser.countArrayElements(jsonSeq, result);
        if (result.getError() == SimdJsonError.MEMALLOC) {
            parser.close();
            throw CairoException.nonCritical().setOutOfMemory(true).put("could not allocate JSON UNNEST parser");
        }
        return count;
    }

    @Override
    public void cursorClosed() {
        clear();
    }

    @Override
    public boolean getBool(int sourceCol, int elementIndex) {
        if (elementIndex >= currentElementCount) {
            return false;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        int error = Unsafe.getInt(resultBase + COLUMN_RESULT_ERROR_OFFSET);
        if (error != SimdJsonError.SUCCESS) {
            return false;
        }
        return Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET) != 0;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public long getDate(int sourceCol, int elementIndex) {
        // DATE is extracted as LONG (epoch millis).
        return getLong0(sourceCol, elementIndex);
    }

    @Override
    public double getDouble(int sourceCol, int elementIndex) {
        if (elementIndex >= currentElementCount) {
            return Double.NaN;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        int error = Unsafe.getInt(resultBase + COLUMN_RESULT_ERROR_OFFSET);
        if (error != SimdJsonError.SUCCESS) {
            return Double.NaN;
        }
        return Double.longBitsToDouble(
                Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET)
        );
    }

    @Override
    public int getInt(int sourceCol, int elementIndex) {
        if (elementIndex >= currentElementCount) {
            return Numbers.INT_NULL;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        int error = Unsafe.getInt(resultBase + COLUMN_RESULT_ERROR_OFFSET);
        if (error != SimdJsonError.SUCCESS) {
            return Numbers.INT_NULL;
        }
        return (int) Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET);
    }

    @Override
    public long getLong(int sourceCol, int elementIndex) {
        return getLong0(sourceCol, elementIndex);
    }

    /**
     * Returns the documents that init() handed to simdjson, counting a document twice when it parsed it
     * again into a larger results buffer.
     */
    @TestOnly
    public long getNativeParseCount() {
        return nativeParseCount;
    }

    @Override
    public short getShort(int sourceCol, int elementIndex) {
        // 0 is the correct NULL sentinel for SHORT in QuestDB
        if (elementIndex >= currentElementCount) {
            return 0;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        int error = Unsafe.getInt(resultBase + COLUMN_RESULT_ERROR_OFFSET);
        if (error != SimdJsonError.SUCCESS) {
            return 0;
        }
        return (short) Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET);
    }

    @Override
    public CharSequence getStrA(int sourceCol, int elementIndex) {
        Utf8Sequence seq = getVarcharA(sourceCol, elementIndex);
        if (seq == null) {
            return null;
        }
        if (seq.isAscii()) {
            return seq.asAsciiCharSequence();
        }
        strSinkA.clear();
        Utf8s.utf8ToUtf16(seq, strSinkA);
        return strSinkA;
    }

    @Override
    public CharSequence getStrB(int sourceCol, int elementIndex) {
        Utf8Sequence seq = getVarcharB(sourceCol, elementIndex);
        if (seq == null) {
            return null;
        }
        if (seq.isAscii()) {
            return seq.asAsciiCharSequence();
        }
        strSinkB.clear();
        Utf8s.utf8ToUtf16(seq, strSinkB);
        return strSinkB;
    }

    @Override
    public int getStrLen(int sourceCol, int elementIndex) {
        return TableUtils.lengthOf(getStrA(sourceCol, elementIndex));
    }

    @Override
    public long getTimestamp(int sourceCol, int elementIndex) {
        if (elementIndex >= currentElementCount) {
            return Numbers.LONG_NULL;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        if (!hasStringResult(resultBase)) {
            return Numbers.LONG_NULL;
        }
        int type = Unsafe.getInt(resultBase + COLUMN_RESULT_TYPE_OFFSET);
        if (type == SimdJsonType.STRING) {
            int truncated = Unsafe.getInt(resultBase + COLUMN_RESULT_TRUNCATED_OFFSET);
            if (truncated != 0) {
                throw overflowError(sourceCol, elementIndex);
            }
            long value = Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET);
            int offset = (int) (value >>> 32);
            int length = (int) (value & 0xFFFFFFFFL);
            long base = stringBuf.ptr();
            varcharViewA.of(base + offset, base + offset + length, true);
            try {
                return MicrosTimestampDriver.INSTANCE.parseFloorLiteral(varcharViewA);
            } catch (NumericException e) {
                return Numbers.LONG_NULL;
            }
        }
        // Numeric timestamp or null
        return Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET);
    }

    @Override
    public Utf8Sequence getVarcharA(int sourceCol, int elementIndex) {
        return getUtf8Sequence(sourceCol, elementIndex, varcharViewA);
    }

    @Override
    public Utf8Sequence getVarcharB(int sourceCol, int elementIndex) {
        return getUtf8Sequence(sourceCol, elementIndex, varcharViewB);
    }

    @Override
    public int getVarcharSize(int sourceCol, int elementIndex) {
        Utf8Sequence seq = getVarcharA(sourceCol, elementIndex);
        return seq != null ? seq.size() : -1;
    }

    @Override
    public int init(Record baseRecord) {
        assert !countOnly : "init() called on count-only JsonUnnestSource";
        this.jsonSeq = null;
        this.currentElementCount = 0;
        Utf8Sequence json = function.getVarcharA(baseRecord);
        if (json == null || json.size() == 0 || hasNoArrayElements(json)) {
            return 0;
        }
        initPaddedJson(json);
        result.reopen();
        stringBuf.reopen();
        if (bulkResultsPtr == 0) {
            bulkResultsPtr = Unsafe.calloc(
                    (long) INITIAL_BULK_RESULTS_CAPACITY * columnCount * COLUMN_RESULT_SIZE,
                    MemoryTag.NATIVE_DEFAULT,
                    memoryTracker
            );
            bulkResultsCapacity = INITIAL_BULK_RESULTS_CAPACITY;
        }

        // Combined call: counts elements, determines object vs scalar type,
        // and extracts all elements in a single parse when the buffer is
        // large enough. Returns negative count if buffer needs to grow.
        // Without a tracker the native sink grows as it books the values; with one, this method
        // grows the buffer through DirectUtf8Sink.reserve(), so that the tracker admits the growth
        // before native memory is allocated.
        final long requiredCapacityPtr = resetRequiredCapacity();
        stringBuf.clear();
        int len;
        try (NativeByteSink nativeSink = stringBuf.borrowDirectByteSink()) {
            nativeParseCount++;
            len = parser.queryAndExtractArray(
                    jsonSeq,
                    result,
                    descsPtr,
                    bulkResultsPtr,
                    columnCount,
                    bulkResultsCapacity,
                    nativeSink.ptr(),
                    requiredCapacityPtr
            );
        }
        if (result.getError() == SimdJsonError.MEMALLOC) {
            parser.close();
            throw CairoException.nonCritical().setOutOfMemory(true).put("could not allocate JSON UNNEST parser");
        }
        if (result.getError() != SimdJsonError.SUCCESS || len == 0) {
            this.jsonSeq = null;
            return 0;
        }
        long required = requiredCapacityPtr != 0 ? Unsafe.getLong(requiredCapacityPtr) : 0;
        if (len < 0 || required > 0) {
            if (len < 0) {
                len = -len;
                Unsafe.free(
                        bulkResultsPtr,
                        (long) bulkResultsCapacity * columnCount * COLUMN_RESULT_SIZE,
                        MemoryTag.NATIVE_DEFAULT,
                        memoryTracker
                );
                bulkResultsPtr = 0;
                bulkResultsCapacity = 0;
                bulkResultsPtr = Unsafe.calloc(
                        (long) len * columnCount * COLUMN_RESULT_SIZE,
                        MemoryTag.NATIVE_DEFAULT,
                        memoryTracker
                );
                bulkResultsCapacity = len;
            }
            final boolean isObjectArray = columnCount > 1 || result.getType() == SimdJsonType.OBJECT;
            do {
                if (required > 0) {
                    if (required > Integer.MAX_VALUE) {
                        throw CairoException.nonCritical().setOutOfMemory(true).put("JSON UNNEST string buffer exceeds 2 GiB");
                    }
                    stringBuf.clear();
                    stringBuf.reserve(required);
                } else {
                    stringBuf.clear();
                }
                resetRequiredCapacity();
                try (NativeByteSink nativeSink = stringBuf.borrowDirectByteSink()) {
                    nativeParseCount++;
                    parser.extractAllArrayElements(
                            jsonSeq,
                            isObjectArray,
                            descsPtr,
                            bulkResultsPtr,
                            columnCount,
                            len,
                            nativeSink.ptr(),
                            requiredCapacityPtr
                    );
                }
                required = requiredCapacityPtr != 0 ? Unsafe.getLong(requiredCapacityPtr) : 0;
            } while (required > 0);
        }
        this.currentElementCount = len;
        return len;
    }

    @Override
    public void releaseOversizedBuffers(long maxBytes) {
        currentElementCount = 0;
        jsonSeq = null;
        if (bulkResultsPtr != 0) {
            final long bulkBytes = (long) bulkResultsCapacity * columnCount * COLUMN_RESULT_SIZE;
            if (bulkBytes > maxBytes) {
                bulkResultsPtr = Unsafe.free(
                        bulkResultsPtr,
                        bulkBytes,
                        MemoryTag.NATIVE_DEFAULT,
                        memoryTracker
                );
                bulkResultsCapacity = 0;
            }
        }
        if (stringBuf != null) {
            stringBuf.closeIfOversized(maxBytes);
        }
        if (jsonSink != null) {
            jsonSink.closeIfOversized(maxBytes);
        }
        parser.closeIfOversized(maxBytes);
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        assert bulkResultsPtr == 0 || memoryTracker == this.memoryTracker : "JsonUnnestSource still holds tracked bulkResultsPtr";
        this.memoryTracker = memoryTracker;
        if (stringBuf != null) {
            stringBuf.setMemoryTracker(memoryTracker);
        }
        if (jsonSink != null) {
            jsonSink.setMemoryTracker(memoryTracker);
        }
        if (parser != null) {
            parser.setMemoryTracker(memoryTracker);
        }
    }

    private static byte byteAt(Utf8Sequence json, long prefix, int i) {
        return i < VarcharTypeDriver.VARCHAR_INLINED_PREFIX_BYTES
                ? (byte) (prefix >>> (i << 3))
                : json.byteAt(i);
    }

    // Returns true when queryAndExtractArray()/countArrayElements() is guaranteed to return no element:
    // after an optional single leading UTF-8 BOM (0xEF 0xBB 0xBF, which simdjson removes once at byte 0)
    // and JSON whitespace, the document either ends, does not begin with '[', or opens with '[' followed
    // only by JSON whitespace (and optional ']', whatever follows the ']': simdjson counts no element in
    // the empty array or rejects the document for trailing content, returning 0 either way).
    // Both init() and count() skip the native parse and memory reservation for such documents: a negative
    // LIMIT ahead of UNNEST scans backward through array-free stretches (see
    // UnnestRecordCursorFactory.getFanOut()), and simdjson would otherwise reserve 5 * |doc| + 64 bytes
    // and run Stage 1 across the entire payload before rejecting a non-array root token.
    // Reading up to the first 6 bytes through zeroPaddedSixPrefix() resolves out-of-line native VARCHAR
    // columns (Utf8SplitString) directly from the auxiliary vector without paging in the .d data file.
    private static boolean hasNoArrayElements(Utf8Sequence json) {
        final int size = json.size();
        final long prefix = json.zeroPaddedSixPrefix();
        int i = 0;
        if (size >= 3 && (prefix & 0xFF_FF_FFL) == UTF8_BOM_LE) {
            i = 3;
        }
        i = skipJsonWhitespace(json, prefix, i, size);
        if (i == size || byteAt(json, prefix, i) != '[') {
            return true;
        }
        i = skipJsonWhitespace(json, prefix, i + 1, size);
        return i == size || byteAt(json, prefix, i) == ']';
    }

    // the JSON whitespace that simdjson skips between tokens: space, tab, line feed and carriage return
    private static int skipJsonWhitespace(Utf8Sequence json, long prefix, int i, int size) {
        for (; i < size; i++) {
            final byte b = byteAt(json, prefix, i);
            if (b != ' ' && b != '\n' && b != '\r' && b != '\t') {
                break;
            }
        }
        return i;
    }

    private long bulkResultBase(int sourceCol, int elementIndex) {
        return bulkResultsPtr + ((long) elementIndex * columnCount + sourceCol) * COLUMN_RESULT_SIZE;
    }

    private long getLong0(int sourceCol, int elementIndex) {
        if (elementIndex >= currentElementCount) {
            return Numbers.LONG_NULL;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        int error = Unsafe.getInt(resultBase + COLUMN_RESULT_ERROR_OFFSET);
        if (error != SimdJsonError.SUCCESS) {
            return Numbers.LONG_NULL;
        }
        return Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET);
    }

    @Nullable
    private Utf8Sequence getUtf8Sequence(int sourceCol, int elementIndex, DirectUtf8String varcharView) {
        if (elementIndex >= currentElementCount) {
            return null;
        }
        long resultBase = bulkResultBase(sourceCol, elementIndex);
        if (!hasStringResult(resultBase)) {
            return null;
        }
        int type = Unsafe.getInt(resultBase + COLUMN_RESULT_TYPE_OFFSET);
        if (type == SimdJsonType.NULL) {
            return null;
        }
        int truncated = Unsafe.getInt(resultBase + COLUMN_RESULT_TRUNCATED_OFFSET);
        if (truncated != 0) {
            throw overflowError(sourceCol, elementIndex);
        }
        long value = Unsafe.getLong(resultBase + COLUMN_RESULT_VALUE_OFFSET);
        int offset = (int) (value >>> 32);
        int length = (int) (value & 0xFFFFFFFFL);
        long base = stringBuf.ptr();
        varcharView.of(base + offset, base + offset + length, jsonSeq.isAscii());
        return varcharView;
    }

    private static boolean hasStringResult(long resultBase) {
        final int error = Unsafe.getInt(resultBase + COLUMN_RESULT_ERROR_OFFSET);
        if (error == SimdJsonError.MEMALLOC) {
            throw CairoException.nonCritical().setOutOfMemory(true).put("could not allocate JSON UNNEST string buffer");
        }
        return error == SimdJsonError.SUCCESS;
    }

    private void initPaddedJson(Utf8Sequence json) {
        if (json instanceof DirectUtf8Sequence
                && json.tailPadding()
                >= SimdJsonParser.SIMDJSON_PADDING
        ) {
            jsonSeq = (DirectUtf8Sequence) json;
        } else {
            final int size = json.size();
            if (size > Integer.MAX_VALUE - SimdJsonParser.SIMDJSON_PADDING) {
                throw CairoException.critical(0).put("buffer overflow, buffer capacity is requested to be over 2 GiB");
            }
            final int requiredCapacity = size + SimdJsonParser.SIMDJSON_PADDING;
            if (jsonSink == null) {
                jsonSink = new DirectUtf8Sink(SimdJsonParser.SIMDJSON_PADDING, false);
                jsonSink.setMemoryTracker(memoryTracker);
            }
            jsonSink.reopen(requiredCapacity);
            jsonSink.put(json);
            jsonSeq = jsonSink;
        }
    }

    /**
     * One exception serves the oversized values of an execution: a reader that goes on past one keeps its message.
     */
    private CairoException overflowError(int sourceCol, int elementIndex) {
        if (overflowError == null) {
            overflowError = new ValueTooLargeException();
        }
        return overflowError.reset()
                .put("JSON UNNEST: value exceeds maximum size of ")
                .put(maxJsonValueSize)
                .put(" bytes for column '")
                .put(columnNameSinks[sourceCol])
                .put("' at array index ")
                .put(elementIndex);
    }

    // The address of the string capacity that the extraction requests, set to zero, or 0 without a tracker.
    private long resetRequiredCapacity() {
        if (memoryTracker == null) {
            return 0;
        }
        final long requiredCapacityPtr = descsPtr + COLUMN_DESC_SINK_OFFSET;
        Unsafe.putLong(requiredCapacityPtr, 0);
        return requiredCapacityPtr;
    }

    public static final class ValueTooLargeException extends CairoException {
        private ValueTooLargeException() {
            errno = NON_CRITICAL;
        }

        private CairoException reset() {
            message.clear();
            return this;
        }
    }
}
