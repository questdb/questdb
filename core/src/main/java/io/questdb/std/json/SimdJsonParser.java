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

package io.questdb.std.json;

import io.questdb.cairo.Reopenable;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.bytes.NativeByteSink;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

public class SimdJsonParser implements QuietCloseable, Reopenable {
    public static final int SIMDJSON_PADDING;
    private static final AtomicLong OPEN_COUNT = new AtomicLong();
    private static final AtomicLong TOTAL_OPEN_COUNT = new AtomicLong();
    private long capacityBytes;
    private long impl;
    private @Nullable MemoryTracker memoryTracker;
    private long trackedBytes;

    public SimdJsonParser() {
        this(false);
    }

    public SimdJsonParser(boolean keepClosed) {
        if (!keepClosed) {
            openImpl();
        }
    }

    /**
     * Convert a JSON path to the SIMDJSON pointer format.
     */
    public static void convertJsonPathToPointer(
            @NotNull DirectUtf8Sequence path,
            @NotNull DirectUtf8Sink dest
    ) {
        try (NativeByteSink destSink = dest.borrowDirectByteSink()) {
            convertJsonPathToPointer(path.ptr(), path.size(), destSink.ptr());
        }
    }

    public static long getMemorySizeBound(DirectUtf8Sequence json) {
        int inputBytes = json.size();
        if (inputBytes >= 3 && json.byteAt(0) == (byte) 0xef && json.byteAt(1) == (byte) 0xbb && json.byteAt(2) == (byte) 0xbf) {
            inputBytes -= 3;
        }
        // simdjson 3.9.4: structural indexes, unescape buffer, 1024 depth slots (including debug positions), alignment and parser objects.
        return 4L * inputBytes + 5L * inputBytes / 3 + 18 * 1024;
    }

    /**
     * Returns the address of the parser's table of entry points, through which a native library that does not link
     * this one calls the parser. The table lives as long as the process.
     */
    public static native long getNativeApi();

    @TestOnly
    public static long getOpenCount() {
        return OPEN_COUNT.get();
    }

    @TestOnly
    public static long getTotalOpenCount() {
        return TOTAL_OPEN_COUNT.get();
    }

    @Override
    public void close() {
        capacityBytes = 0;
        if (impl != 0) {
            destroy(impl);
            impl = 0;
            OPEN_COUNT.decrementAndGet();
        }
        if (trackedBytes > 0) {
            final long toRelease = trackedBytes;
            trackedBytes = 0;
            Unsafe.releaseMem(toRelease, memoryTracker);
        }
    }

    /**
     * Destroys the native parser and releases tracked memory when its estimated buffer capacity
     * exceeds {@code maxBytes}, keeping any bound {@link MemoryTracker} attached for lazy reopen.
     *
     * @return {@code true} if the call closed the parser, {@code false} otherwise
     */
    public boolean closeIfOversized(long maxBytes) {
        if (impl != 0 && capacityBytes > maxBytes) {
            close();
            return true;
        }
        return false;
    }

    /**
     * Counts the elements of a root JSON array without extracting any column values or
     * allocating an extraction results buffer.
     *
     * @return element count, or 0 for empty or invalid JSON arrays
     */
    public int countArrayElements(
            DirectUtf8Sequence json,
            SimdJsonResult result
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        final int len = queryAndExtractArray0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                json.isAscii(),
                result.ptr(),
                0,
                0,
                0,
                0,
                0,
                0
        );
        return len < 0 ? -len : 0;
    }

    public void extractAllArrayElements(
            DirectUtf8Sequence json,
            boolean isObjectArray,
            long descsPtr,
            long resultsPtr,
            int columnCount,
            int elementCount,
            long stringSinkPtr
    ) {
        extractAllArrayElements(json, isObjectArray, descsPtr, resultsPtr, columnCount, elementCount, stringSinkPtr, 0);
    }

    /**
     * Parse the JSON document once and extract all array elements in a single
     * forward pass. Results are written into a pre-sized
     * {@code results[elementCount * columnCount]} matrix. String data
     * (VARCHAR/TIMESTAMP) is appended to the shared string sink, with packed
     * {@code (offset << 32) | length} stored in each result's value field.
     *
     * @param json          padded JSON document
     * @param isObjectArray true if elements are objects, false for scalar arrays
     * @param descsPtr      pointer to native column_desc_t array
     * @param resultsPtr    pointer to native column_result_t matrix (elementCount * columnCount entries)
     * @param columnCount   number of columns
     * @param elementCount  number of array elements to extract
     * @param stringSinkPtr pointer to native questdb_byte_sink_t for all string data
     */
    public void extractAllArrayElements(
            DirectUtf8Sequence json,
            boolean isObjectArray,
            long descsPtr,
            long resultsPtr,
            int columnCount,
            int elementCount,
            long stringSinkPtr,
            long requiredCapacityPtr
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        extractAllArrayElements0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                json.isAscii(),
                isObjectArray,
                descsPtr,
                resultsPtr,
                columnCount,
                elementCount,
                stringSinkPtr,
                requiredCapacityPtr
        );
    }

    /**
     * Combined array info query and extraction in a single parse. Counts
     * elements, determines object vs scalar type, and if the results buffer
     * is large enough, extracts all elements in one JNI call.
     *
     * @return positive element count if extraction succeeded,
     * negative element count if the buffer was too small (caller
     * should grow the buffer and retry), or 0 for empty/invalid arrays
     */
    public int queryAndExtractArray(
            DirectUtf8Sequence json,
            SimdJsonResult result,
            long descsPtr,
            long resultsPtr,
            int columnCount,
            int resultsCapacity,
            long stringSinkPtr
    ) {
        return queryAndExtractArray(json, result, descsPtr, resultsPtr, columnCount, resultsCapacity, stringSinkPtr, 0);
    }

    public int queryAndExtractArray(
            DirectUtf8Sequence json,
            SimdJsonResult result,
            long descsPtr,
            long resultsPtr,
            int columnCount,
            int resultsCapacity,
            long stringSinkPtr,
            long requiredCapacityPtr
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        return queryAndExtractArray0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                json.isAscii(),
                result.ptr(),
                descsPtr,
                resultsPtr,
                columnCount,
                resultsCapacity,
                stringSinkPtr,
                requiredCapacityPtr
        );
    }

    public boolean queryPointerBoolean(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        return queryPointerBoolean0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                pointer.ptr(),
                pointer.size(),
                result.ptr()
        );
    }

    public double queryPointerDouble(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        return queryPointerDouble0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                pointer.ptr(),
                pointer.size(),
                result.ptr()
        );
    }

    public int queryPointerInt(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        return queryPointerInt0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                pointer.ptr(),
                pointer.size(),
                result.ptr()
        );
    }

    public long queryPointerLong(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        return queryPointerLong0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                pointer.ptr(),
                pointer.size(),
                result.ptr()
        );
    }

    public short queryPointerShort(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        return queryPointerShort0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                pointer.ptr(),
                pointer.size(),
                result.ptr()
        );
    }

    public void queryPointerUtf8(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result,
            DirectUtf8Sink dest,
            int maxSize
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        prepareForDocument(json.size());
        final long nativeByteSinkPtr = dest.borrowDirectByteSink().ptr();
        assert dest.capacity() - dest.size() >= maxSize;  // Without this guarantee we'd need to close `NativeByteSink.close`.
        queryPointerUtf80(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                json.isAscii(),
                pointer.ptr(),
                pointer.size(),
                result.ptr(),
                nativeByteSinkPtr,
                maxSize
        );
    }

    /**
     * Generic call that can access any JSON value.
     * Consult the `result`'s `getError()`, `getType()` and `getNumberType()` for processing the data.
     * <p>
     * For example, if the path points to a JSON number extracted as a double:
     * * `result.getError()` will be `SimdJsonError.SUCCESS`
     * * `result.getType()` will be `SimdJsonType.NUMBER`
     * * `result.getNumberType()` will be `SimdJsonNumberType.FLOATING_POINT_NUMBER`
     * * `queryPointerValue`'s returned long needs to be converted to a double by calling `Double.longBitsToDouble`.
     * <p>
     * On a `null`, the `result.getType()` will be `SimdJsonType.NULL` and returned value 0.
     * <p>
     * On a boolean, the `result.getType()` will be `SimdJsonType.BOOLEAN` and returned value reliably 0 or 1.
     * <p>
     * Arrays and objects are returned as raw JSON strings.
     */
    public long queryPointerValue(
            DirectUtf8Sequence json,
            DirectUtf8Sequence pointer,
            SimdJsonResult result,
            DirectUtf8Sink dest, // IMPORTANT: The `ascii` flag is not set on the dest sink. This is beca
            int maxSize
    ) {
        assert json.tailPadding() >= SIMDJSON_PADDING;
        assert dest.capacity() - dest.size() >= maxSize;  // Without this guarantee we'd need to close `NativeByteSink.close`.
        prepareForDocument(json.size());
        return queryPointerValue0(
                impl,
                json.ptr(),
                json.size(),
                json.tailPadding(),
                pointer.ptr(),
                pointer.size(),
                result.ptr(),
                dest.borrowDirectByteSink().ptr(),
                maxSize
        );
    }

    @Override
    public void reopen() {
        if (impl == 0) {
            openImpl();
        }
    }

    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        assert trackedBytes == 0 || tracker == memoryTracker : "SimdJsonParser still holds tracked bytes=" + trackedBytes;
        this.memoryTracker = tracker;
    }

    private void openImpl() {
        impl = create();
        OPEN_COUNT.incrementAndGet();
        TOTAL_OPEN_COUNT.incrementAndGet();
    }

    private void prepareForDocument(int jsonSize) {
        // simdjson::ondemand::parser retains internal buffers sized to the largest parsed
        // document (uint32_t structural_indexes[len] + uint8_t string_buf[len + padding])
        // until destroy(). Reserve growth against the per-query tracker before entering C++.
        final long needed = 5L * jsonSize + SIMDJSON_PADDING;
        if (memoryTracker != null && needed > trackedBytes) {
            Unsafe.reserveMem(needed - trackedBytes, MemoryTag.NATIVE_DEFAULT, memoryTracker);
            trackedBytes = needed;
        }
        if (needed > capacityBytes) {
            capacityBytes = needed;
        }
        if (impl == 0) {
            openImpl();
        }
    }

    // On macOS/aarch64, HotSpot compiles no native wrapper for a native method that passes an argument
    // narrower than 64 bits, such as an int or a boolean, on the stack: past the eight registers that JNIEnv,
    // the class and the first six arguments take. Every call of such a method goes through the interpreter's
    // native entry, which costs several times the parse of a small document. JSON UNNEST and json_extract()
    // call these natives once per row, so every argument after the sixth is a long, see
    // SimdJsonParserTest#testNativeArgumentsFitCompiledWrapper().
    // Each stack-argument native uses a 0 suffix and binds through a JNI signature-mangled export in json.cpp
    // (with no short-name alias) so any stale native library fails fast with UnsatisfiedLinkError on every
    // platform instead of silently misreading packed Darwin AAPCS64 stack slots.
    private static native void convertJsonPathToPointer(
            long pathPtr,
            long pathLen,
            long destPtr
    );

    private static native long create();

    private static native void destroy(long impl);

    private static native void extractAllArrayElements0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            boolean jsonIsAscii,
            boolean isObjectArray,
            long descsPtr,
            long resultsPtr,
            long columnCount,
            long elementCount,
            long stringSinkPtr,
            long requiredCapacityPtr
    );

    private native static int getSimdJsonPadding();

    private static native int queryAndExtractArray0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            boolean jsonIsAscii,
            long resultPtr,
            long descsPtr,
            long resultsPtr,
            long columnCount,
            long resultsCapacity,
            long stringSinkPtr,
            long requiredCapacityPtr
    );

    private static native boolean queryPointerBoolean0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            long pointerPtr,
            long pointerLen,
            long resultPtr
    );

    private static native double queryPointerDouble0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            long pointerPtr,
            long pointerLen,
            long resultPtr
    );

    private static native int queryPointerInt0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            long pointerPtr,
            long pointerLen,
            long resultPtr
    );

    private static native long queryPointerLong0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            long pointerPtr,
            long pointerLen,
            long resultPtr
    );

    private static native short queryPointerShort0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            long pointerPtr,
            long pointerLen,
            long resultPtr
    );

    private static native void queryPointerUtf80(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            boolean jsonAscii,
            long pointerPtr,
            long pointerLen,
            long resultPtr,
            long destPtr,
            long maxSize
    );

    private static native long queryPointerValue0(
            long impl,
            long jsonPtr,
            long jsonLen,
            long jsonTailPadding,
            long pointerPtr,
            long pointerLen,
            long resultPtr,
            long destPtr,
            long maxSize
    );

    static {
        Os.init();
        SIMDJSON_PADDING = getSimdJsonPadding();
        SimdJsonError.init();
    }
}
