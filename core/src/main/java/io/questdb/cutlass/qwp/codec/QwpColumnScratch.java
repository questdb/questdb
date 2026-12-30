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

package io.questdb.cutlass.qwp.codec;

import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Utf8Sequence;

import java.util.Arrays;

/**
 * Per-column native scratch used by {@link QwpResultBatchBuffer} during one
 * {@code RESULT_BATCH}. Replaces the per-cell heap-boxed {@code Object[]}
 * accumulator with type-specialised native buffers; after warmup, append
 * does no JVM-heap allocation.
 * <p>
 * Storage layout depends on the column wire type and is selected lazily:
 * <ul>
 *   <li>Fixed-width types (BYTE, SHORT, INT, LONG, FLOAT, DOUBLE, CHAR, DATE,
 *       TIMESTAMP, TIMESTAMP_NANOS, UUID, LONG256, DECIMAL64/128/256, GEOHASH):
 *       packed dense values in valuesAddr, byte size determined per type.</li>
 *   <li>BOOLEAN: bit-packed into valuesAddr, 8 values per byte (LSB-first).</li>
 *   <li>STRING/VARCHAR: UTF-8 bytes appended to stringHeapAddr; per-value end offset
 *       stored at stringOffsetsAddr + 4 * (nonNullIdx + 1) (offset 0 is implicit zero).</li>
 *   <li>SYMBOL: dict (heap) + per-non-null-row dict id at symbolIdsAddr + 4 * idx.</li>
 *   <li>ARRAY: each row's wire-format bytes appended to arrayHeapAddr.</li>
 * </ul>
 * The null bitmap is stored at {@link #nullBitmapAddr} and is grown the first time any null
 * is seen in the batch.
 */
final class QwpColumnScratch implements QuietCloseable {

    private static final int INITIAL_BYTES = 4096;
    // Direct flat-array cache cap for native symbol key -> (connId + 1) lookups; keys >= cap fall back to connKeyToConnId.
    private static final int MAX_DIRECT_SYMBOL_KEY = 65_536;
    // Growth factor to shrink to, vs. peak observed in the last query. Realloc
    // target is max(INITIAL_BYTES, SHRINK_TARGET_FACTOR * peak). Combined with
    // SHRINK_TRIGGER_FACTOR, this produces a stable hysteresis band: peaks
    // trigger growth geometrically, idle queries trim back to ~2x the last
    // peak, so a workload that oscillates within 2x does not reallocate.
    private static final int SHRINK_TARGET_FACTOR = 2;
    // Shrink threshold: a buffer whose capacity exceeds SHRINK_TRIGGER_FACTOR *
    // peak-seen-in-the-query is eligible for a trim at query boundary.
    private static final int SHRINK_TRIGGER_FACTOR = 4;
    // Flat direct-mapped cache for native symbol keys in [0, MAX_DIRECT_SYMBOL_KEY), storing (connId + 1); 0 = uncached.
    private int[] directKeyToConnId;
    private int directKeyHighWater;
    // the dictionary the keys of connKeyToConnId belong to
    private SymbolTable keyDictionary;
    // Dedup by native symbol-table key -> connection-scoped dict id. Persists across
    // batches on this connection for the lifetime of a single query. Reset via
    // {@link #resetConnSymbolMap} when a new query begins so that native keys from
    // a different cursor/table don't reuse stale mappings.
    final IntIntHashMap connKeyToConnId = new IntIntHashMap();
    final Decimal128 decimal128Sink = new Decimal128();
    final Decimal256 decimal256Sink = new Decimal256();
    // Number of distinct native keys cached for the active keyDictionary.
    int cachedSymbolKeyCount;
    long arrayHeapAddr;
    int arrayHeapCapacity;
    int arrayHeapPos;
    long arrayOffsetsAddr;       // (nonNullCount + 1) x i32; mirror of stringOffsetsAddr.
    int arrayOffsetsCapacity;    // bytes
    // TIMESTAMP per-emit Gorilla probe cache. Keyed by nonNullCount so any
    // append (which mutates valuesAddr) automatically invalidates the entry.
    int cachedGorillaBytes = -1;
    int cachedGorillaNonNullCount = -1;
    int cachedGorillaNonNullsBefore = -1;
    int cachedGorillaSliceNonNull = -1;
    QwpEgressColumnDef def;
    int nonNullCount;
    long nullBitmapAddr;
    int nullBitmapCapacity;
    int nullCount;
    // Peak bytes observed for each buffer within the current query. Updated in
    // {@link #beginBatch} (capturing the previous batch's footprint before
    // positions reset) and again in {@link #resetForNewQuery} (capturing the
    // final batch). Used to decide whether a buffer has outgrown its actual
    // needs and should shrink at query boundary -- prevents a one-off wide
    // batch from permanently retaining megabytes of native memory.
    int peakArrayHeapBytes;
    int peakArrayOffsetsBytes;
    int peakNullBitmapBytes;
    int peakStringHeapBytes;
    int peakStringOffsetsBytes;
    int peakSymbolBytesCumBytes;
    int peakSymbolIdsBytes;
    int peakValuesBytes;
    int rowCount;
    long stringHeapAddr;
    int stringHeapCapacity;
    int stringHeapPos;
    long stringOffsetsAddr;      // (nonNullCount + 1) x i32
    int stringOffsetsCapacity;   // bytes
    // SYMBOL: prefix-sum of varint-encoded conn-id bytes. Slot 0 implicit 0;
    // slot i = total wire bytes for the first i symbols.
    long symbolBytesCumAddr;
    int symbolBytesCumCapacity;  // bytes
    // SYMBOL: per-non-null-row connection dict id. With the per-batch dict gone
    // these are already the ids the wire will carry, so emit is a straight varint
    // pass over this array (no localToConn translation).
    long symbolIdsAddr;
    int symbolIdsCapacity;       // bytes
    long valuesAddr;
    int valuesCapacity;          // bytes
    int valuesPos;               // bytes written

    @Override
    public void close() {
        if (valuesAddr != 0) {
            Unsafe.free(valuesAddr, valuesCapacity, MemoryTag.NATIVE_HTTP_CONN);
            valuesAddr = 0;
            valuesCapacity = 0;
        }
        if (nullBitmapAddr != 0) {
            Unsafe.free(nullBitmapAddr, nullBitmapCapacity, MemoryTag.NATIVE_HTTP_CONN);
            nullBitmapAddr = 0;
            nullBitmapCapacity = 0;
        }
        if (stringHeapAddr != 0) {
            Unsafe.free(stringHeapAddr, stringHeapCapacity, MemoryTag.NATIVE_HTTP_CONN);
            stringHeapAddr = 0;
            stringHeapCapacity = 0;
        }
        if (stringOffsetsAddr != 0) {
            Unsafe.free(stringOffsetsAddr, stringOffsetsCapacity, MemoryTag.NATIVE_HTTP_CONN);
            stringOffsetsAddr = 0;
            stringOffsetsCapacity = 0;
        }
        if (symbolIdsAddr != 0) {
            Unsafe.free(symbolIdsAddr, symbolIdsCapacity, MemoryTag.NATIVE_HTTP_CONN);
            symbolIdsAddr = 0;
            symbolIdsCapacity = 0;
        }
        if (arrayHeapAddr != 0) {
            Unsafe.free(arrayHeapAddr, arrayHeapCapacity, MemoryTag.NATIVE_HTTP_CONN);
            arrayHeapAddr = 0;
            arrayHeapCapacity = 0;
        }
        if (arrayOffsetsAddr != 0) {
            Unsafe.free(arrayOffsetsAddr, arrayOffsetsCapacity, MemoryTag.NATIVE_HTTP_CONN);
            arrayOffsetsAddr = 0;
            arrayOffsetsCapacity = 0;
        }
        if (symbolBytesCumAddr != 0) {
            Unsafe.free(symbolBytesCumAddr, symbolBytesCumCapacity, MemoryTag.NATIVE_HTTP_CONN);
            symbolBytesCumAddr = 0;
            symbolBytesCumCapacity = 0;
        }
    }

    /**
     * UTF-8 encode {@code cs} into {@code heapAddr} starting at {@code pos}; returns
     * the position one past the last written byte. Caller must pre-size the heap for
     * the worst case ({@code 4 * cs.length()} bytes).
     */
    private static int encodeUtf8(CharSequence cs, long heapAddr, int pos) {
        final int charLen = cs.length();
        for (int i = 0; i < charLen; i++) {
            char c = cs.charAt(i);
            if (c < 0x80) {
                Unsafe.putByte(heapAddr + pos++, (byte) c);
            } else if (c < 0x800) {
                Unsafe.putByte(heapAddr + pos++, (byte) (0xC0 | (c >> 6)));
                Unsafe.putByte(heapAddr + pos++, (byte) (0x80 | (c & 0x3F)));
            } else if (Character.isHighSurrogate(c) && i + 1 < charLen
                    && Character.isLowSurrogate(cs.charAt(i + 1))) {
                int cp = Character.toCodePoint(c, cs.charAt(i + 1));
                i++;
                Unsafe.putByte(heapAddr + pos++, (byte) (0xF0 | (cp >> 18)));
                Unsafe.putByte(heapAddr + pos++, (byte) (0x80 | ((cp >> 12) & 0x3F)));
                Unsafe.putByte(heapAddr + pos++, (byte) (0x80 | ((cp >> 6) & 0x3F)));
                Unsafe.putByte(heapAddr + pos++, (byte) (0x80 | (cp & 0x3F)));
            } else if (Character.isSurrogate(c)) {
                // RFC 3629 forbids encoding U+D800..U+DFFF directly. A lone
                // surrogate (unpaired high, or any low) is substituted with the
                // Unicode replacement character U+FFFD so the wire bytes always
                // round-trip through a strict UTF-8 decoder.
                Unsafe.putByte(heapAddr + pos++, (byte) 0xEF);
                Unsafe.putByte(heapAddr + pos++, (byte) 0xBF);
                Unsafe.putByte(heapAddr + pos++, (byte) 0xBD);
            } else {
                Unsafe.putByte(heapAddr + pos++, (byte) (0xE0 | (c >> 12)));
                Unsafe.putByte(heapAddr + pos++, (byte) (0x80 | ((c >> 6) & 0x3F)));
                Unsafe.putByte(heapAddr + pos++, (byte) (0x80 | (c & 0x3F)));
            }
        }
        return pos;
    }

    /**
     * Writes the {@code n} bytes at {@code src} to {@code dst} last byte first, a word at a
     * time and four words per step, so the four load-reverse-store chains overlap. Load and
     * store share the platform byte order, so reversing the bytes of each word reverses the
     * bytes in memory on either endianness.
     */
    private static void reverseCopyBytes(long src, long dst, int n) {
        int i = 0;
        long s = src + n;
        for (; i + 32 <= n; i += 32) {
            s -= 32;
            final long w3 = Unsafe.getLong(s + 24);
            final long w2 = Unsafe.getLong(s + 16);
            final long w1 = Unsafe.getLong(s + 8);
            final long w0 = Unsafe.getLong(s);
            Unsafe.putLong(dst + i, Long.reverseBytes(w3));
            Unsafe.putLong(dst + i + 8, Long.reverseBytes(w2));
            Unsafe.putLong(dst + i + 16, Long.reverseBytes(w1));
            Unsafe.putLong(dst + i + 24, Long.reverseBytes(w0));
        }
        for (; i + 8 <= n; i += 8) {
            s -= 8;
            Unsafe.putLong(dst + i, Long.reverseBytes(Unsafe.getLong(s)));
        }
        for (; i < n; i++) {
            Unsafe.putByte(dst + i, Unsafe.getByte(src + n - 1 - i));
        }
    }

    /**
     * Writes the {@code n} 2-byte values at {@code src} to {@code dst} last value first,
     * four values per word and four words per step, like {@link #reverseCopyBytes}.
     */
    private static void reverseCopyShorts(long src, long dst, int n) {
        int i = 0;
        long s = src + 2L * n;
        for (; i + 16 <= n; i += 16) {
            s -= 32;
            final long w3 = Unsafe.getLong(s + 24);
            final long w2 = Unsafe.getLong(s + 16);
            final long w1 = Unsafe.getLong(s + 8);
            final long w0 = Unsafe.getLong(s);
            final long d = dst + 2L * i;
            Unsafe.putLong(d, reverseShorts(w3));
            Unsafe.putLong(d + 8, reverseShorts(w2));
            Unsafe.putLong(d + 16, reverseShorts(w1));
            Unsafe.putLong(d + 24, reverseShorts(w0));
        }
        for (; i + 4 <= n; i += 4) {
            s -= 8;
            Unsafe.putLong(dst + 2L * i, reverseShorts(Unsafe.getLong(s)));
        }
        for (; i < n; i++) {
            Unsafe.putShort(dst + 2L * i, Unsafe.getShort(src + 2L * (n - 1 - i)));
        }
    }

    /**
     * Reverses the order of the four 16-bit values in {@code word} and keeps each value's
     * own bytes: swaps the two 32-bit halves, then the two 16-bit values inside each half.
     */
    private static long reverseShorts(long word) {
        final long v = Long.rotateLeft(word, 32);
        return ((v >>> 16) & 0x0000_FFFF_0000_FFFFL) | ((v & 0x0000_FFFF_0000_FFFFL) << 16);
    }

    /**
     * Computes the shrink target for a buffer given its per-query peak usage.
     * Never goes below {@link #INITIAL_BYTES}; rounds at
     * {@link #SHRINK_TARGET_FACTOR} x peak for non-zero peaks.
     */
    private static int shrinkTarget(int peak) {
        if (peak == 0) {
            return INITIAL_BYTES;
        }
        long target = (long) peak * SHRINK_TARGET_FACTOR;
        return (int) Math.max(INITIAL_BYTES, target);
    }

    private void ensureNullBitmapCapacity(int rowIdx) {
        int needed = (rowIdx >>> 3) + 1;
        if (nullBitmapCapacity >= needed) return;
        int oldCap = nullBitmapCapacity;
        int newCap = Math.max(oldCap * 2, Math.max(INITIAL_BYTES, needed));
        nullBitmapAddr = Unsafe.realloc(nullBitmapAddr, oldCap, newCap, MemoryTag.NATIVE_HTTP_CONN);
        nullBitmapCapacity = newCap;
        // Zero the newly added bytes so appendNull() can OR in bits without per-byte init.
        Unsafe.setMemory(nullBitmapAddr + oldCap, newCap - oldCap, (byte) 0);
    }

    private void ensureStringHeapCapacity(int required) {
        if (stringHeapCapacity >= required) return;
        int newCap = Math.max(stringHeapCapacity * 2, Math.max(INITIAL_BYTES, required));
        stringHeapAddr = Unsafe.realloc(stringHeapAddr, stringHeapCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
        stringHeapCapacity = newCap;
    }

    private void ensureSymbolIdsCapacity(int required) {
        if (symbolIdsCapacity >= required) return;
        int newCap = Math.max(symbolIdsCapacity * 2, Math.max(INITIAL_BYTES, required));
        symbolIdsAddr = Unsafe.realloc(symbolIdsAddr, symbolIdsCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
        symbolIdsCapacity = newCap;
    }

    private void ensureValuesCapacity(int required) {
        if (valuesCapacity >= required) return;
        int newCap = Math.max(valuesCapacity * 2, Math.max(INITIAL_BYTES, required));
        valuesAddr = Unsafe.realloc(valuesAddr, valuesCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
        valuesCapacity = newCap;
    }

    /**
     * STRING/VARCHAR: record the end-offset of the value just written. Offsets are stored
     * at {@code 4 * (nonNullCount + 1)} in {@link #stringOffsetsAddr}; offset[0] is the
     * implicit zero (written at emit time to keep parsing simple).
     */
    private void recordStringOffset() {
        int slotIdx = nonNullCount + 1;             // we'll occupy this slot
        int needed = 4 * (slotIdx + 1);              // +1 for the implicit offset[0]
        if (stringOffsetsCapacity < needed) {
            int newCap = Math.max(stringOffsetsCapacity * 2, Math.max(INITIAL_BYTES, needed));
            stringOffsetsAddr = Unsafe.realloc(stringOffsetsAddr, stringOffsetsCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
            stringOffsetsCapacity = newCap;
        }
        Unsafe.putInt(stringOffsetsAddr + 4L * slotIdx, stringHeapPos);
    }

    /**
     * Sets bit {@code rowIdx} in the null bitmap. Caller must have already
     * called {@link #ensureNullBitmapCapacity} to cover at least rowIdx.
     */
    private void setNullBit(int rowIdx) {
        long byteAddr = nullBitmapAddr + (rowIdx >>> 3);
        byte cur = Unsafe.getByte(byteAddr);
        Unsafe.putByte(byteAddr, (byte) (cur | (1 << (rowIdx & 7))));
    }

    /**
     * Rolls the current batch's footprint into the peak counters. Called from
     * {@link #beginBatch} (just before positions reset) and from
     * {@link #resetForNewQuery} (to catch the final batch of a query).
     */
    private void updatePeakUsage() {
        if (valuesPos > peakValuesBytes) peakValuesBytes = valuesPos;
        if (stringHeapPos > peakStringHeapBytes) peakStringHeapBytes = stringHeapPos;
        if (arrayHeapPos > peakArrayHeapBytes) peakArrayHeapBytes = arrayHeapPos;
        int offsetsBytes = nonNullCount > 0 ? 4 * (nonNullCount + 1) : 0;
        if (offsetsBytes > peakStringOffsetsBytes) peakStringOffsetsBytes = offsetsBytes;
        if (offsetsBytes > peakArrayOffsetsBytes) peakArrayOffsetsBytes = offsetsBytes;
        int symIdsBytes = 4 * nonNullCount;
        if (symIdsBytes > peakSymbolIdsBytes) peakSymbolIdsBytes = symIdsBytes;
        int symCumBytes = nonNullCount > 0 ? 4 * (nonNullCount + 1) : 0;
        if (symCumBytes > peakSymbolBytesCumBytes) peakSymbolBytesCumBytes = symCumBytes;
        int bitmapBytes = (rowCount + 7) >>> 3;
        if (bitmapBytes > peakNullBitmapBytes) peakNullBitmapBytes = bitmapBytes;
    }

    /**
     * BINARY: copy opaque bytes from {@code BinarySequence} into the string heap via the
     * sequence's bulk {@link BinarySequence#copyTo(long, long, long)} method, which native
     * implementations override with a single memcpy/JNI bulk path. Caller has confirmed
     * {@code b.length()} fits in {@code int} (per-row BINARY is bounded by the wire u32
     * offset; values exceeding {@link Integer#MAX_VALUE} are rejected by the caller).
     */
    void appendBinary(BinarySequence b) {
        long len = b.length();
        // Treat as int below; the caller (QwpResultBatchBuffer) validates the bound.
        int n = (int) len;
        ensureStringHeapCapacity(stringHeapPos + n);
        b.copyTo(stringHeapAddr + stringHeapPos, 0, len);
        stringHeapPos += n;
        recordStringOffset();
        markNonNullAndAdvanceRow();
    }

    /**
     * BOOLEAN: bit-pack into {@link #valuesAddr}. Bit index = {@link #nonNullCount}
     * (so {@link #valuesPos} is unused for this wire type).
     */
    void appendBool(boolean v) {
        int bitIdx = nonNullCount;
        int byteIdx = bitIdx >>> 3;
        ensureValuesCapacity(byteIdx + 1);
        long byteAddr = valuesAddr + byteIdx;
        if ((bitIdx & 7) == 0) {
            // First bit in a new byte: zero it before OR-ing.
            Unsafe.putByte(byteAddr, (byte) 0);
        }
        if (v) {
            byte cur = Unsafe.getByte(byteAddr);
            Unsafe.putByte(byteAddr, (byte) (cur | (1 << (bitIdx & 7))));
        }
        markNonNullAndAdvanceRow();
    }

    void appendByte(byte v) {
        ensureValuesCapacity(valuesPos + 1);
        Unsafe.putByte(valuesAddr + valuesPos, v);
        valuesPos += 1;
        markNonNullAndAdvanceRow();
    }

    void appendChar(char v) {
        ensureValuesCapacity(valuesPos + 2);
        Unsafe.putShort(valuesAddr + valuesPos, (short) v);
        valuesPos += 2;
        markNonNullAndAdvanceRow();
    }

    /**
     * BOOLEAN column bulk append: reads {@code n} raw bytes from
     * {@code srcAddr} (QuestDB native layout: 1 byte per row, 0 or 1) and
     * bit-packs them into {@code valuesAddr} starting at the current
     * {@code nonNullCount}. BOOLEAN has no null representation so rowCount /
     * nonNullCount advance by {@code n}.
     */
    void appendColumnBoolean(long srcAddr, int n) {
        int startBit = nonNullCount;
        int bytesNeeded = (startBit + n + 7) >>> 3;
        ensureValuesCapacity(bytesNeeded);
        for (int i = 0; i < n; i++) {
            int bitIdx = startBit + i;
            long byteAddr = valuesAddr + (bitIdx >>> 3);
            if ((bitIdx & 7) == 0) {
                // First bit in a new byte: zero it before OR-ing. Matches the
                // single-row appendBool convention.
                Unsafe.putByte(byteAddr, (byte) 0);
            }
            if (Unsafe.getByte(srcAddr + i) != 0) {
                byte cur = Unsafe.getByte(byteAddr);
                Unsafe.putByte(byteAddr, (byte) (cur | (1 << (bitIdx & 7))));
            }
        }
        nonNullCount += n;
        rowCount += n;
    }

    /**
     * Backward twin of {@link #appendColumnBoolean}: appends the {@code n} rows at
     * {@code srcAddr} last row first. Every {@code *Bwd} method below mirrors the forward
     * method above it and differs only in walking the source from its last row down.
     */
    void appendColumnBooleanBwd(long srcAddr, int n) {
        int startBit = nonNullCount;
        int bytesNeeded = (startBit + n + 7) >>> 3;
        ensureValuesCapacity(bytesNeeded);
        long src = srcAddr + n - 1;
        for (int i = 0; i < n; i++, src--) {
            int bitIdx = startBit + i;
            long byteAddr = valuesAddr + (bitIdx >>> 3);
            if ((bitIdx & 7) == 0) {
                Unsafe.putByte(byteAddr, (byte) 0);
            }
            if (Unsafe.getByte(src) != 0) {
                byte cur = Unsafe.getByte(byteAddr);
                Unsafe.putByte(byteAddr, (byte) (cur | (1 << (bitIdx & 7))));
            }
        }
        nonNullCount += n;
        rowCount += n;
    }

    /**
     * BOOLEAN column-top fill: appends {@code n} false values without
     * touching the null bitmap. BOOLEAN has no NULL representation on the
     * wire (egress spec sec 11.5: a wire row for BOOLEAN "has the null
     * bitmap bit clear"), so a page-frame with no backing storage for this
     * column ships literal false values, not nulls. Clears bits
     * [nonNullCount, nonNullCount + n) in {@link #valuesAddr} and any
     * trailing positions in the last byte that the next mid-byte
     * {@link #appendBool} would OR into; preserves bits below
     * {@code nonNullCount} that earlier appends already committed.
     */
    void appendColumnBooleanZero(int n) {
        if (n <= 0) {
            return;
        }
        int startBit = nonNullCount;
        int lastBit = startBit + n - 1;
        int firstByte = startBit >>> 3;
        int lastByte = lastBit >>> 3;
        int firstBitInFirstByte = startBit & 7;
        ensureValuesCapacity(lastByte + 1);
        if (firstBitInFirstByte != 0) {
            int preserveMask = (1 << firstBitInFirstByte) - 1;
            long firstAddr = valuesAddr + firstByte;
            byte cur = Unsafe.getByte(firstAddr);
            Unsafe.putByte(firstAddr, (byte) (cur & preserveMask));
            if (lastByte > firstByte) {
                Unsafe.setMemory(valuesAddr + firstByte + 1, lastByte - firstByte, (byte) 0);
            }
        } else {
            Unsafe.setMemory(valuesAddr + firstByte, lastByte - firstByte + 1, (byte) 0);
        }
        nonNullCount += n;
        rowCount += n;
    }

    /**
     * DOUBLE / FLOAT-as-double column bulk append: reads {@code n} 8-byte
     * values from {@code srcAddr} (QuestDB stores DOUBLE NULL as NaN). Values
     * that are NaN go into the null bitmap; non-null values are packed dense
     * into {@code valuesAddr}. Uses {@code v != v} for the NaN test so every
     * NaN bit-pattern is treated as null (spec 11.5).
     */
    void appendColumnDouble8(long srcAddr, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        for (int i = 0; i < n; i++) {
            double v = Unsafe.getDouble(srcAddr + i * 8L);
            if (Double.isNaN(v)) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putDouble(dst, v);
                dst += 8;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 8;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnDouble8Bwd(long srcAddr, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long src = srcAddr + (n - 1) * 8L;
        for (int i = 0; i < n; i++, src -= 8) {
            double v = Unsafe.getDouble(src);
            if (Double.isNaN(v)) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putDouble(dst, v);
                dst += 8;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 8;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    /**
     * No-null fixed-width column bulk append: BYTE / SHORT / CHAR columns
     * have no sentinel and never contribute to the null bitmap, so we copy
     * the whole block into {@code valuesAddr} in one {@code memcpy}.
     */
    void appendColumnFixedNoNull(long srcAddr, int n, int typeSize) {
        int bytes = n * typeSize;
        ensureValuesCapacity(valuesPos + bytes);
        Vect.memcpy(valuesAddr + valuesPos, srcAddr, bytes);
        valuesPos += bytes;
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnFixedNoNullBwd(long srcAddr, int n, int typeSize) {
        int bytes = n * typeSize;
        ensureValuesCapacity(valuesPos + bytes);
        if (typeSize == 2) {
            reverseCopyShorts(srcAddr, valuesAddr + valuesPos, n);
        } else {
            assert typeSize == 1 : "unsupported fixed width: " + typeSize;
            reverseCopyBytes(srcAddr, valuesAddr + valuesPos, n);
        }
        valuesPos += bytes;
        nonNullCount += n;
        rowCount += n;
    }

    /**
     * Fixed-width column-top fill: appends {@code n} zero values into
     * {@link #valuesAddr} without touching the null bitmap. BYTE / SHORT /
     * CHAR have no NULL representation on the wire (egress spec sec 11.5:
     * a wire row for these types "has the null bitmap bit clear"), so a
     * page-frame with no backing storage for one of these columns ships
     * literal zeros, not nulls.
     */
    void appendColumnFixedZero(int n, int typeSize) {
        if (n <= 0) {
            return;
        }
        int bytes = n * typeSize;
        ensureValuesCapacity(valuesPos + bytes);
        Unsafe.setMemory(valuesAddr + valuesPos, bytes, (byte) 0);
        valuesPos += bytes;
        nonNullCount += n;
        rowCount += n;
    }

    /**
     * FLOAT column bulk append: reads {@code n} 4-byte floats from
     * {@code srcAddr}. QuestDB stores FLOAT NULL as NaN. NaN values go into
     * the null bitmap; non-null values pack dense into {@code valuesAddr}.
     */
    void appendColumnFloat4(long srcAddr, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        for (int i = 0; i < n; i++) {
            float v = Unsafe.getFloat(srcAddr + i * 4L);
            if (Float.isNaN(v)) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putFloat(dst, v);
                dst += 4;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 4;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnFloat4Bwd(long srcAddr, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long src = srcAddr + (n - 1) * 4L;
        for (int i = 0; i < n; i++, src -= 4) {
            float v = Unsafe.getFloat(src);
            if (Float.isNaN(v)) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putFloat(dst, v);
                dst += 4;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 4;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    /**
     * INT / IPv4 column bulk append: reads {@code n} 4-byte values from
     * {@code srcAddr}. Values equal to {@code sentinel} go into the null
     * bitmap (INT: {@link Numbers#INT_NULL}; IPv4: {@link Numbers#IPv4_NULL},
     * i.e. 0).
     */
    void appendColumnInt4WithSentinel(long srcAddr, int n, int sentinel) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        for (int i = 0; i < n; i++) {
            int v = Unsafe.getInt(srcAddr + i * 4L);
            if (v == sentinel) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putInt(dst, v);
                dst += 4;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 4;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnInt4WithSentinelBwd(long srcAddr, int n, int sentinel) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long src = srcAddr + (n - 1) * 4L;
        for (int i = 0; i < n; i++, src -= 4) {
            int v = Unsafe.getInt(src);
            if (v == sentinel) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putInt(dst, v);
                dst += 4;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 4;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    /**
     * LONG-family column bulk append: LONG, DATE, TIMESTAMP, TIMESTAMP_NANOS,
     * DECIMAL64. All use {@link Numbers#LONG_NULL} (= {@link Long#MIN_VALUE})
     * as the null sentinel. Dense non-null values land in {@code valuesAddr};
     * null positions are marked in the null bitmap.
     */
    void appendColumnLong8WithSentinel(long srcAddr, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        for (int i = 0; i < n; i++) {
            long v = Unsafe.getLong(srcAddr + i * 8L);
            if (v == Numbers.LONG_NULL) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putLong(dst, v);
                dst += 8;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 8;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnLong8WithSentinelBwd(long srcAddr, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long src = srcAddr + (n - 1) * 8L;
        for (int i = 0; i < n; i++, src -= 8) {
            long v = Unsafe.getLong(src);
            if (v == Numbers.LONG_NULL) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putLong(dst, v);
                dst += 8;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 8;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnBooleanSelected(long dataAddr, long idxAddr, int startOffset, int n) {
        int startBit = nonNullCount;
        int bytesNeeded = (startBit + n + 7) >>> 3;
        ensureValuesCapacity(bytesNeeded);
        long idxPtr = idxAddr + ((long) startOffset << 2);
        for (int i = 0; i < n; i++, idxPtr += 4) {
            int bitIdx = startBit + i;
            long byteAddr = valuesAddr + (bitIdx >>> 3);
            if ((bitIdx & 7) == 0) {
                Unsafe.putByte(byteAddr, (byte) 0);
            }
            if (Unsafe.getByte(dataAddr + Unsafe.getInt(idxPtr)) != 0) {
                byte cur = Unsafe.getByte(byteAddr);
                Unsafe.putByte(byteAddr, (byte) (cur | (1 << (bitIdx & 7))));
            }
        }
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnBooleanConst(boolean value, int n) {
        if (!value) {
            appendColumnBooleanZero(n);
            return;
        }
        int startBit = nonNullCount;
        int bytesNeeded = (startBit + n + 7) >>> 3;
        ensureValuesCapacity(bytesNeeded);
        for (int i = 0; i < n; i++) {
            int bitIdx = startBit + i;
            long byteAddr = valuesAddr + (bitIdx >>> 3);
            if ((bitIdx & 7) == 0) {
                Unsafe.putByte(byteAddr, (byte) 1);
            } else {
                byte cur = Unsafe.getByte(byteAddr);
                Unsafe.putByte(byteAddr, (byte) (cur | (1 << (bitIdx & 7))));
            }
        }
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnDouble8Selected(long dataAddr, long idxAddr, int startOffset, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long idxPtr = idxAddr + ((long) startOffset << 2);
        for (int i = 0; i < n; i++, idxPtr += 4) {
            double v = Unsafe.getDouble(dataAddr + ((long) Unsafe.getInt(idxPtr) << 3));
            if (Double.isNaN(v)) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putDouble(dst, v);
                dst += 8;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 8;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnDouble8Const(double v, int n) {
        if (Double.isNaN(v)) {
            appendNullColumn(n);
            return;
        }
        if (nullCount > 0) {
            ensureNullBitmapCapacity(rowCount + n);
        }
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        for (int i = 0; i < n; i++, dst += 8) {
            Unsafe.putDouble(dst, v);
        }
        valuesPos += n * 8;
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnFixedNoNullSelected(long dataAddr, long idxAddr, int startOffset, int n, int typeSize) {
        int bytes = n * typeSize;
        ensureValuesCapacity(valuesPos + bytes);
        long dst = valuesAddr + valuesPos;
        long idxPtr = idxAddr + ((long) startOffset << 2);
        if (typeSize == 2) {
            for (int i = 0; i < n; i++, idxPtr += 4, dst += 2) {
                Unsafe.putShort(dst, Unsafe.getShort(dataAddr + ((long) Unsafe.getInt(idxPtr) << 1)));
            }
        } else {
            assert typeSize == 1 : "unsupported fixed width: " + typeSize;
            for (int i = 0; i < n; i++, idxPtr += 4, dst++) {
                Unsafe.putByte(dst, Unsafe.getByte(dataAddr + Unsafe.getInt(idxPtr)));
            }
        }
        valuesPos += bytes;
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnFixedNoNullConst(long value, int n, int typeSize) {
        int bytes = n * typeSize;
        ensureValuesCapacity(valuesPos + bytes);
        long dst = valuesAddr + valuesPos;
        if (typeSize == 2) {
            short s = (short) value;
            for (int i = 0; i < n; i++, dst += 2) {
                Unsafe.putShort(dst, s);
            }
        } else {
            assert typeSize == 1 : "unsupported fixed width: " + typeSize;
            Unsafe.setMemory(dst, bytes, (byte) value);
        }
        valuesPos += bytes;
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnFloat4Selected(long dataAddr, long idxAddr, int startOffset, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long idxPtr = idxAddr + ((long) startOffset << 2);
        for (int i = 0; i < n; i++, idxPtr += 4) {
            float v = Unsafe.getFloat(dataAddr + ((long) Unsafe.getInt(idxPtr) << 2));
            if (Float.isNaN(v)) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putFloat(dst, v);
                dst += 4;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 4;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnFloat4Const(float v, int n) {
        if (Float.isNaN(v)) {
            appendNullColumn(n);
            return;
        }
        if (nullCount > 0) {
            ensureNullBitmapCapacity(rowCount + n);
        }
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        for (int i = 0; i < n; i++, dst += 4) {
            Unsafe.putFloat(dst, v);
        }
        valuesPos += n * 4;
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnInt4WithSentinelSelected(long dataAddr, long idxAddr, int startOffset, int n, int sentinel) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long idxPtr = idxAddr + ((long) startOffset << 2);
        for (int i = 0; i < n; i++, idxPtr += 4) {
            int v = Unsafe.getInt(dataAddr + ((long) Unsafe.getInt(idxPtr) << 2));
            if (v == sentinel) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putInt(dst, v);
                dst += 4;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 4;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnInt4WithSentinelConst(int v, int n, int sentinel) {
        if (v == sentinel) {
            appendNullColumn(n);
            return;
        }
        if (nullCount > 0) {
            ensureNullBitmapCapacity(rowCount + n);
        }
        ensureValuesCapacity(valuesPos + n * 4);
        long dst = valuesAddr + valuesPos;
        for (int i = 0; i < n; i++, dst += 4) {
            Unsafe.putInt(dst, v);
        }
        valuesPos += n * 4;
        nonNullCount += n;
        rowCount += n;
    }

    void appendColumnLong8WithSentinelSelected(long dataAddr, long idxAddr, int startOffset, int n) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        int nonNullWritten = 0;
        long idxPtr = idxAddr + ((long) startOffset << 2);
        for (int i = 0; i < n; i++, idxPtr += 4) {
            long v = Unsafe.getLong(dataAddr + ((long) Unsafe.getInt(idxPtr) << 3));
            if (v == Numbers.LONG_NULL) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                Unsafe.putLong(dst, v);
                dst += 8;
                nonNullWritten++;
            }
        }
        valuesPos += nonNullWritten * 8;
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnLong8WithSentinelConst(long v, int n) {
        if (v == Numbers.LONG_NULL) {
            appendNullColumn(n);
            return;
        }
        if (nullCount > 0) {
            ensureNullBitmapCapacity(rowCount + n);
        }
        ensureValuesCapacity(valuesPos + n * 8);
        long dst = valuesAddr + valuesPos;
        for (int i = 0; i < n; i++, dst += 8) {
            Unsafe.putLong(dst, v);
        }
        valuesPos += n * 8;
        nonNullCount += n;
        rowCount += n;
    }

    /**
     * Resolves native symbol {@code key} through the flat direct array cache (or hash map for large keys),
     * inserting into {@code dict} on miss.
     */
    int lookupOrAddSymbolKey(int key, SymbolTable st, QwpEgressConnSymbolDict dict) {
        if ((key & ~(MAX_DIRECT_SYMBOL_KEY - 1)) == 0) {
            int[] direct = directKeyToConnId;
            if (direct != null && key < direct.length) {
                int encoded = direct[key];
                if (encoded != 0) {
                    return encoded - 1;
                }
            }
            return addDirectSymbolKey(key, st, dict);
        }
        IntIntHashMap k2c = connKeyToConnId;
        int mapIdx = k2c.keyIndex(key);
        if (mapIdx < 0) {
            return k2c.valueAt(mapIdx);
        }
        int connId = dict.addEntry(st.valueOf(key));
        k2c.putAt(mapIdx, key, connId);
        cachedSymbolKeyCount++;
        return connId;
    }

    private int addDirectSymbolKey(int key, SymbolTable st, QwpEgressConnSymbolDict dict) {
        int[] direct = directKeyToConnId;
        if (direct == null || key >= direct.length) {
            int newLen = direct == null ? 256 : direct.length;
            while (newLen <= key) {
                newLen <<= 1;
            }
            if (newLen > MAX_DIRECT_SYMBOL_KEY) {
                newLen = MAX_DIRECT_SYMBOL_KEY;
            }
            direct = direct == null ? new int[newLen] : Arrays.copyOf(direct, newLen);
            directKeyToConnId = direct;
        }
        int connId = dict.addEntry(st.valueOf(key));
        direct[key] = connId + 1;
        if (key + 1 > directKeyHighWater) {
            directKeyHighWater = key + 1;
        }
        cachedSymbolKeyCount++;
        return connId;
    }

    /**
     * SYMBOL column bulk append: reads {@code n} 4-byte native symbol keys
     * from {@code srcAddr}. Each non-null key is translated into a
     * connection-scoped dict id via the flat direct cache (falling back to
     * {@link #connKeyToConnId} for large keys); on first sight it is inserted
     * into {@code dict} and cached. Null keys ({@link SymbolTable#VALUE_IS_NULL})
     * go into the null bitmap.
     */
    void appendColumnSymbolKeys(long srcAddr, int n, SymbolTable st, QwpEgressConnSymbolDict dict) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureSymbolIdsCapacity(4 * (nonNullCount + n));
        ensureSymbolBytesCumCapacity(4 * (nonNullCount + n + 1));
        int cum = nonNullCount == 0 ? 0 : Unsafe.getInt(symbolBytesCumAddr + 4L * nonNullCount);
        int nonNullWritten = 0;
        for (int i = 0; i < n; i++) {
            int key = Unsafe.getInt(srcAddr + ((long) i << 2));
            if (key == SymbolTable.VALUE_IS_NULL) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                int connId = lookupOrAddSymbolKey(key, st, dict);
                int slot = nonNullCount + nonNullWritten;
                Unsafe.putInt(symbolIdsAddr + 4L * slot, connId);
                cum += QwpVarint.encodedLength(connId);
                Unsafe.putInt(symbolBytesCumAddr + 4L * (slot + 1), cum);
                nonNullWritten++;
            }
        }
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    void appendColumnSymbolKeysBwd(long srcAddr, int n, SymbolTable st, QwpEgressConnSymbolDict dict) {
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureSymbolIdsCapacity(4 * (nonNullCount + n));
        ensureSymbolBytesCumCapacity(4 * (nonNullCount + n + 1));
        int cum = nonNullCount == 0 ? 0 : Unsafe.getInt(symbolBytesCumAddr + 4L * nonNullCount);
        int nonNullWritten = 0;
        long src = srcAddr + ((long) (n - 1) << 2);
        for (int i = 0; i < n; i++, src -= 4) {
            int key = Unsafe.getInt(src);
            if (key == SymbolTable.VALUE_IS_NULL) {
                setNullBit(startRow + i);
                nullCount++;
            } else {
                int connId = lookupOrAddSymbolKey(key, st, dict);
                int slot = nonNullCount + nonNullWritten;
                Unsafe.putInt(symbolIdsAddr + 4L * slot, connId);
                cum += QwpVarint.encodedLength(connId);
                Unsafe.putInt(symbolBytesCumAddr + 4L * (slot + 1), cum);
                nonNullWritten++;
            }
        }
        nonNullCount += nonNullWritten;
        rowCount += n;
    }

    /**
     * Returns true when every non-null key in {@code col[startOffset..startOffset+n)} is valid, in-bounds,
     * and already present in this column's dictionary cache (so bulk append cannot mutate {@code dict} or hit
     * {@code dictBudget}).
     */
    boolean canBulkAppendSymbolKeysCached(ColumnView col, int startOffset, int n, SymbolTable st) {
        if (keyDictionary != st) {
            return false;
        }
        final int layout = col.getLayout();
        if (layout == ColumnView.LAYOUT_ABSENT) {
            return true;
        }
        if (layout != ColumnView.LAYOUT_FIXED) {
            return false;
        }
        final long dataAddr = col.getDataAddress();
        if (dataAddr == 0) {
            return true;
        }
        final long dataSize = col.getDataSize();
        if (col.isConstant()) {
            final long phys = col.mappedRow(startOffset);
            if (phys < 0 || ((phys + 1L) << 2) > dataSize) {
                return false;
            }
            final int key = Unsafe.getInt(dataAddr + (phys << 2));
            return key == SymbolTable.VALUE_IS_NULL || isSymbolKeyCached(key);
        }
        final long idxAddr = col.getIndexAddress();
        if (idxAddr == 0) {
            final int step = col.getIdentityStep();
            if (step != 1 && step != -1) {
                return false;
            }
            final long firstPhys = (long) col.getIdentityStart() + (long) step * startOffset;
            final long lastPhys = firstPhys + (long) step * (n - 1);
            final long minPhys = Math.min(firstPhys, lastPhys);
            final long maxPhys = Math.max(firstPhys, lastPhys);
            if (minPhys < 0 || ((maxPhys + 1L) << 2) > dataSize) {
                return false;
            }
            long ptr = dataAddr + (firstPhys << 2);
            final long stride = (long) step << 2;
            for (int i = 0; i < n; i++, ptr += stride) {
                final int key = Unsafe.getInt(ptr);
                if (key != SymbolTable.VALUE_IS_NULL && !isSymbolKeyCached(key)) {
                    return false;
                }
            }
            return true;
        }
        long idxPtr = idxAddr + ((long) startOffset << 2);
        for (int i = 0; i < n; i++, idxPtr += 4) {
            final int phys = Unsafe.getInt(idxPtr);
            if (phys < 0 || (((long) phys + 1L) << 2) > dataSize) {
                return false;
            }
            final int key = Unsafe.getInt(dataAddr + ((long) phys << 2));
            if (key != SymbolTable.VALUE_IS_NULL && !isSymbolKeyCached(key)) {
                return false;
            }
        }
        return true;
    }

    private boolean isSymbolKeyCached(int key) {
        if ((key & ~(MAX_DIRECT_SYMBOL_KEY - 1)) == 0) {
            final int[] direct = directKeyToConnId;
            return direct != null && key < direct.length && direct[key] != 0;
        }
        return connKeyToConnId.keyIndex(key) < 0;
    }

    /**
     * Bulk-appends up to {@code n} rows of a {@link ColumnView} SYMBOL column, checking {@code dictBudget} only
     * when a cache miss adds a new entry to {@code dict}. Returns the exact number of rows written (stopping right
     * after the first row whose miss crosses {@code dictBudget}, matching per-row semantics), or {@code -1} when
     * the column view layout/stride/bounds require per-row fallback.
     */
    int appendColumnSymbolKeysWithBudget(
            ColumnView col,
            int startOffset,
            int n,
            SymbolTable st,
            QwpEgressConnSymbolDict dict,
            int batchDeltaStart,
            long batchDeltaWireBytesAtStart,
            int dictBudget
    ) {
        final int layout = col.getLayout();
        if (layout == ColumnView.LAYOUT_ABSENT) {
            appendNullColumn(n);
            return n;
        }
        if (layout != ColumnView.LAYOUT_FIXED) {
            return -1;
        }
        final long dataAddr = col.getDataAddress();
        if (dataAddr == 0) {
            appendNullColumn(n);
            return n;
        }
        final long dataSize = col.getDataSize();
        if (col.isConstant()) {
            final long phys = col.mappedRow(startOffset);
            if (phys < 0 || ((phys + 1L) << 2) > dataSize) {
                return -1;
            }
            final int key = Unsafe.getInt(dataAddr + (phys << 2));
            if (key == SymbolTable.VALUE_IS_NULL) {
                appendNullColumn(n);
                return n;
            }
            final int prevSize = dict.size();
            final int connId = lookupOrAddSymbolKey(key, st, dict);
            int writeRows = n;
            if (dict.size() != prevSize && deltaWireBytes(dict, batchDeltaStart, batchDeltaWireBytesAtStart) > dictBudget) {
                writeRows = 1;
            }
            if (nullCount > 0) {
                ensureNullBitmapCapacity(rowCount + writeRows);
            }
            ensureSymbolIdsCapacity(4 * (nonNullCount + writeRows));
            ensureSymbolBytesCumCapacity(4 * (nonNullCount + writeRows + 1));
            int cum = nonNullCount == 0 ? 0 : Unsafe.getInt(symbolBytesCumAddr + 4L * nonNullCount);
            final int encodedLen = QwpVarint.encodedLength(connId);
            for (int i = 0; i < writeRows; i++) {
                int slot = nonNullCount + i;
                Unsafe.putInt(symbolIdsAddr + 4L * slot, connId);
                cum += encodedLen;
                Unsafe.putInt(symbolBytesCumAddr + 4L * (slot + 1), cum);
            }
            nonNullCount += writeRows;
            rowCount += writeRows;
            return writeRows;
        }
        final long idxAddr = col.getIndexAddress();
        if (idxAddr == 0) {
            final int step = col.getIdentityStep();
            if (step != 1 && step != -1) {
                return -1;
            }
            final long firstPhys = (long) col.getIdentityStart() + (long) step * startOffset;
            final long lastPhys = firstPhys + (long) step * (n - 1);
            final long minPhys = Math.min(firstPhys, lastPhys);
            final long maxPhys = Math.max(firstPhys, lastPhys);
            if (minPhys < 0 || ((maxPhys + 1L) << 2) > dataSize) {
                return -1;
            }
        } else {
            long checkPtr = idxAddr + ((long) startOffset << 2);
            for (int i = 0; i < n; i++, checkPtr += 4) {
                final int phys = Unsafe.getInt(checkPtr);
                if (phys < 0 || (((long) phys + 1L) << 2) > dataSize) {
                    return -1;
                }
            }
        }
        int startRow = rowCount;
        ensureNullBitmapCapacity(startRow + n);
        ensureSymbolIdsCapacity(4 * (nonNullCount + n));
        ensureSymbolBytesCumCapacity(4 * (nonNullCount + n + 1));
        int cum = nonNullCount == 0 ? 0 : Unsafe.getInt(symbolBytesCumAddr + 4L * nonNullCount);
        int nonNullWritten = 0;
        if (idxAddr == 0) {
            final int step = col.getIdentityStep();
            long ptr = dataAddr + (((long) col.getIdentityStart() + (long) step * startOffset) << 2);
            final long stride = (long) step << 2;
            for (int i = 0; i < n; i++, ptr += stride) {
                int key = Unsafe.getInt(ptr);
                if (key == SymbolTable.VALUE_IS_NULL) {
                    setNullBit(startRow + i);
                    nullCount++;
                } else {
                    int connId;
                    boolean isMiss = false;
                    if ((key & ~(MAX_DIRECT_SYMBOL_KEY - 1)) == 0 && directKeyToConnId != null && key < directKeyToConnId.length) {
                        int encoded = directKeyToConnId[key];
                        if (encoded != 0) {
                            connId = encoded - 1;
                        } else {
                            int prevSize = dict.size();
                            connId = addDirectSymbolKey(key, st, dict);
                            isMiss = dict.size() != prevSize;
                        }
                    } else {
                        int prevSize = dict.size();
                        connId = lookupOrAddSymbolKey(key, st, dict);
                        isMiss = dict.size() != prevSize;
                    }
                    int slot = nonNullCount + nonNullWritten;
                    Unsafe.putInt(symbolIdsAddr + 4L * slot, connId);
                    cum += QwpVarint.encodedLength(connId);
                    Unsafe.putInt(symbolBytesCumAddr + 4L * (slot + 1), cum);
                    nonNullWritten++;
                    if (isMiss && deltaWireBytes(dict, batchDeltaStart, batchDeltaWireBytesAtStart) > dictBudget) {
                        nonNullCount += nonNullWritten;
                        rowCount += i + 1;
                        return i + 1;
                    }
                }
            }
        } else {
            long idxPtr = idxAddr + ((long) startOffset << 2);
            for (int i = 0; i < n; i++, idxPtr += 4) {
                int key = Unsafe.getInt(dataAddr + ((long) Unsafe.getInt(idxPtr) << 2));
                if (key == SymbolTable.VALUE_IS_NULL) {
                    setNullBit(startRow + i);
                    nullCount++;
                } else {
                    int connId;
                    boolean isMiss = false;
                    if ((key & ~(MAX_DIRECT_SYMBOL_KEY - 1)) == 0 && directKeyToConnId != null && key < directKeyToConnId.length) {
                        int encoded = directKeyToConnId[key];
                        if (encoded != 0) {
                            connId = encoded - 1;
                        } else {
                            int prevSize = dict.size();
                            connId = addDirectSymbolKey(key, st, dict);
                            isMiss = dict.size() != prevSize;
                        }
                    } else {
                        int prevSize = dict.size();
                        connId = lookupOrAddSymbolKey(key, st, dict);
                        isMiss = dict.size() != prevSize;
                    }
                    int slot = nonNullCount + nonNullWritten;
                    Unsafe.putInt(symbolIdsAddr + 4L * slot, connId);
                    cum += QwpVarint.encodedLength(connId);
                    Unsafe.putInt(symbolBytesCumAddr + 4L * (slot + 1), cum);
                    nonNullWritten++;
                    if (isMiss && deltaWireBytes(dict, batchDeltaStart, batchDeltaWireBytesAtStart) > dictBudget) {
                        nonNullCount += nonNullWritten;
                        rowCount += i + 1;
                        return i + 1;
                    }
                }
            }
        }
        nonNullCount += nonNullWritten;
        rowCount += n;
        return n;
    }

    private static int deltaWireBytes(QwpEgressConnSymbolDict dict, int batchDeltaStart, long batchDeltaWireBytesAtStart) {
        int deltaCount = dict.size() - batchDeltaStart;
        long entryBytes = dict.getTotalWireBytes() - batchDeltaWireBytesAtStart;
        return QwpVarint.encodedLength(batchDeltaStart)
                + QwpVarint.encodedLength(deltaCount)
                + (int) entryBytes;
    }

    private void ensureSymbolBytesCumCapacity(int cumNeeded) {
        if (symbolBytesCumCapacity < cumNeeded) {
            int newCap = Math.max(symbolBytesCumCapacity * 2, Math.max(INITIAL_BYTES, cumNeeded));
            symbolBytesCumAddr = Unsafe.realloc(symbolBytesCumAddr, symbolBytesCumCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
            symbolBytesCumCapacity = newCap;
        }
    }

    void appendDecimal128(long lo, long hi) {
        ensureValuesCapacity(valuesPos + 16);
        Unsafe.putLong(valuesAddr + valuesPos, lo);
        Unsafe.putLong(valuesAddr + valuesPos + 8, hi);
        valuesPos += 16;
        markNonNullAndAdvanceRow();
    }

    void appendDecimal256(long ll, long lh, long hl, long hh) {
        ensureValuesCapacity(valuesPos + 32);
        Unsafe.putLong(valuesAddr + valuesPos, ll);
        Unsafe.putLong(valuesAddr + valuesPos + 8, lh);
        Unsafe.putLong(valuesAddr + valuesPos + 16, hl);
        Unsafe.putLong(valuesAddr + valuesPos + 24, hh);
        valuesPos += 32;
        markNonNullAndAdvanceRow();
    }

    void appendDouble(double v) {
        ensureValuesCapacity(valuesPos + 8);
        Unsafe.putDouble(valuesAddr + valuesPos, v);
        valuesPos += 8;
        markNonNullAndAdvanceRow();
    }

    void appendDoubleOrNull(double v) {
        if (Double.isNaN(v)) {
            appendNull();
        } else {
            appendDouble(v);
        }
    }

    void appendFloat(float v) {
        ensureValuesCapacity(valuesPos + 4);
        Unsafe.putFloat(valuesAddr + valuesPos, v);
        valuesPos += 4;
        markNonNullAndAdvanceRow();
    }

    void appendFloatOrNull(float v) {
        if (Float.isNaN(v)) {
            appendNull();
        } else {
            appendFloat(v);
        }
    }

    /**
     * GEOHASH: write {@code bytesPerValue} bytes from {@code bits}, LSB-first.
     */
    void appendGeohash(long bits, int bytesPerValue) {
        ensureValuesCapacity(valuesPos + bytesPerValue);
        for (int b = 0; b < bytesPerValue; b++) {
            Unsafe.putByte(valuesAddr + valuesPos + b, (byte) (bits >>> (b * 8)));
        }
        valuesPos += bytesPerValue;
        markNonNullAndAdvanceRow();
    }

    void appendIPv4OrNull(int v) {
        // QuestDB stores IPv4 NULL as the bit pattern 0 (Numbers.IPv4_NULL). The wire
        // format cannot represent the literal address 0.0.0.0 as non-null - QuestDB-level
        // limitation inherited by the wire format.
        if (v == Numbers.IPv4_NULL) {
            appendNull();
        } else {
            appendInt(v);
        }
    }

    void appendInt(int v) {
        ensureValuesCapacity(valuesPos + 4);
        Unsafe.putInt(valuesAddr + valuesPos, v);
        valuesPos += 4;
        markNonNullAndAdvanceRow();
    }

    void appendIntOrNull(int v) {
        if (v == Numbers.INT_NULL) {
            appendNull();
        } else {
            appendInt(v);
        }
    }

    void appendLong(long v) {
        ensureValuesCapacity(valuesPos + 8);
        Unsafe.putLong(valuesAddr + valuesPos, v);
        valuesPos += 8;
        markNonNullAndAdvanceRow();
    }

    void appendLong256(long l0, long l1, long l2, long l3) {
        ensureValuesCapacity(valuesPos + 32);
        Unsafe.putLong(valuesAddr + valuesPos, l0);
        Unsafe.putLong(valuesAddr + valuesPos + 8, l1);
        Unsafe.putLong(valuesAddr + valuesPos + 16, l2);
        Unsafe.putLong(valuesAddr + valuesPos + 24, l3);
        valuesPos += 32;
        markNonNullAndAdvanceRow();
    }

    void appendLongOrNull(long v) {
        if (v == Numbers.LONG_NULL) {
            appendNull();
        } else {
            appendLong(v);
        }
    }

    void appendNull() {
        ensureNullBitmapCapacity(rowCount);
        // The bitmap is zeroed at beginBatch and at every grow, so we can OR in unconditionally.
        long byteAddr = nullBitmapAddr + (rowCount >>> 3);
        byte cur = Unsafe.getByte(byteAddr);
        Unsafe.putByte(byteAddr, (byte) (cur | (1 << (rowCount & 7))));
        nullCount++;
        rowCount++;
    }

    /**
     * Bulk equivalent of {@code n} consecutive {@link #appendNull()} calls.
     * Sets bits {@code [rowCount, rowCount + n)} in the null bitmap using one
     * partial-byte OR at each end and a single {@code setMemory(0xFF)} for the
     * full bytes in between, replacing the per-row read-modify-write loop. The
     * bitmap is zeroed at {@link #beginBatch} and at every grow, so OR is safe
     * against any state in the partial bytes.
     */
    void appendNullColumn(int n) {
        if (n <= 0) {
            return;
        }
        int start = rowCount;
        int lastBit = start + n - 1;
        ensureNullBitmapCapacity(lastBit);
        int firstByte = start >>> 3;
        int lastByte = lastBit >>> 3;
        int firstBitInFirstByte = start & 7;
        int lastBitInLastByte = lastBit & 7;
        if (firstByte == lastByte) {
            // All n bits (n <= 8) sit in a single byte at offset firstBitInFirstByte.
            int mask = ((1 << n) - 1) << firstBitInFirstByte;
            long addr = nullBitmapAddr + firstByte;
            byte cur = Unsafe.getByte(addr);
            Unsafe.putByte(addr, (byte) (cur | mask));
        } else {
            // First (possibly partial) byte: bits [firstBitInFirstByte, 8).
            int firstMask = (0xFF << firstBitInFirstByte) & 0xFF;
            long firstAddr = nullBitmapAddr + firstByte;
            byte firstCur = Unsafe.getByte(firstAddr);
            Unsafe.putByte(firstAddr, (byte) (firstCur | firstMask));
            // Middle bytes [firstByte + 1, lastByte) are entirely owned by this
            // column-top (rows haven't been written yet) and were left zero by
            // the most recent grow / beginBatch, so memset is correct.
            int middleStart = firstByte + 1;
            int middleLen = lastByte - middleStart;
            if (middleLen > 0) {
                Unsafe.setMemory(nullBitmapAddr + middleStart, middleLen, (byte) 0xFF);
            }
            // Last (possibly partial) byte: bits [0, lastBitInLastByte + 1).
            int lastMask = (1 << (lastBitInLastByte + 1)) - 1;
            long lastAddr = nullBitmapAddr + lastByte;
            byte lastCur = Unsafe.getByte(lastAddr);
            Unsafe.putByte(lastAddr, (byte) (lastCur | lastMask));
        }
        nullCount += n;
        rowCount += n;
    }

    void appendShort(short v) {
        ensureValuesCapacity(valuesPos + 2);
        Unsafe.putShort(valuesAddr + valuesPos, v);
        valuesPos += 2;
        markNonNullAndAdvanceRow();
    }

    /**
     * STRING: UTF-8 encode the {@link CharSequence} into the string heap, record the
     * end offset. Pre-sizes for the worst case (4 bytes/char) so the inner loop can't
     * trigger a realloc mid-write.
     */
    void appendString(CharSequence cs) {
        int charLen = cs.length();
        // Worst-case: 4 bytes per code point pair (one surrogate pair = 2 chars = 4 bytes).
        // For BMP-only it's 3 bytes/char; allocate the conservative bound once.
        ensureStringHeapCapacity(stringHeapPos + 4 * charLen);
        stringHeapPos = encodeUtf8(cs, stringHeapAddr, stringHeapPos);
        recordStringOffset();
        markNonNullAndAdvanceRow();
    }

    /**
     * SYMBOL: writes a connection-scoped dict id for this non-null row. Caller (the
     * batch buffer) has already resolved the id via the per-column native-key-to-
     * connId map and the shared connection dict; this method just stores it.
     */
    void appendSymbolConnId(int connId) {
        ensureSymbolIdsCapacity(symbolIdsCapacity == 0 ? INITIAL_BYTES : 4 * (nonNullCount + 1));
        Unsafe.putInt(symbolIdsAddr + 4L * nonNullCount, connId);
        recordSymbolBytes(connId);
        markNonNullAndAdvanceRow();
    }

    void appendUuid(long lo, long hi) {
        ensureValuesCapacity(valuesPos + 16);
        Unsafe.putLong(valuesAddr + valuesPos, lo);
        Unsafe.putLong(valuesAddr + valuesPos + 8, hi);
        valuesPos += 16;
        markNonNullAndAdvanceRow();
    }

    /**
     * VARCHAR: copy raw UTF-8 bytes from {@code Utf8Sequence} into the string heap.
     * For direct-backed sequences we issue a single {@code Unsafe.copyMemory} over the
     * bytes; on-heap sequences fall through to {@code Utf8Sequence.writeTo}, which
     * already does 8-byte chunked writes via {@code longAt} rather than per-byte loads.
     */
    void appendVarchar(Utf8Sequence us) {
        int n = us.size();
        ensureStringHeapCapacity(stringHeapPos + n);
        long dst = stringHeapAddr + stringHeapPos;
        long src = us.ptr();
        if (src >= 0) {
            Vect.memcpy(dst, src, n);
        } else {
            us.writeTo(dst, 0, n);
        }
        stringHeapPos += n;
        recordStringOffset();
        markNonNullAndAdvanceRow();
    }

    void beginBatch(QwpEgressColumnDef def) {
        this.def = def;
        // Capture this column's footprint from the batch that just finished
        // before the positions reset, so peak* tracks the largest batch seen
        // since the last query boundary. Does nothing on the first batch of
        // a query (all positions are already 0).
        updatePeakUsage();
        this.rowCount = 0;
        this.nonNullCount = 0;
        this.nullCount = 0;
        this.valuesPos = 0;
        this.stringHeapPos = 0;
        this.arrayHeapPos = 0;
        // Invalidate the Gorilla cache: a different batch with the same
        // (nonNullsBefore, sliceNonNull, nonNullCount) would otherwise hit a
        // stale entry from the previous batch's values.
        cachedGorillaNonNullCount = -1;
        // Note: connKeyToConnId persists across batches within a single query --
        // resetting it here would force every batch to re-ship every symbol value
        // through the delta section. Only {@link #resetForNewQuery} clears it.
        // Zero the null bitmap so appendNull() can OR in bits without per-byte init.
        // This costs nullBitmapCapacity bytes per batch (e.g. 512 B for 4096 rows). Cheap.
        if (nullBitmapAddr != 0 && nullBitmapCapacity > 0) {
            Unsafe.setMemory(nullBitmapAddr, nullBitmapCapacity, (byte) 0);
        }
    }

    /**
     * Binds the dictionary of the keys this column appends: the keys of another dictionary mean other values.
     */
    void bindKeyDictionary(SymbolTable dictionary) {
        if (keyDictionary != dictionary) {
            clearConnKeyMap();
            keyDictionary = dictionary;
        }
    }

    void clearConnKeyMap() {
        connKeyToConnId.clear();
        if (directKeyToConnId != null && directKeyHighWater > 0) {
            Arrays.fill(directKeyToConnId, 0, directKeyHighWater, 0);
            directKeyHighWater = 0;
        }
        cachedSymbolKeyCount = 0;
        keyDictionary = null;
    }

    void ensureArrayHeapCapacity(int required) {
        if (arrayHeapCapacity >= required) return;
        int newCap = Math.max(arrayHeapCapacity * 2, Math.max(INITIAL_BYTES, required));
        arrayHeapAddr = Unsafe.realloc(arrayHeapAddr, arrayHeapCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
        arrayHeapCapacity = newCap;
    }

    void markNonNullAndAdvanceRow() {
        nonNullCount++;
        rowCount++;
    }

    /**
     * ARRAY: record the end-offset of the array bytes just written. Mirror of
     * {@link #recordStringOffset}, sharing the slot-{@code nonNullCount + 1}
     * convention with the implicit zero at slot 0.
     */
    void recordArrayOffset() {
        int slotIdx = nonNullCount + 1;
        int needed = 4 * (slotIdx + 1);
        if (arrayOffsetsCapacity < needed) {
            int newCap = Math.max(arrayOffsetsCapacity * 2, Math.max(INITIAL_BYTES, needed));
            arrayOffsetsAddr = Unsafe.realloc(arrayOffsetsAddr, arrayOffsetsCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
            arrayOffsetsCapacity = newCap;
        }
        Unsafe.putInt(arrayOffsetsAddr + 4L * slotIdx, arrayHeapPos);
    }

    void recordSymbolBytes(int connId) {
        int slotIdx = nonNullCount + 1;
        int needed = 4 * (slotIdx + 1);
        if (symbolBytesCumCapacity < needed) {
            int newCap = Math.max(symbolBytesCumCapacity * 2, Math.max(INITIAL_BYTES, needed));
            symbolBytesCumAddr = Unsafe.realloc(symbolBytesCumAddr, symbolBytesCumCapacity, newCap, MemoryTag.NATIVE_HTTP_CONN);
            symbolBytesCumCapacity = newCap;
        }
        int prevCum = nonNullCount == 0 ? 0
                : Unsafe.getInt(symbolBytesCumAddr + 4L * nonNullCount);
        Unsafe.putInt(symbolBytesCumAddr + 4L * slotIdx, prevCum + QwpVarint.encodedLength(connId));
    }

    /**
     * Clears the native-key -> connId map so native keys from a new query (which
     * may live in a different symbol-table space) don't reuse stale mappings,
     * and trims any native buffer whose capacity has outgrown this column's
     * actual use by more than {@link #SHRINK_TRIGGER_FACTOR}x. Called once per
     * query start by {@link QwpResultBatchBuffer#resetForNewQuery}.
     * <p>
     * Without the shrink pass, a single wide batch on a long-lived connection
     * would permanently retain its peak-sized scratch until the connection
     * drops -- a DoS surface for slow clients or bursty workloads.
     */
    void resetForNewQuery() {
        clearConnKeyMap();
        // Roll the final batch of the previous query into the peak counters
        // before we use them to decide whether to shrink.
        updatePeakUsage();
        // Trim each oversized buffer down to SHRINK_TARGET_FACTOR * peak. Manual
        // per-buffer sequence rather than a helper-plus-setter so we don't
        // allocate a capturing lambda on the shrink path (resetForNewQuery fires
        // on every query boundary).
        int target;
        if (valuesCapacity > 0 && (peakValuesBytes == 0
                || valuesCapacity >= (long) peakValuesBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakValuesBytes);
            if (target < valuesCapacity) {
                valuesAddr = Unsafe.realloc(valuesAddr, valuesCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                valuesCapacity = target;
            }
        }
        if (nullBitmapCapacity > 0 && (peakNullBitmapBytes == 0
                || nullBitmapCapacity >= (long) peakNullBitmapBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakNullBitmapBytes);
            if (target < nullBitmapCapacity) {
                nullBitmapAddr = Unsafe.realloc(nullBitmapAddr, nullBitmapCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                nullBitmapCapacity = target;
            }
        }
        if (stringHeapCapacity > 0 && (peakStringHeapBytes == 0
                || stringHeapCapacity >= (long) peakStringHeapBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakStringHeapBytes);
            if (target < stringHeapCapacity) {
                stringHeapAddr = Unsafe.realloc(stringHeapAddr, stringHeapCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                stringHeapCapacity = target;
            }
        }
        if (stringOffsetsCapacity > 0 && (peakStringOffsetsBytes == 0
                || stringOffsetsCapacity >= (long) peakStringOffsetsBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakStringOffsetsBytes);
            if (target < stringOffsetsCapacity) {
                stringOffsetsAddr = Unsafe.realloc(stringOffsetsAddr, stringOffsetsCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                stringOffsetsCapacity = target;
            }
        }
        if (symbolIdsCapacity > 0 && (peakSymbolIdsBytes == 0
                || symbolIdsCapacity >= (long) peakSymbolIdsBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakSymbolIdsBytes);
            if (target < symbolIdsCapacity) {
                symbolIdsAddr = Unsafe.realloc(symbolIdsAddr, symbolIdsCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                symbolIdsCapacity = target;
            }
        }
        if (arrayHeapCapacity > 0 && (peakArrayHeapBytes == 0
                || arrayHeapCapacity >= (long) peakArrayHeapBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakArrayHeapBytes);
            if (target < arrayHeapCapacity) {
                arrayHeapAddr = Unsafe.realloc(arrayHeapAddr, arrayHeapCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                arrayHeapCapacity = target;
            }
        }
        if (arrayOffsetsCapacity > 0 && (peakArrayOffsetsBytes == 0
                || arrayOffsetsCapacity >= (long) peakArrayOffsetsBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakArrayOffsetsBytes);
            if (target < arrayOffsetsCapacity) {
                arrayOffsetsAddr = Unsafe.realloc(arrayOffsetsAddr, arrayOffsetsCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                arrayOffsetsCapacity = target;
            }
        }
        if (symbolBytesCumCapacity > 0 && (peakSymbolBytesCumBytes == 0
                || symbolBytesCumCapacity >= (long) peakSymbolBytesCumBytes * SHRINK_TRIGGER_FACTOR)) {
            target = shrinkTarget(peakSymbolBytesCumBytes);
            if (target < symbolBytesCumCapacity) {
                symbolBytesCumAddr = Unsafe.realloc(symbolBytesCumAddr, symbolBytesCumCapacity, target, MemoryTag.NATIVE_HTTP_CONN);
                symbolBytesCumCapacity = target;
            }
        }
        peakValuesBytes = 0;
        peakNullBitmapBytes = 0;
        peakStringHeapBytes = 0;
        peakStringOffsetsBytes = 0;
        peakSymbolIdsBytes = 0;
        peakSymbolBytesCumBytes = 0;
        peakArrayHeapBytes = 0;
        peakArrayOffsetsBytes = 0;
    }

    /**
     * Zeroes the in-batch position counters in place so the next batch reuses
     * the existing native heap allocations from byte 0. Pre-query state shaped
     * by {@link #beginBatch} (def, capacities, connKeyToConnId map) is left
     * intact -- this is intentionally cheaper than {@link #beginBatch} so the
     * happy-path batching loop pays a constant per-iteration cost identical to
     * today's per-batch reset.
     */
    void resetPositions() {
        rowCount = 0;
        nonNullCount = 0;
        nullCount = 0;
        valuesPos = 0;
        stringHeapPos = 0;
        arrayHeapPos = 0;
        cachedGorillaNonNullCount = -1;
        // Re-zero the null bitmap so appendNull's OR-in semantics still work.
        // Matches the bitmap-zero step in beginBatch.
        if (nullBitmapAddr != 0 && nullBitmapCapacity > 0) {
            Unsafe.setMemory(nullBitmapAddr, nullBitmapCapacity, (byte) 0);
        }
    }
}
