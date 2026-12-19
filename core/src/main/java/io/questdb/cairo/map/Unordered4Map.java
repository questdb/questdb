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

package io.questdb.cairo.map;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Hash;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.bytes.Bytes;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntToLongFunction;
import java.util.function.ObjIntConsumer;

import static io.questdb.std.Numbers.MAX_SAFE_INT_POW_2;

/**
 * Unordered4Map is a general purpose off-heap hash table with 4 byte keys (INT, IPv4, SYMBOL) used
 * to store intermediate data of group by, sample by queries. It provides {@link MapKey} and
 * {@link MapValue}, as well as {@link RecordCursor} interfaces for data access and modification.
 * The preferred way to create an Unordered4Map is {@link MapFactory}.
 * <p>
 * Map iteration provided by {@link RecordCursor} does not preserve the key insertion order, hence
 * the unordered map name.
 * <strong>Important!</strong>
 * Key and value structures must match the ones provided via lists of columns ({@link ColumnTypes})
 * to the map constructor. Later put* calls made on {@link MapKey} and {@link MapValue} must match
 * the declared column types to guarantee memory access safety.
 * <p>
 * Keys must be fixed-size and up to 4 bytes total. Only insertions and updates operations are
 * supported meaning that a key can't be removed from the map once it was inserted.
 * <p>
 * The hash table is organized into the following parts:
 * <ul>
 * <li>1. Off-heap memory for writing new keys</li>
 * <li>2. Off-heap memory for zero key and value</li>
 * <li>3. Off-heap memory for key-value pairs, i.e. the hash table with open addressing</li>
 * </ul>
 * The hash table uses linear probing.
 * <p>
 * Key-value pairs stored in the hash table may have the following layout:
 * <pre>
 * |   Key columns 0..K  | Optional padding | Value columns 0..V |
 * +---------------------+------------------+--------------------+
 * |    up to 4 bytes    |        -         |         -          |
 * +---------------------+------------------+--------------------+
 * </pre>
 */
public class Unordered4Map implements Map, Reopenable {
    static final long KEY_SIZE = Integer.BYTES;
    private static final int COUNT_RESIZE_PARTS = 16;
    private static final int MIN_KEY_CAPACITY = 16;
    private static final int MIN_PARALLEL_COUNT_CAPACITY = 1 << 16;

    private final Unordered4MapCursor cursor;
    private final long entrySize;
    private final Key key;
    private final double loadFactor;
    private final int maxResizes;
    private final int memoryTag;
    private final Unordered4MapRecord record;
    private final FlyweightPackedMapValue value;
    private final FlyweightPackedMapValue value2;
    private final FlyweightPackedMapValue value3;
    private final long valueSize;
    private long batchEmptyValueStart;
    private @Nullable CountResizeTasks countResizeTasks;
    private int free;
    private boolean hasZero;
    private int initialKeyCapacity;
    private int keyCapacity;
    private long mask;
    private long memLimit; // Hash table memory limit pointer.
    private long memStart; // Hash table memory start pointer.
    // Per-query native memory tracker bound by the owning factory at cursor start.
    // Null when no per-query limit applies; all Unsafe.{malloc,realloc,free} calls
    // degrade to the global-only overloads in that case.
    @Nullable
    private MemoryTracker memoryTracker;
    private int nResizes;
    private int size = 0;
    private long zeroMemStart; // Zero key-value pair memory start pointer.

    public Unordered4Map(
            int keyType,
            @Transient @Nullable ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes
    ) {
        this(keyType, valueTypes, keyCapacity, loadFactor, maxResizes, MemoryTag.NATIVE_UNORDERED_MAP, true);
    }

    public Unordered4Map(
            int keyType,
            @Transient @Nullable ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes,
            boolean openOnInit
    ) {
        this(keyType, valueTypes, keyCapacity, loadFactor, maxResizes, MemoryTag.NATIVE_UNORDERED_MAP, openOnInit);
    }

    Unordered4Map(
            int keyType,
            @Nullable @Transient ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes,
            int memoryTag,
            boolean openOnInit
    ) {
        assert loadFactor > 0 && loadFactor < 1d;

        try {
            this.memoryTag = memoryTag;
            this.loadFactor = loadFactor;
            this.initialKeyCapacity = Math.max(Numbers.ceilPow2((int) (keyCapacity / loadFactor)), MIN_KEY_CAPACITY);
            this.maxResizes = maxResizes;
            nResizes = 0;

            if (!isSupportedKeyType(keyType)) {
                throw CairoException.nonCritical().put("unexpected key type: ").put(keyType);
            }

            long valueOffset = 0;
            long[] valueOffsets = null;
            long valueSize = 0;
            if (valueTypes != null) {
                int valueColumnCount = valueTypes.getColumnCount();
                valueOffsets = new long[valueColumnCount];

                for (int i = 0; i < valueColumnCount; i++) {
                    valueOffsets[i] = valueOffset;
                    final int columnType = valueTypes.getColumnType(i);
                    final int size = ColumnType.sizeOf(columnType);
                    if (size <= 0) {
                        throw CairoException.nonCritical().put("value type is not supported: ").put(ColumnType.nameOf(columnType));
                    }
                    valueOffset += size;
                    valueSize += size;
                }
            }
            this.valueSize = valueSize;

            this.entrySize = Bytes.align4b(KEY_SIZE + valueSize);
            // Validate against initialKeyCapacity so both eager and lazy modes catch the
            // overflow up front, before any cursor opens.
            validateBatchAddressable(entrySize * (this.initialKeyCapacity + 1));

            if (openOnInit) {
                this.keyCapacity = this.initialKeyCapacity;
                mask = this.keyCapacity - 1;
                free = (int) (this.keyCapacity * loadFactor);
                // Allocate one extra slot at the end for the zero key entry.
                final long sizeBytes = entrySize * (this.keyCapacity + 1);
                memStart = Unsafe.malloc(sizeBytes, memoryTag, memoryTracker);
                Vect.memset(memStart, sizeBytes, 0);
                memLimit = memStart + entrySize * this.keyCapacity;
                zeroMemStart = memLimit; // zero key lives right after the hash table
            }
            // else: memStart / memLimit / zeroMemStart stay 0, keyCapacity stays 0;
            // first reopen() allocates initial backing under whatever MemoryTracker
            // is bound at that time.

            value = new FlyweightPackedMapValue(valueSize, valueOffsets);
            value2 = new FlyweightPackedMapValue(valueSize, valueOffsets);
            value3 = new FlyweightPackedMapValue(valueSize, valueOffsets);

            record = new Unordered4MapRecord(valueSize, valueOffsets, value, valueTypes);
            cursor = new Unordered4MapCursor(record, this);
            key = new Key();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public static boolean isSupportedKeyType(int columnType) {
        return columnType == ColumnType.INT || columnType == ColumnType.IPv4 || columnType == ColumnType.SYMBOL;
    }

    @Override
    public void clear() {
        free = (int) (keyCapacity * loadFactor);
        size = 0;
        nResizes = 0;
        hasZero = false;
        if (memStart != 0) {
            Vect.memset(memStart, memLimit - memStart + entrySize, 0);
        }
    }

    @Override
    public void close() {
        countResizeTasks = null;
        if (memStart != 0) {
            memLimit = memStart = Unsafe.free(memStart, memLimit - memStart + entrySize, memoryTag, memoryTracker);
            zeroMemStart = 0;
            free = 0;
            size = 0;
            hasZero = false;
        }
        if (batchEmptyValueStart != 0) {
            batchEmptyValueStart = Unsafe.free(batchEmptyValueStart, valueSize, memoryTag, memoryTracker);
        }
    }

    @Override
    public MapRecordCursor getCursor() {
        if (hasZero) {
            return cursor.init(memStart, memLimit, zeroMemStart, size + 1);
        }
        return cursor.init(memStart, memLimit, 0, size);
    }

    // The slots, with one more for the zero key, see MapMemory.
    long allocatedBytes() {
        return memStart != 0 ? memLimit - memStart + entrySize : 0;
    }

    @Override
    public int getKeyCapacity() {
        return keyCapacity;
    }

    @Override
    public MapRecord getRecord() {
        return record;
    }

    @Override
    public void initCursor(MapRecordCursor cursor) {
        Unordered4MapCursor c = (Unordered4MapCursor) cursor;
        if (hasZero) {
            c.init(memStart, memLimit, zeroMemStart, size + 1);
        } else {
            c.init(memStart, memLimit, 0, size);
        }
    }

    @Override
    public boolean isOpen() {
        return memStart != 0;
    }

    @Override
    public void merge(Map srcMap, MapValueMergeFunction mergeFunc) {
        assert this != srcMap;
        long srcSize = srcMap.size();
        if (srcSize == 0) {
            return;
        }
        Unordered4Map src4Map = (Unordered4Map) srcMap;

        // First, we handle zero key.
        if (src4Map.hasZero) {
            if (hasZero) {
                mergeFunc.merge(
                        valueAt(zeroMemStart),
                        src4Map.valueAt(src4Map.zeroMemStart)
                );
            } else {
                Unsafe.copyMemory(src4Map.zeroMemStart, zeroMemStart, entrySize);
                hasZero = true;
            }
            // Check if zero was the only element in the source map.
            if (srcSize == 1) {
                return;
            }
        }

        // Then we handle all non-zero keys.
        final long blockSlots = Map.mergeBlockSlots(src4Map.keyCapacity, srcSize, keyCapacity, loadFactor);
        final long blockCount = src4Map.keyCapacity / blockSlots;
        final long blockSize = blockSlots * entrySize;
        for (long block = 0; block < blockCount; block++) {
            final long blockStart = src4Map.memStart + Map.mergeBlock(block, blockCount) * blockSize;
            OUTER:
            for (long srcAddr = blockStart, blockLimit = blockStart + blockSize; srcAddr < blockLimit; srcAddr += entrySize) {
                int key = Unsafe.getInt(srcAddr);
                if (key == 0) {
                    continue;
                }

                long destAddr = getStartAddress(Hash.hashInt64(key) & mask);
                for (; ; ) {
                    int k = Unsafe.getInt(destAddr);
                    if (k == 0) {
                        break;
                    } else if (k == key) {
                        // Match found, merge values.
                        mergeFunc.merge(
                                valueAt(destAddr),
                                src4Map.valueAt(srcAddr)
                        );
                        continue OUTER;
                    }
                    destAddr = getNextAddress(destAddr);
                }

                Unsafe.copyMemory(srcAddr, destAddr, entrySize);
                size++;
                if (--free == 0) {
                    try {
                        rehash();
                    } catch (CairoException e) {
                        free = 1;
                        throw e;
                    }
                }
            }
        }
    }

    /**
     * Adds contributions to the first LONG in existing entries. Disjoint physical parts can be updated
     * independently once the owner has finished registering keys.
     */
    public void addLongValues(int part, int parts, IntToLongFunction contributions, SqlExecutionCircuitBreaker breaker) {
        assert valueSize == Long.BYTES && part >= 0 && part < parts;
        final long start = (long) keyCapacity * part / parts;
        final long end = (long) keyCapacity * (part + 1) / parts;
        for (long slot = start, address = getStartAddress(start); slot < end; slot++, address += entrySize) {
            if ((slot & 255) == 0) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final int key = Unsafe.getInt(address);
            if (key != 0) {
                final long count = contributions.applyAsLong(key);
                Unsafe.putLong(address + KEY_SIZE, Unsafe.getLong(address + KEY_SIZE) + count);
            }
        }
        if (part + 1 == parts && hasZero) {
            Unsafe.putLong(zeroMemStart + KEY_SIZE, Unsafe.getLong(zeroMemStart + KEY_SIZE) + contributions.applyAsLong(0));
        }
    }

    /**
     * Registers raw keys in scan order in a directory with a single LONG count per key. The gather initializes new
     * counts to zero. Earlier counts retain their full value across growth.
     */
    public boolean tryRegisterIntCountKeys(long data, long indexes, int rows) {
        if (valueSize != Long.BYTES || batchEmptyValueStart != 0) {
            return false;
        }
        int row = 0;
        if (free > rows && rows >= 64) {
            row = rows & ~1;
            registerCountPairs(data, indexes, row);
        }
        for (; row < rows; row++) {
            final long physical = indexes == 0 ? row : Unsafe.getInt(indexes + (long) row * Integer.BYTES);
            final int key = Unsafe.getInt(data + physical * Integer.BYTES);
            if (key == 0) {
                hasZero = true;
                continue;
            }
            long addr = getStartAddress(Hash.hashInt64(key) & mask);
            int existing;
            while ((existing = Unsafe.getInt(addr)) != 0 && existing != key) {
                addr = getNextAddress(addr);
            }
            if (existing == 0) {
                Unsafe.putInt(addr, key);
                if (--free == 0) {
                    try {
                        rehash((long) keyCapacity << 1, true);
                    } catch (Throwable e) {
                        Unsafe.putInt(addr, 0);
                        free = 1;
                        throw e;
                    }
                }
                size++;
            }
        }
        return true;
    }

    /** Reads the first value address, or zero if absent. The map must stay unchanged while the caller reads it. */
    public long findValueAddress(int rawKey) {
        if (rawKey == 0) {
            return hasZero ? zeroMemStart + KEY_SIZE : 0;
        }
        long address = getStartAddress(Hash.hashInt64(rawKey) & mask);
        while (true) {
            final int key = Unsafe.getInt(address);
            if (key == 0) {
                return 0;
            }
            if (key == rawKey) {
                return address + KEY_SIZE;
            }
            address = getNextAddress(address);
        }
    }

    /** Increments the single LONG count of each raw INT key when the current table fits the whole batch. */
    public boolean tryCountIntBatch(long columnAddress, long rowIndexes, int rowCount) {
        assert valueSize == Long.BYTES;
        if (free <= rowCount) {
            return false;
        }
        probeBatchUnsafe(columnAddress, 0, rowCount, 0, rowIndexes, true);
        return true;
    }

    /** Probes only when the current table can accept the entire batch without changing its layout. */
    public long tryProbeIntBatch(long columnAddress, long rowIndexes, int rowCount, long output) {
        return free > rowCount ? probeBatchUnsafe(columnAddress, 0, rowCount, output, rowIndexes, false) : 0;
    }

    public void setCountResizeTasks(@Nullable CountResizeTasks tasks) {
        countResizeTasks = tasks;
    }

    @Override
    public MapRecordCursor newCursor() {
        Unordered4MapCursor c = new Unordered4MapCursor(record.clone(), this);
        if (hasZero) {
            return c.init(memStart, memLimit, zeroMemStart, size + 1);
        }
        return c.init(memStart, memLimit, 0, size);
    }

    @Override
    public long probeBatch(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        // Caller must have pre-reserved at least (batchEnd - batchStart) free slots via
        // reserveCapacity(), so the hot loop skips the per-insert rehash check — a mid-batch
        // rehash would invalidate offsets already packed into batchAddr.
        assert free > batchEnd - batchStart;

        final int directColumnIndex = mapSink.getDirectColumnIndex();
        if (directColumnIndex >= 0) {
            // Zero page address means a column top; fall through to the sink-based path.
            final long columnAddr = record.getPageAddress(directColumnIndex);
            if (columnAddr != 0) {
                return probeBatchUnsafe(columnAddr, batchStart, batchEnd, batchAddr, 0, false);
            }
        }

        for (long r = batchStart; r < batchEnd; r++) {
            record.setRowIndex(r);
            mapSink.copy(record, key);
            final int k = key.key;

            long startAddress;
            boolean isNew;
            if (k != 0) {
                long hashCode = Hash.hashInt64(k);
                startAddress = getStartAddress(hashCode & mask);
                for (; ; ) {
                    int existing = Unsafe.getInt(startAddress);
                    if (existing == 0) {
                        Unsafe.putInt(startAddress, k);
                        free--;
                        size++;
                        if (batchEmptyValueStart != 0) {
                            Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                        }
                        isNew = true;
                        break;
                    } else if (existing == k) {
                        isNew = false;
                        break;
                    }
                    startAddress = getNextAddress(startAddress);
                }
            } else {
                // Zero key — stored in the dedicated slot at the end of the buffer.
                startAddress = zeroMemStart;
                isNew = !hasZero;
                if (isNew) {
                    hasZero = true;
                    if (batchEmptyValueStart != 0) {
                        Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                    }
                }
            }

            long encoded = Map.encodeBatchEntry(r, startAddress + KEY_SIZE - memStart, isNew);
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return memStart;
    }

    @Override
    public long probeBatchFiltered(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        assert free > batchEnd - batchStart;

        final int directColumnIndex = mapSink.getDirectColumnIndex();
        if (directColumnIndex >= 0) {
            // Zero page address means a column top; fall through to the sink-based path.
            final long columnAddr = record.getPageAddress(directColumnIndex);
            if (columnAddr != 0) {
                return probeBatchFilteredUnsafe(columnAddr, rowIdsAddr, batchStart, batchEnd, batchAddr);
            }
        }

        for (long p = batchStart; p < batchEnd; p++) {
            final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
            record.setRowIndex(r);
            mapSink.copy(record, key);
            final int k = key.key;

            long startAddress;
            boolean isNew;
            if (k != 0) {
                long hashCode = Hash.hashInt64(k);
                startAddress = getStartAddress(hashCode & mask);
                for (; ; ) {
                    int existing = Unsafe.getInt(startAddress);
                    if (existing == 0) {
                        Unsafe.putInt(startAddress, k);
                        free--;
                        size++;
                        if (batchEmptyValueStart != 0) {
                            Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                        }
                        isNew = true;
                        break;
                    } else if (existing == k) {
                        isNew = false;
                        break;
                    }
                    startAddress = getNextAddress(startAddress);
                }
            } else {
                startAddress = zeroMemStart;
                isNew = !hasZero;
                if (isNew) {
                    hasZero = true;
                    if (batchEmptyValueStart != 0) {
                        Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                    }
                }
            }

            long encoded = Map.encodeBatchEntry(r, startAddress + KEY_SIZE - memStart, isNew);
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return memStart;
    }

    @Override
    public void reopen(int keyCapacity, long heapSize) {
        if (memStart == 0) {
            keyCapacity = (int) (keyCapacity / loadFactor);
            initialKeyCapacity = Math.max(Numbers.ceilPow2(keyCapacity), MIN_KEY_CAPACITY);
            restoreInitialCapacity();
        }
    }

    public void reopen() {
        if (memStart == 0) {
            // handles both mem and offsets
            restoreInitialCapacity();
        }
    }

    @Override
    public void reserveCapacity(long additionalKeys) {
        // +1: guarantee free > additionalKeys on return so that asNew's --free == 0
        // rehash never fires on the last insertion within a probeBatch.
        if (free <= additionalKeys) {
            long required = keyCapacity + (long) Math.ceil((additionalKeys - free + 1) / loadFactor);
            rehash(Numbers.ceilPow2(required));
        }
    }

    @Override
    public void restoreInitialCapacity() {
        if (memStart == 0 || keyCapacity != initialKeyCapacity) {
            // Allocate one extra slot at the end for the zero key entry.
            final long sizeBytes = entrySize * (initialKeyCapacity + 1);
            long newMemStart;
            if (memStart == 0) {
                newMemStart = Unsafe.malloc(sizeBytes, memoryTag, memoryTracker);
            } else {
                newMemStart = Unsafe.realloc(memStart, memLimit - memStart + entrySize, sizeBytes, memoryTag, memoryTracker);
            }
            memStart = newMemStart;
            memLimit = memStart + entrySize * initialKeyCapacity;
            zeroMemStart = memLimit;
            keyCapacity = initialKeyCapacity;
            mask = keyCapacity - 1;
        } else if (zeroMemStart == 0) {
            zeroMemStart = memLimit;
        }

        clear();
    }

    @Override
    public void setBatchEmptyValue(GroupByFunctionsUpdater updater) {
        if (batchEmptyValueStart != 0) {
            batchEmptyValueStart = Unsafe.free(batchEmptyValueStart, valueSize, memoryTag, memoryTracker);
        }
        if (updater == null || valueSize == 0) {
            return;
        }
        final long buf = Unsafe.malloc(valueSize, memoryTag, memoryTracker);
        try {
            Vect.memset(buf, valueSize, 0);
            // Populate the empty value into the scratch buffer using value as a flyweight.
            // updateEmpty() only writes to value addresses (valueAddress + offset), so the
            // entry address is irrelevant here.
            value.of(buf);
            updater.updateEmpty(value);
            // If the resulting value region is all zeros, we don't need a per-entry memcpy
            // since fresh slots are already zeroed by clear().
            boolean allZero = true;
            for (long p = buf, end = buf + valueSize; p < end; p++) {
                if (Unsafe.getByte(p) != 0) {
                    allZero = false;
                    break;
                }
            }
            if (allZero) {
                Unsafe.free(buf, valueSize, memoryTag, memoryTracker);
            } else {
                batchEmptyValueStart = buf;
            }
        } catch (Throwable th) {
            if (batchEmptyValueStart != buf) {
                Unsafe.free(buf, valueSize, memoryTag, memoryTracker);
            }
            throw th;
        }
    }

    @Override
    public void setKeyCapacity(int newKeyCapacity) {
        long requiredCapacity = (long) (newKeyCapacity / loadFactor);
        if (requiredCapacity > MAX_SAFE_INT_POW_2) {
            throw CairoException.nonCritical().put("map capacity overflow");
        }
        rehash(Numbers.ceilPow2((int) requiredCapacity));
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        if (tracker != memoryTracker) {
            long heldBytes = memStart != 0 ? memLimit - memStart + entrySize : 0;
            if (batchEmptyValueStart != 0) {
                heldBytes += valueSize;
            }
            Unsafe.chargeHeldMemory(heldBytes, memoryTag, tracker);
        }
        this.memoryTracker = tracker;
    }

    @Override
    public long size() {
        return hasZero ? size + 1 : size;
    }

    @Override
    public MapValue valueAt(long startAddress) {
        return valueOf(startAddress, false, value);
    }

    @Override
    public MapKey withKey() {
        return key;
    }

    private static void validateBatchAddressable(long sizeBytes) {
        // A silent truncation here would feed corrupted offsets into every batched
        // probe; fail loudly instead of producing wrong aggregation results.
        if (sizeBytes > Map.BATCH_OFFSET_MASK) {
            throw CairoException.nonCritical()
                    .put("Unordered4Map heap size exceeds batched probe addressable range [heapBytes=").put(sizeBytes)
                    .put(", maxAddressable=").put(Map.BATCH_OFFSET_MASK)
                    .put(']');
        }
    }

    private FlyweightPackedMapValue asNew(long startAddress, int key, long hashCode, FlyweightPackedMapValue value) {
        Unsafe.putInt(startAddress, key);
        if (--free == 0) {
            try {
                rehash();
            } catch (CairoException e) {
                free = 1;
                throw e;
            }
            // Index may have changed after rehash, so we need to find the key.
            startAddress = getStartAddress(hashCode & mask);
            for (; ; ) {
                int k = Unsafe.getInt(startAddress);
                if (k == key) {
                    break;
                }
                startAddress = getNextAddress(startAddress);
            }
        }
        size++;
        return valueOf(startAddress, true, value);
    }

    // Advance through the map data structure sequentially,
    // avoiding multiplication and pseudo-random access.
    private long getNextAddress(long entryAddress) {
        entryAddress += entrySize;
        if (entryAddress < memLimit) {
            return entryAddress;
        }
        return memStart;
    }

    private long getStartAddress(long memStart, long index) {
        return memStart + entrySize * index;
    }

    private long getStartAddress(long index) {
        return getStartAddress(memStart, index);
    }

    private long probeBatchFilteredUnsafe(long columnAddr, long rowIdsAddr, long batchStart, long batchEnd, long batchAddr) {
        for (long p = batchStart; p < batchEnd; p++) {
            final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
            final int k = Unsafe.getInt(columnAddr + r * Integer.BYTES);

            long startAddress;
            boolean isNew;
            if (k != 0) {
                long hashCode = Hash.hashInt64(k);
                startAddress = getStartAddress(hashCode & mask);
                for (; ; ) {
                    int existing = Unsafe.getInt(startAddress);
                    if (existing == 0) {
                        Unsafe.putInt(startAddress, k);
                        free--;
                        size++;
                        if (batchEmptyValueStart != 0) {
                            Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                        }
                        isNew = true;
                        break;
                    } else if (existing == k) {
                        isNew = false;
                        break;
                    }
                    startAddress = getNextAddress(startAddress);
                }
            } else {
                startAddress = zeroMemStart;
                isNew = !hasZero;
                if (isNew) {
                    hasZero = true;
                    if (batchEmptyValueStart != 0) {
                        Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                    }
                }
            }

            long encoded = Map.encodeBatchEntry(r, startAddress + KEY_SIZE - memStart, isNew);
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return memStart;
    }

    private long probeBatchUnsafe(long columnAddr, long batchStart, long batchEnd, long batchAddr, long rowIndexes, boolean countRows) {
        for (long r = batchStart; r < batchEnd; r++) {
            final long physical = rowIndexes == 0 ? r : Unsafe.getInt(rowIndexes + r * Integer.BYTES);
            final int k = Unsafe.getInt(columnAddr + physical * Integer.BYTES);

            long startAddress;
            boolean isNew;
            if (k != 0) {
                long hashCode = Hash.hashInt64(k);
                startAddress = getStartAddress(hashCode & mask);
                for (; ; ) {
                    int existing = Unsafe.getInt(startAddress);
                    if (existing == 0) {
                        Unsafe.putInt(startAddress, k);
                        free--;
                        size++;
                        if (batchEmptyValueStart != 0) {
                            Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                        }
                        isNew = true;
                        break;
                    } else if (existing == k) {
                        isNew = false;
                        break;
                    }
                    startAddress = getNextAddress(startAddress);
                }
            } else {
                startAddress = zeroMemStart;
                isNew = !hasZero;
                if (isNew) {
                    hasZero = true;
                    if (batchEmptyValueStart != 0) {
                        Unsafe.copyMemory(batchEmptyValueStart, startAddress + KEY_SIZE, valueSize);
                    }
                }
            }

            if (countRows) {
                final long count = isNew ? 1 : Unsafe.getLong(startAddress + KEY_SIZE) + 1;
                Unsafe.putLong(startAddress + KEY_SIZE, count);
            } else {
                final long encoded = Map.encodeBatchEntry(r, startAddress + KEY_SIZE - memStart, isNew);
                Unsafe.putLong(batchAddr, encoded);
                batchAddr += Long.BYTES;
            }
        }
        return memStart;
    }

    private void rehashEntries(int lo, int hi, long newMemStart, int newMask, boolean registeringCounts) {
        final long newMemLimit = newMemStart + ((long) newMask + 1) * entrySize;
        for (long addr = memStart + lo * entrySize, end = memStart + hi * entrySize; addr < end; addr += entrySize) {
            int key = Unsafe.getInt(addr);
            if (key == 0) {
                continue;
            }

            long newAddr = getStartAddress(newMemStart, Hash.hashInt64(key) & newMask);
            while (Unsafe.getInt(newAddr) != 0) {
                newAddr += entrySize;
                if (newAddr >= newMemLimit) {
                    newAddr = newMemStart;
                }
            }
            if (registeringCounts) {
                Unsafe.putInt(newAddr, key);
                // The allocation already holds zero, which is the usual state during the gather.
                final long count = Unsafe.getLong(addr + KEY_SIZE);
                if (count != 0) {
                    Unsafe.putLong(newAddr + KEY_SIZE, count);
                }
            } else {
                Unsafe.copyMemory(addr, newAddr, entrySize);
            }
        }
    }

    private void registerCountPairs(long data, long indexes, int rows) {
        int added = 0;
        final long start = memStart;
        final long stride = KEY_SIZE + Long.BYTES;
        final long limit = memLimit;
        for (int row = 0; row < rows; row += 2) {
            final int p = indexes == 0 ? row : Unsafe.getInt(indexes + (long) row * Integer.BYTES);
            final int q = indexes == 0 ? row + 1 : Unsafe.getInt(indexes + (row + 1L) * Integer.BYTES);
            final int first = Unsafe.getInt(data + (long) p * Integer.BYTES);
            final int second = Unsafe.getInt(data + (long) q * Integer.BYTES);
            long left = first == 0 ? zeroMemStart : start + (Hash.hashInt64(first) & mask) * stride;
            long right = second == 0 ? zeroMemStart : start + (Hash.hashInt64(second) & mask) * stride;
            int leftKey = Unsafe.getInt(left);
            int rightKey = Unsafe.getInt(right);
            while ((leftKey != 0 && leftKey != first) || (rightKey != 0 && rightKey != second)) {
                if (leftKey != 0 && leftKey != first) {
                    left = left + stride == limit ? start : left + stride;
                    leftKey = Unsafe.getInt(left);
                }
                if (rightKey != 0 && rightKey != second) {
                    right = right + stride == limit ? start : right + stride;
                    rightKey = Unsafe.getInt(right);
                }
            }
            if (first == 0) {
                hasZero = true;
            } else if (leftKey == 0) {
                Unsafe.putInt(left, first);
                added++;
                // Only this write could have changed the slot the second probe found.
                if (left == right) {
                    rightKey = first;
                    while (rightKey != 0 && rightKey != second) {
                        right = right + stride == limit ? start : right + stride;
                        rightKey = Unsafe.getInt(right);
                    }
                }
            }
            if (second == 0) {
                hasZero = true;
            } else if (rightKey == 0) {
                Unsafe.putInt(right, second);
                added++;
            }
        }
        size += added;
        free -= added;
    }

    private void rehashCountRange(int lo, int hi, long destination, int newMask, SqlExecutionCircuitBreaker breaker) {
        for (int start = lo; start < hi;) {
            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            final int end = start + Math.min(4096, hi - start);
            rehashEntries(start, end, destination, newMask, true);
            start = end;
        }
    }

    private void clearCountRange(long destination, int lo, int hi) {
        if (lo < hi) {
            final long bytes = (hi - lo) * entrySize;
            Vect.memset(destination + lo * entrySize, bytes, 0);
            Vect.memset(destination + ((long) keyCapacity + lo) * entrySize, bytes, 0);
        }
    }

    private void doubleCountCapacity(long destination, int newMask) {
        final int[] cuts = new int[COUNT_RESIZE_PARTS];
        int cut = 0;
        // An old empty bucket separates linear-probe clusters in both halves of the doubled table.
        for (int i = 0; i < COUNT_RESIZE_PARTS; i++) {
            cut = Math.max(cut, (int) ((2L * i + 1) * keyCapacity / (2 * COUNT_RESIZE_PARTS)));
            while (cut < keyCapacity && Unsafe.getInt(memStart + cut * entrySize) != 0) {
                cut++;
            }
            cuts[i] = cut;
        }
        countResizeTasks.resize(COUNT_RESIZE_PARTS, (breaker, part) -> {
            final int lo = part == 0 ? 0 : cuts[part - 1];
            final int hi = cuts[part];
            clearCountRange(destination, lo, hi);
            if (part == 0) {
                // One task owns both ends. Either end can receive a key from the other.
                clearCountRange(destination, cuts[COUNT_RESIZE_PARTS - 1], keyCapacity);
            }
            rehashCountRange(lo, hi, destination, newMask, breaker);
            if (part == 0) {
                // Keep the serial scan's prefix-before-suffix order in the wrapped cluster.
                rehashCountRange(cuts[COUNT_RESIZE_PARTS - 1], keyCapacity, destination, newMask, breaker);
            }
        });
    }

    private void rehash() {
        rehash((long) keyCapacity << 1);
    }

    private void rehash(long newKeyCapacity) {
        rehash(newKeyCapacity, false);
    }

    private void rehash(long newKeyCapacity, boolean registeringCounts) {
        if (nResizes == maxResizes) {
            throw LimitOverflowException.instance().put("limit of ").put(maxResizes).put(" resizes exceeded in unordered map");
        }
        if (newKeyCapacity > MAX_SAFE_INT_POW_2) {
            throw CairoException.nonCritical().put("map capacity overflow");
        }
        if (newKeyCapacity <= keyCapacity) {
            return;
        }

        // Allocate one extra slot at the end for the zero key entry.
        final long newSizeBytes = entrySize * (newKeyCapacity + 1);
        validateBatchAddressable(newSizeBytes);
        final long newMemStart = Unsafe.malloc(newSizeBytes, memoryTag, memoryTracker);
        final long newMemLimit = newMemStart + entrySize * newKeyCapacity;
        final int newMask = (int) newKeyCapacity - 1;

        if (registeringCounts && countResizeTasks != null && keyCapacity >= MIN_PARALLEL_COUNT_CAPACITY
                && newKeyCapacity == (long) keyCapacity * 2) {
            try {
                doubleCountCapacity(newMemStart, newMask);
                Vect.memset(newMemLimit, entrySize, 0);
            } catch (Throwable t) {
                Unsafe.free(newMemStart, newSizeBytes, memoryTag, memoryTracker);
                throw t;
            }
        } else {
            Vect.memset(newMemStart, newSizeBytes, 0);
            rehashEntries(0, keyCapacity, newMemStart, newMask, registeringCounts);
        }

        // Copy the zero key entry to the new end-of-buffer slot.
        if (hasZero) {
            Unsafe.copyMemory(zeroMemStart, newMemLimit, entrySize);
        }

        Unsafe.free(memStart, memLimit - memStart + entrySize, memoryTag, memoryTracker);

        memStart = newMemStart;
        memLimit = newMemLimit;
        zeroMemStart = newMemLimit;
        mask = newMask;
        free += (int) ((newKeyCapacity - keyCapacity) * loadFactor);
        keyCapacity = (int) newKeyCapacity;
        nResizes++;
    }

    private FlyweightPackedMapValue valueOf(long startAddress, boolean newValue, FlyweightPackedMapValue value) {
        return value.of(startAddress, startAddress + KEY_SIZE, newValue);
    }

    long entrySize() {
        return entrySize;
    }

    boolean isZeroKey(long startAddress) {
        return Unsafe.getInt(startAddress) == 0;
    }

    /** Runs every partition once and waits for all started copies before returning or throwing. */
    @FunctionalInterface
    public interface CountResizeTasks {
        void resize(int parts, ObjIntConsumer<SqlExecutionCircuitBreaker> copy);
    }

    class Key implements MapKey {
        private int key;

        @Override
        public long commit() {
            return KEY_SIZE;
        }

        @Override
        public void copyFrom(MapKey srcKey) {
            Key src4Key = (Key) srcKey;
            copyFromRawKey(src4Key.key);
        }

        @Override
        public MapValue createValue() {
            if (key != 0) {
                return createNonZeroKeyValue(key, Hash.hashInt64(key));
            }
            return createZeroKeyValue();
        }

        @Override
        public MapValue createValue(long hashCode) {
            if (key != 0) {
                return createNonZeroKeyValue(key, hashCode);
            }
            return createZeroKeyValue();
        }

        @Override
        public MapValue findValue() {
            return findValue(value);
        }

        @Override
        public MapValue findValue2() {
            return findValue(value2);
        }

        @Override
        public MapValue findValue3() {
            return findValue(value3);
        }

        @Override
        public long hash() {
            return Hash.hashInt64(key);
        }

        @Override
        public void put(Record record, RecordSink sink) {
            sink.copy(record, this);
        }

        @Override
        public void putArray(ArrayView view) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putBin(BinarySequence value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putBool(boolean value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putByte(byte value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putChar(char value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putDate(long value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putDecimal128(Decimal128 decimal128) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putDecimal256(Decimal256 decimal256) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putDouble(double value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putFloat(float value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putIPv4(int value) {
            putInt(value);
        }

        @Override
        public void putInt(int value) {
            this.key = value;
        }

        @Override
        public void putInterval(Interval interval) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putLong(long value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putLong128(long lo, long hi) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putLong256(Long256 value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putLong256(long l0, long l1, long l2, long l3) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putRecord(Record value) {
            // no-op
        }

        @Override
        public void putShort(short value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putStr(CharSequence value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putStr(CharSequence value, int lo, int hi) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putTimestamp(long value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void putVarchar(Utf8Sequence value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void skip(int bytes) {
            throw new UnsupportedOperationException();
        }

        private MapValue createNonZeroKeyValue(int key, long hashCode) {
            long index = hashCode & mask;
            long startAddress = getStartAddress(index);
            for (; ; ) {
                int k = Unsafe.getInt(startAddress);
                if (k == 0) {
                    return asNew(startAddress, key, hashCode, value);
                } else if (k == key) {
                    return valueOf(startAddress, false, value);
                }
                startAddress = getNextAddress(startAddress);
            }
        }

        private MapValue createZeroKeyValue() {
            if (hasZero) {
                return valueOf(zeroMemStart, false, value);
            }
            hasZero = true;
            return valueOf(zeroMemStart, true, value);
        }

        private MapValue findValue(FlyweightPackedMapValue value) {
            final long address = findValueAddress(key);
            return address == 0 ? null : value.of(address - KEY_SIZE, address, false);
        }

        void copyFromRawKey(int key) {
            this.key = key;
        }
    }
}
