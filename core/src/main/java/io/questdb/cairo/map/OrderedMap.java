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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.engine.CompressedOffsets;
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
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.std.Numbers.MAX_SAFE_INT_POW_2;

/**
 * OrderedMap a.k.a. FastMap is a general purpose off-heap hash table used to store intermediate
 * data of join, group by, sample by queries, but not only. It provides {@link MapKey} and
 * {@link MapValue}, as well as {@link RecordCursor} interfaces for data access and modification.
 * The preferred way to create an OrderedMap is {@link MapFactory}.
 * <p>
 * Map iteration provided by {@link RecordCursor} preserves the key insertion order, hence
 * the ordered map name.
 * <strong>Important!</strong>
 * Key and value structures must match the ones provided via lists of columns ({@link ColumnTypes})
 * to the map constructor. Later put* calls made on {@link MapKey} and {@link MapValue} must match
 * the declared column types to guarantee memory access safety.
 * <p>
 * Keys may be var-size, i.e. a key may contain string or binary columns, while values are expected
 * to be fixed-size. Only insertions and updates operations are supported meaning that a key can't
 * be removed from the map once it was inserted.
 * <p>
 * The hash table is organized into two main parts:
 * <ul>
 * <li>1. Off-heap list for heap offsets and cached hash codes</li>
 * <li>2. Off-heap memory for key-value pairs a.k.a. "key memory"</li>
 * </ul>
 * The offset list contains [compressed_offset, hash code 32 LSBs] pairs. An offset value contains
 * an offset to the address of a key-value pair in the key memory compressed to an int. Key-value
 * pair addresses are 8 byte aligned, so the offset is stored scaled down by 8 and shifted by +1,
 * which reserves 0 as the empty-slot marker. The stored int is unsigned, so a FastMap is capable
 * of holding up to 32GB of data.
 * <p>
 * The offset list is used as a hash table with linear probing. So, a table resize allocates a new
 * offset list and copies offsets there while the key memory stays as is.
 * <p>
 * Key-value pairs stored in the key memory may have the following layout:
 * <pre>
 * |       length         | Key columns 0..K | Value columns 0..V |
 * +----------------------+------------------+--------------------+
 * |      4 bytes         |        -         |         -          |
 * +----------------------+------------------+--------------------+
 * </pre>
 * Length field is present for var-size keys only. It stores key length in bytes.
 */
public class OrderedMap implements Map, Reopenable {
    // the batch key cache: 2^bits slots; after the first BATCH_KEY_CACHE_TRIAL_ROWS rows of a batch,
    // a cache that hit fewer than half of them is dropped for the rest of the batch
    private static final int BATCH_KEY_CACHE_BITS = 8;
    private static final int BATCH_KEY_CACHE_SIZE = 1 << BATCH_KEY_CACHE_BITS;
    private static final int BATCH_KEY_CACHE_TRIAL_ROWS = 256;
    // keys up to this size take the batch key cache; longer ones compare too slowly to gain
    private static final long BATCH_KEY_CACHE_MAX_KEY_SIZE = 32;
    private static final int DIRECT_INT_KEYS = 1 << 14;
    static final long VAR_KEY_HEADER_SIZE = 4;
    // The largest heap the biased compressed offsets address. Note that it is 16 bytes below 2^35,
    // i.e. not a power of two, hence resize() has to clamp to it rather than reject an overshoot.
    private static final long MAX_HEAP_SIZE = CompressedOffsets.MAX_ALIGNED8_HEAP_SIZE;
    private static final int MIN_KEY_CAPACITY = 16;

    private final OrderedMapCursor cursor;
    private final int heapMemoryTag;
    private final Key key;
    private final long keyOffset;
    // Set to -1 when key is var-size.
    private final long keySize;
    private final int listMemoryTag;
    private final double loadFactor;
    // Heap ceiling honoured by resize(). Always MAX_HEAP_SIZE in production; tests construct with
    // a lower one to exercise the clamp without growing a 16GB heap into a 32GB one.
    private final long maxHeapSize;
    private final int maxResizes;
    private final MergeFunction mergeRef;
    private final OrderedMapRecord record;
    private final FlyweightPackedMapValue value;
    private final FlyweightPackedMapValue value2;
    private final FlyweightPackedMapValue value3;
    private final int valueColumnCount;
    // Retained so that a ProbeView can build its own value flyweight; the constructor's
    // valueTypes argument is @Transient and must not outlive the call.
    private final long[] valueOffsets;
    private final long valueSize;
    // The batch probe's direct-mapped cache of recent keys: the value offset of the entry whose key
    // last hashed to the slot, -1 for none. Valid within one probeBatch*FixedSize() call only.
    private final long[] batchKeyCache = new long[BATCH_KEY_CACHE_SIZE];
    // a batch probe's entry offsets of 4-byte keys below DIRECT_INT_KEYS (SYMBOL keys, small INTs) by key
    // value, -1 for none: see probeDirectInt(); allocated on first use, its touched slots reset after
    // every batch
    private long[] directIntOffsets;
    private int[] directIntTouched;
    private long batchEmptyValueStart;
    private int batchKeyCacheHits;
    private int free;
    // The map owns the heap range [heapAddr, heapLimit) and derives the heap size from that pair
    // rather than caching it in a field of its own. No ordering of assignments can then commit a
    // size for a block the map does not hold: every free and every realloc reads the size off the
    // same two pointers that say which block it is talking about.
    private long heapAddr; // Heap memory start pointer.
    private long heapLimit; // Heap memory limit pointer.
    private long initialHeapSize;
    private int initialKeyCapacity;
    private long kPos;      // Current key-value memory pointer (contains searched key / pending key-value pair).
    private int keyCapacity;
    private int mask;
    // Per-query native memory tracker bound by the owning factory at cursor start.
    // Null when no per-query limit applies; all Unsafe.{malloc,realloc,free} calls
    // degrade to the global-only overloads in that case.
    @Nullable
    private MemoryTracker memoryTracker;
    private int nResizes;
    // Holds a list of [compressed_offset, hash_code] pairs.
    // Offsets are shifted by +1 (0 -> 1, 1 -> 2, etc.), so that we fill the memory with 0.
    // A compressed offset is an UNSIGNED 32-bit value, so slot emptiness must be tested as
    // "raw offset == 0", never as "raw offset <= 0": because of the +1 shift, every offset from
    // 16GB - 8 upwards has its top bit set.
    // Lowest 32 bits of hash code can be used to obtain an entry index since
    // maximum number of entries in the map is limited with 32-bit compressed offsets.
    private long offsetsAddr;
    private int size = 0;

    public OrderedMap(
            long heapSize,
            @Transient @NotNull ColumnTypes keyTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes
    ) {
        this(heapSize, keyTypes, null, keyCapacity, loadFactor, maxResizes);
    }

    public OrderedMap(
            long heapSize,
            @Transient @NotNull ColumnTypes keyTypes,
            @Transient @Nullable ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes,
            int memoryTag
    ) {
        this(heapSize, keyTypes, valueTypes, keyCapacity, loadFactor, maxResizes, memoryTag, memoryTag, true, MAX_HEAP_SIZE);
    }

    public OrderedMap(
            long heapSize,
            @Transient @NotNull ColumnTypes keyTypes,
            @Transient @Nullable ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes
    ) {
        this(heapSize, keyTypes, valueTypes, keyCapacity, loadFactor, maxResizes, MemoryTag.NATIVE_FAST_MAP, MemoryTag.NATIVE_FAST_MAP_INT_LIST, true, MAX_HEAP_SIZE);
    }

    public OrderedMap(
            long heapSize,
            @Transient @NotNull ColumnTypes keyTypes,
            @Transient @Nullable ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes,
            boolean openOnInit
    ) {
        this(heapSize, keyTypes, valueTypes, keyCapacity, loadFactor, maxResizes, MemoryTag.NATIVE_FAST_MAP, MemoryTag.NATIVE_FAST_MAP_INT_LIST, openOnInit, MAX_HEAP_SIZE);
    }

    /**
     * Constructs a map with a lowered heap ceiling, so that both the clamp in {@code resize()} and
     * its limit-exceeded path can be exercised without growing a 16GB heap into a 32GB one. The
     * ceiling must be positive and 8-byte aligned, since heap offsets are 8-byte scaled, and is
     * capped to the natural ceiling imposed by compressed offsets: a heap larger than
     * {@code MAX_HEAP_SIZE} yields entry start offsets whose {@code (offset >> 3) + 1} truncates
     * past 32 bits, so the compressed offset would no longer round-trip.
     */
    @TestOnly
    public OrderedMap(
            long heapSize,
            @Transient @NotNull ColumnTypes keyTypes,
            @Transient @Nullable ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes,
            boolean openOnInit,
            long maxHeapSize
    ) {
        this(heapSize, keyTypes, valueTypes, keyCapacity, loadFactor, maxResizes, MemoryTag.NATIVE_FAST_MAP, MemoryTag.NATIVE_FAST_MAP_INT_LIST, openOnInit, maxHeapSize);
    }

    OrderedMap(
            long heapSize,
            @NotNull @Transient ColumnTypes keyTypes,
            @Nullable @Transient ColumnTypes valueTypes,
            int keyCapacity,
            double loadFactor,
            int maxResizes,
            int heapMemoryTag,
            int listMemoryTag,
            boolean openOnInit,
            long maxHeapSize
    ) {
        assert heapSize > 3;
        assert loadFactor > 0 && loadFactor < 1d;
        assert maxHeapSize > 0 && (maxHeapSize & 7) == 0;

        try {
            this.heapMemoryTag = heapMemoryTag;
            this.listMemoryTag = listMemoryTag;
            this.maxHeapSize = Math.min(maxHeapSize, MAX_HEAP_SIZE);
            initialHeapSize = heapSize;
            this.loadFactor = loadFactor;
            validateHeapAddressable(heapSize);
            final int computedKeyCapacity = Math.max(Numbers.ceilPow2((int) (keyCapacity / loadFactor)), MIN_KEY_CAPACITY);
            this.initialKeyCapacity = computedKeyCapacity;
            nResizes = 0;
            this.maxResizes = maxResizes;
            if (openOnInit) {
                heapAddr = kPos = Unsafe.malloc(heapSize, heapMemoryTag, memoryTracker);
                heapLimit = heapAddr + heapSize;
                this.keyCapacity = computedKeyCapacity;
                mask = this.keyCapacity - 1;
                free = (int) (this.keyCapacity * loadFactor);
                offsetsAddr = Unsafe.malloc((long) this.keyCapacity << 3, listMemoryTag, memoryTracker);
                Vect.memset(offsetsAddr, (long) this.keyCapacity << 3, 0);
            }
            // else: heapAddr / offsetsAddr stay 0, keyCapacity stays 0; first reopen()
            // allocates initial backing under whatever MemoryTracker is bound at that time.

            final int keyColumnCount = keyTypes.getColumnCount();
            long keySize = 0;
            for (int i = 0; i < keyColumnCount; i++) {
                final int columnType = keyTypes.getColumnType(i);
                final int size = ColumnType.sizeOf(columnType);
                if (size > 0 || columnType == ColumnType.NULL) {
                    keySize += size;
                } else {
                    keySize = -1;
                    break;
                }
            }
            this.keySize = keySize;

            // Reserve 4 bytes for key length in case of var-size keys.
            keyOffset = keySize != -1 ? 0 : Integer.BYTES;

            long valueOffset = 0;
            long[] valueOffsets = null;
            long valueSize = 0;
            if (valueTypes != null) {
                valueColumnCount = valueTypes.getColumnCount();
                valueOffsets = new long[valueColumnCount];

                for (int i = 0; i < valueColumnCount; i++) {
                    valueOffsets[i] = valueOffset;
                    final int columnType = valueTypes.getColumnType(i);
                    final int size = ColumnType.sizeOf(columnType);
                    if (size <= 0) {
                        close();
                        throw CairoException.nonCritical().put("value type is not supported: ").put(ColumnType.nameOf(columnType));
                    }
                    valueOffset += size;
                    valueSize += size;
                }
            } else {
                valueColumnCount = 0;
            }
            this.valueSize = valueSize;
            this.valueOffsets = valueOffsets;

            value = new FlyweightPackedMapValue(valueSize, valueOffsets);
            value2 = new FlyweightPackedMapValue(valueSize, valueOffsets);
            value3 = new FlyweightPackedMapValue(valueSize, valueOffsets);

            // Validate against initialHeapSize so both eager and lazy modes catch the
            // misconfiguration up front, before any cursor opens.
            if (keySize + valueSize >= initialHeapSize) {
                throw CairoException.nonCritical()
                        .put("page size is too small to fit a single key, consider increasing `cairo.sql.small.map.page.size` [expected=")
                        .put(keySize + valueSize).put(", actual=")
                        .put(initialHeapSize)
                        .put(']');
            }

            if (keySize == -1) {
                final OrderedMapVarSizeRecord varSizeRecord = new OrderedMapVarSizeRecord(valueSize, valueOffsets, value, keyTypes, valueTypes);
                record = varSizeRecord;
                cursor = new OrderedMapVarSizeCursor(varSizeRecord, this);
                key = new VarSizeKey();
                mergeRef = this::mergeVarSizeKey;
            } else {
                final OrderedMapFixedSizeRecord fixedSizeRecord = new OrderedMapFixedSizeRecord(keySize, valueSize, valueOffsets, value, keyTypes, valueTypes);
                record = fixedSizeRecord;
                cursor = new OrderedMapFixedSizeCursor(fixedSizeRecord, this);
                key = new FixedSizeKey();
                mergeRef = this::mergeFixedSizeKey;
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    public long getBatchBaseAddress() {
        return heapAddr;
    }

    @Override
    public void clear() {
        kPos = heapAddr;
        free = (int) (keyCapacity * loadFactor);
        size = 0;
        Vect.memset(offsetsAddr, (long) keyCapacity << 3, 0);
        nResizes = 0;
    }

    @Override
    public void close() {
        if (heapAddr != 0) {
            offsetsAddr = Unsafe.free(offsetsAddr, (long) keyCapacity << 3, listMemoryTag, memoryTracker);
            keyCapacity = 0;
            // Take the size first: the next line overwrites one of the two pointers it comes from.
            final long heapSize = heapLimit - heapAddr;
            heapAddr = Unsafe.free(heapAddr, heapSize, heapMemoryTag, memoryTracker);
            heapLimit = kPos = 0;
            free = 0;
            size = 0;
            nResizes = 0;
            // Clear the mask along with the capacity it derives from, so the two stay consistent
            // the way every other field here does. It is not what makes a probe on a closed map
            // safe - offsetsAddr is already 0 by this point, so such a probe faults either way;
            // mask = 0 only fixes the address it faults on.
            mask = 0;
        }
        if (batchEmptyValueStart != 0) {
            batchEmptyValueStart = Unsafe.free(batchEmptyValueStart, valueSize, heapMemoryTag, memoryTracker);
        }
    }

    public long getAppendOffset() {
        return kPos;
    }

    @Override
    public MapRecordCursor getCursor() {
        return cursor.init(heapAddr, size);
    }

    @Override
    public long getHeapSize() {
        return heapLimit - heapAddr;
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
    public long getUsedHeapSize() {
        return kPos - heapAddr;
    }

    public int getValueColumnCount() {
        return valueColumnCount;
    }

    @Override
    public void initCursor(MapRecordCursor cursor) {
        ((OrderedMapCursor) cursor).init(heapAddr, size);
    }

    @Override
    public boolean isOpen() {
        return heapAddr != 0;
    }

    @Override
    public void merge(Map srcMap, MapValueMergeFunction mergeFunc) {
        assert this != srcMap;
        if (srcMap.size() == 0) {
            return;
        }
        mergeRef.merge((OrderedMap) srcMap, mergeFunc);
    }

    @Override
    public MapRecordCursor newCursor() {
        OrderedMapCursor c;
        if (keySize == -1) {
            OrderedMapVarSizeRecord rec = ((OrderedMapVarSizeRecord) record).clone();
            c = new OrderedMapVarSizeCursor(rec, this);
        } else {
            OrderedMapFixedSizeRecord rec = ((OrderedMapFixedSizeRecord) record).clone();
            c = new OrderedMapFixedSizeCursor(rec, this);
        }
        return c.init(heapAddr, size);
    }

    /**
     * Writes a raw [compressed offset, hash code] pair straight into a hash table slot, bypassing
     * the key heap, so a test can drive the probe, rehash and merge loops against the
     * unsigned-sentinel contract without allocating a 16GB heap. Caller contracts:
     * keep the planted hash code distinct from every live key's, so consumers stay on the
     * hash-mismatch branch and never dereference the offset; the poke debits {@code free} but not
     * {@code size}; and it must leave slack, because {@code asNew()} rehashes on {@code --free == 0}
     * and a table driven to exactly 0 free would skip past it and never rehash again.
     */
    @TestOnly
    public void pokeRawSlot(int index, int rawOffset, int hashCodeLo) {
        assert index >= 0 && index < keyCapacity;
        // 0 is the empty marker: planting it would free a slot without crediting back free.
        assert !isEmptySlot(rawOffset);
        long offsetAddr = offsetsAddr + ((long) index << 3);
        if (isEmptySlot(Unsafe.getInt(offsetAddr))) {
            free--;
        }
        Unsafe.putLong(offsetAddr, Numbers.encodeLowHighInts(rawOffset, hashCodeLo));
    }

    @Override
    public long probeBatch(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        if (keySize != -1) {
            return probeBatchFixedSize(record, mapSink, batchStart, batchEnd, batchAddr);
        }
        return probeBatchVarSize(record, mapSink, batchStart, batchEnd, batchAddr);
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
        if (keySize != -1) {
            return probeBatchFilteredFixedSize(record, mapSink, rowIdsAddr, batchStart, batchEnd, batchAddr);
        }
        return probeBatchFilteredVarSize(record, mapSink, rowIdsAddr, batchStart, batchEnd, batchAddr);
    }

    @Override
    public long probeBatchFilteredRepeatingKeys(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        if (keySize == -1) {
            return probeBatchFilteredVarSize(record, mapSink, rowIdsAddr, batchStart, batchEnd, batchAddr);
        }
        final long alignedEntrySize = Bytes.align8b(keySize + valueSize);
        final long requiredBytes = (batchEnd - batchStart) * alignedEntrySize;
        if (kPos + requiredBytes > heapLimit) {
            resize(requiredBytes, kPos);
        }

        final Key k = key;
        // the value offset of the previous row's entry, whose key the entry holds right before it
        long prevValueOffset = -1;
        for (long p = batchStart; p < batchEnd; p++) {
            final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
            record.setRowIndex(r);
            k.startAddr = kPos;
            k.appendAddr = kPos;
            mapSink.copy(record, k);
            final long encoded;
            if (prevValueOffset != -1 && keyEquals(kPos, heapAddr + prevValueOffset - keySize, keySize)) {
                encoded = Map.encodeBatchEntry(r, prevValueOffset, false);
            } else {
                final FlyweightPackedMapValue v = (FlyweightPackedMapValue) k.createValue();
                if (v.isNew() && batchEmptyValueStart != 0) {
                    v.copyRawValue(batchEmptyValueStart);
                }
                prevValueOffset = v.getValueAddress() - heapAddr;
                encoded = Map.encodeBatchEntry(r, prevValueOffset, v.isNew());
            }
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return heapAddr;
    }

    /**
     * Reads a hash table slot as the single 64-bit value the probe loops see: the compressed offset
     * in the low int, the hash code in the high int. An empty slot reads back as 0.
     */
    @TestOnly
    public long rawSlotAt(int index) {
        assert index >= 0 && index < keyCapacity;
        return Unsafe.getLong(offsetsAddr + ((long) index << 3));
    }

    @Override
    public void reopen(int keyCapacity, long heapSize) {
        if (heapAddr == 0) {
            keyCapacity = (int) (keyCapacity / loadFactor);
            initialKeyCapacity = Math.max(Numbers.ceilPow2(keyCapacity), MIN_KEY_CAPACITY);
            initialHeapSize = heapSize;
            restoreInitialCapacity();
        }
    }

    public void reopen() {
        if (heapAddr == 0) {
            // handles both mem and offsets
            restoreInitialCapacity();
        }
    }

    @Override
    public void restoreInitialCapacity() {
        final long heapSize = heapLimit - heapAddr;
        if (heapSize != initialHeapSize || keyCapacity != initialKeyCapacity) {
            try {
                // Commit both pointers only once the realloc has returned, so a breach leaves the
                // map still describing the block it continues to own and close() frees it whole.
                long newHeapAddr = Unsafe.realloc(heapAddr, heapSize, initialHeapSize, heapMemoryTag, memoryTracker);
                heapAddr = kPos = newHeapAddr;
                heapLimit = newHeapAddr + initialHeapSize;
                int newKeyCapacity = initialKeyCapacity < MIN_KEY_CAPACITY ? MIN_KEY_CAPACITY : Numbers.ceilPow2(initialKeyCapacity);
                offsetsAddr = Unsafe.realloc(offsetsAddr, (long) keyCapacity << 3, (long) newKeyCapacity << 3, listMemoryTag, memoryTracker);
                keyCapacity = newKeyCapacity;
                mask = keyCapacity - 1;
                clear();
            } catch (Throwable t) {
                close();
                throw t;
            }
        }
    }

    @Override
    public void setBatchEmptyValue(GroupByFunctionsUpdater updater) {
        if (batchEmptyValueStart != 0) {
            batchEmptyValueStart = Unsafe.free(batchEmptyValueStart, valueSize, heapMemoryTag, memoryTracker);
        }
        if (updater == null || valueSize == 0) {
            return;
        }
        // OrderedMap.clear() only resets kPos and the offsets array - it does NOT zero
        // the heap. probeBatch therefore cannot rely on fresh slots being zeroed, so
        // we always keep the scratch buffer and memcpy it into every new entry.
        final long buf = Unsafe.malloc(valueSize, heapMemoryTag, memoryTracker);
        try {
            Vect.memset(buf, valueSize, 0);
            // Populate the empty value into the scratch buffer using value as a flyweight.
            // updateEmpty() only writes through valueAddress, so the entry address is
            // irrelevant here.
            value.of(buf);
            updater.updateEmpty(value);
            batchEmptyValueStart = buf;
        } catch (Throwable th) {
            Unsafe.free(buf, valueSize, heapMemoryTag, memoryTracker);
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
        this.memoryTracker = tracker;
    }

    @Override
    public long size() {
        return size;
    }

    @Override
    public MapValue valueAt(long startAddr) {
        long keySize = this.keySize;
        if (keySize == -1) {
            keySize = Unsafe.getInt(startAddr);
        }
        return valueOf(startAddr, startAddr + keyOffset + keySize, false, value);
    }

    @Override
    public MapKey withKey() {
        return key.init();
    }

    /**
     * Starts a key from raw key bytes, as {@link MapProbeView#copyStagedKey(long)} writes them: the
     * bytes of this map's key encoding, without the length header of a var-size key, which the
     * returned key's commit writes. A caller that staged a key once can then insert it later, from
     * its own memory, with a hash it may already hold.
     */
    public MapKey withRawKey(long address, long size) {
        final Key rawKey = key.init();
        rawKey.copyFromRawKey(address, size);
        return rawKey;
    }

    private static int compressOffset(long offset) {
        return CompressedOffsets.compressBiased8(offset);
    }

    // Callers must have established that the slot is occupied, i.e. that isEmptySlot() is false.
    private static long decompressOffset(int rawOffset) {
        return CompressedOffsets.uncompressBiased8(rawOffset);
    }

    private static boolean isEmptySlot(int rawOffset) {
        return CompressedOffsets.isEmptyBiased8(rawOffset);
    }

    /**
     * Resolves one source slot for both merge loops: returns the heap address of the entry it holds,
     * or 0 when the slot is empty. A live entry can never sit at address 0, so the caller can test
     * the return value instead of repeating the emptiness predicate.
     * <p>
     * Both {@link #mergeFixedSizeKey} and {@link #mergeVarSizeKey} route their source scan through
     * here on purpose. The predicate has to be the exact empty sentinel - a signed offset test reads
     * every entry from 16GB up as an empty slot and silently drops it - and only the fixed-size loop
     * can be driven with a planted top-bit offset, because the var-size loop reads the key length off
     * the source address before it can reach any observable step. Sharing the one line means
     * {@code OrderedMapTest.testMergeTopBitOffsetSourceSlotIsNotSkipped} covers the code the
     * var-size loop actually executes rather than a copy of it.
     */
    private static long srcEntryAddr(OrderedMap srcMap, long srcSlot) {
        final int srcRawOffset = Numbers.decodeLowInt(srcSlot);
        return isEmptySlot(srcRawOffset) ? 0 : srcMap.heapAddr + decompressOffset(srcRawOffset);
    }

    /**
     * Rejects a heap no compressed offset can address. Two encodings index this heap: the biased
     * offsets in the hash table, bounded by {@code MAX_HEAP_SIZE}, and the offset field of a batched
     * probe result, bounded by {@link Map#BATCH_OFFSET_MASK}. The former is far the tighter of the
     * two - 32GB against 512GB - so it is the one that binds; the assert keeps that ordering honest
     * if either constant ever moves.
     * <p>
     * The constructor and resize() route through here. reopen(int, long) does not: it assigns
     * initialHeapSize directly and allocates it through restoreInitialCapacity(). Checking only the
     * batch bound let the constructor allocate an initial page up to 512GB: entries starting above
     * the 32GB mark then compressed to a truncated offset or to the empty-slot encoding, so a probe
     * aliased an earlier entry or read a live one as empty. resize() clamps to the ceiling and so
     * cannot reach that state, but it validates too, for the same reason the constructor does.
     */
    private static void validateHeapAddressable(long sizeBytes) {
        assert MAX_HEAP_SIZE <= Map.BATCH_OFFSET_MASK;
        // A silent truncation here would feed corrupted offsets into every probe; fail loudly
        // instead of producing wrong aggregation results.
        if (sizeBytes > MAX_HEAP_SIZE) {
            throw CairoException.nonCritical()
                    .put("OrderedMap heap size exceeds compressed offset addressable range [heapBytes=").put(sizeBytes)
                    .put(", maxAddressable=").put(MAX_HEAP_SIZE)
                    .put(']');
        }
    }

    private FlyweightPackedMapValue asNew(Key keyWriter, int index, int hashCodeLo, FlyweightPackedMapValue value) {
        // Align current pointer to 8 bytes, so that we can store compressed offsets.
        kPos = Bytes.align8b(keyWriter.appendAddr + valueSize);
        long offsetAddr = offsetsAddr + ((long) index << 3);
        // One 8-byte store, as probe0 already does one 8-byte load: the slot is a single
        // 8-byte-aligned unit. Layout: [rawOffset (4 bytes) | hashCodeLo (4 bytes)]
        Unsafe.putLong(offsetAddr, Numbers.encodeLowHighInts(compressOffset(keyWriter.startAddr - heapAddr), hashCodeLo));
        size++;
        if (--free == 0) {
            try {
                rehash();
            } catch (CairoException e) {
                free = 1;
                throw e;
            }
        }
        return valueOf(keyWriter.startAddr, keyWriter.appendAddr, true, value);
    }

    private void mergeFixedSizeKey(OrderedMap srcMap, MapValueMergeFunction mergeFunc) {
        assert keySize >= 0;

        long entrySize = keySize + valueSize;
        long alignedEntrySize = Bytes.align8b(entrySize);

        final long blockSlots = Map.mergeBlockSlots(srcMap.keyCapacity, srcMap.size, keyCapacity, loadFactor);
        final long blockCount = srcMap.keyCapacity / blockSlots;
        for (long block = 0; block < blockCount; block++) {
            final long blockStart = Map.mergeBlock(block, blockCount) * blockSlots;
            OUTER:
            for (long i = blockStart, blockLimit = blockStart + blockSlots; i < blockLimit; i++) {
                // Read the slot as a single 64-bit value, as probe0 does.
                long srcSlot = Unsafe.getLong(srcMap.offsetsAddr + (i << 3));
                long srcStartAddr = srcEntryAddr(srcMap, srcSlot);
                if (srcStartAddr == 0) {
                    continue;
                }

                int hashCodeLo = Numbers.decodeHighInt(srcSlot);
                int index = hashCodeLo & mask;

                long destSlot;
                int destRawOffset;
                long destP = offsetsAddr + ((long) index << 3);
                while (!isEmptySlot(destRawOffset = Numbers.decodeLowInt(destSlot = Unsafe.getLong(destP)))) {
                    // Only the hash-match branch consumes the offset, so decompress it there rather
                    // than on every probe step.
                    if (hashCodeLo == Numbers.decodeHighInt(destSlot)) {
                        long destOffset = decompressOffset(destRawOffset);
                        if (Vect.memeq(heapAddr + destOffset, srcStartAddr, keySize)) {
                            // Match found, merge values.
                            mergeFunc.merge(
                                    valueAt(heapAddr + destOffset),
                                    srcMap.valueAt(srcStartAddr)
                            );
                            continue OUTER;
                        }
                    }
                    index = (index + 1) & mask;
                    destP = offsetsAddr + ((long) index << 3);
                }

                if (kPos + entrySize > heapLimit) {
                    resize(entrySize, kPos);
                }
                Unsafe.copyMemory(srcStartAddr, kPos, entrySize);
                Unsafe.putLong(destP, Numbers.encodeLowHighInts(compressOffset(kPos - heapAddr), hashCodeLo));
                kPos += alignedEntrySize;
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

    private void mergeVarSizeKey(OrderedMap srcMap, MapValueMergeFunction mergeFunc) {
        assert keySize == -1;

        final long blockSlots = Map.mergeBlockSlots(srcMap.keyCapacity, srcMap.size, keyCapacity, loadFactor);
        final long blockCount = srcMap.keyCapacity / blockSlots;
        for (long block = 0; block < blockCount; block++) {
            final long blockStart = Map.mergeBlock(block, blockCount) * blockSlots;
            OUTER:
            for (long i = blockStart, blockLimit = blockStart + blockSlots; i < blockLimit; i++) {
                // Read the slot as a single 64-bit value, as probe0 does.
                long srcSlot = Unsafe.getLong(srcMap.offsetsAddr + (i << 3));
                long srcStartAddr = srcEntryAddr(srcMap, srcSlot);
                if (srcStartAddr == 0) {
                    continue;
                }

                int srcKeySize = Unsafe.getInt(srcStartAddr);
                int hashCodeLo = Numbers.decodeHighInt(srcSlot);
                int index = hashCodeLo & mask;

                long destSlot;
                int destRawOffset;
                long destOffsetAddr = offsetsAddr + ((long) index << 3);
                while (!isEmptySlot(destRawOffset = Numbers.decodeLowInt(destSlot = Unsafe.getLong(destOffsetAddr)))) {
                    // Only the hash-match branch consumes the offset, so decompress it there rather
                    // than on every probe step.
                    if (hashCodeLo == Numbers.decodeHighInt(destSlot)) {
                        long destOffset = decompressOffset(destRawOffset);
                        if (
                                Unsafe.getInt(heapAddr + destOffset) == srcKeySize
                                        && Vect.memeq(heapAddr + destOffset + keyOffset, srcStartAddr + keyOffset, srcKeySize)
                        ) {
                            // Match found, merge values.
                            mergeFunc.merge(
                                    valueAt(heapAddr + destOffset),
                                    srcMap.valueAt(srcStartAddr)
                            );
                            continue OUTER;
                        }
                    }
                    index = (index + 1) & mask;
                    destOffsetAddr = offsetsAddr + ((long) index << 3);
                }

                long entrySize = keyOffset + srcKeySize + valueSize;
                if (kPos + entrySize > heapLimit) {
                    resize(entrySize, kPos);
                }
                Unsafe.copyMemory(srcStartAddr, kPos, entrySize);
                Unsafe.putLong(destOffsetAddr, Numbers.encodeLowHighInts(compressOffset(kPos - heapAddr), hashCodeLo));
                kPos = Bytes.align8b(kPos + entrySize);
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

    private FlyweightPackedMapValue probe0(Key keyWriter, int index, int hashCodeLo, long keySize, FlyweightPackedMapValue value) {
        long offsetAddr = offsetsAddr + ((long) index << 3);
        // Read offset and hash as a single 64-bit value to reduce memory accesses.
        long slotValue = Unsafe.getLong(offsetAddr);
        int rawOffset = Numbers.decodeLowInt(slotValue);
        while (!isEmptySlot(rawOffset)) {
            int storedHash = Numbers.decodeHighInt(slotValue);
            if (hashCodeLo == storedHash) {
                long offset = decompressOffset(rawOffset);
                if (keyWriter.eq(offset)) {
                    long startAddr = heapAddr + offset;
                    return valueOf(startAddr, startAddr + keyOffset + keySize, false, value);
                }
            }
            index = (index + 1) & mask;
            offsetAddr = offsetsAddr + ((long) index << 3);
            slotValue = Unsafe.getLong(offsetAddr);
            rawOffset = Numbers.decodeLowInt(slotValue);
        }
        return asNew(keyWriter, index, hashCodeLo, value);
    }

    // The batch key cache's slot of the fixed-size key at addr.
    private static int batchKeyCacheSlot(long addr, long size) {
        long h;
        if (size == Integer.BYTES) {
            h = Unsafe.getInt(addr);
        } else {
            h = 0;
            long i = 0;
            for (; i + Long.BYTES <= size; i += Long.BYTES) {
                h = (h ^ Unsafe.getLong(addr + i)) * 0x9E3779B97F4A7C15L;
            }
            for (; i + Integer.BYTES <= size; i += Integer.BYTES) {
                h = (h ^ Unsafe.getInt(addr + i)) * 0x9E3779B97F4A7C15L;
            }
            for (; i < size; i++) {
                h = (h ^ Unsafe.getByte(addr + i)) * 0x9E3779B97F4A7C15L;
            }
        }
        return (int) ((h * 0x9E3779B97F4A7C15L) >>> (64 - BATCH_KEY_CACHE_BITS));
    }

    private static boolean keyEquals(long a, long b, long size) {
        long i = 0;
        for (; i + Long.BYTES <= size; i += Long.BYTES) {
            if (Unsafe.getLong(a + i) != Unsafe.getLong(b + i)) {
                return false;
            }
        }
        for (; i + Integer.BYTES <= size; i += Integer.BYTES) {
            if (Unsafe.getInt(a + i) != Unsafe.getInt(b + i)) {
                return false;
            }
        }
        for (; i < size; i++) {
            if (Unsafe.getByte(a + i) != Unsafe.getByte(b + i)) {
                return false;
            }
        }
        return true;
    }

    private long probeBatchFilteredFixedSize(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        final long alignedEntrySize = Bytes.align8b(keySize + valueSize);
        final long requiredBytes = (batchEnd - batchStart) * alignedEntrySize;
        if (kPos + requiredBytes > heapLimit) {
            resize(requiredBytes, kPos);
        }

        final Key k = key;
        long p = batchStart;
        if (keySize == Integer.BYTES) {
            return probeDirectInt(record, mapSink, rowIdsAddr, batchStart, batchEnd, batchAddr);
        }
        if (keySize <= BATCH_KEY_CACHE_MAX_KEY_SIZE && batchEnd - batchStart > BATCH_KEY_CACHE_TRIAL_ROWS) {
            final long[] cache = resetBatchKeyCache();
            final long trialEnd = batchStart + BATCH_KEY_CACHE_TRIAL_ROWS;
            batchKeyCacheHits = 0;
            long prev = -1;
            int repeats = 0;
            for (; p < trialEnd; p++) {
                final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
                record.setRowIndex(r);
                k.startAddr = kPos;
                k.appendAddr = kPos;
                mapSink.copy(record, k);
                final long encoded = probeCached(k, cache, r);
                final long offset = Map.decodeBatchOffset(encoded);
                repeats += offset == prev ? 1 : 0;
                prev = offset;
                Unsafe.putLong(batchAddr, encoded);
                batchAddr += Long.BYTES;
            }
            if (batchKeyCacheHits >= BATCH_KEY_CACHE_TRIAL_ROWS / 2 && repeats < BATCH_KEY_CACHE_TRIAL_ROWS - BATCH_KEY_CACHE_TRIAL_ROWS / 8) {
                for (; p < batchEnd; p++) {
                    final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
                    record.setRowIndex(r);
                    k.startAddr = kPos;
                    k.appendAddr = kPos;
                    mapSink.copy(record, k);
                    Unsafe.putLong(batchAddr, probeCached(k, cache, r));
                    batchAddr += Long.BYTES;
                }
                return heapAddr;
            }
            if (batchKeyCacheHits >= BATCH_KEY_CACHE_TRIAL_ROWS / 2) {
                // see probeBatchFixedSize()
                long last = -1;
                boolean repeating = false;
                for (; p < batchEnd; p++) {
                    final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
                    record.setRowIndex(r);
                    k.startAddr = kPos;
                    k.appendAddr = kPos;
                    mapSink.copy(record, k);
                    final long encoded;
                    if (repeating && keyEquals(kPos, heapAddr + last - keySize, keySize)) {
                        encoded = Map.encodeBatchEntry(r, last, false);
                    } else {
                        encoded = probeCached(k, cache, r);
                        final long offset = Map.decodeBatchOffset(encoded);
                        repeating = offset == last;
                        last = offset;
                    }
                    Unsafe.putLong(batchAddr, encoded);
                    batchAddr += Long.BYTES;
                }
                return heapAddr;
            }
        }
        for (; p < batchEnd; p++) {
            final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
            record.setRowIndex(r);
            k.startAddr = kPos;
            k.appendAddr = kPos;
            mapSink.copy(record, k);
            final FlyweightPackedMapValue v = (FlyweightPackedMapValue) k.createValue();
            if (v.isNew() && batchEmptyValueStart != 0) {
                v.copyRawValue(batchEmptyValueStart);
            }
            long encoded = Map.encodeBatchEntry(r, v.getValueAddress() - heapAddr, v.isNew());
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return heapAddr;
    }

    /**
     * The batch probe of a 4-byte key (a SYMBOL key, an INT): a key whose value lies in [0, DIRECT_INT_KEYS)
     * finds its entry by value in a direct table, which holds the entry once the batch has met the key,
     * without a hash or a key compare; another key probes the map. The rows are the batch's row indexes
     * at rowIdsAddr, or batchStart..batchEnd when rowIdsAddr is 0. The heap has room for every row's entry
     * (the caller reserved it), so an entry offset stays valid through the batch.
     */
    private long probeDirectInt(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        long[] offsets = directIntOffsets;
        if (offsets == null) {
            offsets = directIntOffsets = new long[DIRECT_INT_KEYS];
            java.util.Arrays.fill(offsets, -1L);
            directIntTouched = new int[DIRECT_INT_KEYS];
        }
        final int[] touched = directIntTouched;
        int touchedCount = 0;
        final Key k = key;
        try {
            for (long p = batchStart; p < batchEnd; p++) {
                final long r = rowIdsAddr != 0 ? Unsafe.getLong(rowIdsAddr + (p << 3)) : p;
                record.setRowIndex(r);
                k.startAddr = kPos;
                k.appendAddr = kPos;
                mapSink.copy(record, k);
                final int v = Unsafe.getInt(kPos);
                final long encoded;
                if (v >= 0 && v < DIRECT_INT_KEYS) {
                    final long cached = offsets[v];
                    if (cached != -1) {
                        encoded = Map.encodeBatchEntry(r, cached, false);
                    } else {
                        final FlyweightPackedMapValue value = (FlyweightPackedMapValue) k.createValue();
                        if (value.isNew() && batchEmptyValueStart != 0) {
                            value.copyRawValue(batchEmptyValueStart);
                        }
                        final long offset = value.getValueAddress() - heapAddr;
                        offsets[v] = offset;
                        touched[touchedCount++] = v;
                        encoded = Map.encodeBatchEntry(r, offset, value.isNew());
                    }
                } else {
                    final FlyweightPackedMapValue value = (FlyweightPackedMapValue) k.createValue();
                    if (value.isNew() && batchEmptyValueStart != 0) {
                        value.copyRawValue(batchEmptyValueStart);
                    }
                    encoded = Map.encodeBatchEntry(r, value.getValueAddress() - heapAddr, value.isNew());
                }
                Unsafe.putLong(batchAddr, encoded);
                batchAddr += Long.BYTES;
            }
        } finally {
            for (int i = 0; i < touchedCount; i++) {
                offsets[touched[i]] = -1;
            }
        }
        return heapAddr;
    }

    /**
     * The batch entry of the fixed-size key the sink has just written at kPos, as createValue()
     * gives it: the key's entry when the cache slot holds it, else the map's, which the slot then
     * holds. The heap must have room for the key's entry (the batch probes reserve it): a cached
     * offset stays valid while the heap only grows.
     */
    private long probeCached(Key k, long[] cache, long rowIndex) {
        final long keyAddr = kPos;
        final int slot = batchKeyCacheSlot(keyAddr, keySize);
        final long cached = cache[slot];
        if (cached != -1 && keyEquals(keyAddr, heapAddr + cached - keySize, keySize)) {
            batchKeyCacheHits++;
            return Map.encodeBatchEntry(rowIndex, cached, false);
        }
        final FlyweightPackedMapValue v = (FlyweightPackedMapValue) k.createValue();
        if (v.isNew() && batchEmptyValueStart != 0) {
            v.copyRawValue(batchEmptyValueStart);
        }
        final long offset = v.getValueAddress() - heapAddr;
        cache[slot] = offset;
        return Map.encodeBatchEntry(rowIndex, offset, v.isNew());
    }

    private long[] resetBatchKeyCache() {
        final long[] cache = batchKeyCache;
        java.util.Arrays.fill(cache, -1L);
        return cache;
    }

    private long probeBatchFilteredVarSize(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        for (long p = batchStart; p < batchEnd; p++) {
            final long r = Unsafe.getLong(rowIdsAddr + (p << 3));
            record.setRowIndex(r);
            final MapKey k = withKey();
            mapSink.copy(record, k);
            final FlyweightPackedMapValue v = (FlyweightPackedMapValue) k.createValue();
            if (v.isNew() && batchEmptyValueStart != 0) {
                v.copyRawValue(batchEmptyValueStart);
            }
            long encoded = Map.encodeBatchEntry(r, v.getValueAddress() - heapAddr, v.isNew());
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return heapAddr;
    }

    private long probeBatchFixedSize(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        // Reserve enough heap for the worst case (every row is a new entry) in a single
        // shot so the hot loop below can skip the per-row checkCapacity inside Key.init().
        // Entries are padded to 8 bytes by asNew(); mirror that here.
        final long alignedEntrySize = Bytes.align8b(keySize + valueSize);
        final long requiredBytes = (batchEnd - batchStart) * alignedEntrySize;
        if (kPos + requiredBytes > heapLimit) {
            resize(requiredBytes, kPos);
        }

        final Key k = key;
        long r = batchStart;
        if (keySize == Integer.BYTES) {
            return probeDirectInt(record, mapSink, 0, batchStart, batchEnd, batchAddr);
        }
        if (keySize <= BATCH_KEY_CACHE_MAX_KEY_SIZE && batchEnd - batchStart > BATCH_KEY_CACHE_TRIAL_ROWS) {
            final long[] cache = resetBatchKeyCache();
            final long trialEnd = batchStart + BATCH_KEY_CACHE_TRIAL_ROWS;
            batchKeyCacheHits = 0;
            long prev = -1;
            int repeats = 0;
            for (; r < trialEnd; r++) {
                record.setRowIndex(r);
                k.startAddr = kPos;
                k.appendAddr = kPos;
                mapSink.copy(record, k);
                final long encoded = probeCached(k, cache, r);
                final long offset = Map.decodeBatchOffset(encoded);
                repeats += offset == prev ? 1 : 0;
                prev = offset;
                Unsafe.putLong(batchAddr, encoded);
                batchAddr += Long.BYTES;
            }
            if (batchKeyCacheHits >= BATCH_KEY_CACHE_TRIAL_ROWS / 2 && repeats < BATCH_KEY_CACHE_TRIAL_ROWS - BATCH_KEY_CACHE_TRIAL_ROWS / 8) {
                for (; r < batchEnd; r++) {
                    record.setRowIndex(r);
                    k.startAddr = kPos;
                    k.appendAddr = kPos;
                    mapSink.copy(record, k);
                    Unsafe.putLong(batchAddr, probeCached(k, cache, r));
                    batchAddr += Long.BYTES;
                }
                return heapAddr;
            }
            if (batchKeyCacheHits >= BATCH_KEY_CACHE_TRIAL_ROWS / 2) {
                // nearly every trial row repeated the key before it (a GROUP BY over runs of one
                // group): while the last two rows had the same key, a row's key is compared with it
                // before the hash; on a mix of repeats and changes that branch would mispredict, so
                // the loop above takes those batches
                long last = -1;
                boolean repeating = false;
                for (; r < batchEnd; r++) {
                    record.setRowIndex(r);
                    k.startAddr = kPos;
                    k.appendAddr = kPos;
                    mapSink.copy(record, k);
                    final long encoded;
                    if (repeating && keyEquals(kPos, heapAddr + last - keySize, keySize)) {
                        encoded = Map.encodeBatchEntry(r, last, false);
                    } else {
                        encoded = probeCached(k, cache, r);
                        final long offset = Map.decodeBatchOffset(encoded);
                        repeating = offset == last;
                        last = offset;
                    }
                    Unsafe.putLong(batchAddr, encoded);
                    batchAddr += Long.BYTES;
                }
                return heapAddr;
            }
        }
        for (; r < batchEnd; r++) {
            record.setRowIndex(r);
            // Inline Key.init(): reset startAddr/appendAddr, skip checkCapacity (pre-reserved above).
            // keyOffset is 0 for fixed-size keys.
            k.startAddr = kPos;
            k.appendAddr = kPos;
            mapSink.copy(record, k);
            final FlyweightPackedMapValue v = (FlyweightPackedMapValue) k.createValue();
            if (v.isNew() && batchEmptyValueStart != 0) {
                v.copyRawValue(batchEmptyValueStart);
            }
            long encoded = Map.encodeBatchEntry(r, v.getValueAddress() - heapAddr, v.isNew());
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return heapAddr;
    }

    private long probeBatchVarSize(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        for (long r = batchStart; r < batchEnd; r++) {
            record.setRowIndex(r);
            final MapKey k = withKey();
            mapSink.copy(record, k);
            final FlyweightPackedMapValue v = (FlyweightPackedMapValue) k.createValue();
            if (v.isNew() && batchEmptyValueStart != 0) {
                v.copyRawValue(batchEmptyValueStart);
            }
            // Heap may have been reallocated mid-loop; offsets are invariant under realloc
            // because Unsafe.realloc preserves the relative layout, so we encode against
            // the latest heapAddr and return it as entryBase at the end.
            long encoded = Map.encodeBatchEntry(r, v.getValueAddress() - heapAddr, v.isNew());
            Unsafe.putLong(batchAddr, encoded);
            batchAddr += Long.BYTES;
        }
        return heapAddr;
    }

    private FlyweightPackedMapValue probeReadOnly(Key keyWriter, int index, int hashCodeLo, long keySize, FlyweightPackedMapValue value) {
        long offsetAddr = offsetsAddr + ((long) index << 3);
        // Read offset and hash as a single 64-bit value to reduce memory accesses.
        long slotValue = Unsafe.getLong(offsetAddr);
        int rawOffset = Numbers.decodeLowInt(slotValue);
        while (!isEmptySlot(rawOffset)) {
            int storedHash = Numbers.decodeHighInt(slotValue);
            if (hashCodeLo == storedHash) {
                long offset = decompressOffset(rawOffset);
                if (keyWriter.eq(offset)) {
                    long startAddr = heapAddr + offset;
                    return valueOf(startAddr, startAddr + keyOffset + keySize, false, value);
                }
            }
            index = (index + 1) & mask;
            offsetAddr = offsetsAddr + ((long) index << 3);
            slotValue = Unsafe.getLong(offsetAddr);
            rawOffset = Numbers.decodeLowInt(slotValue);
        }
        return null;
    }

    private void rehash() {
        rehash((long) keyCapacity << 1);
    }

    private void rehash(long newKeyCapacity) {
        if (newKeyCapacity > MAX_SAFE_INT_POW_2) {
            throw CairoException.nonCritical().put("map capacity overflow");
        }
        if (newKeyCapacity <= keyCapacity) {
            return;
        }

        final long newOffsetsAddr = Unsafe.malloc(newKeyCapacity << 3, listMemoryTag, memoryTracker);
        Vect.memset(newOffsetsAddr, newKeyCapacity << 3, 0);
        final int newMask = (int) newKeyCapacity - 1;

        for (int i = 0; i < keyCapacity; i++) {
            // The slot is one 8-byte-aligned unit, so carry it across as a single value: the new
            // table wants the very bytes the old one holds, and neither half needs re-encoding.
            // Layout: [rawOffset (4 bytes) | hashCodeLo (4 bytes)]
            long slotValue = Unsafe.getLong(offsetsAddr + ((long) i << 3));
            if (isEmptySlot(Numbers.decodeLowInt(slotValue))) {
                continue;
            }
            int index = Numbers.decodeHighInt(slotValue) & newMask;

            long newOffsetAddr = newOffsetsAddr + ((long) index << 3);
            // memset zeroed the new table, so emptiness is all the probe needs; it never compares
            // a hash and so never reads the high half.
            while (!isEmptySlot(Unsafe.getInt(newOffsetAddr))) {
                index = (index + 1) & newMask;
                newOffsetAddr = newOffsetsAddr + ((long) index << 3);
            }
            Unsafe.putLong(newOffsetAddr, slotValue);
        }
        Unsafe.free(offsetsAddr, (long) keyCapacity << 3, listMemoryTag, memoryTracker);
        offsetsAddr = newOffsetsAddr;
        mask = newMask;
        free += (int) ((newKeyCapacity - keyCapacity) * loadFactor);
        keyCapacity = (int) newKeyCapacity;
    }

    // Returns delta between new and old heapStart addresses.
    private long resize(long entrySize, long appendAddr) {
        // OrderedMap is the one lazy structure here that does not self-heal a closed heap: every
        // owner calls reopen() first, so growing from heapAddr == 0 is unreachable rather than
        // handled. Assert it, otherwise the realloc would resurrect the key heap while offsetsAddr
        // stayed 0 and probe0 read through a freed address.
        assert heapAddr != 0;
        assert appendAddr >= heapAddr;
        if (nResizes == maxResizes) {
            throw LimitOverflowException.instance().put("limit of ").put(maxResizes).put(" resizes exceeded in FastMap");
        }

        nResizes++;
        final long target = appendAddr + entrySize - heapAddr;
        if (target > maxHeapSize) {
            throw LimitOverflowException.instance().put("limit of ").put(maxHeapSize).put(" memory exceeded in FastMap");
        }
        long kCapacity = (heapLimit - heapAddr) << 1;
        if (kCapacity < target) {
            kCapacity = Numbers.ceilPow2(target);
        }
        // Growth is initialHeapSize * 2^k, with a ceilPow2 jump when one doubling is not enough,
        // while the ceiling sits 16 bytes below 2^35 and so is rarely landed on exactly. Clamp
        // rather than reject: the data we have to fit still does fit, and nothing downstream
        // requires a power-of-two heap. Without the clamp the largest reachable heap is the
        // largest initialHeapSize * 2^k not exceeding the ceiling, stranding part of what
        // compressed offsets can address - a full half of it when the page size is a power of two.
        if (kCapacity > maxHeapSize) {
            kCapacity = maxHeapSize;
        }
        validateHeapAddressable(kCapacity);
        final long oldHeapAddr = heapAddr;
        long kAddr = Unsafe.realloc(oldHeapAddr, heapLimit - oldHeapAddr, kCapacity, heapMemoryTag, memoryTracker);

        // Commit both pointers before anything else can leave the method, so no path ever sees the
        // map describing the block the realloc has already released.
        this.heapAddr = kAddr;
        this.heapLimit = kAddr + kCapacity;

        long delta = kAddr - oldHeapAddr;
        kPos += delta;
        assert kPos > 0;

        return delta;
    }

    private FlyweightPackedMapValue valueOf(long startAddr, long valueAddr, boolean newValue, FlyweightPackedMapValue value) {
        return value.of(startAddr, valueAddr, newValue);
    }

    long keySize() {
        return keySize;
    }

    long valueSize() {
        return valueSize;
    }

    @FunctionalInterface
    private interface MergeFunction {
        void merge(OrderedMap srcMap, MapValueMergeFunction mergeFunc);
    }

    /**
     * Read-only, re-targetable probe over a frozen {@link OrderedMap}, so that many threads can
     * look up keys in one map at the same time. The map's own {@link MapKey} cannot do that: it
     * stages the searched key inside the map's key heap, {@code checkCapacity()} may resize that
     * heap mid-lookup, and the {@code value}/{@code value2}/{@code value3} flyweights the lookup
     * returns are shared by every caller. A view stages the key in a private native buffer and
     * carries its own value flyweight, so two views share nothing but the frozen map they read.
     * <p>
     * The shape is stage once, probe many. {@link #of(OrderedMap)} binds or rebinds the view,
     * {@link #withKey()} starts a fresh key, a {@link RecordSink} copies the key columns in, and
     * {@link #findValue()} looks the key up. Rebinding leaves the staged key and its hash code
     * untouched, so one staged key probes any map that shares the bound key and value layout -
     * what a partitioned build needs; a map with a different layout is rejected.
     * <p>
     * A view reads a map that nothing is mutating: between {@link #of(OrderedMap)} and the last
     * {@link #findValue()} the map must take no put, clear, resize, rehash or close. The view
     * snapshots the heap address, the offset table and the mask when it binds, so a later resize
     * leaves it reading a freed block.
     * <p>
     * The staging buffer keeps its capacity across executions, which keeps a reused view off the
     * allocator. {@link #close()} releases it, and so does a change of memory tracker, since the
     * tracker that charged the buffer has to be the one credited for its release.
     */
    public static final class ProbeView implements MapProbeView {
        private static final long MIN_STAGING_CAPACITY = 64;
        private long appendAddr;
        private long hashCode;
        private int hashCodeLo;
        private long heapAddr;
        private boolean isCommitted;
        // -1 marks a view that has not bound a map yet; a bound view holds the map's 0 or 4.
        private long keyOffset = -1;
        // Set to -1 when the bound key is var-size, mirroring the map's own field.
        private long keySize;
        private int mask;
        @Nullable
        private MemoryTracker memoryTracker;
        private long offsetsAddr;
        private long stagedKeySize;
        private long stagingAddr;
        private long stagingCapacity;
        private long stagingLimit;
        private FlyweightPackedMapValue value;
        private long[] valueOffsets;
        private long valueSize;

        @Override
        public void close() {
            if (stagingAddr != 0) {
                stagingAddr = Unsafe.free(stagingAddr, stagingCapacity, MemoryTag.NATIVE_FAST_MAP, memoryTracker);
            }
            stagingCapacity = 0;
            stagingLimit = 0;
            appendAddr = 0;
            isCommitted = false;
            // Drop the snapshot, so that a probe after close faults instead of reading a block
            // the map may meanwhile have freed. The key and value layout stays, so that a view
            // rebound to a reopened map keeps its value flyweight.
            heapAddr = 0;
            offsetsAddr = 0;
            mask = 0;
        }

        @Override
        public long copyStagedKey(long address) {
            if (!isCommitted) {
                commit();
            }
            Unsafe.copyMemory(stagingAddr + keyOffset, address, stagedKeySize);
            return stagedKeySize;
        }

        /**
         * Looks the staged key up in the bound map and returns its value, or null when the map
         * holds no such key. Commits and hashes the key on the first call after
         * {@link #withKey()}, then reuses both, so probing several maps with one key costs one
         * hash. The returned value is this view's own flyweight and stays valid until the next
         * call.
         */
        @Override
        public MapValue findValue() {
            return lookup(heapAddr, offsetsAddr, mask);
        }

        @Override
        public MapValue findValueIn(Map map) {
            final OrderedMap orderedMap = (OrderedMap) map;
            assert orderedMap.isOpen() && keySize == orderedMap.keySize && valueSize == orderedMap.valueSize
                    && hasSameValueOffsets(orderedMap.valueOffsets) : "map probe view is not bound to this map's layout";
            return lookup(orderedMap.heapAddr, orderedMap.offsetsAddr, orderedMap.mask);
        }

        /**
         * Allocated native bytes, including unused capacity.
         */
        @Override
        public long getSizeInBytes() {
            return stagingCapacity;
        }

        @Override
        public long getStagedKeySize() {
            if (!isCommitted) {
                commit();
            }
            return stagedKeySize;
        }

        @Override
        public long hash() {
            if (!isCommitted) {
                commit();
            }
            return hashCode;
        }

        /**
         * Binds or rebinds this view to an open map and snapshots its lookup state. The first
         * call adopts the map's key and value layout; every later call requires the same layout
         * and leaves the staged key alone, so one key can probe a series of maps.
         */
        public ProbeView of(OrderedMap map) {
            if (!map.isOpen()) {
                throw CairoException.nonCritical().put("map probe view needs an open map");
            }
            ofLayout(map);
            heapAddr = map.heapAddr;
            offsetsAddr = map.offsetsAddr;
            mask = map.mask;
            return this;
        }

        /**
         * Binds this view to a map's key and value layout alone, open or not, so that it stages and
         * hashes keys for a map that does not hold them yet. It keeps no lookup state: a lookup
         * needs {@link #of(OrderedMap)} first. The layout rules of {@link #of(OrderedMap)} apply.
         */
        public ProbeView ofLayout(OrderedMap map) {
            if (keyOffset == -1) {
                keySize = map.keySize;
                keyOffset = map.keyOffset;
                valueSize = map.valueSize;
                valueOffsets = map.valueOffsets;
                value = new FlyweightPackedMapValue(valueSize, valueOffsets);
            } else if (keySize != map.keySize || valueSize != map.valueSize || !hasSameValueOffsets(map.valueOffsets)) {
                throw CairoException.nonCritical().put("map probe view is bound to a different key or value layout");
            }
            if (stagingAddr == 0) {
                primeStaging();
            }
            heapAddr = 0;
            offsetsAddr = 0;
            mask = 0;
            return this;
        }

        @Override
        public void putArray(ArrayView value) {
            requireVarSizeKey();
            final long byteCount = ArrayTypeDriver.getPlainValueSize(value);
            checkCapacity(byteCount);
            final long writtenBytes = ArrayTypeDriver.appendPlainValue(appendAddr, value);
            assert writtenBytes == byteCount;
            appendAddr += byteCount;
        }

        @Override
        public void putBin(BinarySequence value) {
            requireVarSizeKey();
            if (value == null) {
                putVarSizeNull();
            } else {
                final long len = value.length() + 4L;
                if (len > Integer.MAX_VALUE) {
                    throw CairoException.nonCritical().put("binary column is too large");
                }
                checkCapacity(len);
                final int l = (int) (len - Integer.BYTES);
                Unsafe.putInt(appendAddr, l);
                value.copyTo(appendAddr + Integer.BYTES, 0, l);
                appendAddr += len;
            }
        }

        @Override
        public void putBool(boolean value) {
            checkCapacity(1L);
            Unsafe.putByte(appendAddr, (byte) (value ? 1 : 0));
            appendAddr += 1L;
        }

        @Override
        public void putByte(byte value) {
            checkCapacity(1L);
            Unsafe.putByte(appendAddr, value);
            appendAddr += 1L;
        }

        @Override
        public void putChar(char value) {
            checkCapacity(2L);
            Unsafe.putChar(appendAddr, value);
            appendAddr += 2L;
        }

        @Override
        public void putDate(long value) {
            putLong(value);
        }

        @Override
        public void putDecimal128(Decimal128 value) {
            checkCapacity(16L);
            Decimal128.put(value, appendAddr);
            appendAddr += 16L;
        }

        @Override
        public void putDecimal256(Decimal256 value) {
            checkCapacity(32L);
            Decimal256.put(value, appendAddr);
            appendAddr += 32L;
        }

        @Override
        public void putDouble(double value) {
            checkCapacity(8L);
            Unsafe.putDouble(appendAddr, value);
            appendAddr += 8L;
        }

        @Override
        public void putFloat(float value) {
            checkCapacity(4L);
            Unsafe.putFloat(appendAddr, value);
            appendAddr += 4L;
        }

        @Override
        public void putIPv4(int value) {
            putInt(value);
        }

        @Override
        public void putInt(int value) {
            checkCapacity(4L);
            Unsafe.putInt(appendAddr, value);
            appendAddr += 4L;
        }

        @Override
        public void putInterval(Interval interval) {
            checkCapacity(16L);
            Unsafe.putLong(appendAddr, interval.getLo());
            Unsafe.putLong(appendAddr + Long.BYTES, interval.getHi());
            appendAddr += 16L;
        }

        @Override
        public void putLong(long value) {
            checkCapacity(8L);
            Unsafe.putLong(appendAddr, value);
            appendAddr += 8L;
        }

        @Override
        public void putLong128(long lo, long hi) {
            checkCapacity(16L);
            Unsafe.putLong(appendAddr, lo);
            Unsafe.putLong(appendAddr + Long.BYTES, hi);
            appendAddr += 16L;
        }

        @Override
        public void putLong256(Long256 value) {
            putLong256(value.getLong0(), value.getLong1(), value.getLong2(), value.getLong3());
        }

        @Override
        public void putLong256(long l0, long l1, long l2, long l3) {
            checkCapacity(32L);
            Unsafe.putLong(appendAddr, l0);
            Unsafe.putLong(appendAddr + Long.BYTES, l1);
            Unsafe.putLong(appendAddr + Long.BYTES * 2, l2);
            Unsafe.putLong(appendAddr + Long.BYTES * 3, l3);
            appendAddr += 32L;
        }

        @Override
        public void putRecord(Record value) {
            // no-op
        }

        @Override
        public void putShort(short value) {
            checkCapacity(2L);
            Unsafe.putShort(appendAddr, value);
            appendAddr += 2L;
        }

        @Override
        public void putStr(CharSequence value) {
            requireVarSizeKey();
            if (value == null) {
                putVarSizeNull();
                return;
            }
            final int len = value.length();
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = 0; i < len; i++) {
                Unsafe.putChar(appendAddr + ((long) i << 1), value.charAt(i));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putStr(CharSequence value, int lo, int hi) {
            requireVarSizeKey();
            final int len = hi - lo;
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = lo; i < hi; i++) {
                Unsafe.putChar(appendAddr + ((long) (i - lo) << 1), value.charAt(i));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putStrLowerCase(CharSequence value) {
            requireVarSizeKey();
            if (value == null) {
                putVarSizeNull();
                return;
            }
            final int len = value.length();
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = 0; i < len; i++) {
                Unsafe.putChar(appendAddr + ((long) i << 1), Character.toLowerCase(value.charAt(i)));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putStrLowerCase(CharSequence value, int lo, int hi) {
            requireVarSizeKey();
            final int len = hi - lo;
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = lo; i < hi; i++) {
                Unsafe.putChar(appendAddr + ((long) (i - lo) << 1), Character.toLowerCase(value.charAt(i)));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putTimestamp(long value) {
            putLong(value);
        }

        @Override
        public void putVarchar(Utf8Sequence value) {
            requireVarSizeKey();
            final int byteCount = VarcharTypeDriver.getSingleMemValueByteCount(value);
            checkCapacity(byteCount);
            VarcharTypeDriver.appendPlainValue(appendAddr, value, true);
            appendAddr += byteCount;
        }

        /**
         * Binds the tracker that charges the staging buffer. A change releases the buffer under
         * the tracker that charged it and re-primes it at its initial capacity under the new one,
         * so no staged key survives the call.
         */
        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            if (tracker == memoryTracker) {
                return;
            }
            final boolean isPrimed = stagingAddr != 0;
            if (isPrimed) {
                stagingAddr = Unsafe.free(stagingAddr, stagingCapacity, MemoryTag.NATIVE_FAST_MAP, memoryTracker);
                stagingCapacity = 0;
                stagingLimit = 0;
                appendAddr = 0;
                isCommitted = false;
            }
            memoryTracker = tracker;
            if (isPrimed) {
                // Hand the view back whole, at its initial capacity, rather than leave it bound to
                // a map with no buffer to stage into.
                primeStaging();
            }
        }

        @Override
        public void skip(int bytes) {
            checkCapacity(bytes);
            appendAddr += bytes;
        }

        /**
         * Discards the staged key and starts a new one. The view must already be bound.
         */
        @Override
        public ProbeView withKey() {
            assert stagingAddr != 0 : "probe view is not bound to a map";
            reset();
            return this;
        }

        private void checkCapacity(long requiredBytes) {
            if (appendAddr + requiredBytes > stagingLimit) {
                ensureStagingCapacity(appendAddr + requiredBytes - stagingAddr);
            }
        }

        private void commit() {
            if (keySize != -1) {
                assert appendAddr <= stagingAddr + keySize;
                stagedKeySize = keySize;
                hashCode = Hash.hashMem64(stagingAddr, keySize);
            } else {
                stagedKeySize = appendAddr - stagingAddr - keyOffset;
                Unsafe.putInt(stagingAddr, (int) stagedKeySize);
                hashCode = Hash.hashMem64(stagingAddr + keyOffset, stagedKeySize);
            }
            hashCodeLo = Numbers.decodeLowInt(hashCode);
            isCommitted = true;
        }

        private void ensureStagingCapacity(long capacity) {
            if (capacity <= stagingCapacity) {
                return;
            }
            final long newCapacity = Math.max(Numbers.ceilPow2(capacity), MIN_STAGING_CAPACITY);
            final long used = stagingAddr != 0 ? appendAddr - stagingAddr : 0;
            // Commit the pointer only once the realloc has returned, so a breach leaves the view
            // still describing the block it continues to own and close() frees it whole.
            final long newAddr = stagingAddr != 0
                    ? Unsafe.realloc(stagingAddr, stagingCapacity, newCapacity, MemoryTag.NATIVE_FAST_MAP, memoryTracker)
                    : Unsafe.malloc(newCapacity, MemoryTag.NATIVE_FAST_MAP, memoryTracker);
            stagingAddr = newAddr;
            stagingCapacity = newCapacity;
            stagingLimit = newAddr + newCapacity;
            appendAddr = newAddr + used;
        }

        private boolean isStagedKeyEqual(long heap, long offset) {
            final long a = heap + offset;
            if (keySize == -1) {
                // Check the length first.
                if (Unsafe.getInt(a) != Unsafe.getInt(stagingAddr)) {
                    return false;
                }
                return Vect.memeq(a + keyOffset, stagingAddr + keyOffset, stagedKeySize);
            }
            // Fast paths for common small key sizes to avoid Vect.memeq overhead.
            if (keySize == Integer.BYTES) {
                return Unsafe.getInt(a) == Unsafe.getInt(stagingAddr);
            }
            if (keySize == Long.BYTES) {
                return Unsafe.getLong(a) == Unsafe.getLong(stagingAddr);
            }
            return Vect.memeq(a, stagingAddr, keySize);
        }

        // The lookup of findValue(), over the lookup state of the bound map or of another map of its layout.
        private MapValue lookup(long heap, long offsets, int slotMask) {
            if (!isCommitted) {
                commit();
            }
            int index = hashCodeLo & slotMask;
            long offsetAddr = offsets + ((long) index << 3);
            // Read offset and hash as a single 64-bit value to reduce memory accesses.
            long slotValue = Unsafe.getLong(offsetAddr);
            int rawOffset = Numbers.decodeLowInt(slotValue);
            while (!isEmptySlot(rawOffset)) {
                if (hashCodeLo == Numbers.decodeHighInt(slotValue)) {
                    final long offset = decompressOffset(rawOffset);
                    if (isStagedKeyEqual(heap, offset)) {
                        final long startAddr = heap + offset;
                        return value.of(startAddr, startAddr + keyOffset + stagedKeySize, false);
                    }
                }
                index = (index + 1) & slotMask;
                offsetAddr = offsets + ((long) index << 3);
                slotValue = Unsafe.getLong(offsetAddr);
                rawOffset = Numbers.decodeLowInt(slotValue);
            }
            return null;
        }

        private void primeStaging() {
            // A key layout never needs less than the minimum, and a zero-column key needs none at
            // all, so take the floor here rather than let of() hand ensureStagingCapacity a 0.
            ensureStagingCapacity(Math.max(MIN_STAGING_CAPACITY, keySize != -1 ? keyOffset + keySize : 0));
            reset();
        }

        private void putVarSizeNull() {
            checkCapacity(4L);
            Unsafe.putInt(appendAddr, TableUtils.NULL_LEN);
            appendAddr += 4L;
        }

        /**
         * Rejects a var-size column on a fixed-size key layout, as {@link FixedSizeKey} does. One
         * class serves both layouts here, so nothing but this check stands between a miswired sink
         * and a key that silently matches nothing.
         */
        private void requireVarSizeKey() {
            if (keySize != -1) {
                throw new UnsupportedOperationException("var-size put on a fixed-size key layout");
            }
        }

        private void reset() {
            appendAddr = stagingAddr + keyOffset;
            isCommitted = false;
        }

        private boolean hasSameValueOffsets(long[] other) {
            if (valueOffsets == other) {
                return true;
            }
            if (valueOffsets == null || other == null || valueOffsets.length != other.length) {
                return false;
            }
            for (int i = 0, n = valueOffsets.length; i < n; i++) {
                if (valueOffsets[i] != other[i]) {
                    return false;
                }
            }
            return true;
        }
    }

    class FixedSizeKey extends Key {

        @Override
        public long commit() {
            assert appendAddr <= startAddr + keySize;
            return keySize;
        }

        @Override
        public void copyFrom(MapKey srcKey) {
            FixedSizeKey srcFixedKey = (FixedSizeKey) srcKey;
            copyFromRawKey(srcFixedKey.startAddr, keySize);
        }

        @Override
        public void copyFromRawKey(long srcPtr, long srcSize) {
            assert srcSize == keySize;
            Unsafe.copyMemory(srcPtr, appendAddr, srcSize);
            appendAddr += srcSize;
        }

        @Override
        public long hash() {
            return Hash.hashMem64(startAddr, keySize);
        }

        public FixedSizeKey init() {
            super.init();
            checkCapacity(keySize);
            return this;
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
            Unsafe.putByte(appendAddr, (byte) (value ? 1 : 0));
            appendAddr += 1L;
        }

        @Override
        public void putByte(byte value) {
            Unsafe.putByte(appendAddr, value);
            appendAddr += 1L;
        }

        @Override
        public void putChar(char value) {
            Unsafe.putChar(appendAddr, value);
            appendAddr += 2L;
        }

        @Override
        public void putDate(long value) {
            putLong(value);
        }

        @Override
        public void putDecimal128(Decimal128 decimal128) {
            Decimal128.put(decimal128, appendAddr);
            appendAddr += 16L;
        }

        @Override
        public void putDecimal256(Decimal256 decimal256) {
            Decimal256.put(decimal256, appendAddr);
            appendAddr += 32L;
        }

        @Override
        public void putDouble(double value) {
            Unsafe.putDouble(appendAddr, value);
            appendAddr += 8L;
        }

        @Override
        public void putFloat(float value) {
            Unsafe.putFloat(appendAddr, value);
            appendAddr += 4L;
        }

        @Override
        public void putIPv4(int value) {
            putInt(value);
        }

        @Override
        public void putInt(int value) {
            Unsafe.putInt(appendAddr, value);
            appendAddr += 4L;
        }

        @Override
        public void putInterval(Interval interval) {
            Unsafe.putLong(appendAddr, interval.getLo());
            Unsafe.putLong(appendAddr + Long.BYTES, interval.getHi());
            appendAddr += 16L;
        }

        @Override
        public void putLong(long value) {
            Unsafe.putLong(appendAddr, value);
            appendAddr += 8L;
        }

        @Override
        public void putLong128(long lo, long hi) {
            Unsafe.putLong(appendAddr, lo);
            Unsafe.putLong(appendAddr + Long.BYTES, hi);
            appendAddr += 16L;
        }

        @Override
        public void putLong256(Long256 value) {
            Unsafe.putLong(appendAddr, value.getLong0());
            Unsafe.putLong(appendAddr + Long.BYTES, value.getLong1());
            Unsafe.putLong(appendAddr + Long.BYTES * 2, value.getLong2());
            Unsafe.putLong(appendAddr + Long.BYTES * 3, value.getLong3());
            appendAddr += 32L;
        }

        @Override
        public void putLong256(long l0, long l1, long l2, long l3) {
            Unsafe.putLong(appendAddr, l0);
            Unsafe.putLong(appendAddr + Long.BYTES, l1);
            Unsafe.putLong(appendAddr + Long.BYTES * 2, l2);
            Unsafe.putLong(appendAddr + Long.BYTES * 3, l3);
            appendAddr += 32L;
        }

        @Override
        public void putShort(short value) {
            Unsafe.putShort(appendAddr, value);
            appendAddr += 2L;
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
            putLong(value);
        }

        @Override
        public void putVarchar(Utf8Sequence value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void skip(int bytes) {
            appendAddr += bytes;
        }

        @Override
        protected boolean eq(long offset) {
            // Fast paths for common small key sizes to avoid Vect.memeq overhead.
            if (keySize == Integer.BYTES) {
                return Unsafe.getInt(heapAddr + offset) == Unsafe.getInt(startAddr);
            }
            if (keySize == Long.BYTES) {
                return Unsafe.getLong(heapAddr + offset) == Unsafe.getLong(startAddr);
            }
            return Vect.memeq(heapAddr + offset, startAddr, keySize);
        }
    }

    abstract class Key implements MapKey {
        protected long appendAddr;
        protected long startAddr;

        @Override
        public MapValue createValue() {
            long keySize = commit();
            // calculate hash remembering "key" structure
            // [ key size | key block | value block ]
            long hashCode = hash();
            return createValue(keySize, hashCode);
        }

        @Override
        public MapValue createValue(long hashCode) {
            long keySize = commit();
            return createValue(keySize, hashCode);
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

        public Key init() {
            reset();
            return this;
        }

        @Override
        public void put(Record record, RecordSink sink) {
            sink.copy(record, this);
        }

        public abstract void putLong256(long l0, long l1, long l2, long l3);

        @Override
        public void putRecord(Record value) {
            // no-op
        }

        public void reset() {
            startAddr = kPos;
            appendAddr = kPos + keyOffset;
        }

        private MapValue createValue(long keySize, long hashCode) {
            int hashCodeLo = Numbers.decodeLowInt(hashCode);
            int index = hashCodeLo & mask;
            return probe0(this, index, hashCodeLo, keySize, value);
        }

        private MapValue findValue(FlyweightPackedMapValue value) {
            long keySize = commit();
            long hashCode = hash();
            int hashCodeLo = Numbers.decodeLowInt(hashCode);
            int index = hashCodeLo & mask;
            return probeReadOnly(this, index, hashCodeLo, keySize, value);
        }

        protected void checkCapacity(long requiredKeySize) {
            long requiredSize = requiredKeySize + valueSize;
            if (appendAddr + requiredSize > heapLimit) {
                long delta = resize(requiredSize, appendAddr);
                startAddr += delta;
                appendAddr += delta;
            }
        }

        abstract void copyFromRawKey(long srcPtr, long srcSize);

        protected abstract boolean eq(long offset);
    }

    class VarSizeKey extends Key {
        private long len;

        @Override
        public long commit() {
            len = appendAddr - startAddr - keyOffset;
            Unsafe.putInt(startAddr, (int) len);
            return len;
        }

        @Override
        public void copyFrom(MapKey srcKey) {
            VarSizeKey srcVarKey = (VarSizeKey) srcKey;
            copyFromRawKey(srcVarKey.startAddr + keyOffset, srcVarKey.len);
        }

        @Override
        public void copyFromRawKey(long srcPtr, long srcSize) {
            checkCapacity(srcSize);
            Unsafe.copyMemory(srcPtr, appendAddr, srcSize);
            appendAddr += srcSize;
        }

        @Override
        public long hash() {
            return Hash.hashMem64(startAddr + keyOffset, len);
        }

        @Override
        public void putArray(ArrayView value) {
            long byteCount = ArrayTypeDriver.getPlainValueSize(value);
            checkCapacity(byteCount);
            long writtenBytes = ArrayTypeDriver.appendPlainValue(appendAddr, value);
            assert writtenBytes == byteCount;
            appendAddr += byteCount;
        }

        @Override
        public void putBin(BinarySequence value) {
            if (value == null) {
                putVarSizeNull();
            } else {
                long len = value.length() + 4L;
                if (len > Integer.MAX_VALUE) {
                    throw CairoException.nonCritical().put("binary column is too large");
                }

                checkCapacity((int) len);
                int l = (int) (len - Integer.BYTES);
                Unsafe.putInt(appendAddr, l);
                value.copyTo(appendAddr + Integer.BYTES, 0, l);
                appendAddr += len;
            }
        }

        @Override
        public void putBool(boolean value) {
            checkCapacity(1L);
            Unsafe.putByte(appendAddr, (byte) (value ? 1 : 0));
            appendAddr += 1;
        }

        @Override
        public void putByte(byte value) {
            checkCapacity(1L);
            Unsafe.putByte(appendAddr, value);
            appendAddr += 1L;
        }

        @Override
        public void putChar(char value) {
            checkCapacity(2L);
            Unsafe.putChar(appendAddr, value);
            appendAddr += 2L;
        }

        @Override
        public void putDate(long value) {
            putLong(value);
        }

        @Override
        public void putDecimal128(Decimal128 decimal128) {
            checkCapacity(16L);
            Decimal128.put(decimal128, appendAddr);
            appendAddr += 16L;
        }

        @Override
        public void putDecimal256(Decimal256 decimal256) {
            checkCapacity(32L);
            Decimal256.put(decimal256, appendAddr);
            appendAddr += 32L;
        }

        @Override
        public void putDouble(double value) {
            checkCapacity(8L);
            Unsafe.putDouble(appendAddr, value);
            appendAddr += 8L;
        }

        @Override
        public void putFloat(float value) {
            checkCapacity(4L);
            Unsafe.putFloat(appendAddr, value);
            appendAddr += 4L;
        }

        @Override
        public void putIPv4(int value) {
            putInt(value);
        }

        @Override
        public void putInt(int value) {
            checkCapacity(4L);
            Unsafe.putInt(appendAddr, value);
            appendAddr += 4L;
        }

        @Override
        public void putInterval(Interval interval) {
            checkCapacity(16L);
            Unsafe.putLong(appendAddr, interval.getLo());
            Unsafe.putLong(appendAddr + Long.BYTES, interval.getHi());
            appendAddr += 16L;
        }

        @Override
        public void putLong(long value) {
            checkCapacity(8L);
            Unsafe.putLong(appendAddr, value);
            appendAddr += 8L;
        }

        @Override
        public void putLong128(long lo, long hi) {
            checkCapacity(16L);
            Unsafe.putLong(appendAddr, lo);
            Unsafe.putLong(appendAddr + Long.BYTES, hi);
            appendAddr += 16L;
        }

        @Override
        public void putLong256(Long256 value) {
            checkCapacity(32L);
            Unsafe.putLong(appendAddr, value.getLong0());
            Unsafe.putLong(appendAddr + Long.BYTES, value.getLong1());
            Unsafe.putLong(appendAddr + Long.BYTES * 2, value.getLong2());
            Unsafe.putLong(appendAddr + Long.BYTES * 3, value.getLong3());
            appendAddr += 32L;
        }

        @Override
        public void putLong256(long l0, long l1, long l2, long l3) {
            checkCapacity(32L);
            Unsafe.putLong(appendAddr, l0);
            Unsafe.putLong(appendAddr + Long.BYTES, l1);
            Unsafe.putLong(appendAddr + Long.BYTES * 2, l2);
            Unsafe.putLong(appendAddr + Long.BYTES * 3, l3);
            appendAddr += 32L;
        }

        @Override
        public void putShort(short value) {
            checkCapacity(2L);
            Unsafe.putShort(appendAddr, value);
            appendAddr += 2L;
        }

        @Override
        public void putStr(CharSequence value) {
            if (value == null) {
                putVarSizeNull();
                return;
            }

            int len = value.length();
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = 0; i < len; i++) {
                Unsafe.putChar(appendAddr + ((long) i << 1), value.charAt(i));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putStr(CharSequence value, int lo, int hi) {
            int len = hi - lo;
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = lo; i < hi; i++) {
                Unsafe.putChar(appendAddr + ((long) (i - lo) << 1), value.charAt(i));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putStrLowerCase(CharSequence value) {
            if (value == null) {
                putVarSizeNull();
                return;
            }

            int len = value.length();
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = 0; i < len; i++) {
                Unsafe.putChar(appendAddr + ((long) i << 1), Character.toLowerCase(value.charAt(i)));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putStrLowerCase(CharSequence value, int lo, int hi) {
            int len = hi - lo;
            checkCapacity(((long) len << 1) + 4L);
            Unsafe.putInt(appendAddr, len);
            appendAddr += 4L;
            for (int i = lo; i < hi; i++) {
                Unsafe.putChar(appendAddr + ((long) (i - lo) << 1), Character.toLowerCase(value.charAt(i)));
            }
            appendAddr += (long) len << 1;
        }

        @Override
        public void putTimestamp(long value) {
            putLong(value);
        }

        @Override
        public void putVarchar(Utf8Sequence value) {
            int byteCount = VarcharTypeDriver.getSingleMemValueByteCount(value);
            checkCapacity(byteCount);
            VarcharTypeDriver.appendPlainValue(appendAddr, value, true);
            appendAddr += byteCount;
        }

        @Override
        public void skip(int bytes) {
            checkCapacity(bytes);
            appendAddr += bytes;
        }

        private void putVarSizeNull() {
            checkCapacity(4L);
            Unsafe.putInt(appendAddr, TableUtils.NULL_LEN);
            appendAddr += 4L;
        }

        @Override
        protected boolean eq(long offset) {
            long a = heapAddr + offset;
            long b = startAddr;
            // Check the length first.
            if (Unsafe.getInt(a) != Unsafe.getInt(b)) {
                return false;
            }
            return Vect.memeq(a + keyOffset, b + keyOffset, len);
        }
    }
}
