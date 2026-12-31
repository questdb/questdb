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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.griffin.batch.kernel.NativeKeyRows;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The rows that an index read selects among rows of the frame that a driver claimed, in the order of the read. A
 * {@code begin} call says where they come from, and {@link #next} lists them:
 * <ul>
 * <li>the keys of a bitmap index, which the kernel reads, see {@link NativeKeyRows};
 * <li>one key of a posting index, whose cursor decodes blocks of rows; several keys, which the kernel puts in order;
 * <li>the cursor of a key that the caller opened;
 * <li>the symbols of the rows, which the kernel compares with the keys;
 * <li>rows that the caller lists, which the kernel puts in order.
 * </ul>
 * An execution takes the memory with the first rows that need it.
 */
final class KeyRows implements QuietCloseable {
    private static final int INSERTION_SORT_LIMIT = 32;
    // rows on their way to the kernel
    private final DirectIntList list = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final PostingCursor posting;
    // the rows of one key, or null for those that the kernel lists
    private @Nullable RowCursor cursor;
    // the row of the partition that is row 0 of the frame, for a reader
    private long indexRowLo;
    // the Rust object, which starts with the span that it reads
    private long kernel;
    // whether sortedHeap holds sorted rows directly (bypassing NativeKeyRows and native list for small row sets)
    private boolean isSortedList;
    private int keyHi;
    private int keyLo;
    private DirectIntList keys;
    private int listPos;
    private @Nullable int[] sortedHeap;
    private int sortedHeapSize;
    // the posting index of several keys, whose rows the kernel takes window by window, or null
    private @Nullable AbstractPostingIndexReader reader;
    // the first row of the frame that the cursor reads, from which it counts its rows
    private int rowLo;
    private @Nullable MemoryTracker tracker;

    KeyRows(PostingCursor posting) {
        this.posting = posting;
    }

    @Override
    public void close() {
        cursor = null;
        keys = null;
        reader = null;
        isSortedList = false;
        listPos = 0;
        sortedHeapSize = 0;
        if (kernel != 0) {
            NativeKeyRows.destroy(kernel);
            kernel = 0;
        }
        list.close();
    }

    /**
     * Begins the rows {@code [lo, hi)} of the frame that have one of keys {@code [keyLo, keyHi)} of {@code keys} in
     * {@code index}.
     */
    void beginBitmap(BitmapSnapshot index, DirectIntList keys, int keyLo, int keyHi, int lo, int hi, boolean isBackward) {
        beginSpan(lo, hi, isBackward);
        index.describe(kernel);
        final int keyCount = keyHi - keyLo;
        putKeys(keys.getAddress() + ((long) keyLo << 2), keyCount);
        long found = 0;
        long deadline = Long.MIN_VALUE;
        while (true) {
            final long reached = NativeKeyRows.beginIndex(kernel);
            if (reached == keyCount) {
                return;
            }
            deadline = index.awaitWriter(reached > found ? Long.MIN_VALUE : deadline);
            found = reached;
        }
    }

    /**
     * Begins the rows of {@code cursor}, the rows of the frame that have one key, which the caller closes.
     */
    void beginCursor(RowCursor cursor) {
        this.cursor = cursor;
        this.isSortedList = false;
        this.listPos = 0;
        rowLo = 0;
    }

    /**
     * Begins the newest row of a single key in {@code reader} using the single-row fast path.
     */
    void beginPostingLast(AbstractPostingIndexReader reader, int key, long indexRowLo, int hi) {
        cursor = posting.ofLast(reader, key, indexRowLo, indexRowLo + hi - 1, null);
        isSortedList = false;
        listPos = 0;
        sortedHeapSize = 0;
        rowLo = 0;
    }

    /**
     * Begins the rows of a single key in {@code reader}.
     */
    void beginPostingKey(AbstractPostingIndexReader reader, int key, long indexRowLo, int lo, int hi) {
        cursor = posting.of(reader, key, indexRowLo + lo, indexRowLo + hi - 1, null);
        isSortedList = false;
        listPos = 0;
        rowLo = lo;
    }

    /**
     * Begins the rows {@code [lo, hi)} of the frame that have one of keys {@code [keyLo, keyHi)} of {@code keys} in
     * {@code reader}, the frozen reader, of the direction of the read, of the partition whose row {@code indexRowLo} is row 0
     * of the frame.
     */
    void beginPosting(AbstractPostingIndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, int lo, int hi, boolean isBackward) {
        if (keyHi - keyLo == 1) {
            cursor = posting.of(reader, keys.get(keyLo), indexRowLo + lo, indexRowLo + hi - 1, null);
            isSortedList = false;
            listPos = 0;
            rowLo = lo;
            return;
        }
        beginSpan(lo, hi, isBackward);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_KEY_COUNT_OFFSET, keyHi - keyLo);
        NativeKeyRows.beginWindows(kernel);
        this.reader = reader;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
    }

    /**
     * As {@link #beginPosting}, through a reader that a single thread at a time may use: it reads every row now.
     */
    void beginReader(IndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, int lo, int hi, boolean isBackward) {
        beginMarks(lo, hi, isBackward);
        for (int i = keyLo; i < keyHi; i++) {
            try (RowCursor rows = reader.getCursor(keys.get(i), indexRowLo + lo, indexRowLo + hi - 1)) {
                add(rows, lo);
            }
        }
        mark(list);
    }

    /**
     * Begins {@code count} rows from {@code rows} (below {@code hi}) in order without native allocations.
     */
    void beginRows(int[] rows, int count, int hi, boolean isBackward) {
        if (count > INSERTION_SORT_LIMIT) {
            beginMarks(0, hi, isBackward);
            list.clear();
            list.ensureCapacity(count);
            for (int i = 0; i < count; i++) {
                final int row = rows[i];
                if (row >= 0 && row < hi) {
                    list.add(row);
                }
            }
            mark(list);
            return;
        }
        final int[] dst = prepareSortedHeap(count);
        int out = 0;
        for (int i = 0; i < count; i++) {
            final int row = rows[i];
            if (row >= 0 && row < hi) {
                out = insertSorted(dst, out, row, isBackward);
            }
        }
        sortedHeapSize = out;
    }

    /**
     * Begins {@code rows}, rows of the frame below {@code hi} in any order, which it takes out of the list.
     */
    void beginRows(DirectIntList rows, int hi, boolean isBackward) {
        final long count = rows.size();
        if (count <= INSERTION_SORT_LIMIT) {
            final int n = (int) count;
            final int[] dst = prepareSortedHeap(n);
            if (n > 0) {
                final long src = rows.getAddress();
                int out = 0;
                for (int i = 0; i < n; i++) {
                    final int row = Unsafe.getInt(src + ((long) i << 2));
                    if (row >= 0 && row < hi) {
                        out = insertSorted(dst, out, row, isBackward);
                    }
                }
                sortedHeapSize = out;
                rows.clear();
            }
            return;
        }
        beginMarks(0, hi, isBackward);
        mark(rows);
    }

    /**
     * Begins the rows {@code [lo, hi)} of the frame whose symbol, an INT at {@code symbols} for each row of the frame, or
     * NULL for all where that is 0, is one of {@code keys}, which have a bit each in {@code bits} if they are more than
     * {@link NativeKeyRows#MAX_COMPARED_KEYS}.
     */
    void beginSymbols(long symbols, DirectIntList keys, DirectLongList bits, int lo, int hi, boolean isBackward) {
        beginSymbols(symbols, keys, 0, (int) keys.size(), bits, lo, hi, isBackward);
    }

    void beginSymbols(long symbols, DirectIntList keys, int keyLo, int keyHi, DirectLongList bits, int lo, int hi, boolean isBackward) {
        beginSpan(lo, hi, isBackward);
        final int keyCount = keyHi - keyLo;
        putKeys(keyCount > 0 ? keys.getAddress() + ((long) keyLo << 2) : 0, keyCount);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_SYMBOLS_OFFSET, symbols);
        final boolean useBits = keyCount > NativeKeyRows.MAX_COMPARED_KEYS;
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_BITS_OFFSET, useBits ? bits.getAddress() : 0);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_BITS_SIZE_OFFSET, useBits ? bits.size() : 0);
        NativeKeyRows.beginSymbols(kernel);
    }

    /**
     * Adds the next rows, at most {@code limit}, to {@code rows}, and returns whether more may follow.
     */
    boolean next(DirectIntList rows, int limit) {
        if (isSortedList) {
            final int remaining = sortedHeapSize - listPos;
            final int count = Math.min(limit, remaining);
            if (count > 0) {
                rows.ensureCapacity(count);
                final long dst = rows.getAddress() + (rows.size() << 2);
                final int[] src = sortedHeap;
                for (int i = 0; i < count; i++) {
                    Unsafe.putInt(dst + ((long) i << 2), src[listPos + i]);
                }
                rows.setPos(rows.size() + count);
                listPos += count;
            }
            return listPos < sortedHeapSize;
        }
        while (limit > 0) {
            final int count = Math.min(limit, BatchRuntime.BATCH_ROW_COUNT);
            rows.ensureCapacity(count);
            final long address = rows.getAddress() + (rows.size() << 2);
            final long added = cursor != null ? cursor.nextRows(address, count, rowLo) : nextInOrder(address, count);
            rows.setPos(rows.size() + added);
            if (added < count) {
                return false;
            }
            limit -= count;
        }
        return true;
    }

    void open(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
        list.setMemoryTracker(tracker);
    }

    /**
     * The empty list of the rows that {@link #sort} puts in order, which the caller fills.
     */
    DirectIntList beginSort() {
        isSortedList = false;
        listPos = 0;
        sortedHeapSize = 0;
        list.clear();
        return list;
    }

    /**
     * Writes the rows of the list that {@link #beginSort} gave, rows {@code [lo, hi)} of the frame, to {@code rows} in the
     * order of the read, and the place that each of them had in the list to {@code places}.
     */
    void sort(DirectIntList rows, DirectIntList places, int lo, int hi, boolean isBackward) {
        final long count = list.size();
        rows.clear();
        places.clear();
        if (count > 0) {
            rows.ensureCapacity(count);
            places.ensureCapacity(count);
            if (count == 1) {
                rows.add(list.get(0));
                places.add(0);
                list.clear();
                return;
            }
            if (count <= INSERTION_SORT_LIMIT) {
                final int n = (int) count;
                final long src = list.getAddress();
                final long dstRows = rows.getAddress();
                final long dstPlaces = places.getAddress();
                for (int i = 0; i < n; i++) {
                    final int row = Unsafe.getInt(src + ((long) i << 2));
                    int j = i;
                    if (isBackward) {
                        while (j > 0) {
                            final int prev = Unsafe.getInt(dstRows + ((long) (j - 1) << 2));
                            if (prev >= row) {
                                break;
                            }
                            Unsafe.putInt(dstRows + ((long) j << 2), prev);
                            Unsafe.putInt(dstPlaces + ((long) j << 2), Unsafe.getInt(dstPlaces + ((long) (j - 1) << 2)));
                            j--;
                        }
                    } else {
                        while (j > 0) {
                            final int prev = Unsafe.getInt(dstRows + ((long) (j - 1) << 2));
                            if (prev <= row) {
                                break;
                            }
                            Unsafe.putInt(dstRows + ((long) j << 2), prev);
                            Unsafe.putInt(dstPlaces + ((long) j << 2), Unsafe.getInt(dstPlaces + ((long) (j - 1) << 2)));
                            j--;
                        }
                    }
                    Unsafe.putInt(dstRows + ((long) j << 2), row);
                    Unsafe.putInt(dstPlaces + ((long) j << 2), i);
                }
                rows.setPos(count);
                places.setPos(count);
                list.clear();
                return;
            }
            beginSpan(lo, hi, isBackward);
            NativeKeyRows.sort(kernel, list.getAddress(), count, rows.getAddress(), places.getAddress());
            rows.setPos(count);
            places.setPos(count);
            list.clear();
        }
    }

    private static int insertSorted(int[] dst, int out, int row, boolean isBackward) {
        int j = out;
        if (isBackward) {
            while (j > 0 && dst[j - 1] < row) {
                j--;
            }
        } else {
            while (j > 0 && dst[j - 1] > row) {
                j--;
            }
        }
        if (j > 0 && dst[j - 1] == row) {
            return out;
        }
        for (int k = out; k > j; k--) {
            dst[k] = dst[k - 1];
        }
        dst[j] = row;
        return out + 1;
    }

    private int[] prepareSortedHeap(int count) {
        cursor = null;
        reader = null;
        isSortedList = true;
        listPos = 0;
        sortedHeapSize = 0;
        if (count > 0 && (sortedHeap == null || sortedHeap.length < count)) {
            sortedHeap = new int[Math.max(16, count)];
        }
        return sortedHeap;
    }

    private void add(RowCursor rows, int rowOffset) {
        int count;
        int added;
        do {
            if (list.size() == BatchRuntime.BATCH_ROW_COUNT) {
                mark(list);
            }
            count = BatchRuntime.BATCH_ROW_COUNT - (int) list.size();
            list.ensureCapacity(count);
            added = rows.nextRows(list.getAddress() + (list.size() << 2), count, rowOffset);
            list.setPos(list.size() + added);
        } while (added == count);
    }

    private void beginMarks(int lo, int hi, boolean isBackward) {
        beginSpan(lo, hi, isBackward);
        NativeKeyRows.beginMarks(kernel);
    }

    private void beginSpan(int lo, int hi, boolean isBackward) {
        cursor = null;
        reader = null;
        isSortedList = false;
        listPos = 0;
        sortedHeapSize = 0;
        if (kernel == 0) {
            kernel = NativeKeyRows.create(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker));
        }
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_FIRST_OFFSET, 0);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_START_ROW_OFFSET, lo);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_END_ROW_OFFSET, hi);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_IS_BACKWARD_OFFSET, isBackward ? 1 : 0);
    }

    /**
     * Gives the kernel the rows of the keys in the next window of the span, or returns false after the last one.
     */
    private boolean fillWindow() {
        final long window = NativeKeyRows.nextWindow(kernel);
        if (window == 0) {
            return false;
        }
        final int lo = Numbers.decodeLowInt(window);
        final int hi = Numbers.decodeHighInt(window);
        for (int i = keyLo; i < keyHi; i++) {
            add(posting.of(reader, keys.get(i), indexRowLo + lo, indexRowLo + hi - 1, null), lo);
        }
        mark(list);
        return true;
    }

    private void mark(DirectIntList rows) {
        if (rows.size() > 0) {
            NativeKeyRows.mark(kernel, rows.getAddress(), rows.size());
            rows.clear();
        }
    }

    /**
     * Writes the next rows that the kernel put in order to {@code address}, and returns their number: fewer than
     * {@code count} only with the last ones.
     */
    private long nextInOrder(long address, int count) {
        long added = NativeKeyRows.next(kernel, address, count);
        while (added < count && reader != null && fillWindow()) {
            added += NativeKeyRows.next(kernel, address + (added << 2), count - added);
        }
        return added;
    }

    private void putKeys(long keys, long keyCount) {
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_KEYS_OFFSET, keys);
        Unsafe.putLong(kernel + NativeKeyRows.SPAN_KEY_COUNT_OFFSET, keyCount);
    }
}
