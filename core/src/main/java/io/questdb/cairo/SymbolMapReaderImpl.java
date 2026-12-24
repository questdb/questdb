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

package io.questdb.cairo;

import io.questdb.cairo.idx.ConcurrentBitmapIndexFwdReader;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.FilesFacade;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.Transient;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.TableUtils.charFileName;
import static io.questdb.cairo.TableUtils.offsetFileName;

public class SymbolMapReaderImpl implements Closeable, SymbolMapReader {
    /**
     * Reads that a view takes straight from the symbol files once the shared cache has stopped admitting
     * values, before it looks the cache up again and asks whether it can resume. The lookup alone starts with
     * a volatile read, which keeps the file reads from starting early and slows every read of a stopped
     * cache down. Until then the view reads keys from the files even when the cache loaded them before it
     * stopped.
     */
    public static final int STOPPED_CACHE_SKIPPED_LOADS = 1024;
    // Counts the sorts of the symbol keys by their values, see sortNewKeys(). Off by default; a test turns it on
    // around the queries it measures.
    @TestOnly
    public static boolean isKeySortCounterEnabled = false;
    @TestOnly
    public static final AtomicLong testKeySorts = new AtomicLong();
    private static final int INSERTION_SORT_THRESHOLD = 16;
    private static final Log LOG = LogFactory.getLog(SymbolMapReaderImpl.class);
    private static final VarHandle VALUE_HASH = MethodHandles.arrayElementVarHandle(long[].class);
    private static final int VALUE_HASHES_SIZE = 1024;
    private final AtomicReference<SymbolMapCachePool> cachePool = new AtomicReference<>();
    private final MemoryCMR charMem = Vm.getCMRInstance();
    private final StringSink columnNameSink = new StringSink();
    private final ConcurrentBitmapIndexFwdReader indexReader = new ConcurrentBitmapIndexFwdReader();
    // keyOf() must not rebind the valueOf() flyweight supplied by its caller.
    private final DirectString keyOfView = new DirectString();
    // The left runs of keys that a sort of the symbol keys merges, freed once the sort ends, see sortNewKeys().
    private final DirectIntList mergedKeys = new DirectIntList(0, MemoryTag.NATIVE_TABLE_READER, true);
    private final MemoryCMR offsetMem = Vm.getCMRInstance();
    private final SymbolTableView ownView = new SymbolTableView();
    private final Path path = new Path();
    // The keys of the first sortedKeyCount symbols in the order of their values, see sortNewKeys().
    private final DirectIntList sortedKeys = new DirectIntList(0, MemoryTag.NATIVE_TABLE_READER, true);
    // The views of the symbol values that the sort compares, which leave the cache of the symbol values as it is.
    private final DirectString sortViewA = new DirectString();
    private final DirectString sortViewB = new DirectString();
    private SymbolMapCachePool.Entry cacheEntry;
    private boolean cached;
    private long columnNameTxn;
    private CairoConfiguration configuration;
    private long dataVersion = -1;
    private int maxHash;
    private long maxOffset;
    private boolean nullValue;
    private int sortedKeyCount;
    private int symbolCapacity;
    private int symbolCount;
    private long symbolTableGeneration;
    private int tableId = -1;
    private long truncateVersion;
    // Hashes of cached values, one (key + 1) << 32 | hash entry per slot, which every view of this reader
    // shares across queries. of() clears them on a generation change, while no query uses the reader. A slot
    // keeps the first key that fills it, so workers write each slot once rather than rewrite cache lines that
    // other workers read.
    private long[] valueHashes;

    public SymbolMapReaderImpl() {
    }

    public SymbolMapReaderImpl(
            CairoConfiguration configuration,
            @Transient Utf8Sequence pathToTableDir,
            @Transient CharSequence columnName,
            long columnNameTxn,
            int symbolCount
    ) {
        of(configuration, pathToTableDir, columnName, columnNameTxn, symbolCount);
    }

    public SymbolMapReaderImpl(
            CairoConfiguration configuration,
            @Transient Utf8Sequence pathToTableDir,
            @Transient CharSequence columnName,
            long columnNameTxn,
            int symbolCount,
            @Nullable SymbolMapCachePool cachePool,
            long truncateVersion
    ) {
        of(configuration, pathToTableDir, columnName, columnNameTxn, symbolCount, cachePool, truncateVersion, -1, -1);
    }

    public SymbolMapReaderImpl(
            CairoConfiguration configuration,
            @Transient Utf8Sequence pathToTableDir,
            @Transient CharSequence columnName,
            long columnNameTxn,
            int symbolCount,
            @Nullable SymbolMapCachePool cachePool,
            long truncateVersion,
            long dataVersion,
            int tableId
    ) {
        of(configuration, pathToTableDir, columnName, columnNameTxn, symbolCount, cachePool, truncateVersion, dataVersion, tableId);
    }

    /**
     * Returns the reader whose dictionary a view from {@link #newSymbolTableView()} reads, or null when the symbol
     * table is no such view.
     */
    public static @Nullable SymbolMapReaderImpl getViewedReader(SymbolTable symbolTable) {
        return symbolTable instanceof SymbolTableView view ? view.getReader() : null;
    }

    /**
     * Returns true when {@code view} came from {@link #newSymbolTableView()} of the reader that
     * {@code symbolTable} reads, unwrapping any {@link NullIncludingSymbolTable} wrappers on
     * either side. Null-inclusion wrapper asymmetry between {@code view} and {@code symbolTable}
     * is intentionally ignored here — this checks only backing reader identity. A view reads its
     * reader's current state on every call, so a caller can keep it across executions for as long
     * as its symbol table stays on the same reader, and create a new one only when the reader
     * changes.
     */
    public static boolean isViewOfSameReader(@Nullable SymbolTable view, @Nullable SymbolTable symbolTable) {
        SymbolTable unwrappedView = view;
        while (unwrappedView instanceof NullIncludingSymbolTable wrapped) {
            unwrappedView = wrapped.getDelegate();
        }
        final SymbolMapReaderImpl reader = getViewedReader(unwrappedView);
        if (reader == null || symbolTable == null) {
            return false;
        }
        SymbolTable target = symbolTable;
        while (target instanceof NullIncludingSymbolTable wrapped) {
            target = wrapped.getDelegate();
        }
        return reader == target.getBackingSymbolMapReader();
    }

    @Override
    public void close() {
        Misc.free(indexReader);
        Misc.free(charMem);
        Misc.free(sortedKeys);
        Misc.free(mergedKeys);
        sortedKeyCount = 0;
        releaseCache();
        long fd = offsetMem.getFd();
        Misc.free(offsetMem);
        Misc.free(path);
        LOG.debug().$("closed [fd=").$(fd).$(']').$();
    }

    @Override
    public boolean containsNullValue() {
        return nullValue;
    }

    @TestOnly
    public long getCacheAllocatedBytes() {
        return cacheEntry == null ? 0 : cacheEntry.getSegments().allocatedBytes();
    }

    @TestOnly
    public int getCacheSize() {
        return cacheEntry == null ? 0 : cacheEntry.getSegments().size();
    }

    @Override
    public void copySortedKeysTo(DirectIntList keys) {
        sortNewKeys();
        for (int i = 0; i < symbolCount; i++) {
            keys.add(sortedKeys.get(i));
        }
    }

    /**
     * Sorts the keys of the symbols that the reader gained since it sorted them last, merges them into the order it
     * keeps, and adds the keys in that order to the list. The reader drops the order when an existing key may come to
     * resolve to another value: when it opens the symbol map anew, see {@link #of}, or its symbol count shrinks. A
     * table reader serves one query at a time, which reads the order on the thread that owns the cursor; the views of
     * {@link #newSymbolTableView()} that parallel workers read do not reach it.
     */
    @Override
    public void copySortedKeysTo(IntList keys) {
        sortNewKeys();
        for (int i = 0; i < symbolCount; i++) {
            keys.add(sortedKeys.get(i));
        }
    }

    public CharSequence getColumnName() {
        return columnNameSink;
    }

    public long getColumnNameTxn() {
        return columnNameTxn;
    }

    /**
     * Returns the data version of the table whose reader opened this symbol map, or -1 when no table reader
     * opened it. A TRUNCATE that removes rows or symbol values moves it, and so does FORCE DROP PARTITION of
     * every remaining partition; DROP, DETACH and ATTACH PARTITION and TTL eviction otherwise leave it as it is.
     * Only a TRUNCATE that removes symbol values gives an existing key another value without a new column name
     * txn, so the keys of one table directory, column name and column name txn keep their values for as long
     * as the data version stays.
     */
    public long getDataVersion() {
        return dataVersion;
    }

    @Override
    public int getSymbolCapacity() {
        return symbolCapacity;
    }

    @Override
    public int getSymbolCount() {
        return symbolCount;
    }

    @Override
    public long getSymbolTableGeneration() {
        return symbolTableGeneration;
    }

    @Override
    public MemoryR getSymbolOffsetsColumn() {
        return offsetMem;
    }

    @Override
    public MemoryR getSymbolValuesColumn() {
        return charMem;
    }

    public Utf8Sequence getTableDir() {
        return path;
    }

    public int getTableId() {
        return tableId;
    }

    @TestOnly
    public boolean hasValueHash(int key) {
        final long[] hashes = valueHashes;
        return hashes != null && (int) (hashes[key & (VALUE_HASHES_SIZE - 1)] >>> 32) == key + 1;
    }

    @Override
    public boolean isCached() {
        return cached;
    }

    @Override
    public boolean isDeleted() {
        return offsetMem.isDeleted();
    }

    @Override
    public int keyOf(CharSequence value) {
        if (value != null) {
            int hash = Hash.boundedHash(value, maxHash);
            try (RowCursor cursor = indexReader.getCursor(hash, 0, maxOffset - Long.BYTES)) {
                while (cursor.hasNext()) {
                    final long offsetOffset = cursor.next();
                    if (Chars.equals(value, charMem.getStr(offsetMem.getLong(offsetOffset), keyOfView))) {
                        return SymbolMapWriter.offsetToKey(offsetOffset);
                    }
                }
            }
            return SymbolTable.VALUE_NOT_FOUND;
        }
        return SymbolTable.VALUE_IS_NULL;
    }

    @Override
    public int keyOf(CharSequence value, int cachedKey) {
        if (value == null) {
            return SymbolTable.VALUE_IS_NULL;
        }
        if (Chars.equalsNc(value, valueOf(cachedKey, keyOfView))) {
            return cachedKey;
        }
        return keyOf(value);
    }

    public boolean needsReopen(long columnNameTxn) {
        return this.columnNameTxn != columnNameTxn;
    }

    public boolean needsReopen(long columnNameTxn, long truncateVersion) {
        return this.columnNameTxn != columnNameTxn
                || this.truncateVersion != truncateVersion
                || cached != offsetMem.getBool(SymbolMapWriter.HEADER_CACHE_ENABLED);
    }

    public StaticSymbolTable newSymbolTableView() {
        return new SymbolTableView();
    }

    public void of(
            CairoConfiguration configuration,
            @Transient Utf8Sequence pathToTableDir,
            @Transient CharSequence columnName,
            long columnNameTxn,
            int symbolCount
    ) {
        of(configuration, pathToTableDir, columnName, columnNameTxn, symbolCount, null, 0);
    }

    public void of(
            CairoConfiguration configuration,
            @Transient Utf8Sequence pathToTableDir,
            @Transient CharSequence columnName,
            long columnNameTxn,
            int symbolCount,
            @Nullable SymbolMapCachePool cachePool,
            long truncateVersion
    ) {
        of(configuration, pathToTableDir, columnName, columnNameTxn, symbolCount, cachePool, truncateVersion, -1, -1);
    }

    public void of(
            CairoConfiguration configuration,
            @Transient Utf8Sequence pathToTableDir,
            @Transient CharSequence columnName,
            long columnNameTxn,
            int symbolCount,
            @Nullable SymbolMapCachePool cachePool,
            long truncateVersion,
            long dataVersion,
            int tableId
    ) {
        releaseCache();
        final FilesFacade ff = configuration.getFilesFacade();
        this.configuration = configuration;
        this.path.of(pathToTableDir);
        this.columnNameSink.clear();
        this.columnNameSink.put(columnName);
        this.columnNameTxn = columnNameTxn;
        this.symbolCount = symbolCount;
        this.dataVersion = dataVersion;
        this.tableId = tableId;
        this.truncateVersion = truncateVersion;
        this.maxOffset = SymbolMapWriter.keyToOffset(symbolCount);
        final int plen = path.size();
        try {
            // this constructor does not create index. Index must exist,
            // and we use "offset" file to store "header"
            if (!ff.exists(offsetFileName(path.trimTo(plen), columnName, columnNameTxn))) {
                LOG.error().$(path).$(" is not found").$();
                throw CairoException.fileNotFound().put("SymbolMap does not exist: ").put(path);
            }

            // is there enough length in "offset" file for "header"?
            long len = ff.length(path.$());
            if (len < SymbolMapWriter.HEADER_SIZE) {
                LOG.error().$(path).$(" is too short [len=").$(len).$(']').$();
                throw CairoException.critical(0).put("SymbolMap is too short: ").put(path);
            }

            // open "offset" memory and make sure we start appending from where
            // we left off. Where we left off is stored externally to symbol map
            final long offsetMemSize = SymbolMapWriter.keyToOffset(symbolCount) + Long.BYTES;
            LOG.debug().$("offsetMem.of [columnName=").$(path).$(",offsetMemSize=").$(offsetMemSize).I$();
            offsetMem.of(ff, path.$(), offsetMemSize, offsetMemSize, MemoryTag.MMAP_INDEX_READER);
            this.symbolCapacity = offsetMem.getInt(SymbolMapWriter.HEADER_CAPACITY);
            assert symbolCapacity > 0;
            this.cached = offsetMem.getBool(SymbolMapWriter.HEADER_CACHE_ENABLED);
            this.nullValue = offsetMem.getBool(SymbolMapWriter.HEADER_NULL_FLAG);

            // index reader is used to identify attempts to store duplicate symbol value
            // partition txn does not matter, because symbol is at the root of the table dir (not at partition level)
            // Symbol-table de-dup index is BITMAP — metadata + cover params unused.
            indexReader.of(configuration, path.trimTo(plen), columnName, columnNameTxn, -1, 0, null, null, 0);

            long charSize = offsetMem.getLong(maxOffset);
            // char file size can be zero only if symbolCount is zero
            assert charSize > 0 || symbolCount == 0;
            // this is the place where symbol values are stored
            charMem.of(
                    ff,
                    charFileName(path.trimTo(plen), columnName, columnNameTxn),
                    ff.getMapPageSize(),
                    charSize,
                    MemoryTag.MMAP_INDEX_READER,
                    CairoConfiguration.O_NONE,
                    -1
            );

            // we use index hash maximum equals to half of symbol capacity, which
            // theoretically should require 2 value cells in index per hash
            // we use 4 cells to compensate for occasionally unlucky hash distribution
            this.maxHash = Math.max(Numbers.ceilPow2(symbolCapacity / 2) - 1, 1);
            if (cached) {
                this.cachePool.set(cachePool);
            }
            sortedKeyCount = 0;
            symbolTableGeneration = symbolTableGeneration == Long.MAX_VALUE ? 0 : symbolTableGeneration + 1;
            if (valueHashes != null) {
                Arrays.fill(valueHashes, 0);
            }
            LOG.debug().$("open [columnName=").$(path.trimTo(plen).concat(columnName).$())
                    .$(", fd=").$(offsetMem.getFd())
                    .$(", capacity=").$(symbolCapacity)
                    .I$();
        } catch (Throwable e) {
            close();
            throw e;
        } finally {
            path.trimTo(plen);
        }
    }

    @TestOnly
    public void putValueHash(int key, int hash) {
        getValueHashes()[key & (VALUE_HASHES_SIZE - 1)] = valueHashEntry(key, hash);
    }

    @Override
    public void updateSymbolCount(int symbolCount) {
        if (symbolCount > this.symbolCount) {
            this.symbolCount = symbolCount;
            this.maxOffset = SymbolMapWriter.keyToOffset(symbolCount);
            // offset mem contains offsets of symbolCount + 1
            // we need to make sure we have access to the last element
            // which will indicate size of the char column
            offsetMem.extend(maxOffset + Long.BYTES);

            long charSize = offsetMem.getLong(maxOffset);
            // char file size can be zero only if symbolCount is zero
            assert charSize > 0 || symbolCount == 0;
            charMem.extend(charSize);
        } else if (symbolCount < this.symbolCount) {
            sortedKeyCount = 0;
            this.symbolCount = symbolCount;
            this.maxOffset = SymbolMapWriter.keyToOffset(symbolCount);
        }
        // Refresh contains null flag.
        this.nullValue = offsetMem.getBool(SymbolMapWriter.HEADER_NULL_FLAG);
        // Refresh index reader to avoid memory remapping on keyOf() calls.
        // partition txn does not matter, because symbol is at the root of the table dir (not at partition level)
        indexReader.of(configuration, path, columnNameSink, columnNameTxn, -1, 0, null, null, 0);
    }

    @Override
    public CharSequence valueBOf(int key) {
        if (cached) {
            return ownView.cachedValueOf(key, ownView.csviewB);
        }
        if (key > -1 && key < symbolCount) {
            return charMem.getStrB(offsetMem.getLong(SymbolMapWriter.keyToOffset(key)));
        }
        return null;
    }

    /**
     * Returns the reader's A view of the value. The next valueOf() call rebinds it, so a caller
     * that needs two values at once reads the second through {@link #valueBOf(int)} or a view
     * of its own.
     */
    @Override
    public CharSequence valueOf(int key) {
        if (cached) {
            return ownView.cachedValueOf(key, ownView.csviewA);
        }
        if (key > -1 && key < symbolCount) {
            return charMem.getStrA(offsetMem.getLong(SymbolMapWriter.keyToOffset(key)));
        }
        return null;
    }

    @Override
    public CharSequence valueOfOnce(int key) {
        return ownView.valueOfOnce(key);
    }

    /**
     * Binds the caller's {@code view} to the value stored for {@code key}, reading the
     * mapped char file directly. Two differences from {@link #valueOf(int)} make this the
     * accessor a bulk consumer wants: the caller owns the view, so two live values can be
     * held at once without the A/B pair this class keeps for itself, and the read always
     * goes to the mapping without admitting bulk reads into the shared cache.
     * <p>
     * The view stays valid until this reader is rebound by {@link #of} or closed, or until
     * the caller rebinds it.
     */
    public CharSequence valueOf(int key, DirectString view) {
        if (key > -1 && key < symbolCount) {
            return charMem.getStr(offsetMem.getLong(SymbolMapWriter.keyToOffset(key)), view);
        }
        return null;
    }

    private static long valueHashEntry(int key, int hash) {
        return ((long) (key + 1) << 32) | (hash & 0xFFFFFFFFL);
    }

    private void acquireCache(SymbolMapCachePool pool) {
        cacheEntry = pool.acquire(path, columnNameSink, columnNameTxn, truncateVersion);
    }

    private int compareKeys(int keyA, int keyB) {
        return Chars.compare(valueOf(keyA, sortViewA), valueOf(keyB, sortViewB));
    }

    private long[] getValueHashes() {
        long[] hashes = valueHashes;
        if (hashes == null) {
            // Threads that race here each keep their own array for the call; the last assignment stays.
            valueHashes = hashes = new long[VALUE_HASHES_SIZE];
        }
        return hashes;
    }

    private void insertionSortKeys(int lo, int hi) {
        for (int i = lo + 1; i < hi; i++) {
            final int key = sortedKeys.get(i);
            int j = i - 1;
            while (j >= lo && compareKeys(sortedKeys.get(j), key) > 0) {
                sortedKeys.set(j + 1, sortedKeys.get(j));
                j--;
            }
            sortedKeys.set(j + 1, key);
        }
    }

    private void logCacheStopped(SymbolMapCachePool.Entry entry) {
        final NativeMemoryBudget budget = entry.getBudget();
        final SymbolMapSegments segments = entry.getSegments();
        final String reason = segments.getStopReason() == SymbolMapSegments.STOP_OOM ? "oom" : "budget";
        LOG.info().$("symbol cache stopped admitting new values [table=").$(path)
                .$(", column=").$safe(columnNameSink).$(", reason=").$(reason)
                .$(", cachedKeys=").$(segments.size()).$(", cacheBytes=").$(segments.allocatedBytes())
                .$(", budgetUsed=").$(budget.getUsedBytes()).$(", budgetLimit=").$(budget.getLimit()).I$();
    }

    /**
     * Merges the sorted keys from {@code lo} to {@code mid} with the sorted keys from {@code mid} to {@code hi}.
     */
    private void mergeKeys(int lo, int mid, int hi) {
        if (lo == mid || mid == hi || compareKeys(sortedKeys.get(mid - 1), sortedKeys.get(mid)) <= 0) {
            return;
        }
        if (mergedKeys.getCapacity() < mid - lo) {
            mergedKeys.setCapacity(mid - lo);
        }
        mergedKeys.clear();
        for (int i = lo; i < mid; i++) {
            mergedKeys.add(sortedKeys.get(i));
        }
        int left = 0;
        int right = mid;
        int out = lo;
        final int leftHi = mid - lo;
        while (left < leftHi && right < hi) {
            final int rightKey = sortedKeys.get(right);
            if (compareKeys(rightKey, mergedKeys.get(left)) < 0) {
                sortedKeys.set(out++, rightKey);
                right++;
            } else {
                sortedKeys.set(out++, mergedKeys.get(left++));
            }
        }
        while (left < leftHi) {
            sortedKeys.set(out++, mergedKeys.get(left++));
        }
    }

    private void releaseCache() {
        cachePool.set(null);
        cacheEntry = Misc.free(cacheEntry);
    }

    /**
     * Sorts the keys from {@code lo}, inclusive, to {@code hi}, exclusive, by the values of their symbols: a merge sort,
     * which compares them O(n log n) times whatever their order.
     */
    private void sortKeys(int lo, int hi) {
        if (hi - lo <= INSERTION_SORT_THRESHOLD) {
            insertionSortKeys(lo, hi);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sortKeys(lo, mid);
        sortKeys(mid, hi);
        mergeKeys(lo, mid, hi);
    }

    /**
     * Sorts the keys of the symbols that the reader gained since it sorted them last and merges them into the order it
     * keeps, see {@link #copySortedKeysTo(IntList)}.
     */
    private void sortNewKeys() {
        if (sortedKeyCount < symbolCount) {
            if (isKeySortCounterEnabled) {
                testKeySorts.incrementAndGet();
            }
            if (sortedKeys.getCapacity() < symbolCount) {
                sortedKeys.setCapacity(symbolCount);
            }
            sortedKeys.setPos(sortedKeyCount);
            for (int key = sortedKeyCount; key < symbolCount; key++) {
                sortedKeys.add(key);
            }
            try {
                sortKeys(sortedKeyCount, symbolCount);
                mergeKeys(0, sortedKeyCount, symbolCount);
            } finally {
                mergedKeys.close();
            }
            sortedKeyCount = symbolCount;
        }
    }

    private class SymbolTableView implements StaticSymbolTable {
        private final CachedHashView csviewA = new CachedHashView();
        private final CachedHashView csviewB = new CachedHashView();
        private final DirectString csviewInternal = new DirectString();
        // Created on first use: most views never resolve a value through valueOfOnce().
        private DirectString csviewOnce;
        // Reads left before the view looks stoppedEntry's cache up again and asks whether it can resume.
        private int loadsToSkip;
        private RowCursor rowCursor;
        private SymbolMapCachePool.Entry stoppedEntry;

        @Override
        public boolean containsNullValue() {
            return nullValue;
        }

        @Override
        public SymbolMapReader getBackingSymbolMapReader() {
            return SymbolMapReaderImpl.this;
        }

        @Override
        public int getSymbolCount() {
            return symbolCount;
        }

        @Override
        public long getSymbolTableGeneration() {
            return symbolTableGeneration;
        }

        @Override
        public int keyOf(CharSequence value) {
            if (value != null) {
                int hash = Hash.boundedHash(value, maxHash);
                // Here we need absolute row indexes within the partition while the cursor gives us relative ones.
                // But since the minimum row index (minValue) is 0, they match.
                final RowCursor cursor = indexReader.initCursor(rowCursor, hash, 0, maxOffset - Long.BYTES);
                // initCursor() hands back the cursor it receives whenever it reuses it. Re-storing that
                // reference would still dirty a card under ParallelGC, and the views that parallel workers
                // use to translate SYMBOL join keys share card-table cache lines, so store only a different cursor.
                // Never store the shared empty cursor that a hash past the index's key count gets: it would
                // replace the real cursor, and the next in-range lookup would have to allocate a new one.
                if (cursor != rowCursor && cursor != EmptyRowCursor.INSTANCE) {
                    rowCursor = cursor;
                }
                while (cursor.hasNext()) {
                    final long offsetOffset = cursor.next();
                    if (Chars.equals(value, charMem.getStr(offsetMem.getLong(offsetOffset), csviewInternal))) {
                        return SymbolMapWriter.offsetToKey(offsetOffset);
                    }
                }
                return SymbolTable.VALUE_NOT_FOUND;
            }
            return SymbolTable.VALUE_IS_NULL;
        }

        @Override
        public CharSequence valueBOf(int key) {
            return cached ? cachedValueOf(key, csviewB) : SymbolMapReaderImpl.this.valueOf(key, csviewB);
        }

        @Override
        public CharSequence valueOf(int key) {
            return cached ? cachedValueOf(key, csviewA) : SymbolMapReaderImpl.this.valueOf(key, csviewA);
        }

        @Override
        public CharSequence valueOfOnce(int key) {
            DirectString view = csviewOnce;
            if (view == null) {
                csviewOnce = view = new DirectString();
            }
            return SymbolMapReaderImpl.this.valueOf(key, view);
        }

        // Keeps the per-row path small and free of recursion: the first read acquires the cache and a miss
        // loads it in methods of their own.
        private CharSequence bindValueOf(int key, CachedHashView view) {
            // Entry's final fields make this racy read safe.
            final SymbolMapCachePool.Entry entry = cacheEntry;
            if (entry == null) {
                return bindValueOfWithoutEntry(key, view);
            }
            // Shared entries may contain keys committed after this reader's transaction.
            if (key < 0 || key >= symbolCount) {
                return null;
            }
            if (loadsToSkip > 0 && stoppedEntry == entry) {
                loadsToSkip--;
                return charMem.getStr(offsetMem.getLong(SymbolMapWriter.keyToOffset(key)), view);
            }
            final SymbolMapSegments segments = entry.getSegments();
            if (segments.get(key, view) != null) {
                return view;
            }
            return loadValueOf(entry, segments, key, view);
        }

        private CharSequence bindValueOfWithoutEntry(int key, CachedHashView view) {
            final SymbolMapCachePool pool = cachePool.getPlain();
            if (pool != null && key > -1 && key < symbolCount && cachePool.compareAndSet(pool, null)) {
                acquireCache(pool);
                return bindValueOf(key, view);
            }
            return SymbolMapReaderImpl.this.valueOf(key, view);
        }

        private CharSequence cachedValueOf(int key, CachedHashView view) {
            final CharSequence value = bindValueOf(key, view);
            if (value != null) {
                view.key = key;
            }
            return value;
        }

        private SymbolMapReaderImpl getReader() {
            return SymbolMapReaderImpl.this;
        }

        private CharSequence loadValueOf(SymbolMapCachePool.Entry entry, SymbolMapSegments segments, int key, CachedHashView view) {
            final int result = segments.load(key, symbolCount, offsetMem, charMem);
            if (result == SymbolMapSegments.LOADED) {
                return segments.get(key, view);
            }
            if (result == SymbolMapSegments.STOPPED) {
                logCacheStopped(entry);
            }
            // A cache that another thread is loading still fills, so the next miss asks it again.
            if (!segments.isFilling()) {
                stoppedEntry = entry;
                loadsToSkip = STOPPED_CACHE_SKIPPED_LOADS;
            }
            return charMem.getStr(offsetMem.getLong(SymbolMapWriter.keyToOffset(key)), view);
        }

        /**
         * The A and B value flyweights. On a cached column the view sets the key on every bind, so the
         * key names the bound value, and hashCode() reuses the hash that the reader's valueHashes holds
         * for that key.
         */
        private final class CachedHashView extends DirectString {
            private int key = -1;

            @Override
            public int hashCode() {
                final int k = cached ? key : -1;
                if (k < 0) {
                    return super.hashCode();
                }
                final long[] hashes = getValueHashes();
                final int slot = k & (VALUE_HASHES_SIZE - 1);
                // Opaque access keeps each 64-bit entry whole when threads share the array.
                final long entry = (long) VALUE_HASH.getOpaque(hashes, slot);
                if ((int) (entry >>> 32) == k + 1) {
                    return (int) entry;
                }
                final int h = super.hashCode();
                if (entry == 0) {
                    VALUE_HASH.setOpaque(hashes, slot, valueHashEntry(k, h));
                }
                return h;
            }

            @Override
            protected boolean isRaw() {
                return true;
            }
        }
    }
}
