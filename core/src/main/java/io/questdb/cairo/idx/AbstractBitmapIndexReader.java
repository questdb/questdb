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

package io.questdb.cairo.idx;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public abstract class AbstractBitmapIndexReader implements IndexReader {
    public static final String INDEX_CORRUPT = "cursor could not consistently read index header [corrupt?]";
    // Seqlock read loops start from this deadline and arm the real one on their first failed
    // attempt, so a read that is consistent at once, which is nearly every read, makes no clock
    // call. A symbol lookup runs such a read per value, and the clock read alone cost 14-17 ns of
    // a 30-45 ns lookup over a cached symbol table.
    protected static final long DEADLINE_UNARMED = Long.MIN_VALUE;
    protected static final Log LOG = LogFactory.getLog(BitmapIndexBwdReader.class);
    private static final int ERRNO_ENOMEM = 12;
    protected int blockCapacity;
    protected int blockValueCountMod;
    protected MillisecondClock clock;
    protected long columnTop;
    protected int keyCount;
    protected MemoryCMRImpl keyMem;
    protected long spinLockTimeoutMs;
    protected MemoryCMRImpl valueMem;
    private long columnTxn;
    private int keyCountIncludingNulls;
    private long keyFileSequence = -1;
    // Id of the thread that last checked a cursor out of this reader; see
    // isOperatingThread(). Mirrors AbstractPostingIndexReader's gate.
    private long operatingThreadId = -1L;
    private long partitionTxn;
    private Reload pendingReload;
    private long valueMemSize = -1;

    protected AbstractBitmapIndexReader() {
        this.keyMem = new MemoryCMRImpl();
        this.valueMem = new MemoryCMRImpl();
    }

    protected AbstractBitmapIndexReader(@NotNull CairoConfiguration configuration) {
        this.keyMem = new MemoryCMRImpl(configuration);
        this.valueMem = new MemoryCMRImpl(configuration);
    }

    @Override
    public void close() {
        // Do not add isOpen() condition here.
        // Failures in opening should have memories closed as well.
        closeMemories(keyMem, valueMem);
        pendingReload = null;
    }

    public long getColumnTop() {
        return columnTop;
    }

    @Override
    public long getColumnTxn() {
        return columnTxn;
    }

    public long getKeyBaseAddress() {
        return isOpen() ? keyMem.addressOf(0) : 0;
    }

    @Override
    public int getKeyCount() {
        return keyCountIncludingNulls;
    }

    public long getKeyMemorySize() {
        return isOpen() ? keyMem.size() : 0;
    }

    @Override
    public long getMaxValue() {
        // key files that predate the field leave it zeroed
        final long maxValue = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_MAX_VALUE);
        return maxValue > 0 ? maxValue : -1;
    }

    @Override
    public long getPartitionTxn() {
        return partitionTxn;
    }

    public long getValueBaseAddress() {
        if (!isOpen()) {
            return 0;
        }
        mapValuesForRawAccess();
        return valueMem.addressOf(0);
    }

    public int getValueBlockCapacity() {
        return blockValueCountMod;
    }

    public long getValueMemorySize() {
        if (!isOpen()) {
            return 0;
        }
        mapValuesForRawAccess();
        return valueMem.size();
    }

    @Override
    public long getValueMemorySizeToTouch() {
        final long size = getValueMemorySize();
        if (size == 0) {
            return 0;
        }
        // A legacy writer may have left only the first value in the final
        // block on disk. Native lookups still need the full block extent.
        final FilesFacade ff = valueMem.getFilesFacade();
        final long fd = valueMem.getFd();
        final long length = ff.length(fd);
        if (length < 0) {
            throw CairoException.critical(ff.errno()).put("could not get bitmap index value file length [fd=").put(fd).put(']');
        }
        return Math.min(size, length);
    }

    @Override
    public boolean isOpen() {
        return pendingReload == null && keyMem.getFd() != -1;
    }

    @Override
    public void of(
            CairoConfiguration configuration,
            Path path,
            CharSequence columnName,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            RecordMetadata metadata,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp
    ) {
        of(configuration, path, columnName, columnNameTxn, partitionTxn, columnTop, false);
    }

    public final void of(
            CairoConfiguration configuration,
            Path path,
            CharSequence columnName,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            boolean isGrowthExpected
    ) {
        open(configuration, path, columnName, columnNameTxn, partitionTxn, columnTop, isGrowthExpected, pendingReload);
    }

    // The dictionary lives outside the partitions and refreshes immediately.
    public final void ofSymbolMap(CairoConfiguration configuration, Path path, CharSequence columnName, long columnNameTxn, @Nullable Reload reload) {
        open(configuration, path, columnName, columnNameTxn, -1, 0, true, reload);
    }

    /**
     * Refresh the published key count and value file size. The ordinary forward reader can
     * map values on demand. In particular, appending to one symbol need not remap the
     * value file for every reader looking up an unrelated symbol.
     */
    @Override
    public void reloadConditionally() {
        if (keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK) != keyFileSequence) {
            readIndexMetadataAtomically(true);
        }
    }

    public void updateKeyCount() {
        int keyCount;
        long deadline = DEADLINE_UNARMED;
        while (true) {
            long seq = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE);

            Unsafe.loadFence();
            if (keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK) == seq) {
                keyCount = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT);

                Unsafe.loadFence();
                if (seq == keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE)) {
                    break;
                }
            }

            if (deadline == DEADLINE_UNARMED) {
                deadline = clock.getTicks() + spinLockTimeoutMs;
            } else if (clock.getTicks() > deadline) {
                this.keyCount = 0;
                LOG.error().$(INDEX_CORRUPT).$(" [timeout=").$(spinLockTimeoutMs).$("ms]").$();
                throw CairoException.critical(0).put(INDEX_CORRUPT);
            }
            Os.pause();
        }

        if (keyCount > this.keyCount) {
            keyMem.extend(BitmapIndexUtils.getKeyEntryOffset(keyCount));
            this.keyCount = keyCount;
            this.keyCountIncludingNulls = columnTop > 0 ? keyCount + 1 : keyCount;
        }
    }

    private static void closeMemories(MemoryCMRImpl keys, MemoryCMRImpl values) {
        Throwable failure = Misc.freeBestEffort(null, keys);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, values));
    }

    private void extendFiles() {
        keyMem.extend(BitmapIndexUtils.getKeyEntryOffset(keyCount));
        valueMem.extend(valueMemSize);
    }

    private void mapValuesForRawAccess() {
        // A raw address and its length must cover the same complete published range,
        // whichever of the two getters the caller invokes first.
        if (isValueMappingLazy()) {
            valueMem.extend(valueMemSize);
        }
    }

    private void open(
            CairoConfiguration configuration,
            Path path,
            CharSequence columnName,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            boolean isGrowthExpected,
            @Nullable Reload reload
    ) {
        // The writer extends .v before publishing its size. Only a refresh
        // of the same column and partition versions can skip the length check.
        final boolean isRefresh = isOpen() && columnNameTxn == this.columnTxn && partitionTxn == this.partitionTxn;
        this.columnTop = columnTop;
        this.columnTxn = columnNameTxn;
        this.partitionTxn = partitionTxn;
        final int plen = path.size();
        this.spinLockTimeoutMs = configuration.getSpinLockTimeout();

        try {
            openFiles(configuration, path, plen, columnName, isRefresh, isGrowthExpected, reload);
            // Drop old references first so a sole owner can resize in place.
            try {
                extendFiles();
            } catch (CairoException e) {
                // The opposite direction may still pin the mapping. Release
                // unused readers and retry once if a second copy won't fit.
                if (reload == null || e.getErrno() != ERRNO_ENOMEM || !reload.closeUnused()) {
                    throw e;
                }
                extendFiles();
            }
        } catch (Throwable e) {
            Misc.free(this, e);
            throw e;
        } finally {
            path.trimTo(plen);
        }
    }

    private void openFiles(
            CairoConfiguration configuration,
            Path path,
            int plen,
            CharSequence columnName,
            boolean isRefresh,
            boolean isGrowthExpected,
            @Nullable Reload reload
    ) {
        try (PreviousMappings previous = takePreviousMappings(reload)) {
            FilesFacade ff = configuration.getFilesFacade();
            LPSZ name = BitmapIndexUtils.keyFileName(path, columnName, columnTxn);
            keyMem.ofColumn(
                    ff,
                    name,
                    BitmapIndexUtils.getKeyEntryOffset(0),
                    MemoryTag.MMAP_INDEX_READER,
                    -1,
                    isGrowthExpected
            );
            this.clock = configuration.getMillisecondClock();

            if (keyMem.getByte(BitmapIndexUtils.KEY_RESERVED_OFFSET_SIGNATURE) != BitmapIndexUtils.SIGNATURE) {
                LOG.error().$("unknown format [corrupt] ").$(path).$();
                throw CairoException.critical(0).put("Unknown format: ").put(path);
            }

            readIndexMetadataAtomically(false);

            if (valueMemSize > 0 && !isRefresh) {
                LPSZ vName = BitmapIndexUtils.valueFileName(path.trimTo(plen), columnName, columnTxn);
                final long vActual = ff.length(vName);
                final long vMinLength = BitmapIndexUtils.getMinValueFileLength(valueMemSize, blockValueCountMod);
                if (vMinLength > vActual) {
                    throw CairoException.critical(0)
                            .put("bitmap index value file too short [valueMemSize=").put(valueMemSize)
                            .put(", minLength=").put(vMinLength)
                            .put(", actual=").put(vActual).put(", path=").put(vName).put(']');
                }
            }

            // A one-page prefix can reuse the cached view without requesting a second full mapping.
            final long initialSize = previous == null ? valueMemSize : Math.min(Math.min(valueMemSize, previous.values.size()), Files.PAGE_SIZE);
            valueMem.ofColumn(
                    ff,
                    BitmapIndexUtils.valueFileName(path.trimTo(plen), columnName, columnTxn),
                    initialSize,
                    MemoryTag.MMAP_INDEX_READER,
                    -1,
                    isGrowthExpected
            );
        }
    }

    private void readIndexMetadataAtomically(boolean isReload) {
        // Triple check atomic read. We read the first and last sequences. If they match - there is a chance at stable
        // read. Confirm the start sequence hasn't changed after values read. If it has changed - retry the whole thing.
        long deadline = DEADLINE_UNARMED;
        while (true) {
            long seq = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE);
            int keyCount;
            long valueMemSize;
            int blockValueCountMod;

            Unsafe.loadFence();
            if (keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK) == seq) {
                blockValueCountMod = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_BLOCK_VALUE_COUNT) - 1;
                keyCount = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT);
                valueMemSize = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_VALUE_MEM_SIZE);

                Unsafe.loadFence();
                if (keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE) == seq) {
                    if (isReload) {
                        // Only publish after successful growth so reloadConditionally()
                        // can retry this sequence. A full open grows both files after
                        // releasing the previous mappings and closes on failure.
                        keyMem.extend(BitmapIndexUtils.getKeyEntryOffset(keyCount));
                        if (!isValueMappingLazy()) {
                            valueMem.extend(valueMemSize);
                        }
                    }
                    this.keyFileSequence = seq;
                    this.valueMemSize = valueMemSize;
                    this.keyCount = keyCount;
                    this.blockValueCountMod = blockValueCountMod;
                    this.blockCapacity = (blockValueCountMod + 1) * 8 + BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED;
                    this.keyCountIncludingNulls = columnTop > 0 ? keyCount + 1 : keyCount;
                    break;
                }
            }

            if (deadline == DEADLINE_UNARMED) {
                deadline = clock.getTicks() + spinLockTimeoutMs;
            } else if (clock.getTicks() > deadline) {
                LOG.error().$(INDEX_CORRUPT).$(" [timeout=").$(spinLockTimeoutMs).$("ms]").$();
                throw CairoException.critical(0).put(INDEX_CORRUPT);
            }

            Os.pause();
        }
    }

    private PreviousMappings takePreviousMappings(@Nullable Reload reload) {
        if (reload == null) {
            return null;
        }
        // Swap both memory objects so each mapping has one owner even if the second open fails.
        final PreviousMappings previous = reload.previous;
        pendingReload = null;
        final MemoryCMRImpl keys = keyMem;
        final MemoryCMRImpl values = valueMem;
        keyMem = previous.keys;
        valueMem = previous.values;
        previous.keys = keys;
        previous.values = values;
        return previous;
    }

    protected final void extendValueMemory(long requiredSize) {
        // Grow once per published batch. A key can already reference a newer block.
        if (requiredSize > valueMem.size()) {
            valueMem.extend(Math.max(requiredSize, valueMemSize));
        }
    }

    // Single-owner pooling gate for the plain (unsynchronized) free-cursor
    // ObjLists. One logical owner drives this reader at a time, but that owner
    // is not pinned to one OS thread: suspendable queries (HTTP exports, pgwire
    // fragments) migrate the owning TableReader across worker threads between
    // fragments, so a cursor checked out on one worker can legitimately close
    // on another. getCursor()/getFrameCursor() record the vending thread via
    // stampOperatingThread(); each cursor close() re-pools only when it runs on
    // that thread, keeping the "size() check then add()" serialized with the
    // pop in getCursor(). An off-thread close skips pooling and lets the cursor
    // be GC'd -- bitmap/null cursors hold no native memory, so nothing strands.
    //
    // Fail-safe: a stamp mismatch only skips reuse, it can never corrupt the
    // list. The field is a plain long (like the posting gate): the race is
    // otherwise fenced by the serialized dispatcher handoff, so this is
    // defense-in-depth, not a concurrency primitive; volatile would add cost
    // without closing the before-re-stamp timing hole.
    protected boolean isOperatingThread() {
        return operatingThreadId == Thread.currentThread().threadId();
    }

    protected boolean isValueMappingLazy() {
        return false;
    }

    protected void stampOperatingThread() {
        operatingThreadId = Thread.currentThread().threadId();
    }

    /**
     * One TableReader refreshes its indexes serially. One spare pair suffices across
     * columns, partitions and directions. The list references only readers already
     * open at the start of this refresh and never acquires an extra file descriptor.
     */
    public static final class Reload {
        private final ObjList<AbstractBitmapIndexReader> pending = new ObjList<>();
        private final PreviousMappings previous = new PreviousMappings();

        public boolean closeUnused() {
            // A failed unmap leaves the memory open. Keep the pending list until
            // cleanup succeeds so a later close can finish either side of the swap.
            Throwable failure = null;
            boolean hasReleased = false;
            if (previous.keys.getFd() != -1 || previous.values.getFd() != -1) {
                failure = Misc.freeBestEffort(null, previous);
            }
            for (int i = 0, n = pending.size(); i < n; i++) {
                final AbstractBitmapIndexReader reader = pending.getQuick(i);
                if (reader.pendingReload != null) {
                    failure = Misc.freeBestEffort(failure, reader);
                    hasReleased = true;
                }
            }
            CairoException.rethrowCleanupFailure(failure);
            pending.clear();
            return hasReleased;
        }

        public void deferClose(AbstractBitmapIndexReader reader) {
            pending.add(reader);
            reader.pendingReload = this;
        }
    }

    private static final class PreviousMappings implements QuietCloseable {
        private MemoryCMRImpl keys = new MemoryCMRImpl();
        private MemoryCMRImpl values = new MemoryCMRImpl();

        @Override
        public void close() {
            closeMemories(keys, values);
        }
    }
}
