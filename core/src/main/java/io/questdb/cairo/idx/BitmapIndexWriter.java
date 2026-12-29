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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.EmptyRowCursor;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

public class BitmapIndexWriter implements IndexWriter {
    // @TestOnly observability of zeroSkippedKeys(): the bytes it reads and the bytes it zeroes. Every sparse new key
    // adds to the first, so a plain static boolean guards it, and the JIT folds the always-false production branch
    // away. Only a kill or a corrupt file leaves bytes to zero.
    @TestOnly
    public static boolean isScannedKeyBytesCounterEnabled = false;
    @TestOnly
    public static final AtomicLong testScannedKeyBytes = new AtomicLong();
    @TestOnly
    public static final AtomicLong testZeroedKeyBytes = new AtomicLong();
    private static final Log LOG = LogFactory.getLog(BitmapIndexWriter.class);
    private static final long MAX_VALUE_OFFSET = BitmapIndexUtils.KEY_RESERVED_OFFSET_MAX_VALUE;
    // Data runs that zeroSkippedKeysInDataRuns() reads one by one before it reads the rest: bounds the calls into the
    // file system when it reports data in many short runs.
    private static final int SKIPPED_KEYS_MAX_DATA_RUNS = 8;
    // From this many bytes of skipped entries on, asking the file system where the key file holds data costs less than
    // reading the entries: four 4 KiB pages that nothing has read yet take about as long as the calls.
    private static final long SKIPPED_KEYS_SEEK_MIN_BYTES = 16 * 1024;
    private final CairoConfiguration configuration;
    private final Cursor cursor = new Cursor();
    // [lo, hi) pairs of the data runs zeroSkippedKeysInDataRuns() reads
    private final long[] dataRuns = new long[2 * SKIPPED_KEYS_MAX_DATA_RUNS];
    private final FilesFacade ff;
    private final MemoryMARW keyMem = Vm.getCMARWInstance();
    private final MemoryMARW valueMem = Vm.getCMARWInstance();
    private int blockCapacity;
    private int blockValueCountMod;
    private int keyCount = -1;
    // The commit mode this indexer flushes under. Seeded from the instance-global cairo.commit.mode and
    // overridden via setCommitMode() while the owning table is not yet enrolled in adaptive.
    private int indexCommitMode;
    private long seekValueBlockOffset;
    private long seekValueCount;
    private final BitmapIndexUtils.ValueBlockSeeker SEEKER = this::seek;
    private long valueMemSize = -1;

    @TestOnly
    public BitmapIndexWriter(CairoConfiguration configuration, Path path, CharSequence name, long columnNameTxn) {
        this(configuration);
        of(path, name, columnNameTxn);
    }

    public BitmapIndexWriter(CairoConfiguration configuration) {
        this.configuration = configuration;
        this.ff = configuration.getFilesFacade();
        this.indexCommitMode = configuration.getCommitMode();
    }

    public static void initKeyMemory(MemoryMA keyMem, int blockValueCount) {
        // block value count must be power of 2
        assert blockValueCount == Numbers.ceilPow2(blockValueCount);
        keyMem.jumpTo(0);
        keyMem.truncate();
        keyMem.putByte(BitmapIndexUtils.SIGNATURE);
        keyMem.putLong(1); // SEQUENCE
        Unsafe.storeFence();
        keyMem.putLong(0); // VALUE MEM SIZE
        keyMem.putInt(blockValueCount); // BLOCK VALUE COUNT
        keyMem.putLong(0); // KEY COUNT
        Unsafe.storeFence();
        keyMem.putLong(1); // SEQUENCE CHECK
        assert keyMem.getAppendOffset() == MAX_VALUE_OFFSET;
        keyMem.putLong(-1); // maxRow. It's inclusive, -1 means no rows
        keyMem.skip(BitmapIndexUtils.KEY_FILE_RESERVED - keyMem.getAppendOffset());
    }

    private static boolean isZeroFilled(long address, long size) {
        long offset = 0;
        for (long n = size - Long.BYTES; offset <= n; offset += Long.BYTES) {
            if (Unsafe.getLong(address + offset) != 0) {
                return false;
            }
        }
        for (; offset < size; offset++) {
            if (Unsafe.getByte(address + offset) != 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Adds key-value pair to index. If key already exists, value is appended to end of list of existing values. Otherwise,
     * new value list is associated with the key.
     * <p>
     * Index is updated atomically as far as concurrent reading is concerned. Please refer to notes on classes that
     * are responsible for reading bitmap indexes, such as {@link BitmapIndexBwdReader}.
     *
     * @param key   int key
     * @param value long value
     */
    public void add(int key, long value) {
        assert key > -1 : "key must be positive integer: " + key;
        final long offset = BitmapIndexUtils.getKeyEntryOffset(key);
        if (key < keyCount) {
            // when key exists we have possible outcomes in regard to the values
            // 1. last value block has space if value cell index is not the last in block
            // 2. value block is full, and we have to allocate a new one
            // 3. value count is 0. This means key was created as byproduct of adding sparse key value
            // second option is supposed to be less likely because we attempt to
            // configure block capacity to accommodate as many values as possible
            long valueBlockOffset = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET);
            long valueCount = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);
            int valueCellIndex = (int) (valueCount & blockValueCountMod);
            if (valueCellIndex > 0) {
                // this is scenario #1: key exists and there is space in last block to add value
                // we don't need to allocate new block, just add value and update value count on key
                assert valueBlockOffset + blockCapacity <= valueMemSize;
                appendValue(offset, valueBlockOffset, valueCount, valueCellIndex, value);
            } else if (valueCount == 0) {
                // this is scenario #3: we are effectively adding a new key and creating new block
                initValueBlockAndStoreValue(offset, value);
            } else {
                // this is scenario #2: key exists but last block is full. We need to create new block and add value there
                assert valueBlockOffset + blockCapacity <= valueMemSize;
                addValueBlockAndStoreValue(offset, valueBlockOffset, valueCount, value);
            }
        } else {
            // This is a new key. Because index can have sparse keys whenever we think "key exists" we must deal
            // with holes left by this branch, which allocates new key. zeroSkippedKeys() makes the key entries this
            // skips hold zeros, counts and block offsets included.
            zeroSkippedKeys(offset);
            initValueBlockAndStoreValue(offset, value);
            // here we also need to update key count
            // we don't just increment key count, in case this addition creates sparse key set
            updateKeyCount(key);
        }
    }

    @Override
    public void clear() {
        close();
    }

    @Override
    public void close() {
        Throwable closeError = null;
        if (keyMem.isOpen()) {
            boolean isSized = false;
            try {
                if (keyCount > -1) {
                    keyMem.setSize(keyMemSize());
                }
                isSized = true;
            } catch (Throwable th) {
                closeError = th;
            }
            try {
                if (isSized) {
                    Misc.free(keyMem);
                } else {
                    keyMem.close(false);
                }
            } catch (Throwable th) {
                closeError = Misc.foldCleanupFailurePreferringError(closeError, th);
            }
        }

        if (valueMem.isOpen()) {
            boolean isSized = false;
            if (closeError == null) {
                try {
                    if (valueMemSize > -1) {
                        valueMem.setSize(valueMemSize);
                    }
                    isSized = true;
                } catch (Throwable th) {
                    closeError = Misc.foldCleanupFailurePreferringError(closeError, th);
                }
            }
            try {
                if (isSized) {
                    Misc.free(valueMem);
                } else {
                    valueMem.close(false);
                }
            } catch (Throwable th) {
                closeError = Misc.foldCleanupFailurePreferringError(closeError, th);
            }
        }
        CairoException.rethrowCleanupFailure(closeError);
    }

    public void closeNoTruncate() {
        Throwable closeError = null;
        try {
            keyMem.close(false);
        } catch (Throwable th) {
            closeError = th;
        }
        try {
            valueMem.close(false);
        } catch (Throwable th) {
            closeError = Misc.foldCleanupFailurePreferringError(closeError, th);
        }
        CairoException.rethrowCleanupFailure(closeError);
    }

    public void commit() {
        // See IndexWriter.setCommitMode for the grade this applies.
        final int commitMode = indexCommitMode;
        if (CommitMode.appliesColumnSync(commitMode)) {
            sync(commitMode == CommitMode.ASYNC);
        }
    }

    @Override
    public void setCommitMode(int commitMode) {
        this.indexCommitMode = commitMode;
    }

    public RowCursor getCursor(int key) {
        if (key < keyCount) {
            cursor.of(key);
            return cursor;
        }
        return EmptyRowCursor.INSTANCE;
    }

    @Override
    public byte getIndexType() {
        return IndexType.BITMAP;
    }

    public int getKeyCount() {
        return keyCount;
    }

    public long getMaxValue() {
        return keyMem.getLong(MAX_VALUE_OFFSET);
    }

    public long getValueMemSize() {
        return valueMemSize;
    }

    public boolean isOpen() {
        return keyMem.isOpen();
    }

    public final void of(CairoConfiguration configuration, long keyFd, long valueFd, boolean init, int indexBlockCapacity) {
        close();
        final FilesFacade ff = configuration.getFilesFacade();
        boolean kFdUnassigned = true;
        boolean vFdUnassigned = true;
        final long keyAppendPageSize = configuration.getDataIndexKeyAppendPageSize();
        final long valueAppendPageSize = configuration.getDataIndexValueAppendPageSize();
        try {
            if (init) {
                if (ff.truncate(keyFd, 0)) {
                    kFdUnassigned = false;
                    keyMem.of(ff, keyFd, false, null, keyAppendPageSize, keyAppendPageSize, MemoryTag.MMAP_INDEX_WRITER);
                    initKeyMemory(keyMem, indexBlockCapacity);
                } else {
                    throw CairoException.critical(ff.errno()).put("Could not truncate [fd=").put(keyFd).put(']');
                }
            } else {
                final long keyFileSize = ff.length(keyFd);
                kFdUnassigned = false;
                keyMem.of(ff, keyFd, null, keyFileSize, MemoryTag.MMAP_INDEX_WRITER);
            }
            long keyMemSize = keyMem.getAppendOffset();
            // check if key file header is present
            if (keyMemSize < BitmapIndexUtils.KEY_FILE_RESERVED) {
                // Don't truncate the file on close.
                keyMem.close(false);
                LOG.error().$("file too short [corrupt] [fd=").$(keyFd).I$();
                throw CairoException.critical(0).put("Index file too short (w): [fd=").put(keyFd).put(']');
            }

            // verify header signature
            if (keyMem.getByte(BitmapIndexUtils.KEY_RESERVED_OFFSET_SIGNATURE) != BitmapIndexUtils.SIGNATURE) {
                LOG.error().$("unknown format [corrupt] [fd=").$(keyFd).I$();
                throw CairoException.critical(0).put("Unknown format: [fd=").put(keyFd).put(']');
            }

            // verify key count
            this.keyCount = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT);
            if (keyMemSize < keyMemSize()) {
                LOG.error().$("key count does not match file length [corrupt] [fd=").$(keyFd).$(", keyCount=").$(keyCount).I$();
                throw CairoException.critical(0).put("Key count does not match file length [fd=").put(keyFd).put(']');
            }

            // check if sequence is intact
            if (keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK) != keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE)) {
                LOG.error().$("sequence mismatch [corrupt] at [fd=").$(keyFd).I$();
                throw CairoException.critical(0).put("Sequence mismatch [fd=").put(keyFd).put(']');
            }

            this.valueMemSize = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_VALUE_MEM_SIZE);

            if (init) {
                if (ff.truncate(valueFd, 0)) {
                    vFdUnassigned = false;
                    valueMem.of(ff, valueFd, false, null, valueAppendPageSize, valueAppendPageSize, MemoryTag.MMAP_INDEX_WRITER);
                    valueMem.jumpTo(0);
                } else {
                    throw CairoException.critical(ff.errno()).put("Could not truncate [fd=").put(valueFd).put(']');
                }
            } else {
                if (this.valueMemSize > 0) {
                    final long vActual = ff.length(valueFd);
                    final long vMinLength = BitmapIndexUtils.getMinValueFileLength(
                            this.valueMemSize,
                            keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_BLOCK_VALUE_COUNT) - 1
                    );
                    if (vMinLength > vActual) {
                        throw CairoException.critical(0)
                                .put("bitmap index value file too short [valueMemSize=").put(this.valueMemSize)
                                .put(", minLength=").put(vMinLength)
                                .put(", actual=").put(vActual).put(", fd=").put(valueFd).put(']');
                    }
                    if (this.valueMemSize > vActual) {
                        LOG.info().$("extending bitmap index value file to its published size [fd=").$(valueFd)
                                .$(", length=").$(vActual)
                                .$(", valueMemSize=").$(this.valueMemSize)
                                .I$();
                    }
                }
                vFdUnassigned = false;
                valueMem.of(ff, valueFd, false, null, valueAppendPageSize, valueMemSize, MemoryTag.MMAP_INDEX_WRITER);
            }

            // block value count is always a power of two
            // to calculate remainder we use faster 'x & (count-1)', which is equivalent to (x % count)
            this.blockValueCountMod = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_BLOCK_VALUE_COUNT) - 1;
            assert blockValueCountMod > 0;
            this.blockCapacity = (blockValueCountMod + 1) * 8 + BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED;
        } catch (Throwable e) {
            close();
            if (kFdUnassigned) {
                ff.close(keyFd);
            }
            if (vFdUnassigned) {
                ff.close(valueFd);
            }
            throw e;
        }
    }

    @Override
    public final void of(Path path, CharSequence name, long columnNameTxn) {
        of(path, name, columnNameTxn, 0);
    }

    @Override
    public final void of(Path path, CharSequence name, long columnNameTxn, int indexBlockCapacity) {
        close();
        final int plen = path.size();
        try {
            boolean init = indexBlockCapacity > 0;
            LPSZ keyFile = BitmapIndexUtils.keyFileName(path, name, columnNameTxn);
            if (init) {
                // A new index: never truncate files an older partition version may share through a hard link
                TableUtils.removeExistingOrFail(ff, keyFile);
                TableUtils.removeExistingOrFail(ff, BitmapIndexUtils.valueFileName(path.trimTo(plen), name, columnNameTxn));
                keyFile = BitmapIndexUtils.keyFileName(path.trimTo(plen), name, columnNameTxn);
                keyMem.of(ff, keyFile, configuration.getDataIndexKeyAppendPageSize(), 0L, MemoryTag.MMAP_INDEX_WRITER);
                initKeyMemory(keyMem, indexBlockCapacity);
            } else {
                boolean exists = ff.exists(keyFile);
                if (!exists) {
                    LOG.error().$(path).$(" not found").$();
                    throw CairoException.fileNotFound().put("index does not exist [path=").put(path).put(']');
                }
                keyMem.of(ff, keyFile, configuration.getDataIndexKeyAppendPageSize(), ff.length(keyFile), MemoryTag.MMAP_INDEX_WRITER);
            }

            long keyMemSize = keyMem.getAppendOffset();
            // check if key file header is present
            if (keyMemSize < BitmapIndexUtils.KEY_FILE_RESERVED) {
                // Don't truncate the file on close. A failed ff.length() maps a non-empty
                // file as empty, and a truncating close would destroy the index.
                keyMem.close(false);
                LOG.error().$("file too short [corrupt] [path=").$(path).I$();
                throw CairoException.critical(0).put("Index file too short (w): ").put(path);
            }

            // verify header signature
            if (keyMem.getByte(BitmapIndexUtils.KEY_RESERVED_OFFSET_SIGNATURE) != BitmapIndexUtils.SIGNATURE) {
                LOG.error().$("unknown format [corrupt] ").$(path).$();
                throw CairoException.critical(0).put("Unknown format: ").put(path);
            }

            // verify key count
            this.keyCount = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT);
            if (keyMemSize < keyMemSize()) {
                LOG.error().$("key count does not match file length [corrupt] of ").$(path).$(" [keyCount=").$(keyCount).I$();
                throw CairoException.critical(0).put("Key count does not match file length of ").put(path);
            }

            // check if sequence is intact
            if (keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK) != keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE)) {
                LOG.error().$("sequence mismatch [corrupt] at ").$(path).$();
                throw CairoException.critical(0).put("Sequence mismatch on ").put(path);
            }

            this.valueMemSize = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_VALUE_MEM_SIZE);
            if (this.valueMemSize > 0) {
                final LPSZ vName = BitmapIndexUtils.valueFileName(path.trimTo(plen), name, columnNameTxn);
                final long vActual = ff.length(vName);
                final long vMinLength = BitmapIndexUtils.getMinValueFileLength(
                        this.valueMemSize,
                        keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_BLOCK_VALUE_COUNT) - 1
                );
                if (vMinLength > vActual) {
                    throw CairoException.critical(0)
                            .put("bitmap index value file too short [valueMemSize=").put(this.valueMemSize)
                            .put(", minLength=").put(vMinLength)
                            .put(", actual=").put(vActual).put(", path=").put(vName).put(']');
                }
                if (this.valueMemSize > vActual) {
                    LOG.info().$("extending bitmap index value file to its published size [path=").$(vName)
                            .$(", length=").$(vActual)
                            .$(", valueMemSize=").$(this.valueMemSize)
                            .I$();
                }
            }
            valueMem.of(
                    ff,
                    BitmapIndexUtils.valueFileName(path.trimTo(plen), name, columnNameTxn),
                    configuration.getDataIndexValueAppendPageSize(),
                    this.valueMemSize,
                    MemoryTag.MMAP_INDEX_WRITER
            );

            if (init) {
                assert valueMemSize == 0;
                valueMem.truncate();
            }

            // block value count is always a power of two
            // to calculate remainder we use faster 'x & (count-1)', which is equivalent to (x % count)
            this.blockValueCountMod = keyMem.getInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_BLOCK_VALUE_COUNT) - 1;
            if (blockValueCountMod < 1) {
                LOG.error()
                        .$("corrupt file [name=").$(path)
                        .$(", valueMemSize=").$(valueMemSize)
                        .$(", blockValueCountMod=").$(blockValueCountMod)
                        .I$();
                throw CairoException.critical(0).put("corrupt file ").put(path);
            }
            this.blockCapacity = (blockValueCountMod + 1) * 8 + BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED;
        } catch (Throwable e) {
            this.close();
            throw e;
        } finally {
            path.trimTo(plen);
        }
    }

    public void rollbackConditionally(long row) {
        final long currentMaxRow;
        if (row >= 0 && ((currentMaxRow = getMaxValue()) < 1 || currentMaxRow >= row)) {
            if (row == 0) {
                truncate();
            } else {
                rollbackValues(row - 1);
            }
        }
    }

    /**
     * Rolls values back. Remove values that are strictly greater than given maximum. Empty value blocks
     * will also be removed as well as blank space at end of value memory.
     *
     * @param maxValue maximum value allowed in index.
     */
    public void rollbackValues(long maxValue) {
        long maxValueBlockOffset = 0;
        for (int k = 0; k < keyCount; k++) {
            long blockOffset = rollbackKeyValues(k, maxValue);
            if (blockOffset > maxValueBlockOffset) {
                maxValueBlockOffset = blockOffset;
            }
        }
        final long newValueMemSize = maxValueBlockOffset + blockCapacity;
        Unsafe.storeFence();
        // Grow the value file to the size before publishing it, as allocateValueBlockAndStore() does: readers and
        // the next writer open take the published size as covered by the file. With no keys left this publishes
        // one block that nothing has written yet, past the file a new writer maps when the block is large.
        valueMem.jumpTo(newValueMemSize);
        valueMemSize = newValueMemSize;
        updateValueMemSize();
        setMaxValue(maxValue);
    }

    /**
     * Rolls back values strictly greater than {@code maxValue} for {@code key} alone, after a single
     * {@link #add(int, long)} call whose caller recorded {@code prevValueMemSize} right before it.
     */
    public void rollbackValues(int key, long maxValue, long prevValueMemSize) {
        if (!keyMem.isOpen() || !valueMem.isOpen()) {
            throw CairoException.critical(0).put("bitmap index writer is closed");
        }
        if (key < keyCount) {
            rollbackKeyValues(key, maxValue);
        }
        final long newValueMemSize = keyCount > 0 ? Math.max(prevValueMemSize, blockCapacity) : prevValueMemSize;
        if (valueMemSize != newValueMemSize) {
            Unsafe.storeFence();
            valueMem.jumpTo(newValueMemSize);
            valueMemSize = newValueMemSize;
            updateValueMemSize();
        }
        setMaxValue(maxValue);
    }

    public void setMaxValue(long maxValue) {
        keyMem.putLong(MAX_VALUE_OFFSET, maxValue);
    }

    public void sync(boolean async) {
        // valueMem (.v, data) before keyMem (.k, pointer): a crash must never leave the key file
        // referencing value-block offsets that are not yet durable. Matches PostingIndexWriter.sync.
        valueMem.sync(async);
        keyMem.sync(async);
    }

    /**
     * fsync the index files after {@link #sync(boolean)}'s msync, in the same value-before-key order.
     * Lets a save point's single trailing device barrier cover them: fcntl(2) words that guarantee as
     * applying to data "fsync'd on the same device before".
     */
    public void fsyncFiles() {
        fsyncIfOpen(valueMem.getFd());
        fsyncIfOpen(keyMem.getFd());
    }

    private void fsyncIfOpen(long fd) {
        if (fd != -1) {
            ff.fsync(fd);
        }
    }

    /**
     * Batched flush, stage 2 (Linux): waits for both index files' writeback to reach the device cache.
     * Order does not matter, as for kicks.
     */
    public void syncFlushDrain() {
        valueMem.syncFlushDrain();
        keyMem.syncFlushDrain();
    }

    /**
     * Batched flush, stage 3: finishes both index files, the .v (data) before the .k (pointer), the order
     * {@link #sync(boolean)} uses, so a memory that flushes in this stage never exposes a key block beyond
     * the durable value data.
     */
    public void syncFlushFinishIfExtended() {
        valueMem.syncFlushFinishIfExtended();
        keyMem.syncFlushFinishIfExtended();
    }

    /**
     * Batched flush, stage 1 (Linux): starts writeback of both index files without waiting. Kicks flush
     * nothing to the device, so the value and key order does not matter here.
     */
    public void syncFlushKick() {
        valueMem.syncFlushKick();
        keyMem.syncFlushKick();
    }

    /**
     * Empties the index in place. A reader and the next writer open accept the key file at whatever instant a process
     * kill stops this:
     * <ul>
     *     <li>the signature, the block value count and the sequence pair keep their values;</li>
     *     <li>the key count drops to zero before any entry it covers changes;</li>
     *     <li>the value memory size drops to zero before the value file shrinks.</li>
     * </ul>
     * A kill after the key count drops and before this zeroes the entries leaves stale entries above the key count,
     * which add() zeroes before a new key covers them, see zeroSkippedKeys(). The header changes without the sequence
     * protocol: a kill between its two halves would leave them unequal, and the writer open refuses such a key file.
     * Emptying in place was never safe for a reader that maps the index, since the files shrink under its mapping:
     * TRUNCATE TABLE keeps readers out with CairoEngine.lockReaders().
     */
    public void truncate() {
        keyMem.putInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT, 0);
        Unsafe.storeFence();
        keyMem.putLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_VALUE_MEM_SIZE, 0);
        keyMem.putLong(MAX_VALUE_OFFSET, -1);
        Unsafe.storeFence();
        keyMem.truncateKeepHeader(BitmapIndexUtils.KEY_FILE_RESERVED);
        valueMem.truncate();
        keyCount = 0;
        valueMemSize = 0;
    }

    private void addValueBlockAndStoreValue(long offset, long valueBlockOffset, long valueCount, long value) {
        long newValueBlockOffset = allocateValueBlockAndStore(value);

        // update block linkage before we increase count
        // this is important to index readers, which will act on value count they read

        // we subtract 8 because we have just written long value
        // update this block reference to previous block
        valueMem.putLong(valueMemSize - BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED, valueBlockOffset);

        // update previous block' "next" block reference to this block
        valueMem.putLong(valueBlockOffset + blockCapacity - BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED + 8, newValueBlockOffset);

        // update count and last value block offset for the key
        // in atomic fashion
        // we make sure count is always written _after_ new value block is added
        Unsafe.storeFence();
        keyMem.putLong(offset, valueCount + 1);
        Unsafe.storeFence();

        // don't set first block offset here
        // it would have been done when this key was first created

        // write last block offset because it changed in this scenario
        assert newValueBlockOffset < valueMemSize;
        keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET, newValueBlockOffset);
        Unsafe.storeFence();

        // write count check
        keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK, valueCount + 1);
        Unsafe.storeFence();

        // we are done adding value to new block of values
    }

    private long allocateValueBlockAndStore(long value) {
        // Raise the max value before memory grows: block allocation is the only way add() can fail, and
        // rollbackConditionally trusts the max value to tell whether rows at or above the append offset are
        // indexed. Values within an add loop ascend, so at the point of failure it covers every stored value,
        // including those appended into existing blocks, and a retry rolls them back instead of indexing the
        // same rows a second time.
        if (value > keyMem.getLong(MAX_VALUE_OFFSET)) {
            keyMem.putLong(MAX_VALUE_OFFSET, value);
        }
        long newValueBlockOffset = valueMemSize;

        // Grow the value file to the end of the block, from the offset the block is placed at, before writing to
        // it or publishing it: a failure to grow then leaves the index as it was, and the published size is always
        // covered by the file. Growing relative to the append cursor instead left the file up to a block short
        // whenever the cursor lagged the size, as after rollbackValues() on an index with no keys.
        valueMem.jumpTo(newValueBlockOffset + blockCapacity);

        // store our value
        valueMem.putLong(newValueBlockOffset, value);

        // make sure we change value memory size after jump was successful
        valueMemSize += blockCapacity;

        // must update value mem size in key memory header
        // so that index can be opened correctly next time it loads
        updateValueMemSize();
        return newValueBlockOffset;
    }

    private void appendValue(long offset, long valueBlockOffset, long valueCount, int valueCellIndex, long value) {
        // first set value
        valueMem.putLong(valueBlockOffset + valueCellIndex * 8L, value);
        Unsafe.storeFence();
        // update count and last value block offset for the key
        // in atomic fashion
        keyMem.putLong(offset, valueCount + 1);
        // write count check
        keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK, valueCount + 1);
    }

    private void initValueBlockAndStoreValue(long offset, long value) {
        long newValueBlockOffset = allocateValueBlockAndStore(value);

        // don't need to update linkage, value count is less than block size
        // index readers must not access linkage information in this case

        // now update key entry in atomic fashion
        // update count and last value block offset for the key
        // in atomic fashion
        Unsafe.storeFence();
        keyMem.putLong(offset, 1);
        Unsafe.storeFence();

        // first and last blocks are the same
        keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_FIRST_VALUE_BLOCK_OFFSET, newValueBlockOffset);
        keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET, newValueBlockOffset);
        Unsafe.storeFence();

        // write count check
        keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK, 1);
        Unsafe.storeFence();
    }

    private long keyMemSize() {
        return this.keyCount * BitmapIndexUtils.KEY_ENTRY_SIZE + BitmapIndexUtils.KEY_FILE_RESERVED;
    }

    private long rollbackKeyValues(int k, long maxValue) {
        long offset = BitmapIndexUtils.getKeyEntryOffset(k);
        long valueCount = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);

        // do we have anything for the key?
        if (valueCount > 0) {
            long blockOffset = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET);
            // The header guards at open time only validate the key file as a whole; a torn or corrupt
            // per-key entry can point past the mapped value extent. The seek below dereferences the
            // offset without a bounds check, so on a production build that is a wild read, not an
            // exception. Refuse it here, by name, so recovery fails cleanly instead of crashing.
            if (blockOffset < 0 || blockOffset + blockCapacity > valueMemSize) {
                throw CairoException.critical(0)
                        .put("bitmap index value block offset is out of bounds [key=").put(k)
                        .put(", valueBlockOffset=").put(blockOffset)
                        .put(", blockCapacity=").put(blockCapacity)
                        .put(", valueMemSize=").put(valueMemSize)
                        .put(", fd=").put(valueMem.getFd()).put(']');
            }
            BitmapIndexUtils.seekValueBlockRTL(valueCount, blockOffset, valueMem, maxValue, blockValueCountMod, SEEKER);

            if (valueCount != seekValueCount || blockOffset != seekValueBlockOffset) {
                // set new value count
                keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT, seekValueCount);

                if (blockOffset != seekValueBlockOffset) {
                    Unsafe.storeFence();
                    keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET, seekValueBlockOffset);
                    Unsafe.storeFence();
                }
                keyMem.putLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_COUNT_CHECK, seekValueCount);
            }

            return seekValueBlockOffset;
        }
        return 0;
    }

    private void seek(long count, long offset) {
        this.seekValueCount = count;
        this.seekValueBlockOffset = offset;
    }

    private void updateValueMemSize() {
        long seq = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE) + 1;
        keyMem.putLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE, seq);
        Unsafe.storeFence();
        keyMem.putLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_VALUE_MEM_SIZE, valueMemSize);
        Unsafe.storeFence();
        keyMem.putLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK, seq);
    }

    // updateKeyCount() makes every entry from the key count up to a new key a live key, which must hold zeros. The
    // entries start at the header end whatever count the header holds: of() also accepts a negative one. Past the key
    // file length that of() mapped they hold zeros: the file grows with zeros, and add() writes above the key count only
    // the entry it then covers. Below it, a process killed inside truncate() after the key count dropped, or inside add()
    // before it raised the key count, can leave old entries. Writes only when it finds a non-zero byte, so that the
    // pages of a clean key file stay clean. The append offset of keyMem stays at the length of() mapped: puts at an
    // offset and extensions keep it, and truncate() moves it to the header end once it has zeroed the entries. Over
    // SKIPPED_KEYS_SEEK_MIN_BYTES or more, it reads only the runs that the file system may hold as non-zero.
    private void zeroSkippedKeys(long keyOffset) {
        final long lo = BitmapIndexUtils.getKeyEntryOffset(Math.max(keyCount, 0));
        final long hi = Math.min(keyOffset, keyMem.getAppendOffset());
        if (hi - lo >= SKIPPED_KEYS_SEEK_MIN_BYTES) {
            zeroSkippedKeysInDataRuns(lo, hi);
        } else if (hi > lo) {
            zeroSkippedKeysIfNotZero(lo, hi);
        }
    }

    // A no-truncate close, as a rollback makes, leaves up to a key append page of the key file past the last entry that
    // was allocated and never written. Reading it faults in every page of it, and on tmpfs zeroes each one, while the
    // file system reports it as a hole, which reads as zeros. This reads only the runs of [lo, hi) that the file system
    // reports as data, which include pages written through a mapping and not written back yet, and the whole range
    // when the file system cannot tell. It trusts no other answer: a hole or data before the offset it asked about, or
    // data where it was told a hole starts, makes it read the rest. It asks for every run before it reads any: reading
    // a run through the mapping reads ahead the pages past it, and ext4 and XFS report pages read ahead as data. It
    // asks where a hole starts first, so that one question settles skipped entries that all lie in data, and two the
    // usual data run followed by holes.
    private void zeroSkippedKeysInDataRuns(long lo, long hi) {
        final FilesFacade keyFf = keyMem.getFilesFacade();
        final long keyFd = keyMem.getFd();
        int runCount = 0;
        // where the rest of [lo, hi), read whole, starts: hi when nothing past the runs is left to read
        long restLo = hi;
        long pos = lo;
        // whether a hole starts at pos: the file system said so, or a data run ends there
        boolean isHoleAtPos = false;
        while (pos < hi) {
            if (!isHoleAtPos) {
                final long holeLo = keyFf.seekHole(keyFd, pos);
                if (holeLo < pos) {
                    // the file system cannot tell
                    restLo = pos;
                    break;
                }
                if (holeLo > pos) {
                    if (runCount == SKIPPED_KEYS_MAX_DATA_RUNS) {
                        // too many runs to ask about each
                        restLo = pos;
                        break;
                    }
                    dataRuns[2 * runCount] = pos;
                    pos = dataRuns[2 * runCount + 1] = Math.min(holeLo, hi);
                    runCount++;
                    isHoleAtPos = true;
                    continue;
                }
            }
            final long dataLo = keyFf.seekData(keyFd, pos);
            if (dataLo == -1 || dataLo >= hi) {
                // only holes from pos to hi
                break;
            }
            if (dataLo <= pos) {
                // the file system cannot tell, or reports data where a hole starts
                restLo = pos;
                break;
            }
            pos = dataLo;
            isHoleAtPos = false;
        }
        for (int i = 0; i < runCount; i++) {
            zeroSkippedKeysIfNotZero(dataRuns[2 * i], dataRuns[2 * i + 1]);
        }
        if (restLo < hi) {
            zeroSkippedKeysIfNotZero(restLo, hi);
        }
    }

    private void zeroSkippedKeysIfNotZero(long lo, long hi) {
        final long address = keyMem.addressOf(lo);
        final long size = hi - lo;
        if (isScannedKeyBytesCounterEnabled) {
            testScannedKeyBytes.addAndGet(size);
        }
        if (!isZeroFilled(address, size)) {
            Vect.memset(address, size, 0);
            testZeroedKeyBytes.addAndGet(size);
        }
    }

    void updateKeyCount(int key) {
        keyCount = key + 1;

        // also write key count to header of key memory
        long seq = keyMem.getLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE) + 1;
        keyMem.putLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE, seq);
        Unsafe.storeFence();
        keyMem.putInt(BitmapIndexUtils.KEY_RESERVED_OFFSET_KEY_COUNT, keyCount);
        Unsafe.storeFence();
        keyMem.putLong(BitmapIndexUtils.KEY_RESERVED_OFFSET_SEQUENCE_CHECK, seq);
    }

    private class Cursor implements RowCursor {
        private long valueBlockOffset;
        private long valueCount;

        @Override
        public boolean hasNext() {
            return valueCount > 0;
        }

        @Override
        public long next() {
            long cellIndex = getValueCellIndex(--valueCount);
            long result = valueMem.getLong(valueBlockOffset + cellIndex * 8);
            if (cellIndex == 0 && valueCount > 0) {
                // we are at edge of block right now, next value will be in previous block
                jumpToPreviousValueBlock();
            }
            return result;
        }

        private long getPreviousBlock(long currentValueBlockOffset) {
            return valueMem.getLong(currentValueBlockOffset + blockCapacity - BitmapIndexUtils.VALUE_BLOCK_FILE_RESERVED);
        }

        private long getValueCellIndex(long absoluteValueIndex) {
            return absoluteValueIndex & blockValueCountMod;
        }

        private void jumpToPreviousValueBlock() {
            valueBlockOffset = getPreviousBlock(valueBlockOffset);
        }

        void of(int key) {
            assert key > -1 : "key must be positive integer: " + key;
            long offset = BitmapIndexUtils.getKeyEntryOffset(key);
            this.valueCount = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_VALUE_COUNT);
            assert valueCount > -1;
            this.valueBlockOffset = keyMem.getLong(offset + BitmapIndexUtils.KEY_ENTRY_OFFSET_LAST_VALUE_BLOCK_OFFSET);
        }
    }
}
