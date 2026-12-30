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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.log.Log;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;

/**
 * Bounded LRU cache of parsed external Parquet file footers and read-only memory mappings
 * for {@code read_parquet()}.
 * <p>
 * Entries are validated on every lookup against
 * {@code (dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec)} via {@code stat(2)},
 * and newly mapped files record the exact identity of their open descriptor via {@code fstat(2)}
 * before closing the descriptor so replaced, overwritten, or deleted files never serve stale
 * metadata. Active cursors and pinned {@link BufferOwner} batches hold references on
 * {@link CachedParquetFile}; eviction drops only the cache's own reference so in-flight
 * readers remain valid until their final release.
 */
public final class ParquetFooterCache implements QuietCloseable {
    public static final int DEFAULT_MAX_ENTRIES = 64;
    public static final int FILE_IDENTITY_LONGS = 7;
    public static final long FILE_IDENTITY_BYTES = FILE_IDENTITY_LONGS * Long.BYTES;
    private static final int STAT_BUF_LONGS = FILE_IDENTITY_LONGS;
    private static final long STAT_BUF_BYTES = FILE_IDENTITY_BYTES;
    private final Utf8SequenceObjHashMap<Entry> entries = new Utf8SequenceObjHashMap<>();
    private final int maxEntries;
    private final Object statLock = new Object();
    private @Nullable Entry head;
    private long hits;
    private boolean isClosed;
    private boolean isStatClosed;
    private long misses;
    private long statBuf;
    private @Nullable Entry tail;

    public ParquetFooterCache() {
        this(DEFAULT_MAX_ENTRIES);
    }

    public ParquetFooterCache(int maxEntries) {
        this.maxEntries = Math.max(0, maxEntries);
    }

    /**
     * Acquires a reference-counted {@link CachedParquetFile} for {@code path}. The caller owns
     * one reference and must release it via {@link CachedParquetFile#release(Throwable)}.
     */
    public CachedParquetFile acquire(FilesFacade ff, LPSZ path, Log log) {
        if (Os.isWindows() || maxEntries == 0 || !ff.isCachingSafe()) {
            return openFresh(ff, path, log, false, null);
        }
        final long dev;
        final long ino;
        final long size;
        final long mtimeSec;
        final long mtimeNsec;
        final long ctimeSec;
        final long ctimeNsec;
        final boolean isStatOk;
        final boolean isCacheClosed;
        synchronized (statLock) {
            isCacheClosed = isStatClosed;
            if (isCacheClosed) {
                isStatOk = false;
                dev = ino = size = mtimeSec = mtimeNsec = ctimeSec = ctimeNsec = 0;
            } else {
                if (statBuf == 0) {
                    statBuf = Unsafe.malloc(STAT_BUF_BYTES, MemoryTag.NATIVE_TABLE_READER);
                }
                isStatOk = statFileIdentity0(path.ptr(), statBuf) == 0;
                if (isStatOk) {
                    dev = Unsafe.getLong(statBuf);
                    ino = Unsafe.getLong(statBuf + Long.BYTES);
                    size = Unsafe.getLong(statBuf + 2L * Long.BYTES);
                    mtimeSec = Unsafe.getLong(statBuf + 3L * Long.BYTES);
                    mtimeNsec = Unsafe.getLong(statBuf + 4L * Long.BYTES);
                    ctimeSec = Unsafe.getLong(statBuf + 5L * Long.BYTES);
                    ctimeNsec = Unsafe.getLong(statBuf + 6L * Long.BYTES);
                } else {
                    dev = ino = size = mtimeSec = mtimeNsec = ctimeSec = ctimeNsec = 0;
                }
            }
        }
        if (isCacheClosed) {
            return openFresh(ff, path, log, false, null);
        }
        if (!isStatOk) {
            evictPath(path);
            return openFresh(ff, path, log, false, null);
        }

        CachedParquetFile stale = null;
        synchronized (this) {
            if (!isClosed) {
                final Entry existing = entries.get(path);
                if (existing != null) {
                    if (existing.matches(dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec)) {
                        moveToHead(existing);
                        existing.file.retain();
                        hits++;
                        return existing.file;
                    }
                    unlink(existing);
                    entries.remove(existing.key);
                    stale = existing.file;
                }
            }
        }
        if (stale != null) {
            CairoException.rethrowCleanupFailure(stale.release(null));
        }

        final long[] openedIdentity = new long[STAT_BUF_LONGS];
        final CachedParquetFile fresh = openFresh(ff, path, log, true, openedIdentity);
        final long fdDev = openedIdentity[0];
        final long fdIno = openedIdentity[1];
        final long fdSize = openedIdentity[2];
        final long fdMtimeSec = openedIdentity[3];
        final long fdMtimeNsec = openedIdentity[4];
        final long fdCtimeSec = openedIdentity[5];
        final long fdCtimeNsec = openedIdentity[6];
        if (fdSize != fresh.getFileSize()) {
            // fstat failed, cache closed concurrently, or size changed between fstat and length;
            // return the opened file uncached so future opens re-stat cleanly.
            synchronized (this) {
                misses++;
            }
            return fresh;
        }

        CachedParquetFile replaced = null;
        ObjList<CachedParquetFile> evicted = null;
        final Utf8String key = Utf8String.newInstance(path);
        synchronized (this) {
            misses++;
            if (!isClosed && maxEntries > 0) {
                final Entry prior = entries.get(key);
                if (prior != null) {
                    unlink(prior);
                    entries.remove(prior.key);
                    replaced = prior.file;
                }
                fresh.retain();
                final Entry entry = new Entry(key, fresh, fdDev, fdIno, fdSize, fdMtimeSec, fdMtimeNsec, fdCtimeSec, fdCtimeNsec);
                entries.put(key, entry);
                linkHead(entry);
                while (entries.size() > maxEntries && tail != null) {
                    final Entry victim = tail;
                    unlink(victim);
                    entries.remove(victim.key);
                    if (evicted == null) {
                        evicted = new ObjList<>(2);
                    }
                    evicted.add(victim.file);
                }
            }
        }

        Throwable failure = null;
        if (replaced != null) {
            failure = replaced.release(failure);
        }
        if (evicted != null) {
            for (int i = 0, n = evicted.size(); i < n; i++) {
                failure = evicted.getQuick(i).release(failure);
            }
        }
        if (failure != null) {
            failure = fresh.release(failure);
            CairoException.rethrowCleanupFailure(failure);
        }
        return fresh;
    }

    /**
     * Evicts all cached entries and frees the native stat scratch buffer. Active cursors keep
     * their own references until closed.
     */
    public void clear() {
        evictAll(false);
    }

    @Override
    public void close() {
        evictAll(true);
    }

    public synchronized long getHits() {
        return hits;
    }

    public synchronized long getMisses() {
        return misses;
    }

    public synchronized int getSize() {
        return entries.size();
    }

    /**
     * Evicts all cached entries so idle descriptors and mappings are returned to the OS.
     * Returns true when at least one entry was evicted.
     */
    public boolean releaseInactive() {
        return evictAll(false);
    }

    /**
     * Populates {@code outPtr} with {@code [dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec]}
     * for an already-open OS file descriptor via {@code fstat(2)}. Returns {@code 0} on success.
     */
    public static int fstatFileIdentity(int osFd, long outPtr) {
        return fstatFileIdentity0(osFd, outPtr);
    }

    /**
     * Populates {@code outPtr} with {@code [dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec]}
     * for the NUL-terminated path at {@code pathPtr} via {@code stat(2)}. Returns {@code 0} on success.
     */
    public static int statFileIdentity(long pathPtr, long outPtr) {
        return statFileIdentity0(pathPtr, outPtr);
    }

    private static native int fstatFileIdentity0(int osFd, long outPtr);

    private static native int statFileIdentity0(long pathPtr, long outPtr);

    private boolean fstatOpenedFd(long fd, long[] out) {
        final int osFd = Files.toOsFd(fd);
        synchronized (statLock) {
            if (isStatClosed) {
                return false;
            }
            if (statBuf == 0) {
                statBuf = Unsafe.malloc(STAT_BUF_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            if (fstatFileIdentity0(osFd, statBuf) != 0) {
                return false;
            }
            out[0] = Unsafe.getLong(statBuf);
            out[1] = Unsafe.getLong(statBuf + Long.BYTES);
            out[2] = Unsafe.getLong(statBuf + 2L * Long.BYTES);
            out[3] = Unsafe.getLong(statBuf + 3L * Long.BYTES);
            out[4] = Unsafe.getLong(statBuf + 4L * Long.BYTES);
            out[5] = Unsafe.getLong(statBuf + 5L * Long.BYTES);
            out[6] = Unsafe.getLong(statBuf + 6L * Long.BYTES);
            return true;
        }
    }

    private CachedParquetFile openFresh(FilesFacade ff, LPSZ path, Log log, boolean isBypassFdCache, @Nullable long[] openedIdentity) {
        long fd = -1;
        long addr = 0;
        long fileSize = 0;
        ParquetFileDecoder decoder = null;
        try {
            fd = isBypassFdCache ? TableUtils.openRONoCache(ff, path, log) : TableUtils.openRO(ff, path, log);
            if (openedIdentity != null) {
                if (!fstatOpenedFd(fd, openedIdentity)) {
                    openedIdentity[2] = -1L;
                }
            }
            fileSize = ff.length(fd);
            addr = isBypassFdCache
                    ? TableUtils.mapRONoCache(ff, fd, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER)
                    : TableUtils.mapRO(ff, fd, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            if (fileSize > 0) {
                // Disable Linux sequential readahead on whole-file Parquet mappings so striding across
                // row groups for a subset of columns does not pull adjacent unrequested columns into page cache.
                ff.madvise(addr, fileSize, Files.POSIX_MADV_RANDOM);
            }
            if (isBypassFdCache && !Os.isWindows()) {
                // On POSIX, an active mmap stays valid after closing its fd, avoiding holding open
                // descriptors in the cache and preventing FdCache path collisions across file swaps.
                ff.close(fd);
                fd = -1;
            }
            decoder = new ParquetFileDecoder();
            decoder.of(addr, fileSize, MemoryTag.NATIVE_TABLE_READER);
            final CachedParquetFile file = new CachedParquetFile(ff, fd, addr, fileSize, decoder);
            fd = -1;
            addr = 0;
            decoder = null;
            return file;
        } catch (Throwable th) {
            Misc.freeBestEffort(th, decoder);
            if (fd != -1) {
                try {
                    ff.close(fd);
                } catch (Throwable cleanup) {
                    Misc.foldCleanupFailure(th, cleanup);
                }
            }
            if (addr != 0) {
                try {
                    ff.munmap(addr, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                } catch (Throwable cleanup) {
                    Misc.foldCleanupFailure(th, cleanup);
                }
            }
            throw th;
        }
    }

    private boolean evictAll(boolean isClosing) {
        ObjList<CachedParquetFile> removed = null;
        synchronized (this) {
            if (isClosing) {
                isClosed = true;
            }
            if (entries.size() > 0) {
                removed = new ObjList<>(entries.size());
                for (Entry cur = head; cur != null; cur = cur.next) {
                    removed.add(cur.file);
                }
                entries.clear();
                head = null;
                tail = null;
            }
        }
        synchronized (statLock) {
            if (isClosing) {
                isStatClosed = true;
            }
            if (statBuf != 0) {
                statBuf = Unsafe.free(statBuf, STAT_BUF_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
        }
        if (removed == null) {
            return false;
        }
        Throwable failure = null;
        for (int i = 0, n = removed.size(); i < n; i++) {
            failure = removed.getQuick(i).release(failure);
        }
        CairoException.rethrowCleanupFailure(failure);
        return true;
    }

    private void evictPath(LPSZ path) {
        CachedParquetFile stale = null;
        synchronized (this) {
            final Entry existing = entries.get(path);
            if (existing != null) {
                unlink(existing);
                entries.remove(existing.key);
                stale = existing.file;
            }
        }
        if (stale != null) {
            CairoException.rethrowCleanupFailure(stale.release(null));
        }
    }

    private void linkHead(Entry entry) {
        entry.prev = null;
        entry.next = head;
        if (head != null) {
            head.prev = entry;
        } else {
            tail = entry;
        }
        head = entry;
    }

    private void moveToHead(Entry entry) {
        if (entry == head) {
            return;
        }
        unlink(entry);
        linkHead(entry);
    }

    private void unlink(Entry entry) {
        final Entry prev = entry.prev;
        final Entry next = entry.next;
        if (prev != null) {
            prev.next = next;
        } else {
            head = next;
        }
        if (next != null) {
            next.prev = prev;
        } else {
            tail = prev;
        }
        entry.prev = null;
        entry.next = null;
    }

    /**
     * Reference-counted owner of an external Parquet file's descriptor, read-only mapping, and
     * parsed native {@link ParquetFileDecoder} metadata. Serves directly as a lasting
     * {@link BufferOwner} so downstream batches pin the mapping and metadata until released.
     */
    public static final class CachedParquetFile extends BufferOwner {
        private final ParquetFileDecoder decoder;
        private final FilesFacade ff;
        private final long fileSize;
        private long addr;
        private long fd;

        CachedParquetFile(FilesFacade ff, long fd, long addr, long fileSize, ParquetFileDecoder decoder) {
            this.ff = ff;
            this.fd = fd;
            this.addr = addr;
            this.fileSize = fileSize;
            this.decoder = decoder;
            acquire();
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            failure = Misc.freeBestEffort(failure, decoder);
            if (fd != -1) {
                try {
                    ff.close(fd);
                    fd = -1;
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            if (addr != 0) {
                try {
                    ff.munmap(addr, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    addr = 0;
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            return failure;
        }

        public long getAddr() {
            return addr;
        }

        @Override
        public long getCapacity() {
            return 0;
        }

        public ParquetFileDecoder getDecoder() {
            return decoder;
        }

        public long getFileSize() {
            return fileSize;
        }

        @Override
        public @Nullable MemoryTracker getMemoryTracker() {
            return null;
        }

        public boolean hasResources() {
            return fd != -1 || addr != 0;
        }

        @Override
        public boolean isLasting() {
            return true;
        }
    }

    private static final class Entry {
        private final long ctimeNsec;
        private final long ctimeSec;
        private final long dev;
        private final CachedParquetFile file;
        private final long ino;
        private final Utf8String key;
        private final long mtimeNsec;
        private final long mtimeSec;
        private final long size;
        private @Nullable Entry next;
        private @Nullable Entry prev;

        Entry(
                Utf8String key,
                CachedParquetFile file,
                long dev,
                long ino,
                long size,
                long mtimeSec,
                long mtimeNsec,
                long ctimeSec,
                long ctimeNsec
        ) {
            this.key = key;
            this.file = file;
            this.dev = dev;
            this.ino = ino;
            this.size = size;
            this.mtimeSec = mtimeSec;
            this.mtimeNsec = mtimeNsec;
            this.ctimeSec = ctimeSec;
            this.ctimeNsec = ctimeNsec;
        }

        boolean matches(long dev, long ino, long size, long mtimeSec, long mtimeNsec, long ctimeSec, long ctimeNsec) {
            return this.dev == dev
                    && this.ino == ino
                    && this.size == size
                    && this.mtimeSec == mtimeSec
                    && this.mtimeNsec == mtimeNsec
                    && this.ctimeSec == ctimeSec
                    && this.ctimeNsec == ctimeNsec;
        }
    }

    static {
        Os.init();
    }
}
