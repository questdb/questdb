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
import io.questdb.cairo.read.IoParquetFile;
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
import org.jetbrains.annotations.TestOnly;

/**
 * Bounded LRU cache of parsed external Parquet file footers and explicit-read snapshot buffers
 * for {@code read_parquet()}.
 * <p>
 * External files are read strictly via {@code pread} ({@link FilesFacade#read}) and never via
 * {@code mmap}, so concurrent in-place truncation or overwrite ({@code cp}/{@code ftruncate})
 * cannot raise {@code SIGBUS}. Entries are validated on every lookup against
 * {@code (dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec)} via {@code stat(2)} /
 * {@code fstat(2)}, and before/after {@code fstat(2)} checks fail cleanly when a file mutates
 * while it is being read. Active cursors and pinned {@link BufferOwner} batches hold references on
 * {@link CachedParquetFile}; eviction drops only the cache's own reference so in-flight readers
 * remain valid until their final release.
 */
public final class ParquetFooterCache implements QuietCloseable {
    public static final int DEFAULT_MAX_ENTRIES = 64;
    public static final long DEFAULT_MAX_SNAPSHOT_FILE_BYTES = 16L << 20;
    public static final int FILE_IDENTITY_LONGS = 7;
    public static final long FILE_IDENTITY_BYTES = FILE_IDENTITY_LONGS * Long.BYTES;
    public static final long MAX_CACHED_DATA_BYTES = 256L << 20;
    private static final long READ_CHUNK_BYTES = 4L << 20;
    private static final int STAT_BUF_LONGS = FILE_IDENTITY_LONGS;
    private static final long STAT_BUF_BYTES = FILE_IDENTITY_BYTES;
    private static volatile @Nullable Runnable freeHookForTesting;
    private static volatile long maxSnapshotFileBytes = DEFAULT_MAX_SNAPSHOT_FILE_BYTES;
    private final Utf8SequenceObjHashMap<Entry> entries = new Utf8SequenceObjHashMap<>();
    private final int maxEntries;
    private final Object statLock = new Object();
    private long cachedDataBytes;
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

    public static long getMaxSnapshotFileBytes() {
        return maxSnapshotFileBytes;
    }

    /**
     * Populates {@code outPtr} with {@code [dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec]}
     * for an already-open OS file descriptor via {@code fstat(2)}. Returns {@code 0} on success.
     */
    public static int fstatFileIdentity(int osFd, long outPtr) {
        return fstatFileIdentity0(osFd, outPtr);
    }

    /**
     * Returns {@code true} when {@code fd}'s current {@code (size, mtimeSec, mtimeNsec)} still match
     * {@code expectedIdentity} captured at open time.
     */
    public static boolean matchesFdContent(long fd, long[] expectedIdentity) {
        if (Os.isWindows()) {
            return true;
        }
        final long[] current = new long[STAT_BUF_LONGS];
        if (!readFdIdentity(fd, current)) {
            return false;
        }
        return sameFileContent(expectedIdentity, current);
    }

    /**
     * Unified entry point for footer-only metadata reads (never calling {@code mmap} and never
     * reading column chunk payloads). Uses {@code cache} when non-null.
     */
    public static CachedParquetFile openFooter(
            @Nullable ParquetFooterCache cache,
            FilesFacade ff,
            LPSZ path,
            boolean isDirect,
            Log log
    ) {
        if (cache != null) {
            return cache.acquireFooter(ff, path, isDirect, log);
        }
        return openFreshFooter(ff, path, isDirect, false, log, null);
    }

    /**
     * Acquires a bounded explicit-read snapshot ({@link CachedParquetFile#hasDataBuffer()} is {@code true})
     * only when the external file is at most {@link #getMaxSnapshotFileBytes()} bytes (never calling
     * {@code mmap} and never allocating full-file native buffers for large files). Returns {@code null}
     * without allocating a data buffer when the file exceeds the snapshot cap, signaling callers to use
     * streaming {@code pread} extents instead.
     */
    public static @Nullable CachedParquetFile openSmallSnapshot(
            @Nullable ParquetFooterCache cache,
            FilesFacade ff,
            LPSZ path,
            Log log
    ) {
        if (cache != null) {
            return cache.acquireSmallSnapshot(ff, path, log);
        }
        return openFreshBuffered(ff, path, log, false, null);
    }

    /**
     * Test hook invoked in {@link CachedParquetFile#free(Throwable)} after native resources are
     * released, allowing tests to inject a deterministic close failure on external
     * {@code read_parquet()} cursors without relying on external {@code mmap}.
     */
    @TestOnly
    public static void setFreeHookForTesting(@Nullable Runnable hook) {
        freeHookForTesting = hook;
    }

    public static void setMaxSnapshotFileBytesForTest(long maxBytes) {
        maxSnapshotFileBytes = maxBytes;
    }

    /**
     * Captures {@code [dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec]} of {@code fd}
     * into {@code out} without holding any cache lock or persistent native buffer.
     */
    public static boolean readFdIdentity(long fd, long[] out) {
        if (Os.isWindows()) {
            return false;
        }
        final long buf = Unsafe.malloc(STAT_BUF_BYTES, MemoryTag.NATIVE_TABLE_READER);
        try {
            if (fstatFileIdentity0(Files.toOsFd(fd), buf) != 0) {
                return false;
            }
            copyIdentity(buf, out);
            return true;
        } finally {
            Unsafe.free(buf, STAT_BUF_BYTES, MemoryTag.NATIVE_TABLE_READER);
        }
    }

    /**
     * Returns {@code true} when two {@code fstat} identities have identical {@code (size, mtimeSec, mtimeNsec)}.
     */
    public static boolean sameFileContent(long[] a, long[] b) {
        return a[2] == b[2] && a[3] == b[3] && a[4] == b[4];
    }

    /**
     * Populates {@code outPtr} with {@code [dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec]}
     * for the NUL-terminated path at {@code pathPtr} via {@code stat(2)}. Returns {@code 0} on success.
     */
    public static int statFileIdentity(long pathPtr, long outPtr) {
        return statFileIdentity0(pathPtr, outPtr);
    }

    /**
     * Acquires a reference-counted {@link CachedParquetFile} holding a bounded explicit-read snapshot
     * when the file is within {@link #getMaxSnapshotFileBytes()}, or a footer-only entry when the file
     * exceeds the cap. The caller owns one reference and must release it via
     * {@link CachedParquetFile#release(Throwable)}.
     */
    public CachedParquetFile acquire(FilesFacade ff, LPSZ path, Log log) {
        final CachedParquetFile snapshot = acquireSmallSnapshot(ff, path, log);
        if (snapshot != null) {
            return snapshot;
        }
        return acquireFooter(ff, path, false, log);
    }

    /**
     * Acquires a reference-counted {@link CachedParquetFile} holding the parsed footer (and optional
     * cached tail buffer) for {@code path}, never calling {@code mmap} and never reading data chunks.
     */
    public CachedParquetFile acquireFooter(FilesFacade ff, LPSZ path, boolean isDirect, Log log) {
        if (Os.isWindows() || maxEntries == 0 || !ff.isCachingSafe()) {
            return openFreshFooter(ff, path, isDirect, false, log, null);
        }
        final long[] statIdentity = new long[STAT_BUF_LONGS];
        final int statResult = statPath(path, statIdentity);
        if (statResult == STAT_CLOSED) {
            return openFreshFooter(ff, path, isDirect, false, log, null);
        }
        if (statResult == STAT_FAILED) {
            evictPath(path);
            return openFreshFooter(ff, path, isDirect, false, log, null);
        }

        final CachedParquetFile hit = lookupHit(path, statIdentity, false);
        if (hit != null) {
            return hit;
        }

        final long[] openedIdentity = new long[STAT_BUF_LONGS];
        final CachedParquetFile fresh = openFreshFooter(ff, path, isDirect, true, log, openedIdentity);
        if (openedIdentity[2] != fresh.getFileSize()) {
            synchronized (this) {
                misses++;
            }
            return fresh;
        }
        return cacheEntry(path, fresh, openedIdentity);
    }

    /**
     * Acquires a cached footer for an already-open descriptor {@code fd} (used by {@link IoParquetFile}),
     * validating via {@code fstat(2)} to avoid TOCTOU races between path lookup and file open.
     * On a cache hit, {@code outStats} is set to {@code [0, 0]} with zero disk reads and zero Thrift parsing.
     */
    public CachedParquetFile acquireFooterForFd(
            FilesFacade ff,
            long fd,
            long fileSize,
            LPSZ path,
            boolean isDirect,
            @Nullable long[] openedIdentity,
            @Nullable long[] outStats,
            Log log
    ) {
        final boolean isCacheable = !Os.isWindows() && maxEntries > 0 && ff.isCachingSafe() && openedIdentity != null;
        if (isCacheable) {
            final CachedParquetFile hit = lookupHit(path, openedIdentity, false);
            if (hit != null) {
                if (outStats != null) {
                    outStats[0] = 0;
                    outStats[1] = 0;
                }
                return hit;
            }
        }

        final CachedParquetFile fresh = readFooterFromOpenFd(ff, fd, fileSize, isDirect, path, openedIdentity, outStats, true);
        if (!isCacheable || openedIdentity[2] != fileSize) {
            if (isCacheable) {
                synchronized (this) {
                    misses++;
                }
            }
            return fresh;
        }
        return cacheEntry(path, fresh, openedIdentity);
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

    public synchronized long getCachedDataBytes() {
        return cachedDataBytes;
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
     * Evicts all cached entries so idle buffers and decoders are returned to the OS.
     * Returns true when at least one entry was evicted.
     */
    public boolean releaseInactive() {
        return evictAll(false);
    }

    private static final int STAT_CLOSED = -1;
    private static final int STAT_FAILED = 0;
    private static final int STAT_OK = 1;

    private static void copyIdentity(long statBufPtr, long[] out) {
        out[0] = Unsafe.getLong(statBufPtr);
        out[1] = Unsafe.getLong(statBufPtr + Long.BYTES);
        out[2] = Unsafe.getLong(statBufPtr + 2L * Long.BYTES);
        out[3] = Unsafe.getLong(statBufPtr + 3L * Long.BYTES);
        out[4] = Unsafe.getLong(statBufPtr + 4L * Long.BYTES);
        out[5] = Unsafe.getLong(statBufPtr + 5L * Long.BYTES);
        out[6] = Unsafe.getLong(statBufPtr + 6L * Long.BYTES);
    }

    private static native int fstatFileIdentity0(int osFd, long outPtr);

    private static @Nullable CachedParquetFile openFreshBuffered(
            FilesFacade ff,
            LPSZ path,
            Log log,
            boolean isBypassFdCache,
            @Nullable long[] openedIdentity
    ) {
        final long snapshotCap = maxSnapshotFileBytes;
        long fd = -1;
        long addr = 0;
        long fileSize = 0;
        ParquetFileDecoder decoder = null;
        try {
            fd = isBypassFdCache ? TableUtils.openRONoCache(ff, path, log) : TableUtils.openRO(ff, path, log);
            final long[] beforeIdentity = openedIdentity != null ? openedIdentity : new long[STAT_BUF_LONGS];
            final boolean hasBefore = !Os.isWindows() && readFdIdentity(fd, beforeIdentity);
            if (openedIdentity != null && !hasBefore) {
                openedIdentity[2] = -1L;
            }
            if (hasBefore && ff.isCachingSafe()) {
                fileSize = beforeIdentity[2];
            } else {
                fileSize = ff.length(fd);
                if (fileSize < 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not read parquet file size [path=").put(path).put(']');
                }
            }
            if (fileSize < IoParquetFile.MIN_PARQUET_FILE_SIZE) {
                throw CairoException.nonCritical()
                        .put("parquet file is too small [path=").put(path).put(", size=").put(fileSize).put(']');
            }
            if (fileSize > snapshotCap) {
                ff.close(fd);
                fd = -1;
                return null;
            }
            addr = Unsafe.malloc(fileSize, MemoryTag.NATIVE_TABLE_READER);
            long offset = 0;
            while (offset < fileSize) {
                final long toRead = Math.min(READ_CHUNK_BYTES, fileSize - offset);
                final long read = ff.read(fd, addr + offset, toRead, offset);
                if (read < 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not read parquet file [path=").put(path)
                            .put(", offset=").put(offset)
                            .put(", len=").put(toRead)
                            .put(']');
                }
                if (read == 0) {
                    throw CairoException.nonCritical()
                            .put("parquet file changed while it was read [path=").put(path)
                            .put(", expectedSize=").put(fileSize)
                            .put(", readOffset=").put(offset)
                            .put(']');
                }
                offset += read;
            }
            if (hasBefore && beforeIdentity[2] == fileSize) {
                if (!matchesFdContent(fd, beforeIdentity)) {
                    throw CairoException.nonCritical()
                            .put("parquet file changed while it was read [path=").put(path).put(']');
                }
            } else {
                final long sizeAfter = ff.length(fd);
                if (sizeAfter != fileSize) {
                    throw CairoException.nonCritical()
                            .put("parquet file changed while it was read [path=").put(path)
                            .put(", expectedSize=").put(fileSize)
                            .put(", actualSize=").put(sizeAfter)
                            .put(']');
                }
            }
            ff.close(fd);
            fd = -1;

            decoder = new ParquetFileDecoder();
            decoder.of(addr, fileSize, MemoryTag.NATIVE_TABLE_READER);
            final CachedParquetFile file = new CachedParquetFile(addr, fileSize, decoder, 0, 0, 0, 0, 0);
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
                Unsafe.free(addr, fileSize, MemoryTag.NATIVE_TABLE_READER);
            }
            throw th;
        }
    }

    private static CachedParquetFile openFreshFooter(
            FilesFacade ff,
            LPSZ path,
            boolean isDirect,
            boolean isBypassFdCache,
            Log log,
            @Nullable long[] openedIdentity
    ) {
        long fd = -1;
        try {
            if (isDirect) {
                fd = IoParquetFile.openFd(ff, path, true);
            } else if (isBypassFdCache) {
                fd = TableUtils.openRONoCache(ff, path, log);
            } else {
                fd = TableUtils.openRO(ff, path, log);
            }
            final long[] beforeIdentity = openedIdentity != null ? openedIdentity : new long[STAT_BUF_LONGS];
            final boolean hasBefore = !Os.isWindows() && readFdIdentity(fd, beforeIdentity);
            if (openedIdentity != null && !hasBefore) {
                openedIdentity[2] = -1L;
            }
            final long fileSize;
            if (hasBefore && ff.isCachingSafe()) {
                fileSize = beforeIdentity[2];
                if (fileSize < IoParquetFile.MIN_PARQUET_FILE_SIZE) {
                    throw CairoException.critical(0)
                            .put("parquet file is too small [path=").put(path).put(", size=").put(fileSize).put(']');
                }
            } else {
                fileSize = IoParquetFile.checkFileSize(ff, fd, path);
            }
            final boolean isIdentityAligned = hasBefore && beforeIdentity[2] == fileSize;
            // Skip speculative Page Index tail reads when the caller will not cache this entry
            // (openedIdentity == null, e.g. compile-time open when cache is disabled or bypassed).
            final boolean isReadTail = openedIdentity != null;
            return readFooterFromOpenFd(ff, fd, fileSize, isDirect, path, isIdentityAligned ? beforeIdentity : null, null, isReadTail);
        } finally {
            if (fd != -1) {
                ff.close(fd);
            }
        }
    }

    private static CachedParquetFile readFooterFromOpenFd(
            FilesFacade ff,
            long fd,
            long fileSize,
            boolean isDirect,
            LPSZ path,
            @Nullable long[] beforeIdentity,
            @Nullable long[] outStats,
            boolean isReadTail
    ) {
        ParquetFileDecoder decoder = null;
        final long[] tailMeta = isReadTail ? new long[5] : null;
        try {
            decoder = new ParquetFileDecoder();
            IoParquetFile.readFooterFromFd(ff, fd, fileSize, isDirect, path, decoder, outStats, tailMeta);
            if (beforeIdentity != null && !matchesFdContent(fd, beforeIdentity)) {
                throw CairoException.nonCritical()
                        .put("parquet file changed while it was read [path=").put(path).put(']');
            }
            final CachedParquetFile file = new CachedParquetFile(
                    0,
                    fileSize,
                    decoder,
                    tailMeta != null ? tailMeta[0] : 0,
                    tailMeta != null ? tailMeta[1] : 0,
                    tailMeta != null ? tailMeta[2] : 0,
                    tailMeta != null ? tailMeta[3] : 0,
                    tailMeta != null ? tailMeta[4] : 0
            );
            decoder = null;
            if (tailMeta != null) {
                tailMeta[0] = 0;
            }
            return file;
        } catch (Throwable th) {
            Misc.freeBestEffort(th, decoder);
            if (tailMeta != null && tailMeta[0] != 0) {
                Unsafe.free(tailMeta[0], tailMeta[1], MemoryTag.NATIVE_TABLE_READER);
            }
            throw th;
        }
    }

    private static native int statFileIdentity0(long pathPtr, long outPtr);

    private @Nullable CachedParquetFile acquireSmallSnapshot(FilesFacade ff, LPSZ path, Log log) {
        if (Os.isWindows() || maxEntries == 0 || !ff.isCachingSafe()) {
            return openFreshBuffered(ff, path, log, false, null);
        }
        final long[] statIdentity = new long[STAT_BUF_LONGS];
        final int statResult = statPath(path, statIdentity);
        if (statResult == STAT_CLOSED) {
            return openFreshBuffered(ff, path, log, false, null);
        }
        if (statResult == STAT_FAILED) {
            evictPath(path);
            return openFreshBuffered(ff, path, log, false, null);
        }
        if (statIdentity[2] > maxSnapshotFileBytes) {
            return null;
        }

        final CachedParquetFile hit = lookupHit(path, statIdentity, true);
        if (hit != null) {
            return hit;
        }

        final long[] openedIdentity = new long[STAT_BUF_LONGS];
        final CachedParquetFile fresh = openFreshBuffered(ff, path, log, true, openedIdentity);
        if (fresh == null) {
            return null;
        }
        if (openedIdentity[2] != fresh.getFileSize() || fresh.getFileSize() > MAX_CACHED_DATA_BYTES) {
            synchronized (this) {
                misses++;
            }
            return fresh;
        }
        return cacheEntry(path, fresh, openedIdentity);
    }

    private CachedParquetFile cacheEntry(LPSZ path, CachedParquetFile fresh, long[] openedIdentity) {
        CachedParquetFile replaced = null;
        ObjList<CachedParquetFile> evicted = null;
        CachedParquetFile result = fresh;
        final Utf8String key = Utf8String.newInstance(path);
        final long freshDataBytes = (fresh.hasDataBuffer() ? fresh.getFileSize() : 0) + fresh.getCachedTailRawSize();
        synchronized (this) {
            misses++;
            if (!isClosed && maxEntries > 0) {
                final Entry prior = entries.get(key);
                if (prior != null && prior.matches(openedIdentity) && prior.file.hasDataBuffer() && !fresh.hasDataBuffer()) {
                    // Never downgrade a warm buffered snapshot for the same file version to a footer-only entry.
                    moveToHead(prior);
                    prior.file.retain();
                    result = prior.file;
                } else {
                    if (prior != null) {
                        unlink(prior);
                        entries.remove(prior.key);
                        cachedDataBytes -= prior.dataBytes;
                        replaced = prior.file;
                    }
                    fresh.retain();
                    final Entry entry = new Entry(
                            key,
                            fresh,
                            freshDataBytes,
                            openedIdentity[0],
                            openedIdentity[1],
                            openedIdentity[2],
                            openedIdentity[3],
                            openedIdentity[4],
                            openedIdentity[5],
                            openedIdentity[6]
                    );
                    entries.put(key, entry);
                    linkHead(entry);
                    cachedDataBytes += freshDataBytes;
                    while ((entries.size() > maxEntries || (cachedDataBytes > MAX_CACHED_DATA_BYTES && entries.size() > 1)) && tail != null) {
                        final Entry victim = tail;
                        unlink(victim);
                        entries.remove(victim.key);
                        cachedDataBytes -= victim.dataBytes;
                        if (evicted == null) {
                            evicted = new ObjList<>(2);
                        }
                        evicted.add(victim.file);
                    }
                }
            }
        }

        Throwable failure = null;
        if (result != fresh) {
            failure = fresh.release(failure);
        }
        if (replaced != null) {
            failure = replaced.release(failure);
        }
        if (evicted != null) {
            for (int i = 0, n = evicted.size(); i < n; i++) {
                failure = evicted.getQuick(i).release(failure);
            }
        }
        if (failure != null) {
            failure = result.release(failure);
            CairoException.rethrowCleanupFailure(failure);
        }
        return result;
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
                cachedDataBytes = 0;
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
                cachedDataBytes -= existing.dataBytes;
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

    private @Nullable CachedParquetFile lookupHit(LPSZ path, long[] identity, boolean isDataBufferRequired) {
        CachedParquetFile stale = null;
        synchronized (this) {
            if (!isClosed) {
                final Entry existing = entries.get(path);
                if (existing != null) {
                    if (existing.matches(identity)) {
                        if (!isDataBufferRequired || existing.file.hasDataBuffer()) {
                            moveToHead(existing);
                            existing.file.retain();
                            hits++;
                            return existing.file;
                        }
                        // Upgrade a footer-only entry to a full buffered entry on miss.
                        return null;
                    }
                    unlink(existing);
                    entries.remove(existing.key);
                    cachedDataBytes -= existing.dataBytes;
                    stale = existing.file;
                }
            }
        }
        if (stale != null) {
            CairoException.rethrowCleanupFailure(stale.release(null));
        }
        return null;
    }

    private void moveToHead(Entry entry) {
        if (entry == head) {
            return;
        }
        unlink(entry);
        linkHead(entry);
    }

    private int statPath(LPSZ path, long[] out) {
        synchronized (statLock) {
            if (isStatClosed) {
                return STAT_CLOSED;
            }
            if (statBuf == 0) {
                statBuf = Unsafe.malloc(STAT_BUF_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            if (statFileIdentity0(path.ptr(), statBuf) != 0) {
                return STAT_FAILED;
            }
            copyIdentity(statBuf, out);
            return STAT_OK;
        }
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
     * Reference-counted owner of an external Parquet file's parsed native {@link ParquetFileDecoder}
     * metadata and optional explicit-read snapshot buffer (or cached tail buffer). Serves directly
     * as a lasting {@link BufferOwner} so downstream batches pin the buffer and metadata until released.
     */
    public static final class CachedParquetFile extends BufferOwner {
        private final ParquetFileDecoder decoder;
        private final long fileSize;
        private long addr;
        private long cachedTailAddr;
        private long cachedTailLen;
        private long cachedTailOffset;
        private long cachedTailRaw;
        private long cachedTailRawSize;

        CachedParquetFile(
                long addr,
                long fileSize,
                ParquetFileDecoder decoder,
                long cachedTailRaw,
                long cachedTailRawSize,
                long cachedTailAddr,
                long cachedTailOffset,
                long cachedTailLen
        ) {
            this.addr = addr;
            this.fileSize = fileSize;
            this.decoder = decoder;
            this.cachedTailRaw = cachedTailRaw;
            this.cachedTailRawSize = cachedTailRawSize;
            this.cachedTailAddr = cachedTailAddr;
            this.cachedTailOffset = cachedTailOffset;
            this.cachedTailLen = cachedTailLen;
            acquire();
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            failure = Misc.freeBestEffort(failure, decoder);
            if (addr != 0) {
                addr = Unsafe.free(addr, fileSize, MemoryTag.NATIVE_TABLE_READER);
            }
            if (cachedTailRaw != 0) {
                cachedTailRaw = Unsafe.free(cachedTailRaw, cachedTailRawSize, MemoryTag.NATIVE_TABLE_READER);
                cachedTailRawSize = 0;
                cachedTailAddr = 0;
                cachedTailOffset = 0;
                cachedTailLen = 0;
            }
            final Runnable hook = freeHookForTesting;
            if (hook != null) {
                try {
                    hook.run();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            return failure;
        }

        public long getAddr() {
            return addr;
        }

        public long getCachedTailAddr() {
            return addr != 0 ? addr : cachedTailAddr;
        }

        public long getCachedTailLen() {
            return addr != 0 ? fileSize : cachedTailLen;
        }

        public long getCachedTailOffset() {
            return addr != 0 ? 0 : cachedTailOffset;
        }

        public long getCachedTailRawSize() {
            return cachedTailRawSize;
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

        public boolean hasDataBuffer() {
            return addr != 0;
        }

        public boolean hasResources() {
            return addr != 0 || cachedTailRaw != 0;
        }

        @Override
        public boolean isLasting() {
            return true;
        }
    }

    private static final class Entry {
        private final long ctimeNsec;
        private final long ctimeSec;
        private final long dataBytes;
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
                long dataBytes,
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
            this.dataBytes = dataBytes;
            this.dev = dev;
            this.ino = ino;
            this.size = size;
            this.mtimeSec = mtimeSec;
            this.mtimeNsec = mtimeNsec;
            this.ctimeSec = ctimeSec;
            this.ctimeNsec = ctimeNsec;
        }

        boolean matches(long[] identity) {
            return this.dev == identity[0]
                    && this.ino == identity[1]
                    && this.size == identity[2]
                    && this.mtimeSec == identity[3]
                    && this.mtimeNsec == identity[4]
                    && this.ctimeSec == identity[5]
                    && this.ctimeNsec == identity[6];
        }
    }

    static {
        Os.init();
    }
}
