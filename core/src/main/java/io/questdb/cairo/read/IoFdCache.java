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

package io.questdb.cairo.read;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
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
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded LRU cache of read-only file descriptors for explicit-IO partition scans.
 * <p>
 * Entries are keyed by {@code (path, isDirect)} and record the {@code (st_dev, st_ino)}
 * captured via {@code fstat(2)} on the opened descriptor. Every cache hit retains a reference
 * that keeps the underlying inode pinned and validates {@code (st_dev, st_ino)} via
 * {@code stat(2)} outside the cache lock: in-place appends remain visible immediately through
 * the open descriptor, while any unlinked or recreated file (TRUNCATE, DROP, DROP PARTITION,
 * O3 rewrite, CONVERT PARTITION) cannot reuse the pinned inode and immediately invalidates the
 * stale entry.
 * <p>
 * Eviction drops only the cache's own reference so in-flight {@link IoPartition} and
 * {@link FileWindow} reads keep their descriptors valid until final release. Windows and custom
 * {@link FilesFacade} implementations ({@code !ff.isCachingSafe()}) bypass the cache.
 */
public final class IoFdCache implements QuietCloseable {
    public static final int DEFAULT_MAX_ENTRIES = 512;
    public static final long DEFAULT_MAX_PARQUET_META_BYTES = 64L << 20;
    private static final Log LOG = LogFactory.getLog(IoFdCache.class);
    private final Utf8SequenceObjHashMap<Entry> bufferedEntries = new Utf8SequenceObjHashMap<>();
    private final MicrosecondClock clock;
    private final Utf8SequenceObjHashMap<Entry> directEntries = new Utf8SequenceObjHashMap<>();
    private final AtomicLong hits = new AtomicLong();
    private final long inactiveTtlUs;
    private final int maxEntries;
    private final long maxParquetMetaBytes;
    private final AtomicLong misses = new AtomicLong();
    private final Utf8SequenceObjHashMap<ParquetMetaEntry> parquetMetaEntries = new Utf8SequenceObjHashMap<>();
    private final AtomicLong parquetMetaHits = new AtomicLong();
    private final AtomicLong parquetMetaMisses = new AtomicLong();
    private final Object statLock = new Object();
    private volatile int entryCount;
    private @Nullable Entry head;
    private volatile boolean isClosed;
    private boolean isStatClosed;
    private @Nullable ParquetMetaEntry metaHead;
    private @Nullable ParquetMetaEntry metaTail;
    private volatile long parquetMetaBytes;
    private volatile int parquetMetaCount;
    private long statBuf;
    private @Nullable Entry tail;

    public IoFdCache() {
        this(DEFAULT_MAX_ENTRIES);
    }

    public IoFdCache(int maxEntries) {
        this(maxEntries, MicrosecondClockImpl.INSTANCE, -10_000L);
    }

    public IoFdCache(int maxEntries, MicrosecondClock clock, long inactiveTtlMillis) {
        this(maxEntries, DEFAULT_MAX_PARQUET_META_BYTES, clock, inactiveTtlMillis);
    }

    public IoFdCache(int maxEntries, long maxParquetMetaBytes, MicrosecondClock clock, long inactiveTtlMillis) {
        this.maxEntries = Math.max(0, maxEntries);
        this.maxParquetMetaBytes = Math.max(0L, maxParquetMetaBytes);
        this.clock = clock;
        this.inactiveTtlUs = inactiveTtlMillis * 1000L;
    }

    public static long statSizeFromBuf(long statBuf) {
        return Unsafe.getLong(statBuf + 2L * Long.BYTES);
    }

    /**
     * Evicts all cached descriptors and frees any internal native stat buffer. Active readers keep
     * their own references until released.
     */
    public void clear() {
        evictAll(false);
    }

    @Override
    public void close() {
        evictAll(true);
    }

    /**
     * Proactively evicts all cached descriptors belonging to {@code tableDirName} so unlinked
     * files release OS disk space promptly after table DDL. Active readers retain their own
     * references until released. Never throws on close errors so callers holding locks cannot leak.
     */
    public int evictTable(@Nullable String tableDirName) {
        if (tableDirName == null || (entryCount == 0 && parquetMetaCount == 0)) {
            return 0;
        }
        ObjList<CachedFd> evictedFds = null;
        ObjList<CachedParquetMeta> evictedMeta = null;
        synchronized (this) {
            Entry cur = head;
            while (cur != null) {
                final Entry next = cur.next;
                if (tableDirName.equals(cur.tableDirName)) {
                    unlink(cur);
                    entriesMap(cur.isDirect).remove(cur.key);
                    if (evictedFds == null) {
                        evictedFds = new ObjList<>(8);
                    }
                    evictedFds.add(cur.cachedFd);
                }
                cur = next;
            }
            if (evictedFds != null) {
                entryCount = bufferedEntries.size() + directEntries.size();
            }
            ParquetMetaEntry metaCur = metaHead;
            while (metaCur != null) {
                final ParquetMetaEntry next = metaCur.next;
                if (tableDirName.equals(metaCur.tableDirName)) {
                    unlinkMeta(metaCur);
                    parquetMetaEntries.remove(metaCur.key);
                    if (evictedMeta == null) {
                        evictedMeta = new ObjList<>(4);
                    }
                    evictedMeta.add(metaCur.cachedMeta);
                }
                metaCur = next;
            }
            if (evictedMeta != null) {
                parquetMetaCount = parquetMetaEntries.size();
            }
        }
        Throwable failure = null;
        if (evictedFds != null) {
            for (int i = 0, n = evictedFds.size(); i < n; i++) {
                failure = evictedFds.getQuick(i).release(failure);
            }
        }
        if (evictedMeta != null) {
            for (int i = 0, n = evictedMeta.size(); i < n; i++) {
                evictedMeta.getQuick(i).release();
            }
        }
        if (failure != null) {
            LOG.error().$("failed to close evicted cached fd [tableDir=").$(tableDirName).$(", error=").$(failure).I$();
        }
        return (evictedFds != null ? evictedFds.size() : 0) + (evictedMeta != null ? evictedMeta.size() : 0);
    }

    public long getHits() {
        return hits.get();
    }

    public int getMaxEntries() {
        return maxEntries;
    }

    public long getMisses() {
        return misses.get();
    }

    public long getParquetMetaBytes() {
        return parquetMetaBytes;
    }

    public long getParquetMetaHits() {
        return parquetMetaHits.get();
    }

    public long getParquetMetaMisses() {
        return parquetMetaMisses.get();
    }

    public int getParquetMetaSize() {
        return parquetMetaCount;
    }

    public int getSize() {
        return entryCount;
    }

    /**
     * Returns whether descriptor caching is active for {@code ff} on this platform.
     */
    public boolean isEnabled(FilesFacade ff) {
        return !Os.isWindows() && maxEntries > 0 && !isClosed && ff.isCachingSafe();
    }

    /**
     * Lock-free fast check indicating whether the cache is active and currently holds at least one entry.
     */
    public boolean isEnabledAndNonEmpty(FilesFacade ff) {
        return (entryCount > 0 || parquetMetaCount > 0) && isEnabled(ff);
    }

    /**
     * Attempts to acquire a validated cached descriptor for {@code (path, isDirect)}, opening the
     * file and populating the cache on a miss. Caller owns one reference on the returned
     * {@link CachedFd} and must release it via {@link CachedFd#release(Throwable)}.
     */
    public CachedFd openOrAcquire(FilesFacade ff, LPSZ path, boolean isDirect, @Nullable String tableDirName, long callerStatBuf) {
        return openOrAcquire(ff, path, isDirect, tableDirName, callerStatBuf, false);
    }

    /**
     * Attempts to acquire a validated cached descriptor for {@code (path, isDirect)}, opening the
     * file and populating the cache on a miss. When {@code !isDirect && isRandomAccess}, advises
     * {@link Files#POSIX_FADV_RANDOM} once on the newly opened descriptor so Linux kernel readahead
     * does not drag unprojected columns off disk for multi-column interleaved files (Parquet) while
     * leaving native single-column descriptors untouched.
     */
    public CachedFd openOrAcquire(
            FilesFacade ff,
            LPSZ path,
            boolean isDirect,
            @Nullable String tableDirName,
            long callerStatBuf,
            boolean isRandomAccess
    ) {
        final CachedFd cached = tryAcquire(ff, path, isDirect, callerStatBuf);
        if (cached != null) {
            return cached;
        }
        final long fd = IoTableReader.open(ff, path, isDirect);
        if (!isDirect && isRandomAccess) {
            try {
                ff.fadvise(fd, 0, 0, Files.POSIX_FADV_RANDOM);
            } catch (Throwable th) {
                if (!ff.close(fd)) {
                    Misc.foldCleanupFailure(
                            th,
                            CairoException.critical(ff.errno())
                                    .put("could not close column file [fd=").put(fd).put(']')
                    );
                }
                throw th;
            }
        }
        misses.incrementAndGet();
        final CachedFd fresh = new CachedFd(ff, fd);
        if (isEnabled(ff)) {
            try {
                putOpened(path, isDirect, tableDirName, fresh, callerStatBuf);
            } catch (Throwable th) {
                CairoException.rethrowCleanupFailure(fresh.release(th));
            }
        }
        return fresh;
    }

    /**
     * Convenience overload of {@link #openOrAcquire(FilesFacade, LPSZ, boolean, String, long)}
     * using the cache's internal stat buffer.
     */
    public CachedFd openOrAcquire(FilesFacade ff, LPSZ path, boolean isDirect, @Nullable String tableDirName) {
        return openOrAcquire(ff, path, isDirect, tableDirName, 0, false);
    }

    /**
     * Evicts cached descriptors whose last access is older than the configured inactive TTL
     * ({@code clock.getTicks() - inactiveTtlUs}), matching QuestDB's reader pool TTL semantics so
     * hot descriptors stay warm across periodic idle checks in production while idle descriptors
     * close promptly. Returns true when at least one entry was evicted.
     */
    public boolean releaseInactive() {
        final long deadline = clock.getTicks() - inactiveTtlUs;
        ObjList<CachedFd> removedFds = null;
        ObjList<CachedParquetMeta> removedMeta = null;
        final boolean isNowEmpty;
        synchronized (this) {
            Entry cur = head;
            while (cur != null) {
                final Entry next = cur.next;
                if (cur.lastAccessUs < deadline) {
                    unlink(cur);
                    entriesMap(cur.isDirect).remove(cur.key);
                    if (removedFds == null) {
                        removedFds = new ObjList<>(8);
                    }
                    removedFds.add(cur.cachedFd);
                }
                cur = next;
            }
            if (removedFds != null) {
                entryCount = bufferedEntries.size() + directEntries.size();
            }
            ParquetMetaEntry metaCur = metaHead;
            while (metaCur != null) {
                final ParquetMetaEntry next = metaCur.next;
                if (metaCur.lastAccessUs < deadline) {
                    unlinkMeta(metaCur);
                    parquetMetaEntries.remove(metaCur.key);
                    if (removedMeta == null) {
                        removedMeta = new ObjList<>(4);
                    }
                    removedMeta.add(metaCur.cachedMeta);
                }
                metaCur = next;
            }
            if (removedMeta != null) {
                parquetMetaCount = parquetMetaEntries.size();
            }
            isNowEmpty = entryCount == 0 && parquetMetaCount == 0;
        }
        if (isNowEmpty) {
            synchronized (statLock) {
                if (statBuf != 0) {
                    statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
                }
            }
        }
        if (removedFds == null && removedMeta == null) {
            return false;
        }
        Throwable failure = null;
        if (removedFds != null) {
            for (int i = 0, n = removedFds.size(); i < n; i++) {
                failure = removedFds.getQuick(i).release(failure);
            }
        }
        if (removedMeta != null) {
            for (int i = 0, n = removedMeta.size(); i < n; i++) {
                removedMeta.getQuick(i).release();
            }
        }
        CairoException.rethrowCleanupFailure(failure);
        return true;
    }

    /**
     * Attempts a validated cache hit for the resolved {@code _pm} metadata (and attached
     * {@code FilePageIndex}) at {@code metaPath} matching {@code committedSize} and the paired
     * {@code data.parquet} {@code (dataDev, dataIno)}. Validates {@code _pm}'s full stat identity
     * {@code (dev, ino, size, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec)} outside the cache lock.
     */
    public @Nullable CachedParquetMeta tryAcquireParquetMeta(
            FilesFacade ff,
            LPSZ metaPath,
            long committedSize,
            long dataDev,
            long dataIno,
            long callerStatBuf
    ) {
        if (parquetMetaCount == 0 || !isEnabled(ff)) {
            return null;
        }
        final ParquetMetaEntry candidate;
        final long expectedDev;
        final long expectedIno;
        final long expectedSize;
        final long expectedMtimeSec;
        final long expectedMtimeNsec;
        final long expectedCtimeSec;
        final long expectedCtimeNsec;
        synchronized (this) {
            if (isClosed) {
                return null;
            }
            candidate = parquetMetaEntries.get(metaPath);
            if (candidate == null
                    || candidate.committedSize != committedSize
                    || candidate.dataDev != dataDev
                    || candidate.dataIno != dataIno) {
                return null;
            }
            candidate.cachedMeta.retain();
            candidate.lastAccessUs = clock.getTicks();
            moveMetaToHead(candidate);
            expectedDev = candidate.metaDev;
            expectedIno = candidate.metaIno;
            expectedSize = candidate.metaFileSize;
            expectedMtimeSec = candidate.metaMtimeSec;
            expectedMtimeNsec = candidate.metaMtimeNsec;
            expectedCtimeSec = candidate.metaCtimeSec;
            expectedCtimeNsec = candidate.metaCtimeNsec;
        }
        final boolean isMatch;
        try {
            isMatch = statMatchesMetaIdentity(
                    metaPath,
                    callerStatBuf,
                    expectedDev,
                    expectedIno,
                    expectedSize,
                    expectedMtimeSec,
                    expectedMtimeNsec,
                    expectedCtimeSec,
                    expectedCtimeNsec
            );
        } catch (Throwable th) {
            candidate.cachedMeta.release();
            throw th;
        }
        if (isMatch) {
            parquetMetaHits.incrementAndGet();
            return candidate.cachedMeta;
        }
        // Stale _pm entry (unlinked, replaced, or overwritten in place): evict if still mapped.
        CachedParquetMeta evicted = null;
        synchronized (this) {
            if (parquetMetaEntries.get(candidate.key) == candidate) {
                unlinkMeta(candidate);
                parquetMetaEntries.remove(candidate.key);
                parquetMetaCount = parquetMetaEntries.size();
                evicted = candidate.cachedMeta;
            }
        }
        candidate.cachedMeta.release();
        if (evicted != null) {
            evicted.release();
        }
        return null;
    }

    /**
     * Publishes a freshly read and resolved {@link CachedParquetMeta} into the bounded LRU cache.
     * Retains one reference for the cache when inserted; the caller keeps its own reference.
     */
    void putParquetMeta(
            LPSZ metaPath,
            @Nullable String tableDirName,
            long committedSize,
            long dataDev,
            long dataIno,
            long metaDev,
            long metaIno,
            long metaFileSize,
            long metaMtimeSec,
            long metaMtimeNsec,
            long metaCtimeSec,
            long metaCtimeNsec,
            CachedParquetMeta fresh
    ) {
        parquetMetaMisses.incrementAndGet();
        final long entryBytes = fresh.getMetadataSize();
        if (isClosed || maxEntries == 0 || maxParquetMetaBytes == 0 || entryBytes > maxParquetMetaBytes) {
            return;
        }
        CachedParquetMeta replaced = null;
        ObjList<CachedParquetMeta> evicted = null;
        final Utf8String key = Utf8String.newInstance(metaPath);
        final long nowUs = clock.getTicks();
        synchronized (this) {
            if (isClosed || maxEntries == 0 || entryBytes > maxParquetMetaBytes) {
                return;
            }
            final ParquetMetaEntry prior = parquetMetaEntries.get(key);
            final ParquetMetaEntry entry = new ParquetMetaEntry(
                    key,
                    tableDirName,
                    fresh,
                    committedSize,
                    dataDev,
                    dataIno,
                    metaDev,
                    metaIno,
                    metaFileSize,
                    metaMtimeSec,
                    metaMtimeNsec,
                    metaCtimeSec,
                    metaCtimeNsec,
                    entryBytes,
                    nowUs
            );
            parquetMetaEntries.put(key, entry);
            if (prior != null) {
                unlinkMeta(prior);
                replaced = prior.cachedMeta;
            }
            fresh.retain();
            fresh.cacheEntry = entry;
            linkMetaHead(entry);
            while ((parquetMetaEntries.size() > maxEntries || parquetMetaBytes > maxParquetMetaBytes)
                    && metaTail != null && metaTail != entry) {
                final ParquetMetaEntry victim = metaTail;
                unlinkMeta(victim);
                parquetMetaEntries.remove(victim.key);
                if (evicted == null) {
                    evicted = new ObjList<>(2);
                }
                evicted.add(victim.cachedMeta);
            }
            parquetMetaCount = parquetMetaEntries.size();
        }
        if (replaced != null) {
            replaced.release();
        }
        if (evicted != null) {
            for (int i = 0, n = evicted.size(); i < n; i++) {
                evicted.getQuick(i).release();
            }
        }
    }

    boolean tryReserveParquetTailBytes(CachedParquetMeta meta, long tailBytes) {
        if (tailBytes <= 0 || isClosed || maxParquetMetaBytes == 0 || tailBytes > maxParquetMetaBytes) {
            return false;
        }
        ObjList<CachedParquetMeta> evicted = null;
        final boolean isReserved;
        synchronized (this) {
            final ParquetMetaEntry entry = meta.cacheEntry;
            if (isClosed
                    || entry == null
                    || !entry.isLinked
                    || entry.accountedBytes > maxParquetMetaBytes
                    || tailBytes > maxParquetMetaBytes - entry.accountedBytes) {
                return false;
            }
            while (parquetMetaBytes > maxParquetMetaBytes - tailBytes && metaTail != null && metaTail != entry) {
                final ParquetMetaEntry victim = metaTail;
                unlinkMeta(victim);
                parquetMetaEntries.remove(victim.key);
                if (evicted == null) {
                    evicted = new ObjList<>(2);
                }
                evicted.add(victim.cachedMeta);
            }
            if (parquetMetaBytes <= maxParquetMetaBytes - tailBytes) {
                entry.accountedBytes += tailBytes;
                parquetMetaBytes += tailBytes;
                isReserved = true;
            } else {
                isReserved = false;
            }
            if (evicted != null) {
                parquetMetaCount = parquetMetaEntries.size();
            }
        }
        if (evicted != null) {
            for (int i = 0, n = evicted.size(); i < n; i++) {
                evicted.getQuick(i).release();
            }
        }
        return isReserved;
    }

    void unreserveParquetTailBytes(CachedParquetMeta meta, long tailBytes) {
        if (tailBytes <= 0) {
            return;
        }
        synchronized (this) {
            final ParquetMetaEntry entry = meta.cacheEntry;
            if (entry != null && entry.isLinked) {
                final long delta = Math.min(tailBytes, Math.max(0L, entry.accountedBytes - meta.getMetadataSize()));
                entry.accountedBytes -= delta;
                parquetMetaBytes -= delta;
            }
        }
    }

    /**
     * Attempts a lock-free-stat cache hit for {@code (path, isDirect)}. Returns a retained
     * {@link CachedFd} when the path is cached and its current {@code (st_dev, st_ino)} matches
     * the cached descriptor, or {@code null} on miss or staleness (evicting any stale entry).
     * Never performs a filesystem syscall when the path is absent from the cache.
     */
    public @Nullable CachedFd tryAcquire(FilesFacade ff, LPSZ path, boolean isDirect, long callerStatBuf) {
        if (entryCount == 0 || !isEnabled(ff)) {
            return null;
        }
        final Entry candidate;
        final long expectedDev;
        final long expectedIno;
        synchronized (this) {
            if (isClosed) {
                return null;
            }
            candidate = entriesMap(isDirect).get(path);
            if (candidate == null) {
                return null;
            }
            candidate.cachedFd.retain();
            candidate.lastAccessUs = clock.getTicks();
            moveToHead(candidate);
            expectedDev = candidate.dev;
            expectedIno = candidate.ino;
        }
        final boolean isMatch;
        try {
            isMatch = statMatchesIdentity(path, callerStatBuf, expectedDev, expectedIno);
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(candidate.cachedFd.release(th));
            return null;
        }
        if (isMatch) {
            hits.incrementAndGet();
            return candidate.cachedFd;
        }
        // Stale entry (unlinked or replaced with a new inode): evict if still mapped to candidate.
        CachedFd evicted = null;
        synchronized (this) {
            final Utf8SequenceObjHashMap<Entry> map = entriesMap(isDirect);
            if (map.get(candidate.key) == candidate) {
                unlink(candidate);
                map.remove(candidate.key);
                entryCount = bufferedEntries.size() + directEntries.size();
                evicted = candidate.cachedFd;
            }
        }
        Throwable failure = candidate.cachedFd.release(null);
        if (evicted != null) {
            failure = evicted.release(failure);
        }
        if (failure != null) {
            LOG.error().$("failed to close stale cached fd [error=").$(failure).I$();
        }
        return null;
    }

    /**
     * Convenience overload of {@link #tryAcquire(FilesFacade, LPSZ, boolean, long)} using the
     * cache's internal stat buffer.
     */
    public @Nullable CachedFd tryAcquire(FilesFacade ff, LPSZ path, boolean isDirect) {
        return tryAcquire(ff, path, isDirect, 0);
    }

    private Utf8SequenceObjHashMap<Entry> entriesMap(boolean isDirect) {
        return isDirect ? directEntries : bufferedEntries;
    }

    private boolean evictAll(boolean isClosing) {
        ObjList<CachedFd> removedFds = null;
        ObjList<CachedParquetMeta> removedMeta = null;
        synchronized (this) {
            if (isClosing) {
                isClosed = true;
            }
            final int total = bufferedEntries.size() + directEntries.size();
            if (total > 0) {
                removedFds = new ObjList<>(total);
                for (Entry cur = head; cur != null; cur = cur.next) {
                    removedFds.add(cur.cachedFd);
                    cur.isLinked = false;
                }
                bufferedEntries.clear();
                directEntries.clear();
                head = null;
                tail = null;
                entryCount = 0;
            }
            final int totalMeta = parquetMetaEntries.size();
            if (totalMeta > 0) {
                removedMeta = new ObjList<>(totalMeta);
                for (ParquetMetaEntry cur = metaHead; cur != null; cur = cur.next) {
                    removedMeta.add(cur.cachedMeta);
                    cur.isLinked = false;
                    cur.cachedMeta.cacheEntry = null;
                }
                parquetMetaEntries.clear();
                metaHead = null;
                metaTail = null;
                parquetMetaCount = 0;
                parquetMetaBytes = 0;
            }
        }
        synchronized (statLock) {
            if (isClosing) {
                isStatClosed = true;
            }
            if (statBuf != 0) {
                statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
        }
        if (removedFds == null && removedMeta == null) {
            return false;
        }
        Throwable failure = null;
        if (removedFds != null) {
            for (int i = 0, n = removedFds.size(); i < n; i++) {
                failure = removedFds.getQuick(i).release(failure);
            }
        }
        if (removedMeta != null) {
            for (int i = 0, n = removedMeta.size(); i < n; i++) {
                removedMeta.getQuick(i).release();
            }
        }
        CairoException.rethrowCleanupFailure(failure);
        return true;
    }

    private void linkMetaHead(ParquetMetaEntry entry) {
        entry.prev = null;
        entry.next = metaHead;
        entry.isLinked = true;
        entry.cachedMeta.cacheEntry = entry;
        parquetMetaBytes += entry.accountedBytes;
        if (metaHead != null) {
            metaHead.prev = entry;
        } else {
            metaTail = entry;
        }
        metaHead = entry;
    }

    private void moveMetaToHead(ParquetMetaEntry entry) {
        if (entry == metaHead) {
            return;
        }
        unlinkMeta(entry);
        linkMetaHead(entry);
    }

    private void unlinkMeta(ParquetMetaEntry entry) {
        assert entry.isLinked;
        final ParquetMetaEntry prev = entry.prev;
        final ParquetMetaEntry next = entry.next;
        if (prev != null) {
            prev.next = next;
        } else {
            metaHead = next;
        }
        if (next != null) {
            next.prev = prev;
        } else {
            metaTail = prev;
        }
        entry.prev = null;
        entry.next = null;
        entry.isLinked = false;
        entry.cachedMeta.cacheEntry = null;
        parquetMetaBytes -= entry.accountedBytes;
    }

    private void linkHead(Entry entry) {
        entry.prev = null;
        entry.next = head;
        entry.isLinked = true;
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

    private void putOpened(LPSZ path, boolean isDirect, @Nullable String tableDirName, CachedFd fresh, long callerStatBuf) {
        final int osFd = Files.toOsFd(fresh.getFd());
        final long fdDev;
        final long fdIno;
        if (callerStatBuf != 0) {
            if (ParquetFooterCache.fstatFileIdentity(osFd, callerStatBuf) != 0) {
                return;
            }
            fdDev = Unsafe.getLong(callerStatBuf);
            fdIno = Unsafe.getLong(callerStatBuf + Long.BYTES);
        } else {
            synchronized (statLock) {
                if (isStatClosed) {
                    return;
                }
                if (statBuf == 0) {
                    statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
                }
                if (ParquetFooterCache.fstatFileIdentity(osFd, statBuf) != 0) {
                    return;
                }
                fdDev = Unsafe.getLong(statBuf);
                fdIno = Unsafe.getLong(statBuf + Long.BYTES);
            }
        }
        fresh.setIdentity(fdDev, fdIno);

        CachedFd replaced = null;
        ObjList<CachedFd> evicted = null;
        final Utf8String key = Utf8String.newInstance(path);
        final long nowUs = clock.getTicks();
        synchronized (this) {
            if (isClosed || maxEntries == 0) {
                return;
            }
            final Utf8SequenceObjHashMap<Entry> map = entriesMap(isDirect);
            final Entry prior = map.get(key);
            final Entry entry = new Entry(key, isDirect, tableDirName, fresh, fdDev, fdIno, nowUs);
            map.put(key, entry);
            if (prior != null) {
                unlink(prior);
                replaced = prior.cachedFd;
            }
            fresh.retain();
            linkHead(entry);
            while (bufferedEntries.size() + directEntries.size() > maxEntries && tail != null) {
                final Entry victim = tail;
                unlink(victim);
                entriesMap(victim.isDirect).remove(victim.key);
                if (evicted == null) {
                    evicted = new ObjList<>(2);
                }
                evicted.add(victim.cachedFd);
            }
            entryCount = bufferedEntries.size() + directEntries.size();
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
            LOG.error().$("failed to close evicted cached fd [error=").$(failure).I$();
        }
    }

    private boolean statMatchesIdentity(LPSZ path, long callerStatBuf, long expectedDev, long expectedIno) {
        if (callerStatBuf != 0) {
            if (ParquetFooterCache.statFileIdentity(path.ptr(), callerStatBuf) != 0) {
                return false;
            }
            return Unsafe.getLong(callerStatBuf) == expectedDev
                    && Unsafe.getLong(callerStatBuf + Long.BYTES) == expectedIno;
        }
        synchronized (statLock) {
            if (isStatClosed) {
                return false;
            }
            if (statBuf == 0) {
                statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            if (ParquetFooterCache.statFileIdentity(path.ptr(), statBuf) != 0) {
                return false;
            }
            return Unsafe.getLong(statBuf) == expectedDev
                    && Unsafe.getLong(statBuf + Long.BYTES) == expectedIno;
        }
    }

    private boolean statMatchesMetaIdentity(
            LPSZ path,
            long callerStatBuf,
            long expectedDev,
            long expectedIno,
            long expectedSize,
            long expectedMtimeSec,
            long expectedMtimeNsec,
            long expectedCtimeSec,
            long expectedCtimeNsec
    ) {
        if (callerStatBuf != 0) {
            if (ParquetFooterCache.statFileIdentity(path.ptr(), callerStatBuf) != 0) {
                return false;
            }
            return Unsafe.getLong(callerStatBuf) == expectedDev
                    && Unsafe.getLong(callerStatBuf + Long.BYTES) == expectedIno
                    && Unsafe.getLong(callerStatBuf + 2L * Long.BYTES) == expectedSize
                    && Unsafe.getLong(callerStatBuf + 3L * Long.BYTES) == expectedMtimeSec
                    && Unsafe.getLong(callerStatBuf + 4L * Long.BYTES) == expectedMtimeNsec
                    && Unsafe.getLong(callerStatBuf + 5L * Long.BYTES) == expectedCtimeSec
                    && Unsafe.getLong(callerStatBuf + 6L * Long.BYTES) == expectedCtimeNsec;
        }
        synchronized (statLock) {
            if (isStatClosed) {
                return false;
            }
            if (statBuf == 0) {
                statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            if (ParquetFooterCache.statFileIdentity(path.ptr(), statBuf) != 0) {
                return false;
            }
            return Unsafe.getLong(statBuf) == expectedDev
                    && Unsafe.getLong(statBuf + Long.BYTES) == expectedIno
                    && Unsafe.getLong(statBuf + 2L * Long.BYTES) == expectedSize
                    && Unsafe.getLong(statBuf + 3L * Long.BYTES) == expectedMtimeSec
                    && Unsafe.getLong(statBuf + 4L * Long.BYTES) == expectedMtimeNsec
                    && Unsafe.getLong(statBuf + 5L * Long.BYTES) == expectedCtimeSec
                    && Unsafe.getLong(statBuf + 6L * Long.BYTES) == expectedCtimeNsec;
        }
    }

    private void unlink(Entry entry) {
        assert entry.isLinked;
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
        entry.isLinked = false;
    }

    /**
     * Reference-counted read-only OS file descriptor shared between {@link IoFdCache} and active
     * explicit-IO readers. Closes the descriptor cleanly when the final reference drops.
     */
    public static final class CachedFd {
        private final FilesFacade ff;
        private final AtomicInteger refCount = new AtomicInteger(1);
        private long dev;
        private long fd;
        private boolean hasIdentity;
        private long ino;

        CachedFd(FilesFacade ff, long fd) {
            this.ff = ff;
            this.fd = fd;
        }

        public long getDev() {
            return dev;
        }

        public long getFd() {
            return fd;
        }

        public long getIno() {
            return ino;
        }

        public boolean hasIdentity() {
            return hasIdentity;
        }

        void setIdentity(long dev, long ino) {
            this.dev = dev;
            this.ino = ino;
            this.hasIdentity = true;
        }

        public @Nullable Throwable release(@Nullable Throwable failure) {
            final int remaining = refCount.decrementAndGet();
            assert remaining >= 0 : "CachedFd released too many times";
            if (remaining == 0) {
                final long closed = fd;
                fd = -1;
                if (closed != -1) {
                    try {
                        if (!ff.close(closed)) {
                            failure = Misc.foldCleanupFailure(
                                    failure,
                                    CairoException.critical(ff.errno())
                                            .put("could not close column file [fd=").put(closed).put(']')
                            );
                        }
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                }
            }
            return failure;
        }

        public void retain() {
            final int prev = refCount.getAndIncrement();
            assert prev > 0 : "retained already-closed CachedFd";
        }
    }

    private static final class Entry {
        private final CachedFd cachedFd;
        private final long dev;
        private final long ino;
        private final boolean isDirect;
        private final Utf8String key;
        private final @Nullable String tableDirName;
        private boolean isLinked;
        private long lastAccessUs;
        private @Nullable Entry next;
        private @Nullable Entry prev;

        private Entry(
                Utf8String key,
                boolean isDirect,
                @Nullable String tableDirName,
                CachedFd cachedFd,
                long dev,
                long ino,
                long lastAccessUs
        ) {
            this.key = key;
            this.isDirect = isDirect;
            this.tableDirName = tableDirName;
            this.cachedFd = cachedFd;
            this.dev = dev;
            this.ino = ino;
            this.lastAccessUs = lastAccessUs;
        }
    }

    /**
     * Reference-counted immutable Parquet partition metadata ({@code _pm} native buffer,
     * resolved {@link ParquetMetaFileReader} prototype with its shared {@code Arc<JniParquetMetaReader>}
     * and lazily attached shared {@code Arc<FilePageIndex>}, and optional single-read file tail buffer)
     * shared across explicit-IO readers.
     */
    public static final class CachedParquetMeta {
        private final long metadataAddress;
        private final long metadataSize;
        private final long parquetFileSize;
        private final ParquetMetaFileReader prototype;
        private final AtomicInteger refCount = new AtomicInteger(1);
        private @Nullable ParquetMetaEntry cacheEntry;
        private volatile long cachedTailAddr;
        private volatile long cachedTailLen;
        private volatile long cachedTailOffset;
        private long cachedTailRaw;
        private long cachedTailRawSize;

        CachedParquetMeta(ParquetMetaFileReader prototype, long metadataAddress, long metadataSize) {
            this.prototype = prototype;
            this.metadataAddress = metadataAddress;
            this.metadataSize = metadataSize;
            this.parquetFileSize = prototype.getParquetFileSize();
        }

        public boolean copyPageIndexInto(ParquetMetaFileReader target) {
            return target.copyPageIndexFrom(prototype);
        }

        public long getCachedTailAddr() {
            return cachedTailAddr;
        }

        public long getCachedTailLen() {
            return cachedTailLen;
        }

        public long getCachedTailOffset() {
            return cachedTailOffset;
        }

        public long getMetadataSize() {
            return metadataSize;
        }

        public long getParquetFileSize() {
            return parquetFileSize;
        }

        public ParquetMetaFileReader getPrototype() {
            return prototype;
        }

        public void publishPageIndex(ParquetMetaFileReader source) {
            synchronized (this) {
                prototype.copyPageIndexFrom(source);
            }
        }

        /**
         * Publishes {@code source}'s {@code FilePageIndex} and, when within {@code ownerCache}'s
         * memory budget and no tail buffer is cached yet, takes ownership of the native tail buffer
         * {@code raw}. Returns {@code true} when ownership of {@code raw} transferred to this entry.
         */
        public boolean publishPageIndexAndTail(
                ParquetMetaFileReader source,
                long raw,
                long rawSize,
                long addr,
                long offset,
                long len,
                @Nullable IoFdCache ownerCache
        ) {
            final boolean isReserved = raw != 0
                    && cachedTailAddr == 0
                    && ownerCache != null
                    && ownerCache.tryReserveParquetTailBytes(this, rawSize);
            boolean isTaken = false;
            try {
                synchronized (this) {
                    if (isReserved && cachedTailRaw == 0) {
                        cachedTailRaw = raw;
                        cachedTailRawSize = rawSize;
                        cachedTailOffset = offset;
                        cachedTailLen = len;
                        cachedTailAddr = addr;
                        isTaken = true;
                    }
                    prototype.copyPageIndexFrom(source);
                }
            } finally {
                if (isReserved && !isTaken) {
                    ownerCache.unreserveParquetTailBytes(this, rawSize);
                }
            }
            return isTaken;
        }

        public void release() {
            final int remaining = refCount.decrementAndGet();
            assert remaining >= 0 : "CachedParquetMeta released too many times";
            if (remaining == 0) {
                prototype.clear();
                if (cachedTailRaw != 0) {
                    Unsafe.free(cachedTailRaw, cachedTailRawSize, MemoryTag.NATIVE_TABLE_READER);
                    cachedTailRaw = 0;
                    cachedTailRawSize = 0;
                    cachedTailAddr = 0;
                    cachedTailOffset = 0;
                    cachedTailLen = 0;
                }
                if (metadataAddress != 0) {
                    Unsafe.free(metadataAddress, metadataSize, MemoryTag.NATIVE_TABLE_READER);
                }
            }
        }

        public void retain() {
            final int prev = refCount.getAndIncrement();
            assert prev > 0 : "retained already-closed CachedParquetMeta";
        }
    }

    private static final class ParquetMetaEntry {
        private final CachedParquetMeta cachedMeta;
        private final long committedSize;
        private final long dataDev;
        private final long dataIno;
        private final Utf8String key;
        private final long metaCtimeNsec;
        private final long metaCtimeSec;
        private final long metaDev;
        private final long metaFileSize;
        private final long metaIno;
        private final long metaMtimeNsec;
        private final long metaMtimeSec;
        private final @Nullable String tableDirName;
        private long accountedBytes;
        private boolean isLinked;
        private long lastAccessUs;
        private @Nullable ParquetMetaEntry next;
        private @Nullable ParquetMetaEntry prev;

        private ParquetMetaEntry(
                Utf8String key,
                @Nullable String tableDirName,
                CachedParquetMeta cachedMeta,
                long committedSize,
                long dataDev,
                long dataIno,
                long metaDev,
                long metaIno,
                long metaFileSize,
                long metaMtimeSec,
                long metaMtimeNsec,
                long metaCtimeSec,
                long metaCtimeNsec,
                long accountedBytes,
                long lastAccessUs
        ) {
            this.key = key;
            this.tableDirName = tableDirName;
            this.cachedMeta = cachedMeta;
            this.committedSize = committedSize;
            this.dataDev = dataDev;
            this.dataIno = dataIno;
            this.metaDev = metaDev;
            this.metaIno = metaIno;
            this.metaFileSize = metaFileSize;
            this.metaMtimeSec = metaMtimeSec;
            this.metaMtimeNsec = metaMtimeNsec;
            this.metaCtimeSec = metaCtimeSec;
            this.metaCtimeNsec = metaCtimeNsec;
            this.accountedBytes = accountedBytes;
            this.lastAccessUs = lastAccessUs;
        }
    }
}
