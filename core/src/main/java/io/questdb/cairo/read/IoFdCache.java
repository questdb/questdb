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
    private static final Log LOG = LogFactory.getLog(IoFdCache.class);
    private final Utf8SequenceObjHashMap<Entry> bufferedEntries = new Utf8SequenceObjHashMap<>();
    private final MicrosecondClock clock;
    private final Utf8SequenceObjHashMap<Entry> directEntries = new Utf8SequenceObjHashMap<>();
    private final AtomicLong hits = new AtomicLong();
    private final long inactiveTtlUs;
    private final int maxEntries;
    private final AtomicLong misses = new AtomicLong();
    private final Object statLock = new Object();
    private volatile int entryCount;
    private @Nullable Entry head;
    private volatile boolean isClosed;
    private boolean isStatClosed;
    private long statBuf;
    private @Nullable Entry tail;

    public IoFdCache() {
        this(DEFAULT_MAX_ENTRIES);
    }

    public IoFdCache(int maxEntries) {
        this(maxEntries, MicrosecondClockImpl.INSTANCE, -10_000L);
    }

    public IoFdCache(int maxEntries, MicrosecondClock clock, long inactiveTtlMillis) {
        this.maxEntries = Math.max(0, maxEntries);
        this.clock = clock;
        this.inactiveTtlUs = inactiveTtlMillis * 1000L;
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
        if (tableDirName == null || entryCount == 0) {
            return 0;
        }
        ObjList<CachedFd> evicted = null;
        synchronized (this) {
            Entry cur = head;
            while (cur != null) {
                final Entry next = cur.next;
                if (tableDirName.equals(cur.tableDirName)) {
                    unlink(cur);
                    entriesMap(cur.isDirect).remove(cur.key);
                    if (evicted == null) {
                        evicted = new ObjList<>(8);
                    }
                    evicted.add(cur.cachedFd);
                }
                cur = next;
            }
            if (evicted != null) {
                entryCount = bufferedEntries.size() + directEntries.size();
            }
        }
        if (evicted == null) {
            return 0;
        }
        Throwable failure = null;
        for (int i = 0, n = evicted.size(); i < n; i++) {
            failure = evicted.getQuick(i).release(failure);
        }
        if (failure != null) {
            LOG.error().$("failed to close evicted cached fd [tableDir=").$(tableDirName).$(", error=").$(failure).I$();
        }
        return evicted.size();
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
        return entryCount > 0 && isEnabled(ff);
    }

    /**
     * Attempts to acquire a validated cached descriptor for {@code (path, isDirect)}, opening the
     * file and populating the cache on a miss. Caller owns one reference on the returned
     * {@link CachedFd} and must release it via {@link CachedFd#release(Throwable)}.
     */
    public CachedFd openOrAcquire(FilesFacade ff, LPSZ path, boolean isDirect, @Nullable String tableDirName, long callerStatBuf) {
        final CachedFd cached = tryAcquire(ff, path, isDirect, callerStatBuf);
        if (cached != null) {
            return cached;
        }
        final long fd = IoTableReader.open(ff, path, isDirect);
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
        return openOrAcquire(ff, path, isDirect, tableDirName, 0);
    }

    /**
     * Evicts cached descriptors whose last access is older than the configured inactive TTL
     * ({@code clock.getTicks() - inactiveTtlUs}), matching QuestDB's reader pool TTL semantics so
     * hot descriptors stay warm across periodic idle checks in production while idle descriptors
     * close promptly. Returns true when at least one entry was evicted.
     */
    public boolean releaseInactive() {
        final long deadline = clock.getTicks() - inactiveTtlUs;
        ObjList<CachedFd> removed = null;
        final boolean isNowEmpty;
        synchronized (this) {
            Entry cur = head;
            while (cur != null) {
                final Entry next = cur.next;
                if (cur.lastAccessUs < deadline) {
                    unlink(cur);
                    entriesMap(cur.isDirect).remove(cur.key);
                    if (removed == null) {
                        removed = new ObjList<>(8);
                    }
                    removed.add(cur.cachedFd);
                }
                cur = next;
            }
            if (removed != null) {
                entryCount = bufferedEntries.size() + directEntries.size();
            }
            isNowEmpty = entryCount == 0;
        }
        if (isNowEmpty) {
            synchronized (statLock) {
                if (statBuf != 0) {
                    statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
                }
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

    /**
     * Attempts a lock-free-stat cache hit for {@code (path, isDirect)}. Returns a retained
     * {@link CachedFd} when the path is cached and its current {@code (st_dev, st_ino)} matches
     * the cached descriptor, or {@code null} on miss or staleness (evicting any stale entry).
     * Never performs a filesystem syscall when the path is absent from the cache.
     */
    public @Nullable CachedFd tryAcquire(FilesFacade ff, LPSZ path, boolean isDirect, long callerStatBuf) {
        if (!isEnabledAndNonEmpty(ff)) {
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
        ObjList<CachedFd> removed = null;
        synchronized (this) {
            if (isClosing) {
                isClosed = true;
            }
            final int total = bufferedEntries.size() + directEntries.size();
            if (total > 0) {
                removed = new ObjList<>(total);
                for (Entry cur = head; cur != null; cur = cur.next) {
                    removed.add(cur.cachedFd);
                    cur.isLinked = false;
                }
                bufferedEntries.clear();
                directEntries.clear();
                head = null;
                tail = null;
                entryCount = 0;
            }
        }
        synchronized (statLock) {
            if (isClosing) {
                isStatClosed = true;
            }
            if (statBuf != 0) {
                statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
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
                    statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
                }
                if (ParquetFooterCache.fstatFileIdentity(osFd, statBuf) != 0) {
                    return;
                }
                fdDev = Unsafe.getLong(statBuf);
                fdIno = Unsafe.getLong(statBuf + Long.BYTES);
            }
        }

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
                statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            if (ParquetFooterCache.statFileIdentity(path.ptr(), statBuf) != 0) {
                return false;
            }
            return Unsafe.getLong(statBuf) == expectedDev
                    && Unsafe.getLong(statBuf + Long.BYTES) == expectedIno;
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
        private long fd;

        CachedFd(FilesFacade ff, long fd) {
            this.ff = ff;
            this.fd = fd;
        }

        public long getFd() {
            return fd;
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
}
