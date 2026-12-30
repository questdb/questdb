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

package io.questdb.std;

import io.questdb.cairo.CairoException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Thread-safe cache for memory-mapped file regions with reference counting.
 * Reuses existing mappings for the same file when possible to reduce system calls.
 * <p>
 * With async munmap enabled, releasing the last reference to the current mapping of a file does not unmap it.
 * The record stays in both caches with a zero reference count, and the async munmap queue gets an eviction hint
 * pointing at it. A lookup that finds the record before the hint is consumed revives it without another mmap.
 * The consumer retires the record only if it is still mapped and unused when the hint comes up; otherwise the
 * hint is dropped. Every zero-count mapped record has at least one hint queued behind it, so each one is
 * eventually reclaimed. Hints may outlive the mapping they were queued for, and the record may by then be pooled
 * and reused for another mapping: the consumer always acts on the record's current state, and evicting any
 * unused mapping is safe.
 */
public final class MmapCache {
    public static final MmapCache INSTANCE = new MmapCache();

    private static final int EFAULT_LINUX = 14;
    private static final Log LOG = LogFactory.getLog(MmapCache.class);
    private static final long MAX_GROWTH = 32L << 30;
    private static final int MAX_RECORD_POOL_CAPACITY = 16 * 1024;
    private static final long MIN_GROWTH = 512L * 1024;
    private static final int MUNMAP_QUEUE_CAPACITY = 8 * 1024;
    private final LinuxMmap linux;
    private final int maxRecordPoolCapacity;
    private final LongObjHashMap<MmapCacheRecord> mmapAddrCache = new LongObjHashMap<>();
    private final LongObjHashMap<MmapCacheRecord> mmapFileCache = new LongObjHashMap<>();
    private final MCSequence munmapConsumerSequence;
    private final MPSequence munmapProducesSequence;
    private final RingQueue<MunmapTask> munmapTaskRingQueue;
    private final ObjStack<MmapCacheRecord> recordPool = new ObjStack<>();
    private long mmapReuseCount = 0;

    private MmapCache() {
        this(new LinuxMmap(), MAX_RECORD_POOL_CAPACITY, MUNMAP_QUEUE_CAPACITY);
    }

    private MmapCache(LinuxMmap linux, int maxRecordPoolCapacity, int queueCapacity) {
        this.linux = linux.isSupported() ? linux : null;
        this.maxRecordPoolCapacity = maxRecordPoolCapacity;
        munmapTaskRingQueue = new RingQueue<>(MunmapTask::new, queueCapacity);
        munmapProducesSequence = new MPSequence(munmapTaskRingQueue.getCycle());
        munmapConsumerSequence = new MCSequence(munmapTaskRingQueue.getCycle());
        munmapProducesSequence.then(munmapConsumerSequence).then(munmapProducesSequence);
    }

    @TestOnly
    public static MmapCache forTesting(LinuxMmap linux, int capacity) {
        return new MmapCache(linux, capacity, capacity);
    }

    /**
     * Drain accumulated requests. Each consumer claims its own queue slots.
     *
     * @return true if it processed at least one request, including stale hints.
     */
    public boolean asyncMunmap() {
        boolean useful = false;
        long cursor;
        do {
            cursor = munmapConsumerSequence.next();
            if (cursor > -1) {
                useful = true;
                consumeMunmapTask(munmapTaskRingQueue.get(cursor));
                munmapConsumerSequence.done(cursor);
            } else if (cursor == -2) {
                Os.pause();
            }
        } while (cursor != -1);
        return useful;
    }

    /**
     * Maps file region into memory, reusing existing mapping if available.
     *
     * @param fd           file descriptor to map
     * @param mmapCacheKey unique value that is safe to use as a key for caching the map. FD is not good enough
     *                     since a FD can be closed after the mapping is created and OS can re-use for a different file.
     * @param len          length of the mapping
     * @param offset       offset in the file to start mapping from
     * @param flags        memory mapping flags, e.g., Files.MAP_RO for read-only
     */
    public long cacheMmap(int fd, long mmapCacheKey, long len, long offset, int flags, int memoryTag) {
        return cacheMmap(fd, mmapCacheKey, len, offset, flags, memoryTag, null);
    }

    long cacheMmap(int fd, long mmapCacheKey, long len, long offset, int flags, int memoryTag, @Nullable Mapping mapping) {
        if (len < 1) {
            throw CairoException.critical(0)
                    .put("could not mmap file, invalid len [len=").put(len)
                    .put(", offset=").put(offset)
                    .put(", fd=").put(fd)
                    .put(", memoryTag=").put(memoryTag)
                    .put(']');
        }
        if (offset != 0 || mmapCacheKey == 0 || !Files.FS_CACHE_ENABLED || flags == Files.MAP_RW) {
            return mmap0(fd, len, offset, nativeFlags(flags), memoryTag);
        }

        synchronized (this) {
            final int index = mmapFileCache.keyIndex(mmapCacheKey);
            final long cached = tryReuse(index, len, mapping);
            if (cached != 0) {
                return cached;
            }
            if (index < 0) {
                flags = growthFlags(flags, mmapCacheKey, mmapFileCache.valueAt(index), len);
            }
            if (!Files.ASYNC_MUNMAP_ENABLED) {
                return mapAndCache(fd, mmapCacheKey, index, len, flags, memoryTag, false, mapping);
            }
        }
        // Async mode makes the potentially slow mmap outside the monitor.
        return mapAndCache(fd, mmapCacheKey, 0, len, flags, memoryTag, true, mapping);
    }

    /**
     * A caller holding a reference can remember this capacity until it resizes
     * or releases that reference. A shared mapping cannot shrink or move.
     * This is a virtual extent, never an indication of readable file contents.
     * Returns zero for mappings that bypass this cache and on other platforms.
     */
    public long getMappingCapacity(long address) {
        if (linux == null) {
            return 0;
        }
        synchronized (this) {
            final MmapCacheRecord record = mmapAddrCache.get(address);
            return record == null ? 0 : record.capacity;
        }
    }

    /**
     * Returns number of times cached memory mappings were reused.
     */
    public long getReuseCount() {
        return mmapReuseCount;
    }

    public boolean isGrowthEnabled() {
        return linux != null && Files.isMmapGrowthEnabled;
    }

    /**
     * Checks if memory mapping has only one active reference.
     */
    public synchronized boolean isSingleUse(long address) {
        var cacheRecord = mmapAddrCache.get(address);
        return cacheRecord == null || cacheRecord.count <= 1;
    }

    /**
     * Resizes existing memory mapping, reusing or creating new mapping as needed.
     */
    public long mremap(int fd, long mmapCacheKey, long address, long previousSize, long newSize, long offset, int flags, int memoryTag) {
        return mremap(fd, mmapCacheKey, address, previousSize, newSize, offset, flags, memoryTag, null);
    }

    long mremap(int fd, long mmapCacheKey, long address, long previousSize, long newSize, long offset, int flags, int memoryTag, @Nullable Mapping mapping) {
        if (newSize < 1) {
            throw CairoException.critical(0)
                    .put("could not remap file, invalid newSize [previousSize=").put(previousSize)
                    .put(", newSize=").put(newSize)
                    .put(", offset=").put(offset)
                    .put(", fd=").put(fd)
                    .put(", memoryTag=").put(memoryTag)
                    .put(']');
        }
        if (offset != 0 || mmapCacheKey == 0 || !Files.FS_CACHE_ENABLED || flags == Files.MAP_RW) {
            return mremap0(fd, address, previousSize, newSize, offset, nativeFlags(flags), memoryTag, memoryTag);
        }
        if (previousSize == 0) {
            // If previous size is 0, we cannot remap, just mmap a new region
            return cacheMmap(fd, mmapCacheKey, newSize, offset, flags, memoryTag, mapping);
        }

        long newAddress;
        final long discardLen;
        final long unmapLen;
        final int unmapTag;
        synchronized (this) {
            final int addrIndex = mmapAddrCache.keyIndex(address);
            assert addrIndex < 0 : "old address is not found in mmap cache";
            final MmapCacheRecord record = mmapAddrCache.valueAt(addrIndex);
            record.highWater = Math.max(record.highWater, previousSize);
            final boolean isGrowth = newSize >= previousSize;
            if (record.capacity >= newSize && (isGrowth || record.count > 1)) {
                return record.acquired(mapping);
            }
            if (record.count > 1 && tryGrowWithinPage(record, newSize)) {
                return record.acquired(mapping);
            }

            final int fileIndex = mmapFileCache.keyIndex(mmapCacheKey);
            final boolean isCurrent = fileIndex < 0 && mmapFileCache.valueAt(fileIndex) == record;
            // Another owner may already have published a longer view. Prefer
            // that view to extending a superseded generation of the same file.
            newAddress = isGrowth && !isCurrent ? tryReuse(fileIndex, newSize, mapping) : 0;
            if (newAddress == 0) {
                flags = growthFlags(flags, mmapCacheKey, record, newSize);
                if (record.count == 1) {
                    // Only the last owner can move or shrink this mapping.
                    final long resized = resize(fd, record, newSize, flags, memoryTag);
                    if (resized != FilesFacade.MAP_FAILED) {
                        if (resized != address) {
                            record.address = resized;
                            mmapAddrCache.removeAt(addrIndex);
                            mmapAddrCache.put(resized, record);
                        }
                        // A temporary view may have displaced this one. If it has
                        // gone or is now too short, share the newly grown view.
                        // A reopened descriptor must retain its own cache key.
                        if (isGrowth && !isCurrent && record.fileCacheKey == mmapCacheKey) {
                            mmapFileCache.putAt(fileIndex, mmapCacheKey, record);
                        }
                        return record.acquired(mapping);
                    }
                    // Advice on a prefix can split a grown mapping. Linux rejects a
                    // resize across that boundary with EFAULT, even with MAYMOVE.
                    // Leave the entire old view usable until a new mapping succeeds.
                    if (linux == null || Os.errno() != EFAULT_LINUX) {
                        return resized;
                    }
                }

                newAddress = mapAndCache(fd, mmapCacheKey, fileIndex, newSize, flags, memoryTag, false, mapping);
                if (newAddress == FilesFacade.MAP_FAILED) {
                    return newAddress;
                }
            }

            // A superseded mapping cannot be revived. Retire the last
            // reference here, then do the expensive unmap outside the lock.
            if (--record.count > 0) {
                return newAddress;
            }
            unmapLen = record.capacity;
            discardLen = record.highWater;
            unmapTag = record.memoryTag;
            // Inserting the replacement may have resized the address map.
            retire(record, mmapAddrCache.keyIndex(address));
        }
        unmapAfterSwitch(address, unmapLen, unmapTag, discardLen);
        return newAddress;
    }

    /**
     * Unmaps memory region, decrements reference count, and removes from cache if last reference.
     */
    public void unmap(long address, long len, int memoryTag) {
        if (address <= 0 || len <= 0) {
            throw CairoException.critical(0)
                    .put("unmap: invalid address or length [address=" + address + ", len=" + len + ']');
        }

        if (!Files.FS_CACHE_ENABLED) {
            unmap0(address, len, memoryTag, 0);
            return;
        }

        long discardLen = 0;
        long unmapLen = len;
        int unmapTag = memoryTag;

        synchronized (this) {
            int addrMapIndex = mmapAddrCache.keyIndex(address);
            if (addrMapIndex < 0) {
                var record = mmapAddrCache.valueAt(addrMapIndex);
                assert record.count > 0 : "unmap of a released mapping [address=" + address + ']';
                record.highWater = Math.max(record.highWater, len);
                record.count--;

                if (record.count != 0) {
                    return;
                }

                // The last usage of the mapping is released. If it is still the file's current mapping, keep it
                // cached for revival and leave the unmap to the async consumer. A superseded mapping cannot be
                // revived, and a full queue cannot take the hint: retire those right away.
                if (Files.ASYNC_MUNMAP_ENABLED && isCurrentFileMapping(record) && publishMunmap(record, 0, 0, 0, 0)) {
                    return;
                }

                unmapLen = record.capacity;
                discardLen = record.highWater;
                unmapTag = record.memoryTag;
                retire(record, addrMapIndex);
            }
            // else: not cached, unmap the caller's mapping as is
        }

        // Unmap after exiting the lock. With async munmap enabled, this offloads the unmap to the consumer,
        // unless the queue is full.
        unmap0(address, unmapLen, unmapTag, discardLen);
    }

    private static native boolean canReserve0(int fd, long mapped, long capacity);

    private static int growthFlags(int flags, long key, MmapCacheRecord previous, long length) {
        // A reader opening the body after the header has not observed a late append.
        if (flags == Files.MAP_RO_COLUMN && previous.fileCacheKey == key && previous.capacity > Files.PAGE_SIZE
                && length > Files.ceilPageSize(previous.capacity)) {
            return Files.MAP_RO_GROW;
        }
        return flags;
    }

    private static long mmap0(int fd, long len, long offset, int flags, int memoryTag) {
        long address = Files.mmap0(fd, len, offset, flags, 0);
        if (address != FilesFacade.MAP_FAILED) {
            Unsafe.recordMemAlloc(len, memoryTag);
        }
        return address;
    }

    private static long mremap0(int fd, long address, long previousSize, long newSize, long offset, int flags, int oldMemoryTag, int memoryTag) {
        // On Linux, a remap that keeps the page count leaves the mapping unchanged, but the kernel
        // still takes the process-wide mmap_lock for write to find that out. Other platforms
        // emulate the remap with a fresh mapping, so they keep the call.
        if (!Os.isLinux() || Files.ceilPageSize(previousSize) != Files.ceilPageSize(newSize)) {
            address = Files.mremap0(fd, address, previousSize, newSize, offset, flags);
        }
        if (address != FilesFacade.MAP_FAILED) {
            recordResize(previousSize, newSize, oldMemoryTag, memoryTag);
        }
        return address;
    }

    private static int nativeFlags(int flags) {
        return flags & (Files.MAP_RO | Files.MAP_RW);
    }

    private static long pageTableSpan() {
        // One page of 64-bit page table entries on Linux x86-64 and AArch64.
        return Files.PAGE_SIZE * (Files.PAGE_SIZE / Long.BYTES);
    }

    private static void recordResize(long previousSize, long newSize, int oldTag, int newTag) {
        if (oldTag != newTag) {
            Unsafe.recordMemAlloc(newSize, newTag);
            Unsafe.recordMemAlloc(-previousSize, oldTag);
        } else if (previousSize != newSize) {
            Unsafe.recordMemAlloc(newSize - previousSize, newTag);
        }
    }

    private MmapCacheRecord cache(long key, int index, long capacity, int tag, long address) {
        final MmapCacheRecord record = cacheByAddress(key, capacity, tag, address);
        mmapFileCache.putAt(index, key, record);
        return record;
    }

    private MmapCacheRecord cacheByAddress(long key, long capacity, int tag, long address) {
        MmapCacheRecord record = recordPool.pop();
        if (record == null) {
            record = new MmapCacheRecord();
        }
        record.fileCacheKey = key;
        record.address = address;
        record.count = 1;
        record.capacity = capacity;
        record.highWater = 0;
        record.memoryTag = tag;
        mmapAddrCache.put(address, record);
        return record;
    }

    // Buffered Linux mappings can span EOF. Each reader still needs its own
    // published length before it can read any of the extra space.
    private long capacityFor(int fd, long length, int flags, int tag) {
        if (flags != Files.MAP_RO_GROW || !isGrowthEnabled() || tag >= MemoryTag.NATIVE_PATH
                || length <= Files.PAGE_SIZE || length > (Long.MAX_VALUE / 2 & -Files.PAGE_SIZE)) {
            return length;
        }
        final long rounded = Files.ceilPageSize(length);
        final long capacity = rounded + Math.clamp(rounded, MIN_GROWTH, MAX_GROWTH);
        return linux.canReserve(fd, capacity) ? capacity : length;
    }

    private void consumeMunmapTask(MunmapTask task) {
        final MmapCacheRecord record = task.record;
        if (record == null) {
            munmapOrLog(task.address, task.size, task.memoryTag, task.discardLen);
            return;
        }
        task.record = null;

        long address, discardLen, len;
        int memoryTag;
        synchronized (this) {
            if (record.address == 0 || record.count != 0) {
                // Already retired, or revived since the hint was queued. A revived mapping gets a new hint
                // when its last user releases it again.
                return;
            }
            // Snapshot under the lock: once retired, the record can be pooled and reused by another thread.
            address = record.address;
            len = record.capacity;
            discardLen = record.highWater;
            memoryTag = record.memoryTag;
            int addrMapIndex = mmapAddrCache.keyIndex(address);
            assert addrMapIndex < 0 && mmapAddrCache.valueAt(addrMapIndex) == record : "mapped record is not in mmap address cache";
            retire(record, addrMapIndex);
        }
        munmapOrLog(address, len, memoryTag, discardLen);
    }

    /**
     * Must be called under the lock.
     */
    private boolean isCurrentFileMapping(MmapCacheRecord record) {
        int fdIndex = mmapFileCache.keyIndex(record.fileCacheKey);
        return fdIndex < 0 && mmapFileCache.valueAt(fdIndex) == record;
    }

    // The sync caller holds the monitor and supplies a valid insertion index.
    // An async miss must check the cache again after mapping, under the monitor.
    private long mapAndCache(int fd, long key, int index, long length, int flags, int tag, boolean isAsync, @Nullable Mapping mapping) {
        long capacity = capacityFor(fd, length, flags, tag);
        long address = linux == null ? Files.mmap0(fd, capacity, 0, Files.MAP_RO, 0) : linux.map(fd, capacity);
        if (address == FilesFacade.MAP_FAILED) {
            if (capacity == length) {
                return address;
            }
            capacity = length;
            address = linux.map(fd, length);
            if (address == FilesFacade.MAP_FAILED) {
                return address;
            }
        }
        Unsafe.recordMemAlloc(capacity, tag);
        if (!isAsync) {
            return cache(key, index, capacity, tag, address).acquired(mapping);
        }
        final long cached;
        synchronized (this) {
            final int currentIndex = mmapFileCache.keyIndex(key);
            cached = tryReuse(currentIndex, length, mapping);
            if (cached == 0) {
                return cache(key, currentIndex, capacity, tag, address).acquired(mapping);
            }
        }
        // No one read the redundant mapping. Do not spend an advice call on it.
        unmapAfterSwitch(address, capacity, tag, 0);
        return cached;
    }

    private void munmapOrLog(long address, long len, int memoryTag, long discardLen) {
        final int result = unmapFile(address, len, discardLen);
        if (result != -1) {
            Unsafe.recordMemAlloc(-len, memoryTag);
        } else {
            int errno = Os.errno();
            LOG.critical().$("munmap failed [address=").$(address)
                    .$(", size=").$(len)
                    .$(", tag=").$(MemoryTag.nameOf(memoryTag))
                    .$(", errno=").$(errno)
                    .I$();
        }
    }

    /**
     * Publish a hint under the monitor while the record is still current, or
     * the details of an already retired mapping after releasing the monitor.
     */
    private boolean publishMunmap(@Nullable MmapCacheRecord record, long address, long len, int memoryTag, long discardLen) {
        long seq;
        while ((seq = munmapProducesSequence.next()) == -2) {
            Os.pause();
        }
        if (seq < 0) {
            return false;
        }
        final MunmapTask task = munmapTaskRingQueue.get(seq);
        task.record = record;
        task.address = address;
        task.size = len;
        task.memoryTag = memoryTag;
        task.discardLen = discardLen;
        munmapProducesSequence.done(seq);
        return true;
    }

    private long resize(int fd, MmapCacheRecord record, long length, int flags, int tag) {
        final long capacity = length > record.capacity ? capacityFor(fd, length, flags, tag) : length;
        if (capacity > length) {
            final long resized = linux.remap(fd, record.address, record.capacity, capacity);
            if (resized != FilesFacade.MAP_FAILED) {
                recordResize(record.capacity, capacity, record.memoryTag, tag);
                record.capacity = capacity;
                record.memoryTag = tag;
                return resized;
            }
        }
        // A failed reservation leaves the old view valid for an exact-length retry.
        final long resized = mremap0(fd, record.address, record.capacity, length, 0, Files.MAP_RO, record.memoryTag, tag);
        if (resized != FilesFacade.MAP_FAILED) {
            record.capacity = length;
            record.memoryTag = tag;
        }
        return resized;
    }

    /**
     * Removes the record from both caches and pools it. Must be called under the lock, with the record's
     * mapping details already copied out: the caller unmaps after releasing the lock.
     */
    private void retire(MmapCacheRecord record, int addrMapIndex) {
        mmapAddrCache.removeAt(addrMapIndex);
        // The file cache may already point at a longer mapping of the same file
        int fdIndex = mmapFileCache.keyIndex(record.fileCacheKey);
        if (fdIndex < 0 && mmapFileCache.valueAt(fdIndex) == record) {
            mmapFileCache.removeAt(fdIndex);
        }
        record.address = 0;
        if (recordPool.size() < maxRecordPoolCapacity) {
            recordPool.push(record);
        }
    }

    private boolean tryGrowWithinPage(MmapCacheRecord record, long length) {
        if (linux == null || length > Files.ceilPageSize(record.capacity)) {
            return false;
        }
        // Same-page growth needs no syscall. The original owner keeps the charge.
        Unsafe.recordMemAlloc(length - record.capacity, record.memoryTag);
        record.capacity = length;
        return true;
    }

    private long tryReuse(int index, long length, @Nullable Mapping mapping) {
        if (index < 0) {
            final MmapCacheRecord record = mmapFileCache.valueAt(index);
            if (record.capacity >= length || tryGrowWithinPage(record, length)) {
                // A zero count means the last user has queued a hint. Revive the mapping.
                assert record.count >= 0;
                record.count++;
                mmapReuseCount++;
                return record.acquired(mapping);
            }
        }
        return 0;
    }

    private void unmap0(long address, long len, int memoryTag, long discardLen) {
        if (Files.ASYNC_MUNMAP_ENABLED) {
            if (publishMunmap(null, address, len, memoryTag, discardLen)) {
                return;
            }
            LOG.info().$("async munmap queue is full").$();
        }
        final int result = unmapFile(address, len, discardLen);
        if (result != -1) {
            Unsafe.recordMemAlloc(-len, memoryTag);
        } else {
            final int errno = Os.errno();
            if (discardLen > 0) {
                // A failed synchronous unmap leaves the last owner responsible
                // for retrying. It may know only a shorter prefix and a different
                // tag. Restore the full extent by address, without letting a new
                // lookup revive it or displacing a newer mapping of the file.
                synchronized (this) {
                    cacheByAddress(0, len, memoryTag, address).highWater = discardLen;
                }
            }
            throw CairoException.critical(errno)
                    .put("munmap failed [address=").put(address)
                    .put(", len=").put(len)
                    .put(", memoryTag=").put(memoryTag).put(']');
        }
    }

    private void unmapAfterSwitch(long address, long len, int memoryTag, long discardLen) {
        // The caller already owns a reference to the winning mapping. Reporting
        // a remap failure here would leave it pointing at a retired address.
        if (!Files.ASYNC_MUNMAP_ENABLED || !publishMunmap(null, address, len, memoryTag, discardLen)) {
            munmapOrLog(address, len, memoryTag, discardLen);
        }
    }

    private int unmapFile(long address, long len, long discardLen) {
        if (linux == null) {
            return Files.munmap0(address, len);
        }
        // Only the last owner of a cached read-only mapping can drop its
        // page table entries before munmap takes the process-wide mmap_lock.
        final long used = Math.min(discardLen, len);
        if (used >= pageTableSpan()) {
            // Let Linux combine TLB flushes across the used range. Even if
            // the advice fails, munmap must release the entire reservation.
            linux.discardRange(address, used);
        }
        return linux.unmap(address, len);
    }

    /**
     * Linux operations on cached file mappings. Tests override them on an
     * isolated cache to inject system call failures without affecting the JVM.
     */
    public static class LinuxMmap {
        protected boolean canReserve(int fd, long capacity) {
            // Count all tracked mappings, including earlier generations still
            // in use or queued for retirement. Concurrent misses can race, so
            // this is an admission estimate. Always retry at the exact size.
            return canReserve0(fd, Unsafe.getNonRssMemUsed(), capacity);
        }

        protected int discardRange(long address, long length) {
            return Files.madvise0(address, length, Files.POSIX_MADV_DONTNEED);
        }

        protected boolean isSupported() {
            return Os.isLinux();
        }

        protected long map(int fd, long length) {
            return Files.mmap0(fd, length, 0, Files.MAP_RO, 0);
        }

        protected long remap(int fd, long address, long previousSize, long newSize) {
            return Files.mremap0(fd, address, previousSize, newSize, 0, Files.MAP_RO);
        }

        protected int unmap(long address, long length) {
            return Files.munmap0(address, length);
        }
    }

    /** Temporary result. Each reader copies the file key at open and capacity at map time. */
    public static final class Mapping {
        private long capacity;
        private long fd;
        private long fileKey;

        public long capacity() {
            return capacity;
        }

        public long fileKey(long fd) {
            return this.fd == fd ? fileKey : 0;
        }

        public void of(long fd, long fileKey) {
            capacity = 0;
            this.fd = fd;
            this.fileKey = fileKey;
        }

        void capture(long address) {
            if (address != FilesFacade.MAP_FAILED) {
                capacity = INSTANCE.getMappingCapacity(address);
            }
        }
    }

    private static class MmapCacheRecord {
        private long address;
        private long capacity;
        private int count;
        private long fileCacheKey;
        // Readers grow locally and report their view on resize or release.
        // Use the largest reported prefix only for discard, never to grant access.
        private long highWater;
        private int memoryTag;

        private long acquired(@Nullable Mapping mapping) {
            if (mapping != null) {
                mapping.capacity = capacity;
            }
            return address;
        }
    }

    /**
     * Either a raw mapping to unmap (address, size, memoryTag), or, when the record is set, a hint to evict
     * the record if it is still mapped and unused when the hint is consumed.
     */
    private static class MunmapTask {
        private long address;
        private long discardLen;
        private int memoryTag;
        private MmapCacheRecord record;
        private long size;
    }
}
