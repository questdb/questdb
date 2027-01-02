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

package io.questdb.cairo.vm;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.ParanoiaState.VM_PARANOIA_MODE;

//contiguous mapped readable
public class MemoryCMRImpl extends AbstractMemoryCR implements MemoryCMR {
    private static final Log LOG = LogFactory.getLog(MemoryCMRImpl.class);
    private final boolean bypassFdCache;
    private final @Nullable CairoConfiguration configuration;
    protected long fd = -1;
    protected int memoryTag = MemoryTag.MMAP_DEFAULT;
    private long hugePageMinBytes;
    private boolean isHugePageAdvised;
    private boolean isRandomAccess;
    private boolean isRandomAdvised;
    private int madviseOpts = -1;

    public MemoryCMRImpl(FilesFacade ff, LPSZ name, long size, int memoryTag) {
        bypassFdCache = false;
        configuration = null;
        of(ff, name, 0, size, memoryTag, 0);
    }

    public MemoryCMRImpl() {
        this(false);
    }

    public MemoryCMRImpl(boolean bypassFdCache) {
        this.bypassFdCache = bypassFdCache;
        this.configuration = null;
    }

    public MemoryCMRImpl(@NotNull CairoConfiguration configuration) {
        this.bypassFdCache = false;
        this.configuration = configuration;
    }

    @Override
    public long addressHi() {
        return pageAddress + size;
    }

    @Override
    public void changeSize(long dataSize) {
        assert dataSize > 0 : "invalid size: " + dataSize;
        setSize0(dataSize);
    }

    @Override
    public void close() {
        clear();
        isHugePageAdvised = false;
        isRandomAdvised = false;
        if (pageAddress != 0) {
            ff.munmap(pageAddress, size, memoryTag);
            LOG.debug().$("unmapped [pageAddress=").$(pageAddress)
                    .$(", size=").$(size)
                    .$(", memoryTag=").$(memoryTag)
                    .I$();
            size = 0;
            pageAddress = 0;
        }
        if (ff != null && ff.close(fd)) {
            LOG.debug().$("closed [fd=").$(fd).I$();
            fd = -1;
        }
    }

    @Override
    public long detachFdClose() {
        long fd = this.fd;
        this.fd = -1;
        close();
        return fd;
    }

    @Override
    public void extend(long newSize) {
        if (newSize > size) {
            setSize0(newSize);
        }
    }

    @Override
    public long getFd() {
        return fd;
    }

    /**
     * Returns whether this mapping was opened with non-default {@code madvise} options
     * (and therefore bypassed {@link io.questdb.std.MmapCache}).
     */
    public boolean hasMadviseOpts() {
        return madviseOpts != -1 && pageAddress != 0;
    }

    @Override
    public boolean isMapped(long offset, long len) {
        return offset + len <= size();
    }

    @Override
    public void of(FilesFacade ff, LPSZ name, long extendSegmentSize, final long size, int memoryTag, int opts, int madviseOpts) {
        this.memoryTag = memoryTag;
        this.madviseOpts = madviseOpts;
        try {
            openFile(ff, name);
            long newSize;
            if (size < 0) {
                newSize = ff.length(fd);
                if (newSize < 0) {
                    final int errno = ff.errno();
                    close();
                    throw CairoException.critical(errno).put("could not get length: ").put(name);
                }
            } else {
                newSize = size;
            }
            assert !VM_PARANOIA_MODE || newSize <= ff.length(fd) || newSize <= ff.length(fd); // Some tests simulate ff.length() to be 0 once.
            map(ff, name, newSize);
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    // Single open: read the committed size from the 8-byte header at offset 0,
    // then mmap that many bytes through the same fd. Saves the extra open that a
    // read-size-then-map sequence costs on the per-partition scan path.
    public void ofWithSizeFromHeader(FilesFacade ff, LPSZ name, int memoryTag) {
        this.memoryTag = memoryTag;
        this.madviseOpts = -1;
        this.hugePageMinBytes = 0;
        this.isRandomAccess = false;
        try {
            openFile(ff, name);
            final long newSize = ff.readNonNegativeLong(fd, 0);
            if (newSize <= 0) {
                throw CairoException.critical(0).put("invalid size header [path=").put(name).put(']');
            }
            // A header size past EOF would SIGBUS the JVM on the first read of
            // the trailing region; surface corruption as a catchable error.
            final long actualLength = ff.length(fd);
            if (newSize > actualLength) {
                throw CairoException.critical(0)
                        .put("size header exceeds file length [size=").put(newSize)
                        .put(", fileLength=").put(actualLength)
                        .put(", path=").put(name).put(']');
            }
            map(ff, name, newSize);
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    /**
     * Sets the minimum mapping size in bytes above which this memory issues a Linux
     * {@code MADV_HUGEPAGE} hint on map or remap ({@code <= 0} disables the hint).
     * This threshold persists across {@link #close()} and {@link #of} reuse cycles
     * until explicitly changed (except {@link #ofWithSizeFromHeader} and
     * {@link #smallFile}, which reset it to {@code 0}).
     */
    public void setHugePageMinBytes(long hugePageMinBytes) {
        this.hugePageMinBytes = hugePageMinBytes;
    }

    /**
     * Configures whether this mapping issues a {@code POSIX_MADV_RANDOM} hint on map or remap
     * when {@code madviseOpts == -1}, suppressing blind kernel readahead without bypassing
     * {@link io.questdb.std.MmapCache}. Explicit {@code MADV_WILLNEED} prefetch remains active
     * under {@code MADV_RANDOM}. This setting persists across {@link #close()} and {@link #of}
     * reuse cycles until explicitly changed (except {@link #ofWithSizeFromHeader} and
     * {@link #smallFile}, which reset it to {@code false}).
     */
    public void setRandomAccess(boolean isRandomAccess) {
        this.isRandomAccess = isRandomAccess;
    }

    @Override
    public void smallFile(FilesFacade ff, LPSZ name, int memoryTag) {
        // Override default implementation to defer ff.length() call to use fd instead of path
        this.hugePageMinBytes = 0;
        this.isRandomAccess = false;
        of(ff, name, ff.getPageSize(), -1, memoryTag, CairoConfiguration.O_NONE, -1);
    }

    private void adviseRandomIfNeeded() {
        if (isRandomAdvised || !isRandomAccess || madviseOpts != -1 || size <= 0 || pageAddress == 0 || !ff.isMadviseRandomSupported()) {
            return;
        }
        final long advisedLen = Files.getMmapCache().tryAcquireRandomHint(pageAddress);
        if (advisedLen > 0) {
            ff.madviseRandom(pageAddress, advisedLen);
        } else if (advisedLen < 0) {
            ff.madviseRandom(pageAddress, size);
        }
        isRandomAdvised = true;
    }

    private void adviseHugePageIfNeeded() {
        if (isHugePageAdvised || hugePageMinBytes <= 0 || size < hugePageMinBytes || !ff.isMadviseHugePageSupported()) {
            return;
        }
        assert pageAddress != 0;
        if (madviseOpts != -1) {
            ff.madviseHugePage(pageAddress, size);
            isHugePageAdvised = true;
            return;
        }
        final long advisedLen = Files.getMmapCache().tryAcquireHugePageHint(pageAddress);
        if (advisedLen > 0) {
            ff.madviseHugePage(pageAddress, advisedLen);
        } else if (advisedLen < 0) {
            ff.madviseHugePage(pageAddress, size);
        }
        isHugePageAdvised = true;
    }

    private void openFile(FilesFacade ff, LPSZ name) {
        close();
        this.ff = ff;
        if (isBypassFdCache()) {
            fd = TableUtils.openRONoCache(ff, name, LOG);
        } else {
            fd = TableUtils.openRO(ff, name, LOG);
        }
    }

    private void setSize0(long newSize) {
        // When madvise options are set (e.g., MADV_DONTNEED for streaming), bypass the
        // MmapCache so each mapping is independent and can release page cache
        final boolean bypassMmapCache = madviseOpts != -1;
        final long oldAddress = pageAddress;
        if (size > 0) {
            if (bypassMmapCache) {
                pageAddress = TableUtils.mremapNoCache(ff, fd, pageAddress, size, newSize, Files.MAP_RO, memoryTag);
            } else {
                pageAddress = TableUtils.mremap(ff, fd, pageAddress, size, newSize, Files.MAP_RO, memoryTag);
            }
            if (!bypassMmapCache && pageAddress != oldAddress && Files.FS_CACHE_ENABLED) {
                isHugePageAdvised = false;
            }
            if (pageAddress != oldAddress || newSize > size) {
                isRandomAdvised = false;
            }
        } else {
            assert pageAddress == 0;
            isHugePageAdvised = false;
            isRandomAdvised = false;
            if (bypassMmapCache) {
                pageAddress = TableUtils.mapRONoCache(ff, fd, newSize, memoryTag);
            } else {
                pageAddress = TableUtils.mapRO(ff, fd, newSize, memoryTag);
            }
        }
        size = newSize;
        if (madviseOpts != -1) {
            ff.madvise(pageAddress, size, madviseOpts);
        } else if (isRandomAccess) {
            adviseRandomIfNeeded();
        } else {
            ff.madvise(pageAddress, size, madviseOpts);
        }
        adviseHugePageIfNeeded();
    }

    protected boolean isBypassFdCache() {
        return configuration != null ? configuration.getBypassWalFdCache() : bypassFdCache;
    }

    protected void map(FilesFacade ff, LPSZ name, final long size) {
        this.size = size;
        this.isHugePageAdvised = false;
        this.isRandomAdvised = false;
        if (size > 0) {
            try {
                // When madvise options are set (e.g., MADV_DONTNEED for streaming), bypass the
                // MmapCache so each mapping is independent and can release page cache
                if (madviseOpts != -1) {
                    this.pageAddress = TableUtils.mapRONoCache(ff, fd, size, memoryTag);
                } else {
                    this.pageAddress = TableUtils.mapRO(ff, fd, size, memoryTag);
                }
                if (madviseOpts != -1) {
                    ff.madvise(pageAddress, size, madviseOpts);
                } else if (isRandomAccess) {
                    adviseRandomIfNeeded();
                } else {
                    ff.madvise(pageAddress, size, madviseOpts);
                }
                adviseHugePageIfNeeded();
            } catch (Throwable e) {
                close();
                throw e;
            }
        } else {
            assert size > -1;
            this.pageAddress = 0;
        }

        // ---------------V leave a space here for alignment with open log message
        LOG.debug().$("map  [file=").$(name).$(", fd=").$(fd).$(", pageSize=").$(size).$(", size=").$(this.size).$(']').$();
    }
}
