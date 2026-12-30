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
import io.questdb.std.FdCache;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MmapCache;
import io.questdb.std.str.LPSZ;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.ParanoiaState.VM_PARANOIA_MODE;

//contiguous mapped readable
public class MemoryCMRImpl extends AbstractMemoryCR implements MemoryCMR {
    private static final Log LOG = LogFactory.getLog(MemoryCMRImpl.class);
    private static final ThreadLocal<MmapCache.Mapping> MAPPING = ThreadLocal.withInitial(MmapCache.Mapping::new);
    private final boolean bypassFdCache;
    private final @Nullable CairoConfiguration configuration;
    protected long fd = -1;
    protected int mapFlags = Files.MAP_RO;
    protected int memoryTag = MemoryTag.MMAP_DEFAULT;
    private int madviseOpts = -1;
    private long mappingCapacity;
    // A rename can replace the file at this path. The open descriptor keeps its original key.
    private long mappingKey;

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
        if (pageAddress != 0) {
            ff.munmap(pageAddress, size, memoryTag);
            LOG.debug().$("unmapped [pageAddress=").$(pageAddress)
                    .$(", size=").$(size)
                    .$(", memoryTag=").$(memoryTag)
                    .I$();
            pageAddress = 0;
        }
        mapFlags = Files.MAP_RO;
        mappingKey = 0;
        mappingCapacity = 0;
        size = 0;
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

    @Override
    public boolean isMapped(long offset, long len) {
        return offset >= 0 && len >= 0 && offset <= size() - len;
    }

    @Override
    public void of(FilesFacade ff, LPSZ name, long extendSegmentSize, final long size, int memoryTag, int opts, int madviseOpts) {
        openAndMap(ff, name, size, memoryTag, madviseOpts, Files.MAP_RO);
    }

    /**
     * The owner supplies a snapshot length. The growth hint affects capacity
     * only and never authorizes reads beyond that length.
     */
    public final void ofColumn(FilesFacade ff, LPSZ name, long size, int memoryTag, int madviseOpts, boolean isGrowthExpected) {
        openAndMap(ff, name, size, memoryTag, madviseOpts, isGrowthExpected ? Files.MAP_RO_GROW : Files.MAP_RO_COLUMN);
    }

    // Single open: read the committed size from the 8-byte header at offset 0,
    // then mmap that many bytes through the same fd. Saves the extra open that a
    // read-size-then-map sequence costs on the per-partition scan path.
    public void ofWithSizeFromHeader(FilesFacade ff, LPSZ name, int memoryTag) {
        try {
            openFile(ff, name);
            this.memoryTag = memoryTag;
            this.madviseOpts = -1;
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

    @Override
    public void smallFile(FilesFacade ff, LPSZ name, int memoryTag) {
        // Override default implementation to defer ff.length() call to use fd instead of path
        of(ff, name, ff.getPageSize(), -1, memoryTag, CairoConfiguration.O_NONE, -1);
    }

    private long mapReadOnly(long previousSize, long newSize) {
        if (madviseOpts != -1) {
            return previousSize == 0
                    ? TableUtils.mapRONoCache(ff, fd, newSize, memoryTag)
                    : TableUtils.mremapNoCache(ff, fd, pageAddress, previousSize, newSize, Files.MAP_RO, memoryTag);
        }
        // The WAL cache setting can change after open. The descriptor keeps its original mode.
        if (Files.FS_CACHE_ENABLED && !FdCache.isUncached(fd) && Files.getMmapCache().isGrowthEnabled()) {
            final MmapCache.Mapping mapping = MAPPING.get();
            mapping.of(fd, mappingKey);
            final long address = TableUtils.mapReadOnly(ff, fd, pageAddress, previousSize, newSize, mapFlags, memoryTag, mapping);
            mappingCapacity = mapping.capacity();
            return address;
        }
        final long address = previousSize == 0
                ? TableUtils.mmap(ff, fd, newSize, 0, mapFlags, memoryTag)
                : TableUtils.mremap(ff, fd, pageAddress, previousSize, newSize, mapFlags, memoryTag);
        mappingCapacity = 0;
        return address;
    }

    private void openAndMap(FilesFacade ff, LPSZ name, long size, int memoryTag, int madviseOpts, int mapFlags) {
        try {
            openFile(ff, name);
            this.mapFlags = mapFlags;
            this.memoryTag = memoryTag;
            this.madviseOpts = madviseOpts;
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

    private void openFile(FilesFacade ff, LPSZ name) {
        close();
        this.ff = ff;
        if (isBypassFdCache()) {
            fd = TableUtils.openRONoCache(ff, name, LOG);
        } else if (Files.FS_CACHE_ENABLED && Files.getMmapCache().isGrowthEnabled()) {
            final MmapCache.Mapping mapping = MAPPING.get();
            fd = TableUtils.openRO(ff, name, LOG, mapping);
            mappingKey = mapping.fileKey(fd);
        } else {
            fd = TableUtils.openRO(ff, name, LOG);
        }
    }

    private void setSize0(long newSize) {
        // A reader must still reload its own snapshot. No other owner can
        // shrink or move this mapping while we hold a reference.
        if (newSize > size && newSize <= mappingCapacity) {
            size = newSize;
            return;
        }
        pageAddress = mapReadOnly(size, newSize);
        size = newSize;
        ff.madvise(pageAddress, size, madviseOpts);
    }

    protected boolean isBypassFdCache() {
        return configuration != null ? configuration.getBypassWalFdCache() : bypassFdCache;
    }

    protected void map(FilesFacade ff, LPSZ name, final long size) {
        this.size = size;
        if (size > 0) {
            try {
                pageAddress = mapReadOnly(0, size);
                ff.madvise(pageAddress, size, madviseOpts);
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
