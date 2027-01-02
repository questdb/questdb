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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Long256Acceptor;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * A version of {@link MemoryPARWImpl} that uses a single contiguous memory region instead of pages.
 * Note that it still has the concept of a page such that the contiguous memory region will extend in page sizes.
 *
 * @author Patrick Mackinlay
 */
public class MemoryCARWImpl extends AbstractMemoryCR implements MemoryCARW, Mutable {
    private static final Log LOG = LogFactory.getLog(MemoryCARWImpl.class);
    private final Long256Acceptor long256Acceptor = this::putLong256;
    private final int maxPages;
    private final String maxPagesConfigKey;
    private final int memoryTag;
    private long appendAddress = 0;
    private long initialSize;
    // Per-query native memory tracker bound by the owning factory / function at
    // cursor or init() time. Null when no per-query limit applies; all
    // Unsafe.{malloc,realloc,free} calls degrade to the global-only overloads
    // in that case. The class is lazy by design (the constructor does not
    // allocate native memory), so a setter is enough (no openOnInit knob).
    @Nullable
    private MemoryTracker memoryTracker;
    private long sizeMsb;

    public MemoryCARWImpl(long pageSize, int maxPages, int memoryTag) {
        this(pageSize, maxPages, memoryTag, null);
    }

    public MemoryCARWImpl(long pageSize, int maxPages, int memoryTag, String maxPagesConfigKey) {
        this(pageSize, maxPages, memoryTag, maxPagesConfigKey, pageSize);
    }

    /**
     * Memory whose first allocation takes {@code initialSize} bytes, at least one, rounded up to a power of two, and
     * which doubles until it holds one page, then grows by pages as memory with that page size does. An initial size of
     * at least a page allocates a whole page first.
     */
    public MemoryCARWImpl(long pageSize, int maxPages, int memoryTag, String maxPagesConfigKey, long initialSize) {
        this.memoryTag = memoryTag;
        this.maxPages = maxPages;
        this.maxPagesConfigKey = maxPagesConfigKey;
        this.initialSize = Math.max(initialSize, 1);
        setPageSize(pageSize);
    }

    @Override
    public long addressHi() {
        return lim;
    }

    @Override
    public long appendAddressFor(long bytes) {
        checkAndExtend(appendAddress + bytes);
        long result = appendAddress;
        appendAddress += bytes;
        return result;
    }

    @Override
    public long appendAddressFor(long offset, long bytes) {
        checkAndExtend(pageAddress + offset + bytes);
        return addressOf(offset);
    }

    @Override
    public void clear() {
        super.clear();
        if (pageAddress != 0) {
            long baseLength = lim - pageAddress;
            Unsafe.free(pageAddress, baseLength, memoryTag, memoryTracker);
            handleMemoryReleased();
            size = 0;
        }
    }

    @Override
    public void close() {
        clear();
        pageAddress = 0;
        lim = 0;
        appendAddress = 0;
    }

    /**
     * Hands this buffer's outstanding tracker charge to the tracker's covered-bytes ledger and
     * switches to global-only accounting. For a buffer whose native free is DEFERRED past the
     * lifetime of its per-query tracker (e.g. a live-view tier slot a reader pins across a DROP or
     * invalidate): {@link MemoryTracker#reconcileCovered()} removes the charge from the pooled
     * tracker's {@code used} at its release, so it recycles clean, and the later global-only free
     * debits no recycled tracker block. A no-op when no tracker is bound. After this call the buffer
     * accounts globally only, so it must not be used to grow further under a per-query cap.
     */
    public void detachMemoryTracker() {
        if (memoryTracker != null) {
            if (pageAddress != 0) {
                memoryTracker.addCoveredBytes(lim - pageAddress);
            }
            memoryTracker = null;
        }
    }

    @Override
    public void extend(long size) {
        checkAndExtend(pageAddress + size);
    }

    @Override
    public final long getAppendOffset() {
        return appendAddress - pageAddress;
    }

    @Override
    public long getExtendSegmentSize() {
        return 1L << sizeMsb;
    }

    @Override
    public long getFd() {
        return -1;
    }

    @Override
    public long getPageSize() {
        return getExtendSegmentSize();
    }

    /**
     * Updates append pointer with address for the given offset. All put* functions will be
     * appending from this offset onwards effectively overwriting data. Size of virtual memory remains
     * unaffected until the moment memory has to be extended.
     *
     * @param offset position from 0 in virtual memory.
     */
    @Override
    public void jumpTo(long offset) {
        checkAndExtend(pageAddress + offset);
        appendAddress = pageAddress + offset;
    }

    @Override
    public final void putLong256(@NotNull CharSequence hexString, int start, int end) {
        putLong256(hexString, start, end, long256Acceptor);
    }

    /**
     * Sets the bytes the first allocation of memory that holds none takes, see
     * {@link #MemoryCARWImpl(long, int, int, String, long)}, for its next use.
     */
    public void setInitialSize(long initialSize) {
        assert pageAddress == 0;
        this.initialSize = Math.max(initialSize, 1);
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        if (tracker != memoryTracker && pageAddress != 0) {
            Unsafe.chargeHeldMemory(lim - pageAddress, memoryTag, tracker);
        }
        this.memoryTracker = tracker;
    }

    /**
     * Skips given number of bytes. Same as logically appending 0-bytes. Advantage of this method is that
     * no memory write takes place.
     *
     * @param bytes number of bytes to skip
     */
    @Override
    public void skip(long bytes) {
        checkAndExtend(appendAddress + bytes);
        appendAddress += bytes;
    }

    @Override
    public void truncate() {
        // our internal "extend" implementation will reduce size
        // as well as extend it
        extend0(0);
        // reset append offset
        appendAddress = pageAddress;
        shiftAddressRight(0);
    }

    @Override
    public void zero() {
        long baseLength = lim - pageAddress;
        Vect.memset(pageAddress, baseLength, 0);
    }

    private void checkAndExtend(long address) {
        assert appendAddress <= lim;
        assert address >= pageAddress;
        if (address <= lim) {
            return;
        }
        extend0(address - pageAddress);
    }

    private void extend0(final long requiredSize) {
        if (requiredSize == 0 && pageAddress == 0) {
            return;
        }

        final long oldSize = size();
        long newSize = limitGrowth(requiredSize, getNewSize(requiredSize, oldSize));

        // sometimes the resize request ends up being the same
        // as existing memory size
        if (newSize <= oldSize && requiredSize > 0) {
            return;
        }

        if (((newSize - 1) >>> sizeMsb) + 1 > maxPages) {
            LimitOverflowException ex = LimitOverflowException.instance();
            ex.put("Maximum number of pages (").put(maxPages).put(") breached in VirtualMemory");
            if (maxPagesConfigKey != null) {
                ex.put(" (raise ").put(maxPagesConfigKey).put(')');
            }
            throw ex;
        }

        long newBaseAddress;
        try {
            newBaseAddress = reallocateMemory(pageAddress, size(), newSize);
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                // allocate exact number of pages, without doubling
                newSize = getNewSize(requiredSize, 0);
                newBaseAddress = reallocateMemory(pageAddress, size(), newSize);
            } else {
                throw e;
            }

        }
        if (oldSize > 0) {
            LOG.debug().$("extended [oldBase=").$(pageAddress).$(", newBase=").$(newBaseAddress).$(", oldSize=").$(oldSize).$(", newSize=").$(newSize).$(']').$();
        }
        handleMemoryReallocation(newBaseAddress, newSize);
    }

    private long getNewPageCount(long requiredSize, long oldSize) {
        final long minPageCount = requiredSize > 0 ? ((requiredSize - 1) >>> sizeMsb) + 1 : 1;
        final long oldPageCount = oldSize > 0 ? ((oldSize - 1) >>> sizeMsb) + 1 : 0;

        // double the page count on each resize to avoid frequent resizes, unless this is
        // a request to downsize the memory; the page limit caps the doubling
        if (minPageCount > oldPageCount) {
            return Math.max(Math.min(oldPageCount * 2, maxPages), minPageCount);
        }
        return minPageCount;
    }

    private long getNewSize(long requiredSize, long oldSize) {
        final long pageSize = 1L << sizeMsb;
        if (initialSize < pageSize && requiredSize <= pageSize) {
            final long size = Numbers.ceilPow2(Math.max(requiredSize, initialSize));
            return requiredSize > oldSize ? Math.min(Math.max(size, oldSize * 2), pageSize) : size;
        }
        return getNewPageCount(requiredSize, oldSize) << sizeMsb;
    }

    /**
     * The size a growth of the memory to hold {@code requiredSize} bytes takes, from {@code newSize}, the size the page
     * steps give it: the steps by default.
     */
    protected long limitGrowth(long requiredSize, long newSize) {
        return newSize;
    }

    protected final void handleMemoryReallocation(long newBaseAddress, long newSize) {
        assert newBaseAddress != 0;
        long appendOffset = appendAddress - pageAddress;
        pageAddress = newBaseAddress;
        lim = pageAddress + newSize;
        appendAddress = pageAddress + appendOffset;
        if (appendAddress > lim) {
            appendAddress = lim;
        }
        this.size = newSize;
    }

    protected final void handleMemoryReleased() {
        pageAddress = 0;
        lim = 0;
        appendAddress = 0;
        size = 0;
    }

    protected long reallocateMemory(long currentBaseAddress, long currentSize, long newSize) {
        if (currentBaseAddress != 0) {
            if (currentSize != newSize) {
                return Unsafe.realloc(currentBaseAddress, currentSize, newSize, memoryTag, memoryTracker);
            } else {
                return currentBaseAddress;
            }
        }
        return Unsafe.malloc(newSize, memoryTag, memoryTracker);
    }

    protected final void setPageSize(long size) {
        this.sizeMsb = Numbers.msb(Numbers.ceilPow2(size));
    }
}
