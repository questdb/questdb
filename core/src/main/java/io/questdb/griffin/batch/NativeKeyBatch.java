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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.batch.kernel.NativeKeySet;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The join keys of a batch's rows as a key batch of the key-set kernel, see {@link NativeKeySet}. A batch whose key is
 * a single column it holds as fixed-width values of the key's own type passes the column in place, see
 * {@link KeyBatchDescriptor#ofColumn}. Any other batch's keys are encoded as the key table of a hash build encodes
 * them, see {@link HashKeyTable}, by the record sink of its side into buffers of its own, so both kinds of key table
 * compare the same bytes. One thread at a time encodes; the key batch it returns stays valid until the next encoding.
 */
final class NativeKeyBatch implements QuietCloseable {
    private static final long KEYS_PAGE_SIZE = 64 * 1024;
    private final KeyBatchDescriptor descriptor = new KeyBatchDescriptor();
    // the column of a batch whose values are the key bytes, or -1
    private final int directColumn;
    private final MemoryCARWImpl keys = new MemoryCARWImpl(KEYS_PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_JOIN_MAP);
    private final OrderedMap layout;
    private final DirectIntList offsets = new DirectIntList(0, MemoryTag.NATIVE_JOIN_MAP, true);
    private final BatchRecord record = new BatchRecord();
    private final RecordSink sink;
    private final OrderedMap.ProbeView stager = new OrderedMap.ProbeView();
    // the bytes of a key, 0 for keys of variable width
    private final int width;

    /**
     * Encodes keys {@code width} bytes wide, or 0 for keys of variable width, as {@code sink} copies them into the key
     * layout of {@code layout}; {@code directColumn}: the column whose values are the key bytes, or -1.
     */
    NativeKeyBatch(OrderedMap layout, int width, RecordSink sink, int directColumn) {
        assert directColumn < 0 || width > 0;
        this.layout = layout;
        this.width = width;
        this.sink = sink;
        this.directColumn = directColumn;
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(descriptor);
        Misc.free(record);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Describes the keys of the rows of {@code input}, at least one, and returns the address of the key batch.
     */
    long encode(BatchView input) {
        final int count = input.getRowCount();
        assert count > 0;
        if (directColumn >= 0 && descriptor.ofColumn(input.getColumn(directColumn), count, width)) {
            return descriptor.getAddress();
        }
        record.of(input);
        keys.jumpTo(0);
        if (width > 0) {
            final long base = keys.appendAddressFor((long) count * width);
            for (int i = 0; i < count; i++) {
                record.setRow(i);
                sink.copy(record, stager.withKey());
                assert stager.getStagedKeySize() == width;
                stager.copyStagedKey(base + (long) i * width);
            }
            descriptor.ofRows(base, 0, count, width);
            return descriptor.getAddress();
        }
        offsets.clear();
        offsets.setCapacity(count + 1);
        offsets.add(0);
        long offset = 0;
        for (int i = 0; i < count; i++) {
            record.setRow(i);
            sink.copy(record, stager.withKey());
            final long size = stager.getStagedKeySize();
            stager.copyStagedKey(keys.appendAddressFor(size));
            offset += size;
            if (offset > Integer.MAX_VALUE) {
                throw CairoException.nonCritical().put("join keys of a batch exceed 2 GiB [rows=").put(count).put(']');
            }
            offsets.add((int) offset);
        }
        descriptor.ofRows(keys.addressOf(0), offsets.getAddress(), count, 0);
        return descriptor.getAddress();
    }

    void open(@Nullable MemoryTracker tracker) {
        keys.setMemoryTracker(tracker);
        offsets.setMemoryTracker(tracker);
        stager.setMemoryTracker(tracker);
        stager.ofLayout(layout);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, keys);
        failure = Misc.freeBestEffort(failure, offsets);
        return Misc.freeBestEffort(failure, stager);
    }
}
