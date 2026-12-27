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

package io.questdb.cairo.map;

import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;

import java.util.Arrays;

/**
 * Per-worker scratch buffers for radix-scattering row indices into map shards.
 * {@link #begin(int)} allocates the backing buffers lazily on first use.
 */
public class ShardScatterBuffer implements QuietCloseable {
    public static final int BATCH_SIZE = 32_768;
    private final int numShards;
    private final DirectLongList scatteredRowIds;
    private final int shardShift;
    private byte[] rowShardIds;
    private int[] shardEnds;

    public ShardScatterBuffer(int numShards) {
        assert Numbers.isPow2(numShards) && numShards <= 256;
        this.numShards = numShards;
        this.shardShift = Long.numberOfLeadingZeros(numShards) + 1;
        this.scatteredRowIds = new DirectLongList(BATCH_SIZE, MemoryTag.NATIVE_DEFAULT, true);
    }

    public void begin(int count) {
        assert count > 0 && count <= BATCH_SIZE;
        if (shardEnds == null) {
            shardEnds = new int[numShards];
            rowShardIds = new byte[BATCH_SIZE];
        } else {
            Arrays.fill(shardEnds, 0);
        }
        scatteredRowIds.ensureCapacity(BATCH_SIZE);
    }

    @Override
    public void close() {
        Misc.free(scatteredRowIds);
    }

    /**
     * Computes exclusive shard end offsets in-place in {@link #getShardEnds()} and scatters
     * frame-relative row indices into {@link #getScatteredRowIdsAddress()} in ascending order.
     * After return, shard {@code s} spans {@code [s == 0 ? 0 : shardEnds[s - 1], shardEnds[s])}.
     */
    public void finish(long batchStart, int count, long rowIdsAddr) {
        final int[] ends = shardEnds;
        final byte[] shardIds = rowShardIds;
        final long dstAddr = scatteredRowIds.getAddress();

        int acc = 0;
        for (int s = 0; s < numShards; s++) {
            final int c = ends[s];
            ends[s] = acc;
            acc += c;
        }
        assert acc == count;

        if (rowIdsAddr == 0) {
            for (int i = 0; i < count; i++) {
                final int pos = ends[shardIds[i] & 0xFF]++;
                Unsafe.putLong(dstAddr + ((long) pos << 3), batchStart + i);
            }
        } else {
            for (int i = 0; i < count; i++) {
                final int pos = ends[shardIds[i] & 0xFF]++;
                Unsafe.putLong(dstAddr + ((long) pos << 3), Unsafe.getLong(rowIdsAddr + ((batchStart + i) << 3)));
            }
        }
    }

    public int getNumShards() {
        return numShards;
    }

    public byte[] getRowShardIds() {
        return rowShardIds;
    }

    public long getScatteredRowIdsAddress() {
        return scatteredRowIds.getAddress();
    }

    public int[] getShardEnds() {
        return shardEnds;
    }

    public int getShardShift() {
        return shardShift;
    }
}
