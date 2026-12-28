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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.ColumnType;
import io.questdb.std.Unsafe;

import static io.questdb.griffin.batch.window.WindowValueKernels.COUNT;
import static io.questdb.griffin.batch.window.WindowValueKernels.RING;

/**
 * lag(x, k, default), the value of the row k rows before the current one in its partition, the default where there is
 * none; with IGNORE NULLS, of the k-th row before it whose value is not NULL. Offset 0 is the current row's value, as
 * legacy returns it under either NULLS clause. The frame clause does not apply. A partition keeps its last k values, or
 * its last k values that are not NULL, in a ring.
 */
final class WindowLagKernel implements WindowKernel {
    final long offset;
    final int tag;
    private final boolean isIgnoreNulls;
    private final int shift;
    private final int width;

    WindowLagKernel(int type, long offset, boolean isIgnoreNulls) {
        this.tag = ColumnType.tagOf(type);
        this.width = WindowValues.widthOf(type);
        this.shift = ColumnType.pow2SizeOf(type);
        this.offset = offset;
        this.isIgnoreNulls = isIgnoreNulls;
    }

    @Override
    public void initialize(long state) {
        Unsafe.putLong(state + COUNT, 0);
        WindowRing.initialize(state + RING);
    }

    @Override
    public int stateSize() {
        return offset == 0 ? 0 : RING + WindowRing.SIZE;
    }

    @Override
    public int stream(Batch batch, long output) {
        if (offset == 0) {
            Unsafe.copyMemory(batch.values, output, (long) batch.count << shift);
            return batch.count;
        }
        final boolean isSingleEntry = offset == 1 && !isIgnoreNulls;
        for (int i = 0; i < batch.count; i++) {
            final long state = Unsafe.getLong(batch.states + ((long) i << 3));
            final long ring = state + RING;
            final long count = Unsafe.getLong(state + COUNT);
            final long target = output + ((long) i << shift);
            final long value = batch.values + ((long) i << shift);
            if (isSingleEntry && count > 0) {
                WindowRing.replaceSingleEntry(ring, width, count, value, target);
                Unsafe.putLong(state + COUNT, count + 1);
                continue;
            }
            if (count >= offset) {
                WindowValues.copy(width, WindowRing.addressOf(ring, width, count - offset), target);
            } else if (batch.rowValue != null) {
                batch.rowValue.write(batch.inputLo + i, target);
            } else {
                // A delayed LAST_VALUE returns NULL before its frame contains a row.
                WindowValues.putNull(tag, target);
            }
            if (!isIgnoreNulls || !WindowValues.isNull(tag, value)) {
                WindowValues.copy(width, value, WindowRing.append(ring, batch.heap, width, count));
                Unsafe.putLong(state + COUNT, count + 1);
                WindowRing.dropBefore(ring, count + 1 - offset);
            }
        }
        return batch.count;
    }
}
