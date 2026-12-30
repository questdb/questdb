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

import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

import static io.questdb.griffin.batch.window.WindowDecimalKernels.Accumulate.COUNT;

/**
 * The signed accumulator limbs, followed by legacy's empty flag for SUM or its row count for AVG.
 */
final class LiveViewKernelCheckpointDecimal implements LiveViewKernelCheckpoint {
    private final int sumOffset;
    private final boolean sumOnly;

    LiveViewKernelCheckpointDecimal(WindowDecimalKernels.Accumulate kernel) {
        sumOffset = COUNT - kernel.sumBytes();
        sumOnly = kernel.op == WindowDecimalKernels.SUM;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        for (int limb = sumOffset; limb < COUNT; limb += Long.BYTES) {
            sink.putLong(Unsafe.getLong(state + limb));
        }
        final long count = Unsafe.getLong(state + COUNT);
        if (sumOnly) {
            sink.putBool(count == 0);
        } else {
            sink.putLong(count);
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return true;
    }

    @Override
    public void reset(long state) {
        Vect.memset(state, COUNT + Long.BYTES, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        final long high = source.getLong(offset);
        for (int limb = 0; limb < sumOffset; limb += Long.BYTES) {
            Unsafe.putLong(state + limb, high >> 63);
        }
        Unsafe.putLong(state + sumOffset, high);
        offset += Long.BYTES;
        for (int limb = sumOffset + Long.BYTES; limb < COUNT; limb += Long.BYTES) {
            Unsafe.putLong(state + limb, source.getLong(offset));
            offset += Long.BYTES;
        }
        if (sumOnly) {
            Unsafe.putLong(state + COUNT, source.getBool(offset) ? 0 : 1);
            return offset + Byte.BYTES;
        }
        Unsafe.putLong(state + COUNT, source.getLong(offset));
        return offset + Long.BYTES;
    }
}
