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

import static io.questdb.griffin.batch.window.WindowValueKernels.RunningValue.CAPTURED_VALUE;
import static io.questdb.griffin.batch.window.WindowValueKernels.RunningValue.SEEN;

/**
 * The native-width value captured by running FIRST_VALUE, followed by legacy's one-byte captured flag.
 */
final class LiveViewKernelCheckpointFirst implements LiveViewKernelCheckpoint {
    private final int width;

    LiveViewKernelCheckpointFirst(WindowValueKernels.RunningValue kernel) {
        width = kernel.width;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long value = state + CAPTURED_VALUE;
        LiveViewKernelCheckpointWords.freezeValue(sink, value, width);
        sink.putBool(Unsafe.getLong(state + SEEN) != 0);
    }

    @Override
    public boolean isDirtyTracked() {
        return true;
    }

    @Override
    public void reset(long state) {
        Unsafe.putLong(state + SEEN, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        final long value = state + CAPTURED_VALUE;
        LiveViewKernelCheckpointWords.restoreValue(source, offset, value, width);
        Unsafe.putLong(state + SEEN, source.getBool(offset + width) ? 1 : 0);
        return offset + width + Byte.BYTES;
    }
}
