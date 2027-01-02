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
 * Running NTH_VALUE persists a value of at least one signed word, then its row count capped at the requested ordinal.
 */
final class LiveViewKernelCheckpointNth implements LiveViewKernelCheckpoint {
    private final WindowValueKernels.RunningValue kernel;

    LiveViewKernelCheckpointNth(WindowValueKernels.RunningValue kernel) {
        this.kernel = kernel;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        LiveViewKernelCheckpointWords.freezeSignedValue(sink, state + CAPTURED_VALUE, kernel.width);
        sink.putLong(Unsafe.getLong(state + SEEN));
    }

    @Override
    public boolean isDirtyTracked() {
        return true;
    }

    @Override
    public void reset(long state) {
        kernel.initialize(state);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        offset = LiveViewKernelCheckpointWords.restoreSignedValue(source, offset, state + CAPTURED_VALUE, kernel.width);
        Unsafe.putLong(state + SEEN, source.getLong(offset));
        return offset + Long.BYTES;
    }
}
