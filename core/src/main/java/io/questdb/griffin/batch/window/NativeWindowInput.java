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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a batch that a call of {@link NativeWindow} takes, see {@link NativeWindow#INPUT_SIZE}.
 */
final class NativeWindowInput implements QuietCloseable {
    private final KeptBlock description;

    /**
     * {@code memory}: that of the description, which stays for the next execution then, or null.
     */
    NativeWindowInput(@Nullable ExecutionMemory memory) {
        this.description = new KeptBlock(memory);
    }

    @Override
    public void close() {
        description.close();
    }

    /**
     * Describes {@code rowCount} rows of {@code rows} from {@code rowLo} on, whose columns {@code batch} describes and
     * whose tokens count up from {@code firstToken}. The description stays until the next call.
     */
    long describe(NativeBatch batch, BatchView rows, int rowLo, int rowCount, long firstToken) {
        return describe(batch, rows, rowLo, rowCount, firstToken, 0);
    }

    /**
     * Like {@link #describe(NativeBatch, BatchView, int, int, long)}, with an optional array of per-column Rust output
     * owner handles ({@code owners}, or 0 when none are shareable).
     */
    long describe(NativeBatch batch, BatchView rows, int rowLo, int rowCount, long firstToken, long owners) {
        final long address = description.get(NativeWindow.INPUT_SIZE, batch.getMemoryTracker());
        Unsafe.putLong(address + NativeWindow.INPUT_COLUMNS_OFFSET, batch.describe(rows, rowLo));
        Unsafe.putLong(address + NativeWindow.INPUT_COLUMN_COUNT_OFFSET, batch.getColumnCount());
        Unsafe.putLong(address + NativeWindow.INPUT_ROWS_OFFSET, rowCount);
        Unsafe.putLong(address + NativeWindow.INPUT_FIRST_TOKEN_OFFSET, firstToken);
        Unsafe.putLong(address + NativeWindow.INPUT_LASTING_OFFSET, batch.getLasting());
        Unsafe.putLong(address + NativeWindow.INPUT_OWNERS_OFFSET, owners);
        return address;
    }

    /**
     * Ends the execution.
     */
    void release() {
        description.release();
    }
}
