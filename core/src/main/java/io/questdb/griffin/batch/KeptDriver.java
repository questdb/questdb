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

import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTag;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The state that one driver or reader of an operator has in the kernels. That of the first driver, which runs a query of
 * few rows alone, stays for the next execution where the {@link ExecutionMemory} has room for it: such a query would spend
 * more time on the making of one than on its rows.
 */
public abstract class KeptDriver implements ExecutionMemory.Kept, QuietCloseable {
    // that of the state, or null where the tracker of the execution pays for it alone
    private final @Nullable ExecutionMemory memory;
    private final int memoryTag;
    private long address;
    private boolean isBusy;
    // whether nothing used the state since the last renew()
    private boolean isRenewed;

    /**
     * {@code memory}: that of the driver when its state may stay, see {@link ExecutionScope#getDriverMemory}, or null, as
     * for a state that differs from execution to execution.
     */
    public KeptDriver(@Nullable ExecutionMemory memory) {
        this(memory, MemoryTag.NATIVE_JOIN_MAP);
    }

    public KeptDriver(@Nullable ExecutionMemory memory, int memoryTag) {
        this.memory = memory;
        this.memoryTag = memoryTag;
    }

    @Override
    public void close() {
        destroy();
    }

    @Override
    public void destroy() {
        if (address != 0) {
            destroy(address);
            address = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    @Override
    public int getMemoryTag() {
        return memoryTag;
    }

    @Override
    public void renew() {
        final long excess = memory.getExcessBytes();
        if (!isRenewed || excess > 0) {
            renew(address, excess);
            isRenewed = true;
        }
    }

    public abstract long create(long allocator);

    public abstract void destroy(long address);

    /**
     * The address of the native state, or 0 while none is open.
     */
    public long getAddress() {
        return address;
    }

    /**
     * Whether the driver is currently inside a native call.
     */
    public boolean isBusy() {
        return isBusy;
    }

    /**
     * Returns the state of the driver for the execution of {@code context}.
     */
    public long open(SqlExecutionContext context) {
        if (address == 0) {
            address = create(ExecutionMemory.allocator(memory, getMemoryTag(), context.getMemoryTracker()));
            if (memory != null) {
                memory.add(this);
            }
        }
        isRenewed = false;
        return address;
    }

    /**
     * Ends the execution. A state that it leaves half way does not stay.
     */
    public void release() {
        if (memory == null || isBusy) {
            destroy();
        }
        isBusy = false;
    }

    /**
     * Makes the state as it was when it was new. It frees at least {@code excess} bytes of its memory, or all that it can.
     */
    public abstract void renew(long address, long excess);

    /**
     * {@code isBusy}: whether the driver is about to begin a batch or a task, or is through with it.
     */
    public void setBusy(boolean isBusy) {
        this.isBusy = isBusy;
        if (isBusy) {
            isRenewed = false;
        }
    }
}
