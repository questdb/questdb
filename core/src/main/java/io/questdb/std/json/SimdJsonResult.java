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

package io.questdb.std.json;

import io.questdb.cairo.Reopenable;
import io.questdb.std.MemoryTag;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

public class SimdJsonResult implements QuietCloseable, Reopenable {
    private static final int JSON_RESULT_STRUCT_NUMBER_TYPE_OFFSET = 8;
    private static final int JSON_RESULT_STRUCT_SIZE = 16;
    private static final int JSON_RESULT_STRUCT_TRUNCATED_OFFSET = 12;
    private static final int JSON_RESULT_STRUCT_TYPE_OFFSET = 4;
    private static final AtomicLong OPEN_COUNT = new AtomicLong();
    private static final AtomicLong TOTAL_OPEN_COUNT = new AtomicLong();
    private long impl;

    public SimdJsonResult() {
        this(false);
    }

    public SimdJsonResult(boolean keepClosed) {
        if (!keepClosed) {
            openImpl();
        }
    }

    @TestOnly
    public static long getOpenCount() {
        return OPEN_COUNT.get();
    }

    @TestOnly
    public static long getTotalOpenCount() {
        return TOTAL_OPEN_COUNT.get();
    }

    @Override
    public void close() {
        if (impl != 0) {
            impl = Unsafe.free(impl, JSON_RESULT_STRUCT_SIZE, MemoryTag.NATIVE_DEFAULT);
            OPEN_COUNT.decrementAndGet();
        }
    }

    // See constants in `SimdJsonError` for possible values.
    public int getError() {
        return Unsafe.getInt(impl);
    }

    // See constants in `SimdJsonNumberType` for possible values.
    public int getNumberType() {
        return Unsafe.getInt(impl + JSON_RESULT_STRUCT_NUMBER_TYPE_OFFSET);
    }

    // See constants in `SimdJsonType` for possible values.
    public int getType() {
        return Unsafe.getInt(impl + JSON_RESULT_STRUCT_TYPE_OFFSET);
    }

    /**
     * Is not an error (e.g. NO_SUCH_FIELD) and is not a null
     */
    public boolean hasValue() {
        return getError() == SimdJsonError.SUCCESS;
    }

    public boolean isNull() {
        return getType() == SimdJsonType.NULL;
    }

    public boolean isTruncated() {
        return Unsafe.getInt(impl + JSON_RESULT_STRUCT_TRUNCATED_OFFSET) != 0;
    }

    public long ptr() {
        return impl;
    }

    @Override
    public void reopen() {
        if (impl == 0) {
            openImpl();
        }
    }

    private void openImpl() {
        impl = Unsafe.calloc(JSON_RESULT_STRUCT_SIZE, MemoryTag.NATIVE_DEFAULT);
        OPEN_COUNT.incrementAndGet();
        TOTAL_OPEN_COUNT.incrementAndGet();
    }
}
