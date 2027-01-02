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

package io.questdb.griffin.batch.kernel;

import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;

import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Aggregate function code lookup for qdbr, {@code kernel/agg}.
 */
public final class NativeAggregates {
    private static final MethodHandle FUNCTION = NativeCalls.bindGetter("qdb_aggregate_function", JAVA_LONG, JAVA_LONG);

    private NativeAggregates() {
    }

    /**
     * The code of the aggregate family {@code name}.
     */
    public static int function(String name) {
        final long address = Unsafe.malloc(name.length(), MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0, n = name.length(); i < n; i++) {
                Unsafe.putByte(address + i, (byte) name.charAt(i));
            }
            final int function = (int) NativeCalls.check((long) FUNCTION.invokeExact(address, (long) name.length()));
            assert function >= 0 : name;
            return function;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        } finally {
            Unsafe.free(address, name.length(), MemoryTag.NATIVE_DEFAULT);
        }
    }
}
