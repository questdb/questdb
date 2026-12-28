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
import org.jetbrains.annotations.TestOnly;

import java.lang.invoke.MethodHandle;
import java.nio.charset.StandardCharsets;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Test-only bindings to {@code kernel/boundary.rs} hooks that exercise FFM failure
 * classification and {@code catch_unwind} panic isolation from Java tests.
 */
@TestOnly
public final class NativeKernelTestHooks {
    public static final int FAIL_INVALID = 1;
    public static final int FAIL_OOM = 2;
    public static final int FAIL_PANIC = 3;
    public static final int FAIL_QUERY = 0;
    private static final MethodHandle ARM_PANIC = NativeCalls.bind(
            "qdb_kernel_test_arm_panic",
            JAVA_LONG,
            JAVA_LONG,
            JAVA_LONG,
            JAVA_LONG
    );
    private static final MethodHandle FAIL = NativeCalls.bind(
            "qdb_kernel_test_fail",
            JAVA_LONG,
            JAVA_INT,
            JAVA_INT
    );
    private static final MethodHandle PANIC_TRIGGERED = NativeCalls.bindGetter(
            "qdb_kernel_test_panic_triggered"
    );

    private NativeKernelTestHooks() {
    }

    /**
     * Arms a one-shot Rust panic when a kernel entry point or test hook matches {@code point}
     * after skipping {@code skip} hits.
     */
    @TestOnly
    public static void armPanic(String point, long skip) {
        final byte[] bytes = point.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0) {
            disarmPanic();
            return;
        }
        final long addr = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < bytes.length; i++) {
                Unsafe.putByte(addr + i, bytes[i]);
            }
            NativeCalls.check((long) ARM_PANIC.invokeExact(addr, (long) bytes.length, skip));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        } finally {
            Unsafe.free(addr, bytes.length, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Disarms any armed one-shot Rust panic and resets {@link #isPanicTriggered()}.
     */
    @TestOnly
    public static void disarmPanic() {
        try {
            NativeCalls.check((long) ARM_PANIC.invokeExact(0L, 0L, 0L));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Invokes {@code qdb_kernel_test_fail} with {@code kind} ({@code FAIL_*}) and query {@code position}.
     */
    @TestOnly
    public static void fail(int kind, int position) {
        try {
            NativeCalls.check((long) FAIL.invokeExact(kind, position));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Returns whether the most recently armed Rust panic fired.
     */
    @TestOnly
    public static boolean isPanicTriggered() {
        try {
            return (long) PANIC_TRIGGERED.invokeExact() != 0L;
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }
}
