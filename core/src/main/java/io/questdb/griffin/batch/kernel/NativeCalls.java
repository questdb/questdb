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

import io.questdb.cairo.CairoException;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

/**
 * Binds the entry points of the Rust kernels, the functions {@code qdb_*} of libquestdbr, through {@code java.lang.foreign};
 * {@code kernel/boundary.rs} is the other side. A function takes numbers and addresses, and one that can fail returns a
 * long, see {@link #check}.
 * <p>
 * Calls go one way: no kernel calls Java. Java passes what a kernel needs of it before the call, and acts on what the call
 * returns.
 */
final class NativeCalls {
    private static final int FAILURE_BACKTRACE_OFFSET = 16;
    private static final int FAILURE_BACKTRACE_SIZE_OFFSET = 24;
    private static final int FAILURE_IS_OUT_OF_MEMORY_OFFSET = 32;
    private static final int FAILURE_IS_QUERY_ERROR_OFFSET = 48;
    private static final int FAILURE_MESSAGE_OFFSET = 0;
    private static final int FAILURE_MESSAGE_SIZE_OFFSET = 8;
    private static final int FAILURE_POSITION_OFFSET = 40;
    // what a call that failed returns, which is the result of no other
    private static final long FAILED = Long.MIN_VALUE;
    private static final MethodHandle FAILURE;

    private NativeCalls() {
    }

    /**
     * Binds {@code symbol}, a function that works on a batch or on memory. The VM reaches a safepoint without waiting for
     * the call.
     */
    static MethodHandle bind(String symbol, @Nullable MemoryLayout result, MemoryLayout... arguments) {
        return downcall(symbol, result, arguments);
    }

    /**
     * Binds {@code symbol}, a function that only reads a few fields: the call costs less, and the VM waits for it at a
     * safepoint.
     */
    static MethodHandle bindGetter(String symbol, MemoryLayout... arguments) {
        return downcall(symbol, ValueLayout.JAVA_LONG, arguments, Linker.Option.critical(false));
    }

    /**
     * Returns {@code result}, or throws the error of the call that returned it.
     */
    static long check(long result) {
        if (result == FAILED) {
            throw failure();
        }
        return result;
    }

    /**
     * Throws {@code th}, which a call through a {@link MethodHandle} threw. The handles of this class throw unchecked
     * exceptions alone.
     */
    static RuntimeException rethrow(Throwable th) {
        if (th instanceof RuntimeException e) {
            throw e;
        }
        if (th instanceof Error e) {
            throw e;
        }
        throw new AssertionError(th);
    }

    private static MethodHandle downcall(String symbol, @Nullable MemoryLayout result, MemoryLayout[] arguments, Linker.Option... options) {
        return Linker.nativeLinker().downcallHandle(
                SymbolLookup.loaderLookup().find(symbol).orElseThrow(
                        () -> new ExceptionInInitializerError("symbol " + symbol + " not found in libquestdbr")),
                result != null ? FunctionDescriptor.of(result, arguments) : FunctionDescriptor.ofVoid(arguments),
                options
        );
    }

    // the error of the last call of this thread that failed
    private static CairoException failure() {
        final long address;
        try {
            address = (long) FAILURE.invokeExact();
        } catch (Throwable th) {
            throw rethrow(th);
        }
        final StringSink message = new StringSink();
        putText(address + FAILURE_MESSAGE_OFFSET, address + FAILURE_MESSAGE_SIZE_OFFSET, message);
        final StringSink backtrace = new StringSink();
        final boolean isQueryError = Unsafe.getLong(address + FAILURE_IS_QUERY_ERROR_OFFSET) != 0;
        final boolean isOutOfMemory = Unsafe.getLong(address + FAILURE_IS_OUT_OF_MEMORY_OFFSET) != 0;
        if (!isQueryError) {
            // the data of the query is not at fault, so where the engine failed matters
            putText(address + FAILURE_BACKTRACE_OFFSET, address + FAILURE_BACKTRACE_SIZE_OFFSET, backtrace);
        }
        return CairoException.paramInstance(
                isQueryError || isOutOfMemory ? CairoException.NON_CRITICAL : CairoException.KERNEL_DEFECT,
                isOutOfMemory,
                message,
                backtrace.length() > 0 ? backtrace : null
        ).position((int) Unsafe.getLong(address + FAILURE_POSITION_OFFSET));
    }

    private static void putText(long address, long size, StringSink sink) {
        final long lo = Unsafe.getLong(address);
        Utf8s.utf8ToUtf16(lo, lo + Unsafe.getLong(size), sink);
    }

    static {
        Os.init();
        FAILURE = bindGetter("qdb_kernel_failure");
    }
}
