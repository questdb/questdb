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

package io.questdb.cairo.idx;

import io.questdb.cairo.CairoException;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * FFM downcall bindings to the Rust SIMD Elias-Fano decoder in {@code libquestdbr}
 * ({@code qdbr/src/kernel/key_rows/elias_fano.rs}).
 * <p>
 * Decoding calls do not pass {@code Linker.Option.critical(false)}, so JVM safepoints are
 * respected during large posting list decodes.
 */
public final class NativeEliasFano {
    private static final MethodHandle DECODE_ALL;
    private static final MethodHandle DECODE_CHUNK;
    private static final long FAILED = Long.MIN_VALUE;
    private static final MethodHandle FAILURE;
    private static final int FAILURE_BACKTRACE_OFFSET = 16;
    private static final int FAILURE_BACKTRACE_SIZE_OFFSET = 24;
    private static final int FAILURE_IS_OUT_OF_MEMORY_OFFSET = 32;
    private static final int FAILURE_IS_QUERY_ERROR_OFFSET = 48;
    private static final int FAILURE_MESSAGE_OFFSET = 0;
    private static final int FAILURE_MESSAGE_SIZE_OFFSET = 8;
    private static final int FAILURE_POSITION_OFFSET = 40;

    private NativeEliasFano() {
    }

    /**
     * Decodes a complete Elias-Fano blob at {@code srcAddr} into {@code destAddr} (bounded by
     * {@code maxValues}) in a single L1-tiled SIMD pass.
     *
     * @param srcAddr   native address of the 17-byte EF header followed by low and high regions
     * @param destAddr  native destination buffer with room for at least the encoded count of longs
     * @param maxValues upper bound on the encoded value count
     * @return number of decoded values written to {@code destAddr}
     */
    public static int decodeAll(long srcAddr, long destAddr, int maxValues) {
        try {
            return (int) check((long) DECODE_ALL.invokeExact(srcAddr, (long) maxValues, destAddr));
        } catch (Throwable th) {
            throw rethrow(th);
        }
    }

    /**
     * Decodes up to {@code maxWords} high-bit words of an Elias-Fano posting list starting at
     * {@code startWordIdx} into {@code destAddr} (bounded by {@code capacity}).
     * <p>
     * Stops before any non-zero high word whose remaining set-bit count exceeds
     * {@code capacity - written}. Returns a packed {@code long}: use
     * {@link #unpackNextWordIdx(long)} and {@link #unpackDecodedCount(long)} to extract
     * {@code (nextWordIdx, decodedCount)}.
     */
    public static long decodeChunk(
            long lowAddr,
            long lowBytes,
            long highAddr,
            int numHighWords,
            int totalCount,
            int bitsL,
            int startWordIdx,
            int startOutputIdx,
            int maxWords,
            long destAddr,
            int capacity
    ) {
        try {
            return check((long) DECODE_CHUNK.invokeExact(
                    lowAddr,
                    lowBytes,
                    highAddr,
                    (long) numHighWords,
                    (long) totalCount,
                    (long) bitsL,
                    (long) startWordIdx,
                    (long) startOutputIdx,
                    (long) maxWords,
                    destAddr,
                    (long) capacity
            ));
        } catch (Throwable th) {
            throw rethrow(th);
        }
    }

    /**
     * Extracts {@code decodedCount} from the packed result of {@link #decodeChunk}.
     */
    public static int unpackDecodedCount(long packed) {
        return (int) packed;
    }

    /**
     * Extracts {@code nextWordIdx} from the packed result of {@link #decodeChunk}.
     */
    public static int unpackNextWordIdx(long packed) {
        return (int) (packed >>> 32);
    }

    private static MethodHandle bind(String symbol, MemoryLayout... arguments) {
        return downcall(symbol, JAVA_LONG, arguments);
    }

    private static MethodHandle bindGetter(String symbol, MemoryLayout... arguments) {
        return downcall(symbol, ValueLayout.JAVA_LONG, arguments, Linker.Option.critical(false));
    }

    private static long check(long result) {
        if (result == FAILED) {
            throw failure();
        }
        return result;
    }

    private static MethodHandle downcall(
            String symbol,
            MemoryLayout result,
            MemoryLayout[] arguments,
            Linker.Option... options
    ) {
        return Linker.nativeLinker().downcallHandle(
                SymbolLookup.loaderLookup().find(symbol).orElseThrow(
                        () -> new ExceptionInInitializerError("symbol " + symbol + " not found in libquestdbr")),
                FunctionDescriptor.of(result, arguments),
                options
        );
    }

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

    private static RuntimeException rethrow(Throwable th) {
        if (th instanceof RuntimeException e) {
            throw e;
        }
        if (th instanceof Error e) {
            throw e;
        }
        throw new AssertionError(th);
    }

    static {
        Os.init();
        FAILURE = bindGetter("qdb_kernel_failure");
        DECODE_ALL = bind("qdb_ef_decode_all", JAVA_LONG, JAVA_LONG, JAVA_LONG);
        DECODE_CHUNK = bind(
                "qdb_ef_decode_chunk",
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG,
                JAVA_LONG
        );
    }
}
