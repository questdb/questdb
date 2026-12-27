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

package io.questdb.std;

import one.profiler.Recording;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.BufferedReader;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/**
 * Zero-GC bridge for emitting custom {@code profiler.UserEvent} records into an attached
 * async-profiler (>= 4.1) JFR recording.
 * <p>
 * Binds on Linux at startup or when a late attach starts a recording. Finds
 * {@code libasyncProfiler.so} in {@code /proc/self/maps} and resolves
 * {@code asprof_register_jfr_event} / {@code asprof_emit_jfr_event} via
 * {@code dlopen(path, RTLD_LAZY | RTLD_NOLOAD)} + {@code dlsym}. HotSpot loads JVMTI
 * agents with {@code RTLD_LOCAL} and {@code libasyncProfiler.so} carries no {@code DT_SONAME},
 * so {@code Linker.defaultLookup()} and {@code SymbolLookup.loaderLookup()} cannot see its
 * symbols directly.
 * <p>
 * Payloads are formatted as compact space-separated {@code key=value} UTF-8 into a
 * carrier-local native buffer bounded by async-profiler's {@code ASPROF_MAX_JFR_EVENT_LENGTH}
 * (2048 bytes). When async-profiler is not loaded, {@link #isEnabled()} returns {@code false}
 * and no native calls or buffer allocations occur.
 */
public final class ProfilerEvents {
    public static final String EVENT_NAME_MMAP = "questdb.mmap";
    public static final String EVENT_NAME_MREMAP = "questdb.mremap";
    public static final String EVENT_NAME_MUNMAP = "questdb.munmap";
    public static final String EVENT_NAME_PARTITION_SPLIT = "questdb.partition.split";
    public static final String EVENT_NAME_QUERY = "questdb.query";
    public static final String EVENT_NAME_WAL_TXN = "questdb.wal.txn";
    // Matches ASPROF_MAX_JFR_EVENT_LENGTH in async-profiler (0x800).
    public static final int MAX_PAYLOAD_LEN = 2048;

    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();
    private static final String LIB_SUFFIX = "/libasyncProfiler.so";
    private static final String LIB_NAME = "libasyncProfiler.so";
    // Linux glibc/musl dlopen(3) flags.
    private static final int RTLD_LAZY = 1;
    private static final int RTLD_NOLOAD = 4;

    private static final CarrierLocal<PayloadBuffer> BUFFERS = new CarrierLocal<>(PayloadBuffer::new);

    // Older agents support user events but do not update Recording.state().
    private static final String STARTUP_LIBRARY = Os.isLinux() ? findLoadedAsyncProfiler() : null;

    private static volatile @Nullable EventListener testListener;

    private ProfilerEvents() {
    }

    public static void emitMmap(int memoryTag, long len, long offset, int flags, int osFd, long address, long durNs) {
        if (!isEnabled()) {
            return;
        }
        final PayloadBuffer buf = BUFFERS.get();
        buf.reset();
        buf.putTag("tag", memoryTag);
        buf.putLong("len", len);
        buf.putLong("off", offset);
        buf.putAscii("flags", (flags & Files.MAP_RW) != 0 ? "rw" : "ro");
        buf.putInt("fd", osFd);
        buf.putHex("addr", address);
        buf.putLong("dur_ns", durNs);
        emit(Native.EVENT_ID_MMAP, EVENT_NAME_MMAP, buf);
    }

    public static void emitMremap(int memoryTag, long oldLen, long newLen, long oldAddress, long newAddress, long durNs) {
        if (!isEnabled()) {
            return;
        }
        final PayloadBuffer buf = BUFFERS.get();
        buf.reset();
        buf.putTag("tag", memoryTag);
        buf.putLong("old_len", oldLen);
        buf.putLong("new_len", newLen);
        buf.putHex("addr", oldAddress);
        buf.putHex("new_addr", newAddress);
        buf.putLong("dur_ns", durNs);
        emit(Native.EVENT_ID_MREMAP, EVENT_NAME_MREMAP, buf);
    }

    public static void emitMunmap(int memoryTag, long len, long address, boolean isAsync, long durNs) {
        if (!isEnabled()) {
            return;
        }
        final PayloadBuffer buf = BUFFERS.get();
        buf.reset();
        buf.putTag("tag", memoryTag);
        buf.putLong("len", len);
        buf.putHex("addr", address);
        buf.putInt("async", isAsync ? 1 : 0);
        buf.putLong("dur_ns", durNs);
        emit(Native.EVENT_ID_MUNMAP, EVENT_NAME_MUNMAP, buf);
    }

    public static void emitPartitionSplit(
            @Nullable CharSequence tableName,
            long partitionTimestamp,
            long splitPartitionTimestamp,
            long oldRows,
            long newRows,
            long splitRows
    ) {
        if (!isEnabled()) {
            return;
        }
        final PayloadBuffer buf = BUFFERS.get();
        buf.reset();
        buf.put("table", tableName);
        buf.putLong("part", partitionTimestamp);
        buf.putLong("split_part", splitPartitionTimestamp);
        buf.putLong("old_rows", oldRows);
        buf.putLong("new_rows", newRows);
        buf.putLong("split_rows", splitRows);
        emit(Native.EVENT_ID_PARTITION_SPLIT, EVENT_NAME_PARTITION_SPLIT, buf);
    }

    public static void emitQuery(long id, long elapsedNs, long clientWaitNs, boolean isError) {
        if (!isEnabled()) {
            return;
        }
        final PayloadBuffer buf = BUFFERS.get();
        buf.reset();
        buf.putLong("id", id);
        buf.putLong("elapsed_ns", elapsedNs);
        buf.putLong("client_wait_ns", clientWaitNs);
        buf.putAscii("outcome", isError ? "error" : "ok");
        emit(Native.EVENT_ID_QUERY, EVENT_NAME_QUERY, buf);
    }

    public static void emitWalTxn(
            @Nullable CharSequence tableName,
            int walId,
            long seqFrom,
            long seqTo,
            long walRows,
            long physRows,
            long durNs
    ) {
        emitWalTxn(tableName, -1, walId, seqFrom, seqTo, 0, walRows, physRows, durNs);
    }

    public static void emitWalTxn(
            @Nullable CharSequence tableName,
            int tableId,
            int walId,
            long seqFrom,
            long seqTo,
            int attempt,
            long walRows,
            long physRows,
            long durNs
    ) {
        if (!isEnabled()) {
            return;
        }
        final PayloadBuffer buf = BUFFERS.get();
        buf.reset();
        buf.put("table", tableName);
        if (tableId >= 0) {
            buf.putInt("table_id", tableId);
        }
        buf.putInt("wal", walId);
        buf.putLong("seq_from", seqFrom);
        buf.putLong("seq_to", seqTo);
        if (attempt > 1) {
            buf.putInt("attempt", attempt);
        }
        buf.putLong("rows", walRows);
        buf.putLong("phys_rows", physRows);
        buf.putLong("dur_ns", durNs);
        emit(Native.EVENT_ID_WAL_TXN, EVENT_NAME_WAL_TXN, buf);
    }

    public static boolean isEnabled() {
        return testListener != null || isNativeEnabled();
    }

    public static boolean isNativeEnabled() {
        final int state = Recording.state();
        return (state == Recording.RUNNING || (state == Recording.UNAVAILABLE && STARTUP_LIBRARY != null))
                && Native.NATIVE_ENABLED;
    }

    /**
     * Registers a custom JFR user event type name with async-profiler and returns its
     * integer type ID, or {@code -1} if native profiling is not attached.
     */
    public static int registerEventType(@NotNull String name) {
        // Leave Native uninitialized so a later agent attach can resolve the symbols.
        if (Recording.state() == Recording.UNAVAILABLE && STARTUP_LIBRARY == null) {
            return -1;
        }
        final MethodHandle reg = Native.REGISTER_EVENT;
        if (reg == null) {
            return -1;
        }
        try (Arena arena = Arena.ofConfined()) {
            return (int) reg.invokeExact(arena.allocateFrom(name));
        } catch (Throwable ignored) {
            return -1;
        }
    }

    @TestOnly
    public static void setTestListener(@Nullable EventListener listener) {
        testListener = listener;
    }

    @TestOnly
    public static @Nullable String extractAsprofPath(@NotNull String mapsLine) {
        // /proc/self/maps line format:
        // addr-addr perms offset dev inode   pathname
        if (mapsLine.endsWith(" (deleted)")) {
            return null;
        }
        final int slash = mapsLine.indexOf('/');
        if (slash >= 0) {
            final String path = mapsLine.substring(slash).trim();
            if (path.endsWith(LIB_SUFFIX)) {
                return path;
            }
            return null;
        }
        // Fallback for relative pathname without leading slash
        final String trimmed = mapsLine.trim();
        if (trimmed.endsWith(LIB_NAME)) {
            final int lastSpace = trimmed.lastIndexOf(' ');
            if (lastSpace >= 0 && trimmed.substring(lastSpace + 1).equals(LIB_NAME)) {
                return LIB_NAME;
            }
        }
        return null;
    }

    private static void emit(int eventTypeId, @NotNull String eventName, @NotNull PayloadBuffer buf) {
        final MethodHandle emitHandle = Native.EMIT_EVENT;
        if (emitHandle != null && eventTypeId >= 0) {
            try {
                final MemorySegment error = (MemorySegment) emitHandle.invokeExact(eventTypeId, buf.segment, (long) buf.pos);
                if (error.equals(MemorySegment.NULL)) {
                    ProfilerSpans.onUserEvent();
                }
            } catch (Throwable ignored) {
                // Never fail database operations because of profiling emission.
            }
        }
        final EventListener listener = testListener;
        if (listener != null) {
            listener.onEvent(eventName, buf.toUtf8String());
        }
    }

    private static @Nullable String findLoadedAsyncProfiler() {
        try (BufferedReader reader = java.nio.file.Files.newBufferedReader(Path.of("/proc/self/maps"), StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.contains(LIB_NAME)) {
                    final String path = extractAsprofPath(line);
                    if (path != null) {
                        return path;
                    }
                }
            }
        } catch (IOException ignored) {
            // /proc/self/maps unavailable
        }
        return null;
    }

    static @Nullable EventListener getTestListener() {
        return testListener;
    }

    private static class Native {
        private static final @Nullable MethodHandle EMIT_EVENT;
        private static final int EVENT_ID_MMAP;
        private static final int EVENT_ID_MREMAP;
        private static final int EVENT_ID_MUNMAP;
        private static final int EVENT_ID_PARTITION_SPLIT;
        private static final int EVENT_ID_QUERY;
        private static final int EVENT_ID_WAL_TXN;
        private static final boolean NATIVE_ENABLED;
        private static final @Nullable MethodHandle REGISTER_EVENT;

        static {
            MethodHandle regHandle = null;
            MethodHandle emitHandle = null;

            if (Os.isLinux()) {
                try {
                    final String libPath = STARTUP_LIBRARY != null ? STARTUP_LIBRARY : findLoadedAsyncProfiler();
                    if (libPath != null) {
                        final Linker linker = Linker.nativeLinker();
                        final var dlopenSym = linker.defaultLookup().find("dlopen");
                        final var dlsymSym = linker.defaultLookup().find("dlsym");
                        if (dlopenSym.isPresent() && dlsymSym.isPresent()) {
                            final MethodHandle dlopen = linker.downcallHandle(
                                    dlopenSym.get(),
                                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT)
                            );
                            final MethodHandle dlsym = linker.downcallHandle(
                                    dlsymSym.get(),
                                    FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS)
                            );
                            try (Arena arena = Arena.ofConfined()) {
                                final MemorySegment handle = (MemorySegment) dlopen.invokeExact(
                                        arena.allocateFrom(libPath),
                                        RTLD_LAZY | RTLD_NOLOAD
                                );
                                if (!handle.equals(MemorySegment.NULL)) {
                                    final MemorySegment regSym = (MemorySegment) dlsym.invokeExact(
                                            handle,
                                            arena.allocateFrom("asprof_register_jfr_event")
                                    );
                                    final MemorySegment emitSym = (MemorySegment) dlsym.invokeExact(
                                            handle,
                                            arena.allocateFrom("asprof_emit_jfr_event")
                                    );
                                    if (!regSym.equals(MemorySegment.NULL) && !emitSym.equals(MemorySegment.NULL)) {
                                        // Plain downcalls (no critical option): asprof_emit_jfr_event may flush
                                        // the JFR buffer (locks + write(2)), so the JVM must be able to safepoint.
                                        regHandle = linker.downcallHandle(
                                                regSym,
                                                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS)
                                        );
                                        emitHandle = linker.downcallHandle(
                                                emitSym,
                                                FunctionDescriptor.of(
                                                        ValueLayout.ADDRESS,
                                                        ValueLayout.JAVA_INT,
                                                        ValueLayout.ADDRESS,
                                                        ValueLayout.JAVA_LONG
                                                )
                                        );
                                    }
                                }
                            }
                        }
                    }
                } catch (Throwable ignored) {
                    regHandle = null;
                    emitHandle = null;
                }
            }

            REGISTER_EVENT = regHandle;
            EMIT_EVENT = emitHandle;
            NATIVE_ENABLED = regHandle != null && emitHandle != null;

            if (NATIVE_ENABLED) {
                EVENT_ID_MMAP = registerEventType(EVENT_NAME_MMAP);
                EVENT_ID_MREMAP = registerEventType(EVENT_NAME_MREMAP);
                EVENT_ID_MUNMAP = registerEventType(EVENT_NAME_MUNMAP);
                EVENT_ID_QUERY = registerEventType(EVENT_NAME_QUERY);
                EVENT_ID_WAL_TXN = registerEventType(EVENT_NAME_WAL_TXN);
                EVENT_ID_PARTITION_SPLIT = registerEventType(EVENT_NAME_PARTITION_SPLIT);
            } else {
                EVENT_ID_MMAP = -1;
                EVENT_ID_MREMAP = -1;
                EVENT_ID_MUNMAP = -1;
                EVENT_ID_QUERY = -1;
                EVENT_ID_WAL_TXN = -1;
                EVENT_ID_PARTITION_SPLIT = -1;
            }
        }
    }

    @FunctionalInterface
    public interface EventListener {
        void onEvent(@NotNull String eventName, @NotNull String payload);
    }

    /**
     * Fixed-capacity native UTF-8 {@code k=v} encoder backed by an auto-managed
     * {@link MemorySegment} so it never allocates on the Java heap and never touches
     * {@link Unsafe} memory-tag accounting.
     */
    static final class PayloadBuffer {
        // Scratch buffer for base-10 / base-16 number formatting (max 20 digits for Long.MIN_VALUE).
        private final byte[] numScratch = new byte[24];
        final MemorySegment segment = Arena.ofAuto().allocate(MAX_PAYLOAD_LEN);
        int pos;

        void put(@NotNull String key, @Nullable CharSequence value) {
            final int mark = pos;
            if (!appendKeyPrefix(key)) {
                pos = mark;
                return;
            }
            if (value == null) {
                if (pos + 2 <= MAX_PAYLOAD_LEN) {
                    writeByte((byte) '"');
                    writeByte((byte) '"');
                } else {
                    pos = mark;
                }
                return;
            }

            final int len = value.length();
            if (needsQuoting(value, len)) {
                // Need at least opening + closing quote.
                if (pos + 2 > MAX_PAYLOAD_LEN) {
                    pos = mark;
                    return;
                }
                writeByte((byte) '"');
                // Reserve 1 byte for the closing quote so truncated payloads stay valid.
                final int limit = MAX_PAYLOAD_LEN - 1;
                for (int i = 0; i < len; i++) {
                    final char c = value.charAt(i);
                    switch (c) {
                        case '"' -> {
                            if (pos + 2 > limit) {
                                i = len;
                            } else {
                                writeByte((byte) '\\');
                                writeByte((byte) '"');
                            }
                        }
                        case '\\' -> {
                            if (pos + 2 > limit) {
                                i = len;
                            } else {
                                writeByte((byte) '\\');
                                writeByte((byte) '\\');
                            }
                        }
                        case '\n' -> {
                            if (pos + 2 > limit) {
                                i = len;
                            } else {
                                writeByte((byte) '\\');
                                writeByte((byte) 'n');
                            }
                        }
                        case '\r' -> {
                            if (pos + 2 > limit) {
                                i = len;
                            } else {
                                writeByte((byte) '\\');
                                writeByte((byte) 'r');
                            }
                        }
                        case '\t' -> {
                            if (pos + 2 > limit) {
                                i = len;
                            } else {
                                writeByte((byte) '\\');
                                writeByte((byte) 't');
                            }
                        }
                        default -> {
                            if (c < 0x20 || c == 0x7f) {
                                if (pos + 1 > limit) {
                                    i = len;
                                } else {
                                    writeByte((byte) '?');
                                }
                            } else {
                                final int nextIdx = writeUtf8Char(value, i, len, limit);
                                if (nextIdx < 0) {
                                    i = len;
                                } else {
                                    i = nextIdx;
                                }
                            }
                        }
                    }
                }
                writeByte((byte) '"');
            } else {
                final int valueStart = pos;
                for (int i = 0; i < len; i++) {
                    final int nextIdx = writeUtf8Char(value, i, len, MAX_PAYLOAD_LEN);
                    if (nextIdx < 0) {
                        break;
                    }
                    i = nextIdx;
                }
                if (pos == valueStart) {
                    pos = mark;
                }
            }
        }

        void putAscii(@NotNull String key, @NotNull String value) {
            final int mark = pos;
            if (!appendKeyPrefix(key)) {
                pos = mark;
                return;
            }
            final int len = value.length();
            if (pos + len > MAX_PAYLOAD_LEN) {
                pos = mark;
                return;
            }
            for (int i = 0; i < len; i++) {
                writeByte((byte) value.charAt(i));
            }
        }

        void putHex(@NotNull String key, long value) {
            final int mark = pos;
            if (!appendKeyPrefix(key)) {
                pos = mark;
                return;
            }
            int idx = numScratch.length;
            long v = value;
            do {
                numScratch[--idx] = (byte) HEX_DIGITS[(int) (v & 0xfL)];
                v >>>= 4;
            } while (v != 0);
            final int digits = numScratch.length - idx;
            if (pos + 2 + digits > MAX_PAYLOAD_LEN) {
                pos = mark;
                return;
            }
            writeByte((byte) '0');
            writeByte((byte) 'x');
            for (int i = idx; i < numScratch.length; i++) {
                writeByte(numScratch[i]);
            }
        }

        void putInt(@NotNull String key, int value) {
            putLong(key, value);
        }

        void putLong(@NotNull String key, long value) {
            final int mark = pos;
            if (!appendKeyPrefix(key)) {
                pos = mark;
                return;
            }
            int idx = numScratch.length;
            final boolean isNegative = value < 0;
            // Accumulate in negative space so Long.MIN_VALUE does not overflow.
            long v = isNegative ? value : -value;
            do {
                final long q = v / 10;
                final int r = (int) (q * 10 - v);
                numScratch[--idx] = (byte) ('0' + r);
                v = q;
            } while (v != 0);
            if (isNegative) {
                numScratch[--idx] = (byte) '-';
            }
            final int len = numScratch.length - idx;
            if (pos + len > MAX_PAYLOAD_LEN) {
                pos = mark;
                return;
            }
            for (int i = idx; i < numScratch.length; i++) {
                writeByte(numScratch[i]);
            }
        }

        void putTag(@NotNull String key, int memoryTag) {
            if (memoryTag >= 0 && memoryTag < MemoryTag.SIZE) {
                final String name = MemoryTag.nameOf(memoryTag);
                if (name != null) {
                    putAscii(key, name);
                    return;
                }
            }
            putInt(key, memoryTag);
        }

        void reset() {
            pos = 0;
        }

        String toUtf8String() {
            final byte[] bytes = new byte[pos];
            MemorySegment.copy(segment, ValueLayout.JAVA_BYTE, 0, bytes, 0, pos);
            return new String(bytes, StandardCharsets.UTF_8);
        }

        private static boolean needsQuoting(@NotNull CharSequence value, int len) {
            if (len == 0) {
                return true;
            }
            for (int i = 0; i < len; i++) {
                final char c = value.charAt(i);
                if (c <= ' ' || c == '"' || c == '\\' || c == '=' || c == 0x7f) {
                    return true;
                }
            }
            return false;
        }

        private boolean appendKeyPrefix(@NotNull String key) {
            final int keyLen = key.length();
            final int sep = pos > 0 ? 1 : 0;
            if (pos + sep + keyLen + 1 > MAX_PAYLOAD_LEN) {
                return false;
            }
            if (sep == 1) {
                writeByte((byte) ' ');
            }
            for (int i = 0; i < keyLen; i++) {
                writeByte((byte) key.charAt(i));
            }
            writeByte((byte) '=');
            return true;
        }

        private void writeByte(byte b) {
            segment.set(ValueLayout.JAVA_BYTE, pos++, b);
        }

        /**
         * Encodes the char (or surrogate pair) at {@code index} as UTF-8 if it fits within {@code limit}.
         * Returns the last consumed UTF-16 index, or {@code -1} if it does not fit.
         */
        private int writeUtf8Char(@NotNull CharSequence value, int index, int len, int limit) {
            final char c = value.charAt(index);
            if (c < 0x80) {
                if (pos + 1 > limit) {
                    return -1;
                }
                writeByte((byte) c);
                return index;
            }
            if (c < 0x800) {
                if (pos + 2 > limit) {
                    return -1;
                }
                writeByte((byte) (0xc0 | (c >> 6)));
                writeByte((byte) (0x80 | (c & 0x3f)));
                return index;
            }
            if (Character.isHighSurrogate(c)) {
                if (index + 1 < len) {
                    final char low = value.charAt(index + 1);
                    if (Character.isLowSurrogate(low)) {
                        if (pos + 4 > limit) {
                            return -1;
                        }
                        final int cp = Character.toCodePoint(c, low);
                        writeByte((byte) (0xf0 | (cp >> 18)));
                        writeByte((byte) (0x80 | ((cp >> 12) & 0x3f)));
                        writeByte((byte) (0x80 | ((cp >> 6) & 0x3f)));
                        writeByte((byte) (0x80 | (cp & 0x3f)));
                        return index + 1;
                    }
                }
                if (pos + 1 > limit) {
                    return -1;
                }
                writeByte((byte) '?');
                return index;
            }
            if (Character.isLowSurrogate(c)) {
                if (pos + 1 > limit) {
                    return -1;
                }
                writeByte((byte) '?');
                return index;
            }
            if (pos + 3 > limit) {
                return -1;
            }
            writeByte((byte) (0xe0 | (c >> 12)));
            writeByte((byte) (0x80 | ((c >> 6) & 0x3f)));
            writeByte((byte) (0x80 | (c & 0x3f)));
            return index;
        }
    }
}
