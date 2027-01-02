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

package io.questdb.std.str;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.std.FiberLocal;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.SecurePath;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.bytes.Bytes;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Builder class that allows JNI layer access CharSequence without copying memory. It is typically used
 * to create file system paths for files and directories and passing them to {@link Files} static methods, those
 * that accept @link {@link LPSZ} as input.
 * <p>
 * Instances of this class can be re-cycled for creating many different paths and
 * must be closed when no longer required.
 */
public class Path implements Utf8Sink, DirectUtf8Sequence, Closeable {
    private static final byte NULL = (byte) 0;
    private static final int OVERHEAD = 4;
    private static final boolean PARANOIA_MODE = false;
    // Tracks every live carrier-local Path with its birth thread + stack, dumped only when a
    // NATIVE_PATH_THREAD_LOCAL leak check fails (see dumpLiveThreadLocalAttributions). Unlike
    // THREAD_LOCAL_PATH_PARANOIA_MODE this produces no output during a healthy run, so test JVMs
    // can keep it on; the registry add/remove per carrier-local birth/close is the only cost.
    private static final boolean TL_ATTRIBUTION = Boolean.getBoolean("questdb.path.tl.attribution");
    private static final AtomicInteger carrierLocalInstanceCounter = new AtomicInteger();
    // Maps each live carrier-local Path to its birth ordinal (the instance counter value at
    // creation) so a dump can flag births that happened after a caller-supplied baseline.
    private static final java.util.concurrent.ConcurrentHashMap<Path, Integer> liveTlPaths = TL_ATTRIBUTION
            ? new java.util.concurrent.ConcurrentHashMap<>()
            : null;
    public static final FiberLocal<Path> PATH = new FiberLocal<>(Path::newTLPath);
    public static final FiberLocal<Path> PATH2 = new FiberLocal<>(Path::newTLPath);
    public static final Closeable THREAD_LOCAL_CLEANER = Path::clearThreadLocals;
    private static final FiberLocal<StringSink> tlSink = new FiberLocal<>(StringSink::new);
    private final AsciiCharSequence asciiCharSequence = new AsciiCharSequence();
    private final Exception creationStackTrace;
    private final int initialCapacity;
    private final LPSZ lpsz = new PathLPSZ();
    private final int memoryTag;
    private boolean ascii;
    private int capacity;
    private long headPtr;
    private int[] ryuE10;
    private long tailPtr;

    public Path() {
        this(255);
    }

    public Path(int capacity) {
        this(capacity, MemoryTag.NATIVE_PATH);
    }

    public Path(int capacity, int memoryTag) {
        this(capacity, memoryTag, null);
    }

    public Path(int capacity, int memoryTag, Exception stackTrace) {
        assert capacity > 0;
        this.capacity = capacity;
        this.initialCapacity = capacity;
        this.memoryTag = memoryTag;
        headPtr = tailPtr = Unsafe.malloc(capacity + 1, memoryTag);
        if (PARANOIA_MODE) {
            randomSeed();
        }
        ascii = true;
        creationStackTrace = stackTrace;
    }

    public static void clearThreadLocals() {
        // It could be PATH.get.close(); but this would generated JDK failures on MacOS (SIGABRT)
        // when running tests. Despite all the effort to find the exact cause, it was not possible
        // and this is the best solution so far. This approach will remove the thread local
        // on close and the next time a new object is created.
        PATH.removeAndFree();
        PATH2.removeAndFree();
        SecurePath.clearThreadLocals();
    }

    /**
     * Renders the birth thread and creation stack of every still-open thread-local Path.
     * Test infrastructure appends this to a NATIVE_PATH_THREAD_LOCAL leak-check failure:
     * entries whose thread is absent from the live-thread list are the leakers (the thread
     * died without running a Path cleaner), and entries born after {@code baselineBirthCount}
     * (see {@link #getThreadLocalBirthCount()}, snapshotted when the leak check baselined) are
     * flagged IN-WINDOW -- one of those accounts for the measured delta. Empty unless
     * -Dquestdb.path.tl.attribution=true.
     */
    public static String dumpLiveThreadLocalAttributions(long baselineBirthCount) {
        if (!TL_ATTRIBUTION) {
            return "thread-local Path attribution off; enable with -Dquestdb.path.tl.attribution=true";
        }
        StringBuilder sb = new StringBuilder();
        for (java.util.Map.Entry<Path, Integer> e : liveTlPaths.entrySet()) {
            Exception birth = e.getKey().creationStackTrace;
            if (birth == null) {
                continue;
            }
            sb.append('\n').append(birth.getMessage());
            if (e.getValue() > baselineBirthCount) {
                sb.append(" [IN-WINDOW]");
            }
            StackTraceElement[] stack = birth.getStackTrace();
            for (int i = 0, n = Math.min(stack.length, 14); i < n; i++) {
                sb.append("\n    at ").append(stack[i]);
            }
        }
        return sb.length() == 0 ? " none" : sb.toString();
    }

    /**
     * Monotonic count of thread-local Path births; only advances when attribution or paranoia
     * mode is on. Leak checks snapshot it at baseline and pass it to
     * {@link #dumpLiveThreadLocalAttributions(long)} so in-window births stand out.
     */
    public static long getThreadLocalBirthCount() {
        return carrierLocalInstanceCounter.get();
    }

    public static Path getThreadLocal(CharSequence root) {
        return PATH.get().of(root);
    }

    public static Path getThreadLocal(Utf8Sequence root) {
        return PATH.get().of(root);
    }

    /**
     * Creates path from another instance of Path. The assumption is that
     * the source path is already UTF8 encoded and does not require re-encoding.
     *
     * @param root path
     * @return copy of root path
     */
    public static Path getThreadLocal(Path root) {
        return PATH.get().of(root);
    }

    public static Path getThreadLocal2(Path root) {
        return PATH2.get().of(root);
    }

    public static Path getThreadLocal2(CharSequence root) {
        return PATH2.get().of(root);
    }

    public LPSZ $() {
        if (tailPtr == headPtr || Unsafe.getByte(tailPtr) != NULL) {
            Unsafe.putByte(tailPtr, NULL);
        }
        return this.lpsz;
    }

    public void $at(int index) {
        Unsafe.putByte(headPtr + index, NULL);
    }

    public @NotNull CharSequence asAsciiCharSequence() {
        return asciiCharSequence.of(this);
    }

    public int capacity() {
        return capacity;
    }

    @Override
    public void close() {
        if (headPtr != 0L) {
            if (ParanoiaState.THREAD_LOCAL_PATH_PARANOIA_MODE && creationStackTrace != null) {
                synchronized (System.err) {
                    System.err.print("Closing ");
                    creationStackTrace.printStackTrace(System.err);
                }
            }
            if (TL_ATTRIBUTION && creationStackTrace != null) {
                liveTlPaths.remove(this);
            }
            Unsafe.free(headPtr, capacity + 1, memoryTag);
            headPtr = tailPtr = 0L;
        }
    }

    public Path concat(CharSequence str) {
        return concat(str, 0, str.length());
    }

    public Path concat(Utf8Sequence str) {
        ensureSeparator();
        return put(str);
    }

    public Path concat(TableToken token) {
        return concat(token.getDirName());
    }

    public Path concat(long pUtf8NameZ) {
        ascii = false;
        ensureSeparator();
        long p = pUtf8NameZ;
        while (true) {
            byte b = Unsafe.getByte(p++);
            if (b == NULL) {
                break;
            }

            int requiredCapacity = size();
            if (requiredCapacity + OVERHEAD >= capacity) {
                extend(requiredCapacity * 2 + OVERHEAD);
            }
            Unsafe.putByte(tailPtr++, (byte) (b == '/' && Os.isWindows() ? '\\' : b));
        }
        return this;
    }

    public Path concat(CharSequence str, int from, int to) {
        ensureSeparator();
        return put(str, from, to);
    }

    public void extend(int newCapacity) {
        assert newCapacity > capacity;
        int size = size();
        headPtr = Unsafe.realloc(headPtr, capacity + 1, newCapacity + 1, memoryTag);
        tailPtr = headPtr + size;
        capacity = newCapacity;
    }

    public void flush() {
        $();
    }

    @Override
    public boolean isAscii() {
        return ascii;
    }

    public Path of(CharSequence str) {
        ascii = true;
        checkClosed();
        tailPtr = headPtr;
        return concat(str);
    }

    public Path of(Utf8Sequence str) {
        ascii = str.isAscii();
        checkClosed();
        if (str == this) {
            tailPtr = headPtr + str.size();
            return this;
        } else {
            tailPtr = headPtr;
            return concat(str);
        }
    }

    public Path of(Path other) {
        ascii = other.isAscii();
        return of((Utf8Sequence) other);
    }

    public Path of(LPSZ other, boolean isAscii) {
        this.ascii = isAscii;
        // This is different from of(CharSequence str) because
        // another Path is already UTF8 encoded and cannot be treated as CharSequence.
        // Copy binary array representation instead of trying to UTF8 encode it
        int len = other.size();
        if (headPtr == 0L) {
            headPtr = Unsafe.malloc(len + 1, memoryTag);
            capacity = len;
        } else if (capacity < len) {
            extend(len);
        }

        if (len > 0) {
            Unsafe.copyMemory(other.ptr(), headPtr, len);
        }
        tailPtr = headPtr + len;
        return this;
    }

    public Path of(CharSequence str, int from, int to) {
        ascii = true;
        checkClosed();
        tailPtr = headPtr;
        return concat(str, from, to);
    }

    public Path parent() {
        if (tailPtr > headPtr) {
            long p = tailPtr - 1;
            byte last = Unsafe.getByte(p);
            if (last == Files.SEPARATOR || last == NULL) {
                if (p < headPtr + 2) {
                    return this;
                }
                p--;
            }
            while (p > headPtr && Unsafe.getByte(p) != Files.SEPARATOR) {
                p--;
            }
            tailPtr = p;
        }
        return this;
    }

    public Path prefix(@Nullable Utf8Sequence prefix, int prefixLen) {
        if (prefix != null) {
            if (prefixLen > 0) {
                ascii &= prefix.isAscii();
                int thisSize = size();
                checkExtend(thisSize + prefixLen);
                Vect.memmove(headPtr + prefixLen, headPtr, thisSize);
                Vect.memcpy(headPtr, prefix.ptr(), prefixLen);
                tailPtr += prefixLen;
            }
        }
        return this;
    }

    @Override
    public long ptr() {
        return headPtr;
    }

    public void put(int index, byte b) {
        ascii = false;
        Unsafe.putByte(headPtr + index, b);
    }

    @Override
    public Path put(@Nullable Utf8Sequence us) {
        if (us != null) {
            ascii &= us.isAscii();
            int size = us.size();
            checkExtend(size + 1);
            Utf8s.strCpy(us, size, tailPtr);
            tailPtr += size;
        }
        return this;
    }

    @Override
    public Path put(byte b) {
        ascii = false;
        return putByte0(b);
    }

    @Override
    public Path put(int value) {
        Utf8Sink.super.put(value);
        return this;
    }

    @Override
    public Path put(long value) {
        Utf8Sink.super.put(value);
        return this;
    }

    @Override
    public Path put(@NotNull CharSequence cs, int lo, int hi) {
        checkExtend(hi - lo + 1);
        Utf8Sink.super.put(cs, lo, hi);
        return this;
    }

    @Override
    public Path put(@Nullable CharSequence cs) {
        Utf8Sink.super.put(cs);
        return this;
    }

    @Override
    public Path put(char c) {
        Utf8Sink.super.put(c);
        return this;
    }

    @Override
    public Path putAscii(char @NotNull [] chars, int start, int len) {
        checkExtend(len + 1);
        Utf8Sink.super.putAscii(chars, start, len);
        return this;
    }

    @Override
    public Path putAscii(@NotNull CharSequence cs, int start, int len) {
        checkExtend(len + 1);
        Utf8Sink.super.putAscii(cs, start, len);
        return this;
    }

    @Override
    public Path putAscii(@Nullable CharSequence cs) {
        if (cs != null) {
            checkExtend(cs.length() + 1);
            Utf8Sink.super.putAscii(cs);
        }
        return this;
    }

    @Override
    public Path putAscii(char c) {
        if (c == '/' && Os.isWindows()) {
            return putByte0((byte) '\\');
        }
        return putByte0((byte) c);
    }

    @Override
    public Path putNonAscii(long lo, long hi) {
        ascii = false;
        final int size = Bytes.checkedLoHiSize(lo, hi, this.size());
        checkExtend(size);
        Vect.memcpy(tailPtr, lo, size);
        tailPtr += size;
        return this;
    }

    public void resetCapacity() {
        if (headPtr != 0L) {
            headPtr = Unsafe.realloc(headPtr, capacity + 1, initialCapacity + 1, memoryTag);
            tailPtr = headPtr;
            capacity = initialCapacity;
        }
    }

    @Override
    public int[] ryuScratch() {
        if (ryuE10 == null) {
            ryuE10 = new int[1];
        }
        return ryuE10;
    }

    public Path seekZ() {
        int count = 0;
        while (count < capacity) {
            if (Unsafe.getByte(headPtr + count) == NULL) {
                tailPtr = headPtr + count;
                break;
            }
            count++;
        }
        return this;
    }

    @Override
    public final int size() {
        return (int) (tailPtr - headPtr);
    }

    public Path slash() {
        ensureSeparator();
        return this;
    }

    public LPSZ slash$() {
        ensureSeparator();
        return $();
    }

    public void toSink(Utf16Sink sink) {
        if (sink instanceof StringSink ss) {
            Utf8s.utf8ToUtf16OrPutSafe(headPtr, tailPtr, ss);
        } else if (!Utf8s.utf8ToUtf16(headPtr, tailPtr, sink)) {
            throw CairoException.malformedUtf8()
                    .put("cannot convert invalid UTF-8 path to UTF-16 [path=")
                    .putSafe(headPtr, tailPtr)
                    .put(']');
        }
    }

    @Override
    @NotNull
    public String toString() {
        if (headPtr != 0L) {
            // Don't use Misc.getThreadLocalBuilder() to convert Path to String.
            // This leads difficulties in debugging / running tests when FilesFacade tracks open files
            // when this method called implicitly
            final StringSink b = tlSink.get();
            b.clear();
            toSink(b);
            return b.toString();
        }
        return "";
    }

    public Path trimTo(int len) {
        tailPtr = headPtr + len;
        return this;
    }

    // allocates given buffer at path tail and sets it to 0
    public void zeroPad(int len) {
        checkExtend(len);
        Vect.memset(tailPtr, len, 0);
    }

    private static Path newTLPath() {
        if (ParanoiaState.THREAD_LOCAL_PATH_PARANOIA_MODE || TL_ATTRIBUTION) {
            // The thread name is the payload: a leak report only shows a byte-count delta, and
            // the allocating thread may be dead by then -- this trace is the sole attribution.
            final int birthOrdinal = carrierLocalInstanceCounter.incrementAndGet();
            Exception ex = new Exception("CarrierLocal Path " + birthOrdinal
                    + " on thread '" + Thread.currentThread().getName() + '\'');
            if (ParanoiaState.THREAD_LOCAL_PATH_PARANOIA_MODE) {
                synchronized (System.err) {
                    System.err.print("Creating ");
                    ex.printStackTrace(System.err);
                }
            }
            Path path = new Path(255, MemoryTag.NATIVE_PATH_THREAD_LOCAL, ex);
            if (TL_ATTRIBUTION) {
                liveTlPaths.put(path, birthOrdinal);
            }
            return path;
        } else {
            return new Path(255, MemoryTag.NATIVE_PATH_THREAD_LOCAL);
        }
    }

    private void checkClosed() {
        if (headPtr == 0L) {
            headPtr = tailPtr = Unsafe.malloc(capacity + 1, memoryTag);
        }
    }

    private void checkExtend(int extra) {
        int requiredCapacity = size() + extra;
        if (requiredCapacity > capacity) {
            extend(requiredCapacity);
        }
    }

    @NotNull
    private Path putByte0(byte b) {
        int requiredCapacity = size() + 1;
        if (requiredCapacity >= capacity) {
            extend(requiredCapacity + 15);
        }
        Unsafe.putByte(tailPtr++, b);
        return this;
    }

    private void randomSeed() {
        for (long p = headPtr, hi = headPtr + capacity + 1; p < hi; p++) {
            Unsafe.putByte(p, (byte) (p % 127));
        }
    }

    protected final void ensureSeparator() {
        if (tailPtr > headPtr && Unsafe.getByte(tailPtr - 1) != Files.SEPARATOR) {
            //noinspection resource
            putByte0((byte) Files.SEPARATOR);
        }
    }

    private class PathLPSZ implements LPSZ {
        @Override
        public @NotNull CharSequence asAsciiCharSequence() {
            return Path.this.asAsciiCharSequence();
        }

        @Override
        public long ptr() {
            return headPtr;
        }

        @Override
        public int size() {
            return (int) (tailPtr - headPtr);
        }
    }
}
