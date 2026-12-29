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

import com.sun.management.OperatingSystemMXBean;
import io.questdb.std.ex.FatalError;
import io.questdb.std.ex.KerberosException;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.management.ManagementFactory;
import java.net.URL;
import java.nio.file.Paths;
import java.security.CodeSource;
import java.util.concurrent.locks.LockSupport;

public final class Os {
    public static final int ARCH_AARCH64 = 1;
    public static final int ARCH_X86_64 = 2;
    public static final int DARWIN = 1;
    public static final int FREEBSD = 4;
    public static final int LINUX = 2;
    public static final long PARK_NANOS_MAX = 5 * 1_000_000_000L;
    public static final int WINDOWS = 3;
    public static final int _32Bit = -2;
    public static final int arch;
    public static final String archName;
    public static final String name;
    public static final int type;
    // Read when this class loads, which happens before any thread can restrict itself through
    // setCurrentThreadCpus() or setCurrentThreadAffinity().
    private static final int PROCESS_CPU_COUNT = Runtime.getRuntime().availableProcessors();
    /**
     * Downcall to {@code qdb_sleep_millis} in libquestdbr, resolved eagerly in the
     * static initializer so a native library that lacks the symbol fails class load
     * instead of killing worker threads on their first idle back-off. The binding
     * deliberately omits {@link Linker.Option#critical}: a critical downcall keeps
     * the caller in {@code _thread_in_Java} for the duration, so every safepoint --
     * and therefore every GC -- would wait out the sleep. The plain binding
     * transitions to {@code _thread_in_native}, which the VM can safepoint over.
     */
    private static final MethodHandle BLOCK_POOL_CACHED_BYTES;
    private static final MethodHandle BLOCK_POOL_DRAIN;
    private static final MethodHandle BLOCK_POOL_RELEASE_TLS;
    private static final MethodHandle SLEEP_MILLIS;

    private Os() {
    }

    public static native long compareAndSwap(long mem, long oldValue, long newValue);

    public static native long currentTimeMicros();

    public static native long currentTimeNanos();

    /**
     * Drains all cached native Rust block-pool blocks back to the OS immediately.
     */
    public static void drainBlockPool() {
        if (BLOCK_POOL_DRAIN == null) {
            return;
        }
        try {
            BLOCK_POOL_DRAIN.invokeExact();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            // unreachable: everything a void() downcall can throw is a RuntimeException or Error
            throw new AssertionError(t);
        }
    }

    /**
     * Returns total bytes currently held in the native Rust block pool's global bins.
     */
    public static long getBlockPoolCachedBytes() {
        if (BLOCK_POOL_CACHED_BYTES == null) {
            return 0L;
        }
        try {
            return (long) BLOCK_POOL_CACHED_BYTES.invokeExact();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            // unreachable: everything a long() downcall can throw is a RuntimeException or Error
            throw new AssertionError(t);
        }
    }

    /**
     * Moves the calling thread's native Rust block-pool TLS reserve into the shared global pool
     * and releases its TLS quota so parked workers do not retain thread-local reserves.
     */
    public static void releaseBlockPoolTls() {
        if (BLOCK_POOL_RELEASE_TLS == null) {
            return;
        }
        try {
            BLOCK_POOL_RELEASE_TLS.invokeExact();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            // unreachable: everything a void() downcall can throw is a RuntimeException or Error
            throw new AssertionError(t);
        }
    }

    public static native int errno();

    public static long forkExec(CharSequence args) {
        ObjList<Path> paths = Chars.splitLpsz(args);
        int n = paths.size();
        try {
            long argv = Unsafe.malloc((n + 1) * 8L, MemoryTag.NATIVE_DEFAULT);
            try {
                long p = argv;
                for (int i = 0; i < n; i++) {
                    Unsafe.putLong(p, paths.getQuick(i).ptr());
                    p += 8;
                }
                Unsafe.putLong(p, 0);
                return forkExec(argv);
            } finally {
                Unsafe.free(argv, n + 1, MemoryTag.NATIVE_DEFAULT);
            }
        } finally {
            for (int i = 0; i < n; i++) {
                paths.getQuick(i).close();
            }
        }
    }

    public static int forkExecPid(long forkExecT) {
        return Unsafe.getInt(forkExecT + 8);
    }

    public static int forkExecReadFd(long forkExecT) {
        return Unsafe.getInt(forkExecT);
    }

    public static int forkExecWriteFd(long forkExecT) {
        return Unsafe.getInt(forkExecT + 4);
    }

    public static native void free(long mem);

    public static byte[] generateKerberosToken(CharSequence spn) throws KerberosException {
        // We use Path as a LPSZ sink here.
        try (Path sink = new Path().of(spn)) {
            final long struct = generateKrbToken(sink.$().ptr());
            int status = Unsafe.getInt(struct);
            int bufLen = Unsafe.getInt(struct + 4);
            long ptoken = Unsafe.getLong(struct + 8);

            if (status != 0) {
                freeKrbToken(struct);
                throw new KerberosException(status);
            }

            byte[] token = new byte[bufLen];
            for (int i = 0; i < bufLen; i++) {
                token[i] = Unsafe.getByte(ptoken + i);
            }
            freeKrbToken(struct);

            return token;
        }
    }

    public static native int getEnvironmentType();

    /**
     * Uses the com.sun.management.OperatingSystemMXBean to get the memory size.
     * This report takes into account the limit set through cgroups (e.g., inside
     * a Docker container).
     * <p>
     * If the MXBean doesn't exist, returns -1.
     */
    public static long getMemorySizeFromMXBean() {
        OperatingSystemMXBean bean = ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
        if (bean == null) {
            return -1;
        }
        return bean.getTotalPhysicalMemorySize();
    }

    @Nullable
    public static String getNativeLibsDir(String libName) {
        // the property name must be synced with questdb.sh and docker-entrypoint.sh
        String libsDir = System.getProperty("questdb.libs.dir");
        if (libsDir != null) {
            // hooray, we are running from a distribution and the lib dir was set explicitly!
            return libsDir;
        }

        // let's try to detect the lib location
        if (!isJlinkRuntime()) {
            // we are not in a jlink-ed runtime image -> we have to extract the native libs from the jar
            return null;
        }

        // In jlink-ed runtime images, java.home points to the runtime image root,
        // modules and native libs are in $JAVA_HOME/lib/
        String javaHome = System.getProperty("java.home");
        if (javaHome == null) {
            return null;
        }

        java.nio.file.Path libDir = Paths.get(javaHome, "lib");
        if (!libDir.toFile().isDirectory()) {
            return null;
        }

        java.nio.file.Path libPath = libDir.resolve(libName);
        if (!libPath.toFile().exists()) {
            return null;
        }
        return libDir.toString();
    }

    public static native int getPid();

    /**
     * The number of CPUs available to the process. {@link Runtime#availableProcessors()} reports
     * the calling thread's CPU set on Linux, so a worker restricted to one socket's CPUs sees only
     * those; this count is the one the JVM reported before any thread restricted itself.
     */
    public static int getProcessCpuCount() {
        return PROCESS_CPU_COUNT;
    }

    /**
     * Returns physical memory used by this process (Resident Set Size/Working Set Size).
     *
     * @return used RSS memory in bytes
     */
    public static native long getRss();

    /**
     * Returns how many major page faults the calling thread has taken: faults that waited
     * for a read from storage. Returns -1 where the OS does not count them per thread, on
     * every platform but Linux, or when getrusage(2) fails.
     */
    public static long getThreadMajorFaults() {
        return isLinux() ? ThreadUsage.majorFaults() : -1;
    }

    @SuppressWarnings("EmptyMethod")
    public static void init() {
    }

    public static boolean isFreeBSD() {
        return type == Os.FREEBSD;
    }

    public static boolean isLinux() {
        return type == LINUX;
    }

    public static boolean isOSX() {
        return type == DARWIN;
    }

    public static boolean isPosix() {
        return type != Os.WINDOWS;
    }

    public static native boolean isRustReleaseBuild();

    public static boolean isWindows() {
        return type == Os.WINDOWS;
    }

    public static void loadLib(String lib, @NotNull InputStream libStream) {
        try {
            File tempLib = null;
            try {
                final String name = new File(lib).getName();
                final int dot = name.indexOf('.');
                tempLib = File.createTempFile(name.substring(0, dot), name.substring(dot));
                // copy to tempLib
                try (FileOutputStream out = new FileOutputStream(tempLib)) {
                    byte[] buf = new byte[4096];
                    while (true) {
                        int read = libStream.read(buf);
                        if (read == -1) {
                            break;
                        }
                        out.write(buf, 0, read);
                    }
                } finally {
                    tempLib.deleteOnExit();
                }
                System.load(tempLib.getAbsolutePath());
            } catch (IOException e) {
                throw new FatalError("Internal error: cannot unpack " + tempLib, e);
            }
        } finally {
            Misc.free(libStream);
        }
    }

    public static native long malloc(long size);

    /**
     * Parks the calling thread for up to {@link #PARK_NANOS_MAX} nanoseconds.
     * An interrupt causes an immediate return without clearing the interrupt flag.
     * Callers that loop must consume interrupts during the logical wait and restore
     * the flag once that wait finishes.
     */
    public static void park() {
        LockSupport.parkNanos(PARK_NANOS_MAX);
    }

    /**
     * Parks like {@link #park()}, recording {@code blocker} for diagnostics and
     * deterministic observation via {@link LockSupport#getBlocker(Thread)}.
     */
    public static void park(@NotNull Object blocker) {
        LockSupport.parkNanos(blocker, PARK_NANOS_MAX);
    }

    /**
     * Yields the CPU to another runnable thread. Does not clear the calling
     * thread's interrupt flag.
     */
    public static void pause() {
        Thread.yield();
    }

    public static native long realloc(long mem, long size);

    public static int setCurrentThreadAffinity(int cpu) {
        if (cpu == -1) {
            return 0;
        }
        return setCurrentThreadAffinity0(cpu);
    }

    /**
     * Restricts the calling thread to the given CPUs, on Linux through libc's
     * {@code sched_setaffinity()}. The call goes through the foreign function API, so it needs no
     * symbol in the bundled native libraries. Elsewhere it does nothing.
     *
     * @param cpus CPU ids, none of them negative
     * @return 0 on success or where it does nothing, and -1 if the kernel refused the set
     */
    public static int setCurrentThreadCpus(int[] cpus) {
        if (type != LINUX) {
            return 0;
        }
        int maxCpu = 0;
        for (int cpu : cpus) {
            if (cpu < 0) {
                throw new IllegalArgumentException("negative CPU id: " + cpu);
            }
            maxCpu = Math.max(maxCpu, cpu);
        }
        // glibc's cpu_set_t holds 1024 CPUs; a larger mask is a multiple of its 8-byte words
        final long maskBytes = Math.max(CpuSetAffinity.CPU_SET_BYTES, (maxCpu / Long.SIZE + 1) * (long) Long.BYTES);
        try (Arena arena = Arena.ofConfined()) {
            final MemorySegment mask = arena.allocate(maskBytes, Long.BYTES);
            for (int cpu : cpus) {
                final long offset = (long) (cpu / Long.SIZE) * Long.BYTES;
                mask.set(ValueLayout.JAVA_LONG, offset, mask.get(ValueLayout.JAVA_LONG, offset) | 1L << (cpu % Long.SIZE));
            }
            // pid 0 is the calling thread
            return (int) CpuSetAffinity.SCHED_SETAFFINITY.invokeExact(0, maskBytes, mask) == 0 ? 0 : -1;
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            // unreachable: everything an int(int, long, pointer) downcall can throw is a RuntimeException or Error
            throw new AssertionError(t);
        }
    }

    /**
     * Sleeps for at least {@code millis}, returning immediately when {@code millis}
     * is not positive. Interrupting the calling thread does not cut the sleep short,
     * and does not clear the thread's interrupt flag.
     * <p>
     * The native implementation avoids {@link Thread#sleep(long)}'s per-call JFR
     * allocation without consuming a {@link LockSupport} permit or serializing callers
     * on a shared Java monitor. During the downcall, the JVM reports a platform thread
     * as {@link Thread.State#RUNNABLE} and emits no {@code jdk.ThreadSleep} event. A
     * virtual thread remains mounted on its carrier until the sleep ends.
     */
    public static void sleep(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            SLEEP_MILLIS.invokeExact(millis);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            // unreachable: everything a void(long) downcall can throw is a RuntimeException or Error
            throw new AssertionError(t);
        }
    }

    public static native long smokeTest(long a, long b);

    private static native long forkExec(long argv);

    private static native void freeKrbToken(long struct);

    private static native long generateKrbToken(long spn);

    private static native void initRust();

    private static boolean isJlinkRuntime() {
        // Detect jlink-ed runtime by checking if CodeSource uses jrt: protocol
        CodeSource codeSource = Os.class.getProtectionDomain().getCodeSource();
        if (codeSource == null) {
            return false;
        }
        URL location = codeSource.getLocation();
        return location != null && "jrt".equals(location.getProtocol());
    }

    private static void loadLib(String lib) {
        InputStream is = Os.class.getResourceAsStream(lib);
        if (is == null) {
            if (type == DARWIN && arch == ARCH_X86_64) {
                // x86-64 (Intel) macOS is not a supported platform: no CI job builds or tests it,
                // so the jar intentionally bundles no darwin-x86-64 library. Say that, instead of
                // blaming the package - and instead of shipping a binary nothing ever rebuilds,
                // which would silently drift out of sync with the Java code.
                throw new FatalError("QuestDB does not support x86-64 (Intel) macOS, no native library is bundled for it. "
                        + "Supported platforms: macOS aarch64, Linux x86-64, Linux aarch64, Windows x86-64. "
                        + "On an Intel Mac, run QuestDB with Docker (questdb/questdb) instead. "
                        + "On Apple Silicon, check you are not running an x86-64 JDK under Rosetta.");
            }
            throw new FatalError("Internal error: cannot find " + lib + ", broken package?");
        }
        loadLib(lib, is);
    }

    private static native int setCurrentThreadAffinity0(int cpu);

    private static boolean tryLoadFromDistribution(String cxxLibName, String rustLibName) {
        String libsDir = getNativeLibsDir(cxxLibName);
        if (libsDir == null) {
            return false;
        }

        try {
            // we are in a binary distribution, let's load libraries from the libs dir
            System.load(Paths.get(libsDir, cxxLibName).toAbsolutePath().toString());
            System.load(Paths.get(libsDir, rustLibName).toAbsolutePath().toString());
        } catch (Throwable e) {
            // if we fail to load distribution libraries, we will try to load them from the jar
            System.err.println("Failed to load libraries from " + libsDir + ": " + e.getMessage());
            return false;
        }
        return true;
    }

    // Holds the sched_setaffinity() downcall, which the JVM resolves on the first call of
    // setCurrentThreadCpus().
    private static final class CpuSetAffinity {
        private static final long CPU_SET_BYTES = 128;
        private static final MethodHandle SCHED_SETAFFINITY = Linker.nativeLinker().downcallHandle(
                Linker.nativeLinker().defaultLookup().find("sched_setaffinity").orElseThrow(
                        () -> new FatalError("symbol sched_setaffinity not found in the C library")),
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.ADDRESS)
        );
    }

    /**
     * getrusage(2) from the C library, bound on first use. Only Linux calls it.
     */
    private static final class ThreadUsage {
        // int getrusage(int who, struct rusage *usage). The call is short and never waits
        // for IO, so the binding is critical, and may fill a heap array.
        private static final MethodHandle GETRUSAGE;
        // ru_majflt in the struct rusage of 64-bit Linux: two 16-byte struct timevals, then
        // ru_maxrss, ru_ixrss, ru_idrss, ru_isrss and ru_minflt
        private static final long MAJFLT_OFFSET = 72;
        private static final int RUSAGE_THREAD = 1;
        // struct rusage: the two struct timevals, then 14 longs. One per carrier, the OS thread
        // that makes the call, see CarrierLocal. Query fibers call majorFaults(), and a
        // ThreadLocal is unsafe there: compiled code can carry the Thread of the carrier a fiber
        // yielded on over to the one it resumes on, see CARRIER_LOCAL.md. majorFaults() fills
        // and reads the struct within one call, which cannot yield, so no two calls use it at once.
        private static final CarrierLocal<MemorySegment> USAGE = new CarrierLocal<>(
                () -> MemorySegment.ofArray(new long[18])
        );

        static long majorFaults() {
            final MemorySegment usage = USAGE.get();
            final int rc;
            try {
                rc = (int) GETRUSAGE.invokeExact(RUSAGE_THREAD, usage);
            } catch (RuntimeException | Error e) {
                throw e;
            } catch (Throwable t) {
                // unreachable: everything an int(int, MemorySegment) downcall can throw is a RuntimeException or Error
                throw new AssertionError(t);
            }
            return rc == 0 ? usage.get(ValueLayout.JAVA_LONG, MAJFLT_OFFSET) : -1;
        }

        static {
            final Linker linker = Linker.nativeLinker();
            GETRUSAGE = linker.downcallHandle(
                    linker.defaultLookup().find("getrusage").orElseThrow(
                            () -> new FatalError("Internal error: symbol getrusage not found in the C library")),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS),
                    Linker.Option.critical(true)
            );
        }
    }

    static {
        if ("aarch64".equals(System.getProperty("os.arch"))) {
            arch = ARCH_AARCH64;
            archName = "aarch64";
        } else {
            arch = ARCH_X86_64;
            archName = "x86-64";
        }

        if ("64".equals(System.getProperty("sun.arch.data.model"))) {
            String osName = System.getProperty("os.name");
            String outputLibExt;

            if (osName.contains("Linux")) {
                name = "linux";
                outputLibExt = ".so";
                type = LINUX;
            } else if (osName.contains("Mac")) {
                name = "darwin";
                outputLibExt = ".dylib";
                type = DARWIN;
            } else if (osName.contains("Windows")) {
                name = "windows";
                outputLibExt = ".dll";
                type = WINDOWS;
            } else if (osName.contains("FreeBSD")) {
                name = "freebsd";
                outputLibExt = ".so";
                type = FREEBSD; // darwin is based on FreeBSD, so things that work for OSX will probably work for FreeBSD
            } else {
                throw new Error("Unsupported OS: " + osName);
            }

            // Production layout: /io/questdb/bin/<os>-<arch>/. Official artifacts contain
            // darwin-aarch64, linux-x86-64, linux-aarch64 and windows-x86-64. Local source
            // builds may also populate this path for the current host, such as an Intel Mac.
            String prdLibRoot = "/io/questdb/bin/" + name + '-' + archName + '/';
            String devCXXLibRoot = "/io/questdb/bin-local/";
            String cxxLibName = "libquestdb" + outputLibExt;
            String devCXXLib = devCXXLibRoot + cxxLibName;

            // The Rust library file is missing "lib" prefix on Windows
            final String rustLibName;
            if (type == WINDOWS) {
                rustLibName = "questdbr" + outputLibExt;
            } else {
                rustLibName = "libquestdbr" + outputLibExt;
            }

            // questdb distribution can override libs dir
            boolean loaded = tryLoadFromDistribution(cxxLibName, rustLibName);
            if (!loaded) {
                // not a binary distribution, let's try to load libraries from the jar
                // try dev CXX lib first
                InputStream libCXXStream = Os.class.getResourceAsStream(devCXXLib);
                if (libCXXStream == null) {
                    loadLib(prdLibRoot + cxxLibName);
                } else {
                    System.err.println("Loading DEV CXX library: " + devCXXLib);
                    loadLib(devCXXLib, libCXXStream);
                }

                // The Rust library is always built into the production path
                // (target/classes/io/questdb/bin/<platform>/), so there is no DEV override for it.
                loadLib(prdLibRoot + rustLibName);
            }
            initRust();
            final Linker linker = Linker.nativeLinker();
            final SymbolLookup lookup = SymbolLookup.loaderLookup();
            SLEEP_MILLIS = linker.downcallHandle(
                    lookup.find("qdb_sleep_millis").orElseThrow(
                            () -> new FatalError("Internal error: symbol qdb_sleep_millis not found in libquestdbr, stale native library?")),
                    FunctionDescriptor.ofVoid(ValueLayout.JAVA_LONG));
            BLOCK_POOL_RELEASE_TLS = linker.downcallHandle(
                    lookup.find("qdb_block_pool_release_tls").orElseThrow(
                            () -> new FatalError("Internal error: symbol qdb_block_pool_release_tls not found in libquestdbr, stale native library?")),
                    FunctionDescriptor.ofVoid());
            BLOCK_POOL_CACHED_BYTES = linker.downcallHandle(
                    lookup.find("qdb_block_pool_cached_bytes").orElseThrow(
                            () -> new FatalError("Internal error: symbol qdb_block_pool_cached_bytes not found in libquestdbr, stale native library?")),
                    FunctionDescriptor.of(ValueLayout.JAVA_LONG));
            BLOCK_POOL_DRAIN = linker.downcallHandle(
                    lookup.find("qdb_block_pool_drain").orElseThrow(
                            () -> new FatalError("Internal error: symbol qdb_block_pool_drain not found in libquestdbr, stale native library?")),
                    FunctionDescriptor.ofVoid());
        } else {
            type = _32Bit;
            name = System.getProperty("os.name");
            SLEEP_MILLIS = null;
            BLOCK_POOL_RELEASE_TLS = null;
            BLOCK_POOL_CACHED_BYTES = null;
            BLOCK_POOL_DRAIN = null;
        }
    }
}
