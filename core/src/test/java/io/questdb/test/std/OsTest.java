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

package io.questdb.test.std;

import io.questdb.mp.CarrierIdentity;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertTrue;

public class OsTest {
    // how many times a major fault test tries to count no major fault on its thread
    private static final int MAJOR_FAULT_ATTEMPTS = 3;
    // every byte of the files that the major fault tests map
    private static final byte PAGE_VALUE = 42;
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void rustSmokeTest() {
        Assert.assertEquals(42, Os.smokeTest(0, 42));
    }

    @Test
    public void testLoadLibWithDotInDirectoryName() throws Exception {
        // A dot in a directory name must not leak path separators into the
        // createTempFile suffix, which rejects them (#8187).
        final String outputLibExt;
        if (Os.type == Os.LINUX || Os.type == Os.FREEBSD) {
            outputLibExt = ".so";
        } else if (Os.type == Os.DARWIN) {
            outputLibExt = ".dylib";
        } else if (Os.type == Os.WINDOWS) {
            outputLibExt = ".dll";
        } else {
            throw new Error("Unsupported OS: " + Os.name);
        }
        final String libName = (Os.type == Os.WINDOWS ? "qdbsqllogictest" : "libqdbsqllogictest") + outputLibExt;
        final String resource = "/io/questdb/bin/" + Os.name + '-' + Os.archName + '/' + libName;
        try (InputStream is = OsTest.class.getResourceAsStream(resource)) {
            Assume.assumeNotNull("no bundled test library for this platform", is);
            Os.loadLib("/tmp/checkout.with.dots/core/target/test-classes" + resource, is);
        }
    }

    @Test
    public void testAffinity() throws Exception {
        Assume.assumeFalse(
                "thread affinity is not supported on darwin-aarch64",
                Os.arch == Os.ARCH_AARCH64 && Os.type == Os.DARWIN
        );
        AtomicInteger cpu0Result = new AtomicInteger(-1);
        AtomicInteger cpu1Result = new AtomicInteger(-1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger noAffinityResult = new AtomicInteger(-1);

        // Run on a spawned thread: pinning the JUnit runner thread would serialize
        // every subsequent test in this fork onto one CPU.
        Thread thread = new Thread(() -> {
            try {
                noAffinityResult.set(Os.setCurrentThreadAffinity(-1));
                cpu0Result.set(Os.setCurrentThreadAffinity(0));
                cpu1Result.set(Os.setCurrentThreadAffinity(1));
            } catch (Throwable th) {
                failure.set(th);
            }
        }, "affinity-test");
        thread.setDaemon(true);
        thread.start();
        thread.join(TimeUnit.SECONDS.toMillis(10));

        Assert.assertFalse(thread.isAlive());
        if (failure.get() != null) {
            throw new AssertionError("affinity thread failed", failure.get());
        }
        Assert.assertEquals(0, noAffinityResult.get());
        Assert.assertEquals(0, cpu0Result.get());
        Assert.assertEquals(0, cpu1Result.get());
    }

    @Test
    public void testCurrentTimeMicros() {
        long reference = System.currentTimeMillis();
        long actual = Os.currentTimeMicros();
        long delta = actual / 1000 - reference;
        assertTrue(delta < 200);
    }

    @Test
    public void testCurrentTimeNanos() {
        long reference = System.currentTimeMillis();
        long actual = Os.currentTimeNanos();
        assertTrue(actual > 0);
        long delta = actual / 1_000_000 - reference;
        assertTrue(delta < 200);
    }

    @Test
    public void testGetRss() {
        Assert.assertNotEquals(0, Os.getRss());
    }

    @Test
    public void testGetThreadMajorFaults() throws Exception {
        // Linux counts the major faults of each thread: a read through a mapping of a page that
        // is not in memory waits for storage, and counts on the reading thread only, whether a
        // worker thread, which binds as a carrier, see CarrierIdentity, or a thread that does not.
        if (!Os.isLinux()) {
            Assert.assertEquals(-1, Os.getThreadMajorFaults());
            Assert.assertEquals(-1, FilesFacadeImpl.INSTANCE.getThreadMajorFaults());
            return;
        }
        TestUtils.assertMemoryLeak(() -> {
            Assert.assertTrue(Os.getThreadMajorFaults() >= 0);
            assertSomeAttemptCountsNoMajorFault(
                    "the fault of a reader counted on this thread",
                    () -> majorFaultsWhileReaderFaults(false)
            );
            assertSomeAttemptCountsNoMajorFault(
                    "the fault of a carrier reader counted on this thread",
                    () -> majorFaultsWhileReaderFaults(true)
            );
        });
    }

    @Test
    public void testGetThreadMajorFaultsIgnoresMinorFaults() throws Exception {
        // A read through a mapping of a page that is in memory takes a minor fault: the OS maps
        // the page without reading it from storage, and counts no major fault.
        Assume.assumeTrue("only Linux counts the faults of a thread", Os.isLinux());
        TestUtils.assertMemoryLeak(() -> assertSomeAttemptCountsNoMajorFault(
                "a minor fault counted as a major one",
                () -> withMappedPage(false, (fd, address) -> {
                    // a read through one mapping brings the page into memory, on any file system
                    Assert.assertEquals(PAGE_VALUE, Unsafe.getByte(address));
                    // another mapping has yet to map the page, so a read through it takes a minor fault
                    final long otherAddress = Files.mmapNoCache(fd, Files.PAGE_SIZE, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                    Assert.assertNotEquals(FilesFacade.MAP_FAILED, otherAddress);
                    try {
                        final long faults = Os.getThreadMajorFaults();
                        final byte value = Unsafe.getByte(otherAddress);
                        final long faultsAfter = Os.getThreadMajorFaults();
                        Assert.assertEquals(PAGE_VALUE, value);
                        return faultsAfter - faults;
                    } finally {
                        Files.munmap(otherAddress, Files.PAGE_SIZE, MemoryTag.MMAP_DEFAULT);
                    }
                })
        ));
    }

    @Test
    public void testGetThreadMajorFaultsIgnoresReadSyscalls() throws Exception {
        // read(2) of a page that is not in memory waits for storage, but takes no page fault,
        // and counts no major fault.
        Assume.assumeTrue("only Linux counts the faults of a thread", Os.isLinux());
        TestUtils.assertMemoryLeak(() -> assertSomeAttemptCountsNoMajorFault(
                "a read(2) counted as a major fault",
                () -> withMappedPage(true, (fd, address) -> {
                    // The read goes through the file descriptor; the mapping only tells that the
                    // page is not in memory. calloc() writes the buffer, so that the read faults
                    // none of its pages in.
                    final long buffer = Unsafe.calloc(Files.PAGE_SIZE, MemoryTag.NATIVE_DEFAULT);
                    try {
                        final long faults = Os.getThreadMajorFaults();
                        final long bytesRead = Files.read(fd, buffer, Files.PAGE_SIZE, 0);
                        final long faultsAfter = Os.getThreadMajorFaults();
                        Assert.assertEquals(Files.PAGE_SIZE, bytesRead);
                        Assert.assertEquals(PAGE_VALUE, Unsafe.getByte(buffer));
                        return faultsAfter - faults;
                    } finally {
                        Unsafe.free(buffer, Files.PAGE_SIZE, MemoryTag.NATIVE_DEFAULT);
                    }
                })
        ));
    }

    /**
     * QuestDB ships C++ and sqllogictest native libraries for exactly four platforms. The
     * Rust Maven plugin builds libquestdbr from source for the current host, while the release
     * workflow gathers the four supported builds into the cross-platform jar. x86-64 (Intel)
     * macOS remains source-buildable but is not an officially shipped platform.
     */
    @Test
    public void testNativeLibraryPlatformCoverage() {
        assertShipped("/io/questdb/bin/darwin-aarch64/libquestdb.dylib");
        assertShipped("/io/questdb/bin/linux-x86-64/libquestdb.so");
        assertShipped("/io/questdb/bin/linux-aarch64/libquestdb.so");
        assertShipped("/io/questdb/bin/windows-x86-64/libquestdb.dll");

        // libqdbsqllogictest is a test resource, built by the same CI jobs for the same platforms.
        assertShipped("/io/questdb/bin/darwin-aarch64/libqdbsqllogictest.dylib");
        assertShipped("/io/questdb/bin/linux-x86-64/libqdbsqllogictest.so");
        assertShipped("/io/questdb/bin/linux-aarch64/libqdbsqllogictest.so");
        assertShipped("/io/questdb/bin/windows-x86-64/qdbsqllogictest.dll");

        assertNotShipped("/io/questdb/bin/darwin-x86-64/libquestdb.dylib");
        assertNotShipped("/io/questdb/bin/darwin-x86-64/libqdbsqllogictest.dylib");

        // The host Rust library needs no assertion here: Os.<clinit> already fails class load when it is absent.
        // rust-maven-plugin copies the crate's CLI binaries next to it; the build must have removed them.
        final String hostPlatformDir = "/io/questdb/bin/" + Os.name + '-' + Os.archName + '/';
        final String executableSuffix = Os.isWindows() ? ".exe" : "";
        assertNotShipped(hostPlatformDir + "pm_inspect" + executableSuffix);
        assertNotShipped(hostPlatformDir + "pm_generate" + executableSuffix);
    }

    @Test
    public void testParkPreservesInterruptFlag() {
        Thread.currentThread().interrupt();
        try {
            Os.park();
            assertTrue("park() cleared the interrupt flag", Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testPauseAndSleepPreserveInterruptFlag() {
        Thread.currentThread().interrupt();
        try {
            Os.pause();
            assertTrue("pause() cleared the interrupt flag", Thread.currentThread().isInterrupted());
            Os.sleep(1);
            assertTrue("sleep() cleared the interrupt flag", Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testSleepDoesNotUseThreadSleep() throws Exception {
        // Warm the downcall adapter so method isolation exercises the steady-state binding.
        for (int i = 0; i < 256; i++) {
            Os.sleep(1);
        }
        CyclicBarrier barrier = new CyclicBarrier(2);
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                TestUtils.await(barrier);
                Os.sleep(5_000);
            } catch (Throwable th) {
                error.set(th);
            }
        });
        t.setDaemon(true);
        t.start();
        TestUtils.await(barrier);
        // a Linker.Option.critical binding stalls this stack probe until the sleep ends,
        // so the Os.sleep frame is never observed
        boolean isSleeping = false;
        boolean hasThreadSleepFrame = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (!isSleeping && System.nanoTime() < deadline) {
            StackTraceElement[] stack = t.getStackTrace();
            for (StackTraceElement e : stack) {
                if (Os.class.getName().equals(e.getClassName()) && "sleep".equals(e.getMethodName())) {
                    isSleeping = true;
                    break;
                }
            }
            if (isSleeping) {
                for (StackTraceElement e : stack) {
                    if (Thread.class.getName().equals(e.getClassName()) && "sleep".equals(e.getMethodName())) {
                        hasThreadSleepFrame = true;
                        break;
                    }
                }
            }
            Os.pause();
        }
        assertTrue("peer never observed inside Os.sleep", isSleeping);
        Assert.assertFalse("Os.sleep parks through Thread.sleep", hasThreadSleepFrame);

        t.join(TimeUnit.SECONDS.toMillis(10));
        Assert.assertFalse(t.isAlive());
        Assert.assertNull(error.get());
    }

    @Test
    public void testSleepEnds() throws Exception {
        final int sleepInProgress = 1;
        final int sleepDone = 2;
        AtomicBoolean isInterruptedAfterSleep = new AtomicBoolean();
        AtomicLong sleepNanos = new AtomicLong();
        AtomicInteger sleepPhase = new AtomicInteger();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                long start = System.nanoTime();
                sleepPhase.set(sleepInProgress);
                try {
                    Os.sleep(1000);
                } finally {
                    isInterruptedAfterSleep.set(Thread.currentThread().isInterrupted());
                    sleepNanos.set(System.nanoTime() - start);
                    sleepPhase.set(sleepDone);
                }
            } catch (Throwable th) {
                error.set(th);
            }
        }, "os-sleep-test");

        t.setDaemon(true);
        t.start();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (sleepPhase.get() == 0 && System.nanoTime() < deadline) {
            Os.pause();
        }
        Assert.assertEquals("sleeper did not enter Os.sleep", sleepInProgress, sleepPhase.get());

        long interruptCount = 0;
        while (sleepPhase.get() == sleepInProgress && System.nanoTime() < deadline) {
            t.interrupt();
            interruptCount++;
            Os.pause();
        }
        t.join(TimeUnit.SECONDS.toMillis(10));

        Assert.assertFalse(t.isAlive());
        Assert.assertNull(error.get());
        assertTrue("sleeper was not interrupted", interruptCount > 0);
        assertTrue("sleep() cleared the interrupt flag", isInterruptedAfterSleep.get());
        long sleepTimeMs = TimeUnit.NANOSECONDS.toMillis(sleepNanos.get());
        assertTrue("slept only " + sleepTimeMs + "ms", sleepTimeMs >= 1000);
    }

    @Test
    public void testSleepNonPositiveReturnsImmediately() throws Exception {
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                Os.sleep(0);
                Os.sleep(-1);
                Os.sleep(Long.MIN_VALUE);
            } catch (Throwable th) {
                error.set(th);
            }
        });
        t.setDaemon(true);
        long time = System.nanoTime();
        t.start();
        t.join(TimeUnit.SECONDS.toMillis(5));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - time);

        Assert.assertFalse(t.isAlive());
        Assert.assertNull(error.get());
        assertTrue("non-positive sleep took " + elapsedMs + "ms", elapsedMs < 500);
    }

    @Test
    public void testSleepSleepsAtLeastRequested() {
        long time = System.nanoTime();
        for (int i = 0; i < 50; i++) {
            Os.sleep(1);
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - time);
        assertTrue("50 x Os.sleep(1) took only " + elapsedMs + "ms", elapsedMs >= 50);
        assertTrue("50 x Os.sleep(1) took " + elapsedMs + "ms", elapsedMs < 10_000);
    }

    @Test
    public void testSystemMemoryByMXBean() {
        long fromMXBean = Os.getMemorySizeFromMXBean();
        assertTrue("Could not obtain memory size from OperatingSystemMXBean",
                fromMXBean > 0 && fromMXBean < (1L << 48));
    }

    private static void assertNotShipped(String resource) {
        Assert.assertNull(
                resource + " is bundled, but nothing builds or tests that platform. Delete the"
                        + " binary, or restore the CI legs that rebuild it. If the URL below points"
                        + " into target/, it is a stale build output: run mvn clean.",
                OsTest.class.getResource(resource)
        );
    }

    private static void assertShipped(String resource) {
        Assert.assertNotNull("missing shipped native library: " + resource, OsTest.class.getResource(resource));
    }

    // Runs the attempt until this thread counts no major fault across it. A thread takes a major
    // fault of its own now and then: memory pressure can evict a page it uses, such as one of the
    // code it runs, or swap one out, and the thread reads it back in. A count that takes in faults
    // it must not, of another thread or of another kind, takes them in every attempt.
    private static void assertSomeAttemptCountsNoMajorFault(String what, MajorFaultAttempt attempt) throws Exception {
        final StringBuilder counts = new StringBuilder();
        for (int i = 0; i < MAJOR_FAULT_ATTEMPTS; i++) {
            final long majorFaults = attempt.run();
            if (majorFaults == 0) {
                return;
            }
            counts.append(i == 0 ? "" : ", ").append(majorFaults);
        }
        Assert.fail(what + ", major faults of this thread in each attempt: " + counts);
    }

    // Has a new thread read the first byte of a page that is not in memory, which takes a major
    // fault that counts on the reader, and returns how many major faults this thread counted.
    private long majorFaultsWhileReaderFaults(boolean isCarrier) throws Exception {
        return withMappedPage(true, (fd, address) -> {
            final long[] readerFaults = new long[2];
            final byte[] values = new byte[1];
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final CountDownLatch counted = new CountDownLatch(1);
            final Thread reader = new Thread(() -> {
                try {
                    if (isCarrier) {
                        CarrierIdentity.bind();
                    }
                    try {
                        counted.await();
                        readerFaults[0] = Os.getThreadMajorFaults();
                        values[0] = Unsafe.getByte(address);
                        // the files facade asks the OS
                        readerFaults[1] = FilesFacadeImpl.INSTANCE.getThreadMajorFaults();
                    } finally {
                        if (isCarrier) {
                            CarrierIdentity.unbind();
                        }
                    }
                } catch (Throwable th) {
                    failure.set(th);
                }
            });
            // The reader starts before this thread counts its faults, and reads once it has: to
            // create and start a thread may fault on this thread, such as when it loads a class or
            // reuses the stack of an exited thread that memory pressure swapped out. Between its
            // two counts this thread only releases the reader and joins it.
            reader.start();
            final long faults;
            try {
                faults = Os.getThreadMajorFaults();
            } finally {
                // a failed count must not leave the reader waiting, or reading after the unmap
                counted.countDown();
                reader.join();
            }
            final long faultsAfter = Os.getThreadMajorFaults();
            if (failure.get() != null) {
                throw new AssertionError("reader failed, carrier=" + isCarrier, failure.get());
            }
            Assert.assertEquals(PAGE_VALUE, values[0]);
            Assert.assertTrue(readerFaults[0] >= 0);
            Assert.assertTrue("carrier=" + isCarrier + ", before=" + readerFaults[0] + ", after=" + readerFaults[1], readerFaults[1] > readerFaults[0]);
            return faultsAfter - faults;
        });
    }

    // Maps a new file of one page, each byte PAGE_VALUE, and runs the code on the mapping. With
    // isCold, the page leaves memory first, so that the first read of it waits for storage.
    private long withMappedPage(boolean isCold, MappedPageCode code) throws Exception {
        final File file = temporaryFolder.newFile();
        final byte[] page = new byte[(int) Files.PAGE_SIZE];
        Arrays.fill(page, PAGE_VALUE);
        try (FileOutputStream out = new FileOutputStream(file)) {
            out.write(page);
            out.getFD().sync();
        }
        try (Path path = new Path().of(file.getAbsolutePath())) {
            final long fd = Files.openRO(path.$());
            Assert.assertNotEquals(-1, fd);
            try {
                if (isCold) {
                    // POSIX_FADV_DONTNEED on Linux: drop the file's clean pages from memory
                    Files.fadvise(fd, 0, Files.PAGE_SIZE, 4);
                }
                final long address = Files.mmap(fd, Files.PAGE_SIZE, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                Assert.assertNotEquals(FilesFacade.MAP_FAILED, address);
                try {
                    if (isCold) {
                        // a file system that keeps the pages, such as tmpfs, never reads from storage
                        Assume.assumeFalse("the file system keeps the pages in memory", Files.isPageCacheResident(address, Files.PAGE_SIZE));
                    }
                    return code.run(fd, address);
                } finally {
                    Files.munmap(address, Files.PAGE_SIZE, MemoryTag.MMAP_DEFAULT);
                }
            } finally {
                Files.close(fd);
            }
        }
    }

    @FunctionalInterface
    private interface MajorFaultAttempt {
        // returns how many major faults this thread counted across the attempt
        long run() throws Exception;
    }

    @FunctionalInterface
    private interface MappedPageCode {
        long run(long fd, long address) throws Exception;
    }
}
