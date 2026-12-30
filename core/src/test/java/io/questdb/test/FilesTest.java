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

package io.questdb.test;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.log.Log;
import io.questdb.log.LogError;
import io.questdb.log.LogFactory;
import io.questdb.mp.CarrierIdentity;
import io.questdb.std.Chars;
import io.questdb.std.FdCache;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.fuzz.FailureFileFacade;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.AssumptionViolatedException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.test.tools.TestUtils.assertContains;
import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

public class FilesTest {
    // the errno values of Linux, macOS and FreeBSD
    private static final int EINTR = 4;
    private static final int EINVAL = 22;
    private static final int EIO = 5;
    private static final String EOL = System.lineSeparator();
    private static final Log LOG = LogFactory.getLog(FilesTest.class);
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testAllocate() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertEquals(5, Files.length(path.$()));

                long fd = Files.openRW(path.$());
                try {
                    Files.allocate(fd, 10);
                    Assert.assertEquals(10, Files.length(path.$()));
                    Files.allocate(fd, 120);
                    Assert.assertEquals(120, Files.length(path.$()));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testAllocateFromKnownLength() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                long fd = Files.openRW(path.$());
                try {
                    // Grows from the length the caller knows the file has, and keeps what is below it.
                    Assert.assertTrue(Files.allocate(fd, 5, 4096));
                    Assert.assertEquals(4096, Files.length(path.$()));
                    Assert.assertTrue(Files.allocate(fd, 4096, 3 * 4096));
                    Assert.assertEquals(3 * 4096, Files.length(path.$()));
                    // A size at or below the known length is a no-op, never a shrink.
                    Assert.assertTrue(Files.allocate(fd, 3 * 4096, 4096));
                    Assert.assertEquals(3 * 4096, Files.length(path.$()));
                    final long buf = Unsafe.malloc(5, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals(5, Files.read(fd, buf, 5, 0));
                        for (int i = 0; i < 5; i++) {
                            Assert.assertEquals('a' + i, Unsafe.getByte(buf + i));
                        }
                    } finally {
                        Unsafe.free(buf, 5, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testOpenFdDebugInfoRendersCachedPaths() throws Exception {
        assertMemoryLeak(() -> {
            final FdCache cache = new FdCache();
            final File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            final String tempPath = temp.getAbsolutePath();
            try (Path path = new Path().of(tempPath)) {
                long cachedFd = -1;
                try {
                    cachedFd = cache.openROCached(path.$());
                    Assert.assertTrue(cachedFd > -1);
                    // A leak report names the file that was left open; without the path the
                    // report is a bare descriptor id the reader cannot act on.
                    Assert.assertEquals(cachedFd + "=" + tempPath, cache.getOpenFdDebugInfo());
                } finally {
                    if (cachedFd > -1) {
                        Assert.assertEquals(0, cache.close(cachedFd));
                    }
                }
                Assert.assertEquals("", cache.getOpenFdDebugInfo());

                final long uncachedFd = Files.openRW(path.$());
                Assert.assertTrue(uncachedFd > -1);
                try {
                    // A non-cached descriptor carries no path, so it renders bare rather than
                    // with a trailing separator.
                    assertContains(Files.getOpenFdDebugInfo(), String.valueOf(uncachedFd));
                    Assert.assertFalse(
                            "a pathless descriptor must not render a separator",
                            Chars.contains(Files.getOpenFdDebugInfo(), uncachedFd + "=")
                    );
                } finally {
                    Files.close(uncachedFd);
                }
            }
        });
    }

    @Test
    public void testAllocateConcurrent() throws IOException, InterruptedException {
        // This test allocates (but doesn't write to) potentially very large files
        // size of which will depend on free disk space of the host OS.
        // I found that on OSX (m1) with large disk allocate() call is painfully slow and
        // for that reason (until we understood the problem better) we won't run this test
        // on OSX
        Assume.assumeTrue(Os.type != Os.DARWIN);
        FilesFacade ff = TestFilesFacadeImpl.INSTANCE;

        String tmpFolder = temporaryFolder.newFolder("allocate").getAbsolutePath();
        assumeIsNotTmpFs(tmpFolder);
        AtomicInteger errors = new AtomicInteger();

        for (int i = 0; i < 10; i++) {
            Thread th1 = new Thread(() -> testAllocateConcurrent0(ff, tmpFolder, 1, errors));
            Thread th2 = new Thread(() -> testAllocateConcurrent0(ff, tmpFolder, 2, errors));
            th1.start();
            th2.start();
            th1.join();
            th2.join();
            Assert.assertEquals(0, errors.get());
        }
    }

    @Test
    public void testAllocateLoop() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertEquals(5, Files.length(path.$()));
                long fd = Files.openRW(path.$());

                long M100 = 100 * 1024L * 1024L;
                try {
                    // If allocate tries to allocate by the given size
                    // instead of to the size this will allocate 2TB and suppose to fail
                    for (int i = 0; i < 20000; i++) {
                        Files.allocate(fd, M100 + i);
                        Assert.assertEquals(M100 + i, Files.length(path.$()));
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testAllocateRange() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                final long fd = Files.openRW(path.$());
                final long buf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertTrue(Files.allocate(fd, Files.PAGE_SIZE));
                    Assert.assertEquals(Files.PAGE_SIZE, Files.length(path.$()));

                    Assert.assertTrue(Files.allocate(fd, Files.PAGE_SIZE, 3 * Files.PAGE_SIZE));
                    Assert.assertEquals(3 * Files.PAGE_SIZE, Files.length(path.$()));
                    if (Os.isLinux() || Os.isFreeBSD()) {
                        // posix_fallocate: a range that ends inside the file neither shrinks it nor fails.
                        // macOS and Windows delegate to allocate(), which sets the length to size, as at base.
                        Assert.assertTrue(Files.allocate(fd, Files.PAGE_SIZE, 2 * Files.PAGE_SIZE));
                        Assert.assertEquals(3 * Files.PAGE_SIZE, Files.length(path.$()));
                    }

                    // the bytes below the range stay intact
                    Assert.assertEquals(5, Files.read(fd, buf, 5, 0));
                    for (int i = 0; i < 5; i++) {
                        Assert.assertEquals('a' + i, Unsafe.getByte(buf + i));
                    }
                } finally {
                    Unsafe.free(buf, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testConcurrentRemove() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertEquals(5, Files.length(path.$()));

                int threadCount = 4;
                CyclicBarrier barrier = new CyclicBarrier(threadCount);
                AtomicInteger errorCounter = new AtomicInteger();
                ObjList<Thread> threads = new ObjList<>();

                for (int i = 0; i < threadCount; i++) {
                    threads.add(new Thread(() -> {
                        try {
                            barrier.await();
                            ff.remove(path.$());
                        } catch (Throwable e) {
                            e.printStackTrace(System.out);
                            LOG.error().$(e).$();
                            errorCounter.incrementAndGet();
                        }
                    }));
                }

                for (int i = 0; i < threadCount; i++) {
                    threads.getQuick(i).start();
                }

                for (int i = 0; i < threadCount; i++) {
                    threads.getQuick(i).join();
                }

                Assert.assertEquals(0, errorCounter.get());
            }
        });
    }

    @Test
    public void testCopy() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                try (Path copyPath = new Path().of(temp.getAbsolutePath()).put("-copy")) {
                    Files.copy(path.$(), copyPath.$());

                    Assert.assertEquals(5, Files.length(copyPath.$()));
                    TestUtils.assertFileContentsEquals(path, copyPath);
                }
            }
        });
    }

    @Test
    public void testCopyBigFile() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            int fileSize = 2 * 1024 * 1024; // in MB
            byte[] page = new byte[1024 * 64];
            Rnd rnd = new Rnd();

            for (int i = 0; i < page.length; i++) {
                page[i] = rnd.nextByte();
            }

            try (FileOutputStream fos = new FileOutputStream(temp)) {
                for (int i = 0; i < fileSize / page.length; i++) {
                    fos.write(page);
                }
            }

            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                try (Path copyPath = new Path().of(temp.getAbsolutePath()).put("-copy")) {
                    Files.copy(path.$(), copyPath.$());

                    Assert.assertEquals(fileSize, Files.length(copyPath.$()));
                    TestUtils.assertFileContentsEquals(path, copyPath);
                }
            }
        });
    }

    @Test
    public void testCopyRecursive() throws Exception {
        assertMemoryLeak(() -> {
            int mkdirMode = 509;
            try (Path src = new Path().of(temporaryFolder.getRoot().getAbsolutePath())) {
                File f1 = new File(Utf8s.toString(src.concat("file")));
                TestUtils.writeStringToFile(f1, "abcde");

                src.parent();
                src.concat("subdir");
                Assert.assertEquals(0, Files.mkdir(src.$(), mkdirMode));

                File f2 = new File(Utf8s.toString(src.concat("file2")));
                TestUtils.writeStringToFile(f2, "efgh");

                src.of(temporaryFolder.getRoot().getAbsolutePath());
                try (
                        Path dst = new Path().of(temporaryFolder.getRoot().getPath()).put("copy");
                        Path p2 = new Path().of(dst).slash()
                ) {
                    try {
                        Assert.assertEquals(0, TestFilesFacadeImpl.INSTANCE.copyRecursive(src, dst, mkdirMode));
                        dst.concat("file");
                        src.concat("file");
                        TestUtils.assertFileContentsEquals(src, dst);
                        dst.parent();
                        src.parent();

                        src.concat("subdir").concat("file2");
                        dst.concat("subdir").concat("file2");
                        TestUtils.assertFileContentsEquals(src, dst);
                    } finally {
                        Files.rmdir(p2, true);
                    }
                }
            }
        });
    }

    /**
     * A recursive copy or hard link whose destination directory, or its copy of a subdirectory, cannot be created
     * must close the source listing it has already opened. It used to return before the block that closes it,
     * leaving one open directory per failed call, which neither the fd count nor the memory tags show.
     */
    @Test
    public void testCopyRecursiveAndHardLinkRecursiveCloseListingWhenMkdirFails() throws Exception {
        assertMemoryLeak(() -> {
            final int mkdirMode = 509;
            final AtomicInteger openListings = new AtomicInteger();
            final AtomicReference<String> failingMkdir = new AtomicReference<>();
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public long findClose(long findPtr) {
                    if (findPtr > 0) {
                        openListings.decrementAndGet();
                    }
                    return super.findClose(findPtr);
                }

                @Override
                public long findFirst(LPSZ path) {
                    final long findPtr = super.findFirst(path);
                    if (findPtr > 0) {
                        openListings.incrementAndGet();
                    }
                    return findPtr;
                }

                @Override
                public int mkdir(LPSZ path, int mode) {
                    return Utf8s.stringFromUtf8Bytes(path).equals(failingMkdir.get()) ? -1 : super.mkdir(path, mode);
                }
            };
            final java.nio.file.Path root = temporaryFolder.newFolder().toPath().toRealPath();
            final java.nio.file.Path srcDir = root.resolve("src");
            java.nio.file.Files.createDirectories(srcDir.resolve("subdir"));
            java.nio.file.Files.writeString(srcDir.resolve("file"), "abcde");
            java.nio.file.Files.writeString(srcDir.resolve("subdir").resolve("file2"), "efgh");
            final int attempts = 10;
            try (Path src = new Path(); Path dst = new Path()) {
                for (boolean isHardLink : new boolean[]{false, true}) {
                    for (boolean isNested : new boolean[]{false, true}) {
                        final int descriptorsBefore = countOpenDescriptorsUnder(srcDir);
                        for (int i = 0; i < attempts; i++) {
                            final java.nio.file.Path dstDir = root.resolve("dst-" + isHardLink + "-" + isNested + "-" + i);
                            failingMkdir.set((isNested ? dstDir.resolve("subdir") : dstDir).toString());
                            src.of(srcDir.toString());
                            dst.of(dstDir.toString());
                            final int rc = isHardLink ? ff.hardLinkDirRecursive(src, dst, mkdirMode) : ff.copyRecursive(src, dst, mkdirMode);
                            Assert.assertEquals(-1, rc);
                        }
                        // /proc/self/fd is the operating system's own count, on Linux; the facade count holds everywhere
                        Assert.assertEquals("descriptors left open under the source [hardLink=" + isHardLink + ", nested=" + isNested + ']',
                                descriptorsBefore, countOpenDescriptorsUnder(srcDir));
                        Assert.assertEquals("source listings left open [hardLink=" + isHardLink + ", nested=" + isNested + ']',
                                0, openListings.get());
                    }
                }
            }
        });
    }

    /**
     * A file can vanish between the listing of its directory and its link or copy: the column purge job removes
     * superseded column files from a partition directory that DETACH or FORCE REINDEX is linking. The walk must skip
     * the vanished entry, as a walk that listed the directory after the removal would. A failure while the source is
     * still there must still fail the walk, and a failure other than a missing file must leave errno to the caller.
     */
    @Test
    public void testCopyRecursiveAndHardLinkRecursiveSkipEntryRemovedAfterListing() throws Exception {
        assertMemoryLeak(() -> {
            final int mkdirMode = 509;
            final AtomicReference<String> failure = new AtomicReference<>();
            final AtomicInteger failedSourceChecks = new AtomicInteger();
            final AtomicInteger fakeErrno = new AtomicInteger(-1);
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public int copy(LPSZ from, LPSZ to) {
                    return invoke(from) ? super.copy(from, to) : -1;
                }

                @Override
                public int errno() {
                    return fakeErrno.get() > -1 ? fakeErrno.get() : super.errno();
                }

                @Override
                public boolean exists(LPSZ path) {
                    if (failure.get() != null && Utf8s.endsWithAscii(path, failure.get())) {
                        failedSourceChecks.incrementAndGet();
                    }
                    return super.exists(path);
                }

                @Override
                public int hardLink(LPSZ src, LPSZ hardLink) {
                    return invoke(src) ? super.hardLink(src, hardLink) : -1;
                }

                // false when the operation must fail without touching the file system
                private boolean invoke(LPSZ src) {
                    final String name = Utf8s.stringFromUtf8Bytes(src);
                    if (name.endsWith("gone") || name.endsWith("gone2")) {
                        // a purge removes the file after the walk listed it
                        Assert.assertTrue(super.removeQuiet(src));
                        return true;
                    }
                    if (failure.get() != null && name.endsWith(failure.get())) {
                        return false;
                    }
                    return true;
                }
            };
            final java.nio.file.Path root = temporaryFolder.newFolder().toPath();
            final java.nio.file.Path srcDir = root.resolve("src");
            java.nio.file.Files.createDirectories(srcDir.resolve("subdir"));
            java.nio.file.Files.writeString(srcDir.resolve("keep"), "abcde");
            java.nio.file.Files.writeString(srcDir.resolve("subdir").resolve("keep2"), "efgh");
            try (Path src = new Path(); Path dst = new Path()) {
                for (boolean isHardLink : new boolean[]{false, true}) {
                    // the walk skips the files that vanish and links or copies the rest
                    java.nio.file.Files.writeString(srcDir.resolve("gone"), "x");
                    java.nio.file.Files.writeString(srcDir.resolve("subdir").resolve("gone2"), "y");
                    java.nio.file.Path dstDir = root.resolve("dst-" + isHardLink);
                    src.of(srcDir.toString());
                    dst.of(dstDir.toString());
                    Assert.assertEquals(0, isHardLink ? ff.hardLinkDirRecursive(src, dst, mkdirMode) : ff.copyRecursive(src, dst, mkdirMode));
                    Assert.assertEquals("abcde", java.nio.file.Files.readString(dstDir.resolve("keep")));
                    Assert.assertEquals("efgh", java.nio.file.Files.readString(dstDir.resolve("subdir").resolve("keep2")));
                    Assert.assertFalse(java.nio.file.Files.exists(dstDir.resolve("gone")));
                    Assert.assertFalse(java.nio.file.Files.exists(dstDir.resolve("subdir").resolve("gone2")));
                    Assert.assertFalse(java.nio.file.Files.exists(srcDir.resolve("gone")));

                    // a missing-file error while the source is still there fails the walk
                    failure.set("keep2");
                    fakeErrno.set(CairoException.ERRNO_FILE_DOES_NOT_EXIST);
                    failedSourceChecks.set(0);
                    dstDir = root.resolve("dst-enoent-" + isHardLink);
                    dst.of(dstDir.toString());
                    Assert.assertEquals(-1, isHardLink ? ff.hardLinkDirRecursive(src, dst, mkdirMode) : ff.copyRecursive(src, dst, mkdirMode));
                    Assert.assertEquals(1, failedSourceChecks.get());

                    // any other error fails the walk without probing the source, which could change errno
                    fakeErrno.set(18);
                    failedSourceChecks.set(0);
                    dstDir = root.resolve("dst-exdev-" + isHardLink);
                    dst.of(dstDir.toString());
                    Assert.assertEquals(-1, isHardLink ? ff.hardLinkDirRecursive(src, dst, mkdirMode) : ff.copyRecursive(src, dst, mkdirMode));
                    Assert.assertEquals(0, failedSourceChecks.get());
                    failure.set(null);
                    fakeErrno.set(-1);
                }
            }
        });
    }

    /**
     * On a file system that reports no entry types (XFS without ftype, some FUSE and network file systems) the
     * recursive copy and hard link must ask whether an entry is a directory; they used to open every file as a
     * directory and fail with ENOTDIR. A file system that reports types must not pay for the question.
     */
    @Test
    public void testCopyRecursiveAndHardLinkRecursiveWhenEntryTypesAreUnknown() throws Exception {
        assertMemoryLeak(() -> {
            final int mkdirMode = 509;
            final AtomicBoolean isEntryTypeUnknown = new AtomicBoolean();
            final AtomicInteger dirChecks = new AtomicInteger();
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public int findType(long findPtr) {
                    return isEntryTypeUnknown.get() ? Files.DT_UNKNOWN : super.findType(findPtr);
                }

                @Override
                public boolean isDirOrSoftLinkDir(LPSZ path) {
                    dirChecks.incrementAndGet();
                    return super.isDirOrSoftLinkDir(path);
                }
            };
            final java.nio.file.Path root = temporaryFolder.newFolder().toPath();
            final java.nio.file.Path srcDir = root.resolve("src");
            java.nio.file.Files.createDirectories(srcDir.resolve("subdir").resolve("nested"));
            java.nio.file.Files.writeString(srcDir.resolve("file"), "abcde");
            java.nio.file.Files.writeString(srcDir.resolve("subdir").resolve("file2"), "efgh");
            java.nio.file.Files.writeString(srcDir.resolve("subdir").resolve("nested").resolve("file3"), "ij");
            try (Path src = new Path(); Path dst = new Path()) {
                for (boolean isUnknown : new boolean[]{false, true}) {
                    for (boolean isHardLink : new boolean[]{false, true}) {
                        final java.nio.file.Path dstDir = root.resolve("dst-" + isUnknown + "-" + isHardLink);
                        src.of(srcDir.toString());
                        dst.of(dstDir.toString());
                        dirChecks.set(0);
                        isEntryTypeUnknown.set(isUnknown);
                        final int rc;
                        try {
                            rc = isHardLink ? ff.hardLinkDirRecursive(src, dst, mkdirMode) : ff.copyRecursive(src, dst, mkdirMode);
                        } finally {
                            isEntryTypeUnknown.set(false);
                        }
                        Assert.assertEquals(0, rc);
                        Assert.assertEquals("one directory check per entry listed as unknown, none for typed entries", isUnknown ? 5 : 0, dirChecks.get());
                        Assert.assertEquals("abcde", java.nio.file.Files.readString(dstDir.resolve("file")));
                        Assert.assertEquals("efgh", java.nio.file.Files.readString(dstDir.resolve("subdir").resolve("file2")));
                        Assert.assertEquals("ij", java.nio.file.Files.readString(dstDir.resolve("subdir").resolve("nested").resolve("file3")));
                    }
                }
            }
        });
    }

    @Test
    public void testDeatch() throws Exception {
        assertMemoryLeak(() -> {
            int fdFake = 123;
            long fd = Files.createUniqueFd(fdFake);
            Files.detach(fd);
        });
    }

    @Test
    public void testDeleteDir() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            File r = temporaryFolder.newFolder("to_delete");
            Assert.assertTrue(new File(r, "a" + Files.SEPARATOR + "b" + Files.SEPARATOR + "c" + Files.SEPARATOR + "d").mkdirs());
            Assert.assertTrue(new File(r, "d" + Files.SEPARATOR + "e" + Files.SEPARATOR + "f").mkdirs());
            touch(new File(r, "a" + Files.SEPARATOR + "1.txt"));
            touch(new File(r, "a" + Files.SEPARATOR + "b" + Files.SEPARATOR + "2.txt"));
            touch(new File(r, "a" + Files.SEPARATOR + "b" + Files.SEPARATOR + "c" + Files.SEPARATOR + "3.txt"));
            touch(new File(r, "d" + Files.SEPARATOR + "1.txt"));
            touch(new File(r, "d" + Files.SEPARATOR + "e" + Files.SEPARATOR + "2.txt"));
            touch(new File(r, "d" + Files.SEPARATOR + "e" + Files.SEPARATOR + "f" + Files.SEPARATOR + "3.txt"));

            try (
                    Path targetPath = new Path().of(r.getAbsolutePath()).concat("d");
                    Path linkPath = new Path().of(r.getAbsolutePath()).concat("a").concat("link_to_d")
            ) {
                Assert.assertEquals(0, Files.softLink(targetPath.$(), linkPath.$()));
                Assert.assertTrue(Files.isSoftLink(linkPath.$()));

                targetPath.of(r.getAbsolutePath());
                linkPath.of(r.getParentFile().getAbsolutePath()).concat("start_here");
                Assert.assertEquals(0, Files.softLink(targetPath.$(), linkPath.$()));
                Assert.assertTrue(Files.isSoftLink(linkPath.$()));

                Assert.assertTrue(Files.rmdir(linkPath, true));
                Assert.assertFalse(new File(linkPath.toString()).exists());
                Assert.assertTrue(r.exists());
                Assert.assertEquals(0L, Files.getDirSize(targetPath));
                Assert.assertTrue(Files.rmdir(targetPath.slash(), true));
                Assert.assertFalse(r.exists());
            }
        });
    }

    @Test
    public void testDeleteOpenFile() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                File f = temporaryFolder.newFile();
                long fd = Files.openRW(path.of(f.getAbsolutePath()).$());
                Assert.assertTrue(Files.exists(fd));
                Assert.assertTrue(TestUtils.remove(path.$()));
                Assert.assertFalse(Files.exists(fd));
                Files.close(fd);
            }
        });
    }

    @Test
    public void testDirectoryContentSize() throws Exception {
        String content = "Disk partitioning is the creation of one or more regions on secondary storage," + System.lineSeparator() +
                "so that each region can be managed separately. These regions are called partitions." + System.lineSeparator() +
                "The disk stores the information about the partitions' locations and sizes in an area" + System.lineSeparator() +
                "known as the partition table that the operating system reads before any other part of" + System.lineSeparator() +
                "the disk. Each partition then appears to the operating system as a distinct 'logical'" + System.lineSeparator() +
                "disk that uses part of the actual disk." + System.lineSeparator();
        assertMemoryLeak(() -> {
            File noDir = temporaryFolder.newFolder("данные", "no");
            try (Path path = new Path().of(noDir.getParentFile().getAbsolutePath())) {
                int rootLen = path.size();
                createTempFile(path, "prose.txt", content);
                long baseSize = Files.getDirSize(path.parent());
                createTempFile(path, "dinner.txt", content);
                createTempFile(path.parent(), "apple.txt", content);
                createTempFile(path.parent().concat("no"), "lunch.txt", content);
                createTempFile(path.parent(), "ребенок.txt", content);
                Assert.assertEquals(5 * baseSize, Files.getDirSize(path.trimTo(rootLen)));
                Assert.assertEquals(2 * baseSize, Files.getDirSize(path.concat("no")));
                Assert.assertEquals(0L, Files.getDirSize(path.concat("ребенок.txt")));
            }
        });
    }

    @Test
    public void testDirectoryContentSizeDepthLimit() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final String root = temporaryFolder.newFolder("deep").getAbsolutePath();
            try (Path path = new Path().of(root)) {
                // a 10-byte file at every nesting level, from the root (depth 0) down to depth 69
                for (int depth = 0; depth < 70; depth++) {
                    if (depth > 0) {
                        Assert.assertEquals(0, Files.mkdir(path.concat("d").$(), 0755));
                    }
                    final int len = path.size();
                    createTempFile(path, "f", "0123456789");
                    path.trimTo(len);
                }
                // the walk does not descend below depth 63, which bounds its stack and descriptor use
                Assert.assertEquals(64 * 10, Files.getDirSize(path.of(root)));
            }
        });
    }

    @Test
    public void testDirectoryContentSizeNonExistingDirectory() {
        try (Path path = new Path().of("banana")) {
            Assert.assertEquals(0L, Files.getDirSize(path));
        }
    }

    @Test
    public void testDirectoryContentSizeOfFile() throws IOException {
        String content = "nothing to report";
        File dir = temporaryFolder.newFolder("banana");
        try (Path path = new Path().of(dir.getAbsolutePath())) {
            createTempFile(path, "small.txt", content);
            Assert.assertEquals(0L, Files.getDirSize(path));
        }
    }

    @Test
    public void testDirectoryContentSizeSymlinkCycle() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final String root = temporaryFolder.newFolder("cycle", "sub").getParentFile().getAbsolutePath();
            try (Path path = new Path(); Path link = new Path()) {
                createTempFile(path.of(root), "a.d", "0123456789");
                createTempFile(path.of(root).concat("sub"), "b.d", "01234");
                // links back to an ancestor and to the directory itself
                Assert.assertEquals(0, Files.softLink(path.of(root).$(), link.of(root).concat("sub").concat("up").$()));
                Assert.assertEquals(0, Files.softLink(path.of(root).$(), link.of(root).concat("self").$()));
                // the walk stops at directories already on its descent path, so it terminates
                // and counts each file once
                Assert.assertEquals(15, Files.getDirSize(path.of(root)));
                // sub/up leads to the root, which holds a.d, and the root leads back to sub
                Assert.assertEquals(15, Files.getDirSize(path.of(root).concat("sub")));
            }
        });
    }

    @Test
    public void testDirectoryContentSizeWithLinks() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        String content = "RDBMSs favor consistency over availability and performance which" + System.lineSeparator() +
                "complicates scaling the system horizontally with efficiency in big data" + System.lineSeparator() +
                "scenarios. As a result, new DBMSs were developed to relax some consistency " + System.lineSeparator() +
                "constraints and provide better scalability and performance. Many new technologies," + System.lineSeparator() +
                "therefore, were introduced including wide-column stores Google Bigtable, " + System.lineSeparator() +
                "Apache Cassandra, Apache HBase; key-value stores DynamoDB, LevelDB, and RocksDB;" + System.lineSeparator() +
                "document-based stores AsterixDB, ArangoDB, and MongoDB; column-oriented" + System.lineSeparator() +
                "stores Apache Druid and ClickHouse; graph stores Neo4j. However, the evolution" + System.lineSeparator() +
                "of time-series applications in big data environments like large-scale scientific" + System.lineSeparator() +
                "experiments, Internet of Things (IoT), IT infrastructure monitoring, industrial" + System.lineSeparator() +
                "control systems, and forecasting and financial trends allowed the" + System.lineSeparator() +
                "emergence of many Time-Series Databases (TSDB) technologies." + System.lineSeparator();
        assertMemoryLeak(() -> {
            File dbDir = temporaryFolder.newFolder("db", "table", "partition");
            File backupDir = temporaryFolder.newFolder("backup", "table", "partition" + TableUtils.ATTACHABLE_DIR_MARKER);
            File tmpDir = temporaryFolder.newFolder("tmp");
            try (
                    Path dbPath = new Path().of(dbDir.getParentFile().getParentFile().getAbsolutePath());
                    Path backupPath = new Path().of(backupDir.getParentFile().getParentFile().getAbsolutePath());
                    Path auxPath = new Path()
            ) {
                int dbPathLen = dbPath.size();
                int backupPathLen = backupPath.size();
                createTempFile(auxPath.of(tmpDir.getAbsolutePath()), "for_size.d", content);
                long baseSize = Files.getDirSize(auxPath.parent());

                // create files at table level
                createTempFile(dbPath.concat("table"), "_meta", content);
                createTempFile(dbPath.parent(), "_txn", content);
                createTempFile(dbPath.parent(), "_cv", content);

                // create files at partition level
                createTempFile(dbPath.parent().concat("partition"), "timestamp.d", content);
                createTempFile(dbPath.parent(), "column0.d", content);
                createTempFile(dbPath.parent(), "column1.d", content);

                // create a link to a file
                Assert.assertEquals(0, Files.softLink(
                        dbPath.parent().concat("timestamp.d").$(),
                        auxPath.of(dbPath).parent().concat("timestamp_copy.d").$())
                );

                // create files in backup
                createTempFile(backupPath.concat("table"), "_meta", content);
                createTempFile(backupPath.parent(), "_txn", content);
                createTempFile(backupPath.parent(), "_cv", content);
                createTempFile(backupPath.parent().concat("partition" + TableUtils.ATTACHABLE_DIR_MARKER), "timestamp.d", content);
                createTempFile(backupPath.parent(), "column0.d", content);
                createTempFile(backupPath.parent(), "column1.d", content);

                // create an "attachable" partition
                Assert.assertEquals(0, Files.softLink(
                        backupPath.parent().$(),
                        dbPath.parent().parent().concat("partitionB").$()));

                // structure:
                // db/table/_meta
                // db/table/_txn
                // db/table/_cv
                // db/table/partition
                // db/table/partition/timestamp.d
                // db/table/partition/timestamp_copy.d -> db/table/partition/timestamp.d
                // db/table/partition/column0.d
                // db/table/partition/column1.d
                // db/table/partitionB -> backup/table/partition.attachable/
                // backup/table/_meta
                // backup/table/_txn
                // backup/table/_cv
                // backup/table/partition.attachable/
                // backup/table/partition.attachable/timestamp.d
                // backup/table/partition.attachable/column0.d
                // backup/table/partition.attachable/column1.d

                Assert.assertEquals(9 * baseSize, Files.getDirSize(dbPath.trimTo(dbPathLen)));
                Assert.assertEquals(9 * baseSize, Files.getDirSize(dbPath.concat("table")));
                Assert.assertEquals(3 * baseSize, Files.getDirSize(dbPath.concat("partition")));
                Assert.assertEquals(3 * baseSize, Files.getDirSize(dbPath.parent().concat("partitionB")));
                Assert.assertEquals(0L, Files.getDirSize(dbPath.concat("timestamp.d")));
                Assert.assertEquals(baseSize, Files.length(dbPath.$()));
                Assert.assertEquals(6 * baseSize, Files.getDirSize(backupPath.trimTo(backupPathLen)));
                Assert.assertEquals(6 * baseSize, Files.getDirSize(backupPath.concat("table")));
                Assert.assertEquals(3 * baseSize, Files.getDirSize(backupPath.concat("partition" + TableUtils.ATTACHABLE_DIR_MARKER)));
                Assert.assertEquals(15 * baseSize,
                        Files.getDirSize(dbPath.trimTo(dbPathLen)) + Files.getDirSize(backupPath.trimTo(backupPathLen))
                );
            }
        });
    }

    @Test
    public void testFailsToAllocateWhenNotEnoughSpace() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                long fd = Files.openRW(path.$());
                Assert.assertEquals(5, Files.length(path.$()));

                try {
                    long tb10 = 1024L * 1024L * 1024L * 1024L * 10; // 10TB
                    boolean success = Files.allocate(fd, tb10);
                    Assert.assertFalse("Allocation should fail on reasonable hard disk size", success);
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFdCache() {
        for (int index = 0; index < 128; index++) {
            int NON_CACHED = (2 << 30);
            long fd = Numbers.encodeLowHighInts(index | NON_CACHED, 3342);
            int fdKind = (Numbers.decodeLowInt(fd) >>> 30) & 3;
            Assert.assertTrue(fdKind > 1);

            int RO_MASK = 0;
            fd = Numbers.encodeLowHighInts(index | RO_MASK, 78234);
            fdKind = (Numbers.decodeLowInt(fd) >>> 30) & 3;
            Assert.assertEquals(0, fdKind);
        }
    }

    @Test
    public void testFindPathOfFd() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        assertMemoryLeak(() -> {
            final File file = temporaryFolder.newFile("a.d");
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long fd = Files.openRW(path.$());
                try {
                    // the OS names a file by its real path: on macOS the temp dir is under /var -> /private/var
                    Assert.assertEquals(realPath(file), Files.findPathOfFd(fd));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfFdAfterRename() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        assertMemoryLeak(() -> {
            final File file = temporaryFolder.newFile("a.d");
            final File renamed = new File(file.getParentFile(), "b.d");
            try (
                    Path path = new Path().of(file.getAbsolutePath());
                    Path renamedPath = new Path().of(renamed.getAbsolutePath())
            ) {
                final long fd = Files.openRW(path.$());
                try {
                    Assert.assertEquals(Files.FILES_RENAME_OK, Files.rename(path.$(), renamedPath.$()));
                    Assert.assertEquals(realPath(renamed), Files.findPathOfFd(fd));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfFdOfDeletedFile() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        // Windows names a deleted file by where its volume keeps it, which depends on the delete semantics
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final File file = temporaryFolder.newFile("a.d");
            final String realPath = realPath(file);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long fd = Files.openRW(path.$());
                try {
                    Assert.assertTrue(Files.remove(path.$()));
                    // Linux names it by the path it had, macOS by none: it is in no directory
                    Assert.assertEquals(Os.isLinux() ? realPath : null, Files.findPathOfFd(fd));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfFdOfDirectory() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        // the directory barriers flush a directory descriptor, and Windows takes none
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final File dir = temporaryFolder.newFolder("db");
            try (Path path = new Path().of(dir.getAbsolutePath())) {
                final long fd = Files.openRO(path.$());
                try {
                    Assert.assertEquals(realPath(dir), Files.findPathOfFd(fd));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfFdOfNoFile() {
        Assert.assertNull(Files.findPathOfFd(-1));
    }

    @Test
    public void testFindPathOfFdThroughSoftLink() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        // a table IN VOLUME is a soft link, and creating one on Windows takes a privilege CI may not have
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final File volume = temporaryFolder.newFolder("volume");
            final File link = new File(temporaryFolder.getRoot(), "link");
            try (
                    Path volumePath = new Path().of(volume.getAbsolutePath());
                    Path linkPath = new Path().of(link.getAbsolutePath())
            ) {
                Assert.assertEquals(0, Files.softLink(volumePath.$(), linkPath.$()));
                linkPath.concat("a.d");
                final long fd = Files.openRW(linkPath.$());
                try {
                    // the OS names the file by the link's target
                    Assert.assertEquals(realPath(volume) + Files.SEPARATOR + "a.d", Files.findPathOfFd(fd));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfMapping() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        assertMemoryLeak(() -> {
            final File file = temporaryFolder.newFile("a.d");
            final long size = 2 * Files.PAGE_SIZE;
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long fd = Files.openRW(path.$());
                try {
                    Assert.assertTrue(Files.allocate(fd, size));
                    final long address = Files.mmap(fd, size, 0, Files.MAP_RW, MemoryTag.MMAP_DEFAULT);
                    try {
                        final String expected = realPath(file);
                        // msync names the mapping's first byte, but any byte of it names the file
                        Assert.assertEquals(expected, Files.findPathOfMapping(address));
                        Assert.assertEquals(expected, Files.findPathOfMapping(address + Files.PAGE_SIZE + 7));
                        Assert.assertEquals(expected, Files.findPathOfMapping(address + size - 1));
                    } finally {
                        Files.munmap(address, size, MemoryTag.MMAP_DEFAULT);
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfMappingOfDeletedFile() throws Exception {
        Assume.assumeTrue(Files.isPathLookupSupported());
        // Windows does not delete a mapped file
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final File file = temporaryFolder.newFile("a.d");
            final String realPath = realPath(file);
            final long size = Files.PAGE_SIZE;
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long fd = Files.openRW(path.$());
                try {
                    Assert.assertTrue(Files.allocate(fd, size));
                    final long address = Files.mmap(fd, size, 0, Files.MAP_RW, MemoryTag.MMAP_DEFAULT);
                    try {
                        Assert.assertTrue(Files.remove(path.$()));
                        // Linux names it by the path it had, macOS by none: it is in no directory
                        Assert.assertEquals(Os.isLinux() ? realPath : null, Files.findPathOfMapping(address));
                    } finally {
                        Files.munmap(address, size, MemoryTag.MMAP_DEFAULT);
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testFindPathOfMappingOfNoFile() throws Exception {
        assertMemoryLeak(() -> {
            final long address = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
            try {
                Assert.assertNull(Files.findPathOfMapping(address));
            } finally {
                Unsafe.free(address, 64, MemoryTag.NATIVE_DEFAULT);
            }
            // above every mapping
            Assert.assertNull(Files.findPathOfMapping(-1));
        });
    }

    @Test
    public void testGetFileSystemStatusTellsApfsByName() throws Exception {
        // macOS numbers file system types in the order it loads them: HFS+ takes 0x19 on macOS 26, a number APFS had on
        // macOS 15. The status must follow the name of the file system, on disk images of both.
        Assume.assumeTrue(Os.isOSX());
        assertFileSystemStatusOfImage("APFS", "apfs", true);
        assertFileSystemStatusOfImage("HFS+", "hfs", false);
    }

    @Test
    public void testHardLinkAsciiName() throws Exception {
        assertHardLinkPreservesFileContent("some_column.d");
    }

    @Test
    public void testHardLinkFailuresSrcDoesNotExist() throws Exception {
        assertMemoryLeak(() -> {
            File dbRoot = temporaryFolder.newFolder("dbRoot");
            Path srcFilePath = null;
            Path hardLinkFilePath = null;
            try {
                srcFilePath = new Path().of(dbRoot.getAbsolutePath()).concat("some_column.d");
                hardLinkFilePath = new Path().of(srcFilePath).put(".1");
                Assert.assertEquals(-1, Files.hardLink(srcFilePath.$(), hardLinkFilePath.$()));
            } finally {
                Misc.free(srcFilePath);
                Misc.free(hardLinkFilePath);
            }
        });
    }

    @Test
    public void testHardLinkNonAsciiName() throws Exception {
        assertHardLinkPreservesFileContent("いくつかの列.d");
    }

    @Test
    public void testHardLinkRecursive() throws Exception {
        assertMemoryLeak(() -> {
            int mkdirMode = 509;
            try (Path src = new Path().of(temporaryFolder.getRoot().getAbsolutePath())) {
                File f1 = new File(Utf8s.toString(src.concat("file")));
                TestUtils.writeStringToFile(f1, "abcde");

                src.parent();
                src.concat("subdir");
                Assert.assertEquals(0, Files.mkdir(src.$(), mkdirMode));

                File f2 = new File(Utf8s.toString(src.concat("file2")));
                TestUtils.writeStringToFile(f2, "efgh");

                src.of(temporaryFolder.getRoot().getAbsolutePath());
                try (
                        Path dst = new Path().of(temporaryFolder.getRoot().getPath()).put("copy");
                        Path p2 = new Path().of(dst).slash()
                ) {
                    try {
                        Assert.assertEquals(0, TestFilesFacadeImpl.INSTANCE.hardLinkDirRecursive(src, dst, mkdirMode));

                        dst.concat("file");
                        src.concat("file");
                        TestUtils.assertFileContentsEquals(src, dst);
                        dst.parent();
                        src.parent();

                        src.concat("subdir").concat("file2");
                        dst.concat("subdir").concat("file2");
                        TestUtils.assertFileContentsEquals(src, dst);
                    } finally {
                        Files.rmdir(p2, true);
                    }
                }
            }
        });
    }

    @Test
    public void testIsDirOrSoftLinkDir() throws Exception {
        // Technically, the code _should_ (and is) supported on Windows too.
        // That said it requires Admin or Developer mode enabled on Windows. It runs just fine on CI, but fails to run
        // on most desktop machines. On Windows this is thus hidden behind an environment variable.
        final boolean testSymlinks = !Os.isWindows() || "1".equals(System.getenv("QDB_TEST_WINDOWS_SYMLINKS"));
        final File baseDir = temporaryFolder.newFolder();

        setupPath(baseDir, "empty_dir/");
        setupPath(baseDir, "file");
        setupPath(baseDir, "dir_with_a_file/file");
        setupPath(baseDir, "dir_with_an_empty_dir/dir/");

        if (testSymlinks) {
            setupPath(baseDir, "link_to_file -> file");
            setupPath(baseDir, "link_to_empty_dir -> empty_dir/");
            setupPath(baseDir, "link_to_dir_with_a_file -> dir_with_a_file/");
            setupPath(baseDir, "link_to_dir_with_an_empty_dir -> dir_with_an_empty_dir/");
            setupPath(baseDir, "nonexistent"); // deleted later
            setupPath(baseDir, "link_to_nonexistent -> nonexistent");
            setupPath(baseDir, "link_to_link_to_file -> link_to_file");
            setupPath(baseDir, "link_to_link_to_empty_dir -> link_to_empty_dir");
            setupPath(baseDir, "link_to_link_to_dir_with_a_file -> link_to_dir_with_a_file");
            setupPath(baseDir, "link_to_link_to_dir_with_an_empty_dir -> link_to_dir_with_an_empty_dir");
            setupPath(baseDir, "link_to_link_to_nonexistent -> link_to_nonexistent");

            final File nonexistent = new File(baseDir, "nonexistent");
            Assert.assertTrue(nonexistent.delete());
            Assert.assertFalse(nonexistent.exists());
        }

        assertMemoryLeak(() -> {
            Assert.assertFalse(isDirOrSoftLinkDir(baseDir, "something/that/does/not/exist"));
            Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "empty_dir/"));
            Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "empty_dir/."));
            Assert.assertFalse(isDirOrSoftLinkDir(baseDir, "file"));
            Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "dir_with_a_file/"));
            Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "dir_with_an_empty_dir/"));
            Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "dir_with_an_empty_dir/dir/.."));

            if (testSymlinks) {
                Assert.assertFalse(isDirOrSoftLinkDir(baseDir, "link_to_file"));
                Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "link_to_empty_dir"));
                Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "link_to_dir_with_a_file"));
                Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "link_to_dir_with_an_empty_dir"));
                Assert.assertFalse(isDirOrSoftLinkDir(baseDir, "link_to_nonexistent"));
                Assert.assertFalse(isDirOrSoftLinkDir(baseDir, "link_to_link_to_file"));
                Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "link_to_link_to_empty_dir"));
                Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "link_to_link_to_dir_with_a_file"));
                Assert.assertTrue(isDirOrSoftLinkDir(baseDir, "link_to_link_to_dir_with_an_empty_dir"));
                Assert.assertFalse(isDirOrSoftLinkDir(baseDir, "link_to_link_to_nonexistent"));
            }
        });
    }

    @Test
    public void testIsPageCacheResident() throws Exception {
        // mincore(2) reports which pages of a mapping are in memory: those a read brought in,
        // not those that nothing read. Only Linux asks; elsewhere no range is in memory.
        assertMemoryLeak(() -> {
            // a sparse file: nothing of it is in memory until something reads it
            final long fileSize = 64 * 1024 * 1024;
            final long readSize = 4 * 1024 * 1024;
            final File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                final long fdrw = Files.openRW(path.$());
                try {
                    Assert.assertTrue(Files.truncate(fdrw, fileSize));
                } finally {
                    Files.close(fdrw);
                }
                final long fd = Files.openRO(path.$());
                try {
                    final long address = Files.mmap(fd, fileSize, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                    try {
                        final boolean isLinux = Os.isLinux();
                        final long pageSize = Files.PAGE_SIZE;
                        Assert.assertFalse(Files.isPageCacheResident(address, pageSize));
                        long sink = 0;
                        for (long p = 0; p < readSize; p += pageSize) {
                            sink += Unsafe.getByte(address + p);
                        }
                        Assert.assertEquals(0, sink);
                        // 1,024 pages of 4 KiB: more than one mincore(2) call reports on
                        Assert.assertEquals(isLinux, Files.isPageCacheResident(address, readSize));
                        Assert.assertEquals(isLinux, FilesFacadeImpl.INSTANCE.isPageCacheResident(address, readSize));
                        // a range inside a page
                        Assert.assertEquals(isLinux, Files.isPageCacheResident(address + 100, 10));
                        // a worker thread, which binds as a carrier, see CarrierIdentity, gets the same answers
                        runOnCarrier(() -> {
                            Assert.assertEquals(isLinux, Files.isPageCacheResident(address, readSize));
                            Assert.assertEquals(isLinux, FilesFacadeImpl.INSTANCE.isPageCacheResident(address, readSize));
                            Assert.assertFalse(Files.isPageCacheResident(address + fileSize - readSize, readSize));
                            Assert.assertFalse(Files.isPageCacheResident(address, fileSize));
                        });
                        // The far end of the file, which nothing read: the fault read-around that
                        // brought the first 4 MiB in reaches no further than a few hundred KiB past them.
                        Assert.assertFalse(Files.isPageCacheResident(address + fileSize - readSize, readSize));
                        Assert.assertFalse(Files.isPageCacheResident(address + fileSize - 1, 1));
                        // a range in memory at its start only: a later mincore(2) call finds the gap
                        Assert.assertFalse(Files.isPageCacheResident(address, fileSize));
                        Assert.assertFalse(FilesFacadeImpl.INSTANCE.isPageCacheResident(address, fileSize));
                        // nothing to report on
                        Assert.assertFalse(Files.isPageCacheResident(address, 0));
                        Assert.assertFalse(Files.isPageCacheResident(address, -1));
                        // mincore(2) fails on a range that nothing maps
                        Assert.assertFalse(Files.isPageCacheResident(0, pageSize));
                    } finally {
                        Files.munmap(address, fileSize, MemoryTag.MMAP_DEFAULT);
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testLastModified() throws Exception {
        LogFactory.getLog(FilesTest.class); // so that it is not accounted in assertMemoryLeak
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                assertLastModified(path, DateFormatUtils.parseUTCDate("2015-10-17T10:00:00.000Z"));
                assertLastModified(path, 122222212222L);
            }
        });
    }

    @Test
    public void testLastModifiedOfDirectory() throws Exception {
        assertMemoryLeak(() -> {
            final String dir = temporaryFolder.newFolder("mtime").getAbsolutePath();
            try (Path path = new Path()) {
                final long before = Files.getLastModified(path.of(dir).$());
                Assert.assertTrue(before > 0);
                // file systems take timestamps from a clock that ticks every few milliseconds
                Os.sleep(50);
                // creating an entry changes the modification time of the directory, which
                // TableDiskSizeCache relies on
                createTempFile(path.of(dir), "f.d", "data");
                Assert.assertTrue(Files.getLastModified(path.of(dir).$()) > before);
            }
        });
    }

    @Test
    public void testListDir() throws Exception {
        assertMemoryLeak(() -> {
            String temp = temporaryFolder.getRoot().getAbsolutePath();
            ObjList<String> names = new ObjList<>();
            try (Path path = new Path().of(temp)) {
                try (Path cp = new Path()) {
                    Assert.assertTrue(Files.touch(cp.of(temp).concat("a.txt").$()));
                    StringSink nameSink = new StringSink();
                    long pFind = Files.findFirst(path.$());
                    Assert.assertTrue(pFind != 0);
                    try {
                        do {
                            nameSink.clear();
                            Utf8s.utf8ToUtf16Z(Files.findName(pFind), nameSink);
                            names.add(nameSink.toString());
                        } while (Files.findNext(pFind) > 0);
                    } finally {
                        Files.findClose(pFind);
                    }
                }
            }

            names.sort(Chars::compare);

            Assert.assertEquals("[.,..,a.txt]", names.toString());
        });
    }

    @Test
    public void testListNonExistingDir() throws Exception {
        assertMemoryLeak(() -> {
            String temp = temporaryFolder.getRoot().getAbsolutePath();
            try (Path path = new Path().of(temp).concat("xyz")) {
                long pFind = Files.findFirst(path.$());
                Assert.assertEquals("failed os=" + Os.errno(), 0, pFind);
            }
        });
    }

    @Test
    public void testLongFd() {
        long unuqFd = Numbers.encodeLowHighInts(1000, -1);
        Assert.assertTrue(unuqFd < 0);
    }

    @Test
    public void testLongFd2() {
        long unuqFd = Numbers.encodeLowHighInts(Integer.MAX_VALUE, 1000);
        Assert.assertTrue(unuqFd > 0);
    }

    @Test
    public void testMadviseWillNeedCountsOnlyAcceptedRequests() {
        // no mapping holds the first page of the address space, so madvise(2) fails the
        // request with ENOMEM, and madviseWillNeed() does not count it. Other platforms
        // send nothing.
        final int errnoNoMemory = 12;
        Assert.assertEquals(0, Files.madviseWillNeed(0, Files.PAGE_SIZE));
        if (Os.isLinux()) {
            Assert.assertEquals(errnoNoMemory, Os.errno());
        }
        Assert.assertEquals(0, FilesFacadeImpl.INSTANCE.madviseWillNeed(0, Files.PAGE_SIZE));
    }

    @Test
    public void testMadviseWillNeedSplitsTheRangeIntoRequests() throws Exception {
        // Linux reads at most its readahead size of one MADV_WILLNEED request and drops the
        // rest, so madviseWillNeed() sends a range as page-aligned requests of at most
        // 128 KiB, and counts the ones the kernel accepts. Other platforms send nothing.
        assertMemoryLeak(() -> {
            final long fileSize = 1024 * 1024;
            final File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                final long fdrw = Files.openRW(path.$());
                try {
                    Assert.assertTrue(Files.allocate(fdrw, fileSize));
                } finally {
                    Files.close(fdrw);
                }
                final long fd = Files.openRO(path.$());
                try {
                    final long address = Files.mmap(fd, fileSize, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                    try {
                        final boolean isLinux = Os.isLinux();
                        Assert.assertEquals(isLinux, Files.isMadviseWillNeedSupported());
                        Assert.assertEquals(isLinux, FilesFacadeImpl.INSTANCE.isMadviseWillNeedSupported());
                        final long requestSize = 128 * 1024;
                        Assert.assertEquals(requestSize, Files.MADV_WILLNEED_REQUEST_SIZE);
                        // the whole file
                        Assert.assertEquals(isLinux ? 8 : 0, Files.madviseWillNeed(address, fileSize));
                        Assert.assertEquals(isLinux ? 8 : 0, FilesFacadeImpl.INSTANCE.madviseWillNeed(address, fileSize));
                        // a range that ends inside a request takes a request for its tail:
                        // 100 + 300 KiB from the start of the mapping
                        Assert.assertEquals(isLinux ? 3 : 0, Files.madviseWillNeed(address + 100, 300 * 1024));
                        // madvise(2) rejects a start that is not page-aligned, so the requests of a
                        // range that starts inside a page start at that page: 256 KiB from 100 bytes
                        // into the page end 100 bytes past the second request and take a third
                        Assert.assertEquals(isLinux ? 3 : 0, Files.madviseWillNeed(address + 100, 2 * requestSize));
                        // a range that ends on a request boundary
                        Assert.assertEquals(isLinux ? 2 : 0, Files.madviseWillNeed(address, 2 * requestSize));
                        Assert.assertEquals(isLinux ? 1 : 0, Files.madviseWillNeed(address + fileSize - 1, 1));
                        // nothing to ask for
                        Assert.assertEquals(0, Files.madviseWillNeed(address, 0));
                        Assert.assertEquals(0, Files.madviseWillNeed(address, -1));
                        // the advice changes nothing the mapping reads
                        Assert.assertEquals(0, Unsafe.getByte(address + fileSize - 1));
                    } finally {
                        Files.munmap(address, fileSize, MemoryTag.MMAP_DEFAULT);
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testMixedIOConcurrent() throws Exception {
        final FilesFacade ff = TestFilesFacadeImpl.INSTANCE;

        // This test aims to follow write pattern possible when handling O3 tasks.
        // Concurrent mmap-based writes and pwrite() may break read-your-write
        // guarantee on certain file systems.
        Assume.assumeTrue(ff.allowMixedIO(temporaryFolder.getRoot().getAbsolutePath()));

        File file = temporaryFolder.newFile();
        final int fileSize = 2 * 1024 * 1024; // in MB
        final long valueInMem = 42;

        AtomicInteger errors = new AtomicInteger();

        long srcMem = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        Unsafe.putLong(srcMem, valueInMem);

        long fd = -1;
        long mmapMem = 0;
        try (Path dstPath = new Path().of(file.getAbsolutePath())) {
            Assert.assertTrue(Files.exists(dstPath.$()));
            fd = Files.openRW(dstPath.$());
            mmapMem = TableUtils.mapRW(ff, fd, fileSize, MemoryTag.MMAP_DEFAULT);

            final long finalFd = fd;
            long finalMmapMem = mmapMem;
            Thread th1 = new Thread(() -> {
                for (long offset = 0; offset < fileSize; offset += 2 * Long.BYTES) {
                    long res = Files.write(finalFd, srcMem, Long.BYTES, offset);
                    if (res < 0) {
                        errors.incrementAndGet();
                        break;
                    }
                    long valueOnDisk = Files.readNonNegativeLong(finalFd, offset);
                    if (valueInMem != valueOnDisk) {
                        errors.incrementAndGet();
                        break;
                    }
                }
            });
            Thread th2 = new Thread(() -> {
                for (long offset = Long.BYTES; offset < fileSize; offset += 2 * Long.BYTES) {
                    Unsafe.putLong(finalMmapMem + offset, valueInMem);
                    long valueOnDisk = Files.readNonNegativeLong(finalFd, offset);
                    if (valueInMem != valueOnDisk) {
                        errors.incrementAndGet();
                        break;
                    }
                }
            });

            th1.start();
            th2.start();
            th1.join();
            th2.join();

            Assert.assertEquals(0, errors.get());
        } finally {
            Files.close(fd);
            Unsafe.free(srcMem, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            ff.munmap(mmapMem, fileSize, MemoryTag.MMAP_DEFAULT);
        }
    }

    @Test
    public void testMkdirs() throws Exception {
        assertMemoryLeak(() -> {
            File r = temporaryFolder.newFolder("to_delete");
            try (Path path = new Path().of(r.getAbsolutePath())) {
                path.concat("a").concat("b").concat("c").concat("f.text");
                Assert.assertEquals(0, Files.mkdirs(path, 509));
            }

            try (Path path = new Path().of(r.getAbsolutePath())) {
                path.concat("a").concat("b").concat("c");
                Assert.assertTrue(Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testMmapInvalid() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                long fdrw = Files.openRW(path.$());
                try {
                    if (!Files.allocate(fdrw, 1024)) {
                        Assert.fail("Files.allocate() failed with errno " + Os.errno());
                    }
                } finally {
                    Files.close(fdrw);
                }
                long fdro = Files.openRO(path.$());
                try {
                    long mmapAddr = Files.mmap(fdro, 0, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                    Files.munmap(mmapAddr, 0, MemoryTag.MMAP_DEFAULT);
                    Assert.fail("mmap with zero len should have failed");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "invalid len");
                } finally {
                    Files.close(fdro);
                }
            }
        });
    }

    @Test
    public void testMremapInvalid() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                long fdrw = Files.openRW(path.$());
                try {
                    if (!Files.allocate(fdrw, 1024)) {
                        Assert.fail("Files.allocate() failed with errno " + Os.errno());
                    }
                } finally {
                    Files.close(fdrw);
                }
                long fdro = Files.openRO(path.$());
                try {
                    long mmapAddr = Files.mmap(fdro, 64, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                    Assert.assertNotEquals("mmap should have succeeded", FilesFacade.MAP_FAILED, mmapAddr);
                    try {
                        mmapAddr = Files.mremap(fdro, mmapAddr, 64, 0, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                        Files.munmap(mmapAddr, 0, MemoryTag.MMAP_DEFAULT);
                        Assert.fail("mremap with len 0 should have failed");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "invalid newSize");
                    } finally {
                        Files.munmap(mmapAddr, 64, MemoryTag.MMAP_DEFAULT);
                    }
                } finally {
                    Files.close(fdro);
                }
            }
        });
    }

    @Test
    public void testMunmapInvalidZeroAddress() throws Exception {
        assertMemoryLeak(() -> {
            try {
                Files.munmap(0, 64, MemoryTag.MMAP_DEFAULT);
                Assert.fail("Expected CairoException");
            } catch (CairoException e) {
                assertContains(e.getFlyweightMessage(), "invalid address");
            }
        });
    }

    @Test
    public void testMunmapInvalidZeroLength() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));

                long fdrw = Files.openRW(path.$());
                long fdro = Files.openRO(path.$());

                if (Files.allocate(fdrw, 1024)) {
                    long addr1 = Files.mmap(fdro, 64, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                    try {
                        Files.munmap(addr1, 0, MemoryTag.MMAP_DEFAULT);
                    } catch (CairoException e) {
                        assertContains(e.getFlyweightMessage(), "invalid address or length");
                    } finally {
                        Files.munmap(addr1, 64, MemoryTag.MMAP_DEFAULT);
                    }
                }

                Files.close(fdrw);
                Files.close(fdro);
            }
        });
    }

    @Test
    public void testOpenCleanRWAllocatesToSize() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.getRoot();
            try (Path path = new Path().of(temp.getAbsolutePath()).concat("openCleanRWParallel")) {
                long fd = Files.openCleanRW(path.$(), 1024);
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertEquals(1024, Files.length(path.$()));

                long fd2 = Files.openCleanRW(path.$(), 2048);
                Assert.assertEquals(2048, Files.length(path.$()));

                Files.close(fd);
                Files.close(fd2);
            }
        });
    }

    @Test
    public void testOpenCleanRWFailsWhenCalledOnDir() throws Exception {
        assertMemoryLeak(() -> {
            long fd = -1;
            try (Path path = new Path()) {
                fd = Files.openCleanRW(path.of(temporaryFolder.getRoot().getAbsolutePath()).$(), 32);
                Assert.assertTrue(fd < 0);
            } finally {
                Files.close(fd);
            }
        });
    }

    @Test
    public void testOpenCleanRWLoop() throws Exception {
        // Emulates the syscall sequence from TxnScoreboard's initialization and close.
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                long sizeInLongs = 64;
                long sizeInBytes = sizeInLongs * Long.BYTES;

                for (int i = 0; i < 100; i++) {
                    long fd = Files.openCleanRW(path.$(), sizeInBytes);
                    long mem = 0;
                    try {
                        Assert.assertTrue(Files.truncate(fd, sizeInBytes));
                        mem = Files.mmap(fd, sizeInBytes, 0, Files.MAP_RW, MemoryTag.MMAP_DEFAULT);

                        for (long j = 0; j < sizeInLongs; j++) {
                            Assert.assertEquals(0, Unsafe.getLong(mem + j * Long.BYTES));
                            Unsafe.putLong(mem + j * Long.BYTES, i);
                        }
                    } finally {
                        if (mem != 0) {
                            Files.munmap(mem, sizeInBytes, MemoryTag.MMAP_DEFAULT);
                        }

                        Assert.assertTrue(Files.close(fd) > -1);
                    }
                }
            }
        });
    }

    @Test
    public void testOpenCleanRWParallel() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.getRoot();
            int threadCount = 15;
            int iteration = 10;
            int fileSize = 1024;

            try (Path path = new Path().of(temp.getAbsolutePath()).concat("openCleanRWParallel")) {
                Assert.assertFalse(Files.exists(path.$()));

                final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                final CountDownLatch halt = new CountDownLatch(threadCount);
                final AtomicInteger errors = new AtomicInteger();

                for (int k = 0; k < threadCount; k++) {
                    new Thread(() -> {
                        try {
                            barrier.await();
                            for (int i = 0; i < iteration; i++) {
                                long fd = Files.openCleanRW(path.$(), fileSize);
                                if (fd < 0) {
                                    errors.incrementAndGet();
                                }
                                int error = Files.close(fd);
                                if (error != 0) {
                                    errors.incrementAndGet();
                                }
                            }
                        } catch (Exception e) {
                            e.printStackTrace(System.out);
                            errors.incrementAndGet();
                        } finally {
                            halt.countDown();
                        }
                    }).start();
                }

                halt.await();
                Assert.assertEquals(0, errors.get());
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertEquals(fileSize, Files.length(path.$()));
            }
        });
    }

    @Test
    public void testOpenRODirectEmptyFile() throws Exception {
        assertMemoryLeak(() -> {
            final int align = Files.DIRECT_IO_ALIGNMENT;
            final File file = temporaryFolder.newFile();
            final long raw = Unsafe.malloc(2 * align, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long buf = (raw + align - 1) & -align;
                final long fd = Files.openRODirect(path.$());
                Assert.assertTrue(fd > -1);
                try {
                    Assert.assertEquals(0, Files.read(fd, buf, align, 0));
                } finally {
                    Assert.assertEquals(0, Files.close(fd));
                }
            } finally {
                Unsafe.free(raw, 2 * align, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOpenRODirectMatchesOpenRO() throws Exception {
        assertMemoryLeak(() -> {
            final int align = Files.DIRECT_IO_ALIGNMENT;
            final int fileLen = 5 * align + 123;
            final long bufLen = 6L * align;
            final File file = temporaryFolder.newFile("direct_é中😀.d");
            writeDirectIOTestFile(file, fileLen);
            final long raw = Unsafe.malloc(bufLen + align, MemoryTag.NATIVE_DEFAULT);
            final long buffered = Unsafe.malloc(bufLen, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long direct = (raw + align - 1) & -align;
                final long roFd = Files.openRO(path.$());
                Assert.assertTrue(roFd > -1);
                try {
                    final long openFiles = Files.getOpenFileCount();
                    final long directFd = FilesFacadeImpl.INSTANCE.openRODirect(path.$());
                    Assert.assertTrue(directFd > -1);
                    try {
                        Assert.assertEquals("a direct open must not reuse a cached OS file", openFiles + 1, Files.getOpenFileCount());
                        Assert.assertNotEquals(Files.toOsFd(roFd), Files.toOsFd(directFd));
                        Assert.assertEquals(fileLen, Files.read(directFd, direct, bufLen, 0));
                        Assert.assertEquals(fileLen, Files.read(roFd, buffered, bufLen, 0));
                        assertDirectIOTestBytes(direct, 0, fileLen);
                        Assert.assertTrue(Vect.memeq(direct, buffered, fileLen));
                    } finally {
                        Assert.assertEquals(0, Files.close(directFd));
                    }
                    Assert.assertEquals(openFiles, Files.getOpenFileCount());
                } finally {
                    Assert.assertEquals(0, Files.close(roFd));
                }
            } finally {
                Unsafe.free(raw, bufLen + align, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(buffered, bufLen, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOpenRODirectMissingFile() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(new File(temporaryFolder.getRoot(), "missing").getAbsolutePath())) {
                final long openFiles = Files.getOpenFileCount();
                final long openCachedFiles = Files.getOpenCachedFileCount();
                Assert.assertEquals(-1, Files.openRODirect(path.$()));
                Assert.assertTrue(Files.isErrnoFileDoesNotExist(Os.errno()));
                Assert.assertEquals(openFiles, Files.getOpenFileCount());
                Assert.assertEquals(openCachedFiles, Files.getOpenCachedFileCount());
                Assert.assertFalse("a failed open must not create the file", Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testOpenRODirectReadsAlignedRanges() throws Exception {
        assertMemoryLeak(() -> {
            final int align = Files.DIRECT_IO_ALIGNMENT;
            final int tailLen = 1_000;
            final int fileLen = 3 * align + tailLen;
            final long bufLen = 2L * align;
            final File file = temporaryFolder.newFile();
            writeDirectIOTestFile(file, fileLen);
            final long raw = Unsafe.malloc(bufLen + align, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long buf = (raw + align - 1) & -align;
                final java.nio.file.Path dir = temporaryFolder.getRoot().toPath();
                final int descriptorsBefore = countOpenDescriptorsUnder(dir);
                final long openFiles = Files.getOpenFileCount();
                final long fd = Files.openRODirect(path.$());
                Assert.assertTrue(fd > -1);
                try {
                    Assert.assertEquals(openFiles + 1, Files.getOpenFileCount());

                    Assert.assertEquals(align, Files.read(fd, buf, align, 0));
                    assertDirectIOTestBytes(buf, 0, align);

                    Assert.assertEquals(align, Files.read(fd, buf, align, align));
                    assertDirectIOTestBytes(buf, align, align);

                    // the last full page and the unaligned tail: the read stops at the end of the file
                    Assert.assertEquals(align + tailLen, Files.read(fd, buf, bufLen, 2L * align));
                    assertDirectIOTestBytes(buf, 2L * align, align + tailLen);

                    Assert.assertEquals(tailLen, Files.read(fd, buf, align, 3L * align));
                    assertDirectIOTestBytes(buf, 3L * align, tailLen);

                    Assert.assertEquals(0, Files.read(fd, buf, align, 4L * align));
                } finally {
                    Assert.assertEquals(0, Files.close(fd));
                }
                Assert.assertEquals(openFiles, Files.getOpenFileCount());
                Assert.assertEquals(descriptorsBefore, countOpenDescriptorsUnder(dir));
            } finally {
                Unsafe.free(raw, bufLen + align, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOpenRODirectSetsODirectOnLinux() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(temporaryFolder.getRoot().getAbsolutePath())) {
                final int fsStatus = Files.getFileSystemStatus(path.$());
                // ext4 and XFS support direct IO; elsewhere openRODirect() may fall back to a buffered open
                Assume.assumeTrue(fsStatus == -0xEF53 || fsStatus == -0x58465342);
                final File file = temporaryFolder.newFile();
                writeDirectIOTestFile(file, Files.DIRECT_IO_ALIGNMENT);
                path.of(file.getAbsolutePath());
                final int oDirect = Os.arch == Os.ARCH_AARCH64 ? 0x10000 : 0x4000;
                final long bufferedFd = Files.openRONoCache(path.$());
                Assert.assertTrue(bufferedFd > -1);
                try {
                    final long directFd = Files.openRODirect(path.$());
                    Assert.assertTrue(directFd > -1);
                    try {
                        Assert.assertEquals(0, fdInfoFlags(bufferedFd) & oDirect);
                        Assert.assertEquals(oDirect, fdInfoFlags(directFd) & oDirect);
                    } finally {
                        Assert.assertEquals(0, Files.close(directFd));
                    }
                } finally {
                    Assert.assertEquals(0, Files.close(bufferedFd));
                }
            }
        });
    }

    @Test
    public void testOpenRWExistingNeverCreates() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(new File(temporaryFolder.getRoot(), "missing").getAbsolutePath())) {
                Assert.assertEquals(-1, Files.openRWExisting(path.$()));
                Assert.assertTrue(Files.isErrnoFileDoesNotExist(Os.errno()));
                Assert.assertFalse("a failed open must not create the file", Files.exists(path.$()));

                final File existing = temporaryFolder.newFile();
                TestUtils.writeStringToFile(existing, "abcde");
                path.of(existing.getAbsolutePath());
                final long fd = Files.openRWExisting(path.$());
                Assert.assertTrue(fd > -1);
                final long buf = Unsafe.malloc(1, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.getUnsafe().putByte(buf, (byte) 'f');
                    Assert.assertEquals("the handle must be writable", 1, Files.write(fd, buf, 1, 5));
                    Assert.assertEquals(0, Files.fsync(fd));
                } finally {
                    Unsafe.free(buf, 1, MemoryTag.NATIVE_DEFAULT);
                    Files.close(fd);
                }
                Assert.assertEquals(6, Files.length(path.$()));
            }
        });
    }

    @Test
    public void testOpenRWFailsWhenCalledOnDir() throws Exception {
        assertMemoryLeak(() -> {
            long fd = -1;
            try (Path path = new Path()) {
                fd = Files.openRW(path.of(temporaryFolder.getRoot().getAbsolutePath()).$());
                Assert.assertTrue(fd < 0);
            } finally {
                Files.close(fd);
            }
        });
    }

    @Test
    public void testReadAcrossEndOfFileReturnsBytesUpToIt() throws Exception {
        assertMemoryLeak(() -> {
            final int align = Files.DIRECT_IO_ALIGNMENT;
            final int tailLen = 1_000;
            final int fileLen = 2 * align + tailLen;
            final long bufLen = 4L * align;
            final File file = temporaryFolder.newFile();
            writeDirectIOTestFile(file, fileLen);
            final long raw = Unsafe.malloc(bufLen + align, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long buf = (raw + align - 1) & -align;
                for (boolean isDirect : new boolean[]{false, true}) {
                    final long fd = isDirect ? Files.openRODirect(path.$()) : Files.openRONoCache(path.$());
                    Assert.assertTrue(fd > -1);
                    try {
                        // each read asks for more bytes than the file holds past its offset, and returns the bytes
                        // up to the unaligned end of the file
                        Assert.assertEquals(fileLen, Files.read(fd, buf, bufLen, 0));
                        assertDirectIOTestBytes(buf, 0, fileLen);
                        Assert.assertEquals(align + tailLen, Files.read(fd, buf, bufLen, align));
                        assertDirectIOTestBytes(buf, align, align + tailLen);
                        Assert.assertEquals(tailLen, Files.read(fd, buf, 2L * align, 2L * align));
                        assertDirectIOTestBytes(buf, 2L * align, tailLen);
                        Assert.assertEquals(0, Files.read(fd, buf, bufLen, 3L * align));
                        if (!isDirect) {
                            Assert.assertEquals(7, Files.read(fd, buf + 3, 5_003, fileLen - 7));
                            assertDirectIOTestBytes(buf + 3, fileLen - 7, 7);
                            Assert.assertEquals(0, Files.read(fd, buf, 5_003, fileLen));
                        }
                    } finally {
                        Assert.assertEquals(0, Files.close(fd));
                    }
                }
            } finally {
                Unsafe.free(raw, bufLen + align, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testReadDirectEndsOnEinvalAtUnalignedEndOfFile() throws Exception {
        // a kernel without iomap direct IO (ext4 before Linux 5.5) fails the pread at the unaligned end of a file opened
        // with O_DIRECT with EINVAL rather than return 0: the script fails the pread past the short read the same way
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final int align = Files.DIRECT_IO_ALIGNMENT;
            final int tailLen = 1_000;
            final int fileLen = 2 * align + tailLen;
            final long bufLen = 4L * align;
            final File file = temporaryFolder.newFile();
            writeDirectIOTestFile(file, fileLen);
            final long raw = Unsafe.malloc(bufLen + align, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long buf = (raw + align - 1) & -align;
                final long fd = Files.openRODirect(path.$());
                Assert.assertTrue(fd > -1);
                try {
                    assertScriptedRead(fileLen, 0, fd, buf, bufLen, 0, Long.MAX_VALUE, -EINVAL);
                    assertDirectIOTestBytes(buf, 0, fileLen);
                    assertScriptedRead(tailLen, 0, fd, buf, 2L * align, 2L * align, Long.MAX_VALUE, -EINVAL);
                    assertDirectIOTestBytes(buf, 2L * align, tailLen);
                    // with no short read before it, EINVAL fails the read, as for an unaligned range of the caller
                    assertScriptedRead(-1, EINVAL, fd, buf, bufLen, 0, -EINVAL);
                } finally {
                    Assert.assertEquals(0, Files.close(fd));
                }
            } finally {
                Unsafe.free(raw, bufLen + align, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testReadFails() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();

            try (Path path = new Path().of(temp.getAbsolutePath())) {
                long fd1 = Files.openRW(path.$());
                long fileSize = 4096;
                long mem = Unsafe.malloc(fileSize, MemoryTag.NATIVE_DEFAULT);

                long testValue = 0x1234567890ABCDEFL;
                Unsafe.putLong(mem, testValue);

                try {
                    Files.truncate(fd1, fileSize);

                    Assert.assertEquals(8L, Files.read(fd1, mem, 8L, 0));
                    Assert.assertTrue(Files.read(fd1, mem, fileSize, -1) < 0);
                    Assert.assertEquals(0, Files.read(fd1, mem, fileSize, fileSize));
                    Assert.assertEquals(0, Files.read(fd1, mem, fileSize + 8, fileSize));

                } finally {
                    // Release mem, fd
                    Files.close(fd1);
                    Unsafe.free(mem, fileSize, MemoryTag.NATIVE_DEFAULT);

                    // Delete files
                    TestUtils.remove(path.$());
                }
            }
        });
    }

    @Test
    public void testReadOver2GB() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();

            try (Path path = new Path().of(temp.getAbsolutePath())) {
                long fd1 = Files.openRW(path.$());
                long size2Gb = (2L << 30) + 4096;
                long mem = Unsafe.malloc(size2Gb, MemoryTag.NATIVE_DEFAULT);

                long testValue = 0x1234567890ABCDEFL;
                Unsafe.putLong(mem, testValue);

                try {
                    Files.truncate(fd1, size2Gb);

                    Files.write(fd1, mem, 8, 0);
                    Files.write(fd1, mem, 8, size2Gb - 8);

                    // Check read call works
                    // Check written data
                    Assert.assertEquals(size2Gb, Files.read(fd1, mem, size2Gb, 0));
                    byte byte1 = Files.readNonNegativeByte(fd1, 0L);
                    short short1 = Files.readNonNegativeShort(fd1, 0L);
                    int int1 = Files.readNonNegativeInt(fd1, 0L);
                    long intAsLong1 = Files.readIntAsUnsignedLong(fd1, 0L);
                    long long1 = Files.readNonNegativeLong(fd1, 0L);
                    Assert.assertEquals((byte) testValue, byte1);
                    Assert.assertEquals((short) testValue, short1);
                    Assert.assertEquals((int) testValue, int1);
                    Assert.assertEquals(Integer.toUnsignedLong((int) testValue), intAsLong1);
                    Assert.assertEquals(testValue, long1);

                    byte byte2 = Files.readNonNegativeByte(fd1, size2Gb - 8);
                    short short2 = Files.readNonNegativeShort(fd1, size2Gb - 8);
                    int int2 = Files.readNonNegativeInt(fd1, size2Gb - 8);
                    long intAsLong2 = Files.readIntAsUnsignedLong(fd1, size2Gb - 8);
                    long long2 = Files.readNonNegativeLong(fd1, size2Gb - 8);
                    Assert.assertEquals((byte) testValue, byte2);
                    Assert.assertEquals((short) testValue, short2);
                    Assert.assertEquals((int) testValue, int2);
                    Assert.assertEquals(Integer.toUnsignedLong((int) testValue), intAsLong2);
                    Assert.assertEquals(testValue, long2);

                } finally {
                    // Release mem, fd
                    Files.close(fd1);
                    Unsafe.free(mem, size2Gb, MemoryTag.NATIVE_DEFAULT);

                    // Delete files
                    TestUtils.remove(path.$());
                }
            }
        });
    }

    @Test
    public void testReadRetriesShortReads() throws Exception {
        // NFS, FUSE and CIFS return short reads in the middle of a file, which a file of a local disk never does
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            final int fileLen = 10_000;
            final File file = temporaryFolder.newFile();
            writeDirectIOTestFile(file, fileLen);
            final long buf = Unsafe.malloc(fileLen, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(file.getAbsolutePath())) {
                final long fd = Files.openRONoCache(path.$());
                Assert.assertTrue(fd > -1);
                try {
                    // {offset, expected result, expected errno, the outcomes of the first preads...}
                    final long[][] cases = {
                            {0, fileLen, 0},
                            {0, fileLen, 0, 1_000},
                            {0, fileLen, 0, 1, 4_095, 2_000},
                            {9_000, 1_000, 0, 500},
                            {0, fileLen, 0, -EINTR, 1_000, -EINTR},
                            // a pread that returns 0 is at the end of the file
                            {0, 1_000, 0, 1_000, 0},
                            // EINVAL after a short read is the unaligned end of a file opened with O_DIRECT
                            {0, 1_000, 0, 1_000, -EINVAL},
                            {0, -1, EINVAL, -EINVAL},
                            {0, -1, EIO, 1_000, -EIO},
                            {0, -1, EIO, -EIO}
                    };
                    for (long[] c : cases) {
                        final long offset = c[0];
                        final long expected = c[1];
                        Unsafe.setMemory(buf, fileLen, (byte) 0);
                        assertScriptedRead(expected, (int) c[2], fd, buf, fileLen, offset, Arrays.copyOfRange(c, 3, c.length));
                        if (expected > 0) {
                            assertDirectIOTestBytes(buf, offset, expected);
                        }
                    }
                } finally {
                    Assert.assertEquals(0, Files.close(fd));
                }
            } finally {
                Unsafe.free(buf, fileLen, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testReadRetriesShortReadsOfProcFile() throws Exception {
        // a pread of a seq_file of procfs returns at most a page of the file, short of a larger range in its middle
        Assume.assumeTrue(Os.isLinux());
        final File kallsyms = new File("/proc/kallsyms");
        Assume.assumeTrue(kallsyms.canRead());
        final int len = 64 * 1024;
        final byte[] expected;
        try (FileInputStream in = new FileInputStream(kallsyms)) {
            expected = in.readNBytes(len);
        }
        Assume.assumeTrue(expected.length == len);
        assertMemoryLeak(() -> {
            final long buf = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path().of(kallsyms.getAbsolutePath())) {
                final long fd = Files.openRONoCache(path.$());
                Assert.assertTrue(fd > -1);
                try {
                    Assert.assertEquals(len, Files.read(fd, buf, len, 0));
                    for (int i = 0; i < len; i++) {
                        if (Unsafe.getByte(buf + i) != expected[i]) {
                            Assert.fail("unexpected byte at file offset " + i);
                        }
                    }
                } finally {
                    Assert.assertEquals(0, Files.close(fd));
                }
            } finally {
                Unsafe.free(buf, len, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testRecursiveRmdirLimit() throws IOException {
        var ff = new FilesFacadeImpl();
        temporaryFolder.newFolder("a", "b");

        try (Path path = new Path().of(temporaryFolder.getRoot().getAbsolutePath()).concat("a")) {
            temporaryFolder.newFolder("a", ".download", "table", "wal", "segment");

            Assert.assertTrue(ff.rmdir(path));

            temporaryFolder.newFolder("a", ".download", "table", "wal", "segment", "extra");
            Assert.assertFalse(ff.rmdir(path));
        }
    }

    @Test
    public void testRemove() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(temporaryFolder.newFile().getAbsolutePath())) {
                Assert.assertTrue(Files.touch(path.$()));
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertTrue(TestUtils.remove(path.$()));
                Assert.assertFalse(Files.exists(path.$()));
            }
        });
    }

    @Test
    public void testRenameOverCachedDestinationEvictsOldPathFromFdCache() throws Exception {
        Assume.assumeFalse("POSIX atomic rename over an open RO file", Os.isWindows());
        final boolean prevCacheEnabled = Files.FS_CACHE_ENABLED;
        Files.FS_CACHE_ENABLED = true;
        try {
            assertMemoryLeak(() -> {
                final File dir = temporaryFolder.newFolder("rename_evict");
                final File dst = new File(dir, "meta.d");
                final File src = new File(dir, "meta.swp");
                TestUtils.writeStringToFile(dst, "old-val");
                TestUtils.writeStringToFile(src, "new-replaced-val");

                try (
                        Path dstPath = new Path().of(dst.getAbsolutePath());
                        Path srcPath = new Path().of(src.getAbsolutePath())
                ) {
                    long fd1 = Files.openRO(dstPath.$());
                    Assert.assertTrue(fd1 > -1);
                    long fd2 = -1;
                    long fd3 = -1;
                    final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals(7, Files.length(fd1));
                        // src is uncached (never opened via openRO); renaming it over dst evicts dst's stale entry.
                        Assert.assertEquals(Files.FILES_RENAME_OK, Files.rename(srcPath.$(), dstPath.$()));

                        fd2 = Files.openRO(dstPath.$());
                        Assert.assertTrue(fd2 > -1);
                        Assert.assertNotEquals("reopened file after rename must use a new OS fd", Files.toOsFd(fd1), Files.toOsFd(fd2));
                        Assert.assertEquals(16, Files.length(fd2));
                        Assert.assertEquals(16, Files.read(fd2, buf, 16, 0));
                        Assert.assertEquals("new-replaced-val", Utf8s.stringFromUtf8Bytes(buf, buf + 16));

                        // Closing the pre-rename fd1 must not evict fd2's cache entry for dstPath.
                        Assert.assertEquals(0, Files.close(fd1));
                        fd1 = -1;
                        fd3 = Files.openRO(dstPath.$());
                        Assert.assertTrue(fd3 > -1);
                        Assert.assertEquals("closing stale fd1 must keep fd2 cached", Files.toOsFd(fd2), Files.toOsFd(fd3));
                    } finally {
                        Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                        if (fd3 > -1) {
                            Files.close(fd3);
                        }
                        if (fd2 > -1) {
                            Files.close(fd2);
                        }
                        if (fd1 > -1) {
                            Files.close(fd1);
                        }
                    }
                }
            });
        } finally {
            Files.FS_CACHE_ENABLED = prevCacheEnabled;
        }
    }

    @Test
    public void testRmdirAndUnlinkEvictPathFromFdCacheAndPreserveNewEntryOnOldClose() throws Exception {
        Assume.assumeFalse("POSIX unlink of an open RO file", Os.isWindows());
        final boolean prevCacheEnabled = Files.FS_CACHE_ENABLED;
        Files.FS_CACHE_ENABLED = true;
        try {
            assertMemoryLeak(() -> {
                final File dir = temporaryFolder.newFolder("rmdir_evict");
                final File subDir = new File(dir, "sub");
                Assert.assertTrue(subDir.mkdir());
                final File file = new File(dir, "col.d");
                final File target1 = temporaryFolder.newFile("link_target_1.d");
                final File target2 = temporaryFolder.newFile("link_target_2.d");
                final File link = new File(dir, "col_link.d");
                TestUtils.writeStringToFile(file, "old-seg");
                TestUtils.writeStringToFile(target1, "old-lnk");
                TestUtils.writeStringToFile(target2, "new-link-target-val");

                try (
                        Path dirPath = new Path().of(dir.getAbsolutePath());
                        Path subDirPath = new Path().of(subDir.getAbsolutePath());
                        Path filePath = new Path().of(file.getAbsolutePath());
                        Path target1Path = new Path().of(target1.getAbsolutePath());
                        Path target2Path = new Path().of(target2.getAbsolutePath());
                        Path linkPath = new Path().of(link.getAbsolutePath())
                ) {
                    Assert.assertEquals(0, Files.softLink(target1Path.$(), linkPath.$()));
                    long dirFd1 = Files.openRO(dirPath.$());
                    long subDirFd1 = Files.openRO(subDirPath.slash().$());
                    long fd1 = Files.openRO(filePath.$());
                    long linkFd1 = Files.openRO(linkPath.$());
                    Assert.assertTrue(dirFd1 > -1);
                    Assert.assertTrue(subDirFd1 > -1);
                    Assert.assertTrue(fd1 > -1);
                    Assert.assertTrue(linkFd1 > -1);
                    long dirFd2 = -1;
                    long subDirFd2 = -1;
                    long fd2 = -1;
                    long fd3 = -1;
                    long linkFd2 = -1;
                    final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals(7, Files.length(fd1));
                        Assert.assertEquals(7, Files.length(linkFd1));
                        Assert.assertTrue(Files.rmdir(dirPath.slash(), true));
                        Assert.assertFalse(dir.exists());

                        // Removing an already-deleted directory must fail and preserve ENOENT in Os.errno().
                        Assert.assertFalse(Files.rmdir(dirPath, true));
                        Assert.assertTrue(
                                "rmdir on missing directory must preserve ENOENT",
                                Files.isErrnoFileDoesNotExist(Os.errno())
                        );

                        // Recreate the directory, subdirectory, regular file, and symlink at the exact same paths.
                        Assert.assertTrue(subDir.mkdirs());
                        TestUtils.writeStringToFile(file, "new-segment-content");
                        Assert.assertEquals(0, Files.softLink(target2Path.$(), linkPath.$()));

                        dirFd2 = Files.openRO(dirPath.of(dir.getAbsolutePath()).$());
                        Assert.assertTrue(dirFd2 > -1);
                        Assert.assertNotEquals("reopened dir after rmdir must not reuse unlinked OS fd", Files.toOsFd(dirFd1), Files.toOsFd(dirFd2));

                        subDirFd2 = Files.openRO(subDirPath.of(subDir.getAbsolutePath()).slash().$());
                        Assert.assertTrue(subDirFd2 > -1);
                        Assert.assertNotEquals("reopened subdir with trailing slash after parent rmdir must not reuse unlinked OS fd", Files.toOsFd(subDirFd1), Files.toOsFd(subDirFd2));

                        fd2 = Files.openRO(filePath.$());
                        Assert.assertTrue(fd2 > -1);
                        Assert.assertNotEquals("reopened file after rmdir must not reuse unlinked OS fd", Files.toOsFd(fd1), Files.toOsFd(fd2));
                        Assert.assertEquals(19, Files.length(fd2));
                        Assert.assertEquals(19, Files.read(fd2, buf, 19, 0));
                        Assert.assertEquals("new-segment-content", Utf8s.stringFromUtf8Bytes(buf, buf + 19));

                        linkFd2 = Files.openRO(linkPath.$());
                        Assert.assertTrue(linkFd2 > -1);
                        Assert.assertNotEquals("reopened symlink after rmdir must not reuse old target OS fd", Files.toOsFd(linkFd1), Files.toOsFd(linkFd2));
                        Assert.assertEquals(19, Files.length(linkFd2));
                        Assert.assertEquals(19, Files.read(linkFd2, buf, 19, 0));
                        Assert.assertEquals("new-link-target-val", Utf8s.stringFromUtf8Bytes(buf, buf + 19));

                        // Also verify direct Files.unlink(LPSZ) evicts the symlink path from FdCache.
                        Assert.assertEquals(0, Files.unlink(linkPath.$()));
                        Assert.assertEquals(0, Files.softLink(target1Path.$(), linkPath.$()));
                        long linkFd3 = Files.openRO(linkPath.$());
                        try {
                            Assert.assertTrue(linkFd3 > -1);
                            Assert.assertNotEquals("reopened symlink after unlink must not reuse stale OS fd", Files.toOsFd(linkFd2), Files.toOsFd(linkFd3));
                            Assert.assertEquals(7, Files.length(linkFd3));
                        } finally {
                            if (linkFd3 > -1) {
                                Files.close(linkFd3);
                            }
                        }

                        // Closing stale pre-rmdir fd1 must not evict fd2 from openFdMapByPath.
                        Assert.assertEquals(0, Files.close(fd1));
                        fd1 = -1;
                        fd3 = Files.openRO(filePath.$());
                        Assert.assertTrue(fd3 > -1);
                        Assert.assertEquals("closing stale fd1 must preserve fd2's cache entry", Files.toOsFd(fd2), Files.toOsFd(fd3));
                    } finally {
                        Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                        if (linkFd2 > -1) {
                            Files.close(linkFd2);
                        }
                        if (linkFd1 > -1) {
                            Files.close(linkFd1);
                        }
                        if (fd3 > -1) {
                            Files.close(fd3);
                        }
                        if (fd2 > -1) {
                            Files.close(fd2);
                        }
                        if (fd1 > -1) {
                            Files.close(fd1);
                        }
                        if (subDirFd2 > -1) {
                            Files.close(subDirFd2);
                        }
                        if (subDirFd1 > -1) {
                            Files.close(subDirFd1);
                        }
                        if (dirFd2 > -1) {
                            Files.close(dirFd2);
                        }
                        if (dirFd1 > -1) {
                            Files.close(dirFd1);
                        }
                    }
                }
            });
        } finally {
            Files.FS_CACHE_ENABLED = prevCacheEnabled;
        }
    }

    @Test
    public void testSeekDataReportsEveryWrittenByte() throws Exception {
        // On the file systems seekData() trusts, space allocated and never written holds no data, and no byte written
        // through a shared mapping, written back or not, lies in a hole. Elsewhere it cannot tell.
        assertMemoryLeak(() -> {
            final File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                // getFileSystemStatus() writes the name of the file system over the path
                final long fsMagic = Math.abs((long) Files.getFileSystemStatus(path.$()));
                path.of(temp.getAbsolutePath());
                final boolean isTrusted = Os.isLinux() && (fsMagic == 0xEF53 || fsMagic == 0x58465342 || fsMagic == Files.TMPFS_MAGIC);
                final long len = 1024 * 1024;
                final long fd = Files.openRW(path.$());
                Assert.assertTrue(fd > 0);
                try {
                    Assert.assertTrue(Files.allocate(fd, len));
                    if (!isTrusted) {
                        Assert.assertEquals(-2, Files.seekData(fd, 0));
                        Assert.assertEquals(-2, Files.seekHole(fd, 0));
                        return;
                    }
                    Assert.assertEquals(-1, Files.seekData(fd, 0));
                    final long[] written = {640_096, 800_000, len - 1};
                    final long addr = Files.mmap(fd, len, 0, Files.MAP_RW, MemoryTag.MMAP_DEFAULT);
                    try {
                        for (long w : written) {
                            Unsafe.putByte(addr + w, (byte) 1);
                        }
                        for (long w : written) {
                            final long dataLo = Files.seekData(fd, w - w % Files.PAGE_SIZE);
                            Assert.assertTrue("data at " + w + " starts at " + dataLo, dataLo >= 0 && dataLo <= w);
                            Assert.assertEquals(w, Files.seekData(fd, w));
                            Assert.assertTrue(Files.seekHole(fd, w) > w);
                        }
                        // the end of the file is a hole
                        Assert.assertEquals(len, Files.seekHole(fd, len - 1));
                        Assert.assertEquals(-1, Files.seekData(fd, len));
                    } finally {
                        Files.munmap(addr, len, MemoryTag.MMAP_DEFAULT);
                    }
                    // the mapping is gone, the bytes are not written back yet
                    for (long w : written) {
                        Assert.assertEquals(w, Files.seekData(fd, w));
                    }
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testSeekDataUnknownToFacadesThatDoNotSay() throws Exception {
        // FilesFacadeImpl asks the file system where a file holds data. A facade that does not implement the question
        // cannot tell, whatever the file system knows.
        assertMemoryLeak(() -> {
            final File temp = temporaryFolder.newFile();
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                final long fd = Files.openRW(path.$());
                Assert.assertTrue(fd > 0);
                try {
                    Assert.assertTrue(Files.allocate(fd, 64 * 1024));
                    final FilesFacade ff = new FailureFileFacade(FilesFacadeImpl.INSTANCE);
                    Assert.assertEquals(-2, ff.seekData(fd, 0));
                    Assert.assertEquals(-2, ff.seekHole(fd, 0));
                    Assert.assertEquals(Files.seekData(fd, 0), FilesFacadeImpl.INSTANCE.seekData(fd, 0));
                    Assert.assertEquals(Files.seekHole(fd, 0), FilesFacadeImpl.INSTANCE.seekHole(fd, 0));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testSendFileOver2GB() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();

            try (
                    Path path1 = new Path().of(temp.getAbsolutePath());
                    Path path2 = new Path().of(temp.getAbsolutePath())
            ) {
                long fd1 = Files.openRW(path1.$());
                path2.put(".2");
                long fd2 = 0;

                long mem = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);

                long testValue = 0x1234567890ABCDEFL;
                Unsafe.putLong(mem, testValue);
                long size2Gb = (2L << 30) + 4096;

                try {
                    Files.truncate(fd1, size2Gb);

                    Files.write(fd1, mem, 8, 0);
                    Files.write(fd1, mem, 8, size2Gb - 8);

                    // Check copy call works
                    int result = Files.copy(path1.$(), path2.$());

                    // Check written data
                    // Windows return 1 but Linux and others return 0 on success
                    // All return negative in case of error.
                    Assert.assertTrue("error: " + Os.errno(), result >= 0);

                    fd2 = Files.openRO(path2.$());
                    long long1 = Files.readNonNegativeLong(fd2, 0L);
                    Assert.assertEquals(testValue, long1);
                    long long2 = Files.readNonNegativeLong(fd2, size2Gb - 8);
                    Assert.assertEquals(testValue, long2);

                } finally {
                    // Release mem, fd
                    Files.close(fd1);
                    if (fd2 != 0) {
                        Files.close(fd2);
                    }
                    Unsafe.free(mem, 8, MemoryTag.NATIVE_DEFAULT);

                    // Delete files
                    TestUtils.remove(path1.$());
                    TestUtils.remove(path2.$());
                }
            }
        });
    }

    @Test
    public void testSendFileOver2GBWithOffset() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();

            try (
                    Path path1 = new Path().of(temp.getAbsolutePath());
                    Path path2 = new Path().of(temp.getAbsolutePath())
            ) {
                long fd1 = Files.openRW(path1.$());
                path2.put(".2");
                long fd2 = Files.openRW(path2.$());

                long mem = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);

                long sentinel = 0x1234567890ABCDEFL;
                Unsafe.putLong(mem, sentinel);

                // A copy whose offsets reach past 2 GiB exercises the 64-bit offset/length
                // arithmetic in copyData/copyDataToOffset (offsets at or beyond 2 GiB exceed a
                // signed 32-bit int). We only need to *cross* the boundary, not move 2 GiB: the
                // source is truncated to just past 2 GiB but left unwritten, so the region beyond
                // the 8-byte sentinel is a hole that reads as zeros with no physical fill. The
                // copies below move a small window that straddles the boundary, so the test stays
                // fast on every platform (writing 2 GiB on the hosted Windows runner took minutes).
                // The returned byte count is what catches truncation: if any offset wrapped through
                // a signed 32-bit int, the count would be short or negative. Each copy also reads
                // back zeros, proving the read came from the >2 GiB hole and not from the offset-0
                // sentinel that a truncated offset would alias back to.
                final long chunk = 64 * 1024;            // matches the native copy buffer size
                final long boundary = 2L << 30;          // first offset past signed 32-bit range
                final long fileSize = boundary + chunk;
                final long belowBoundary = boundary - chunk;

                try {
                    Files.truncate(fd1, fileSize);
                    Files.write(fd1, mem, 8, 0);

                    // (1) copy to EOF (length == -1): the loop offset advances past 2 GiB up to EOF
                    long copiedLen = Files.copyData(fd1, fd2, belowBoundary, -1);
                    Assert.assertEquals("errno: " + Os.errno(), fileSize - belowBoundary, copiedLen);
                    Assert.assertEquals(0L, Files.readNonNegativeLong(fd2, 0));

                    // (2) copy with explicit length: hi = srcOffset + length crosses 2 GiB
                    Files.close(fd2);
                    TestUtils.remove(path2.$());
                    fd2 = Files.openRW(path2.$());
                    long length = fileSize - belowBoundary;
                    copiedLen = Files.copyData(fd1, fd2, belowBoundary, length);
                    Assert.assertEquals("errno: " + Os.errno(), length, copiedLen);
                    Assert.assertEquals(0L, Files.readNonNegativeLong(fd2, 0));

                    // (3) source offset itself is past 2 GiB, plus a non-zero destination offset
                    Files.close(fd2);
                    TestUtils.remove(path2.$());
                    fd2 = Files.openRW(path2.$());
                    long destOffset = 1057;
                    copiedLen = Files.copyDataToOffset(fd1, fd2, boundary, destOffset, chunk);
                    Assert.assertEquals("errno: " + Os.errno(), chunk, copiedLen);
                    Assert.assertEquals(0L, Files.readNonNegativeLong(fd2, destOffset));

                    // (4) a subsequent small copy from offset 0 still moves real data
                    copiedLen = Files.copyDataToOffset(fd1, fd2, 0, 0, 8);
                    Assert.assertEquals(8, copiedLen);
                    Assert.assertEquals(sentinel, Files.readNonNegativeLong(fd2, 0));
                } finally {
                    // Release mem, fd
                    Files.close(fd1);
                    Files.close(fd2);
                    Unsafe.free(mem, 8, MemoryTag.NATIVE_DEFAULT);

                    // Delete files
                    TestUtils.remove(path1.$());
                    TestUtils.remove(path2.$());
                }
            }
        });
    }

    @Test
    public void testSoftLinkAsciiName() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertSoftLinkDoesNotPreserveFileContent("some_column.d");
    }

    @Test
    public void testSoftLinkDoesNotFailWhenSrcDoesNotExist() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);

        assertMemoryLeak(() -> {
            File tmpFolder = temporaryFolder.newFolder("soft");
            String fileName = "いくつかの列.d";
            try (
                    Path srcFilePath = new Path().of(tmpFolder.getAbsolutePath()).concat(fileName);
                    Path softLinkFilePath = new Path().of(tmpFolder.getAbsolutePath()).concat(fileName).put(".1")
            ) {
                Assert.assertEquals(0, Files.softLink(srcFilePath.$(), softLinkFilePath.$()));

                // check that when listing it we can actually find it
                File link = new File(softLinkFilePath.toString());
                File[] fileArray = link.getParentFile().listFiles();
                Assert.assertNotNull(fileArray);
                List<File> files = Arrays.asList(fileArray);
                Assert.assertEquals(fileName + ".1", files.getFirst().getName());

                // however
                Assert.assertFalse(link.exists());
                Assert.assertFalse(link.canRead());
                Assert.assertEquals(-1, Files.openRO(softLinkFilePath.$()));
                Assert.assertTrue(TestUtils.remove(softLinkFilePath.$()));
            } finally {
                temporaryFolder.delete();
            }
        });
    }

    @Test
    public void testSoftLinkNonAsciiName() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertSoftLinkDoesNotPreserveFileContent("いくつかの列.d");
    }

    @Test
    public void testSoftLinkRead() throws IOException {
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        File dir = temporaryFolder.newFolder();
        try (
                Path path = new Path();
                Path path2 = new Path();
                Path path3 = new Path()
        ) {
            path.of(dir.getAbsolutePath());
            int plen = path.size();

            path.concat("text.txt");

            Files.touch(path.$());

            Assert.assertTrue(Files.exists(path.$()));

            path2.of("text.txt");//
            path.trimTo(plen).concat("rel_link");
            // relative link rel_link -> text.txt
            Assert.assertEquals(0, Files.softLink(path2.$(), path.$()));
            Assert.assertTrue(Files.isSoftLink(path.$()));
            Assert.assertTrue(Files.readLink(path, path3));
            TestUtils.assertEquals(dir.getAbsolutePath() + Files.SEPARATOR + "text.txt", path3.toString());
            // reset link sink
            path3.of("");

            // absolute link
            path2.prefix(path, plen + 1);
            path.trimTo(plen).concat("abs_link");
            Assert.assertEquals(0, Files.softLink(path2.$(), path.$()));
            Assert.assertTrue(Files.isSoftLink(path.$()));
            Assert.assertTrue(Files.readLink(path, path3));
            TestUtils.assertEquals(dir.getAbsolutePath() + Files.SEPARATOR + "text.txt", path3.toString());

            // test reading non-symbolic link, path2 is a file
            path3.of("");
            Assert.assertFalse(Files.readLink(path2, path3));
            Assert.assertEquals(0, path3.size());

            // test non-existing file
            path2.trimTo(plen).concat("hello.txt");
            Assert.assertFalse(Files.readLink(path2, path3));
            Assert.assertEquals(0, path3.size());

            // test directory
            path2.trimTo(plen);
            Assert.assertFalse(Files.readLink(path2, path3));
            Assert.assertEquals(0, path3.size());
        }
    }

    @Test
    public void testTouchPagesLoadsEveryOsPage() throws Exception {
        // touchPages() loads a byte of every OS page a range touches, and no page outside it.
        // Files.PAGE_SIZE is the OS page on POSIX, but on Windows it is the 64 KiB allocation
        // granularity, sixteen 4 KiB pages: a read that steps by it would load one page in
        // sixteen.
        assertMemoryLeak(() -> {
            final long osPageSize = Os.isWindows() ? 4_096 : Files.PAGE_SIZE;
            final int pageCount = 20;
            // pages [0, pageCount + 2] from a page boundary, and the slack to find the boundary
            final long allocSize = (pageCount + 4) * osPageSize;
            final long alloc = Unsafe.malloc(allocSize, MemoryTag.NATIVE_DEFAULT);
            try {
                final long base = (alloc + osPageSize - 1) & -osPageSize;
                // every byte of page p holds p + 1, so the sum of the loads names the pages they hit
                for (int p = 0; p <= pageCount + 2; p++) {
                    Vect.memset(base + p * osPageSize, osPageSize, p + 1);
                }
                // the ranges start in page 1, so a load below them would hit page 0
                final long lo = base + osPageSize;
                final long size = pageCount * osPageSize;
                // pages [1, pageCount], a stride each
                long strides = 0;
                for (int p = 1; p <= pageCount; p++) {
                    strides += p + 1;
                }
                // a range from a page boundary: the last byte loads the last page again
                Assert.assertEquals(strides + pageCount + 1, Files.touchPages(lo, size));
                Assert.assertEquals(strides + pageCount + 1, FilesFacadeImpl.INSTANCE.touchPages(lo, size));
                // a range from the middle of a page: the strides load pages [1, pageCount], and the
                // last byte page pageCount + 1, which no stride reaches
                Assert.assertEquals(strides + pageCount + 2, Files.touchPages(lo + osPageSize / 2, size));
                // a range that ends one byte into page pageCount + 1: a stride and the last byte load it
                Assert.assertEquals(strides + 2L * (pageCount + 2), Files.touchPages(lo, size + 1));
                // a range inside a page: its first byte and its last
                Assert.assertEquals(2 * 3, Files.touchPages(lo + osPageSize + 100, 10));
                Assert.assertEquals(2 * 2, Files.touchPages(lo, 1));
                // nothing to load, not even from an address that maps nothing
                Assert.assertEquals(0, Files.touchPages(lo, 0));
                Assert.assertEquals(0, Files.touchPages(0, 0));
                Assert.assertEquals(0, Files.touchPages(0, -1));
            } finally {
                Unsafe.free(alloc, allocSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testTruncate() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();
            TestUtils.writeStringToFile(temp, "abcde");
            try (Path path = new Path().of(temp.getAbsolutePath())) {
                Assert.assertTrue(Files.exists(path.$()));
                Assert.assertEquals(5, Files.length(path.$()));

                long fd = Files.openRW(path.$());
                try {
                    Files.truncate(fd, 3);
                    Assert.assertEquals(3, Files.length(path.$()));
                    Files.truncate(fd, 0);
                    Assert.assertEquals(0, Files.length(path.$()));
                } finally {
                    Files.close(fd);
                }
            }
        });
    }

    @Test
    public void testTypeOfDirAndSoftLinkAreTheSame() throws Exception {
        Assume.assumeFalse(Os.isWindows());
        assertMemoryLeak(() -> {
            File folder = temporaryFolder.newFolder("folder");
            try (
                    Path path = new Path().of(folder.getAbsolutePath());
                    Path link = new Path().of(folder.getParentFile().toString()).concat("link")
            ) {
                Assert.assertTrue(Files.exists(path.$()));
                int pathType = Files.findType(Files.findFirst(path.$()));
                Assert.assertEquals(Files.DT_DIR, pathType);

                Assert.assertEquals(0, Files.softLink(path.$(), link.$()));
                Assert.assertTrue(Files.exists(link.$()));
                int linkType = Files.findType(Files.findFirst(link.$()));
                Assert.assertEquals(Files.DT_DIR, linkType);

                Assert.assertEquals(pathType, linkType);
            }
        });
    }

    @Test
    public void testUnlink() throws Exception {
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertMemoryLeak(() -> {
            File tmpFolder = temporaryFolder.newFolder("unlink");
            final String fileName = "いくつかの列.d";
            final String fileContent = "**unlink** deletes a name from the filesystem." + EOL +
                    "If the name IS a symbolic link, the link is removed." + EOL +
                    "If the name is the last link to the file, and no processes have" + EOL +
                    "the file open, the file is deleted and the space it was using is " + EOL +
                    "made available for reuse. Otherwise, if any process maintains the" + EOL +
                    "file open, it will remain in existence until the last file descriptor" + EOL +
                    "referring to it is closed." + EOL;

            try (
                    Path srcPath = new Path().of(tmpFolder.getAbsolutePath());
                    Path coldRoot = new Path().of(srcPath).concat("S3").slash(); // does not exist yet
                    Path linkPath = new Path().of(coldRoot).concat(fileName).put(TableUtils.ATTACHABLE_DIR_MARKER)
            ) {
                createTempFile(srcPath, fileName, fileContent); // updates srcFilePath

                // create the soft link
                createSoftLink(coldRoot, srcPath, linkPath);

                // check contents are the same
                assertEqualsFileContent(linkPath, fileContent);

                // unlink soft link
                Assert.assertEquals(0, Files.unlink(linkPath.$()));

                // check original file still exists and contents are the same
                assertEqualsFileContent(srcPath, fileContent);

                // however the link no longer exists
                File link = new File(linkPath.toString());
                Assert.assertFalse(link.exists());
                Assert.assertFalse(link.canRead());
                Assert.assertEquals(-1, Files.openRO(linkPath.$()));
            }
        });
    }

    @Test
    public void testWriteFails() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();

            try (Path path = new Path().of(temp.getAbsolutePath())) {
                long fd1 = Files.openRW(path.$());
                long mem = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);

                long testValue = 0x1234567890ABCDEFL;
                Unsafe.putLong(mem, testValue);
                long fileSize = (2L << 30) + 4096;

                try {
                    Files.truncate(fd1, fileSize);

                    Assert.assertEquals(8L, Files.write(fd1, mem, 8, 0));
                    Assert.assertEquals(-1L, Files.write(fd1, mem, -1, fileSize));
                    Assert.assertEquals(-1L, Files.write(-1, mem, 8, fileSize));

                } finally {
                    // Release mem, fd
                    Files.close(fd1);
                    Unsafe.free(mem, 8, MemoryTag.NATIVE_DEFAULT);

                    // Delete files
                    TestUtils.remove(path.$());
                }
            }
        });
    }

    @Test
    public void testWriteOver2GB() throws Exception {
        assertMemoryLeak(() -> {
            File temp = temporaryFolder.newFile();

            try (Path path = new Path().of(temp.getAbsolutePath())) {
                long fd1 = Files.openRW(path.$());
                long fd2 = Files.openRW(path.put(".2").$());
                long mem = Unsafe.malloc(8, MemoryTag.NATIVE_DEFAULT);
                long mmap = 0;

                long testValue = 0x1234567890ABCDEFL;
                Unsafe.putLong(mem, testValue);
                long size2Gb = (2L << 30) + 4096;

                try {
                    Files.truncate(fd1, size2Gb);

                    Files.write(fd1, mem, 8, 0);
                    Files.write(fd1, mem, 8, size2Gb - 8);

                    // Check write call works
                    mmap = Files.mmap(fd1, size2Gb, 0, Files.MAP_RO, MemoryTag.NATIVE_DEFAULT);
                    Files.truncate(fd2, size2Gb);

                    // Check written data
                    Assert.assertEquals(size2Gb, Files.write(fd2, mmap, size2Gb, 0));
                    long long1 = Files.readNonNegativeLong(fd2, 0L);
                    Assert.assertEquals(testValue, long1);

                    long long2 = Files.readNonNegativeLong(fd2, size2Gb - 8);
                    Assert.assertEquals(testValue, long2);
                } finally {
                    // Release mem, fd
                    Files.close(fd1);
                    Files.close(fd2);
                    Files.munmap(mmap, size2Gb, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(mem, 8, MemoryTag.NATIVE_DEFAULT);

                    // Delete files
                    TestUtils.remove(path.$());
                    TestUtils.remove(path.of(temp.getAbsolutePath()).$());
                }
            }
        });
    }

    // Checks the bytes that writeDirectIOTestFile() wrote at [fileOffset, fileOffset + len).
    private static void assertDirectIOTestBytes(long buf, long fileOffset, long len) {
        for (long i = 0; i < len; i++) {
            final long offset = fileOffset + i;
            if (Unsafe.getByte(buf + i) != (byte) (offset * 31)) {
                Assert.fail("unexpected byte at file offset " + offset);
            }
        }
    }

    private static void assertEqualsFileContent(Path path, String fileContent) {
        final int buffSize = 2048;
        final long buffPtr = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);
        long fd = -1;
        try {
            fd = Files.openRO(path.$());
            Assert.assertTrue(Files.exists(fd));
            long size = Files.length(fd);
            if (size > buffSize) {
                throw new LogError("File is too big: " + path.$());
            }
            if (size < 0 || size != Files.read(fd, buffPtr, size, 0)) {
                throw new LogError(String.format(
                        "Cannot read %s [errno=%d, size=%d]",
                        path,
                        Os.errno(),
                        size
                ));
            }
            StringSink sink = Misc.getThreadLocalSink();
            Utf8s.utf8ToUtf16(buffPtr, buffPtr + size, sink);
            TestUtils.assertEquals(fileContent, sink);
        } finally {
            Files.close(fd);
            Unsafe.free(buffPtr, buffSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    // Reads through Files.readScripted() with the outcomes of its first preads, and checks the result and, on a failure,
    // the errno.
    private static void assertScriptedRead(long expected, int expectedErrno, long fd, long buf, long len, long offset, long... outcomes) {
        final long size = (long) outcomes.length * Long.BYTES;
        final long script = Unsafe.malloc(Math.max(size, Long.BYTES), MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < outcomes.length; i++) {
                Unsafe.putLong(script + (long) i * Long.BYTES, outcomes[i]);
            }
            final long result = Files.readScripted(fd, buf, len, offset, script, outcomes.length);
            final int errno = Os.errno();
            final String message = "outcomes " + Arrays.toString(outcomes) + " at offset " + offset;
            Assert.assertEquals(message, expected, result);
            if (expected < 0) {
                Assert.assertEquals(message, expectedErrno, errno);
            }
        } finally {
            Unsafe.free(script, Math.max(size, Long.BYTES), MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assumeIsNotTmpFs(String path) {
        // Assumption to skip a test if we run on 'tmpfs' filesystem.
        // Background: tmpfs doesn't support sparse files - when posix_fallocate() is called,
        // tmpfs immediately materializes the entire allocation in RAM rather than
        // just reserving space like ext4 and other filesystems do. This can cause
        // memory exhaustion for tests that allocate large files.
        if (!Os.isLinux()) {
            return;
        }
        if (Files.getFileSystemStatus(Path.getThreadLocal(path).$()) == Files.TMPFS_MAGIC) {
            throw new AssumptionViolatedException("Path is on tmpfs: " + path);
        }
    }

    // Open descriptors of this process whose target is dir or lies under it; 0 where /proc/self/fd does not exist.
    private static int countOpenDescriptorsUnder(java.nio.file.Path dir) throws IOException {
        final java.nio.file.Path fdDir = java.nio.file.Paths.get("/proc/self/fd");
        if (!java.nio.file.Files.isDirectory(fdDir)) {
            return 0;
        }
        int count = 0;
        try (java.nio.file.DirectoryStream<java.nio.file.Path> fds = java.nio.file.Files.newDirectoryStream(fdDir)) {
            for (java.nio.file.Path fd : fds) {
                try {
                    if (java.nio.file.Files.readSymbolicLink(fd).startsWith(dir)) {
                        count++;
                    }
                } catch (IOException ignore) {
                    // the descriptor closed while it was listed
                }
            }
        }
        return count;
    }

    private static void createSoftLink(Path coldRoot, Path srcFilePath, Path softLinkFilePath) {
        Assert.assertEquals(0, Files.mkdirs(coldRoot, 509));
        Assert.assertEquals(0, Files.softLink(srcFilePath.$(), softLinkFilePath.$()));
        Assert.assertTrue(Os.isWindows() || Files.isSoftLink(softLinkFilePath.$())); // TODO: isSoftLink is not working on Windows
    }

    private static void createTempFile(Path path, String fileName, String fileContent) {
        final int buffSize = fileContent.length() * 3;
        final long buffPtr = Unsafe.malloc(buffSize, MemoryTag.NATIVE_DEFAULT);
        final byte[] bytes = fileContent.getBytes(Files.UTF_8);
        long p = buffPtr;
        for (int i = 0, n = bytes.length; i < n; i++) {
            Unsafe.putByte(p++, bytes[i]);
        }
        Unsafe.putByte(p, (byte) 0);
        long fd = -1;
        try {
            fd = Files.openAppend(path.concat(fileName).$());
            if (fd > -1) {
                Files.truncate(fd, 0);
                Files.append(fd, buffPtr, bytes.length);
                Files.sync();
            }
            Assert.assertTrue(Files.exists(fd));
        } finally {
            Files.close(fd);
            Unsafe.free(buffPtr, buffSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    // The open flags of the descriptor, in the octal form that /proc/self/fdinfo (Linux) prints.
    private static int fdInfoFlags(long fd) throws IOException {
        final java.nio.file.Path fdInfo = java.nio.file.Paths.get("/proc/self/fdinfo/" + Files.toOsFd(fd));
        for (String line : java.nio.file.Files.readAllLines(fdInfo)) {
            if (line.startsWith("flags:")) {
                return Integer.parseInt(line.substring("flags:".length()).trim(), 8);
            }
        }
        throw new AssertionError("no flags in " + fdInfo);
    }

    private static String realPath(File file) throws IOException {
        return file.toPath().toRealPath().toString();
    }

    private static int runCommand(String... command) throws IOException, InterruptedException {
        return new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start()
                .waitFor();
    }

    // runs the code on a thread that binds as a carrier, see CarrierIdentity, as a worker thread does
    private static void runOnCarrier(Runnable code) throws InterruptedException {
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread carrier = new Thread(() -> {
            CarrierIdentity.bind();
            try {
                code.run();
            } catch (Throwable th) {
                failure.set(th);
            } finally {
                CarrierIdentity.unbind();
            }
        });
        carrier.start();
        carrier.join();
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
    }

    private static void testAllocateConcurrent0(FilesFacade ff, String pathName, int index, AtomicInteger errors) {
        try (
                Path path = new Path().of(pathName).concat("hello.").put(index).put(".txt");
                Path p2 = new Path().of(pathName)
        ) {
            long fd = -1;
            long mem = -1;
            long diskSize = ff.getDiskFreeSpace(p2.$());
            Assert.assertNotEquals(-1, diskSize);
            long fileSize = diskSize / 3 * 2;
            try {
                fd = ff.openRW(path.$(), CairoConfiguration.O_NONE);
                assert fd != -1;
                if (ff.allocate(fd, fileSize)) {
                    mem = ff.mmap(fd, fileSize, 0, Files.MAP_RW, 0);
                    Unsafe.putLong(mem, 123455);
                }
            } finally {
                if (mem != -1) {
                    ff.munmap(mem, fileSize, 0);
                }

                if (fd != -1) {
                    ff.close(fd);
                }

                ff.remove(path.$());
            }
        } catch (Throwable e) {
            e.printStackTrace(System.out);
            errors.incrementAndGet();
        }
    }

    private static void touch(File file) throws IOException {
        FileOutputStream fos = new FileOutputStream(file);
        fos.close();
    }

    private static void writeDirectIOTestFile(File file, int len) throws IOException {
        final byte[] bytes = new byte[len];
        for (int i = 0; i < len; i++) {
            bytes[i] = (byte) (i * 31);
        }
        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write(bytes);
        }
    }

    // Creates a disk image of the file system format, mounts it, and checks the name and the status that
    // Files.getFileSystemStatus reports for the mounted volume. Skips the check where hdiutil cannot mount an image.
    private void assertFileSystemStatusOfImage(String format, String expectedName, boolean isExpectedSupported) throws Exception {
        assertMemoryLeak(() -> {
            final File dir = temporaryFolder.newFolder();
            final File image = new File(dir, "volume.sparseimage");
            final File mountPoint = new File(dir, "mnt");
            Assert.assertTrue(mountPoint.mkdir());
            Assume.assumeTrue(
                    "hdiutil cannot create an image of " + format,
                    runCommand("hdiutil", "create", "-quiet", "-size", "16m", "-fs", format, "-type", "SPARSE", "-volname", "qdb", image.getAbsolutePath()) == 0
            );
            Assume.assumeTrue(
                    "hdiutil cannot attach an image of " + format,
                    runCommand("hdiutil", "attach", "-quiet", "-nobrowse", "-mountpoint", mountPoint.getAbsolutePath(), image.getAbsolutePath()) == 0
            );
            try (Path path = new Path()) {
                path.of(mountPoint.getAbsolutePath());
                final int status = Files.getFileSystemStatus(path.$());
                // the file system name overwrites the path
                path.seekZ();
                Assert.assertEquals(expectedName, path.toString());
                Assert.assertEquals(format + " status " + status, isExpectedSupported, status < 0);
            } finally {
                runCommand("hdiutil", "detach", "-quiet", "-force", mountPoint.getAbsolutePath());
            }
        });
    }

    private void assertHardLinkPreservesFileContent(String fileName) throws Exception {
        assertMemoryLeak(() -> {
            File dbRoot = temporaryFolder.newFolder("dbRoot");
            final String fileContent = "The theoretical tightest upper bound on the information rate of" + EOL +
                    "data that can be communicated at an arbitrarily low error rate using an average" + EOL +
                    "received signal power S through an analog communication channel subject to" + EOL +
                    "additive white Gaussian noise (AWGN) of power N:" + EOL + EOL +
                    "C = B * log_2(1 + S/N)" + EOL + EOL +
                    "where" + EOL + EOL +
                    "C is the channel capacity in bits per second, a theoretical upper bound on the net " + EOL +
                    "  bit rate (information rate, sometimes denoted I) excluding error-correction codes;" + EOL +
                    "B is the bandwidth of the channel in hertz (passband bandwidth in case of a bandpass " + EOL +
                    "signal);" + EOL +
                    "S is the average received signal power over the bandwidth (in case of a carrier-modulated " + EOL +
                    "passband transmission, often denoted C), measured in watts (or volts squared);" + EOL +
                    "N is the average power of the noise and interference over the bandwidth, measured in " + EOL +
                    "watts (or volts squared); and" + EOL +
                    "S/N is the signal-to-noise ratio (SNR) or the carrier-to-noise ratio (CNR) of the " + EOL +
                    "communication signal to the noise and interference at the receiver (expressed as a linear" + EOL +
                    "power ratio, not aslogarithmic decibels)." + EOL;
            try (
                    Path srcFilePath = new Path().of(dbRoot.getAbsolutePath());
                    Path hardLinkFilePath = new Path().of(dbRoot.getAbsolutePath()).concat(fileName).put(".1")
            ) {
                createTempFile(srcFilePath, fileName, fileContent);

                // perform the hard link
                Assert.assertEquals(0, Files.hardLink(srcFilePath.$(), hardLinkFilePath.$()));

                // check content are the same
                assertEqualsFileContent(hardLinkFilePath, fileContent);

                // delete source file
                Assert.assertTrue(TestUtils.remove(srcFilePath.$()));

                // check linked file still exists and content are the same
                assertEqualsFileContent(hardLinkFilePath, fileContent);

                TestUtils.remove(srcFilePath.$());
                Assert.assertTrue(TestUtils.remove(hardLinkFilePath.$()));
            }
        });
    }

    private void assertLastModified(Path path, long t) throws IOException {
        File f = temporaryFolder.newFile();
        Assert.assertTrue(Files.touch(path.of(f.getAbsolutePath()).$()));
        Assert.assertTrue(Files.setLastModified(path.$(), t));
        Assert.assertEquals(t, Files.getLastModified(path.$()));
    }

    private void assertSoftLinkDoesNotPreserveFileContent(String fileName) throws Exception {
        assertMemoryLeak(() -> {
            File tmpFolder = temporaryFolder.newFolder("soft");
            final String fileContent = "A soft link is automatically interpreted and followed by the OS as " + EOL +
                    "a path to another file, or directory, called the 'target'. The soft link is itself a " + EOL +
                    "file that exists independently of its target. If the soft link is deleted, its target " + EOL +
                    "remains unaffected. If a soft link points to a target, and the target is moved, renamed, " + EOL +
                    "or deleted, the soft link is not automatically updated/deleted and continues to point" + EOL +
                    "to the old target, now a non-existing file, or directory." + EOL +
                    "Soft links may point to any file, or directory, irrespective of the volumes on which " + EOL +
                    "both the link and the target reside." + EOL;

            try (
                    Path srcFilePath = new Path().of(tmpFolder.getAbsolutePath());
                    Path coldRoot = new Path().of(srcFilePath).concat("S3").slash();
                    Path softLinkRenamedFilePath = new Path().of(coldRoot).concat(fileName);
                    Path softLinkFilePath = new Path().of(softLinkRenamedFilePath).put(TableUtils.ATTACHABLE_DIR_MARKER)
            ) {
                createTempFile(srcFilePath, fileName, fileContent); // updates srcFilePath

                // create the soft link
                createSoftLink(coldRoot, srcFilePath, softLinkFilePath);

                // check contents are the same
                assertEqualsFileContent(softLinkFilePath, fileContent);

                // delete soft link
                Assert.assertTrue(TestUtils.remove(softLinkFilePath.$()));

                // check original file still exists and contents are the same
                assertEqualsFileContent(srcFilePath, fileContent);

                // create the soft link again
                createSoftLink(coldRoot, srcFilePath, softLinkFilePath);

                // rename the link
                Assert.assertEquals(0, Files.rename(softLinkFilePath.$(), softLinkRenamedFilePath.$()));

                // check contents are the same
                assertEqualsFileContent(softLinkRenamedFilePath, fileContent);

                // delete original file
                Assert.assertTrue(TestUtils.remove(srcFilePath.$()));

                // check that when listing the folder where the link is, we can actually find it
                File link = new File(softLinkRenamedFilePath.toString());
                File[] fileArray = link.getParentFile().listFiles();
                Assert.assertNotNull(fileArray);
                List<File> files = Arrays.asList(fileArray);
                Assert.assertEquals(fileName, files.getFirst().getName());

                // however, OS checks do check the existence of the file pointed to
                Assert.assertFalse(link.exists());
                Assert.assertFalse(link.canRead());
                Assert.assertEquals(-1, Files.openRO(softLinkFilePath.$()));
                Assert.assertTrue(TestUtils.remove(softLinkRenamedFilePath.$()));
            }
        });
    }

    private boolean isDirOrSoftLinkDir(File basePath, String path) {
        try (Path p = new Path().of(new File(basePath, path).toString())) {
            return Files.isDirOrSoftLinkDir(p.$());
        }
    }

    private void setupPath(File baseDir, String scenario) throws IOException {
        // Under the base dir:
        //   - create dirs for any scenario ending in /
        //   - create symlinks for any scenario containing arrows (i.e. "LINK -> TARGET")
        //   - create files for any other scenario
        if (scenario.contains(" -> ")) {
            final String[] parts = scenario.split(" -> ");
            final String targetPathString = parts[1].replaceAll("/$", "");
            final File target = new File(baseDir, targetPathString);
            final File link = new File(baseDir, parts[0]);
            Assert.assertTrue(link.getParentFile().exists() || link.getParentFile().mkdirs());
            try (
                    Path targetPath = new Path().of(target.getAbsolutePath());
                    Path linkPath = new Path().of(link.getAbsolutePath())
            ) {
                Files.softLink(targetPath.$(), linkPath.$());
                Assert.assertTrue(
                        "Could not set up scenario: " + scenario,
                        Files.exists(linkPath.$()));
            }

        } else if (scenario.endsWith("/")) {
            final File file = new File(baseDir, scenario.replaceAll("/$", ""));
            Assert.assertTrue(file.mkdirs());
            Assert.assertTrue(
                    "Could not set up scenario: " + scenario,
                    file.exists());
        } else {
            final File file = new File(baseDir, scenario);
            Assert.assertTrue(file.getParentFile().exists() || file.getParentFile().mkdirs());
            touch(file);
            Assert.assertTrue(
                    "Could not set up scenario: " + scenario,
                    file.exists());
        }
    }
}
