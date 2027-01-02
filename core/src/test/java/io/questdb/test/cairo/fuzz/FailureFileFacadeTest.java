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

package io.questdb.test.cairo.fuzz;

import io.questdb.cairo.TableUtils;
import io.questdb.cairo.read.FileRead;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.FileOutputStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

public class FailureFileFacadeTest extends AbstractTest {
    private static final FilesFacade FF = TestFilesFacadeImpl.INSTANCE;
    private static final int LENGTH = 64;
    private static final int MKDIR_MODE = 509;
    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    /**
     * A write through the destination shows in the source when hardLinkDirRecursive() linked the directory, and not
     * when it copied it.
     */
    @Test
    public void testHardLinkDirRecursiveCopiesOnlyDetachingDirWhenDetachCopied() throws Exception {
        assertMemoryLeak(() -> {
            final FailureFileFacade ff = new FailureFileFacade(TestFilesFacadeImpl.INSTANCE);
            final String tempRoot = temporaryFolder.getRoot().getAbsolutePath();
            final File srcFile = new File(temporaryFolder.newFolder("x"), "f.d");
            TestUtils.writeStringToFile(srcFile, "a");
            try (Path src = new Path(); Path dst = new Path()) {
                src.of(tempRoot).concat("x");

                // the switch is off by default: the temporary directory of DETACH PARTITION gets a hard link
                dst.of(tempRoot).concat("x.1").put(TableUtils.DETACHING_DIR_MARKER);
                Assert.assertEquals(0, ff.hardLinkDirRecursive(src, dst, MKDIR_MODE));
                final File linkedWhileOff = new File(dst.toString(), "f.d");
                Assert.assertEquals("a", TestUtils.readStringFromFile(linkedWhileOff));
                TestUtils.writeStringToFile(linkedWhileOff, "b");
                Assert.assertEquals("b", TestUtils.readStringFromFile(srcFile));

                // the temporary directory of DETACH PARTITION gets a copy while the switch is on
                ff.setDetachCopied(true);
                dst.of(tempRoot).concat("x.2").put(TableUtils.DETACHING_DIR_MARKER);
                Assert.assertEquals(0, ff.hardLinkDirRecursive(src, dst, MKDIR_MODE));
                final File copied = new File(dst.toString(), "f.d");
                Assert.assertEquals("b", TestUtils.readStringFromFile(copied));
                TestUtils.writeStringToFile(copied, "c");
                Assert.assertEquals("b", TestUtils.readStringFromFile(srcFile));

                // any other directory gets a hard link while the switch is on
                dst.of(tempRoot).concat("x.3");
                Assert.assertEquals(0, ff.hardLinkDirRecursive(src, dst, MKDIR_MODE));
                final File linkedWhileOn = new File(dst.toString(), "f.d");
                Assert.assertEquals("b", TestUtils.readStringFromFile(linkedWhileOn));
                TestUtils.writeStringToFile(linkedWhileOn, "d");
                Assert.assertEquals("d", TestUtils.readStringFromFile(srcFile));
            }
        });
    }

    @Test
    public void testSingleThreadScopeCountsReadsOnTheArmingThread() throws Exception {
        // a pool without workers runs each read on the thread that submits it, in the order the thread submits them
        assertSingleThreadScope(0, (failureFf, pool, read, fd, buf) -> {
            failureFf.setToFailAfterOnCurrentThread(2);
            pool.submit(read.of(fd, buf, LENGTH, 0, r -> {
            }));
            Assert.assertEquals(LENGTH, read.getResult());
            pool.submit(read.of(fd, buf, LENGTH, 0, r -> {
            }));
            Assert.assertEquals(-1, read.getResult());
            Assert.assertEquals(1, failureFf.failureGenerated());
            Assert.assertEquals(0, failureFf.readFailureGenerated());
            Assert.assertNull(failureFf.contaminatingThreadName());
        });
    }

    @Test
    public void testSingleThreadScopeReportsReadWorkers() throws Exception {
        // a worker would count down concurrently with the arming thread, which would make the failing op depend on
        // scheduling, so it neither counts nor fires
        assertSingleThreadScope(1, (failureFf, pool, read, fd, buf) -> {
            failureFf.setToFailAfterOnCurrentThread(1);
            final CountDownLatch done = new CountDownLatch(1);
            pool.submit(read.of(fd, buf, LENGTH, 0, r -> done.countDown()));
            Assert.assertTrue(done.await(30, TimeUnit.SECONDS));
            Assert.assertEquals(LENGTH, read.getResult());
            Assert.assertTrue(failureFf.isArmed());
            Assert.assertEquals(0, failureFf.failureGenerated());
            Assert.assertEquals(FileReadPool.WORKER_NAME_PREFIX + 0, failureFf.contaminatingThreadName());

            Assert.assertEquals(-1, failureFf.read(fd, buf, LENGTH, 0));
            Assert.assertEquals(1, failureFf.failureGenerated());
        });
    }

    private static void assertSingleThreadScope(int workerCount, SingleThreadScopeCode code) throws Exception {
        assertMemoryLeak(() -> {
            final File file = new File(root, "failure-file-facade.d");
            try (FileOutputStream out = new FileOutputStream(file)) {
                out.write(new byte[LENGTH]);
            }
            final FailureFileFacade failureFf = new FailureFileFacade(FF);
            final long buf = Unsafe.malloc(LENGTH, MemoryTag.NATIVE_DEFAULT);
            long fd = -1;
            try (Path path = new Path(); FileReadPool pool = new FileReadPool(failureFf, workerCount)) {
                fd = FF.openRO(path.of(file.getAbsolutePath()).$());
                Assert.assertTrue(fd > -1);
                code.run(failureFf, pool, new FileRead(), fd, buf);
            } finally {
                failureFf.clearFailures();
                if (fd > -1) {
                    FF.close(fd);
                }
                Unsafe.free(buf, LENGTH, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @FunctionalInterface
    private interface SingleThreadScopeCode {
        void run(FailureFileFacade failureFf, FileReadPool pool, FileRead read, long fd, long buf) throws Exception;
    }
}
