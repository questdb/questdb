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

package io.questdb.test.log;

import io.questdb.log.Log;
import io.questdb.log.LogError;
import io.questdb.log.LogFactory;
import io.questdb.log.LogLevel;
import io.questdb.log.LogRecordUtf8Sink;
import io.questdb.log.LogWriter;
import io.questdb.log.LogWriterConfig;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.lang.classfile.ClassFile;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE;
import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE_NONE;

public class LogParanoiaTest {
    private static final Log LOG = LogFactory.getLog(LogParanoiaTest.class);

    @Test
    public void testBrokenUtf8RaisesError() {
        final char lead2 = (char) 0b110_001_01;
        final char cont = (char) 0b10_11_0101;
        final char a = 'a';
        final String broken = "" + lead2 + cont + cont + cont + a + a;
        final String good = "" + lead2 + cont + a + a;
        final int iterCount = 10;

        for (int i = 0; i < iterCount; i++) {
            LOG.info().$("broken follows").$();
            try {
                LOG.info().$(broken).$();
                Assert.fail();
            } catch (LogError e) {
                // validateUtf8 formats invalid bytes via Utf8s.stringFromUtf8BytesSafe
                TestUtils.assertContains(e.getMessage(), "\u0175\\xB5\\xB5aa");
            }
            LOG.info().$("good follows").$();
            LOG.info().$(good).$();
            LOG.info().$("end").$();
        }
    }

    @Test
    public void testLeakedRecordRaisesError() {
        final int iterCount = 10;
        LOG.info().$("initial record").$();
        for (int i = 0; i < iterCount; i++) {
            LOG.info().$("leaked record");
            try {
                LOG.info().$("subsequent record").$();
                Assert.fail();
            } catch (LogError e) {
                // expected
            }
            LOG.info().$("good record").$();
        }
    }

    // ParanoiaState.LOG_PARANOIA_MODE is set during class init and checks its stack
    // trace to find callers from a test framework. If the class gets initialized from
    // a background thread, it will fail to detect the test framework, and this test
    // will fail.
    @Test
    public void testLogParanoiaModeEnabled() {
        Assert.assertNotEquals(LOG_PARANOIA_MODE_NONE, LOG_PARANOIA_MODE);
    }

    @Test
    public void testNonAsciiLoggerNameLogsValidUtf8() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicReference<RingQueue<LogRecordUtf8Sink>> ringRef = new AtomicReference<>();
            final AtomicReference<SCSequence> seqRef = new AtomicReference<>();
            try (LogFactory factory = new LogFactory()) {
                factory.add(new LogWriterConfig(LogLevel.INFO, (ring, seq, level) -> {
                    ringRef.set(ring);
                    seqRef.set(seq);
                    return new LogWriter() {
                        @Override
                        public void bindProperties(LogFactory f) {
                        }

                        @Override
                        public boolean run(@NotNull WorkerContext workerContext) {
                            return false;
                        }
                    };
                }));
                factory.bind();

                final Log umlautLog = factory.create("io.questdb.t\u00e4ble", false);
                umlautLog.info().$("ok").$();
                final long c1 = seqRef.get().next();
                Assert.assertTrue(c1 >= 0);
                final String line1 = ringRef.get().get(c1).toString();
                seqRef.get().done(c1);
                TestUtils.assertContains(line1, "i.q.t\u00e4ble ok");

                // Package segment starting with a surrogate pair tests lone-surrogate replacement in compressScope.
                final Log emojiPkgLog = factory.create("io.\uD83D\uDE00.T\u00e4ble", false);
                emojiPkgLog.info().$("ok").$();
                final long c2 = seqRef.get().next();
                Assert.assertTrue(c2 >= 0);
                final String line2 = ringRef.get().get(c2).toString();
                seqRef.get().done(c2);
                TestUtils.assertContains(line2, "T\u00e4ble ok");
            }
        });
    }

    @Test
    public void testNonAsciiThrowableAndStackFrameLogValidUtf8() throws Exception {
        final RuntimeException primary = newNonAsciiException("io/questdb/test/log/T\u00e4bleException", "boom-\u00e9");
        primary.setStackTrace(new StackTraceElement[]{
                new StackTraceElement("io.questdb.T\u00e4bleClass", "m\u00e9thod", "T\u00e4ble.java", 42)
        });
        final RuntimeException suppressed = newNonAsciiException("io/questdb/test/log/C\u00e4useException", "sup-\u00fc");
        suppressed.setStackTrace(new StackTraceElement[]{
                new StackTraceElement("io.questdb.C\u00e4useClass", "c\u00e4use", "C\u00e4use.java", 7)
        });
        primary.addSuppressed(suppressed);
        suppressed.initCause(primary);

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            LOG.info().$("failed ").$(primary).$();
            capture.waitFor("io.questdb.test.log.T\u00e4bleException: boom-\u00e9");
            capture.waitFor("\tat io.questdb.T\u00e4bleClass.m\u00e9thod(T\u00e4ble.java:42)");
            capture.waitFor("Suppressed: io.questdb.test.log.C\u00e4useException: sup-\u00fc");
            capture.waitFor("[CIRCULAR REFERENCE:io.questdb.test.log.T\u00e4bleException: boom-\u00e9]");
        } finally {
            capture.stop();
        }
    }

    @Test
    public void testSafeLogsSurrogatesAsHex() {
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            final Utf8String surrogate = new Utf8String(new byte[]{'s', (byte) 0xED, (byte) 0xA0, (byte) 0x80, 'e'}, false);
            LOG.info().$("surrogate=").$safe(surrogate).$();
            capture.waitFor("surrogate=s\\xED\\xA0\\x80e");
        } finally {
            capture.stop();
        }
    }

    private static RuntimeException newNonAsciiException(String internalName, String message) throws Exception {
        final ClassDesc runtimeEx = ClassDesc.of("java.lang.RuntimeException");
        final MethodTypeDesc ctorDesc = MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_String);
        final byte[] bytes = ClassFile.of().build(ClassDesc.ofInternalName(internalName), cb -> {
            cb.withSuperclass(runtimeEx);
            cb.withMethodBody("<init>", ctorDesc, ClassFile.ACC_PUBLIC, code -> {
                code.aload(0);
                code.aload(1);
                code.invokespecial(runtimeEx, "<init>", ctorDesc);
                code.return_();
            });
        });
        final class DynamicLoader extends ClassLoader {
            DynamicLoader() {
                super(LogParanoiaTest.class.getClassLoader());
            }

            Class<?> define(byte[] classBytes) {
                return defineClass(null, classBytes, 0, classBytes.length);
            }
        }
        final Class<?> cls = new DynamicLoader().define(bytes);
        return (RuntimeException) cls.getConstructor(String.class).newInstance(message);
    }
}
