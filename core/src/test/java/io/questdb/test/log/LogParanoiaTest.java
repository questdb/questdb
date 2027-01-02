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

import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.log.Log;
import io.questdb.log.LogError;
import io.questdb.log.LogFactory;
import io.questdb.log.LogLevel;
import io.questdb.log.LogRecordUtf8Sink;
import io.questdb.log.LogWriter;
import io.questdb.log.LogWriterConfig;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Utf8Sequence;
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
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE;
import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE_NONE;

public class LogParanoiaTest {
    private static final Log LOG = LogFactory.getLog(LogParanoiaTest.class);

    public static RuntimeException newNonAsciiException(String internalName, String message) throws Exception {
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
        final MethodHandle ctor = MethodHandles.publicLookup().findConstructor(
                cls,
                MethodType.methodType(void.class, String.class)
        );
        try {
            return (RuntimeException) ctor.invoke(message);
        } catch (Throwable t) {
            if (t instanceof Exception e) {
                throw e;
            }
            if (t instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(t);
        }
    }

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
            LOG.info().$("leaked record"); // unterminated-log-ok
            try {
                LOG.info().$("subsequent record").$();
                Assert.fail();
            } catch (LogError e) {
                // expected
            }
            LOG.info().$("good record").$();
        }
    }

    @Test
    public void testSafeDirectUtf8ExceptionReleasesRecordAndUtf8IsBounded() {
        Assert.assertNotEquals(LOG_PARANOIA_MODE_NONE, LOG_PARANOIA_MODE);
        final DirectUtf8Sequence throwingDirect = new DirectUtf8Sequence() {
            @Override
            public @NotNull CharSequence asAsciiCharSequence() {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte byteAt(int index) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long lo() {
                throw new IllegalStateException("direct lo boom");
            }

            @Override
            public long ptr() {
                return lo();
            }

            @Override
            public int size() {
                return 4;
            }
        };
        try {
            LOG.info().$("before-throw ").$safe(throwingDirect).$();
            Assert.fail("expected IllegalStateException");
        } catch (IllegalStateException e) {
            Assert.assertEquals("direct lo boom", e.getMessage());
        }
        // Record must have been released on failure so the next log call does not raise LogError.
        LOG.info().$("after-throw").$();

        // AsyncLogRecord.$safe(Utf8Sequence) must delegate to bounded HeapLogRecordUtf8Sink.putSafe.
        final int[] byteAtCalls = new int[1];
        final Utf8Sequence oversized = new Utf8Sequence() {
            @Override
            public @NotNull CharSequence asAsciiCharSequence() {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte byteAt(int index) {
                byteAtCalls[0]++;
                return 'a';
            }

            @Override
            public int size() {
                return 1_000_000;
            }
        };
        LOG.info().$("oversized=").$safe(oversized).$();
        Assert.assertTrue(
                "expected bounded positive reads through AsyncLogRecord.$safe, got " + byteAtCalls[0],
                byteAtCalls[0] > 0 && byteAtCalls[0] < 100_000
        );
    }

    @Test
    public void testLogLevelInitAndHeaderMutationSync() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicReference<RingQueue<LogRecordUtf8Sink>> ringRef = new AtomicReference<>();
            final AtomicReference<SCSequence> seqRef = new AtomicReference<>();
            final boolean isVerboseBefore = " INFO ".equals(LogLevel.INFO_HEADER);
            final String origAdvisory = LogLevel.ADVISORY_HEADER;
            final String origCritical = LogLevel.CRITICAL_HEADER;
            final String origDebug = LogLevel.DEBUG_HEADER;
            final String origError = LogLevel.ERROR_HEADER;
            final String origInfo = LogLevel.INFO_HEADER;
            try (LogFactory factory = new LogFactory()) {
                factory.add(new LogWriterConfig(LogLevel.ALL, (ring, seq, level) -> {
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
                final Log log = factory.create("io.questdb.hdr", false);

                LogLevel.init(new DefaultCairoConfiguration(".") {
                    @Override
                    public boolean getLogLevelVerbose() {
                        return true;
                    }
                });
                log.advisoryW().$("a").$();
                log.critical().$("c").$();
                log.debugW().$("d").$();
                log.errorW().$("e").$();
                log.infoW().$("i").$();

                final List<String> expectedVerbose = List.of(
                        " ADVISORY i.q.hdr a",
                        " CRITICAL i.q.hdr c",
                        " DEBUG i.q.hdr d",
                        " ERROR i.q.hdr e",
                        " INFO i.q.hdr i"
                );
                for (int i = 0, n = expectedVerbose.size(); i < n; i++) {
                    final long c = seqRef.get().next();
                    Assert.assertTrue(c >= 0);
                    final String line = ringRef.get().get(c).toString();
                    seqRef.get().done(c);
                    TestUtils.assertContains(line, expectedVerbose.get(i));
                }

                // Direct mutation of public LogLevel.INFO_HEADER must take effect immediately via $safe fallback.
                LogLevel.INFO_HEADER = " \u00cfNFO ";
                log.info().$("mut").$();
                final long cm = seqRef.get().next();
                Assert.assertTrue(cm >= 0);
                final String mutLine = ringRef.get().get(cm).toString();
                seqRef.get().done(cm);
                TestUtils.assertContains(mutLine, " \u00cfNFO i.q.hdr mut");

                // Compact reset must restore all 5 headers and cached Utf8Strings.
                LogLevel.init(new DefaultCairoConfiguration(".") {
                    @Override
                    public boolean getLogLevelVerbose() {
                        return false;
                    }
                });
                Assert.assertEquals(" A ", LogLevel.ADVISORY_HEADER);
                Assert.assertEquals(" C ", LogLevel.CRITICAL_HEADER);
                Assert.assertEquals(" D ", LogLevel.DEBUG_HEADER);
                Assert.assertEquals(" E ", LogLevel.ERROR_HEADER);
                Assert.assertEquals(" I ", LogLevel.INFO_HEADER);
                log.info().$("compact").$();
                final long cc = seqRef.get().next();
                Assert.assertTrue(cc >= 0);
                final String compactLine = ringRef.get().get(cc).toString();
                seqRef.get().done(cc);
                TestUtils.assertContains(compactLine, " I i.q.hdr compact");
            } finally {
                LogLevel.init(new DefaultCairoConfiguration(".") {
                    @Override
                    public boolean getLogLevelVerbose() {
                        return isVerboseBefore;
                    }
                });
                LogLevel.ADVISORY_HEADER = origAdvisory;
                LogLevel.CRITICAL_HEADER = origCritical;
                LogLevel.DEBUG_HEADER = origDebug;
                LogLevel.ERROR_HEADER = origError;
                LogLevel.INFO_HEADER = origInfo;
            }
        });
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

                // LogFactory.compressScope picks only the high surrogate of the emoji segment,
                // and Utf8String replaces that lone surrogate with '?' during UTF-8 encoding.
                final Log emojiPkgLog = factory.create("io.\uD83D\uDE00.T\u00e4ble", false);
                emojiPkgLog.info().$("ok").$();
                final long c2 = seqRef.get().next();
                Assert.assertTrue(c2 >= 0);
                final String line2 = ringRef.get().get(c2).toString();
                seqRef.get().done(c2);
                TestUtils.assertContains(line2, "i.?.T\u00e4ble ok");

                // GuaranteedLogger inherits AbstractLogRecord and must encode non-ASCII names identically.
                final Log guaranteedLog = factory.create("io.questdb.g\u00fc\u00e4ranteed", true);
                guaranteedLog.info().$("ok").$();
                final long c3 = seqRef.get().next();
                Assert.assertTrue(c3 >= 0);
                final String line3 = ringRef.get().get(c3).toString();
                seqRef.get().done(c3);
                TestUtils.assertContains(line3, "i.q.g\u00fc\u00e4ranteed ok");
            }
        });
    }

    @Test
    public void testNonAsciiThrowableAndStackFrameLogValidUtf8() throws Exception {
        final RuntimeException primary = newNonAsciiException("io/questdb/test/log/T\u00e4bleException", "boom-\u00e9");
        primary.setStackTrace(new StackTraceElement[]{
                new StackTraceElement("io.questdb.T\u00e4bleClass", "m\u00e9thod", "T\u00e4ble.java", 42),
                new StackTraceElement("io.questdb.N\u00e4tiveClass", "n\u00e4tiveCall", null, -2),
                new StackTraceElement("io.questdb.N\u00f6LineClass", "n\u00f6Line", "N\u00f6Line.java", -1),
                new StackTraceElement("io.questdb.Unkn\u00f6wnClass", "unkn\u00f6wn", null, -1)
        });
        final RuntimeException suppressed = newNonAsciiException("io/questdb/test/log/S\u00fcppressedException", "sup-\u00fc");
        suppressed.setStackTrace(new StackTraceElement[]{
                new StackTraceElement("io.questdb.S\u00fcppressedClass", "s\u00fcp", "S\u00fcppressed.java", 7)
        });
        final RuntimeException cause = newNonAsciiException("io/questdb/test/log/C\u00e4useException", "cause-\u00f6");
        cause.setStackTrace(new StackTraceElement[]{
                new StackTraceElement("io.questdb.C\u00e4useClass", "c\u00e4use", "C\u00e4use.java", 11)
        });
        primary.addSuppressed(suppressed);
        suppressed.initCause(primary);
        primary.initCause(cause);

        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            LOG.info().$("failed ").$(primary).$();
            capture.waitFor("io.questdb.test.log.T\u00e4bleException: boom-\u00e9");
            capture.waitFor("\tat io.questdb.T\u00e4bleClass.m\u00e9thod(T\u00e4ble.java:42)");
            capture.waitFor("\tat io.questdb.N\u00e4tiveClass.n\u00e4tiveCall(Native Method)");
            capture.waitFor("\tat io.questdb.N\u00f6LineClass.n\u00f6Line(N\u00f6Line.java)");
            capture.waitFor("\tat io.questdb.Unkn\u00f6wnClass.unkn\u00f6wn(Unknown Source)");
            capture.waitFor("Suppressed: io.questdb.test.log.S\u00fcppressedException: sup-\u00fc");
            capture.waitFor("\tat io.questdb.S\u00fcppressedClass.s\u00fcp(S\u00fcppressed.java:7)");
            capture.waitFor("[CIRCULAR REFERENCE:io.questdb.test.log.T\u00e4bleException: boom-\u00e9]");
            capture.waitFor("Caused by: io.questdb.test.log.C\u00e4useException: cause-\u00f6");
            capture.waitFor("\tat io.questdb.C\u00e4useClass.c\u00e4use(C\u00e4use.java:11)");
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
}
