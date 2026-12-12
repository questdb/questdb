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

package io.questdb.test.network;

import io.questdb.ClientTlsConfiguration;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.IOOperation;
import io.questdb.network.JavaTlsClientSocket;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.PlainSocket;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractOomSweepTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLEngineResult.Status;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSession;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;

/**
 * Drives {@link JavaTlsClientSocket} with a scripted {@link SSLEngine} and a scripted network facade, so every
 * handshake, record and close path runs without a TLS peer.
 */
public class JavaTlsClientSocketTest extends AbstractOomSweepTest {
    private static final int FAKE_FD = 7;
    private static final Log LOG = LogFactory.getLog(JavaTlsClientSocketTest.class);
    private static final String NON_EMPTY_OVERFLOW = "Buffer overflow during TLS handshake with non-empty output buffer. This should not happen, please report as a bug";
    private static final byte[] RECV_EOF = new byte[0];
    private static final byte[] RECV_WOULD_BLOCK = new byte[0];
    private static final String TLS_BUFFER_SIZE_PROPERTY = "questdb.experimental.tls.buffersize";
    private static final int WAIT_FATAL = 0;
    private static final int WAIT_NONE = 2;
    private static final int WAIT_PASSIVE = 1;

    @After
    public void clearTlsBufferSize() {
        System.clearProperty(TLS_BUFFER_SIZE_PROPERTY);
    }

    @Test
    public void testCloseResetsWrapInputBufferAndDoesNotSpinOnWouldBlock() throws Exception {
        System.setProperty(TLS_BUFFER_SIZE_PROPERTY, "64");
        assertMemoryLeak(() -> {
            // a would-block socket gets exactly one write attempt
            assertClose(new int[]{0}, "close_notify(src=0) sendCalls=1 sent= buffered=false tls=false closed=true");
            // a socket that takes 2 bytes per call drains the queued record and close_notify
            assertClose(new int[]{2, 2, 2, 2}, "close_notify(src=0) sendCalls=4 sent=abNOTIF buffered=false tls=false closed=true");
        });
    }

    @Test
    public void testHandshakeStateMachine() throws Exception {
        System.setProperty(TLS_BUFFER_SIZE_PROPERTY, "64");
        assertMemoryLeak(() -> {
            // NEED_UNWRAP with nothing to read waits for READ once and surfaces the waiter's deadline
            assertHandshake("wait:READ throw: deadline tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                engine.unwrapStep = (src, dst) -> result(Status.BUFFER_UNDERFLOW, HandshakeStatus.NEED_UNWRAP, 0, 0);
            });
            // NEED_WRAP with a full socket waits for WRITE once and surfaces the waiter's deadline
            assertHandshake("wait:WRITE throw: deadline tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> produce(dst, "abc", Status.OK, HandshakeStatus.NEED_UNWRAP);
                nf.sendLimits.add(0);
            });
            // the last flight carries a post-handshake record that the socket keeps as buffered input
            assertHandshake("started buffered=true tls=true sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(bytes("12345"));
                engine.unwrapStep = (src, dst) -> consume(src, 3, Status.OK, HandshakeStatus.FINISHED);
            });
            // a delegated task that ends the handshake reports NOT_HANDSHAKING, never FINISHED
            assertHandshake("task started buffered=false tls=true sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_TASK;
                engine.task = () -> {
                    log.put("task ");
                    engine.status = HandshakeStatus.NOT_HANDSHAKING;
                };
            });
            // wrap() overflowing an empty buffer grows it
            assertHandshake("wrap(cap=64) wrap(cap=128) started buffered=false tls=true sent=5", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> {
                    log.put("wrap(cap=").put(dst.capacity()).put(") ");
                    return dst.capacity() < 128
                            ? result(Status.BUFFER_OVERFLOW, HandshakeStatus.NEED_WRAP, 0, 0)
                            : produce(dst, "hello", Status.OK, HandshakeStatus.FINISHED);
                };
            });
            // wrap() overflowing a non-empty buffer would spin forever
            assertHandshake("throw: " + NON_EMPTY_OVERFLOW + " tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> produce(dst, "x", Status.BUFFER_OVERFLOW, HandshakeStatus.NEED_WRAP);
            });
            // unwrap() overflowing an empty buffer grows it
            assertHandshake("unwrap(cap=64) unwrap(cap=128) started buffered=false tls=true sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(bytes("ab"));
                engine.unwrapStep = (src, dst) -> {
                    log.put("unwrap(cap=").put(dst.capacity()).put(") ");
                    return dst.capacity() < 128
                            ? result(Status.BUFFER_OVERFLOW, HandshakeStatus.NEED_UNWRAP, 0, 0)
                            : consume(src, 2, Status.OK, HandshakeStatus.FINISHED);
                };
            });
            // unwrap() overflowing a non-empty buffer would spin forever
            assertHandshake("throw: " + NON_EMPTY_OVERFLOW + " tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(bytes("ab"));
                engine.unwrapStep = (src, dst) -> produce(dst, "x", Status.BUFFER_OVERFLOW, HandshakeStatus.NEED_UNWRAP);
            });
            assertHandshake("error: server closed connection unexpectedly tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> result(Status.CLOSED, HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            });
            assertHandshake("error: server closed connection unexpectedly tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(bytes("a"));
                engine.unwrapStep = (src, dst) -> result(Status.CLOSED, HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            });
            assertHandshake("error: socket read error tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(RECV_EOF);
            });
            assertHandshake("error: socket write error tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> produce(dst, "abc", Status.OK, HandshakeStatus.NEED_UNWRAP);
                nf.sendLimits.add(-1);
            });
            assertHandshake("throw: Buffer underflow during TLS handshake. This should not happen. please report as a bug tls=false sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> result(Status.BUFFER_UNDERFLOW, HandshakeStatus.NEED_WRAP, 0, 0);
            });
            assertHandshake("throw: unexpected TLS handshake status: NEED_UNWRAP_AGAIN tls=false sent=0", WAIT_FATAL, (engine, nf, log) ->
                    engine.status = HandshakeStatus.NEED_UNWRAP_AGAIN
            );
            // a partial record read from the socket is followed by another read, not by a wait
            assertHandshake("started buffered=false tls=true sent=0", WAIT_FATAL, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(bytes("a"));
                nf.recvChunks.add(bytes("b"));
                engine.unwrapStep = (src, dst) -> src.remaining() < 2
                        ? result(Status.BUFFER_UNDERFLOW, HandshakeStatus.NEED_UNWRAP, 0, 0)
                        : consume(src, 2, Status.OK, HandshakeStatus.FINISHED);
            });
            // a full socket makes the handshake wait, then it writes the rest
            assertHandshake("wait:WRITE started buffered=false tls=true sent=5", WAIT_PASSIVE, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_WRAP;
                engine.wrapStep = (src, dst) -> produce(dst, "hello", Status.OK, HandshakeStatus.FINISHED);
                nf.sendLimits.add(0);
                nf.sendLimits.add(2);
            });
            // the one-argument overload retries without a waiter
            assertHandshake("started buffered=false tls=true sent=0", WAIT_NONE, (engine, nf, log) -> {
                engine.status = HandshakeStatus.NEED_UNWRAP;
                nf.recvChunks.add(RECV_WOULD_BLOCK);
                nf.recvChunks.add(bytes("ab"));
                engine.unwrapStep = (src, dst) -> src.remaining() < 2
                        ? result(Status.BUFFER_UNDERFLOW, HandshakeStatus.NEED_UNWRAP, 0, 0)
                        : consume(src, 2, Status.OK, HandshakeStatus.FINISHED);
            });

            // without a test engine the socket builds a real one, which sends its ClientHello first
            final ScriptedNetworkFacade nf = new ScriptedNetworkFacade();
            nf.recvChunks.add(RECV_EOF);
            final JavaTlsClientSocket socket = new JavaTlsClientSocket(nf, LOG, ClientTlsConfiguration.INSECURE_NO_VALIDATION, null);
            socket.of(FAKE_FD);
            try {
                socket.startTlsSession("localhost", op -> {
                });
                Assert.fail("the handshake must fail at the end of the stream");
            } catch (TlsSessionInitFailedException e) {
                TestUtils.assertEquals("socket read error", e.getFlyweightMessage());
            }
            Assert.assertFalse(socket.isTlsSessionStarted());
            Assert.assertTrue(nf.sent.length() > 0);
            socket.close();

            // sockets without their own waiter-aware handshake fall back to the one-argument call
            try {
                new PlainSocket(nf, LOG).startTlsSession(null, op -> {
                });
                Assert.fail("plain sockets do not start TLS");
            } catch (UnsupportedOperationException ignore) {
            }
        });
    }

    @Test
    public void testPrepareInternalBuffersOomRollback() throws Exception {
        System.setProperty(TLS_BUFFER_SIZE_PROPERTY, "1024");
        final ScriptedNetworkFacade nf = new ScriptedNetworkFacade();
        final ScriptedEngine engine = new ScriptedEngine();
        // the three internal buffers take 1 KiB each, so the sweep fails at each of them before it succeeds
        assertMemoryLeak(() -> assertOomSweep(4 * 1024, 256, null, () -> {
            final JavaTlsClientSocket socket = new JavaTlsClientSocket(nf, LOG, ClientTlsConfiguration.INSECURE_NO_VALIDATION, engine);
            socket.of(FAKE_FD);
            try {
                socket.startTlsSession("localhost");
                Assert.assertTrue(socket.isTlsSessionStarted());
            } finally {
                socket.close();
            }
            Assert.assertFalse(socket.isTlsSessionStarted());
        }));
    }

    @Test
    public void testRecvSpillGrowthOverlappingCompactionAndTruncatedEof() throws Exception {
        // records are [count][char] and decrypt to char repeated count times; count 0 is a control record,
        // 0xFF a close_notify and 0xFE a corrupt record. "+" marks buffered input after the call.
        assertMemoryLeak(() -> {
            // a record larger than the caller buffer spills, and the spill buffer grows from 4 to 8
            assertRecv(4, 2, 5, "aa+ aa+ aa+ bb 0", "\u0006a\u0002b");
            // three records in one read compact the input buffer over overlapping ranges
            assertRecv(8, 8, 2, "xyz 0", "\u0001x\u0001y\u0001z");
            assertRecv(8, 8, 2, "q 0", "\u0000?\u0001q");
            // a stream that ends inside a record reports the disconnect instead of 0
            assertRecv(8, 8, 2, "0 -1", "\u0001", "EOF");
            assertRecv(8, 8, 1, "-1", "EOF");
            assertRecv(8, 8, 2, "c -1", "\u0001c\u00ff\u0000");
            // plaintext already decrypted goes out first; the record that did not fit stays pending
            assertRecv(8, 2, 5, "a+ bb+ bb+ b 0", "\u0001a\u0005b");
            assertRecv(8, 8, 2, "a 0", "\u0001a\u0003");
            assertRecv(8, 1, 4, "a+ a+ a 0", "\u0003a\u0003");
            assertRecv(4, 1, 7, "a+ a+ a+ b+ b+ b 0", "\u0003a\u0003b");
            assertRecv(8, 1, 4, "a+ a+ a -1", "\u0003a\u00ff\u0000");
            assertRecv(8, 8, 1, "-1", "\u00fe\u0000");
        });
    }

    private static void assertClose(int[] closeSendLimits, String expected) throws Exception {
        final StringSink log = new StringSink();
        final ScriptedNetworkFacade nf = new ScriptedNetworkFacade();
        final ScriptedEngine engine = new ScriptedEngine();
        engine.wrapStep = (src, dst) -> {
            if (engine.isOutboundDone) {
                log.put("close_notify(src=").put(src.remaining()).put(") ");
                return produce(dst, "NOTIF", Status.CLOSED, HandshakeStatus.NOT_HANDSHAKING);
            }
            final int n = Math.min(2, src.remaining());
            for (int i = 0; i < n; i++) {
                dst.put(src.get());
            }
            return result(Status.OK, HandshakeStatus.NOT_HANDSHAKING, n, n);
        };
        final JavaTlsClientSocket socket = new JavaTlsClientSocket(nf, LOG, ClientTlsConfiguration.INSECURE_NO_VALIDATION, engine);
        socket.of(FAKE_FD);
        socket.startTlsSession("localhost", op -> {
            throw new IllegalStateException("unexpected wait");
        });
        final long mem = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < 4; i++) {
                Unsafe.putByte(mem + i, (byte) ('a' + i));
            }
            // the socket takes nothing, so two encrypted bytes stay queued and send() points at the caller's bytes
            nf.sendLimits.add(0);
            Assert.assertEquals(2, socket.send(mem, 4));
            Assert.assertTrue(socket.wantsTlsWrite());
            nf.sendCalls = 0;
            nf.sent.clear();
            for (int limit : closeSendLimits) {
                nf.sendLimits.add(limit);
            }
            socket.close();
        } finally {
            Unsafe.free(mem, 4, MemoryTag.NATIVE_DEFAULT);
        }
        log.put("sendCalls=").put(nf.sendCalls)
                .put(" sent=").put(nf.sent)
                .put(" buffered=").put(socket.hasBufferedInput())
                .put(" tls=").put(socket.isTlsSessionStarted())
                .put(" closed=").put(socket.isClosed());
        TestUtils.assertEquals(expected, log);
    }

    private static void assertHandshake(String expected, int waitMode, HandshakeScript script) throws Exception {
        final StringSink log = new StringSink();
        final ScriptedNetworkFacade nf = new ScriptedNetworkFacade();
        final ScriptedEngine engine = new ScriptedEngine();
        script.setUp(engine, nf, log);
        final JavaTlsClientSocket socket = new JavaTlsClientSocket(nf, LOG, ClientTlsConfiguration.INSECURE_NO_VALIDATION, engine);
        socket.of(FAKE_FD);
        try {
            if (waitMode == WAIT_NONE) {
                socket.startTlsSession("localhost");
            } else {
                socket.startTlsSession("localhost", op -> {
                    log.put(op == IOOperation.READ ? "wait:READ " : "wait:WRITE ");
                    if (waitMode == WAIT_FATAL) {
                        throw new IllegalStateException("deadline");
                    }
                });
            }
            log.put("started buffered=").put(socket.hasBufferedInput());
        } catch (TlsSessionInitFailedException e) {
            log.put("error: ").put(e.getFlyweightMessage());
        } catch (IllegalStateException | AssertionError e) {
            log.put("throw: ").put(e.getMessage());
        }
        log.put(" tls=").put(socket.isTlsSessionStarted()).put(" sent=").put(nf.sent.length());
        TestUtils.assertEquals(expected, log);
        socket.close();
    }

    private static void assertRecv(int tlsBufferSize, int callerLen, int calls, String expected, String... chunks) throws Exception {
        System.setProperty(TLS_BUFFER_SIZE_PROPERTY, Integer.toString(tlsBufferSize));
        final ScriptedNetworkFacade nf = new ScriptedNetworkFacade();
        for (String chunk : chunks) {
            nf.recvChunks.add("EOF".equals(chunk) ? RECV_EOF : bytes(chunk));
        }
        final ScriptedEngine engine = new ScriptedEngine();
        engine.unwrapStep = (src, dst) -> {
            if (src.remaining() < 2) {
                return result(Status.BUFFER_UNDERFLOW, HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            }
            final int count = src.get(src.position()) & 0xff;
            final byte c = src.get(src.position() + 1);
            if (count == 0xff) {
                return result(Status.CLOSED, HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            }
            if (count == 0xfe) {
                throw new SSLException("corrupt record");
            }
            if (dst.remaining() < count) {
                return result(Status.BUFFER_OVERFLOW, HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            }
            src.position(src.position() + 2);
            for (int i = 0; i < count; i++) {
                dst.put(c);
            }
            return result(Status.OK, HandshakeStatus.NOT_HANDSHAKING, 2, count);
        };
        final JavaTlsClientSocket socket = new JavaTlsClientSocket(nf, LOG, ClientTlsConfiguration.INSECURE_NO_VALIDATION, engine);
        socket.of(FAKE_FD);
        final long mem = Unsafe.malloc(callerLen, MemoryTag.NATIVE_DEFAULT);
        try {
            socket.startTlsSession("localhost", op -> {
                throw new IllegalStateException("unexpected wait");
            });
            final StringSink actual = new StringSink();
            for (int call = 0; call < calls; call++) {
                if (call > 0) {
                    actual.put(' ');
                }
                final int n = socket.recv(mem, callerLen);
                if (n > 0) {
                    for (int i = 0; i < n; i++) {
                        actual.put((char) Unsafe.getByte(mem + i));
                    }
                } else {
                    actual.put(n);
                }
                if (socket.isMorePlaintextBuffered()) {
                    actual.put('+');
                }
            }
            TestUtils.assertEquals(String.join("|", chunks), expected, actual);
        } finally {
            socket.close();
            Unsafe.free(mem, callerLen, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static byte[] bytes(String s) {
        final byte[] b = new byte[s.length()];
        for (int i = 0; i < b.length; i++) {
            b[i] = (byte) s.charAt(i);
        }
        return b;
    }

    private static SSLEngineResult consume(ByteBuffer src, int n, Status status, HandshakeStatus handshakeStatus) {
        src.position(src.position() + n);
        return result(status, handshakeStatus, n, 0);
    }

    private static SSLEngineResult produce(ByteBuffer dst, String bytes, Status status, HandshakeStatus handshakeStatus) {
        for (int i = 0, n = bytes.length(); i < n; i++) {
            dst.put((byte) bytes.charAt(i));
        }
        return result(status, handshakeStatus, 0, bytes.length());
    }

    private static SSLEngineResult result(Status status, HandshakeStatus handshakeStatus, int consumed, int produced) {
        return new SSLEngineResult(status, handshakeStatus, consumed, produced);
    }

    @FunctionalInterface
    private interface EngineStep {
        SSLEngineResult apply(ByteBuffer src, ByteBuffer dst) throws SSLException;
    }

    @FunctionalInterface
    private interface HandshakeScript {
        void setUp(ScriptedEngine engine, ScriptedNetworkFacade nf, StringSink log);
    }

    private static final class ScriptedEngine extends SSLEngine {
        boolean isOutboundDone;
        HandshakeStatus status = HandshakeStatus.NOT_HANDSHAKING;
        Runnable task;
        EngineStep unwrapStep = (src, dst) -> {
            throw new IllegalStateException("unexpected unwrap");
        };
        // close() wraps a close_notify after closeOutbound(); any other unscripted wrap is a test bug
        EngineStep wrapStep = (src, dst) -> {
            if (isOutboundDone) {
                return result(Status.CLOSED, HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            }
            throw new IllegalStateException("unexpected wrap");
        };

        @Override
        public void beginHandshake() {
        }

        @Override
        public void closeInbound() {
        }

        @Override
        public void closeOutbound() {
            isOutboundDone = true;
        }

        @Override
        public Runnable getDelegatedTask() {
            final Runnable t = task;
            task = null;
            return t;
        }

        @Override
        public boolean getEnableSessionCreation() {
            return true;
        }

        @Override
        public String[] getEnabledCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getEnabledProtocols() {
            return new String[0];
        }

        @Override
        public HandshakeStatus getHandshakeStatus() {
            return status;
        }

        @Override
        public boolean getNeedClientAuth() {
            return false;
        }

        @Override
        public SSLSession getSession() {
            return null;
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getSupportedProtocols() {
            return new String[0];
        }

        @Override
        public boolean getUseClientMode() {
            return true;
        }

        @Override
        public boolean getWantClientAuth() {
            return false;
        }

        @Override
        public boolean isInboundDone() {
            return false;
        }

        @Override
        public boolean isOutboundDone() {
            return isOutboundDone;
        }

        @Override
        public void setEnableSessionCreation(boolean flag) {
        }

        @Override
        public void setEnabledCipherSuites(String[] suites) {
        }

        @Override
        public void setEnabledProtocols(String[] protocols) {
        }

        @Override
        public void setNeedClientAuth(boolean need) {
        }

        @Override
        public void setUseClientMode(boolean mode) {
        }

        @Override
        public void setWantClientAuth(boolean want) {
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) throws SSLException {
            return unwrapStep.apply(src, dsts[offset]);
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) throws SSLException {
            return wrapStep.apply(srcs[offset], dst);
        }
    }

    private static final class ScriptedNetworkFacade extends NetworkFacadeImpl {
        final ArrayDeque<byte[]> recvChunks = new ArrayDeque<>();
        // per-call cap on accepted bytes; -1 is a socket error, an empty queue accepts everything
        final ArrayDeque<Integer> sendLimits = new ArrayDeque<>();
        final StringSink sent = new StringSink();
        int recvChunkOffset;
        int sendCalls;

        @Override
        public int close(long fd) {
            return 0;
        }

        @Override
        public void close(long fd, Log logger) {
        }

        @Override
        public int recvRaw(long fd, long buffer, int bufferLen) {
            final byte[] chunk = recvChunks.peek();
            if (chunk == null) {
                return 0;
            }
            if (chunk == RECV_EOF) {
                return -1;
            }
            if (chunk == RECV_WOULD_BLOCK) {
                recvChunks.poll();
                return 0;
            }
            final int n = Math.min(bufferLen, chunk.length - recvChunkOffset);
            for (int i = 0; i < n; i++) {
                Unsafe.putByte(buffer + i, chunk[recvChunkOffset + i]);
            }
            recvChunkOffset += n;
            if (recvChunkOffset == chunk.length) {
                recvChunks.poll();
                recvChunkOffset = 0;
            }
            return n;
        }

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            sendCalls++;
            final Integer limit = sendLimits.poll();
            final int n = limit == null ? bufferLen : Math.min(limit, bufferLen);
            for (int i = 0; i < n; i++) {
                sent.put((char) Unsafe.getByte(buffer + i));
            }
            return n;
        }
    }
}
