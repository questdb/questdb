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

package io.questdb.test.cutlass.http;

import io.questdb.cairo.SecurityContext;
import io.questdb.cutlass.http.DefaultHttpContextConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpContextConfiguration;
import io.questdb.cutlass.http.HttpPostPutProcessor;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpRequestProcessor;
import io.questdb.cutlass.http.HttpRequestProcessorSelector;
import io.questdb.cutlass.http.HttpServerConfiguration;
import io.questdb.cutlass.http.RescheduleContext;
import io.questdb.cutlass.http.ex.RetryOperationException;
import io.questdb.log.Log;
import io.questdb.network.IODispatcher;
import io.questdb.network.IOOperation;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.PeerIsSlowToWriteException;
import io.questdb.network.PlainSocket;
import io.questdb.network.ServerDisconnectException;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Tests the time an HTTP connection gets per dispatcher turn ({@code http.recv.time.slice}): once
 * a turn has received for that long, the worker re-registers the connection for read and serves
 * other connections. Each test drives the connection one turn at a time over a socket whose peer
 * sends a scripted byte stream. The turn's clock advances by {@link #RECV_MILLIS} with each
 * receive, the time it takes to receive and process what arrived, so a turn's receives are
 * countable, and each test asserts how many bytes each turn took from the socket.
 */
public class HttpRecvTimeSliceTest extends AbstractCairoTest {
    // the time each receive takes on the turn's clock
    private static final long RECV_MILLIS = 3;
    // the most bytes one receive returns
    private static final int RECV_SIZE = 1_000;
    private static final RescheduleContext NO_RETRY = _ -> {
        throw new AssertionError("unexpected retry");
    };

    @Test
    public void testChunkedBodyYieldsOnceTimeSliceIsUsedUp() throws Exception {
        final byte[] body = body(9_800);
        assertTurns(chunkedRequest(body, 700), body, 3 * RECV_MILLIS, 3);
    }

    @Test
    public void testChunkedPeerDisconnectAfterTimeSliceDisconnects() throws Exception {
        final byte[] request = chunkedRequest(body(5_000), 700);
        assertPeerDisconnectDetected(request, request.length / 2);
    }

    @Test
    public void testChunkedRequestsOnOneConnectionShareTheTimeSlice() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] request = chunkedRequest(body(400), 100);
            Assert.assertTrue("test setup: one request must fit in one receive", request.length <= RECV_SIZE);
            final byte[] twoRequests = concat(request, request);

            // the first request uses up the time slice, so the turn ends before the second request
            try (Connection connection = new Connection(twoRequests, RECV_MILLIS)) {
                connection.nf.recvSize = request.length;
                connection.runTurn();
                Assert.assertEquals(request.length, connection.nf.delivered);
                Assert.assertEquals(1, connection.processor.completedRequests);
                connection.runTurn();
                Assert.assertEquals(twoRequests.length, connection.nf.delivered);
                Assert.assertEquals(2, connection.processor.completedRequests);
            }

            // with time left after the first request, the turn serves the second one too
            try (Connection connection = new Connection(twoRequests, RECV_MILLIS + 1)) {
                connection.nf.recvSize = request.length;
                connection.runTurn();
                Assert.assertEquals(twoRequests.length, connection.nf.delivered);
                Assert.assertEquals(2, connection.processor.completedRequests);
            }
        });
    }

    @Test
    public void testClockStepBackEndsTheTurn() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] request = contentLengthRequest(body(10_000));
            try (Connection connection = new Connection(request, 3 * RECV_MILLIS)) {
                // The wall clock steps back a second during the first receive. The turn ends after
                // that receive, rather than receiving until the clock catches up.
                connection.nf.clockStepNanos = -1_000_000_000L;
                connection.runTurn();
                Assert.assertEquals(RECV_SIZE, connection.nf.delivered);

                // the next turn measures from the clock as it reads now, and gets its whole slice
                connection.runTurn();
                Assert.assertEquals(4 * RECV_SIZE, connection.nf.delivered);
            }
        });
    }

    @Test
    public void testContentLengthBodyYieldsOnceTimeSliceIsUsedUp() throws Exception {
        final byte[] body = body(10_000);
        assertTurns(contentLengthRequest(body), body, 3 * RECV_MILLIS, 3);
    }

    @Test
    public void testContentLengthPeerDisconnectAfterTimeSliceDisconnects() throws Exception {
        final byte[] request = contentLengthRequest(body(5_000));
        assertPeerDisconnectDetected(request, request.length / 2);
    }

    @Test
    public void testForcedFragmentationYieldsWithTimeLeft() throws Exception {
        // A receive that fills the forced fragment ends the turn, though the turn never runs out
        // of time, so each turn receives one fragment.
        final int fragmentSize = RECV_SIZE / 2;
        final byte[] body = body(5_000);
        assertTurns(contentLengthRequest(body), body, Long.MAX_VALUE, fragmentSize, fragmentSize);
        assertTurns(chunkedRequest(body, 700), body, Long.MAX_VALUE, fragmentSize, fragmentSize);
    }

    @Test
    public void testNextConnectionReadsReloadedTimeSlice() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] request = contentLengthRequest(body(10_000));
            final long[] timeSliceMillis = {3 * RECV_MILLIS};
            try (Connection connection = new Connection(request, timeSliceMillis, Integer.MAX_VALUE)) {
                connection.runTurn();
                Assert.assertEquals(3 * RECV_SIZE, connection.nf.delivered);

                // The configuration reloads, and the pooled context serves its next connection with
                // the new time slice.
                timeSliceMillis[0] = RECV_MILLIS;
                connection.context.clear();
                connection.nf.connect(request);
                connection.context.of(1);
                connection.context.init();
                connection.runTurn();
                Assert.assertEquals(RECV_SIZE, connection.nf.delivered);
            }
        });
    }

    @Test
    public void testRerunStartsAFreshTimeSlice() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] request = chunkedRequest(body(400), 100);
            final byte[] twoRequests = concat(request, request);
            final int[] retries = {0};
            final RescheduleContext rescheduleContext = _ -> retries[0]++;

            // The time slice fits exactly one request. The first one uses it up, then asks for a retry
            // when it completes. The rerun is a turn of its own, so it serves the second request as well.
            try (Connection connection = new Connection(twoRequests, RECV_MILLIS)) {
                connection.nf.available = request.length;
                connection.processor.retriesToRequest = 1;
                Assert.assertFalse(connection.context.handleClientOperation(IOOperation.READ, connection.selector, rescheduleContext));
                Assert.assertEquals(1, retries[0]);
                Assert.assertEquals(0, connection.processor.completedRequests);

                connection.nf.available = twoRequests.length;
                try {
                    connection.context.tryRerun(connection.selector, rescheduleContext);
                    Assert.fail("the rerun must end by registering for read");
                } catch (PeerIsSlowToWriteException expected) {
                    // the second request used up the rerun's time slice
                }
                Assert.assertEquals(twoRequests.length, connection.nf.delivered);
                // the retried request and the second one
                Assert.assertEquals(2, connection.processor.completedRequests);
            }
        });
    }

    @Test
    public void testSocketDrainedBeforeTimeSliceIsUsedUp() throws Exception {
        assertMemoryLeak(() -> {
            final byte[] body = body(5_000);
            for (byte[] request : new byte[][]{contentLengthRequest(body), chunkedRequest(body, 700)}) {
                // The peer pauses after half of the request. The turn receives all of it and ends
                // at the receive that would block, with time left, then the next turn receives the
                // rest once the peer sends it.
                try (Connection connection = new Connection(request, Long.MAX_VALUE)) {
                    final int half = request.length / 2;
                    connection.nf.available = half;
                    connection.runTurn();
                    Assert.assertEquals(half, connection.nf.delivered);
                    Assert.assertEquals(0, connection.processor.completedRequests);

                    connection.nf.available = request.length;
                    connection.runTurn();
                    Assert.assertEquals(request.length, connection.nf.delivered);
                    Assert.assertEquals(1, connection.processor.completedRequests);
                    Assert.assertArrayEquals(body, connection.processor.body.toByteArray());
                }
            }
        });
    }

    @Test
    public void testTimeSliceLimits() throws Exception {
        final byte[] body = body(10_000);
        final byte[] request = contentLengthRequest(body);
        final long[] timeSlices = {
                Long.MIN_VALUE, -1, 0, 1,
                RECV_MILLIS - 1, RECV_MILLIS, RECV_MILLIS + 1,
                3 * RECV_MILLIS - 1, 3 * RECV_MILLIS, 3 * RECV_MILLIS + 1,
                Long.MAX_VALUE
        };
        for (long timeSlice : timeSlices) {
            // A turn receives until its time is used up, so it ends with the receive that reaches
            // the slice, and it always receives at least once.
            final long recvsPerTurn = timeSlice <= 0 ? 1 : Math.ceilDiv(timeSlice, RECV_MILLIS);
            assertTurns(request, body, timeSlice, recvsPerTurn);
        }
    }

    private static void assertPeerDisconnectDetected(byte[] request, int sentBeforeClose) throws Exception {
        assertMemoryLeak(() -> {
            // With a slice of zero, each turn receives once and yields, so every turn starts with
            // its time already used up. A peer that closes must still disconnect, rather than
            // register the connection for read again.
            try (Connection connection = new Connection(request, 0)) {
                connection.nf.available = sentBeforeClose;
                connection.nf.isPeerClosed = true;
                final int turnsBeforeClose = (sentBeforeClose + RECV_SIZE - 1) / RECV_SIZE;
                for (int i = 0; i < turnsBeforeClose; i++) {
                    connection.runTurn();
                }
                Assert.assertEquals(sentBeforeClose, connection.nf.delivered);
                try {
                    connection.context.handleClientOperation(IOOperation.READ, connection.selector, NO_RETRY);
                    Assert.fail("the peer's close must disconnect");
                } catch (ServerDisconnectException expected) {
                    Assert.assertEquals(IODispatcher.DISCONNECT_REASON_KICKED_OUT_AT_RECV, connection.context.getDisconnectReason());
                }
                Assert.assertEquals(0, connection.processor.completedRequests);
            }
        });
    }

    private static void assertTurns(byte[] request, byte[] body, long timeSliceMillis, long recvsPerTurn) throws Exception {
        // a turn takes at most every receive the request needs
        final long recvs = Math.min(recvsPerTurn, (request.length + RECV_SIZE - 1) / RECV_SIZE);
        assertTurns(request, body, timeSliceMillis, Integer.MAX_VALUE, recvs * RECV_SIZE);
    }

    private static void assertTurns(
            byte[] request,
            byte[] body,
            long timeSliceMillis,
            int forceRecvFragmentationChunkSize,
            long bytesPerTurn
    ) throws Exception {
        assertMemoryLeak(() -> {
            try (Connection connection = new Connection(request, new long[]{timeSliceMillis}, forceRecvFragmentationChunkSize)) {
                final long turns = (request.length + bytesPerTurn - 1) / bytesPerTurn;
                for (long turn = 1; turn <= turns; turn++) {
                    connection.runTurn();
                    Assert.assertEquals(
                            "bytes received after turn " + turn + " [timeSliceMillis=" + timeSliceMillis + ']',
                            Math.min(request.length, turn * bytesPerTurn),
                            connection.nf.delivered
                    );
                    Assert.assertEquals(
                            "completed requests after turn " + turn + " [timeSliceMillis=" + timeSliceMillis + ']',
                            turn == turns ? 1 : 0,
                            connection.processor.completedRequests
                    );
                }
                Assert.assertArrayEquals(body, connection.processor.body.toByteArray());
            }
        });
    }

    private static byte[] body(int length) {
        final byte[] body = new byte[length];
        for (int i = 0; i < length; i++) {
            body[i] = (byte) ('a' + i % 26);
        }
        return body;
    }

    private static byte[] chunkedRequest(byte[] body, int chunkSize) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("""
                POST /upload HTTP/1.1\r
                Host: localhost:9000\r
                Transfer-Encoding: chunked\r
                \r
                """).getBytes(StandardCharsets.US_ASCII));
        for (int lo = 0; lo < body.length; lo += chunkSize) {
            final int len = Math.min(chunkSize, body.length - lo);
            out.writeBytes((Integer.toHexString(len) + "\r\n").getBytes(StandardCharsets.US_ASCII));
            out.write(body, lo, len);
            out.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
        }
        out.writeBytes("0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        return out.toByteArray();
    }

    private static byte[] concat(byte[] a, byte[] b) {
        final byte[] result = new byte[a.length + b.length];
        System.arraycopy(a, 0, result, 0, a.length);
        System.arraycopy(b, 0, result, a.length, b.length);
        return result;
    }

    private static byte[] contentLengthRequest(byte[] body) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("POST /upload HTTP/1.1\r\n" +
                "Host: localhost:9000\r\n" +
                "Content-Length: " + body.length + "\r\n" +
                "\r\n").getBytes(StandardCharsets.US_ASCII));
        out.writeBytes(body);
        return out.toByteArray();
    }

    // A connection whose peer sends a scripted byte stream, served by a processor that records the
    // request bodies it receives.
    private static class Connection implements AutoCloseable {
        final HttpConnectionContext context;
        final ScriptedNetworkFacade nf;
        final RecordingProcessor processor = new RecordingProcessor();
        final HttpRequestProcessorSelector selector = new HttpRequestProcessorSelector() {
            @Override
            public void close() {
            }

            @Override
            public HttpRequestProcessor resolveProcessorById(int handlerId, HttpRequestHeader header) {
                return processor;
            }

            @Override
            public HttpRequestProcessor select(HttpRequestHeader requestHeader) {
                return processor;
            }
        };

        Connection(byte[] stream, long timeSliceMillis) throws TlsSessionInitFailedException {
            this(stream, new long[]{timeSliceMillis}, Integer.MAX_VALUE);
        }

        // reads the time slice from timeSliceMillis[0] each time the configuration is asked for it
        Connection(
                byte[] stream,
                long[] timeSliceMillis,
                int forceRecvFragmentationChunkSize
        ) throws TlsSessionInitFailedException {
            nf = new ScriptedNetworkFacade(stream);
            final NanosecondClock clock = () -> nf.nowNanos;
            final HttpContextConfiguration contextConfig = new DefaultHttpContextConfiguration() {
                @Override
                public int getForceRecvFragmentationChunkSize() {
                    return forceRecvFragmentationChunkSize;
                }

                @Override
                public NanosecondClock getNanosecondClock() {
                    return clock;
                }
            };
            final HttpServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration, contextConfig) {
                @Override
                public long getRecvTimeSliceMillis() {
                    return timeSliceMillis[0];
                }
            };
            context = new HttpConnectionContext(httpConfig, (_, log) -> new PlainSocket(nf, log));
            context.of(1);
            context.init();
        }

        @Override
        public void close() {
            context.close();
        }

        // Runs one dispatcher turn, which must end with the connection registered for read.
        void runTurn() throws Exception {
            try {
                context.handleClientOperation(IOOperation.READ, selector, NO_RETRY);
                Assert.fail("the turn must end by registering for read");
            } catch (PeerIsSlowToWriteException expected) {
                // the connection waits for the peer to send more
            }
        }
    }

    private static class RecordingProcessor implements HttpPostPutProcessor {
        final ByteArrayOutputStream body = new ByteArrayOutputStream();
        int completedRequests;
        int retriesToRequest;

        @Override
        public byte getRequiredAuthType() {
            return SecurityContext.AUTH_TYPE_NONE;
        }

        @Override
        public void onChunk(long lo, long hi) {
            for (long p = lo; p < hi; p++) {
                body.write(Unsafe.getByte(p));
            }
        }

        @Override
        public void onRequestComplete(HttpConnectionContext context) {
            if (retriesToRequest > 0) {
                retriesToRequest--;
                throw RetryOperationException.INSTANCE;
            }
            completedRequests++;
        }

        @Override
        public void onRequestRetry(HttpConnectionContext context) {
            completedRequests++;
        }
    }

    // A peer that has sent the first `available` bytes of a stream. Each receive returns at most
    // `recvSize` of the bytes not yet received and advances the clock by RECV_MILLIS; once they are
    // all received, recv reports that the socket would block, or, after the peer closed, that the
    // connection ended.
    private static class ScriptedNetworkFacade extends NetworkFacadeImpl {
        int available;
        // a one-off step of the clock, which the next receive that returns data takes
        long clockStepNanos;
        int delivered;
        boolean isPeerClosed;
        long nowNanos;
        int recvSize = RECV_SIZE;
        private byte[] stream;

        ScriptedNetworkFacade(byte[] stream) {
            connect(stream);
        }

        @Override
        public void close(long fd, Log log) {
        }

        @Override
        public int recvRaw(long fd, long buffer, int bufferLen) {
            if (delivered == available) {
                return isPeerClosed ? -1 : 0;
            }
            final int n = Math.min(bufferLen, Math.min(recvSize, available - delivered));
            for (int i = 0; i < n; i++) {
                Unsafe.putByte(buffer + i, stream[delivered++]);
            }
            nowNanos += RECV_MILLIS * 1_000_000 + clockStepNanos;
            clockStepNanos = 0;
            return n;
        }

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            return bufferLen;
        }

        // a new peer that sends the whole stream
        void connect(byte[] stream) {
            this.stream = stream;
            available = stream.length;
            delivered = 0;
            isPeerClosed = false;
        }
    }
}
