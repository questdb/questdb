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

package io.questdb.cutlass.qwp.server.egress;

import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.websocket.WebSocketFrameParser;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.mp.continuation.Fiber;
import io.questdb.network.Socket;
import io.questdb.std.Unsafe;

/**
 * Hears the client of a QWP query connection ask for its running query to stop. The connection serves
 * the query until the query yields, and the IO dispatcher does not read it meanwhile, so the query's
 * circuit breaker consults this probe with its connection probe.
 * <p>
 * Only the thread, or the fiber, that serves the connection reads it, see {@link #enter()}. Other threads
 * reach the probe too: a query worker that waits in {@code wait_wal_table()} consults the connection's own
 * breaker, and may do so while the serving thread reads the connection, or once the connection has closed
 * and freed its recv buffer. For them the probe leaves the connection alone and reports no request. They
 * stop through the breaker's cancelled flag once the serving thread has heard the {@code CANCEL}.
 * <p>
 * The probe reads what the client has sent into the connection's recv buffer, after the bytes the frame
 * loop has yet to process, and looks there for a {@code CANCEL} of the running query. It neither unmasks
 * nor consumes a frame: the frame loop of {@link QwpEgressUpgradeProcessor} processes every frame the
 * probe has read, in order, once the query has ended or yielded. Reading through the connection's
 * {@link Socket}, rather than peeking at its fd, keeps the probe working over TLS.
 * <p>
 * A client that closes the connection is the connection probe's to report, as a dropped connection: the
 * end of the stream that follows its {@code CLOSE} reaches the socket whatever this probe has read.
 */
public final class QwpEgressCancelProbe implements NetworkSqlExecutionCircuitBreaker.CancelRequestProbe {
    // A CANCEL body: msg_kind, then the request_id of the query to cancel.
    private static final int CANCEL_BODY_SIZE = 9;
    private final WebSocketFrameParser frameParser = new WebSocketFrameParser();
    private HttpConnectionContext context;
    private boolean isCancelFound;
    private int recvChunkSize;
    // What currentServer() returned to enter(), null while no thread serves the connection. Other threads
    // read it without synchronization, but none finds itself here: each sees its own last write, or a later one.
    private Object server;
    private QwpEgressProcessorState state;

    /**
     * Makes the calling thread, or the fiber it runs, the one that serves the connection, until {@link #exit()}.
     */
    public void enter() {
        server = currentServer();
    }

    public void exit() {
        server = null;
    }

    /**
     * Returns whether the probe has found the client's CANCEL of the current query. The CANCEL cancels the
     * query the way {@code CANCEL QUERY} does, so only this tells the two apart.
     */
    public boolean isCancelFound() {
        return isCancelFound;
    }

    @Override
    public boolean isCancelRequested() {
        if (server != currentServer()) {
            return false;
        }
        // The request of the running query: the breaker consults the probe only while a query runs.
        final long requestId = state.getDecoder().requestId;
        final long buffer = context.getRecvBuffer();
        int len = state.getRecvBufferLen();
        final int room = context.getRecvBufferSize() - len;
        if (room > 0) {
            // One read per consult, of at most a chunk, as the frame loop reads.
            final int read = context.getSocket().recv(buffer + len, Math.min(recvChunkSize, room));
            if (read > 0) {
                len += read;
                state.setRecvBufferLen(len);
            }
            // Otherwise nothing has arrived, or the connection has dropped, which the connection probe reports.
        }
        final long end = buffer + len;
        for (long pos = buffer + state.getRecvBufferPos(); pos < end; ) {
            frameParser.reset();
            final int frameSize = frameParser.parse(pos, end);
            if (frameParser.getState() != WebSocketFrameParser.STATE_COMPLETE) {
                // The rest of the frame is still on its way, or the frame loop rejects the frame later.
                return false;
            }
            if (frameParser.getOpcode() == WebSocketOpcode.BINARY
                    && frameParser.getPayloadLength() >= CANCEL_BODY_SIZE) {
                final long payload = pos + frameParser.getHeaderSize();
                if (unmaskedByte(payload, 0) == QwpEgressMsgKind.CANCEL && unmaskedLong(payload, 1) == requestId) {
                    isCancelFound = true;
                    return true;
                }
            }
            pos += frameSize;
        }
        return false;
    }

    /**
     * Points the probe at the connection whose query is about to run.
     *
     * @param recvChunkSize the most bytes to read in one call, as the frame loop reads them
     */
    public void of(HttpConnectionContext context, QwpEgressProcessorState state, int recvChunkSize) {
        this.context = context;
        this.state = state;
        this.recvChunkSize = recvChunkSize;
        this.isCancelFound = false;
    }

    // The fiber can move between threads while it serves the connection, so it goes before the thread.
    private static Object currentServer() {
        final Fiber fiber = Fiber.current();
        return fiber != null ? fiber : Thread.currentThread();
    }

    // The payload byte at offset, unmasked as WebSocketFrameParser.unmaskPayload() would: the most
    // significant byte of the mask key masks the payload's first byte. An unmasked frame has the key 0.
    private byte unmaskedByte(long payload, int offset) {
        return (byte) (Unsafe.getByte(payload + offset) ^ (frameParser.getMaskKey() >>> ((3 - (offset & 3)) << 3)));
    }

    // The little-endian long at offset, which is how QwpEgressRequestDecoder reads a request_id.
    private long unmaskedLong(long payload, int offset) {
        long value = 0;
        for (int i = Long.BYTES - 1; i >= 0; i--) {
            value = (value << 8) | (unmaskedByte(payload, offset + i) & 0xFF);
        }
        return value;
    }
}
