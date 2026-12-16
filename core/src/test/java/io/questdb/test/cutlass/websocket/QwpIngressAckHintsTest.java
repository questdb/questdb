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

package io.questdb.test.cutlass.websocket;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpIngressUpgradeProcessor;
import io.questdb.cutlass.qwp.server.egress.QwpEgressExtension;
import io.questdb.cutlass.qwp.server.egress.QwpEgressProcessorState;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

import static io.questdb.test.cutlass.websocket.QwpIngressWireHarness.*;

/**
 * Cumulative acks on a connection that opted into producer-credit hints via
 * {@code X-QWP-Request-Hints: credits}. Such a connection gets
 * {@link QwpConstants#STATUS_OK_WITH_HINTS} acks that end with a 4-byte
 * trailer: the fewest credits the engine's QWP egress extension grants any
 * table the ack covers. Other connections keep plain {@link QwpConstants#STATUS_OK}
 * acks.
 */
public class QwpIngressAckHintsTest extends AbstractCairoTest {
    // Payload bytes of an OK ack before its tables: status (1), sequence (8), table count (2).
    private static final int OK_ACK_FIXED_SIZE = 11;
    // Bytes a table takes in an ack besides its name: name length (2) and seqTxn (8).
    private static final int TABLE_ENTRY_OVERHEAD = 10;

    @Test
    public void testHintsDisabledSendsPlainOkAck() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final byte[] ack = receiveAndGetAck(false, oneRowMessage("tab", 1, 1_000_000L));
            Assert.assertEquals(QwpConstants.STATUS_OK, ack[0]);
            Assert.assertEquals(0, readLeLong(ack, 1));
            Assert.assertEquals(OK_ACK_FIXED_SIZE + TABLE_ENTRY_OVERHEAD + "tab".length(), ack.length);
        });
    }

    @Test
    public void testHintsEnabledReportsFewestCreditsAcrossAckedTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab_a (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE tab_b (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final QwpEgressExtension previous = engine.getQwpEgressExtension();
            engine.setQwpEgressExtension(new CreditsExtension());
            try {
                final byte[] ack = receiveAndGetAck(
                        true,
                        oneRowMessage("tab_a", 1, 1_000_000L),
                        oneRowMessage("tab_b", 2, 1_000_000L)
                );
                Assert.assertEquals(QwpConstants.STATUS_OK_WITH_HINTS, ack[0]);
                Assert.assertEquals(1, readLeLong(ack, 1));
                final int creditsOffset = OK_ACK_FIXED_SIZE + 2 * TABLE_ENTRY_OVERHEAD + "tab_a".length() + "tab_b".length();
                Assert.assertEquals(creditsOffset + QwpConstants.CREDITS_TRAILER_SIZE, ack.length);
                Assert.assertEquals("the tightest table paces the producer", 42, readLeInt(ack, creditsOffset));
            } finally {
                engine.setQwpEgressExtension(previous);
            }
        });
    }

    @Test
    public void testHintsEnabledWithDefaultExtensionReportsUnboundedCredits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final byte[] ack = receiveAndGetAck(true, oneRowMessage("tab", 1, 1_000_000L));
            Assert.assertEquals(QwpConstants.STATUS_OK_WITH_HINTS, ack[0]);
            Assert.assertEquals(0, readLeLong(ack, 1));
            final int creditsOffset = OK_ACK_FIXED_SIZE + TABLE_ENTRY_OVERHEAD + "tab".length();
            Assert.assertEquals(creditsOffset + QwpConstants.CREDITS_TRAILER_SIZE, ack.length);
            Assert.assertEquals(Integer.MAX_VALUE, readLeInt(ack, creditsOffset));
        });
    }

    private static int readLeInt(byte[] buf, int offset) {
        return (buf[offset] & 0xFF)
                | (buf[offset + 1] & 0xFF) << 8
                | (buf[offset + 2] & 0xFF) << 16
                | (buf[offset + 3] & 0xFF) << 24;
    }

    // Delivers the messages in one receive pass and returns the payload of the one ack it sends.
    private static byte[] receiveAndGetAck(boolean isHintsEnabled, byte[]... messages) throws Exception {
        final byte[][] frames = new byte[messages.length][];
        for (int i = 0; i < messages.length; i++) {
            frames[i] = createMaskedFrame(WebSocketOpcode.BINARY, messages[i]);
        }
        final byte[] wire = concat(frames);
        final HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        final QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        final PhasedNetworkFacade nf = new PhasedNetworkFacade(wire);
        final long recvBuf = Unsafe.malloc(RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        final long sendBuf = Unsafe.malloc(SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try {
            final RecordingRawSocket rawSocket = new RecordingRawSocket(sendBuf, SEND_BUFFER_SIZE);
            try (TestableContext context = new TestableContext(httpConfig, nf, rawSocket, recvBuf, RECV_BUFFER_SIZE)) {
                final QwpIngressProcessorState state = new QwpIngressProcessorState(
                        RECV_BUFFER_SIZE,
                        httpConfig.getSendBufferSize(),
                        engine,
                        httpConfig.getLineHttpProcessorConfiguration()
                );
                state.of(-1, AllowAllSecurityContext.INSTANCE);
                // as negotiated via X-QWP-Request-Hints: credits
                state.setHintsEnabled(isHintsEnabled);
                getLV().set(context, state);

                drive(processor, context, nf, wire.length);

                Assert.assertEquals("one cumulative ack for the pass", 1, rawSocket.sentFrames.size());
                final byte[] frame = rawSocket.sentFrames.getQuick(0);
                Assert.assertTrue("a small unmasked binary frame", isBinaryFrame(frame));
                Assert.assertEquals("the frame header names the payload length", frame.length - 2, frame[1] & 0x7F);
                return Arrays.copyOfRange(frame, 2, frame.length);
            }
        } finally {
            Unsafe.free(sendBuf, SEND_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(recvBuf, RECV_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static class CreditsExtension implements QwpEgressExtension {

        @Override
        public int computeIngestCredits(TableToken table) {
            return "tab_a".equals(table.getTableName()) ? 42 : 1_000;
        }

        @Override
        public boolean handleMessage(
                HttpConnectionContext context,
                QwpEgressProcessorState state,
                byte msgKind,
                long payload,
                int length
        ) {
            return false;
        }

        @Override
        public void onCacheReset(HttpConnectionContext context, QwpEgressProcessorState state, byte mask) {
        }

        @Override
        public void onConnectionClosed(HttpConnectionContext context) {
        }

        @Override
        public void resumeSend(HttpConnectionContext context, QwpEgressProcessorState state) {
        }
    }
}
