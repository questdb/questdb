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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.DefaultDurableAckRegistry;
import io.questdb.cairo.wal.DurabilityTier;
import io.questdb.cairo.wal.DurableAckRegistry;
import io.questdb.cairo.wal.LocalDurableAckRegistry;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpRawSocket;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.codec.QwpServerInfoProvider;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpIngressUpgradeProcessor;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;

public class QwpIngressUpgradeProcessorOnHeadersReadyTest extends AbstractCairoTest {
    private static final int HANDSHAKE_BUFFER_SIZE = 1024;
    private static final int TINY_BUFFER_SIZE = 64;

    @Test
    public void testBrowserHandshakeAppendsIngressServerInfo() throws Exception {
        assertMemoryLeak(() -> assertBrowserHandshakeServerInfo("v1", true));
    }

    @Test
    public void testBrowserHandshakeFailsHardWhenServerInfoDoesNotFitBuffer() throws Exception {
        // The browser frame is appended to the raw send buffer AFTER the 101,
        // so a buffer that fits the 101 alone must fail the handshake rather
        // than write the frame past the end of it. Sized one byte short of the
        // eight the frame needs, measured off a real 101 so the boundary stays
        // correct as the response grows.
        assertMemoryLeak(() -> {
            int handshakeSize = measureHandshakeResponseSize();
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            int bufferSize = handshakeSize + 7;
            long bufferAddr = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, bufferSize))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                header.setHeader("Sec-WebSocket-Version", "13");
                header.setUrlParam("qwp_browser_handshake", "v1");

                assertBufferTooSmallFailure(processor, context, "101 handshake response");

                Assert.assertEquals(0, context.getMockRawSocket().sentSize);
                Assert.assertFalse(context.isSwitchProtocolCalled());
                Assert.assertNull(lv.get(context));
            } finally {
                Unsafe.free(bufferAddr, bufferSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testBrowserHandshakeOmitsIngressServerInfoWhenParamAbsent() throws Exception {
        // Guards the `browserHandshake != null` term: appending the frame to
        // every 101 would put six unsolicited bytes in front of a native
        // client's first frame, and unreserved, since requiredHandshakeSize
        // only accounts for them under the same flag.
        assertMemoryLeak(() -> assertBrowserHandshakeServerInfo(null, false));
    }

    @Test
    public void testBrowserHandshakeOmitsIngressServerInfoWhenParamEmpty() throws Exception {
        assertMemoryLeak(() -> assertBrowserHandshakeServerInfo("", false));
    }

    @Test
    public void testBrowserHandshakeOmitsIngressServerInfoWhenParamVersionUnknown() throws Exception {
        // Guards the equalsAscii("v1", ...) term. A future browser handshake
        // revision must not be answered with a v1 frame.
        assertMemoryLeak(() -> assertBrowserHandshakeServerInfo("v2", false));
    }

    @Test
    public void testBrowserSubprotocolAlonePullsIngressServerInfo() throws Exception {
        // The subprotocol offer is a browser carrier in its own right, and the
        // capability byte is the only place a browser can read the durable-ACK
        // verdict. A client that wants durable ACK must not also have to pass
        // qwp_browser_handshake=v1 to find out whether it got it.
        assertMemoryLeak(() -> assertBrowserHandshakeServerInfo(
                null,
                "questdb.qwp.durable-ack.v1",
                true,
                false));
    }

    @Test
    public void testBrowserSubprotocolRequestsReplicatedTier() throws Exception {
        // The subprotocol token carries no tier parameter, so it requests what
        // the legacy "true" header requests: REPLICATED, confirmed with the
        // historical "enabled" token. A server that cannot serve REPLICATED
        // denies the request outright rather than downgrading the browser to a
        // local-only guarantee it never asked for -- while still echoing the
        // subprotocol, which is what keeps the connection alive to carry the
        // SERVER_INFO verdict.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        assertMemoryLeak(() -> {
            String echo = "\r\nSec-WebSocket-Protocol: questdb.qwp.durable-ack.v1\r\n";
            DurableAckRegistry previous = engine.getDurableAckRegistry();
            try {
                engine.setDurableAckRegistry(new FakeEnabledDurableAckRegistry());
                HandshakeResult replicatedAvailable = doHandshake(null, "questdb.qwp.durable-ack.v1");
                Assert.assertEquals(
                        DurabilityTier.REPLICATED | DurabilityTier.LEGACY_TRUE,
                        replicatedAvailable.durableAckTier());
                Assert.assertTrue(
                        "a granted subprotocol request must echo the historical enabled token, got: "
                                + replicatedAvailable.response(),
                        replicatedAvailable.response().contains("\r\nX-QWP-Durable-Ack: enabled\r\n"));
                Assert.assertTrue(
                        "the 101 must name the offered subprotocol, got: " + replicatedAvailable.response(),
                        replicatedAvailable.response().contains(echo));

                // Registry enabled, but it offers LOCAL only: the browser asked
                // for REPLICATED, so all-or-nothing denies it.
                engine.setDurableAckRegistry(new LocalDurableAckRegistry(engine));
                HandshakeResult replicatedUnavailable = doHandshake(null, "questdb.qwp.durable-ack.v1");
                Assert.assertEquals(DurabilityTier.NONE, replicatedUnavailable.durableAckTier());
                Assert.assertFalse(
                        "a denied subprotocol request must carry no X-QWP-Durable-Ack header, got: "
                                + replicatedUnavailable.response(),
                        replicatedUnavailable.response().contains("X-QWP-Durable-Ack"));
                Assert.assertTrue(
                        "the echo must survive a denied request, got: " + replicatedUnavailable.response(),
                        replicatedUnavailable.response().contains(echo));
            } finally {
                engine.setDurableAckRegistry(previous);
            }
        });
    }

    @Test
    public void testBrowserSubprotocolServerInfoReportsDurableAckOn() throws Exception {
        // The only assertion that pins the capability bit SET through
        // onHeadersReady. Without it, hard-coding the durableAckEnabled
        // argument of writeBrowserServerInfoFrame to false leaves every other
        // browser test green while every browser is told durable ACK is
        // unavailable and silently never enters durable mode -- the frame is
        // the browser's only carrier for that verdict.
        assertMemoryLeak(() -> assertBrowserHandshakeServerInfo(
                null,
                "questdb.qwp.durable-ack.v1",
                new FakeEnabledDurableAckRegistry(),
                true,
                true));
    }

    @Test
    public void testOnHeadersReadyAcceptsPrimaryRole() throws Exception {
        assertMemoryLeak(() -> assertHandshakeAcceptedForRole(QwpEgressMsgKind.ROLE_PRIMARY, "PRIMARY"));
    }

    @Test
    public void testOnHeadersReadyAcceptsStandaloneRole() throws Exception {
        assertMemoryLeak(() -> assertHandshakeAcceptedForRole(QwpEgressMsgKind.ROLE_STANDALONE, "STANDALONE"));
    }

    @Test
    public void testRejectFlushTrackerDoesNotLeakAcrossContextReuse() throws Exception {
        // Regression: RejectFlushTracker lives in the per-context REJECT_FLUSH
        // LocalValue but implements neither Mutable nor ConnectionAware, so
        // LocalValueMap.clear() / .disconnect() (which run on
        // HttpConnectionContext.clear() at pool-return) both skip it. If
        // onRequestComplete throws PeerDisconnectedException on the staged
        // reject send, the rejectTracker.pendingBytes = 0 reset is skipped --
        // and the next legitimate upgrade on the pooled context lands on a
        // stale tracker whose pendingBytes > 0 still drives the reject branch
        // in onRequestComplete, throwing HttpException instead of finalising
        // the 101.
        //
        // Drive that exact sequence on one TestableContext: bad headers
        // trigger a 400 reject staged in REJECT_FLUSH; the mock throws PDE on
        // the staged send so the reset is skipped; context.clear() simulates
        // pool-return; a fresh valid upgrade then runs through the same
        // context. With the fix (tracker implements Mutable so
        // LocalValueMap.clear() resets pendingBytes), onRequestComplete
        // completes the protocol switch. Without the fix, it takes the
        // stale-tracker reject branch and throws HttpException.
        assertMemoryLeak(() -> {
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
            ) {
                // Run 1: missing Upgrade / Sec-WebSocket-Key headers trip the
                // 400-bad-request branch in onHeadersReady, which writes the
                // reject body into the response buffer and stages
                // tracker.pendingBytes via REJECT_FLUSH.
                MockRawSocket mock = context.getMockRawSocket();
                mock.throwDisconnectedOnCall = 1;
                processor.onHeadersReady(context);
                Assert.assertEquals(
                        "400 reject must be staged but NOT yet flushed by onHeadersReady",
                        0, mock.sentSize);
                try {
                    processor.onRequestComplete(context);
                    Assert.fail("onRequestComplete must surface the mock's PDE from the staged reject send");
                } catch (PeerDisconnectedException expected) {
                    // expected -- the next line in onRequestComplete that
                    // would have set rejectTracker.pendingBytes = 0 is now
                    // skipped, leaving the tracker stale.
                }

                // Simulate framework return-to-pool. Reset() clears the
                // response sink, parser, and localValueMap entries that
                // implement Mutable. The RejectFlushTracker entry should
                // also be cleared -- that is what this test asserts.
                context.clear();

                // Run 2: same context, fresh valid handshake, mock no longer
                // throws.
                mock.reset();
                mock.throwDisconnectedOnCall = -1;
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                header.setHeader("Sec-WebSocket-Version", "13");

                processor.onHeadersReady(context);
                QwpIngressProcessorState state = lv.get(context);
                Assert.assertNotNull("valid handshake must allocate processor state", state);
                Assert.assertTrue("101 bytes must be staged for onRequestComplete to flush",
                        state.isHandshakeFlushPending());

                // The fix-vs-no-fix split: with the stale tracker still in
                // place, onRequestComplete reads pendingBytes > 0, takes the
                // reject branch on line 374, and throws
                // HttpException("WebSocket upgrade rejected"). With the fix,
                // the tracker was cleared on context.clear() and
                // onRequestComplete finalises the 101 -- switchProtocol is
                // invoked exactly as on any clean handshake.
                processor.onRequestComplete(context);
                Assert.assertTrue(
                        "handshake must complete -- a stale RejectFlushTracker drove "
                                + "the reject branch instead of finalising the 101",
                        context.isSwitchProtocolCalled());
                String response = readResponse(bufferAddr, mock.sentSize);
                Assert.assertTrue(
                        "response must be a clean 101 Switching Protocols, got: " + response,
                        response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
            } finally {
                Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyAdvertisesEffectiveBatchSize() throws Exception {
        // The handshake response must carry X-QWP-Max-Batch-Size with the
        // *effective* cap -- min(recvBufferSize - frame_overhead, MAX_BATCH_SIZE)
        // -- so a wide-row client clamps to the value the server will actually
        // accept on the wire rather than the QWP protocol ceiling. Advertising
        // the protocol ceiling alone leaves clients hitting 1009 close on
        // default deployments where recvBufferSize is well below 16 MB.
        //
        // Pin the advertised value against a fixed recvBufferSize so a drift
        // in MAX_WS_FRAME_HEADER_BYTES (currently 14; if it changed to 10 a
        // re-derived expected would silently track it and the wire contract
        // could regress unobserved) fails this test instead of passing.
        assertMemoryLeak(() -> {
            // 128 KiB recv buffer; chosen well under DEFAULT_MAX_BATCH_SIZE so
            // the test exercises the recv-buffer-minus-frame-overhead branch
            // of the cap formula rather than the protocol ceiling branch.
            final int recvBufferSize = 128 * 1024;
            // Derivation: min(131072 - 14, 16 MiB) = min(131058, 16 MiB) = 131058.
            // Updating MAX_WS_FRAME_HEADER_BYTES on the server side must be
            // accompanied by updating this literal.
            final int expectedAdvertisedCap = 131058;

            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
                @Override
                public int getRecvBufferSize() {
                    return recvBufferSize;
                }
            };
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);

            long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                header.setHeader("Sec-WebSocket-Version", "13");

                processor.onHeadersReady(context);
                // The 101 send is deferred to onRequestComplete so a partial-write
                // PISR can park the connection rather than killing it. The
                // response buffer is still written here, but rawSocket.send
                // only fires from onRequestComplete.
                processor.onRequestComplete(context);

                String response = readResponse(bufferAddr, context.getMockRawSocket().sentSize);
                String expectedHeader = "\r\nX-QWP-Max-Batch-Size: " + expectedAdvertisedCap + "\r\n";
                Assert.assertTrue(
                        "response must carry X-QWP-Max-Batch-Size = " + expectedAdvertisedCap
                                + ", got: " + response,
                        response.contains(expectedHeader));
                Assert.assertTrue(
                        "advertised value must not exceed QWP protocol ceiling",
                        expectedAdvertisedCap <= QwpConstants.DEFAULT_MAX_BATCH_SIZE);
            } finally {
                Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyAdvertisesTransactionLimits() throws Exception {
        // Every 101 carries qwp.max.uncommitted.rows, so a client can keep a
        // transaction under the cap at which the server commits it on its own. The
        // rollback confirmation goes only to a client that asked for it: an older
        // client gets no header it does not know.
        assertMemoryLeak(() -> {
            assertTransactionHeaders(null, false);
            assertTransactionHeaders("true", true);
            assertTransactionHeaders("TRUE", true);
            assertTransactionHeaders("false", false);
            assertTransactionHeaders("", false);
        });
    }

    @Test
    public void testOnHeadersReadyDoesNotCarryOwnedByAcrossConnections() throws Exception {
        // One processor serves the upgrades of successive connections and keeps the owner it decodes in scratch
        // sinks. A connection gets the owner and the echo it named itself, or none, never what an earlier one named.
        assertMemoryLeak(() -> {
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, new DefaultHttpServerConfiguration(configuration));

            OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
            String response = ownedByHandshake(processor, securityContext, "alice", null, true);
            Assert.assertEquals("alice", securityContext.owner);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Owned-By: alice\r\n"));

            securityContext = new OwnerRecordingSecurityContext(null);
            response = ownedByHandshake(processor, securityContext, null, null, true);
            Assert.assertNull("a connection that names no owner must not get the previous one's", securityContext.owner);
            Assert.assertFalse("a connection that names no owner must not get an echo, got: " + response,
                    response.contains("X-QWP-Owned-By"));

            securityContext = new OwnerRecordingSecurityContext(null);
            response = ownedByHandshake(processor, securityContext, "bob", null, true);
            Assert.assertEquals("bob", securityContext.owner);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Owned-By: bob\r\n"));

            securityContext = new OwnerRecordingSecurityContext(null);
            response = ownedByHandshake(processor, securityContext, null, "carol", true);
            Assert.assertEquals("carol", securityContext.owner);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Owned-By: carol\r\n"));

            // Without access control every owner is refused. The refused owner must not be named for the next
            // connection, which names none, or it would be refused too.
            response = ownedByHandshake(processor, AllowAllSecurityContext.INSTANCE, "dave", null, false);
            assertTextReject(response, "403 Forbidden",
                    "owned_by refused: the owner of auto-created tables and columns can only be set in QuestDB Enterprise");
            response = ownedByHandshake(processor, AllowAllSecurityContext.INSTANCE, null, null, true);
            Assert.assertTrue(response, response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
            Assert.assertFalse(response, response.contains("X-QWP-Owned-By"));
        });
    }

    @Test
    public void testOnHeadersReadyDoesNotConfirmSubprotocolForHeaderOnlyDurableAck() throws Exception {
        // A native client opts in through X-QWP-Request-Durable-Ack and offers
        // no subprotocol. RFC 6455 s4.1 makes a client fail the connection when
        // the server names a subprotocol the client did not offer, so the
        // confirmation must stay off even though durable ack is on.
        assertMemoryLeak(() -> assertDurableAckStateAfterHandshake(
                null,
                "true",
                new FakeEnabledDurableAckRegistry(),
                true,
                false));
    }

    @Test
    public void testOnHeadersReadyDoesNotEnableDurableAckWhenHeaderAbsent() throws Exception {
        assertMemoryLeak(() -> assertDurableAckStateAfterHandshake(null, null, new FakeEnabledDurableAckRegistry(), false, false));
    }

    @Test
    public void testOnHeadersReadyEchoesBrowserSubprotocolWhenRegistryDisabled() throws Exception {
        // The echo confirms the browser negotiation dialect, not the
        // capability. A browser fails the whole connection when it offered a
        // subprotocol and the 101 names none, so withholding the echo here
        // would hand the client an opaque handshake failure instead of a
        // connection that can carry the SERVER_INFO verdict.
        assertMemoryLeak(() -> assertDurableAckStateAfterHandshake(
                "questdb.qwp.durable-ack.v1",
                null,
                DefaultDurableAckRegistry.INSTANCE,
                false,
                true));
    }

    @Test
    public void testOnHeadersReadyEnablesDurableAckThroughBrowserSubprotocol() throws Exception {
        assertMemoryLeak(() -> assertDurableAckStateAfterHandshake(
                "application.v1, questdb.qwp.durable-ack.v1",
                null,
                new FakeEnabledDurableAckRegistry(),
                true,
                true));
    }

    @Test
    public void testOnHeadersReadyEnablesDurableAckWhenHeaderTrueAndRegistryEnabled() throws Exception {
        assertMemoryLeak(() -> assertDurableAckStateAfterHandshake(null, "true", new FakeEnabledDurableAckRegistry(), true, false));
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenBadRequestResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> {
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            long bufferAddr = Unsafe.malloc(TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, TINY_BUFFER_SIZE))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Version", "13");

                assertBufferTooSmallFailure(processor, context, "400 bad request response");

                Assert.assertEquals(0, context.getMockRawSocket().sentSize);
                Assert.assertFalse(context.isSwitchProtocolCalled());
                Assert.assertNull(lv.get(context));
            } finally {
                Unsafe.free(bufferAddr, TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenHandshakeResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> {
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            long bufferAddr = Unsafe.malloc(TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, TINY_BUFFER_SIZE))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                header.setHeader("Sec-WebSocket-Version", "13");

                assertBufferTooSmallFailure(processor, context, "101 handshake response");

                Assert.assertEquals(0, context.getMockRawSocket().sentSize);
                Assert.assertFalse(context.isSwitchProtocolCalled());
                Assert.assertNull(lv.get(context));
            } finally {
                Unsafe.free(bufferAddr, TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenMalformedOwnedByResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> {
            OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
            assertOwnedByRejectDoesNotFitBuffer(securityContext, "%zz", "400 bad request response");
            Assert.assertNull(securityContext.owner);
        });
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenMisdirectedRequestResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> {
            node1.getConfigurationOverrides().setQwpServerInfoProvider(new FakeRoleProvider(QwpEgressMsgKind.ROLE_REPLICA));
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            long bufferAddr = Unsafe.malloc(TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, TINY_BUFFER_SIZE))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                header.setHeader("Sec-WebSocket-Version", "13");

                assertBufferTooSmallFailure(processor, context, "421 ingress role-reject response");

                Assert.assertEquals(0, context.getMockRawSocket().sentSize);
                Assert.assertFalse(context.isSwitchProtocolCalled());
                Assert.assertNull(lv.get(context));
            } finally {
                Unsafe.free(bufferAddr, TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenRefusedOwnedByResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> assertOwnedByRejectDoesNotFitBuffer(
                new OwnerRecordingSecurityContext("bob is not part of group team"),
                "team",
                "403 forbidden response"
        ));
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenUnsupportedOwnedByResponseDoesNotFitBuffer() throws Exception {
        // without access control the owner cannot be set: a 403, which does not fit either
        assertMemoryLeak(() -> assertOwnedByRejectDoesNotFitBuffer(AllowAllSecurityContext.INSTANCE, "team", "403 forbidden response"));
    }

    @Test
    public void testOnHeadersReadyFailsHardWhenUpgradeRequiredResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> {
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            long bufferAddr = Unsafe.malloc(TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, TINY_BUFFER_SIZE))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                header.setHeader("Sec-WebSocket-Version", "12");

                assertBufferTooSmallFailure(processor, context, "426 upgrade response");

                Assert.assertEquals(0, context.getMockRawSocket().sentSize);
                Assert.assertFalse(context.isSwitchProtocolCalled());
                Assert.assertNull(lv.get(context));
            } finally {
                Unsafe.free(bufferAddr, TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyHeaderValueIsCaseInsensitive() throws Exception {
        assertMemoryLeak(() -> {
            assertDurableAckStateAfterHandshake(null, "TRUE", new FakeEnabledDurableAckRegistry(), true, false);
            assertDurableAckStateAfterHandshake(null, "TrUe", new FakeEnabledDurableAckRegistry(), true, false);
        });
    }

    @Test
    public void testOnHeadersReadyIgnoresDurableAckWhenRegistryDisabled() throws Exception {
        // Default OSS behavior: DefaultDurableAckRegistry.isEnabled() returns false,
        // so even when the client requests durable ack, the state stays disabled.
        assertMemoryLeak(() -> assertDurableAckStateAfterHandshake(null, "true", DefaultDurableAckRegistry.INSTANCE, false, false));
    }

    @Test
    public void testOnHeadersReadyIgnoresNonTrueHeaderValue() throws Exception {
        assertMemoryLeak(() -> {
            assertDurableAckStateAfterHandshake(null, "false", new FakeEnabledDurableAckRegistry(), false, false);
            assertDurableAckStateAfterHandshake(null, "", new FakeEnabledDurableAckRegistry(), false, false);
            assertDurableAckStateAfterHandshake(null, "yes", new FakeEnabledDurableAckRegistry(), false, false);
        });
    }

    @Test
    public void testOnHeadersReadyOmitsOwnedByWhenNotRequested() throws Exception {
        assertMemoryLeak(() -> {
            OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
            String response = ownedByHandshake(securityContext, null, null, true);
            Assert.assertFalse("did not expect X-QWP-Owned-By, got: " + response, response.contains("X-QWP-Owned-By"));
            Assert.assertNull(securityContext.owner);
        });
    }

    @Test
    public void testOnHeadersReadyReadOnlyOwnedByRefusalAnswers421() throws Exception {
        // A demote in place that lands after the role check leaves the connection's security context replica-side,
        // which refuses the owner as read-only. The client must get the 421 the role check now gives, which sends it
        // on to the next endpoint, not a 403 that it takes for a refused credential.
        assertMemoryLeak(() -> {
            final AllowAllSecurityContext demotedSecurityContext = new AllowAllSecurityContext() {
                @Override
                public void setAutoCreateOwner(@NotNull CharSequence ownerName) {
                    throw CairoException.readOnlyAccess();
                }
            };
            Assert.assertEquals(
                    "HTTP/1.1 421 Misdirected Request\r\nConnection: close\r\nContent-Length: 0\r\nX-QuestDB-Role: REPLICA\r\n\r\n",
                    ownedByHandshake(demotedSecurityContext, "team", null, false)
            );
            // a client that names no owner gets the 101, and the role-change close at its first write
            final String response = ownedByHandshake(demotedSecurityContext, null, null, true);
            Assert.assertTrue(response, response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
        });
    }

    @Test
    public void testOnHeadersReadyRefusedOwnedByAnswers403() throws Exception {
        // An owner the principal may not name is an authorization decision: 403, with the reason in the body.
        assertMemoryLeak(() -> {
            String response = ownedByHandshake(new OwnerRecordingSecurityContext("bob is not part of group team"), "team", null, false);
            assertTextReject(response, "403 Forbidden", "owned_by refused: bob is not part of group team");
        });
    }

    @Test
    public void testOnHeadersReadyRejectsMalformedOwnedBy() throws Exception {
        assertMemoryLeak(() -> {
            // A bad or truncated percent escape, a lone UTF-8 lead byte, an empty name. A bad first hex digit must
            // fail the escape itself: read as -1, it would decode to the lead byte F0, which %9F%98%80 completes to
            // valid UTF-8. The characters just outside the digit ranges must not read as digits, or %4: decodes to J.
            for (String value : new String[]{
                    "%zz", "%/0", "%/0%9F%98%80", "%G0%9F%98%80", "%4:", "%4@", "%4G", "%4`", "%4g",
                    "team%4", "%", "%C3", ""
            }) {
                OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
                String response = ownedByHandshake(securityContext, value, null, false);
                assertTextReject(response, "400 Bad Request",
                        "Invalid X-QWP-Owned-By (must be a non-empty, percent-encoded UTF-8 name)");
                Assert.assertNull("malformed owner must not reach the security context: " + value, securityContext.owner);
            }
            // The browser carrier arrives decoded, so only an empty name is malformed there. The HTTP parser keeps an
            // empty value only when another parameter follows it, as QwpUpgradeRejectFragmentationTest drives: it
            // drops a trailing "qwp_owned_by=" (HttpHeaderParserTest.testUrlParamsTrailingEmpty), which so names no
            // owner.
            String response = ownedByHandshake(new OwnerRecordingSecurityContext(null), null, "", false);
            assertTextReject(response, "400 Bad Request",
                    "Invalid X-QWP-Owned-By (must be a non-empty, percent-encoded UTF-8 name)");
        });
    }

    @Test
    public void testOnHeadersReadyRejectsPrimaryCatchupRole() throws Exception {
        assertMemoryLeak(() -> assertHandshakeRejectedForRole(QwpEgressMsgKind.ROLE_PRIMARY_CATCHUP, "PRIMARY_CATCHUP"));
    }

    @Test
    public void testOnHeadersReadyRejectsReplicaRole() throws Exception {
        assertMemoryLeak(() -> assertHandshakeRejectedForRole(QwpEgressMsgKind.ROLE_REPLICA, "REPLICA"));
    }

    @Test
    public void testOnHeadersReadySetsAndEchoesOwnedBy() throws Exception {
        assertMemoryLeak(() -> {
            OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
            String response = ownedByHandshake(securityContext, "caf%C3%A9%20Team_1", null, true);
            Assert.assertEquals("café Team_1", securityContext.owner);
            Assert.assertTrue("expected the canonical echo, got: " + response,
                    response.contains("\r\nX-QWP-Owned-By: caf%C3%A9%20Team_1\r\n"));

            // a non-canonical encoding is echoed canonically: lower-case hex, an escaped unreserved character
            securityContext = new OwnerRecordingSecurityContext(null);
            response = ownedByHandshake(securityContext, "caf%c3%a9%5F1", null, true);
            Assert.assertEquals("café_1", securityContext.owner);
            Assert.assertTrue("expected the canonical echo, got: " + response,
                    response.contains("\r\nX-QWP-Owned-By: caf%C3%A9_1\r\n"));

            // '+' is not a space in a header
            securityContext = new OwnerRecordingSecurityContext(null);
            response = ownedByHandshake(securityContext, "a+b", null, true);
            Assert.assertEquals("a+b", securityContext.owner);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Owned-By: a%2Bb\r\n"));
        });
    }

    @Test
    public void testOnHeadersReadySetsOwnedByFromUrlParam() throws Exception {
        assertMemoryLeak(() -> {
            // The HTTP parser decodes URL parameters, so the mock hands the decoded value over.
            OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
            String response = ownedByHandshake(securityContext, null, "café team", true);
            Assert.assertEquals("café team", securityContext.owner);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Owned-By: caf%C3%A9%20team\r\n"));

            // the header wins over the URL parameter
            securityContext = new OwnerRecordingSecurityContext(null);
            response = ownedByHandshake(securityContext, "header_owner", "param_owner", true);
            Assert.assertEquals("header_owner", securityContext.owner);
            Assert.assertTrue(response, response.contains("\r\nX-QWP-Owned-By: header_owner\r\n"));
        });
    }

    @Test
    public void testOnHeadersReadyTreatsMissingVersionAsUpgradeRequiredWhenResponseDoesNotFitBuffer() throws Exception {
        assertMemoryLeak(() -> {
            HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
            QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
            LocalValue<QwpIngressProcessorState> lv = getLV();

            long bufferAddr = Unsafe.malloc(TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try (
                    MockHttpRequestHeader header = new MockHttpRequestHeader();
                    TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, TINY_BUFFER_SIZE))
            ) {
                header.setHeader("Upgrade", "websocket");
                header.setHeader("Connection", "Upgrade");
                header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");

                assertBufferTooSmallFailure(processor, context, "426 upgrade response");

                Assert.assertEquals(0, context.getMockRawSocket().sentSize);
                Assert.assertFalse(context.isSwitchProtocolCalled());
                Assert.assertNull(lv.get(context));
            } finally {
                Unsafe.free(bufferAddr, TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testOnHeadersReadyUnsupportedOwnedByAnswers403() throws Exception {
        // OSS has no access control, so the default SecurityContext refuses an owner. Like any refused owner, a 403:
        // the refusal holds on every node, and a client that walks several endpoints must not take it, as it would a
        // 400, for a node that is still failing over.
        assertMemoryLeak(() -> {
            String response = ownedByHandshake(AllowAllSecurityContext.INSTANCE, "team", null, false);
            assertTextReject(response, "403 Forbidden",
                    "owned_by refused: the owner of auto-created tables and columns can only be set in QuestDB Enterprise");
        });
    }

    @Test
    public void testLocalTierDeniedOutsideAdaptive() throws Exception {
        // The OSS registry serves LOCAL only under ADAPTIVE; on any other mode
        // the handshake must deny it outright (no confirmation header), not
        // grant an ack stream the server can never produce.
        for (String mode : new String[]{"nosync", "sync", "async"}) {
            node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, mode);
            assertMemoryLeak(() -> {
                DurableAckRegistry previous = engine.getDurableAckRegistry();
                engine.setDurableAckRegistry(new LocalDurableAckRegistry(engine));
                try {
                    HandshakeResult local = doHandshake("local");
                    Assert.assertFalse(
                            mode + ": local must carry no X-QWP-Durable-Ack header, got: " + local.response(),
                            local.response().contains("X-QWP-Durable-Ack"));
                    Assert.assertEquals(mode, DurabilityTier.NONE, local.durableAckTier());
                } finally {
                    engine.setDurableAckRegistry(previous);
                }
            });
        }
    }

    @Test
    public void testTierNegotiation() throws Exception {
        // OSS-adaptive registry offers LOCAL only (no upload pipeline for
        // REPLICATED). Install it explicitly so this test does not depend on
        // whichever DurableAckRegistry the harness defaults to.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        assertMemoryLeak(() -> {
            DurableAckRegistry previous = engine.getDurableAckRegistry();
            engine.setDurableAckRegistry(new LocalDurableAckRegistry(engine));
            try {
                // Explicit "replicated" on a local-only server is unsupported --
                // fail-loud: no confirmation header at all (never silently
                // downgrade to a weaker tier the client didn't ask for), and the
                // connection state records NONE.
                HandshakeResult replicatedOnLocalOnly = doHandshake("replicated");
                Assert.assertFalse(
                        "response must carry no X-QWP-Durable-Ack header for an explicit tier "
                                + "this server cannot offer, got: " + replicatedOnLocalOnly.response(),
                        replicatedOnLocalOnly.response().contains("X-QWP-Durable-Ack"));
                Assert.assertEquals(DurabilityTier.NONE, replicatedOnLocalOnly.durableAckTier());

                // Legacy "true" means REPLICATED -- its shipped meaning -- and
                // this local-only server cannot serve it. All-or-nothing: the
                // request is denied outright (no confirmation header), exactly
                // as released OSS servers deny it, never downgraded to LOCAL.
                HandshakeResult legacyTrue = doHandshake("true");
                Assert.assertFalse(
                        "legacy true on a local-only server must carry no X-QWP-Durable-Ack "
                                + "header, got: " + legacyTrue.response(),
                        legacyTrue.response().contains("X-QWP-Durable-Ack"));
                Assert.assertEquals(DurabilityTier.NONE, legacyTrue.durableAckTier());

                // "local,replicated" includes a tier this server cannot serve;
                // all-or-nothing denies the whole set rather than granting the
                // local half of it.
                HandshakeResult bothOnLocalOnly = doHandshake("local,replicated");
                Assert.assertFalse(
                        "local,replicated on a local-only server must carry no X-QWP-Durable-Ack "
                                + "header, got: " + bothOnLocalOnly.response(),
                        bothOnLocalOnly.response().contains("X-QWP-Durable-Ack"));
                Assert.assertEquals(DurabilityTier.NONE, bothOnLocalOnly.durableAckTier());

                // Explicit "local" is available on this registry -> granted
                // verbatim, echoing the explicit tier token rather than the
                // legacy word.
                HandshakeResult explicitLocal = doHandshake("local");
                Assert.assertTrue(
                        "explicit local handshake must carry the X-QWP-Durable-Ack: local "
                                + "confirmation, got: " + explicitLocal.response(),
                        explicitLocal.response().contains("\r\nX-QWP-Durable-Ack: local\r\n"));
                Assert.assertEquals(DurabilityTier.LOCAL, explicitLocal.durableAckTier());
            } finally {
                engine.setDurableAckRegistry(previous);
            }
        });
    }

    private static int advertisedMaxBatchSize(String response) {
        String prefix = "\r\nX-QWP-Max-Batch-Size: ";
        int start = response.indexOf(prefix);
        Assert.assertTrue("101 response must advertise X-QWP-Max-Batch-Size: " + response, start >= 0);
        start += prefix.length();
        int end = response.indexOf('\r', start);
        Assert.assertTrue("unterminated X-QWP-Max-Batch-Size: " + response, end > start);
        return Integer.parseInt(response.substring(start, end));
    }

    /**
     * Drives a handshake with the given {@code qwp_browser_handshake} value
     * (null omits the parameter) and pins whether the 101 is followed by the
     * browser SERVER_INFO frame. The advertised cap is checked against the
     * {@code X-QWP-Max-Batch-Size} response header rather than a literal: the
     * browser cannot read that header, so the whole point of the frame is to
     * carry the same number.
     */
    private static void assertBrowserHandshakeServerInfo(String browserHandshakeParam, boolean expectFrame) throws Exception {
        assertBrowserHandshakeServerInfo(browserHandshakeParam, null, expectFrame, false);
    }

    private static void assertBrowserHandshakeServerInfo(
            String browserHandshakeParam,
            String protocols,
            boolean expectFrame,
            boolean expectDurableAck
    ) throws Exception {
        assertBrowserHandshakeServerInfo(browserHandshakeParam, protocols, null, expectFrame, expectDurableAck);
    }

    /**
     * Drives a handshake with the given {@code qwp_browser_handshake} value and
     * optional {@code Sec-WebSocket-Protocol} offer (null omits either), then
     * pins whether the 101 is followed by the browser SERVER_INFO frame and
     * what its capability byte says.
     * <p>
     * The advertised cap is checked against the {@code X-QWP-Max-Batch-Size}
     * response header rather than a literal: the browser cannot read that
     * header, so the whole point of the frame is to carry the same number.
     * The capability byte is checked for the same reason -- since the
     * subprotocol echo is unconditional, this byte is the only thing that
     * tells a browser whether durable ACK is actually on.
     */
    private static void assertBrowserHandshakeServerInfo(
            String browserHandshakeParam,
            String protocols,
            DurableAckRegistry registry,
            boolean expectFrame,
            boolean expectDurableAck
    ) throws Exception {
        DurableAckRegistry previous = engine.getDurableAckRegistry();
        if (registry != null) {
            engine.setDurableAckRegistry(registry);
        }
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(
                        httpConfig,
                        header,
                        new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE)
                )
        ) {
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            if (browserHandshakeParam != null) {
                header.setUrlParam("qwp_browser_handshake", browserHandshakeParam);
            }
            if (protocols != null) {
                header.setHeader("Sec-WebSocket-Protocol", protocols);
            }

            processor.onHeadersReady(context);
            processor.onRequestComplete(context);

            int sentSize = context.getMockRawSocket().sentSize;
            int frameOffset = findHttpHeaderEnd(bufferAddr, sentSize);
            Assert.assertTrue("HTTP header terminator missing", frameOffset >= 0);
            if (!expectFrame) {
                Assert.assertEquals(
                        "101 response must not be followed by any frame: "
                                + readResponse(bufferAddr, sentSize),
                        frameOffset,
                        sentSize
                );
                return;
            }
            Assert.assertEquals(
                    "SERVER_INFO must be the only post-upgrade frame",
                    8,
                    sentSize - frameOffset
            );
            Assert.assertEquals((byte) 0x82, Unsafe.getByte(bufferAddr + frameOffset));
            Assert.assertEquals(6, Unsafe.getByte(bufferAddr + frameOffset + 1));
            Assert.assertEquals(
                    QwpConstants.STATUS_SERVER_INFO,
                    Unsafe.getByte(bufferAddr + frameOffset + 2)
            );
            Assert.assertEquals(
                    "the frame must advertise the same cap as X-QWP-Max-Batch-Size",
                    advertisedMaxBatchSize(readResponse(bufferAddr, frameOffset)),
                    Unsafe.getInt(bufferAddr + frameOffset + 3)
            );
            Assert.assertEquals(
                    "the capability byte is the browser's only durable-ACK verdict",
                    expectDurableAck ? QwpConstants.SERVER_INFO_CAP_DURABLE_ACK : 0,
                    Unsafe.getByte(bufferAddr + frameOffset + 7)
            );
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            engine.setDurableAckRegistry(previous);
        }
    }

    private static void assertBufferTooSmallFailure(
            QwpIngressUpgradeProcessor processor,
            TestableContext context,
            CharSequence expectedResponseType
    )
            throws PeerDisconnectedException {
        try {
            processor.onHeadersReady(context);
            Assert.fail("Expected HttpException");
        } catch (HttpException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedResponseType);
            TestUtils.assertContains(e.getFlyweightMessage(), "does not fit send buffer");
        }
    }

    /**
     * Drives a handshake through either durable-ack carrier and pins both the
     * negotiated state and whether the 101 confirms the browser subprotocol.
     * The two are separate expectations on purpose: the confirmation follows
     * the client's offer alone, while enablement follows the registry. Every
     * caller states both.
     */
    private static void assertDurableAckStateAfterHandshake(
            String protocols,
            String durableAckHeaderValue,
            DurableAckRegistry registry,
            boolean expectedEnabled,
            boolean expectedSubprotocolConfirmed
    ) throws Exception {
        DurableAckRegistry previous = engine.getDurableAckRegistry();
        engine.setDurableAckRegistry(registry);
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();

        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
        ) {
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            if (protocols != null) {
                header.setHeader("Sec-WebSocket-Protocol", protocols);
            }
            if (durableAckHeaderValue != null) {
                header.setHeader("X-QWP-Request-Durable-Ack", durableAckHeaderValue);
            }

            processor.onHeadersReady(context);
            processor.onRequestComplete(context);

            Assert.assertTrue("handshake must have switched protocol", context.isSwitchProtocolCalled());
            QwpIngressProcessorState state = lv.get(context);
            Assert.assertNotNull("state must be populated after successful handshake", state);
            Assert.assertEquals(expectedEnabled, state.isDurableAckEnabled());

            String response = readResponse(bufferAddr, context.getMockRawSocket().sentSize);
            String confirmation = "\r\nSec-WebSocket-Protocol: questdb.qwp.durable-ack.v1\r\n";
            Assert.assertEquals(
                    "subprotocol confirmation must track the client's offer, not just enablement: " + response,
                    expectedSubprotocolConfirmed,
                    response.contains(confirmation));
            // Backward compatibility of the confirmation header: the ingress
            // processor drives QwpIngressHttpProcessor.responseSize/writeResponse
            // through the `Utf8Sequence` confirm-token overloads, and for a
            // legacy "true" or absent header the negotiated default grant
            // resolves to RESPONSE_DURABLE_ACK_TOKEN_ENABLED. The wire bytes are
            // either the exact "X-QWP-Durable-Ack: enabled" confirmation or no
            // such header at all. The browser subprotocol carries the same legacy
            // meaning, so a subprotocol grant echoes that token too.
            if (expectedEnabled) {
                Assert.assertTrue(
                        "enabled handshake must carry the legacy X-QWP-Durable-Ack: enabled confirmation, got: " + response,
                        response.contains("\r\nX-QWP-Durable-Ack: enabled\r\n"));
            } else {
                Assert.assertFalse(
                        "disabled handshake must not carry an X-QWP-Durable-Ack header, got: " + response,
                        response.contains("X-QWP-Durable-Ack"));
            }
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
            engine.setDurableAckRegistry(previous);
        }
    }

    private static void assertHandshakeAcceptedForRole(byte role, String expectedRoleName) throws Exception {
        node1.getConfigurationOverrides().setQwpServerInfoProvider(new FakeRoleProvider(role));
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();

        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
        ) {
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");

            processor.onHeadersReady(context);
            // onHeadersReady stages the 101 bytes; onRequestComplete performs
            // the rawSocket.send and finalises the protocol switch.
            processor.onRequestComplete(context);

            Assert.assertTrue("handshake must have switched protocol", context.isSwitchProtocolCalled());
            Assert.assertNotNull("state must be populated after successful handshake", lv.get(context));

            String response = readResponse(bufferAddr, context.getMockRawSocket().sentSize);
            Assert.assertTrue("response must start with 101: " + response,
                    response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
            Assert.assertTrue("response must carry X-QuestDB-Role: " + expectedRoleName + ", got: " + response,
                    response.contains("\r\nX-QuestDB-Role: " + expectedRoleName + "\r\n"));
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assertHandshakeRejectedForRole(byte role, String expectedRoleName) throws Exception {
        node1.getConfigurationOverrides().setQwpServerInfoProvider(new FakeRoleProvider(role));
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();

        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
        ) {
            // A non-writable node refuses the upgrade before it looks at the owner: a replica refuses any owner,
            // and the client must get the 421 that sends it on to the next endpoint, not that refusal.
            OwnerRecordingSecurityContext securityContext = new OwnerRecordingSecurityContext(null);
            context.securityContext = securityContext;
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            header.setHeader("X-QWP-Owned-By", "team");

            processor.onHeadersReady(context);

            Assert.assertFalse("rejected handshake must not switch protocol", context.isSwitchProtocolCalled());
            Assert.assertNull("rejected handshake must not allocate processor state", lv.get(context));
            Assert.assertNull("the role must be refused before the owner is named", securityContext.owner);
            Assert.assertEquals("onHeadersReady must defer the reject send to onRequestComplete",
                    0, context.getMockRawSocket().sentSize);

            // Drive the deferred flush. onRequestComplete throws HttpException
            // after the reject body lands on the wire so the framework
            // disconnects -- there is no protocol to switch to on a reject.
            try {
                processor.onRequestComplete(context);
                Assert.fail("onRequestComplete must throw HttpException to disconnect after reject");
            } catch (HttpException ignored) {
            }

            String response = readResponse(bufferAddr, context.getMockRawSocket().sentSize);
            Assert.assertTrue("response must be 421: " + response,
                    response.startsWith("HTTP/1.1 421 Misdirected Request\r\n"));
            Assert.assertTrue("response must carry X-QuestDB-Role: " + expectedRoleName + ", got: " + response,
                    response.contains("\r\nX-QuestDB-Role: " + expectedRoleName + "\r\n"));
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    // Drives one handshake that names an owner in X-QWP-Owned-By against a send buffer too small for the reject,
    // and asserts that the upgrade fails hard before it sends anything or allocates processor state.
    private static void assertOwnedByRejectDoesNotFitBuffer(
            SecurityContext securityContext,
            String ownedByHeaderValue,
            String expectedResponseType
    ) throws Exception {
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();

        long bufferAddr = Unsafe.malloc(TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, TINY_BUFFER_SIZE))
        ) {
            context.securityContext = securityContext;
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            header.setHeader("X-QWP-Owned-By", ownedByHeaderValue);

            assertBufferTooSmallFailure(processor, context, expectedResponseType);

            Assert.assertEquals(0, context.getMockRawSocket().sentSize);
            Assert.assertFalse(context.isSwitchProtocolCalled());
            Assert.assertNull(lv.get(context));
        } finally {
            Unsafe.free(bufferAddr, TINY_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assertTextReject(String response, String status, String reason) {
        Assert.assertEquals(
                "HTTP/1.1 " + status + "\r\nContent-Type: text/plain\r\nContent-Length: "
                        + reason.getBytes(StandardCharsets.UTF_8).length + "\r\n\r\n" + reason,
                response
        );
    }

    /**
     * Drives a single handshake with the given {@code X-QWP-Request-Durable-Ack}
     * header value (null omits the header) and captures both the raw response
     * bytes and the negotiated {@link QwpIngressProcessorState#getDurableAckTiers()},
     * for tests that need to assert on the granted tier rather than just the
     * boolean enabled/disabled outcome. Assumes the caller has already installed
     * the desired {@link DurableAckRegistry} on {@code engine}.
     */
    private static HandshakeResult doHandshake(String durableAckHeaderValue) throws Exception {
        return doHandshake(durableAckHeaderValue, null);
    }

    /**
     * Same as {@link #doHandshake(String)} but also offers the given
     * {@code Sec-WebSocket-Protocol} list (null omits the header), so a test
     * can assert the tier granted to the browser carrier as well as to the
     * header carrier.
     */
    private static HandshakeResult doHandshake(String durableAckHeaderValue, String protocols) throws Exception {
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        LocalValue<QwpIngressProcessorState> lv = getLV();

        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
        ) {
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            if (durableAckHeaderValue != null) {
                header.setHeader("X-QWP-Request-Durable-Ack", durableAckHeaderValue);
            }
            if (protocols != null) {
                header.setHeader("Sec-WebSocket-Protocol", protocols);
            }

            processor.onHeadersReady(context);
            // onHeadersReady stages the 101 bytes; onRequestComplete performs
            // the rawSocket.send and finalises the protocol switch.
            processor.onRequestComplete(context);

            Assert.assertTrue("handshake must have switched protocol", context.isSwitchProtocolCalled());
            QwpIngressProcessorState state = lv.get(context);
            Assert.assertNotNull("state must be populated after successful handshake", state);

            String response = readResponse(bufferAddr, context.getMockRawSocket().sentSize);
            return new HandshakeResult(response, state.getDurableAckTiers());
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static int findHttpHeaderEnd(long bufferAddr, int size) {
        for (int i = 0; i <= size - 4; i++) {
            if (Unsafe.getByte(bufferAddr + i) == '\r'
                    && Unsafe.getByte(bufferAddr + i + 1) == '\n'
                    && Unsafe.getByte(bufferAddr + i + 2) == '\r'
                    && Unsafe.getByte(bufferAddr + i + 3) == '\n') {
                return i + 4;
            }
        }
        return -1;
    }

    @SuppressWarnings("unchecked")
    private static LocalValue<QwpIngressProcessorState> getLV() throws Exception {
        Field lvField = QwpIngressUpgradeProcessor.class.getDeclaredField("LV");
        lvField.setAccessible(true);
        return (LocalValue<QwpIngressProcessorState>) lvField.get(null);
    }

    /**
     * Drives one plain (non-browser) handshake on a generous buffer and returns
     * the exact 101 length. The browser URL parameter does not change the 101
     * itself -- only what is appended after it -- so this is the boundary the
     * SERVER_INFO reservation has to clear.
     */
    private static int measureHandshakeResponseSize() throws Exception {
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(
                        httpConfig,
                        header,
                        new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE)
                )
        ) {
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");

            processor.onHeadersReady(context);
            processor.onRequestComplete(context);
            return context.getMockRawSocket().sentSize;
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void assertTransactionHeaders(@Nullable String rollbackRequest, boolean isRollbackConfirmed) throws Exception {
        final LineHttpProcessorConfiguration lineConfig = new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration) {
            @Override
            public long getQwpMaxUncommittedRows() {
                return 12_345;
            }
        };
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration) {
            @Override
            public LineHttpProcessorConfiguration getLineHttpProcessorConfiguration() {
                return lineConfig;
            }
        };
        QwpIngressUpgradeProcessor processor = new QwpIngressUpgradeProcessor(engine, httpConfig);
        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
        ) {
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            if (rollbackRequest != null) {
                header.setHeader("X-QWP-Request-Rollback", rollbackRequest);
            }
            processor.onHeadersReady(context);
            processor.onRequestComplete(context);

            String response = readResponse(bufferAddr, context.getMockRawSocket().sentSize);
            Assert.assertTrue("response must advertise the uncommitted-rows cap, got: " + response,
                    response.contains("\r\nX-QWP-Max-Uncommitted-Rows: 12345\r\n"));
            Assert.assertEquals("rollback confirmation for request [" + rollbackRequest + "], got: " + response,
                    isRollbackConfirmed, response.contains("\r\nX-QWP-Rollback: enabled\r\n"));
            Assert.assertTrue("the response must still end the header block, got: " + response,
                    response.endsWith("\r\n\r\n"));
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Drives one handshake that names an owner in the {@code X-QWP-Owned-By} header and/or the
     * {@code qwp_owned_by} URL parameter (null omits either) with the given security context, and returns
     * the response the client receives, the 101 or the reject.
     */
    private static String ownedByHandshake(
            SecurityContext securityContext,
            @Nullable String headerValue,
            @Nullable String urlParamValue,
            boolean isAcceptExpected
    ) throws Exception {
        return ownedByHandshake(
                new QwpIngressUpgradeProcessor(engine, new DefaultHttpServerConfiguration(configuration)),
                securityContext,
                headerValue,
                urlParamValue,
                isAcceptExpected
        );
    }

    // Same as above, through the given processor, as the next upgrade that it serves: in production one processor
    // serves the upgrades of successive connections.
    private static String ownedByHandshake(
            QwpIngressUpgradeProcessor processor,
            SecurityContext securityContext,
            @Nullable String headerValue,
            @Nullable String urlParamValue,
            boolean isAcceptExpected
    ) throws Exception {
        HttpFullFatServerConfiguration httpConfig = new DefaultHttpServerConfiguration(configuration);
        LocalValue<QwpIngressProcessorState> lv = getLV();

        long bufferAddr = Unsafe.malloc(HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        try (
                MockHttpRequestHeader header = new MockHttpRequestHeader();
                TestableContext context = new TestableContext(httpConfig, header, new MockRawSocket(bufferAddr, HANDSHAKE_BUFFER_SIZE))
        ) {
            context.securityContext = securityContext;
            header.setHeader("Upgrade", "websocket");
            header.setHeader("Connection", "Upgrade");
            header.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
            header.setHeader("Sec-WebSocket-Version", "13");
            if (headerValue != null) {
                header.setHeader("X-QWP-Owned-By", headerValue);
            }
            if (urlParamValue != null) {
                header.setUrlParam("qwp_owned_by", urlParamValue);
            }

            processor.onHeadersReady(context);
            if (isAcceptExpected) {
                processor.onRequestComplete(context);
                Assert.assertTrue("handshake must have switched protocol", context.isSwitchProtocolCalled());
                Assert.assertNotNull("state must be populated after successful handshake", lv.get(context));
            } else {
                Assert.assertNull("rejected handshake must not allocate processor state", lv.get(context));
                try {
                    processor.onRequestComplete(context);
                    Assert.fail("onRequestComplete must throw HttpException to disconnect after reject");
                } catch (HttpException ignored) {
                }
                Assert.assertFalse("rejected handshake must not switch protocol", context.isSwitchProtocolCalled());
            }
            return readResponse(bufferAddr, context.getMockRawSocket().sentSize);
        } finally {
            Unsafe.free(bufferAddr, HANDSHAKE_BUFFER_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static String readResponse(long bufferAddr, int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = Unsafe.getByte(bufferAddr + i);
        }
        // UTF-8, as a reject reason can name an entity outside ASCII
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static final class FakeEnabledDurableAckRegistry implements DurableAckRegistry {
        @Override
        public long getLocalDurableSeqTxn(CharSequence tableDirName) {
            return -1L;
        }

        @Override
        public long getReplicatedDurableSeqTxn(CharSequence tableDirName) {
            return -1L;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        // Mirrors an Enterprise registry with primary replication enabled:
        // REPLICATED is the tier this fake offers. Needed so the legacy
        // "true" request -- whose shipped meaning is the replicated tier --
        // is grantable here and echoes the historical "enabled" token.
        @Override
        public boolean isTierSetAvailable(int tiers) {
            return !DurabilityTier.hasLocal(tiers);
        }

        @Override
        public void onTableDropped(TableToken tableToken) {
        }
    }

    private record FakeRoleProvider(byte role) implements QwpServerInfoProvider {

        @Override
        public int getCapabilities() {
            return 0;
        }

        @Override
        public CharSequence getClusterId() {
            return "";
        }

        @Override
        public long getEpoch() {
            return 0L;
        }

        @Override
        public CharSequence getNodeId() {
            return "";
        }
    }

    /**
     * Captures the outcome of a single {@link #doHandshake} call: the raw
     * response bytes and the tier negotiated onto the connection's
     * {@link QwpIngressProcessorState}.
     */
    private record HandshakeResult(String response, int durableAckTier) {
    }

    private static class MockHttpRequestHeader implements HttpRequestHeader, AutoCloseable {
        private final ObjList<Long> allocatedMemory = new ObjList<>();
        private final ObjList<Utf8String> headerNames = new ObjList<>();
        private final ObjList<DirectUtf8String> headerValues = new ObjList<>();
        private final ObjList<Utf8String> urlParamNames = new ObjList<>();
        private final ObjList<DirectUtf8String> urlParamValues = new ObjList<>();

        @Override
        public void close() {
            for (int i = 0; i < allocatedMemory.size(); i += 2) {
                long ptr = allocatedMemory.get(i);
                long len = allocatedMemory.get(i + 1);
                Unsafe.free(ptr, len, MemoryTag.NATIVE_DEFAULT);
            }
            allocatedMemory.clear();
            headerNames.clear();
            headerValues.clear();
            urlParamNames.clear();
            urlParamValues.clear();
        }

        @Override
        public DirectUtf8Sequence getBoundary() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getCharset() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getContentDisposition() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getContentDispositionFilename() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getContentDispositionName() {
            return null;
        }

        @Override
        public long getContentLength() {
            return -1;
        }

        @Override
        public DirectUtf8Sequence getContentType() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getHeader(Utf8Sequence name) {
            for (int i = 0; i < headerNames.size(); i++) {
                if (name.toString().equalsIgnoreCase(headerNames.get(i).toString())) {
                    return headerValues.get(i);
                }
            }
            return null;
        }

        @Override
        public ObjList<? extends Utf8Sequence> getHeaderNames() {
            return headerNames;
        }

        @Override
        public DirectUtf8Sequence getMethod() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getMethodLine() {
            return null;
        }

        @Override
        public @Nullable DirectUtf8String getQuery() {
            return null;
        }

        @Override
        public long getStatementTimeout() {
            return 0;
        }

        @Override
        public DirectUtf8String getUrl() {
            return null;
        }

        @Override
        public DirectUtf8Sequence getUrlParam(Utf8Sequence name) {
            for (int i = 0; i < urlParamNames.size(); i++) {
                if (name.toString().equals(urlParamNames.get(i).toString())) {
                    return urlParamValues.get(i);
                }
            }
            return null;
        }

        @Override
        public boolean isGetRequest() {
            return false;
        }

        @Override
        public boolean isPostRequest() {
            return false;
        }

        @Override
        public boolean isPutRequest() {
            return false;
        }

        void setHeader(String name, String value) {
            DirectUtf8String directValue = allocate(value);
            for (int i = 0; i < headerNames.size(); i++) {
                if (name.equalsIgnoreCase(headerNames.get(i).toString())) {
                    headerValues.set(i, directValue);
                    return;
                }
            }
            headerNames.add(new Utf8String(name));
            headerValues.add(directValue);
        }

        void setUrlParam(String name, String value) {
            DirectUtf8String directValue = allocate(value);
            for (int i = 0; i < urlParamNames.size(); i++) {
                if (name.equals(urlParamNames.get(i).toString())) {
                    urlParamValues.set(i, directValue);
                    return;
                }
            }
            urlParamNames.add(new Utf8String(name));
            urlParamValues.add(directValue);
        }

        private DirectUtf8String allocate(String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            long ptr = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < bytes.length; i++) {
                Unsafe.putByte(ptr + i, bytes[i]);
            }
            allocatedMemory.add(ptr);
            allocatedMemory.add((long) bytes.length);
            return new DirectUtf8String().of(ptr, ptr + bytes.length);
        }
    }

    private static class MockRawSocket implements HttpRawSocket {
        private final long bufferAddress;
        private final int bufferSize;
        private int sendCallCount;
        private int sentSize;
        private int throwDisconnectedOnCall = -1;

        private MockRawSocket(long bufferAddress, int bufferSize) {
            this.bufferAddress = bufferAddress;
            this.bufferSize = bufferSize;
        }

        @Override
        public long getBufferAddress() {
            return bufferAddress;
        }

        @Override
        public int getBufferSize() {
            return bufferSize;
        }

        @Override
        public void send(int size) throws PeerDisconnectedException {
            sendCallCount++;
            if (sendCallCount == throwDisconnectedOnCall) {
                throw PeerDisconnectedException.INSTANCE;
            }
            sentSize = size;
        }

        void reset() {
            sendCallCount = 0;
            sentSize = 0;
        }
    }

    private static final class OwnerRecordingSecurityContext extends AllowAllSecurityContext {
        private final String refusal;
        private String owner;

        private OwnerRecordingSecurityContext(@Nullable String refusal) {
            this.refusal = refusal;
        }

        @Override
        public void setAutoCreateOwner(@NotNull CharSequence ownerName) {
            if (refusal != null) {
                throw CairoException.authorization().put(refusal);
            }
            owner = Chars.toString(ownerName);
        }
    }

    private static class TestableContext extends HttpConnectionContext {
        private final MockRawSocket rawSocket;
        private final MockHttpRequestHeader requestHeader;
        private SecurityContext securityContext;
        private boolean switchProtocolCalled;

        private TestableContext(
                HttpFullFatServerConfiguration config,
                MockHttpRequestHeader requestHeader,
                MockRawSocket rawSocket
        ) {
            super(config, PlainSocketFactory.INSTANCE);
            this.requestHeader = requestHeader;
            this.rawSocket = rawSocket;
        }

        @Override
        public HttpRawSocket getRawResponseSocket() {
            return rawSocket;
        }

        @Override
        public HttpRequestHeader getRequestHeader() {
            return requestHeader;
        }

        @Override
        public SecurityContext getSecurityContext() {
            return securityContext != null ? securityContext : super.getSecurityContext();
        }

        @Override
        public void switchProtocol() {
            switchProtocolCalled = true;
        }

        MockRawSocket getMockRawSocket() {
            return rawSocket;
        }

        boolean isSwitchProtocolCalled() {
            return switchProtocolCalled;
        }
    }
}
