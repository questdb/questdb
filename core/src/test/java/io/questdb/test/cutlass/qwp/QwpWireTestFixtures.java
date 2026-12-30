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

package io.questdb.test.cutlass.qwp;

import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.cutlass.qwp.websocket.WebSocketOpcode;
import org.junit.Assert;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;

/**
 * Raw-wire building blocks for QWP tests that must drive the WebSocket byte
 * stream directly (e.g. disconnect-while-parked scenarios that a managed
 * client's close-during-execute contract forbids, or browser-shaped upgrades
 * that carry cookies a managed client will not send).
 * <p>
 * Public because the Enterprise test tree drives the same wire from
 * {@code com.questdb.acl} and {@code com.questdb.cutlass.tls}; keep every
 * helper here rather than re-deriving the byte layouts per module.
 */
public final class QwpWireTestFixtures {
    /**
     * Minimal server.conf for live browser-origin tests: an ephemeral HTTP port
     * and no other listeners.
     */
    public static final String QWP_ORIGINS_TEST_BOOT_CONFIG = """
            http.bind.to=127.0.0.1:0
            http.min.enabled=false
            pg.enabled=false
            line.tcp.enabled=false
            """;
    /**
     * RFC 6455 handshake nonce. A public protocol value, not a secret. This
     * repository exempts it through the blanket {@code (^|/)src/test/} path
     * allowlist in its own {@code .gitleaks.toml}; the enterprise repository,
     * which scans its test sources, carries a per-value
     * {@code generic-api-key} allowlist entry for it instead.
     */
    public static final String WEBSOCKET_KEY = "AQIDBAUGBwgJCgsMDQ4PEA==";

    private QwpWireTestFixtures() {
    }

    /**
     * Asserts that a browser upgrade carrying a
     * {@code questdb.qwp.authorization.*} credential switched protocols, and
     * that its 101 selects {@code questdb.qwp.v1}, the dialect the browser
     * offers alongside the credential. The 101 must not echo the credential
     * back, and must not set a cookie, because a credential upgrade never
     * creates or rotates a session.
     */
    public static void assertCredentialUpgradeSwitched(String response) {
        Assert.assertTrue(response, response.startsWith("HTTP/1.1 101"));
        Assert.assertTrue(response, response.contains("\r\nSec-WebSocket-Protocol: questdb.qwp.v1\r\n"));
        Assert.assertFalse(response, response.contains("Set-Cookie:"));
        Assert.assertFalse(response, response.contains("authorization."));
    }

    /**
     * Sends a browser upgrade without a subprotocol offer from {@code origin} to
     * {@code localhost:port} and asserts it switches protocols, or, when the
     * Origin is not allowed, is rejected by the Origin check.
     */
    public static void assertQwpBrowserUpgrade(int port, String path, String origin, boolean isAllowed) throws Exception {
        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(5_000);
            String request = browserUpgradeRequestWithOrigin(path, "localhost:" + port, origin, "");
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            String response = readHttpHeaders(socket.getInputStream());
            Assert.assertTrue("unexpected QWP response for " + origin + " on " + path + ": " + response,
                    response.startsWith(isAllowed ? "HTTP/1.1 101 Switching Protocols" : "HTTP/1.1 400 Bad Request"));
        }
    }

    /**
     * Asserts that {@code message} is a well-formed QWP v1 message whose first
     * payload byte is {@code expectedKind}, including that the header's declared
     * payload length matches the bytes actually present.
     */
    public static void assertQwpMessageKind(byte[] message, byte expectedKind) {
        assertQwpMessageKind(message, expectedKind, QwpConstants.VERSION);
    }

    /**
     * As {@link #assertQwpMessageKind(byte[], byte)}, for a message of a
     * connection that negotiated {@code expectedVersion}.
     */
    public static void assertQwpMessageKind(byte[] message, byte expectedKind, byte expectedVersion) {
        Assert.assertTrue("QWP message is too short", message.length > QwpConstants.HEADER_SIZE);
        ByteBuffer header = ByteBuffer.wrap(message).order(ByteOrder.LITTLE_ENDIAN);
        Assert.assertEquals(QwpConstants.MAGIC_MESSAGE, header.getInt(QwpConstants.HEADER_OFFSET_MAGIC));
        Assert.assertEquals(expectedVersion, message[QwpConstants.HEADER_OFFSET_VERSION]);
        Assert.assertEquals(
                message.length - QwpConstants.HEADER_SIZE,
                header.getInt(QwpConstants.HEADER_OFFSET_PAYLOAD_LENGTH)
        );
        Assert.assertEquals(expectedKind, message[QwpConstants.HEADER_SIZE]);
    }

    /**
     * Returns the Sec-WebSocket-Protocol offer a browser client sends to
     * authenticate a QWP WebSocket: questdb.qwp.v1 plus the credential
     * subprotocol carrying {@code authorizationValue}.
     */
    public static String browserCredentialOffer(String authorizationValue) {
        return "questdb.qwp.v1, " + browserCredentialProtocol(authorizationValue);
    }

    /**
     * Returns the credential subprotocol for an HTTP Authorization value, which
     * a browser client sends unpadded base64url-encoded.
     */
    public static String browserCredentialProtocol(String authorizationValue) {
        return "questdb.qwp.authorization." + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(authorizationValue.getBytes(StandardCharsets.US_ASCII));
    }

    /**
     * Sends a browser upgrade from {@code origin} to {@code localhost:port} that
     * offers {@code protocols} and adds {@code extraHeaders}, and returns the
     * response headers.
     */
    public static String browserCredentialUpgrade(int port, String path, String origin, String protocols, String extraHeaders) throws Exception {
        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(5_000);
            String request = browserUpgradeRequestWithOrigin(
                    path, "localhost:" + port, origin,
                    "Sec-WebSocket-Protocol: " + protocols + "\r\n" + extraHeaders);
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            return readHttpHeaders(socket.getInputStream());
        }
    }

    /**
     * Builds a browser-shaped WebSocket upgrade request: a real browser always
     * sends {@code Origin} and cannot attach {@code X-QWP-*} headers, so every
     * QWP browser test drives this exact shape.
     *
     * @param authority    value for {@code Host}, and the authority the
     *                     {@code Origin} is built from, so the request is
     *                     same-origin by construction
     * @param originScheme {@code http} or {@code https}
     * @param extraHeaders already-formatted {@code Name: value\r\n} lines
     *                     (cookies, credentials), or empty for none
     */
    public static String browserUpgradeRequest(String path, String authority, String originScheme, String extraHeaders) {
        return browserUpgradeRequestWithOrigin(path, authority, originScheme + "://" + authority, extraHeaders);
    }

    public static String browserUpgradeRequestWithOrigin(String path, String authority, String origin, String extraHeaders) {
        return "GET " + path + " HTTP/1.1\r\n"
                + "Host: " + authority + "\r\n"
                + "Origin: " + origin + "\r\n"
                + "Upgrade: websocket\r\n"
                + "Connection: Upgrade\r\n"
                + "Sec-WebSocket-Key: " + WEBSOCKET_KEY + "\r\n"
                + "Sec-WebSocket-Version: 13\r\n"
                + extraHeaders
                + "\r\n";
    }

    /**
     * msg_kind(1) + request_id(8 LE): asks the server to cancel the query of request_id.
     */
    public static byte[] buildCancelFrame(long requestId) {
        byte[] p = new byte[1 + 8];
        p[0] = QwpEgressMsgKind.CANCEL;
        for (int s = 0; s < 8; s++) {
            p[1 + s] = (byte) (requestId >>> (8 * s));
        }
        return p;
    }

    /**
     * msg_kind(1) + request_id(8 LE) + additional_bytes(varint).
     */
    public static byte[] buildCreditFrame(long requestId, long additionalBytes) {
        byte[] p = new byte[1 + 8 + 10];
        int i = 0;
        p[i++] = QwpEgressMsgKind.CREDIT;
        for (int s = 0; s < 8; s++) {
            p[i++] = (byte) (requestId >>> (8 * s));
        }
        i = QwpVarint.encode(p, i, additionalBytes);
        return Arrays.copyOf(p, i);
    }

    public static byte[] buildQueryRequest(long requestId, String sql) {
        return buildQueryRequest(requestId, sql, 0);
    }

    /**
     * msg_kind(1) + request_id(8 LE) + sql_len(varint) + sql + initial_credit(varint,
     * 0 = unbounded) + bind_count(0).
     */
    public static byte[] buildQueryRequest(long requestId, String sql, long initialCredit) {
        return buildQueryRequest(requestId, sql, initialCredit, 0, 0, 0);
    }

    /**
     * msg_kind(1) + request_id(8 LE) + sql_len(varint) + sql + initial_credit(varint,
     * 0 = unbounded) + bind_count(varint) and a LONG bind per {@code longBinds}
     * value, then, when {@code queryFlags} is not 0, the {@code query_flags}
     * varint and the fields its bits call for: {@code skipRows} with
     * {@link QwpEgressMsgKind#QUERY_FLAG_SKIP_ROWS}, then {@code maxRows} with
     * {@link QwpEgressMsgKind#QUERY_FLAG_MAX_ROWS}, then an empty service
     * account with {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}, then
     * empty variables with {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES}.
     */
    public static byte[] buildQueryRequest(
            long requestId,
            String sql,
            long initialCredit,
            long queryFlags,
            long skipRows,
            long maxRows,
            long... longBinds
    ) {
        return buildQueryRequest(requestId, sql, initialCredit, queryFlags, skipRows, maxRows, "", longBinds);
    }

    /**
     * As {@link #buildQueryRequest(long, String, long, long, long, long, long...)},
     * with {@code serviceAccount} as the service account that
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT} names: its UTF-8 length
     * as a varint, then its UTF-8 bytes.
     */
    public static byte[] buildQueryRequest(
            long requestId,
            String sql,
            long initialCredit,
            long queryFlags,
            long skipRows,
            long maxRows,
            String serviceAccount,
            long... longBinds
    ) {
        return buildQueryRequest(requestId, sql, initialCredit, queryFlags, skipRows, maxRows, serviceAccount, "", longBinds);
    }

    /**
     * As {@link #buildQueryRequest(long, String, long, long, long, long, String, long...)},
     * with {@code variables} as the variables that
     * {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES} declares, behind the service
     * account: their UTF-8 length as a varint, then their UTF-8 bytes.
     */
    public static byte[] buildQueryRequest(
            long requestId,
            String sql,
            long initialCredit,
            long queryFlags,
            long skipRows,
            long maxRows,
            String serviceAccount,
            String variables,
            long... longBinds
    ) {
        final byte[] sqlBytes = sql.getBytes(StandardCharsets.UTF_8);
        final byte[] accountBytes = serviceAccount.getBytes(StandardCharsets.UTF_8);
        final byte[] variablesBytes = variables.getBytes(StandardCharsets.UTF_8);
        final byte[] p = new byte[1 + 8 + 10 + sqlBytes.length + 10 + 10 + longBinds.length * 10 + 40
                + accountBytes.length + variablesBytes.length];
        int i = 0;
        p[i++] = QwpEgressMsgKind.QUERY_REQUEST;
        for (int s = 0; s < 8; s++) {
            p[i++] = (byte) (requestId >>> (8 * s));
        }
        i = QwpVarint.encode(p, i, sqlBytes.length);
        System.arraycopy(sqlBytes, 0, p, i, sqlBytes.length);
        i += sqlBytes.length;
        i = QwpVarint.encode(p, i, initialCredit);
        i = QwpVarint.encode(p, i, longBinds.length);
        for (long bind : longBinds) {
            // type, null_flag 0, the value
            p[i++] = QwpConstants.TYPE_LONG;
            p[i++] = 0;
            for (int s = 0; s < 8; s++) {
                p[i++] = (byte) (bind >>> (8 * s));
            }
        }
        if (queryFlags != 0) {
            i = QwpVarint.encode(p, i, queryFlags);
            if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS) != 0) {
                i = QwpVarint.encode(p, i, skipRows);
            }
            if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS) != 0) {
                i = QwpVarint.encode(p, i, maxRows);
            }
            if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) != 0) {
                i = QwpVarint.encode(p, i, accountBytes.length);
                System.arraycopy(accountBytes, 0, p, i, accountBytes.length);
                i += accountBytes.length;
            }
            if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_VARIABLES) != 0) {
                i = QwpVarint.encode(p, i, variablesBytes.length);
                System.arraycopy(variablesBytes, 0, p, i, variablesBytes.length);
                i += variablesBytes.length;
            }
        }
        return Arrays.copyOf(p, i);
    }

    /**
     * Builds the exact v1 durable-ack poll control frame: a bare header with
     * {@link QwpConstants#FLAG_DURABLE_ACK_POLL} set, no tables and no
     * payload. {@code QwpMessageHeader.isDurableAckPoll} recognises this shape
     * and nothing else, so a test that hand-rolls a near-miss silently stops
     * exercising the poll path.
     */
    public static byte[] durableAckPollMessage() {
        byte[] message = new byte[QwpConstants.HEADER_SIZE];
        message[0] = 'Q';
        message[1] = 'W';
        message[2] = 'P';
        message[3] = '1';
        message[QwpConstants.HEADER_OFFSET_VERSION] = QwpConstants.VERSION;
        message[QwpConstants.HEADER_OFFSET_FLAGS] = QwpConstants.FLAG_DURABLE_ACK_POLL;
        return message;
    }

    /**
     * Builds a complete single-row QWP ingress message for a table shaped
     * {@code (value long, ts timestamp) timestamp(ts)}: header + one table
     * block carrying one {@code value} column and the designated timestamp,
     * which is written with an empty column name per the v1 layout.
     */
    public static byte[] encodeSingleLongRow(String tableName, long value, long timestampMicros) {
        byte[] tableNameBytes = tableName.getBytes(StandardCharsets.UTF_8);
        byte[] valueColumnName = "value".getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[64 + tableNameBytes.length + valueColumnName.length];
        int i = 0;
        i = QwpVarint.encode(payload, i, tableNameBytes.length);
        System.arraycopy(tableNameBytes, 0, payload, i, tableNameBytes.length);
        i += tableNameBytes.length;
        i = QwpVarint.encode(payload, i, 1); // row count
        i = QwpVarint.encode(payload, i, 2); // column count
        i = QwpVarint.encode(payload, i, valueColumnName.length);
        System.arraycopy(valueColumnName, 0, payload, i, valueColumnName.length);
        i += valueColumnName.length;
        payload[i++] = QwpConstants.TYPE_LONG;
        i = QwpVarint.encode(payload, i, 0); // designated timestamp has an empty column name
        payload[i++] = QwpConstants.TYPE_TIMESTAMP;
        ByteBuffer payloadBuffer = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        payload[i++] = 0; // value column has no nulls
        payloadBuffer.putLong(i, value);
        i += Long.BYTES;
        payload[i++] = 0; // timestamp column has no nulls
        payload[i++] = 0; // uncompressed timestamp encoding
        payloadBuffer.putLong(i, timestampMicros);
        i += Long.BYTES;

        byte[] message = new byte[QwpConstants.HEADER_SIZE + i];
        ByteBuffer messageBuffer = ByteBuffer.wrap(message).order(ByteOrder.LITTLE_ENDIAN);
        messageBuffer.putInt(QwpConstants.HEADER_OFFSET_MAGIC, QwpConstants.MAGIC_MESSAGE);
        message[QwpConstants.HEADER_OFFSET_VERSION] = QwpConstants.VERSION;
        message[QwpConstants.HEADER_OFFSET_FLAGS] = QwpConstants.FLAG_GORILLA;
        message[QwpConstants.HEADER_OFFSET_TABLE_COUNT] = 1;
        messageBuffer.putInt(QwpConstants.HEADER_OFFSET_PAYLOAD_LENGTH, i);
        System.arraycopy(payload, 0, message, QwpConstants.HEADER_SIZE, i);
        return message;
    }

    /**
     * Sends one HTTP request and reads exactly one response off the same socket, so the caller can
     * keep using the connection afterwards. That holds for the two reply shapes the ILP {@code /write}
     * endpoint produces: the bodiless 204 of a successful write, and the chunked body every error
     * carries. A reply this cannot frame fails here with the header block quoted, rather than leaving
     * unread bytes that would desynchronise the next exchange on this connection. A server-side
     * disconnect surfaces as a failure rather than a silent pass, which is what makes "the requests
     * shared one connection" an assertion and not an assumption.
     */
    public static String exchange(OutputStream out, InputStream in, String request) throws Exception {
        out.write(request.getBytes(StandardCharsets.UTF_8));
        out.flush();

        final String headers = readHttpHeaders(in);
        Assert.assertFalse("server closed the connection before replying", headers.isEmpty());
        if (!headers.contains("Transfer-Encoding: chunked")) {
            // the 204 carries no body, so the response ends at the header boundary
            Assert.assertTrue(
                    "reply is neither chunked nor a bodiless 204, so this connection cannot be reused: <<<" + headers + ">>>",
                    headers.startsWith("HTTP/1.1 204")
            );
            return headers;
        }
        return headers + readChunkedBody(in, headers);
    }

    /**
     * Sends a GET of {@code select 1} to {@code /exec} on {@code localhost:port}
     * that carries the given header lines, each ending with CRLF, and returns
     * the status line of the response, as {@link #statusLine(int, String)} does.
     */
    public static String execStatusLine(int port, String headers) throws Exception {
        return statusLine(port, "GET /exec?query=select%201 HTTP/1.1\r\n" + headers + "Connection: close\r\n\r\n");
    }

    /**
     * Wraps {@code payload} in a masked client-to-server frame (FIN set) of the given
     * opcode. Client frames must be masked per RFC 6455.
     */
    public static byte[] maskedFrame(int opcode, byte[] payload) {
        byte[] maskKey = {0x12, 0x34, 0x56, 0x78};
        int payloadLen = payload.length;
        int headerLen = (payloadLen <= 125) ? 6 : (payloadLen <= 65_535) ? 8 : 14;
        byte[] frame = new byte[headerLen + payloadLen];
        int offset = 0;
        frame[offset++] = (byte) (0x80 | (opcode & 0x0F));
        if (payloadLen <= 125) {
            frame[offset++] = (byte) (0x80 | payloadLen);
        } else if (payloadLen <= 65_535) {
            frame[offset++] = (byte) (0x80 | 126);
            frame[offset++] = (byte) ((payloadLen >> 8) & 0xFF);
            frame[offset++] = (byte) (payloadLen & 0xFF);
        } else {
            frame[offset++] = (byte) (0x80 | 127);
            for (int b = 7; b >= 0; b--) {
                frame[offset++] = (byte) (((long) payloadLen >> (b * 8)) & 0xFF);
            }
        }
        System.arraycopy(maskKey, 0, frame, offset, 4);
        offset += 4;
        for (int b = 0; b < payloadLen; b++) {
            frame[offset + b] = (byte) (payload[b] ^ maskKey[b % 4]);
        }
        return frame;
    }

    /**
     * Performs the WebSocket upgrade against the egress read endpoint and reads
     * exactly up to the {@code \r\n\r\n} header boundary, leaving any pushed QWP
     * frames (SERVER_INFO first) unconsumed in the stream.
     */
    public static void performReadHandshake(Socket socket) throws Exception {
        performReadHandshake(socket, "");
    }

    /**
     * Upgrades the read endpoint with an optional query string, so a test can
     * drive the browser-only URL carriers a browser WebSocket must use in
     * place of the {@code X-QWP-*} headers it cannot set.
     *
     * @param query leading {@code ?} included, or empty for none
     */
    public static void performReadHandshake(Socket socket, String query) throws Exception {
        performReadHandshake(socket, query, "");
    }

    /**
     * Upgrades the read endpoint with an optional query string and optional
     * extra request headers, so a test can drive both carriers of one
     * capability at once: the URL parameter a browser must use, and the
     * {@code X-QWP-*} header a reverse proxy in front of it could inject.
     *
     * @param query        leading {@code ?} included, or empty for none
     * @param extraHeaders already-formatted {@code Name: value\r\n} lines, or
     *                     empty for none
     * @return the response up to and including the {@code \r\n\r\n} header
     * boundary; pushed WebSocket frames stay unconsumed in the stream
     */
    public static String performReadHandshake(Socket socket, String query, String extraHeaders) throws Exception {
        return performHandshake(socket, "/read/v1", query, extraHeaders);
    }

    /**
     * Upgrades the write endpoint with an optional query string. The ingress
     * counterpart of {@link #performReadHandshake(Socket, String)}, for the
     * browser-only URL carriers a browser WebSocket must use in place of the
     * {@code X-QWP-*} headers it cannot set.
     *
     * @param query leading {@code ?} included, or empty for none
     */
    public static void performWriteHandshake(Socket socket, String query) throws Exception {
        performWriteHandshake(socket, query, "");
    }

    /**
     * Upgrades the write endpoint with an optional query string and optional
     * extra request headers, and returns the response headers so the caller
     * can assert what the 101 negotiated. A browser opts into durable ACK only
     * through {@code Sec-WebSocket-Protocol}, the one upgrade header its
     * WebSocket API lets it set, and fails the whole connection unless the 101
     * echoes the token it offered.
     *
     * @param query        leading {@code ?} included, or empty for none
     * @param extraHeaders already-formatted {@code Name: value\r\n} lines, or
     *                     empty for none
     * @return the response up to and including the {@code \r\n\r\n} header
     * boundary; pushed WebSocket frames stay unconsumed in the stream
     */
    public static String performWriteHandshake(Socket socket, String query, String extraHeaders) throws Exception {
        return performHandshake(socket, "/write/v4", query, extraHeaders);
    }

    /**
     * Reads one chunked HTTP body off {@code in} and leaves the stream on the
     * byte after its terminating chunk, so a keep-alive caller can issue the
     * next request on the same socket. {@code response} is the already-read
     * header block, quoted in the failure messages.
     * <p>
     * Plain HTTP rather than QWP, and lives here for the same reason
     * {@link #readHttpHeaders} does: both the QWP upgrade-refusal tests and the
     * ILP-over-HTTP tests in either module read this reply shape off a raw
     * socket, and a second copy is how the two drift apart on chunk framing.
     */
    public static String readChunkedBody(InputStream in, String response) throws Exception {
        StringBuilder body = new StringBuilder();
        for (; ; ) {
            int size = readChunkSize(in, response);
            if (size == 0) {
                readCrLf(in, response);
                return body.toString();
            }
            byte[] chunk = in.readNBytes(size);
            Assert.assertEquals("truncated HTTP chunk in the response body", size, chunk.length);
            body.append(new String(chunk, StandardCharsets.UTF_8));
            readCrLf(in, response);
        }
    }

    /**
     * Reads an HTTP response up to and including the {@code \r\n\r\n} header
     * boundary and returns it as US-ASCII, leaving the body -- or, on a
     * successful upgrade, the pushed WebSocket frames -- unconsumed in the
     * stream.
     * <p>
     * A stream that ends early returns what arrived rather than failing here:
     * the caller's assertion on the status line reports the truncated response,
     * which localises a rejected or half-written upgrade better than an
     * end-of-stream failure inside this helper would. The 16 KiB ceiling bounds
     * a server that never terminates the header block.
     */
    public static String readHttpHeaders(InputStream in) throws Exception {
        ByteArrayOutputStream headers = new ByteArrayOutputStream();
        int matched = 0;
        while (headers.size() < 16_384 && matched < 4) {
            int value = in.read();
            if (value < 0) {
                break;
            }
            headers.write(value);
            if (value == (matched == 0 || matched == 2 ? '\r' : '\n')) {
                matched++;
            } else {
                matched = value == '\r' ? 1 : 0;
            }
        }
        return headers.toString(StandardCharsets.US_ASCII);
    }

    /**
     * Runs a statement that answers with a row, on a connection of its own, with a CANCEL of it in the same
     * write, and returns the RESULT_BATCH that carries the row. A statement that has taken effect answers so
     * whatever the client sends meanwhile; any other answer, such as the QUERY_ERROR of a cancelled query,
     * fails.
     *
     * @param extraHeaders header lines of the upgrade request, each with its CRLF, such as an Authorization
     */
    public static byte[] readRowOfCancelledStatement(int port, String extraHeaders, String sql) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(120_000);
            performReadHandshake(socket, "", extraHeaders);
            final InputStream in = socket.getInputStream();
            assertQwpMessageKind(readServerFrame(in), QwpEgressMsgKind.SERVER_INFO);
            final ByteArrayOutputStream frames = new ByteArrayOutputStream();
            frames.write(maskedFrame(WebSocketOpcode.BINARY, buildQueryRequest(1, sql)));
            frames.write(maskedFrame(WebSocketOpcode.BINARY, buildCancelFrame(1)));
            frames.writeTo(socket.getOutputStream());
            final byte[] batch = readServerFrame(in);
            assertQwpMessageKind(batch, QwpEgressMsgKind.RESULT_BATCH);
            assertQwpMessageKind(readServerFrame(in), QwpEgressMsgKind.RESULT_END);
            return batch;
        }
    }

    /**
     * Reads one unmasked server-to-client WebSocket frame and returns its payload.
     * Blocks until the frame is fully received (bounded by the socket's SO_TIMEOUT).
     */
    public static byte[] readServerFrame(InputStream in) throws Exception {
        int b0 = readByte(in);
        Assert.assertNotEquals("unexpected fragmented server frame", 0, b0 & 0x80);
        Assert.assertEquals("server must reply with a BINARY frame, not opcode 0x" + Integer.toHexString(b0 & 0x0F),
                WebSocketOpcode.BINARY, b0 & 0x0F);
        int b1 = readByte(in);
        Assert.assertEquals("server frames must not be masked", 0, b1 & 0x80);
        long payloadLen = b1 & 0x7F;
        if (payloadLen == 126) {
            payloadLen = ((long) readByte(in) << 8) | readByte(in);
        } else if (payloadLen == 127) {
            payloadLen = 0;
            for (int i = 0; i < 8; i++) {
                payloadLen = (payloadLen << 8) | readByte(in);
            }
        }
        Assert.assertTrue("unreasonable server frame size: " + payloadLen, payloadLen >= 0 && payloadLen < (1 << 26));
        byte[] payload = new byte[(int) payloadLen];
        int read = 0;
        while (read < payload.length) {
            int n = in.read(payload, read, payload.length - read);
            Assert.assertNotEquals("unexpected end of stream inside a server frame", -1, n);
            read += n;
        }
        return payload;
    }

    /**
     * Sends the raw {@code request} to {@code localhost:port} on a connection of
     * its own and returns the status line of the response, or whatever arrived
     * when the server closed the connection before sending a whole one.
     */
    public static String statusLine(int port, String request) throws Exception {
        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(5_000);
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            final String response = readHttpHeaders(socket.getInputStream());
            final int statusLineEnd = response.indexOf("\r\n");
            return statusLineEnd < 0 ? response : response.substring(0, statusLineEnd);
        }
    }

    private static String performHandshake(Socket socket, String path, String query, String extraHeaders) throws Exception {
        OutputStream out = socket.getOutputStream();
        InputStream in = socket.getInputStream();

        String request = "GET " + path + query + " HTTP/1.1\r\n" +
                "Host: localhost\r\n" +
                "Upgrade: websocket\r\n" +
                "Connection: Upgrade\r\n" +
                "Sec-WebSocket-Key: " + WEBSOCKET_KEY + "\r\n" +
                "Sec-WebSocket-Version: 13\r\n" +
                extraHeaders +
                "\r\n";
        out.write(request.getBytes(StandardCharsets.UTF_8));
        out.flush();

        String response = readHttpHeaders(in);
        Assert.assertTrue(
                "Expected 101 Switching Protocols, got: <<<" + response + ">>>",
                response.startsWith("HTTP/1.1 101")
        );
        return response;
    }

    private static int readByte(InputStream in) throws Exception {
        int b = in.read();
        Assert.assertNotEquals("unexpected end of stream while reading a server frame", -1, b);
        return b;
    }

    /**
     * Reads one chunk-size line, rejecting the first byte that cannot belong to
     * one. This fails immediately instead of blocking until the socket timeout,
     * and for the QWP callers it is also the protocol-switch detector: a
     * switched connection puts a WebSocket frame here, whose first byte is
     * {@code 0x82} and therefore not a hex digit.
     * <p>
     * A {@code ;}-delimited chunk extension is discarded: no QuestDB endpoint
     * emits one today, but it is legal HTTP and parsing it as part of the size
     * would fail confusingly if one ever appeared.
     */
    private static int readChunkSize(InputStream in, String response) throws Exception {
        StringBuilder line = new StringBuilder();
        int value;
        while ((value = in.read()) >= 0) {
            if (value == '\n') {
                Assert.assertFalse("empty HTTP chunk size line: <<<" + response + ">>>", line.isEmpty());
                return Integer.parseInt(line.toString(), 16);
            }
            if (value == '\r') {
                continue;
            }
            if (value == ';') {
                // chunk extension: skip to the end of the line
                while ((value = in.read()) >= 0 && value != '\n') {
                    // discard
                }
                Assert.assertFalse("empty HTTP chunk size line: <<<" + response + ">>>", line.isEmpty());
                return Integer.parseInt(line.toString(), 16);
            }
            if (Character.digit((char) value, 16) < 0) {
                throw new AssertionError(
                        "expected an HTTP chunk size after the response headers, got byte 0x"
                                + Integer.toHexString(value)
                                + " -- this is not a chunk size byte, so the peer did not send a chunked"
                                + " HTTP body; after a QWP upgrade that is what a connection switched to"
                                + " WebSocket looks like: <<<" + response + ">>>"
                );
            }
            line.append((char) value);
        }
        throw new AssertionError(
                "the response body ended before its terminating chunk: <<<" + response + ">>>"
        );
    }

    private static void readCrLf(InputStream in, String response) throws Exception {
        byte[] crLf = in.readNBytes(2);
        Assert.assertEquals(
                "the response body is not well-formed chunked HTTP: <<<" + response + ">>>",
                2,
                crLf.length
        );
    }
}
