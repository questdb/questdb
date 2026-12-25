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

package io.questdb.cutlass.qwp.server;

import io.questdb.cairo.CairoEngine;
import io.questdb.cutlass.http.BrowserAllowedOrigins;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpConstants;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpRequestHandler;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpRequestProcessor;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.std.FiberLocal;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.TestOnly;

import java.nio.charset.StandardCharsets;
import java.security.DigestException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/**
 * HTTP request handler for QWP v1 WebSocket connections.
 * <p>
 * This handler detects WebSocket upgrade requests and returns an appropriate
 * processor to handle the WebSocket protocol upgrade and subsequent communication.
 */
public class QwpIngressHttpProcessor implements HttpRequestHandler {

    // Names the rule rather than the header: an operator who hits it is almost
    // always behind a proxy that rewrote or dropped the port from Host, or one
    // that terminates TLS without browser.tls.termination.enabled. The
    // handshake answers 400 with this text. HttpConnectionContext also logs it as
    // the reason when it answers a cross-origin upgrade with 401 before the
    // handshake runs, because the upgrade did not authenticate with the
    // credential subprotocol.
    public static final String ERROR_CROSS_ORIGIN_NOT_ALLOWED = "Origin is not same-origin with Host on QWP WebSocket";
    public static final Utf8String HEADER_CONNECTION = new Utf8String("Connection");
    public static final Utf8String HEADER_SEC_WEBSOCKET_KEY = new Utf8String("Sec-WebSocket-Key");
    public static final Utf8String HEADER_SEC_WEBSOCKET_PROTOCOL = new Utf8String("Sec-WebSocket-Protocol");
    public static final Utf8String HEADER_SEC_WEBSOCKET_VERSION = new Utf8String("Sec-WebSocket-Version");
    // Header names (case-insensitive)
    public static final Utf8String HEADER_UPGRADE = new Utf8String("Upgrade");
    // Expected value for HEADER_X_QWP_REQUEST_SCHEMA to enable schema control; compared case-insensitively.
    public static final Utf8String HEADER_VALUE_SCHEMA_ENABLED = new Utf8String("true");
    // QWP version negotiation headers
    public static final Utf8String HEADER_X_QWP_ACCEPT_ENCODING = new Utf8String("X-QWP-Accept-Encoding");
    public static final Utf8String HEADER_X_QWP_CLIENT_ID = new Utf8String("X-QWP-Client-Id");
    public static final Utf8String HEADER_X_QWP_MANAGED_BINDING = new Utf8String(QwpManagedUpgradeValidator.HEADER_BINDING);
    public static final Utf8String HEADER_X_QWP_MANAGED_FORMAT = new Utf8String(QwpManagedUpgradeValidator.HEADER_FORMAT);
    public static final Utf8String HEADER_X_QWP_MAX_BATCH_ROWS = new Utf8String("X-QWP-Max-Batch-Rows");
    public static final Utf8String HEADER_X_QWP_MAX_VERSION = new Utf8String("X-QWP-Max-Version");
    // Names the owner of the tables and columns the connection auto-creates, as percent-encoded UTF-8, see
    // SecurityContext.setAutoCreateOwner(). The 101 response echoes the accepted owner in the same header,
    // in the canonical encoding of encodeOwnedBy(), so a client can tell apart a server that ignored it.
    public static final Utf8String HEADER_X_QWP_OWNED_BY = new Utf8String("X-QWP-Owned-By");
    // Client opt-in for STATUS_DURABLE_ACK frames. Value "true" (case-insensitive) enables.
    // Any other value, or header absent, leaves the feature disabled for this connection.
    public static final Utf8String HEADER_X_QWP_REQUEST_DURABLE_ACK = new Utf8String("X-QWP-Request-Durable-Ack");
    public static final Utf8String HEADER_X_QWP_REQUEST_SCHEMA = new Utf8String("X-QWP-Request-Schema");
    // These values are NOT delivered verbatim like their header counterparts:
    // HttpHeaderParser.urlDecode re-keys a parameter on every unescaped '=', so
    // a value carrying one (qwp_accept_encoding=zstd;level=5) loses its key
    // entirely and reads as absent. Clients must percent-encode the value; see
    // QwpEgressUpgradeProcessor.negotiateAcceptEncoding.
    public static final Utf8String URL_PARAM_QWP_ACCEPT_ENCODING = new Utf8String("qwp_accept_encoding");
    public static final Utf8String URL_PARAM_QWP_BROWSER_HANDSHAKE = new Utf8String("qwp_browser_handshake");
    public static final Utf8String URL_PARAM_QWP_MAX_BATCH_ROWS = new Utf8String("qwp_max_batch_rows");
    // Browser carrier of HEADER_X_QWP_OWNED_BY, consulted only when the header is absent. Percent-encoded
    // like any URL parameter, which the HTTP parser decodes.
    public static final Utf8String URL_PARAM_QWP_OWNED_BY = new Utf8String("qwp_owned_by");
    // Header values
    public static final Utf8String VALUE_WEBSOCKET = new Utf8String("websocket");
    /**
     * The WebSocket magic GUID used in the Sec-WebSocket-Accept calculation.
     */
    public static final String WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    // Browser-safe durable-ack opt-in and confirmation. Browser JavaScript can
    // offer and inspect WebSocket subprotocols but cannot set/read X-QWP-* headers.
    public static final Utf8String WEBSOCKET_PROTOCOL_QWP_DURABLE_ACK = new Utf8String("questdb.qwp.durable-ack.v1");
    public static final Utf8String WEBSOCKET_PROTOCOL_QWP_V1 = new Utf8String("questdb.qwp.v1");
    /**
     * The required WebSocket version (RFC 6455).
     */
    public static final int WEBSOCKET_VERSION = 13;
    // Package-private so QwpWebSocketUpgradeProcessor can precompute a complete
    // 400 Bad Request response per error constant at class-init time, sparing
    // the reject path the per-call reason.getBytes / Integer.toString /
    // contentLength.getBytes allocations.
    static final String ERROR_CONNECTION_MUST_CONTAIN_UPGRADE = "Connection header must contain 'upgrade'";
    static final String ERROR_INVALID_OWNED_BY = "Invalid X-QWP-Owned-By (must be a non-empty, percent-encoded UTF-8 name)";
    static final String ERROR_INVALID_SEC_WEBSOCKET_KEY = "Invalid Sec-WebSocket-Key (must be 24-character base64 key)";
    static final String ERROR_INVALID_UPGRADE_HEADER_VALUE = "Invalid Upgrade header value";
    static final String ERROR_MISSING_CONNECTION_HEADER = "Missing Connection header";
    static final String ERROR_MISSING_SEC_WEBSOCKET_KEY_HEADER = "Missing Sec-WebSocket-Key header";
    static final String ERROR_MISSING_SEC_WEBSOCKET_VERSION_HEADER = "Missing Sec-WebSocket-Version header";
    static final String ERROR_MISSING_UPGRADE_HEADER = "Missing Upgrade header";
    static final String ERROR_UNSUPPORTED_WEBSOCKET_VERSION = "Unsupported WebSocket version (must be 13)";
    // Sec-WebSocket-Key is defined by RFC 6455 as a 16-byte base64 value --
    // exactly 24 ASCII bytes on the wire. 64 bytes leaves defensive headroom
    // for callers that bypass {@link #isValidKey}.
    private static final int KEY_SCRATCH_SIZE = 64;
    // Per-thread scratch so the accept-key computation runs with zero byte[] allocs
    // under sustained reconnect load.
    private static final FiberLocal<byte[]> KEY_SCRATCH = new FiberLocal<>(() -> new byte[KEY_SCRATCH_SIZE]);
    private static final byte[] MISDIRECTED_REQUEST_PREFIX =
            ("""
                    HTTP/1.1 421 Misdirected Request\r
                    Connection: close\r
                    Content-Length: 0\r
                    X-QuestDB-Role:\s""").getBytes(StandardCharsets.US_ASCII);
    // Lower-case, as Utf8s.startsWithLowerCaseAscii requires of its pattern.
    private static final Utf8String ORIGIN_PREFIX_HTTP = new Utf8String("http://");
    private static final Utf8String ORIGIN_PREFIX_HTTPS = new Utf8String("https://");
    // Upper-case, as RFC 3986 section 2.1 recommends for percent-encoding.
    private static final byte[] PERCENT_ENCODING_HEX_DIGITS = "0123456789ABCDEF".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_AFTER_ACCEPT = "\r\nX-QWP-Version: ".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_CONTENT_ENCODING_PREFIX =
            "\r\nX-QWP-Content-Encoding: ".getBytes(StandardCharsets.US_ASCII);
    // Header prefix for the optional X-QWP-Durable-Ack confirmation. Echoed
    // back to clients that opted in via X-QWP-Request-Durable-Ack and landed
    // on a server that granted a durability tier. Absence tells an opted-in
    // client that this server will never emit STATUS_DURABLE_ACK frames, so
    // the client must fail at handshake rather than wait forever. Written
    // verbatim before the confirm token by the responseSize/writeResponse
    // overloads below.
    private static final byte[] RESPONSE_DURABLE_ACK_PREFIX =
            "\r\nX-QWP-Durable-Ack: ".getBytes(StandardCharsets.US_ASCII);
    // Confirm token of the `boolean durableAckEnabled` overloads, which send
    // "X-QWP-Durable-Ack: enabled".
    static final Utf8String RESPONSE_DURABLE_ACK_TOKEN_ENABLED = new Utf8String("enabled");
    private static final byte[] RESPONSE_MANAGED_BINDING_PREFIX =
            ("\r\n" + QwpManagedUpgradeValidator.HEADER_BINDING + ": ").getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_MANAGED_FORMAT_PREFIX =
            ("\r\n" + QwpManagedUpgradeValidator.HEADER_FORMAT + ": ").getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_SCHEMA_ENABLED =
            "\r\nX-QWP-Schema: enabled".getBytes(StandardCharsets.US_ASCII);
    // Advertises the server's hard cap on QWP message payload bytes so the
    // ingest client can size its batches without trial-and-error. Without this
    // hint a wide-row sender would have to discover the cap by sending an
    // oversized batch and reacting to STATUS_PARSE_ERROR.
    private static final byte[] RESPONSE_MAX_BATCH_SIZE_PREFIX =
            "\r\nX-QWP-Max-Batch-Size: ".getBytes(StandardCharsets.US_ASCII);
    // Header prefix of the X-QWP-Owned-By echo, see HEADER_X_QWP_OWNED_BY.
    private static final byte[] RESPONSE_OWNED_BY_PREFIX = "\r\nX-QWP-Owned-By: ".getBytes(StandardCharsets.US_ASCII);
    // Response template
    private static final byte[] RESPONSE_PREFIX =
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_ROLE_PREFIX = "\r\nX-QuestDB-Role: ".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_SESSION_COOKIE_PREFIX = ("\r\nSet-Cookie: " + HttpConstants.SESSION_COOKIE_NAME + "=").getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_SUFFIX = "\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    // Browser-carrier counterpart of RESPONSE_DURABLE_ACK_ENABLED, but NOT its
    // equivalent: this token is echoed whenever the client offered the
    // subprotocol, enabled or not, so the server never names a subprotocol the
    // client did not offer while still completing a handshake it must complete
    // in order to report that durable ACK is unavailable. The capability, as
    // opposed to the dialect, is carried by SERVER_INFO_CAP_DURABLE_ACK -- see
    // QwpIngressUpgradeProcessor.onHeadersReady.
    private static final byte[] RESPONSE_WEBSOCKET_PROTOCOL_DURABLE_ACK =
            "\r\nSec-WebSocket-Protocol: questdb.qwp.durable-ack.v1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] RESPONSE_WEBSOCKET_PROTOCOL_QWP_V1 =
            "\r\nSec-WebSocket-Protocol: questdb.qwp.v1".getBytes(StandardCharsets.US_ASCII);
    private static final int SHA1_BASE64_SIZE = 28;
    private static final FiberLocal<byte[]> BASE64_SCRATCH = new FiberLocal<>(() -> new byte[SHA1_BASE64_SIZE]);
    // Thread-local SHA-1 digest for computing Sec-WebSocket-Accept
    private static final FiberLocal<MessageDigest> SHA1_DIGEST = new FiberLocal<>(() -> {
        try {
            return MessageDigest.getInstance("SHA-1");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-1 not available", e);
        }
    });
    // SHA-1 output is always 20 bytes; 28 is the base64 length of a 20-byte input
    // (ceil(20/3)*4 = 28, with no padding needed for inputs divisible by 3... but 20
    // is not, so one '=' padding byte lands in slot 27). The exact 28 matches both.
    private static final int SHA1_DIGEST_SIZE = 20;
    private static final FiberLocal<byte[]> HASH_SCRATCH = new FiberLocal<>(() -> new byte[SHA1_DIGEST_SIZE]);
    // Precomputed X-QWP-Version digit bytes indexed by version number. Lets the
    // handshake response writer skip per-call Integer.toString + getBytes
    // allocations. QWP runs at a single version today; the table stays indexed by
    // version so a future bump can re-introduce a range.
    private static final byte[][] VERSION_BYTES = buildVersionBytes();
    private static final byte[] WEBSOCKET_GUID_BYTES = WEBSOCKET_GUID.getBytes(StandardCharsets.US_ASCII);
    private final QwpIngressUpgradeProcessor processor;

    /**
     * Creates a new QWP v1 WebSocket HTTP processor.
     *
     * @param engine            the Cairo engine for database access
     * @param httpConfiguration the HTTP server configuration
     */
    public QwpIngressHttpProcessor(CairoEngine engine, HttpFullFatServerConfiguration httpConfiguration) {
        this.processor = new QwpIngressUpgradeProcessor(engine, httpConfiguration);
    }

    /**
     * Computes the Sec-WebSocket-Accept value for the given key.
     * <p>
     * Returns a reference to a thread-local scratch buffer of length
     * {@link #SHA1_BASE64_SIZE} containing the base64-encoded SHA-1 hash.
     * The caller must consume the bytes (e.g. copy them into the response
     * buffer) before invoking {@code computeAcceptKey} again on the same
     * thread, as the next call overwrites the scratch in place.
     *
     * @param key the Sec-WebSocket-Key from the client
     * @return the base64-encoded SHA-1 hash bytes (length {@link #SHA1_BASE64_SIZE})
     */
    public static byte[] computeAcceptKey(Utf8Sequence key) {
        MessageDigest sha1 = SHA1_DIGEST.get();
        sha1.reset();

        // Copy the base64-ASCII key bytes into a thread-local scratch so the
        // MessageDigest.update(byte[],int,int) overload can consume them without
        // a per-call allocation. Key length is always 24 for a valid handshake,
        // but we fall back to the caller-supplied size in case isValidKey was
        // skipped (e.g. in tests).
        int n = key.size();
        byte[] keyBytes = n <= KEY_SCRATCH_SIZE
                ? KEY_SCRATCH.get()
                // Defensive fallback: caller handed us an oversized key. Allocate
                // locally so we don't blow the scratch invariant for other calls
                // on this thread. Never fires in the validated path.
                : new byte[n];
        for (int i = 0; i < n; i++) {
            keyBytes[i] = key.byteAt(i);
        }
        sha1.update(keyBytes, 0, n);
        sha1.update(WEBSOCKET_GUID_BYTES);

        // digest(byte[],int,int) writes into the supplied buffer -- no per-call
        // byte[] from sha1.digest() and no per-call byte[] from the Base64
        // encoder (which also has a no-alloc encode(byte[],byte[]) overload).
        try {
            byte[] hash = HASH_SCRATCH.get();
            sha1.digest(hash, 0, SHA1_DIGEST_SIZE);
            byte[] b64 = BASE64_SCRATCH.get();
            Base64.getEncoder().encode(hash, b64);
            return b64;
        } catch (DigestException e) {
            throw new RuntimeException("SHA-1 digest failed", e);
        }
    }

    /**
     * Matches one case-sensitive token in a comma-separated WebSocket
     * subprotocol offer, ignoring optional spaces and tabs around each token.
     */
    public static boolean containsWebSocketProtocol(Utf8Sequence protocols, Utf8Sequence expected) {
        if (protocols == null || expected == null || expected.size() == 0) {
            return false;
        }
        for (long token = nextWebSocketProtocolToken(protocols, 0);
             token != -1;
             token = nextWebSocketProtocolToken(protocols, Numbers.decodeHighInt(token))) {
            final int start = Numbers.decodeLowInt(token);
            if (Numbers.decodeHighInt(token) - start == expected.size()) {
                boolean equal = true;
                for (int i = 0; i < expected.size(); i++) {
                    if (protocols.byteAt(start + i) != expected.byteAt(i)) {
                        equal = false;
                        break;
                    }
                }
                if (equal) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Decodes the owner of the tables and columns the connection auto-creates, which the upgrade request
     * names in the {@code X-QWP-Owned-By} header, or else in the {@code qwp_owned_by} URL parameter. The
     * header carries the name as percent-encoded UTF-8, so a name outside ASCII survives proxies intact; the
     * HTTP parser has already decoded the URL parameter. Leaves both sinks empty when the request names no
     * owner.
     *
     * @param header   the upgrade request header
     * @param utf8Sink receives the owner as UTF-8
     * @param sink     receives the owner
     * @return false when the name is malformed: empty, a bad percent escape, or not UTF-8
     */
    public static boolean decodeOwnedBy(HttpRequestHeader header, Utf8StringSink utf8Sink, StringSink sink) {
        utf8Sink.clear();
        sink.clear();
        final Utf8Sequence headerValue = header.getHeader(HEADER_X_QWP_OWNED_BY);
        if (headerValue != null) {
            if (!percentDecode(headerValue, utf8Sink)) {
                return false;
            }
        } else {
            final Utf8Sequence paramValue = header.getUrlParam(URL_PARAM_QWP_OWNED_BY);
            if (paramValue == null) {
                return true;
            }
            utf8Sink.put(paramValue);
        }
        return utf8Sink.size() > 0 && Utf8s.utf8ToUtf16(utf8Sink, sink);
    }

    /**
     * Writes the canonical {@code X-QWP-Owned-By} encoding of the UTF-8 owner name into {@code sink}: the
     * RFC 3986 unreserved characters as they are, every other byte as {@code %XX} with upper-case hex
     * digits. A client that encodes the name the same way can compare the 101 echo to what it sent.
     */
    public static void encodeOwnedBy(Utf8Sequence owner, Utf8StringSink sink) {
        sink.clear();
        for (int i = 0, n = owner.size(); i < n; i++) {
            final byte b = owner.byteAt(i);
            if (isUnreservedByte(b)) {
                sink.putAny(b);
            } else {
                sink.putAny((byte) '%');
                sink.putAny(PERCENT_ENCODING_HEX_DIGITS[(b >> 4) & 0xF]);
                sink.putAny(PERCENT_ENCODING_HEX_DIGITS[b & 0xF]);
            }
        }
    }

    /**
     * Returns an ASCII copy of a newly-created or rotated HTTP session cookie
     * for inclusion in a raw WebSocket 101 response, or {@code null} when the
     * handshake did not change the session id.
     */
    public static byte[] getSessionCookieValueBytes(HttpConnectionContext context) {
        CharSequence sessionId = context.getSessionIdSink();
        if (sessionId.isEmpty()) {
            return null;
        }
        CharSequence cookieValue = context.getCookieHandler().getSessionCookieValue(sessionId);
        if (cookieValue == null || cookieValue.isEmpty()) {
            return null;
        }
        return cookieValue.toString().getBytes(StandardCharsets.US_ASCII);
    }

    /**
     * Gets the WebSocket key from the request header.
     *
     * @param header the HTTP request header
     * @return the WebSocket key, or null if not present
     */
    public static Utf8Sequence getWebSocketKey(HttpRequestHeader header) {
        return header.getHeader(HEADER_SEC_WEBSOCKET_KEY);
    }

    /**
     * Checks if the Connection header contains "upgrade".
     *
     * @param connectionHeader the value of the Connection header
     * @return true if the connection should be upgraded
     */
    public static boolean isConnectionUpgrade(Utf8Sequence connectionHeader) {
        if (connectionHeader == null) {
            return false;
        }
        // Connection header may contain multiple values, e.g., "keep-alive, Upgrade"
        // Perform case-insensitive token match for "upgrade"
        return containsUpgrade(connectionHeader);
    }

    /**
     * Returns {@code true} when the request carries an Origin that is not the
     * origin of the Host it was sent to, as decided by {@link #isSameOrigin}.
     * A request without Origin, which is how non-browser clients connect, is
     * not cross-origin.
     */
    public static boolean isCrossOrigin(HttpRequestHeader header, boolean secureConnection) {
        final Utf8Sequence origin = header.getHeader(HttpConstants.HEADER_ORIGIN);
        return origin != null && !isSameOrigin(origin, header.getHeader(HttpConstants.HEADER_HOST), secureConnection);
    }

    /**
     * Returns {@code true} when a browser WebSocket Origin belongs to the HTTP
     * Host receiving the upgrade and its scheme matches the connection security.
     * RFC 6455 browsers always send Origin and do not let JavaScript remove it,
     * while non-browser QWP clients normally omit it. Restricting browser upgrades
     * to same-origin by default keeps the CSWSH protection without making QWP
     * inaccessible to web applications served from QuestDB's own endpoint.
     */
    public static boolean isSameOrigin(Utf8Sequence origin, Utf8Sequence host, boolean secureConnection) {
        if (origin == null || host == null) {
            return false;
        }
        final int prefixLength;
        if (!secureConnection && Utf8s.startsWithLowerCaseAscii(origin, ORIGIN_PREFIX_HTTP)) {
            prefixLength = ORIGIN_PREFIX_HTTP.size();
        } else if (secureConnection && Utf8s.startsWithLowerCaseAscii(origin, ORIGIN_PREFIX_HTTPS)) {
            prefixLength = ORIGIN_PREFIX_HTTPS.size();
        } else {
            return false;
        }
        final int authorityLength = origin.size() - prefixLength;
        if (authorityLength <= 0 || authorityLength != host.size()) {
            return false;
        }
        for (int i = 0; i < authorityLength; i++) {
            final byte originByte = origin.byteAt(prefixLength + i);
            final byte hostByte = host.byteAt(i);
            // Serialized origins never contain a path, query, fragment, user
            // info, whitespace, or controls. Reject them explicitly instead of
            // accidentally treating a malformed value as an authority.
            if (originByte <= ' ' || originByte == '/' || originByte == '?' || originByte == '#'
                    || originByte == '@' || toLowerAscii(originByte) != toLowerAscii(hostByte)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Validates the Sec-WebSocket-Key header.
     * The key must be a base64-encoded 16-byte value.
     *
     * @param key the Sec-WebSocket-Key header value
     * @return true if the key is valid
     */
    public static boolean isValidKey(Utf8Sequence key) {
        if (key == null) {
            return false;
        }
        // Base64-encoded 16-byte value should be exactly 24 characters
        // (16 bytes = 128 bits = 22 base64 chars + 2 padding = 24)
        int size = key.size();
        if (size != 24) {
            return false;
        }
        // Basic validation: check that all characters are valid base64
        for (int i = 0; i < size; i++) {
            byte b = key.byteAt(i);
            boolean valid = (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') ||
                    (b >= '0' && b <= '9') || b == '+' || b == '/' || b == '=';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    /**
     * Validates the WebSocket version.
     *
     * @param versionHeader the Sec-WebSocket-Version header value
     * @return true if the version is valid (13)
     */
    public static boolean isValidVersion(Utf8Sequence versionHeader) {
        return versionHeader != null && Numbers.parseNonNegativeIntQuiet(versionHeader) == WEBSOCKET_VERSION;
    }

    public static boolean isVersionValidationError(String validationError) {
        return ERROR_MISSING_SEC_WEBSOCKET_VERSION_HEADER.equals(validationError)
                || ERROR_UNSUPPORTED_WEBSOCKET_VERSION.equals(validationError);
    }

    /**
     * Checks if the given header indicates a WebSocket upgrade request.
     *
     * @param upgradeHeader the value of the Upgrade header
     * @return true if this is a WebSocket upgrade request
     */
    public static boolean isWebSocketUpgrade(Utf8Sequence upgradeHeader) {
        return upgradeHeader != null && Utf8s.equalsIgnoreCaseAscii(upgradeHeader, VALUE_WEBSOCKET);
    }

    public static int misdirectedRequestWithRoleSize(byte[] roleBytes, byte[] sessionCookieValueBytes) {
        int size = MISDIRECTED_REQUEST_PREFIX.length + roleBytes.length + RESPONSE_SUFFIX.length;
        if (sessionCookieValueBytes != null) {
            size += RESPONSE_SESSION_COOKIE_PREFIX.length + sessionCookieValueBytes.length;
        }
        return size;
    }

    /**
     * Finds the next non-blank token of a comma-separated WebSocket subprotocol
     * offer at or after {@code lo} and returns its bounds, without the spaces
     * and tabs around it, packed by {@link Numbers#encodeLowHighInts}, or -1
     * when no token remains. Start at 0 and continue from the previous token's
     * high bound. Blank tokens never name a subprotocol or a credential, so
     * skipping them does not change what callers find.
     */
    public static long nextWebSocketProtocolToken(Utf8Sequence protocols, int lo) {
        final int size = protocols.size();
        int start = lo;
        while (start < size && (protocols.byteAt(start) == ',' || isSpaceOrTab(protocols.byteAt(start)))) {
            start++;
        }
        if (start == size) {
            return -1;
        }
        int end = start;
        while (end < size && protocols.byteAt(end) != ',') {
            end++;
        }
        while (end > start && isSpaceOrTab(protocols.byteAt(end - 1))) {
            end--;
        }
        return Numbers.encodeLowHighInts(start, end);
    }

    /**
     * Returns the size of the handshake response for the given accept key and QWP version.
     *
     * @param acceptKey  the computed accept key bytes
     * @param qwpVersion the negotiated QWP version number
     * @return the total response size in bytes
     */
    public static int responseSize(byte[] acceptKey, int qwpVersion) {
        return responseSize(acceptKey, qwpVersion, null, false, null, null, null);
    }

    /**
     * Same as {@link #responseSize(byte[], int, byte[], Utf8Sequence, byte[])}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    @TestOnly
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckEnabled, roleBytes, null);
    }

    /**
     * Same as {@link #responseSize(byte[], int, byte[], Utf8Sequence, byte[], byte[])}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    @TestOnly
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes,
                durableAckEnabled ? RESPONSE_DURABLE_ACK_TOKEN_ENABLED : null,
                roleBytes, maxBatchSizeBytes);
    }

    /**
     * Same as {@link #responseSize(byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[])}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckEnabled, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, false);
    }

    /**
     * Same as {@link #responseSize(byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[], boolean)}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes,
                durableAckEnabled ? RESPONSE_DURABLE_ACK_TOKEN_ENABLED : null,
                roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol);
    }

    @TestOnly
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, null);
    }

    @TestOnly
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, null);
    }

    @TestOnly
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, false);
    }

    /**
     * Same as {@link #responseSize(byte[], int)} but accounts for an optional
     * {@code X-QWP-Content-Encoding} header echoing the negotiated compression
     * codec, an optional {@code X-QWP-Durable-Ack: <token>} confirmation
     * header naming the granted durability tier, an optional
     * {@code Sec-WebSocket-Protocol} echo of the browser-safe durable-ack
     * subprotocol, an optional {@code X-QuestDB-Role} header advertising the
     * server role, an optional {@code X-QWP-Max-Batch-Size} header advertising
     * the server's ingest payload cap in bytes, and an optional formatted
     * {@code qdb_session} cookie value for session creation or rotation (which
     * must include cookie attributes but not the cookie name). Pass
     * {@code null} / {@code false} to skip any of them -- a null
     * {@code durableAckConfirmToken} means durable-ack is disabled for this
     * connection. All byte[] arguments are written verbatim, so callers are
     * expected to cache them on the hot path rather than allocating per
     * handshake.
     */
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, false);
    }

    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes,
                durableAckEnabled ? RESPONSE_DURABLE_ACK_TOKEN_ENABLED : null,
                roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol);
    }

    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, false, null);
    }

    /**
     * Same as the nine-argument {@code Utf8Sequence} overload, plus an optional
     * {@code X-QWP-Schema: enabled} confirmation that this connection accepts
     * schema control messages.
     */
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol, boolean schemaEnabled) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, schemaEnabled, null);
    }

    /**
     * Same as {@link #responseSize(byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[], boolean, boolean)}
     * but also accounts for an optional {@code X-QWP-Owned-By} echo of the owner the connection's
     * auto-created tables and columns get, in the encoding of {@link #encodeOwnedBy}. Pass {@code null} to
     * skip it.
     */
    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol, Utf8Sequence ownedBy) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, false, ownedBy, null, null);
    }

    public static int responseSize(byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol, boolean schemaEnabled, Utf8Sequence ownedBy) {
        return responseSize(acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, schemaEnabled, ownedBy, null, null);
    }

    /**
     * Same as {@link #responseSize(byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[], boolean, boolean, Utf8Sequence)}
     * and also accounts for optional Seam 2 managed echo headers ({@code X-QWP-Managed-Format} and
     * {@code X-QWP-Managed-Binding}). Pass {@code null} to omit either header.
     */
    public static int responseSize(
            byte[] acceptKey,
            int qwpVersion,
            byte[] contentEncodingBytes,
            Utf8Sequence durableAckConfirmToken,
            byte[] roleBytes,
            byte[] maxBatchSizeBytes,
            byte[] sessionCookieValueBytes,
            boolean durableAckWebSocketProtocol,
            boolean isQwpV1WebSocketProtocol,
            Utf8Sequence ownedBy,
            byte[] managedFormatBytes,
            byte[] managedBindingBytes
    ) {
        return responseSize(
                acceptKey,
                qwpVersion,
                contentEncodingBytes,
                durableAckConfirmToken,
                roleBytes,
                maxBatchSizeBytes,
                sessionCookieValueBytes,
                durableAckWebSocketProtocol,
                isQwpV1WebSocketProtocol,
                false,
                ownedBy,
                managedFormatBytes,
                managedBindingBytes
        );
    }

    public static int responseSize(
            byte[] acceptKey,
            int qwpVersion,
            byte[] contentEncodingBytes,
            Utf8Sequence durableAckConfirmToken,
            byte[] roleBytes,
            byte[] maxBatchSizeBytes,
            byte[] sessionCookieValueBytes,
            boolean durableAckWebSocketProtocol,
            boolean isQwpV1WebSocketProtocol,
            boolean schemaEnabled,
            Utf8Sequence ownedBy,
            byte[] managedFormatBytes,
            byte[] managedBindingBytes
    ) {
        int size = RESPONSE_PREFIX.length + acceptKey.length
                + RESPONSE_AFTER_ACCEPT.length + VERSION_BYTES[qwpVersion].length
                + RESPONSE_SUFFIX.length;
        if (contentEncodingBytes != null) {
            size += RESPONSE_CONTENT_ENCODING_PREFIX.length + contentEncodingBytes.length;
        }
        if (durableAckConfirmToken != null) {
            size += RESPONSE_DURABLE_ACK_PREFIX.length + durableAckConfirmToken.size();
        }
        if (schemaEnabled) {
            size += RESPONSE_SCHEMA_ENABLED.length;
        }
        if (durableAckWebSocketProtocol) {
            size += RESPONSE_WEBSOCKET_PROTOCOL_DURABLE_ACK.length;
        } else if (isQwpV1WebSocketProtocol) {
            size += RESPONSE_WEBSOCKET_PROTOCOL_QWP_V1.length;
        }
        if (roleBytes != null) {
            size += RESPONSE_ROLE_PREFIX.length + roleBytes.length;
        }
        if (maxBatchSizeBytes != null) {
            size += RESPONSE_MAX_BATCH_SIZE_PREFIX.length + maxBatchSizeBytes.length;
        }
        if (sessionCookieValueBytes != null) {
            size += RESPONSE_SESSION_COOKIE_PREFIX.length + sessionCookieValueBytes.length;
        }
        if (ownedBy != null) {
            size += RESPONSE_OWNED_BY_PREFIX.length + ownedBy.size();
        }
        if (managedFormatBytes != null) {
            size += RESPONSE_MANAGED_FORMAT_PREFIX.length + managedFormatBytes.length;
        }
        if (managedBindingBytes != null) {
            size += RESPONSE_MANAGED_BINDING_PREFIX.length + managedBindingBytes.length;
        }
        return size;
    }

    /**
     * Validates WebSocket handshake headers against the current, immutable browser
     * origin allowlist and returns an error message if invalid.
     *
     * @param header           the HTTP request header
     * @param secureConnection whether the request was received over TLS
     * @param allowedOrigins   cross-origin browser origins allowed to upgrade
     * @return null if valid, error message otherwise
     */
    public static String validateHandshake(HttpRequestHeader header, boolean secureConnection, BrowserAllowedOrigins allowedOrigins) {
        // Browsers always send Origin. Permit same-origin and explicitly listed
        // browser applications, but retain the CSWSH guard for all others.
        // Machine clients normally omit Origin. The upgrade processors'
        // isCrossOriginBrowserUpgrade() applies the same isCrossOrigin()
        // predicate before this runs, so HttpConnectionContext authenticates a
        // cross-origin upgrade only with the credential subprotocol (or not at
        // all when authentication is disabled), never with a cookie, a session
        // or an Authorization header.
        if (isCrossOrigin(header, secureConnection) && !allowedOrigins.isAllowed(header.getHeader(HttpConstants.HEADER_ORIGIN))) {
            return ERROR_CROSS_ORIGIN_NOT_ALLOWED;
        }

        // Check Upgrade header
        Utf8Sequence upgradeHeader = header.getHeader(HEADER_UPGRADE);
        if (upgradeHeader == null) {
            return ERROR_MISSING_UPGRADE_HEADER;
        }
        if (!isWebSocketUpgrade(upgradeHeader)) {
            return ERROR_INVALID_UPGRADE_HEADER_VALUE;
        }

        // Check Connection header
        Utf8Sequence connectionHeader = header.getHeader(HEADER_CONNECTION);
        if (connectionHeader == null) {
            return ERROR_MISSING_CONNECTION_HEADER;
        }
        if (!isConnectionUpgrade(connectionHeader)) {
            return ERROR_CONNECTION_MUST_CONTAIN_UPGRADE;
        }

        // Check Sec-WebSocket-Key
        Utf8Sequence keyHeader = header.getHeader(HEADER_SEC_WEBSOCKET_KEY);
        if (keyHeader == null) {
            return ERROR_MISSING_SEC_WEBSOCKET_KEY_HEADER;
        }
        if (!isValidKey(keyHeader)) {
            return ERROR_INVALID_SEC_WEBSOCKET_KEY;
        }

        // Check Sec-WebSocket-Version
        Utf8Sequence versionHeader = header.getHeader(HEADER_SEC_WEBSOCKET_VERSION);
        if (versionHeader == null) {
            return ERROR_MISSING_SEC_WEBSOCKET_VERSION_HEADER;
        }
        if (!isValidVersion(versionHeader)) {
            return ERROR_UNSUPPORTED_WEBSOCKET_VERSION;
        }

        return null;
    }

    public static int writeMisdirectedRequestWithRole(
            long buf,
            int bufferSize,
            byte[] roleBytes,
            byte[] sessionCookieValueBytes
    ) {
        int needed = misdirectedRequestWithRoleSize(roleBytes, sessionCookieValueBytes);
        if (needed > bufferSize) {
            return -1;
        }
        int offset = 0;
        for (byte b : MISDIRECTED_REQUEST_PREFIX) {
            Unsafe.putByte(buf + offset++, b);
        }
        for (byte b : roleBytes) {
            Unsafe.putByte(buf + offset++, b);
        }
        if (sessionCookieValueBytes != null) {
            for (byte b : RESPONSE_SESSION_COOKIE_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : sessionCookieValueBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }
        for (byte b : RESPONSE_SUFFIX) {
            Unsafe.putByte(buf + offset++, b);
        }
        return offset;
    }

    /**
     * Writes the WebSocket handshake response to the given buffer.
     *
     * @param buf        the buffer to write to
     * @param acceptKey  the computed Sec-WebSocket-Accept value bytes
     * @param qwpVersion the negotiated QWP version number
     * @return the number of bytes written
     */
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion) {
        return writeResponse(buf, acceptKey, qwpVersion, null, false, null, null, null);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int, byte[], Utf8Sequence, byte[])}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    @TestOnly
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckEnabled, roleBytes, null);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int, byte[], Utf8Sequence, byte[], byte[])}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    @TestOnly
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes,
                durableAckEnabled ? RESPONSE_DURABLE_ACK_TOKEN_ENABLED : null,
                roleBytes, maxBatchSizeBytes);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[])}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckEnabled, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, false);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[], boolean)}
     * with the durable-ack confirmation as a flag: {@code true} sends the {@code "enabled"}
     * confirm token, {@code false} sends none.
     */
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes,
                durableAckEnabled ? RESPONSE_DURABLE_ACK_TOKEN_ENABLED : null,
                roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol);
    }

    @TestOnly
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, null);
    }

    @TestOnly
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, null);
    }

    @TestOnly
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, false);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int)} but appends an optional
     * {@code X-QWP-Content-Encoding} header echoing the negotiated compression
     * codec (e.g. {@code zstd;level=1}), an optional
     * {@code X-QWP-Durable-Ack: <token>} confirmation that this connection
     * will receive {@code STATUS_DURABLE_ACK} frames for the granted
     * durability tier, an optional {@code Sec-WebSocket-Protocol} echo of the
     * browser-safe durable-ack subprotocol, an optional {@code X-QuestDB-Role}
     * header advertising the server role, an optional
     * {@code X-QWP-Max-Batch-Size} header advertising the server's ingest
     * payload cap in bytes, and an optional formatted {@code qdb_session}
     * cookie value for session creation or rotation (which must include cookie
     * attributes but not the cookie name). Pass {@code null} / {@code false} to
     * skip any of them -- a null {@code durableAckConfirmToken} means
     * durable-ack is disabled for this connection. All byte[] arguments are
     * written verbatim, so callers are expected to cache them on the hot path
     * rather than allocating per handshake.
     */
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, false);
    }

    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, boolean durableAckEnabled, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes,
                durableAckEnabled ? RESPONSE_DURABLE_ACK_TOKEN_ENABLED : null,
                roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol);
    }

    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, false, null);
    }

    /**
     * Same as the nine-argument {@code Utf8Sequence} overload, plus an optional
     * {@code X-QWP-Schema: enabled} confirmation that this connection accepts
     * schema control messages.
     */
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol, boolean schemaEnabled) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, schemaEnabled, null);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[], boolean, boolean)}
     * but also writes an optional {@code X-QWP-Owned-By} echo of the owner the connection's auto-created
     * tables and columns get, in the encoding of {@link #encodeOwnedBy}. Pass {@code null} to skip it.
     */
    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol, Utf8Sequence ownedBy) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, false, ownedBy, null, null);
    }

    public static int writeResponse(long buf, byte[] acceptKey, int qwpVersion, byte[] contentEncodingBytes, Utf8Sequence durableAckConfirmToken, byte[] roleBytes, byte[] maxBatchSizeBytes, byte[] sessionCookieValueBytes, boolean durableAckWebSocketProtocol, boolean isQwpV1WebSocketProtocol, boolean schemaEnabled, Utf8Sequence ownedBy) {
        return writeResponse(buf, acceptKey, qwpVersion, contentEncodingBytes, durableAckConfirmToken, roleBytes, maxBatchSizeBytes, sessionCookieValueBytes, durableAckWebSocketProtocol, isQwpV1WebSocketProtocol, schemaEnabled, ownedBy, null, null);
    }

    /**
     * Same as {@link #writeResponse(long, byte[], int, byte[], Utf8Sequence, byte[], byte[], byte[], boolean, boolean, Utf8Sequence)}
     * and also writes optional Seam 2 managed echo headers ({@code X-QWP-Managed-Format} and
     * {@code X-QWP-Managed-Binding}) verbatim.
     */
    public static int writeResponse(
            long buf,
            byte[] acceptKey,
            int qwpVersion,
            byte[] contentEncodingBytes,
            Utf8Sequence durableAckConfirmToken,
            byte[] roleBytes,
            byte[] maxBatchSizeBytes,
            byte[] sessionCookieValueBytes,
            boolean durableAckWebSocketProtocol,
            boolean isQwpV1WebSocketProtocol,
            Utf8Sequence ownedBy,
            byte[] managedFormatBytes,
            byte[] managedBindingBytes
    ) {
        return writeResponse(
                buf,
                acceptKey,
                qwpVersion,
                contentEncodingBytes,
                durableAckConfirmToken,
                roleBytes,
                maxBatchSizeBytes,
                sessionCookieValueBytes,
                durableAckWebSocketProtocol,
                isQwpV1WebSocketProtocol,
                false,
                ownedBy,
                managedFormatBytes,
                managedBindingBytes
        );
    }

    public static int writeResponse(
            long buf,
            byte[] acceptKey,
            int qwpVersion,
            byte[] contentEncodingBytes,
            Utf8Sequence durableAckConfirmToken,
            byte[] roleBytes,
            byte[] maxBatchSizeBytes,
            byte[] sessionCookieValueBytes,
            boolean durableAckWebSocketProtocol,
            boolean isQwpV1WebSocketProtocol,
            boolean schemaEnabled,
            Utf8Sequence ownedBy,
            byte[] managedFormatBytes,
            byte[] managedBindingBytes
    ) {
        int offset = 0;

        for (byte b : RESPONSE_PREFIX) {
            Unsafe.putByte(buf + offset++, b);
        }

        for (byte b : acceptKey) {
            Unsafe.putByte(buf + offset++, b);
        }

        for (byte b : RESPONSE_AFTER_ACCEPT) {
            Unsafe.putByte(buf + offset++, b);
        }
        for (byte b : VERSION_BYTES[qwpVersion]) {
            Unsafe.putByte(buf + offset++, b);
        }

        if (contentEncodingBytes != null) {
            for (byte b : RESPONSE_CONTENT_ENCODING_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : contentEncodingBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        // Optional X-QWP-Durable-Ack confirmation. Emitted only when the
        // caller supplies a non-null confirm token, that is, the client opted
        // in and this server granted a durability tier for the connection.
        // Absence tells an opted-in client that this connection will never
        // receive durable acks, so its store-and-forward path must not be
        // allowed to start.
        if (durableAckConfirmToken != null) {
            for (byte b : RESPONSE_DURABLE_ACK_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            int tokenSize = durableAckConfirmToken.size();
            Utf8s.strCpy(durableAckConfirmToken, tokenSize, buf + offset);
            offset += tokenSize;
        }
        if (schemaEnabled) {
            for (byte b : RESPONSE_SCHEMA_ENABLED) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        if (durableAckWebSocketProtocol) {
            for (byte b : RESPONSE_WEBSOCKET_PROTOCOL_DURABLE_ACK) {
                Unsafe.putByte(buf + offset++, b);
            }
        } else if (isQwpV1WebSocketProtocol) {
            for (byte b : RESPONSE_WEBSOCKET_PROTOCOL_QWP_V1) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        if (roleBytes != null) {
            for (byte b : RESPONSE_ROLE_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : roleBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        if (maxBatchSizeBytes != null) {
            for (byte b : RESPONSE_MAX_BATCH_SIZE_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : maxBatchSizeBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        if (sessionCookieValueBytes != null) {
            for (byte b : RESPONSE_SESSION_COOKIE_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : sessionCookieValueBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        if (ownedBy != null) {
            for (byte b : RESPONSE_OWNED_BY_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            final int ownedBySize = ownedBy.size();
            Utf8s.strCpy(ownedBy, ownedBySize, buf + offset);
            offset += ownedBySize;
        }

        if (managedFormatBytes != null) {
            for (byte b : RESPONSE_MANAGED_FORMAT_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : managedFormatBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        if (managedBindingBytes != null) {
            for (byte b : RESPONSE_MANAGED_BINDING_PREFIX) {
                Unsafe.putByte(buf + offset++, b);
            }
            for (byte b : managedBindingBytes) {
                Unsafe.putByte(buf + offset++, b);
            }
        }

        for (byte b : RESPONSE_SUFFIX) {
            Unsafe.putByte(buf + offset++, b);
        }

        return offset;
    }

    @Override
    public HttpRequestProcessor getProcessor(HttpRequestHeader requestHeader) {
        // Always return the same processor instance. Per-connection state lives
        // in LocalValue, so the instance is safe to share. Returning unconditionally
        // is required because resolveProcessorById() calls this after headers are
        // cleared (post-protocol-switch).
        return processor;
    }

    private static byte[][] buildVersionBytes() {
        byte[][] table = new byte[QwpConstants.VERSION + 1][];
        table[QwpConstants.VERSION] = Integer.toString(QwpConstants.VERSION).getBytes(StandardCharsets.US_ASCII);
        return table;
    }

    private static boolean containsUpgrade(Utf8Sequence seq) {
        int seqLen = seq.size();
        // "upgrade" is 7 bytes; match it only at comma-separated token boundaries
        for (int i = 0, n = seqLen - 6; i < n; i++) {
            if ((seq.byteAt(i) | 32) == 'u'
                    && (seq.byteAt(i + 1) | 32) == 'p'
                    && (seq.byteAt(i + 2) | 32) == 'g'
                    && (seq.byteAt(i + 3) | 32) == 'r'
                    && (seq.byteAt(i + 4) | 32) == 'a'
                    && (seq.byteAt(i + 5) | 32) == 'd'
                    && (seq.byteAt(i + 6) | 32) == 'e') {
                boolean startOk = i == 0 || seq.byteAt(i - 1) == ',' || seq.byteAt(i - 1) == ' ';
                boolean endOk = i + 7 >= seqLen || seq.byteAt(i + 7) == ',' || seq.byteAt(i + 7) == ' ';
                if (startOk && endOk) {
                    return true;
                }
            }
        }
        return false;
    }

    private static int hexDigitValue(byte b) {
        if (b >= '0' && b <= '9') {
            return b - '0';
        }
        if (b >= 'A' && b <= 'F') {
            return b - 'A' + 10;
        }
        if (b >= 'a' && b <= 'f') {
            return b - 'a' + 10;
        }
        return -1;
    }

    private static boolean isSpaceOrTab(byte b) {
        return b == ' ' || b == '\t';
    }

    // RFC 3986 section 2.3
    private static boolean isUnreservedByte(byte b) {
        return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
                || b == '-' || b == '.' || b == '_' || b == '~';
    }

    // Decodes RFC 3986 percent-encoding; any byte other than '%' stands for itself, '+' included.
    private static boolean percentDecode(Utf8Sequence value, Utf8StringSink sink) {
        for (int i = 0, n = value.size(); i < n; i++) {
            final byte b = value.byteAt(i);
            if (b != '%') {
                sink.putAny(b);
                continue;
            }
            if (i + 2 >= n) {
                return false;
            }
            final int hi = hexDigitValue(value.byteAt(i + 1));
            final int lo = hexDigitValue(value.byteAt(i + 2));
            if (hi < 0 || lo < 0) {
                return false;
            }
            sink.putAny((byte) ((hi << 4) | lo));
            i += 2;
        }
        return true;
    }

    private static byte toLowerAscii(byte value) {
        return value >= 'A' && value <= 'Z' ? (byte) (value + ('a' - 'A')) : value;
    }
}
