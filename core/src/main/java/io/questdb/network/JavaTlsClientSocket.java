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

package io.questdb.network;

import io.questdb.ClientTlsConfiguration;
import io.questdb.log.Log;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import javax.net.ssl.*;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.security.*;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;

public final class JavaTlsClientSocket implements Socket {

    private static final long ADDRESS_FIELD_OFFSET;
    private static final TrustManager[] BLIND_TRUST_MANAGERS = new TrustManager[]{new X509TrustManager() {
        public void checkClientTrusted(X509Certificate[] certs, String t) {
        }

        public void checkServerTrusted(X509Certificate[] certs, String t) {
        }

        public X509Certificate[] getAcceptedIssuers() {
            return null;
        }
    }};
    private static final long CAPACITY_FIELD_OFFSET;
    private static final int INITIAL_BUFFER_CAPACITY_BYTES = 256 * 1024;
    private static final long LIMIT_FIELD_OFFSET;
    private static final int MAX_PROBE_RECORDS = 64;
    private static final SocketReadinessWaiter NO_OP_WAITER = ioOperation -> {
    };
    private static final int STATE_CLOSING = 3;
    private static final int STATE_EMPTY = 0;
    private static final int STATE_PLAINTEXT = 1;
    private static final int STATE_TLS = 2;

    static {
        Field addressField;
        Field limitField;
        Field capacityField;
        try {
            addressField = Buffer.class.getDeclaredField("address");
            limitField = Buffer.class.getDeclaredField("limit");
            capacityField = Buffer.class.getDeclaredField("capacity");
        } catch (NoSuchFieldException e) {
            // possible improvement: implement a fallback strategy when reflection is unavailable for any reason.
            throw new ExceptionInInitializerError(e);
        }
        ADDRESS_FIELD_OFFSET = Unsafe.objectFieldOffset(addressField);
        LIMIT_FIELD_OFFSET = Unsafe.objectFieldOffset(limitField);
        CAPACITY_FIELD_OFFSET = Unsafe.objectFieldOffset(capacityField);
    }

    private final ByteBuffer callerOutputBuffer;
    private final Socket delegate;
    private final boolean isErrorLoggingEnabled;
    private final Log log;
    private final ClientTlsConfiguration tlsConfig;
    private final ByteBuffer unwrapInputBuffer;
    private final ByteBuffer unwrapOutputBuffer;
    private final ByteBuffer wrapInputBuffer;
    private final ByteBuffer wrapOutputBuffer;
    private boolean hasUnprocessedRecordPending;
    private boolean isTlsSessionBroken;
    private SSLEngine sslEngine;
    private int state = STATE_EMPTY;
    private long unwrapInputBufferPtr;
    private long unwrapOutputBufferPtr;
    private long wrapOutputBufferPtr;

    JavaTlsClientSocket(NetworkFacade nf, Log log, ClientTlsConfiguration tlsConfig) {
        this(nf, log, tlsConfig, true);
    }

    JavaTlsClientSocket(NetworkFacade nf, Log log, ClientTlsConfiguration tlsConfig, boolean isErrorLoggingEnabled) {
        this.delegate = new PlainSocket(nf, log);
        this.log = log;
        this.isErrorLoggingEnabled = isErrorLoggingEnabled;
        this.tlsConfig = tlsConfig;

        this.wrapInputBuffer = ByteBuffer.allocateDirect(0);
        this.callerOutputBuffer = ByteBuffer.allocateDirect(0);
        this.wrapOutputBuffer = ByteBuffer.allocateDirect(0);
        this.unwrapInputBuffer = ByteBuffer.allocateDirect(0);
        this.unwrapOutputBuffer = ByteBuffer.allocateDirect(0);
    }

    private static long allocateMemoryAndResetBuffer(ByteBuffer buffer, int capacity) {
        long newAddress = Unsafe.malloc(capacity, MemoryTag.NATIVE_TLS_RSS);
        resetBufferToPointer(buffer, newAddress, capacity);
        return newAddress;
    }

    private static long expandBuffer(ByteBuffer buffer, long oldAddress) {
        int oldCapacity = buffer.capacity();
        int newCapacity = oldCapacity * 2;
        long newAddress = Unsafe.realloc(oldAddress, oldCapacity, newCapacity, MemoryTag.NATIVE_TLS_RSS);
        resetBufferToPointer(buffer, newAddress, newCapacity);
        return newAddress;
    }

    private static long freeBuffer(ByteBuffer buffer, long ptr) {
        if (ptr != 0) {
            int capacity = buffer.capacity();
            resetBufferToPointer(buffer, 0, 0);
            Unsafe.free(ptr, capacity, MemoryTag.NATIVE_TLS_RSS);
        }
        return 0;
    }

    private static InputStream openTrustStoreStream(String trustStorePath) throws FileNotFoundException {
        InputStream trustStoreStream;
        if (trustStorePath.startsWith("classpath:")) {
            String adjustedPath = trustStorePath.substring("classpath:".length());
            trustStoreStream = JavaTlsClientSocket.class.getResourceAsStream(adjustedPath);
            if (trustStoreStream == null) {
                throw new UnavailableTruststoreException("configured trust store is unavailable ")
                        .put("[path=").put(trustStorePath).put("]");
            }
            return trustStoreStream;
        }
        return new FileInputStream(trustStorePath);
    }

    private static void resetBufferToPointer(ByteBuffer buffer, long ptr, int len) {
        assert buffer.isDirect();
        Unsafe.putLong(buffer, ADDRESS_FIELD_OFFSET, ptr);
        Unsafe.putInt(buffer, LIMIT_FIELD_OFFSET, len);
        Unsafe.putInt(buffer, CAPACITY_FIELD_OFFSET, len);
        buffer.position(0);
    }

    @Override
    public void close() {
        final int prevState = state;
        if (prevState == STATE_CLOSING || prevState == STATE_EMPTY) {
            return;
        }
        log.debug().$("closing TLS socket [fd=").$(delegate.getFd()).$(']').$();
        state = STATE_CLOSING;
        hasUnprocessedRecordPending = false;
        isTlsSessionBroken = false;
        try {
            if (prevState == STATE_TLS) {
                assert sslEngine != null;
                sslEngine.closeOutbound();
                resetBufferToPointer(wrapInputBuffer, 0, 0);
                sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
                while (wantsTlsWrite()) {
                    if (writeToSocket(wrapOutputBuffer.position()) <= 0) {
                        log.debug().$("could not send TLS close_notify").$();
                        break;
                    }
                }
            }
        } catch (SSLException e) {
            log.debug().$("could not send TLS close_notify").$(e).$();
        } finally {
            sslEngine = null;
            freeInternalBuffers();
            try {
                delegate.close();
            } finally {
                state = STATE_EMPTY;
            }
        }
    }

    @Override
    public long getFd() {
        return delegate.getFd();
    }

    @Override
    public boolean isClosed() {
        return delegate.isClosed();
    }

    @Override
    public boolean isMorePlaintextBuffered() {
        return unwrapOutputBuffer.position() != 0 || hasUnprocessedRecordPending;
    }

    @Override
    public boolean isPeerClosed() {
        if (state == STATE_PLAINTEXT) {
            return delegate.isPeerClosed();
        }
        if (state != STATE_TLS) {
            return true;
        }
        assert sslEngine != null && !delegate.isClosed();
        if (isTlsSessionBroken || sslEngine.isInboundDone() || sslEngine.isOutboundDone()) {
            return true;
        }
        if (delegate.isPeerClosed()) {
            return true;
        }
        return probeTlsPeerClosed();
    }

    @Override
    public boolean isTlsSessionStarted() {
        return sslEngine != null;
    }

    @Override
    public void of(long fd) {
        assert state == STATE_EMPTY;
        delegate.of(fd);
        state = STATE_PLAINTEXT;
    }

    @Override
    public int recv(long bufferPtr, int bufferLen) {
        assert sslEngine != null;

        try {
            if (unwrapOutputBuffer.position() != 0) {
                return drainUnwrapOutputBuffer(bufferPtr, bufferLen);
            }
            if (isTlsSessionBroken || sslEngine.isInboundDone()) {
                return -1;
            }
            hasUnprocessedRecordPending = false;

            resetBufferToPointer(callerOutputBuffer, bufferPtr, bufferLen);
            ByteBuffer output = callerOutputBuffer;
            boolean isSpilling = false;

            for (; ; ) {
                int n = readFromSocket();
                int bytesAvailable = unwrapInputBuffer.limit();
                if (bytesAvailable == 0) {
                    if (output.position() != 0) {
                        return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                    }
                    return Math.min(n, 0);
                }

                SSLEngineResult result = unwrapAndCompact(output);

                switch (result.getStatus()) {
                    case BUFFER_UNDERFLOW:
                        if (output.position() != 0) {
                            return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                        }
                        return n < 0 ? n : 0;
                    case BUFFER_OVERFLOW:
                        if (output.position() != 0) {
                            hasUnprocessedRecordPending = true;
                            return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                        }
                        if (isSpilling) {
                            growUnwrapOutputBuffer();
                        } else {
                            output = unwrapOutputBuffer;
                            isSpilling = true;
                        }
                        break;
                    case OK:
                        // SSLEngine returns OK with 0/0 when waiting on unsupported post-handshake renegotiation; fail the socket instead of spinning.
                        if (result.bytesConsumed() == 0 && result.bytesProduced() == 0) {
                            isTlsSessionBroken = true;
                            if (output.position() != 0) {
                                return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                            }
                            return -1;
                        }
                        break;
                    case CLOSED:
                        log.debug().$("SSL engine closed").$();
                        if (output.position() != 0) {
                            return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                        }
                        return -1;
                }
            }
        } catch (SSLException e) {
            markTlsUnwrapError(e);
            return -1;
        }
    }

    @Override
    public int send(long bufferPtr, int bufferLen) {
        if (isTlsSessionBroken) {
            return -1;
        }
        try {
            resetBufferToPointer(wrapInputBuffer, bufferPtr, bufferLen);
            wrapInputBuffer.position(0);
            int plainBytesConsumed = 0;
            for (; ; ) {
                int bytesToSend = wrapOutputBuffer.position();
                if (bytesToSend > 0) {
                    int sent = writeToSocket(bytesToSend);
                    if (sent < 0) {
                        return sent;
                    } else if (sent < bytesToSend) {
                        return plainBytesConsumed;
                    }
                }

                if (wrapInputBuffer.remaining() == 0) {
                    return plainBytesConsumed;
                }

                SSLEngineResult result = sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
                plainBytesConsumed += result.bytesConsumed();
                switch (result.getStatus()) {
                    case BUFFER_UNDERFLOW:
                        throw new AssertionError("Underflow while reading a plain text. This should not happen, please report as a bug");
                    case BUFFER_OVERFLOW:
                        if (wrapOutputBuffer.position() == 0) {
                            growWrapOutputBuffer();
                        }
                        break;
                    case OK:
                        // SSLEngine returns OK with 0/0 when waiting on unsupported post-handshake renegotiation; fail the socket instead of spinning.
                        if (result.bytesConsumed() == 0 && result.bytesProduced() == 0) {
                            isTlsSessionBroken = true;
                            return -1;
                        }
                        break;
                    case CLOSED:
                        if (isErrorLoggingEnabled) {
                            log.error().$("Attempt to send to a closed SSLEngine").$();
                        } else {
                            log.debug().$("Attempt to send to a closed SSLEngine").$();
                        }
                        return -1;
                }
            }
        } catch (SSLException e) {
            isTlsSessionBroken = true;
            if (isErrorLoggingEnabled) {
                log.error().$("could not wrap SSL packet").$(e).$();
            } else {
                log.debug().$("could not wrap SSL packet").$(e).$();
            }
            return -1;
        }
    }

    @Override
    public int shutdown(int how) {
        return delegate.shutdown(how);
    }

    @Override
    public void startTlsSession(CharSequence peerName) throws TlsSessionInitFailedException {
        startTlsSession(peerName, NO_OP_WAITER);
    }

    @Override
    public void startTlsSession(@Nullable CharSequence peerName, SocketReadinessWaiter waiter) throws TlsSessionInitFailedException {
        assert state == STATE_PLAINTEXT;
        prepareInternalBuffers();
        try {
            this.sslEngine = createSslEngine(peerName);
            this.sslEngine.beginHandshake();
            runHandshake(waiter);
            // Retain bytes that arrived in the final handshake segment (e.g. TLS 1.3 NewSessionTicket or coalesced response data).
            hasUnprocessedRecordPending = unwrapInputBuffer.limit() > 0;
            isTlsSessionBroken = false;
            unwrapOutputBuffer.clear();
            wrapOutputBuffer.clear();
            state = STATE_TLS;
        } catch (KeyManagementException | NoSuchAlgorithmException | KeyStoreException | IOException |
                 CertificateException e) {
            throw TlsSessionInitFailedException.instance("TLS session creation failed [error=").put(e.getMessage()).put(']');
        } finally {
            if (state != STATE_TLS) {
                sslEngine = null;
                freeInternalBuffers();
            }
        }
    }

    @Override
    public boolean supportsTls() {
        return true;
    }

    @Override
    public int tlsIO(int readinessFlags) {
        if ((readinessFlags & WRITE_FLAG) != 0) {
            int bytesToSend = wrapOutputBuffer.position();
            if (bytesToSend > 0) {
                int n = writeToSocket(bytesToSend);
                return Math.min(n, 0);
            }
        }
        return 0;
    }

    @Override
    public boolean wantsTlsRead() {
        // Ops, we cannot tell if we want to read from a network socket. How is that possible?
        // The problem is that we don't know if we have enough data in our internal buffer to unwrap.
        // We can only tell when we try to unwrap it. It could be we have *some* data, but they are not enough to unwrap
        // a single TLS record. In this case we need to read more data from the socket.
        // Maybe you are asking: Cannot we simply always return true? No, we cannot. If we return true, then the
        // event loop will wait until there is data to read from the socket. But maybe we do have a full TLS record in
        // the buffer and we can unwrap it. In this case we don't want to wait for socket ot have more data to be
        // available for reading.
        // So it's better to pretend we never want to read and the caller simple calls recv(). If recv()
        // returns 0 then we know there is not enough data available and we need to wait for socket to have more data.
        return false;
    }

    @Override
    public boolean wantsTlsWrite() {
        // we want to write if we have TLS data to send
        return wrapOutputBuffer.position() > 0;
    }

    private SSLEngine createSslEngine(CharSequence serverName) throws KeyManagementException, NoSuchAlgorithmException, KeyStoreException, IOException, CertificateException {
        SSLContext sslContext;
        String trustStorePath = tlsConfig.trustStorePath();
        int tlsValidationMode = tlsConfig.tlsValidationMode();
        if (trustStorePath != null) {
            sslContext = SSLContext.getInstance("TLS");
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            KeyStore jks = KeyStore.getInstance("JKS");
            try (InputStream trustStoreStream = openTrustStoreStream(trustStorePath)) {
                jks.load(trustStoreStream, tlsConfig.trustStorePassword());
            }
            tmf.init(jks);
            TrustManager[] trustManagers = tmf.getTrustManagers();
            sslContext.init(null, trustManagers, new SecureRandom());
        } else if (tlsValidationMode == ClientTlsConfiguration.TLS_VALIDATION_MODE_NONE) {
            sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, BLIND_TRUST_MANAGERS, new SecureRandom());
        } else {
            sslContext = SSLContext.getDefault();
        }

        SSLEngine sslEngine = sslContext.createSSLEngine(Chars.toString(serverName), -1);
        if (tlsValidationMode != ClientTlsConfiguration.TLS_VALIDATION_MODE_NONE) {
            SSLParameters sslParameters = sslEngine.getSSLParameters();
            // The https validation algorithm? That looks confusing! After all we are not using any
            // https here at so what does it mean?
            // It's actually simple: It just instructs the SSLEngine to perform the same hostname validation
            // as it does during HTTPS connections. SSLEngine does not do hostname validation by default. Without
            // this option SSLEngine would happily accept any certificate as long as it's signed by a trusted CA.
            // This option will make sure certificates are accepted only if they were issued for the
            // server we are connecting to.
            sslParameters.setEndpointIdentificationAlgorithm("https");
            sslEngine.setSSLParameters(sslParameters);
        }

        sslEngine.setUseClientMode(true);
        return sslEngine;
    }

    private int drainUnwrapOutputBuffer(long bufferPtr, int bufferLen) {
        int buffered = unwrapOutputBuffer.position();
        int toCopy = Math.min(buffered, bufferLen);
        if (toCopy > 0) {
            Vect.memcpy(bufferPtr, unwrapOutputBufferPtr, toCopy);
            int remaining = buffered - toCopy;
            if (remaining > 0) {
                Vect.memmove(unwrapOutputBufferPtr, unwrapOutputBufferPtr + toCopy, remaining);
            }
            unwrapOutputBuffer.position(remaining);
        }
        return toCopy;
    }

    private void freeInternalBuffers() {
        wrapOutputBufferPtr = freeBuffer(wrapOutputBuffer, wrapOutputBufferPtr);
        unwrapInputBufferPtr = freeBuffer(unwrapInputBuffer, unwrapInputBufferPtr);
        unwrapOutputBufferPtr = freeBuffer(unwrapOutputBuffer, unwrapOutputBufferPtr);
    }

    private void growUnwrapOutputBuffer() {
        unwrapOutputBufferPtr = expandBuffer(unwrapOutputBuffer, unwrapOutputBufferPtr);
    }

    private void growWrapOutputBuffer() {
        wrapOutputBufferPtr = expandBuffer(wrapOutputBuffer, wrapOutputBufferPtr);
    }

    private void markTlsUnwrapError(SSLException e) {
        isTlsSessionBroken = true;
        hasUnprocessedRecordPending = false;
        unwrapInputBuffer.position(0);
        unwrapInputBuffer.limit(0);
        if (isErrorLoggingEnabled) {
            log.error().$("could not unwrap SSL packet").$(e).$();
        } else {
            log.debug().$("could not unwrap SSL packet").$(e).$();
        }
    }

    private void prepareInternalBuffers() {
        int initialCapacity = Integer.getInteger("questdb.experimental.tls.buffersize", INITIAL_BUFFER_CAPACITY_BYTES);
        try {
            this.wrapOutputBufferPtr = allocateMemoryAndResetBuffer(wrapOutputBuffer, initialCapacity);
            this.unwrapInputBufferPtr = allocateMemoryAndResetBuffer(unwrapInputBuffer, initialCapacity);
            this.unwrapOutputBufferPtr = allocateMemoryAndResetBuffer(unwrapOutputBuffer, initialCapacity);
            unwrapInputBuffer.flip();
        } catch (Throwable th) {
            freeInternalBuffers();
            throw th;
        }
    }

    private boolean probeTlsPeerClosed() {
        try {
            boolean isDelegateEof = false;
            for (int i = 0; i < MAX_PROBE_RECORDS; i++) {
                int n = readFromSocket();
                if (n < 0) {
                    isDelegateEof = true;
                }
                int bytesAvailable = unwrapInputBuffer.limit();
                if (bytesAvailable == 0) {
                    hasUnprocessedRecordPending = false;
                    return isDelegateEof;
                }

                SSLEngineResult result = unwrapAndCompact(unwrapOutputBuffer);
                switch (result.getStatus()) {
                    case CLOSED:
                        log.debug().$("SSL engine closed").$();
                        hasUnprocessedRecordPending = false;
                        return true;
                    case BUFFER_UNDERFLOW:
                        if (isDelegateEof) {
                            isTlsSessionBroken = true;
                            hasUnprocessedRecordPending = false;
                            return true;
                        }
                        if (n == 0) {
                            hasUnprocessedRecordPending = false;
                            return false;
                        }
                        break;
                    case BUFFER_OVERFLOW:
                        hasUnprocessedRecordPending = true;
                        return isDelegateEof;
                    case OK:
                        SSLEngineResult.HandshakeStatus hs = result.getHandshakeStatus();
                        if (hs == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                            runDelegatedTasks();
                            hs = sslEngine.getHandshakeStatus();
                        }
                        if (hs == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                            if (!"TLSv1.3".equals(sslEngine.getSession().getProtocol()) || !tryFlushPostHandshakeWrap()) {
                                isTlsSessionBroken = true;
                                hasUnprocessedRecordPending = false;
                                return true;
                            }
                            continue;
                        }
                        if (hs == SSLEngineResult.HandshakeStatus.NEED_UNWRAP
                                && !"TLSv1.3".equals(sslEngine.getSession().getProtocol())) {
                            isTlsSessionBroken = true;
                            hasUnprocessedRecordPending = false;
                            return true;
                        }
                        if (result.bytesConsumed() == 0 && result.bytesProduced() == 0) {
                            isTlsSessionBroken = true;
                            hasUnprocessedRecordPending = false;
                            return true;
                        }
                        break;
                }
            }
            if (isDelegateEof || unwrapOutputBuffer.position() == 0) {
                isTlsSessionBroken = true;
                hasUnprocessedRecordPending = false;
                return true;
            }
            hasUnprocessedRecordPending = unwrapInputBuffer.limit() > 0;
            return false;
        } catch (SSLException e) {
            markTlsUnwrapError(e);
            return true;
        }
    }

    private int readFromSocket() {
        int writerPos = unwrapInputBuffer.limit();
        int freeSpace = unwrapInputBuffer.capacity() - writerPos;
        if (freeSpace == 0) {
            return 0;
        }

        assert Unsafe.getLong(unwrapInputBuffer, ADDRESS_FIELD_OFFSET) == unwrapInputBufferPtr;
        long adjustedPtr = unwrapInputBufferPtr + writerPos;

        int n = delegate.recv(adjustedPtr, freeSpace);
        if (n < 0) {
            return n;
        }
        unwrapInputBuffer.limit(writerPos + n);
        return n;
    }

    private void runDelegatedTasks() {
        Runnable task;
        while ((task = sslEngine.getDelegatedTask()) != null) {
            task.run();
        }
    }

    private void runHandshake(SocketReadinessWaiter waiter) throws SSLException, TlsSessionInitFailedException {
        SSLEngineResult.HandshakeStatus handshakeStatus = sslEngine.getHandshakeStatus();
        while (handshakeStatus != SSLEngineResult.HandshakeStatus.FINISHED
                && handshakeStatus != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
            switch (handshakeStatus) {
                case NEED_TASK:
                    runDelegatedTasks();
                    handshakeStatus = sslEngine.getHandshakeStatus();
                    break;
                case NEED_WRAP: {
                    SSLEngineResult result = sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
                    handshakeStatus = result.getHandshakeStatus();
                    switch (result.getStatus()) {
                        case BUFFER_UNDERFLOW:
                            throw new AssertionError("Buffer underflow during TLS handshake. This should not happen. please report as a bug");
                        case BUFFER_OVERFLOW:
                            if (wrapOutputBuffer.position() != 0) {
                                throw new AssertionError("Buffer overflow during TLS handshake with non-empty output buffer. This should not happen, please report as a bug");
                            }
                            growWrapOutputBuffer();
                            break;
                        case OK:
                            int written = 0;
                            int bufferLimit = wrapOutputBuffer.position();
                            while (written < bufferLimit) {
                                int n = delegate.send(wrapOutputBufferPtr + written, bufferLimit - written);
                                if (n < 0) {
                                    throw TlsSessionInitFailedException.instance("socket write error");
                                }
                                if (n == 0) {
                                    waiter.awaitReady(IOOperation.WRITE);
                                }
                                written += n;
                            }
                            wrapOutputBuffer.clear();
                            break;
                        case CLOSED:
                            throw TlsSessionInitFailedException.instance("server closed connection unexpectedly");
                    }
                    break;
                }
                case NEED_UNWRAP: {
                    int n = readFromSocket();
                    int bytesAvailable = unwrapInputBuffer.limit();
                    if (n < 0 && bytesAvailable == 0) {
                        throw TlsSessionInitFailedException.instance("socket read error");
                    }
                    if (bytesAvailable == 0) {
                        waiter.awaitReady(IOOperation.READ);
                        break;
                    }
                    SSLEngineResult result = unwrapAndCompact(unwrapOutputBuffer);
                    handshakeStatus = result.getHandshakeStatus();
                    switch (result.getStatus()) {
                        case BUFFER_UNDERFLOW:
                            if (n < 0) {
                                throw TlsSessionInitFailedException.instance("socket read error");
                            }
                            if (n == 0) {
                                waiter.awaitReady(IOOperation.READ);
                            }
                            break;
                        case BUFFER_OVERFLOW:
                            if (unwrapOutputBuffer.position() != 0) {
                                throw new AssertionError("Buffer overflow during TLS handshake with non-empty output buffer. This should not happen, please report as a bug");
                            }
                            growUnwrapOutputBuffer();
                            break;
                        case OK:
                            break;
                        case CLOSED:
                            throw TlsSessionInitFailedException.instance("server closed connection unexpectedly");
                    }
                    break;
                }
                default:
                    throw new AssertionError("unexpected TLS handshake status: " + handshakeStatus);
            }
        }
    }

    private boolean tryFlushPostHandshakeWrap() throws SSLException {
        SSLEngineResult.HandshakeStatus hs = SSLEngineResult.HandshakeStatus.NEED_WRAP;
        for (int i = 0; i < MAX_PROBE_RECORDS; i++) {
            resetBufferToPointer(wrapInputBuffer, 0, 0);
            SSLEngineResult result = sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
            if (result.getStatus() != SSLEngineResult.Status.OK
                    || (result.bytesConsumed() == 0 && result.bytesProduced() == 0)) {
                return false;
            }
            while (wrapOutputBuffer.position() > 0) {
                int sent = writeToSocket(wrapOutputBuffer.position());
                if (sent < 0) {
                    return false;
                }
                if (sent == 0) {
                    break;
                }
            }
            hs = result.getHandshakeStatus();
            if (hs == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                runDelegatedTasks();
                hs = sslEngine.getHandshakeStatus();
            }
            if (hs != SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                break;
            }
        }
        return hs == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING
                || hs == SSLEngineResult.HandshakeStatus.FINISHED;
    }

    private SSLEngineResult unwrapAndCompact(ByteBuffer output) throws SSLException {
        assert unwrapInputBuffer.position() == 0 : "unwrapInputBuffer is not compacted";
        int bytesAvailable = unwrapInputBuffer.limit();
        SSLEngineResult result = sslEngine.unwrap(unwrapInputBuffer, output);
        int bytesConsumed = result.bytesConsumed();
        int bytesRemaining = bytesAvailable - bytesConsumed;
        if (bytesRemaining > 0 && bytesConsumed > 0) {
            Vect.memmove(unwrapInputBufferPtr, unwrapInputBufferPtr + bytesConsumed, bytesRemaining);
        }
        unwrapInputBuffer.position(0);
        unwrapInputBuffer.limit(bytesRemaining);
        return result;
    }

    private int writeToSocket(int bytesToSend) {
        // wrapOutputBuffer is in the write mode
        int n = delegate.send(wrapOutputBufferPtr, bytesToSend);
        if (n < 0) {
            // ops, something went wrong
            return n;
        }

        int bytesRemaining = bytesToSend - n;
        // compact the buffer
        Vect.memmove(wrapOutputBufferPtr, wrapOutputBufferPtr + n, bytesRemaining);
        wrapOutputBuffer.position(bytesRemaining);
        return n;
    }
}
