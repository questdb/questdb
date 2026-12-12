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
import org.jetbrains.annotations.TestOnly;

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

    // placeholder view of the caller's recv() buffer; address, limit and capacity are set per call
    private final ByteBuffer callerOutputBuffer;
    private final Socket delegate;
    private final Log log;
    private final @Nullable SSLEngine testSslEngine;
    private final ClientTlsConfiguration tlsConfig;
    private final ByteBuffer unwrapInputBuffer;
    // spill buffer for plaintext of a record that does not fit the caller's recv() buffer
    private final ByteBuffer unwrapOutputBuffer;
    // placeholder view of the caller's send() buffer; address, limit and capacity are set per call
    private final ByteBuffer wrapInputBuffer;
    private final ByteBuffer wrapOutputBuffer;
    // unwrapInputBuffer holds a record the fd no longer signals, so the caller must recv() before waiting
    private boolean hasUnprocessedRecordPending;
    private SSLEngine sslEngine;
    private int state = STATE_EMPTY;
    private long unwrapInputBufferPtr;
    private long unwrapOutputBufferPtr;
    private long wrapOutputBufferPtr;

    JavaTlsClientSocket(NetworkFacade nf, Log log, ClientTlsConfiguration tlsConfig) {
        this(nf, log, tlsConfig, null);
    }

    /**
     * Lets tests drive the handshake and record paths with a scripted {@link SSLEngine}; production code passes
     * {@code null} and gets an engine built from {@code tlsConfig}.
     */
    @TestOnly
    public JavaTlsClientSocket(NetworkFacade nf, Log log, ClientTlsConfiguration tlsConfig, @Nullable SSLEngine testSslEngine) {
        this.delegate = new PlainSocket(nf, log);
        this.log = log;
        this.tlsConfig = tlsConfig;
        this.testSslEngine = testSslEngine;
        // the placeholders and the internal buffers start empty; startTlsSession() allocates the internal ones
        // so the same ByteBuffer instances serve every TLS session of this socket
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
            // reset first so a bug cannot dereference a dangling pointer through the view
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
        // Buffer.limit and Buffer.capacity are int fields
        Unsafe.putInt(buffer, LIMIT_FIELD_OFFSET, len);
        Unsafe.putInt(buffer, CAPACITY_FIELD_OFFSET, len);
        buffer.position(0);
    }

    @Override
    public void close() {
        log.debug().$("closing TLS socket [fd=").$(delegate.getFd()).$(']').$();
        switch (state) {
            case STATE_CLOSING: // intentional fall through
            case STATE_EMPTY:
                return;
            case STATE_TLS: {
                assert sslEngine != null;
                state = STATE_CLOSING;
                hasUnprocessedRecordPending = false;
                sslEngine.closeOutbound();
                try {
                    // close_notify must not encrypt the caller bytes the last send() pointed this view at
                    resetBufferToPointer(wrapInputBuffer, 0, 0);
                    // the result does not matter: wrap() only generates the close_notify record
                    sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
                    while (wantsTlsWrite()) {
                        // tlsIO() reports progress as 0, so only writeToSocket() tells a stall from progress
                        if (writeToSocket(wrapOutputBuffer.position()) <= 0) {
                            log.debug().$("could not send TLS close_notify").$();
                            break;
                        }
                    }
                } catch (SSLException e) {
                    log.debug().$("could not send TLS close_notify").$(e).$();
                }
                sslEngine = null;
            } // fall through
            case STATE_PLAINTEXT:
                state = STATE_CLOSING;
                sslEngine = null;
                hasUnprocessedRecordPending = false;
                // a failed startTlsSession() leaves the buffers allocated in the plaintext state
                freeInternalBuffers();
                delegate.close();
                state = STATE_EMPTY;
                break;
        }
    }

    @Override
    public long getFd() {
        return delegate.getFd();
    }

    @Override
    public boolean hasBufferedInput() {
        return unwrapOutputBuffer.position() != 0 || hasUnprocessedRecordPending;
    }

    @Override
    public boolean isClosed() {
        return delegate.isClosed();
    }

    @Override
    public boolean isMorePlaintextBuffered() {
        return hasBufferedInput();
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
            // plaintext spilled by an earlier call goes out first
            if (unwrapOutputBuffer.position() != 0) {
                return drainUnwrapOutputBuffer(bufferPtr, bufferLen);
            }
            hasUnprocessedRecordPending = false;

            // decrypt straight into the caller's buffer; spill only a record that does not fit there
            resetBufferToPointer(callerOutputBuffer, bufferPtr, bufferLen);
            ByteBuffer output = callerOutputBuffer;
            boolean isSpilling = false;

            for (; ; ) {
                int n = readFromSocket();
                assert unwrapInputBuffer.position() == 0 : "unwrapInputBuffer is not compacted";
                int bytesAvailable = unwrapInputBuffer.limit();
                if (bytesAvailable == 0) {
                    if (output.position() != 0) {
                        return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                    }
                    return Math.min(n, 0);
                }

                SSLEngineResult result = sslEngine.unwrap(unwrapInputBuffer, output);

                // compact the TLS buffer; the regions overlap when more remains than was consumed
                int bytesConsumed = result.bytesConsumed();
                int bytesRemaining = bytesAvailable - bytesConsumed;
                if (bytesRemaining > 0 && bytesConsumed > 0) {
                    Vect.memmove(unwrapInputBufferPtr, unwrapInputBufferPtr + bytesConsumed, bytesRemaining);
                }
                unwrapInputBuffer.position(0);
                unwrapInputBuffer.limit(bytesRemaining);

                switch (result.getStatus()) {
                    case BUFFER_UNDERFLOW:
                        if (output.position() != 0) {
                            return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                        }
                        // a stream that ended inside a record can never complete it: report the disconnect,
                        // since 0 would read as "no data yet" while the fd stays readable at EOF
                        return n < 0 ? n : 0;
                    case BUFFER_OVERFLOW:
                        if (output.position() != 0) {
                            // the fd may be empty by the next call, so remember the record it cannot signal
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
                        break;
                    case CLOSED:
                        log.debug().$("SSL engine closed").$();
                        // return what we have; the next call reports -1 so the caller learns the connection is done
                        if (output.position() != 0) {
                            return isSpilling ? drainUnwrapOutputBuffer(bufferPtr, bufferLen) : output.position();
                        }
                        return -1;
                }
            }
        } catch (SSLException e) {
            log.error().$("could not unwrap SSL packet").$(e).$();
            return -1;
        }
    }

    @Override
    public int send(long bufferPtr, int bufferLen) {
        try {
            resetBufferToPointer(wrapInputBuffer, bufferPtr, bufferLen);
            wrapInputBuffer.position(0);
            int plainBytesConsumed = 0;
            for (; ; ) {
                // try to send whatever we have in the encrypted buffer
                int bytesToSend = wrapOutputBuffer.position();
                if (bytesToSend > 0) {
                    int sent = writeToSocket(bytesToSend);
                    if (sent < 0) {
                        return sent;
                    } else if (sent < bytesToSend) {
                        // we didn't manage to send everything we wanted, the socket is full
                        return plainBytesConsumed;
                    }
                }

                if (wrapInputBuffer.remaining() == 0) {
                    // we sent whatever we could and there is nothing left to be wrapped
                    return plainBytesConsumed;
                }

                SSLEngineResult result = sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
                plainBytesConsumed += result.bytesConsumed();
                switch (result.getStatus()) {
                    case BUFFER_UNDERFLOW:
                        throw new AssertionError("Underflow while reading a plain text. This should not happen, please report as a bug");
                    case BUFFER_OVERFLOW:
                        if (wrapOutputBuffer.position() == 0) {
                            // not even a single byte was written to the output buffer even the buffer is empty
                            // apparently the output buffer cannot fit even a single TLS record. let's grow it and try again!
                            growWrapOutputBuffer();
                        }
                        break;
                    case OK:
                        break;
                    case CLOSED:
                        log.error().$("Attempt to send to a closed SSLEngine").$();
                        return -1;
                }
            }
        } catch (SSLException e) {
            log.error().$("could not wrap SSL packet").$(e).$();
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
    public void startTlsSession(CharSequence peerName, SocketReadinessWaiter waiter) throws TlsSessionInitFailedException {
        assert state == STATE_PLAINTEXT;
        prepareInternalBuffers();
        try {
            this.sslEngine = testSslEngine != null ? testSslEngine : createSslEngine(peerName);
            this.sslEngine.beginHandshake();
            runHandshake(waiter);
            // a post-handshake record (e.g. a TLS 1.3 NewSessionTicket) may have arrived with the last flight
            hasUnprocessedRecordPending = unwrapInputBuffer.limit() > 0;
            // write mode and empty
            unwrapOutputBuffer.clear();
            wrapOutputBuffer.clear();
            state = STATE_TLS;
        } catch (KeyManagementException | NoSuchAlgorithmException | KeyStoreException | IOException |
                 CertificateException e) {
            throw TlsSessionInitFailedException.instance("TLS session creation failed [error=").put(e.getMessage()).put(']');
        } finally {
            if (state != STATE_TLS) {
                // any failure, including a waiter timeout, must not leave isTlsSessionStarted() true
                sslEngine = null;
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
        unwrapOutputBuffer.flip();
        int oldPosition = unwrapOutputBuffer.position();
        int len = Math.min(bufferLen, unwrapOutputBuffer.remaining());
        if (len > 0) {
            Vect.memcpy(bufferPtr, unwrapOutputBufferPtr + oldPosition, len);
        }
        unwrapOutputBuffer.position(oldPosition + len);
        unwrapOutputBuffer.compact();
        return len;
    }

    private void freeInternalBuffers() {
        // each buffer on its own: prepareInternalBuffers() may have failed after allocating only some of them
        wrapOutputBufferPtr = freeBuffer(wrapOutputBuffer, wrapOutputBufferPtr);
        unwrapInputBufferPtr = freeBuffer(unwrapInputBuffer, unwrapInputBufferPtr);
        unwrapOutputBufferPtr = freeBuffer(unwrapOutputBuffer, unwrapOutputBufferPtr);
        resetBufferToPointer(wrapInputBuffer, 0, 0);
        resetBufferToPointer(callerOutputBuffer, 0, 0);
    }

    private void growUnwrapOutputBuffer() {
        unwrapOutputBufferPtr = expandBuffer(unwrapOutputBuffer, unwrapOutputBufferPtr);
    }

    private void growWrapOutputBuffer() {
        wrapOutputBufferPtr = expandBuffer(wrapOutputBuffer, wrapOutputBufferPtr);
    }

    private void prepareInternalBuffers() {
        int initialCapacity = Integer.getInteger("questdb.experimental.tls.buffersize", INITIAL_BUFFER_CAPACITY_BYTES);
        this.wrapOutputBufferPtr = allocateMemoryAndResetBuffer(wrapOutputBuffer, initialCapacity);
        this.unwrapInputBufferPtr = allocateMemoryAndResetBuffer(unwrapInputBuffer, initialCapacity);
        unwrapInputBuffer.flip(); // read mode
        this.unwrapOutputBufferPtr = allocateMemoryAndResetBuffer(unwrapOutputBuffer, initialCapacity);
    }

    private int readFromSocket() {
        // unwrap input buffer: read mode

        int writerPos = unwrapInputBuffer.limit(); // we are in the read mode, so limit (for reader) = position for writer
        int freeSpace = unwrapInputBuffer.capacity() - writerPos;
        if (freeSpace == 0) {
            // no point in reading if we have no space left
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

    /**
     * Drives the handshake to completion. When the non-blocking socket would block, it hands control to
     * {@code waiter}, which enforces the caller's deadline, instead of spinning on read or write.
     */
    private void runHandshake(SocketReadinessWaiter waiter) throws SSLException, TlsSessionInitFailedException {
        SSLEngineResult.HandshakeStatus handshakeStatus = sslEngine.getHandshakeStatus();
        // getHandshakeStatus() reports a finished handshake as NOT_HANDSHAKING, never FINISHED
        while (handshakeStatus != SSLEngineResult.HandshakeStatus.FINISHED
                && handshakeStatus != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
            switch (handshakeStatus) {
                case NEED_TASK:
                    Runnable task;
                    while ((task = sslEngine.getDelegatedTask()) != null) {
                        task.run();
                    }
                    handshakeStatus = sslEngine.getHandshakeStatus();
                    break;
                case NEED_WRAP: {
                    SSLEngineResult result = sslEngine.wrap(wrapInputBuffer, wrapOutputBuffer);
                    handshakeStatus = result.getHandshakeStatus();
                    switch (result.getStatus()) {
                        case BUFFER_UNDERFLOW:
                            // wrap() during the handshake does not read the input buffer at all
                            throw new AssertionError("Buffer underflow during TLS handshake. This should not happen. please report as a bug");
                        case BUFFER_OVERFLOW:
                            if (wrapOutputBuffer.position() != 0) {
                                // only the OK branch drains this buffer, so retrying would spin forever
                                throw new AssertionError("Buffer overflow during TLS handshake with non-empty output buffer. This should not happen, please report as a bug");
                            }
                            growWrapOutputBuffer();
                            break;
                        case OK:
                            // wrapOutputBuffer: write mode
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
                    if (n < 0) {
                        throw TlsSessionInitFailedException.instance("socket read error");
                    }
                    int bytesAvailable = unwrapInputBuffer.limit();
                    SSLEngineResult result = sslEngine.unwrap(unwrapInputBuffer, unwrapOutputBuffer);
                    handshakeStatus = result.getHandshakeStatus();
                    // compact, or a multi-record flight that fills the buffer leaves no room to read the rest
                    int bytesConsumed = result.bytesConsumed();
                    int bytesRemaining = bytesAvailable - bytesConsumed;
                    if (bytesRemaining > 0 && bytesConsumed > 0) {
                        Vect.memmove(unwrapInputBufferPtr, unwrapInputBufferPtr + bytesConsumed, bytesRemaining);
                    }
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(bytesRemaining);
                    switch (result.getStatus()) {
                        case BUFFER_UNDERFLOW:
                            // a positive n read part of a record, so read on; n == 0 means the socket is drained
                            if (n == 0) {
                                waiter.awaitReady(IOOperation.READ);
                            }
                            break;
                        case BUFFER_OVERFLOW:
                            if (unwrapOutputBuffer.position() != 0) {
                                // nothing in the handshake loop drains this buffer, so retrying would spin forever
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
