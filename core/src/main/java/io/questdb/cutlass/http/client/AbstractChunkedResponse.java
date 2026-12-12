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

package io.questdb.cutlass.http.client;

import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectUtf8String;

/**
 * Abstract base class for chunked HTTP response handling.
 */
public abstract class AbstractChunkedResponse implements Response, Fragment {
    private final static int CRLF_LEN = 2;
    // 15 significant hex digits stay below 2^60, so a chunk size can never wrap a long
    private static final int MAX_CHUNK_SIZE_HEX_DIGITS = 15;
    private static final int STATE_CHUNK_DATA = 1;
    private static final int STATE_CHUNK_DATA_END = 2;
    private static final int STATE_CHUNK_SIZE = 0;
    private final long bufHi;
    private final long bufLo;
    private final DirectUtf8String chunkSize = new DirectUtf8String();
    private final int defaultTimeout;
    long available;
    // declared chunk sizes so far, checked against maxResponseBodySize
    long bytesReceived;
    long consumed = 0;
    long dataAddr;
    boolean endOfChunk;
    long size;
    private long dataHi;
    private long dataLo;
    private long maxResponseBodySize = Long.MAX_VALUE;
    private boolean receive = true;
    private int state = STATE_CHUNK_SIZE;

    /**
     * Constructs a new chunked response handler.
     *
     * @param bufLo          the low address of the buffer
     * @param bufHi          the high address of the buffer
     * @param defaultTimeout the default timeout in milliseconds
     */
    public AbstractChunkedResponse(long bufLo, long bufHi, int defaultTimeout) {
        this.bufLo = bufLo;
        this.bufHi = bufHi;
        this.dataLo = bufLo;
        this.dataHi = bufLo;
        this.dataAddr = bufLo;
        this.defaultTimeout = defaultTimeout;
    }

    /**
     * Begins processing a new chunk of response data.
     *
     * @param lo the low address of the data
     * @param hi the high address of the data
     */
    public void begin(long lo, long hi) {
        begin(lo, hi, Long.MAX_VALUE);
    }

    /**
     * Begins processing a new chunked body.
     *
     * @param lo                  the low address of the data
     * @param hi                  the high address of the data
     * @param maxResponseBodySize the largest total of chunk sizes the body may declare
     */
    public void begin(long lo, long hi, long maxResponseBodySize) {
        this.maxResponseBodySize = maxResponseBodySize;
        this.bytesReceived = 0;
        this.dataLo = lo;
        this.dataHi = hi;
        this.dataAddr = lo;
        this.state = STATE_CHUNK_SIZE;
        this.receive = hi == lo;
        this.endOfChunk = false;
        size = 0;
        available = 0;
        consumed = 0;
    }

    @Override
    public long hi() {
        return dataAddr + available;
    }

    @Override
    public long lo() {
        return dataAddr;
    }

    /**
     * Returns the next body fragment, or null after the last chunk. A non-negative {@code timeout} bounds the
     * whole call; a negative one waits without a deadline.
     */
    @Override
    public Fragment recv(int timeout) {
        final boolean isBounded = timeout >= 0;
        final long deadlineNanos = isBounded ? System.nanoTime() + timeout * 1_000_000L : 0;
        while (true) {
            if (receive || dataLo == dataHi) {
                compactBuffer();
                if (dataHi == bufHi) {
                    // a full buffer without a complete chunk-size line would ask the socket for 0 bytes forever
                    throw HttpClientException.instance("malformed chunk size");
                }
                dataHi += recvOrDie(dataHi, bufHi, isBounded ? AbstractResponse.remainingMillisOrDie(deadlineNanos) : timeout);
            }
            long p; // moving data pointer for scanning buffer
            switch (state) {
                case STATE_CHUNK_SIZE:
                    p = dataLo;
                    // chunk size is hex encoded integer terminated with CRLF
                    long res = -1;

                    // this loop is looking at the CRLF after chunk size
                    while (p < dataHi) {
                        if (getByte(p) == '\r') {
                            p++;
                            if (p < dataHi) {
                                if (getByte(p) == '\n') {
                                    res = p - CRLF_LEN;
                                    break;
                                } else {
                                    throw HttpClientException.instance("malformed chunk size");
                                }
                            } else {
                                // CRLF at chunk size is incomplete, we have to
                                // wait until we receive the full thing
                                break;
                            }
                        }
                        p++;
                    }

                    if (res != -1) {
                        // at this stage we consumed the chunk size end (CRLF)
                        chunkSize.of(dataLo, res + 1);
                        if (isChunkSizeTooLong(chunkSize)) {
                            throw HttpClientException.instance("malformed chunk size");
                        }
                        try {
                            size = Numbers.parseHexLong(chunkSize.asAsciiCharSequence());
                        } catch (NumericException e) {
                            throw HttpClientException.instance("malformed chunk size");
                        }
                        if (size > maxResponseBodySize - bytesReceived) {
                            throw HttpClientException.instance("response body exceeds the limit [maxResponseBodySize=")
                                    .put(maxResponseBodySize)
                                    .put(']');
                        }
                        bytesReceived += size;
                        consumed = 0;
                        // consume data buffer ignoring chunk size value and its furniture
                        state = STATE_CHUNK_DATA;
                        dataLo = res + CRLF_LEN + 1;

                        // fall thru the switch to process remaining data buffer
                    } else {
                        // we have not received complete chunk size value yet
                        receive = true;
                        break;
                    }

                case STATE_CHUNK_DATA:
                    // there is data in the buffer
                    if (size > 0 && dataLo < dataHi) {
                        long chunkBytesRemaining = size - consumed;
                        long bufBytesRemaining = dataHi - dataLo;

                        // chunk data starts with dataLo address
                        dataAddr = dataLo;

                        if (chunkBytesRemaining <= bufBytesRemaining) {
                            // chunk data fits in the buffer
                            available = chunkBytesRemaining;
                            consumed += chunkBytesRemaining;
                            endOfChunk = true;
                            // skip chunk data to begin processing chunk end
                            dataLo += chunkBytesRemaining;
                            state = STATE_CHUNK_DATA_END;
                            receive = false;
                        } else {
                            available = bufBytesRemaining;
                            consumed += bufBytesRemaining;
                            endOfChunk = false;
                            // we consumed the entire buffer for chunk data
                            // we must recv more data
                            dataLo = dataHi;
                            receive = true;
                        }
                        return this;
                    }

                    if (size != 0) {
                        // no chunk data in the buffer
                        break;
                    }
                    // fall thru to read chunk end

                case STATE_CHUNK_DATA_END:
                    // we are here to consume CRLF
                    // we have to have two bytes here
                    if (dataLo < dataHi && (dataHi - dataLo) >= CRLF_LEN) {
                        if (getByte(dataLo) == '\r' && getByte(dataLo + 1) == '\n') {
                            state = STATE_CHUNK_SIZE;
                            dataLo += CRLF_LEN;
                            receive = false;
                            // we had to consume the tail CRLF after the last chunk
                            // not to leave garbage in the recv buffer
                            if (size == 0) {
                                return null;
                            }
                            break;
                        } else {
                            throw HttpClientException.instance("malformed chunk");
                        }
                    } else {
                        receive = true;
                    }
                    break;
                default:
                    throw HttpClientException.instance("internal error [state=").put(state).put(']');
            }
        }
    }

    @Override
    public Fragment recv() {
        return recv(defaultTimeout);
    }

    private static boolean isChunkSizeTooLong(DirectUtf8String chunkSize) {
        final int n = chunkSize.size();
        int i = 0;
        while (i < n && chunkSize.byteAt(i) == '0') {
            i++;
        }
        return n - i > MAX_CHUNK_SIZE_HEX_DIGITS;
    }

    private void compactBuffer() {
        // move unprocessed data to the front of the buffer
        // to maximise
        if (dataLo > bufLo) {
            final long len = dataHi - dataLo;
            assert len > -1;
            if (len > 0) {
                Vect.memmove(bufLo, dataLo, len);
            }
            dataLo = bufLo;
            dataHi = bufLo + len;
        }
    }

    private byte getByte(long addr) {
        assert addr != 0;
        assert addr >= bufLo;
        assert addr < bufHi;
        return Unsafe.getByte(addr);
    }

    /**
     * Receives data into the buffer or throws an exception.
     *
     * @param bufLo   the low address of the buffer
     * @param bufHi   the high address of the buffer
     * @param timeout the timeout in milliseconds
     * @return the number of bytes received
     */
    protected abstract int recvOrDie(long bufLo, long bufHi, int timeout);
}
