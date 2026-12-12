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

public abstract class AbstractResponse implements Response, Fragment {
    private final long bufHi;
    private final long bufLo;
    private final int defaultTimeout;
    private long bytesReceived;
    private long contentLength;
    private long dataHi;
    private long dataLo;
    private boolean receive = true;

    public AbstractResponse(long bufLo, long bufHi, int defaultTimeout) {
        this.bufLo = bufLo;
        this.bufHi = bufHi;
        this.dataLo = bufLo;
        this.dataHi = bufLo;
        this.defaultTimeout = defaultTimeout;
    }

    /**
     * Returns the milliseconds left until {@code deadlineNanos}, rounded up, or throws a timeout once it passed.
     */
    static int remainingMillisOrDie(long deadlineNanos) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            throw HttpClientException.instance("timed out").flagAsTimeout();
        }
        return (int) Math.min((remainingNanos + 999_999L) / 1_000_000L, Integer.MAX_VALUE);
    }

    public void begin(long lo, long hi, long contentLength) {
        begin(lo, hi, contentLength, Long.MAX_VALUE);
    }

    /**
     * Starts a body of {@code contentLength} bytes, -1 for a body this response does not read.
     */
    public void begin(long lo, long hi, long contentLength, long maxResponseBodySize) {
        if (contentLength > maxResponseBodySize) {
            this.dataLo = bufLo;
            this.dataHi = bufLo;
            this.contentLength = 0;
            this.bytesReceived = 0;
            this.receive = true;
            throw HttpClientException.instance("response body exceeds the limit [contentLength=").put(contentLength)
                    .put(", maxResponseBodySize=").put(maxResponseBodySize)
                    .put(']');
        }
        this.dataLo = lo;
        this.dataHi = hi;
        this.contentLength = contentLength;
        this.bytesReceived = 0;
        this.receive = (lo == hi);
    }

    @Override
    public long hi() {
        return dataHi;
    }

    @Override
    public long lo() {
        return dataLo;
    }

    /**
     * Returns the next body fragment, or null at the end of the body. A non-negative {@code timeout} bounds the
     * whole call; a negative one waits without a deadline.
     */
    @Override
    public Fragment recv(int timeout) {
        if (bytesReceived >= contentLength) {
            return null;
        }
        if (receive) {
            final boolean isBounded = timeout >= 0;
            final long deadlineNanos = isBounded ? System.nanoTime() + timeout * 1_000_000L : 0;
            dataLo = bufLo;
            dataHi = bufLo;
            int len = 0;
            while (len == 0) {
                len = recvOrDie(dataHi, bufHi, isBounded ? remainingMillisOrDie(deadlineNanos) : timeout);
            }
            dataHi += len;
        }
        // bytes past the body, received along with it, are not part of this response
        final long bodyBytesLeft = contentLength - bytesReceived;
        if (dataHi - dataLo > bodyBytesLeft) {
            dataHi = dataLo + bodyBytesLeft;
        }
        bytesReceived += dataHi - dataLo;
        receive = true;
        return this;
    }

    @Override
    public Fragment recv() {
        return recv(defaultTimeout);
    }

    protected abstract int recvOrDie(long bufLo, long bufHi, int timeout);
}
