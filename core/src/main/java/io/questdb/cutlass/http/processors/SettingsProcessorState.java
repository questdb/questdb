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

package io.questdb.cutlass.http.processors;

import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.Mutable;
import io.questdb.std.str.DirectUtf8Sink;

import java.io.Closeable;

class SettingsProcessorState implements Mutable, Closeable {
    private final long maxContentSize;
    private final DirectUtf8Sink utf8Sink;
    private long contentSize;
    private int statusCode = -1;

    SettingsProcessorState(int size, long maxContentSize) {
        this.maxContentSize = maxContentSize;
        utf8Sink = new DirectUtf8Sink(size);
    }

    @Override
    public void clear() {
        statusCode = -1;
        contentSize = 0;
        utf8Sink.clear();
    }

    @Override
    public void close() {
        utf8Sink.close();
    }

    long getContentSize() {
        return contentSize;
    }

    DirectUtf8Sink getUtf8Sink() {
        return utf8Sink;
    }

    boolean isContentTooLarge() {
        return contentSize > maxContentSize;
    }

    // Buffers the request content as long as it fits within the limit, and from then on only
    // counts it: a request too large to save cannot make the server buffer it whole.
    void putContent(long lo, long hi) {
        contentSize += hi - lo;
        if (contentSize <= maxContentSize) {
            utf8Sink.putNonAscii(lo, hi);
        }
    }

    void send(HttpConnectionContext context) throws PeerIsSlowToReadException, PeerDisconnectedException {
        assert statusCode > 0;
        if (utf8Sink.size() > 0) {
            context.simpleResponse().sendStatusJsonContent(statusCode, utf8Sink);
        } else {
            context.simpleResponse().sendStatusJsonContent(statusCode);
        }
    }

    void setStatusCode(int statusCode) {
        this.statusCode = statusCode;
    }
}
