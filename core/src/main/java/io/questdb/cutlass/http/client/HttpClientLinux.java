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

import io.questdb.HttpClientConfiguration;
import io.questdb.network.Epoll;
import io.questdb.network.EpollAccessor;
import io.questdb.network.IOOperation;
import io.questdb.network.SocketFactory;
import io.questdb.std.Misc;

public class HttpClientLinux extends HttpClient {
    private Epoll epoll;

    public HttpClientLinux(HttpClientConfiguration configuration, SocketFactory socketFactory) {
        super(configuration, socketFactory);
        try {
            epoll = new Epoll(
                    configuration.getEpollFacade(),
                    configuration.getWaitQueueCapacity()
            );
        } catch (Throwable th) {
            // super() has already taken the socket, both buffers and the response parser. A throw
            // here leaves a half-built client the caller never receives, so nothing would close it.
            closeBaseQuietly(th);
            throw th;
        }
    }

    @Override
    public void close() {
        // Free epoll in a finally: super.close() disconnects first, and an extension socket that
        // throws there used to leak the poller for good, since close() is the only thing that frees it.
        try {
            super.close();
        } finally {
            epoll = Misc.free(epoll);
        }
    }

    @Override
    protected int ioWaitOnce(int timeout, int op) {
        final int event = op == IOOperation.WRITE ? EpollAccessor.EPOLLOUT : EpollAccessor.EPOLLIN;
        if (epoll.control(socket.getFd(), 0, EpollAccessor.EPOLL_CTL_MOD, event) < 0) {
            throw HttpClientException.instance("internal error: epoll_ctl failure [op=").put(op)
                    .put(", errno=").put(nf.errno())
                    .put(']');
        }
        return epoll.poll(timeout);
    }

    @Override
    protected void setupIoWait() {
        if (epoll.control(socket.getFd(), 0, EpollAccessor.EPOLL_CTL_ADD, EpollAccessor.EPOLLOUT) < 0) {
            throw HttpClientException.instance("internal error: epoll_ctl failure [cmd=add, errno=").put(nf.errno()).put(']');
        }
    }
}
