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

package io.questdb.test.tools;

import io.questdb.network.NetworkFacadeImpl;

/**
 * Runs {@link #onConnect()} after connect() and before the caller reads its errno, and keeps
 * that errno for the read. The hook may wait: on macOS a successful native sleep leaves
 * ETIMEDOUT in errno, which would hide the EINPROGRESS of a non-blocking connect.
 * <p>
 * Serves one client on one thread.
 */
public abstract class ConnectHookNetworkFacade extends NetworkFacadeImpl {
    private int connectErrno;
    private boolean isConnectErrnoPending;

    @Override
    public int connectAddrInfo(long fd, long pAddrInfo) {
        final int rc = super.connectAddrInfo(fd, pAddrInfo);
        connectErrno = super.errno();
        isConnectErrnoPending = rc != 0;
        onConnect();
        return rc;
    }

    @Override
    public int errno() {
        if (isConnectErrnoPending) {
            isConnectErrnoPending = false;
            return connectErrno;
        }
        return super.errno();
    }

    protected abstract void onConnect();
}
