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
 * Runs a hook between connect() and the caller's read of its errno. Keeps that errno, because
 * a native sleep in the hook overwrites it on macOS.
 */
public abstract class ConnectHookNetworkFacade extends NetworkFacadeImpl {
    private int connectErrno;

    @Override
    public int connectAddrInfo(long fd, long pAddrInfo) {
        final int rc = super.connectAddrInfo(fd, pAddrInfo);
        connectErrno = rc != 0 ? super.errno() : 0;
        onConnect();
        return rc;
    }

    @Override
    public int errno() {
        final int errno = connectErrno != 0 ? connectErrno : super.errno();
        connectErrno = 0;
        return errno;
    }

    protected abstract void onConnect();
}
