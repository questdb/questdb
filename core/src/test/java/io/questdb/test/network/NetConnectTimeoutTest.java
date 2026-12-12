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

package io.questdb.test.network;

import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.Os;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.net.ServerSocket;
import java.util.concurrent.TimeUnit;

public class NetConnectTimeoutTest {
    private static final NetworkFacade NF = NetworkFacadeImpl.INSTANCE;

    @Test
    public void testConnectRefusedReturnsErrorNotTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int port = closedPort();
            final ConnectResult result = connect("127.0.0.1", port, 5_000);
            Assert.assertEquals("refused connect must return -1 [" + result + ']', -1, result.rc());
            Assert.assertEquals("refused connect must set ECONNREFUSED [" + result + ']', expectedConnRefusedErrno(), result.errno());
        });
    }

    @Test
    public void testConnectSucceedsWithinTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket server = new ServerSocket(0)) {
                final ConnectResult result = connect("127.0.0.1", server.getLocalPort(), 5_000);
                Assert.assertEquals("connect failed [" + result + ']', 0, result.rc());
            }
        });
    }

    @Test
    public void testConnectToBlackholeTimesOut() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // TEST-NET-1 (RFC 5737) drops SYNs on routed hosts and fails unreachable on isolated hosts
            final long startNanos = System.nanoTime();
            final ConnectResult result = connect("192.0.2.1", 9009, 500);
            final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            Assert.assertTrue("connect took " + elapsedMillis + " ms [" + result + ']', elapsedMillis < 5_000);
            assertBlackholeFailure(result, elapsedMillis);
            if (result.rc() == NetworkFacade.CONNECT_TIMEOUT) {
                Assert.assertTrue("timed out early after " + elapsedMillis + " ms [" + result + ']', elapsedMillis >= 400);
            }
        });
    }

    @Test
    public void testConnectZeroAndNegativeTimeoutHandled() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Non-positive budgets must never reach poll()/select() as an invalid negative timeout
            final int[] budgets = {0, -1, -100, Integer.MIN_VALUE};
            try (ServerSocket server = new ServerSocket(0)) {
                for (int timeout : budgets) {
                    final ConnectResult result = connect("127.0.0.1", server.getLocalPort(), timeout);
                    if (result.rc() == NetworkFacade.CONNECT_TIMEOUT) {
                        Assert.assertEquals("timeout=" + timeout + ", " + result, expectedTimedOutErrno(), result.errno());
                    } else {
                        Assert.assertEquals("timeout=" + timeout + ", " + result, 0, result.rc());
                    }
                }
            }
            final int refusedPort = closedPort();
            for (int timeout : budgets) {
                final ConnectResult result = connect("127.0.0.1", refusedPort, timeout);
                if (result.rc() == NetworkFacade.CONNECT_TIMEOUT) {
                    Assert.assertEquals("timeout=" + timeout + ", " + result, expectedTimedOutErrno(), result.errno());
                } else {
                    Assert.assertEquals("timeout=" + timeout + ", " + result, -1, result.rc());
                    Assert.assertEquals("timeout=" + timeout + ", " + result, expectedConnRefusedErrno(), result.errno());
                }
            }
            for (int timeout : budgets) {
                final long startNanos = System.nanoTime();
                final ConnectResult result = connect("192.0.2.1", 9009, timeout);
                final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertTrue("connect took " + elapsedMillis + " ms [timeout=" + timeout + ", " + result + ']', elapsedMillis < 1_000);
                assertBlackholeFailure(result, elapsedMillis);
            }
        });
    }

    private static void assertBlackholeFailure(ConnectResult result, long elapsedMillis) {
        final int rc = result.rc();
        final int errno = result.errno();
        final int timedOutErrno = expectedTimedOutErrno();
        if (rc == NetworkFacade.CONNECT_TIMEOUT) {
            Assert.assertEquals(
                    "CONNECT_TIMEOUT must set ETIMEDOUT [elapsedMillis=" + elapsedMillis + ", " + result + ']',
                    timedOutErrno,
                    errno
            );
            return;
        }
        Assert.assertEquals(
                "non-timeout connect failure must return -1 [elapsedMillis=" + elapsedMillis + ", " + result + ']',
                -1,
                rc
        );
        Assert.assertTrue("connect failure must set a positive errno [" + result + ']', errno > 0);
        Assert.assertNotEquals(
                "timed out connect returned -1 instead of CONNECT_TIMEOUT [elapsedMillis=" + elapsedMillis + ", " + result + ']',
                timedOutErrno,
                errno
        );
        Assert.assertNotEquals(
                "connect leaked EINPROGRESS instead of waiting [" + result + ']',
                expectedInProgressErrno(),
                errno
        );
        Assert.assertNotEquals(
                "connect leaked EWOULDBLOCK instead of waiting [" + result + ']',
                Net.EWOULDBLOCK,
                errno
        );
        Assert.assertNotEquals(
                "connect failed with EINVAL [" + result + ']',
                expectedInvalidArgErrno(),
                errno
        );
    }

    private static int closedPort() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            return server.getLocalPort();
        }
    }

    private static ConnectResult connect(String host, int port, int timeoutMillis) {
        final long fd = NF.socketTcp(true);
        Assert.assertTrue(fd > -1);
        try {
            final long addrInfo = NF.getAddrInfo(host, port);
            Assert.assertNotEquals(-1, addrInfo);
            try {
                final int rc = NF.connectAddrInfoTimeout(fd, addrInfo, timeoutMillis);
                // Capture errno before freeAddrInfo() or close() can overwrite it
                final int errno = rc != 0 ? NF.errno() : 0;
                return new ConnectResult(rc, errno);
            } finally {
                NF.freeAddrInfo(addrInfo);
            }
        } finally {
            NF.close(fd);
        }
    }

    private static int expectedConnRefusedErrno() {
        return switch (Os.type) {
            case Os.LINUX -> 111; // ECONNREFUSED
            case Os.DARWIN, Os.FREEBSD -> 61; // ECONNREFUSED
            case Os.WINDOWS -> 10_061; // WSAECONNREFUSED
            default -> throw new UnsupportedOperationException("unsupported OS: " + Os.name);
        };
    }

    private static int expectedInProgressErrno() {
        return switch (Os.type) {
            case Os.LINUX -> 115; // EINPROGRESS
            case Os.DARWIN, Os.FREEBSD -> 36; // EINPROGRESS
            case Os.WINDOWS -> 10_036; // WSAEINPROGRESS
            default -> throw new UnsupportedOperationException("unsupported OS: " + Os.name);
        };
    }

    private static int expectedInvalidArgErrno() {
        return switch (Os.type) {
            case Os.LINUX, Os.DARWIN, Os.FREEBSD -> 22; // EINVAL
            case Os.WINDOWS -> 10_022; // WSAEINVAL
            default -> throw new UnsupportedOperationException("unsupported OS: " + Os.name);
        };
    }

    private static int expectedTimedOutErrno() {
        return switch (Os.type) {
            case Os.LINUX -> 110; // ETIMEDOUT
            case Os.DARWIN, Os.FREEBSD -> 60; // ETIMEDOUT
            case Os.WINDOWS -> 10_060; // WSAETIMEDOUT
            default -> throw new UnsupportedOperationException("unsupported OS: " + Os.name);
        };
    }

    private record ConnectResult(int rc, int errno) {
    }
}
