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

package io.questdb.test.cutlass.http.client;


import io.questdb.cutlass.http.client.AbstractResponse;
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

public class ResponseTest {
    private static final long NO_LIMIT = -1;
    private static final int RECV_NO_ARG = Integer.MIN_VALUE;
    // a recv() that never times out fails here instead of spinning until the JUnit timeout
    private static final long SPIN_GUARD_NANOS = TimeUnit.SECONDS.toNanos(2);

    @Test
    public void testMaxResponseBodySizeTable() throws Exception {
        // {bytes already in the buffer, Content-Length, limit or NO_LIMIT for the 3-argument begin()}
        final long[][] cases = {
                {4, 4, 4},
                {5, 5, 4},
                {10, 4, 4},
                {4, 4, NO_LIMIT},
                {0, 0, 0},
        };
        TestUtils.assertMemoryLeak(() -> {
            final long memSize = 16;
            final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < 10; i++) {
                    Unsafe.putByte(mem + i, (byte) ('a' + i));
                }
                final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, -1) {
                    @Override
                    protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                        throw new AssertionError("the whole body is already in the buffer");
                    }
                };
                Assert.assertEquals(mem, rsp.lo());
                Assert.assertEquals(mem, rsp.hi());
                Assert.assertNull(rsp.recv());
                final StringSink actual = new StringSink();
                for (long[] c : cases) {
                    actual.put(c[0]).put(' ').put(c[1]).put(' ').put(c[2] == NO_LIMIT ? "none" : Long.toString(c[2])).put(" -> ");
                    try {
                        if (c[2] == NO_LIMIT) {
                            rsp.begin(mem, mem + c[0], c[1]);
                        } else {
                            rsp.begin(mem, mem + c[0], c[1], c[2]);
                        }
                        final StringSink body = new StringSink();
                        Fragment fragment;
                        while ((fragment = rsp.recv()) != null) {
                            for (long p = fragment.lo(); p < fragment.hi(); p++) {
                                body.put((char) Unsafe.getByte(p));
                            }
                        }
                        actual.put("body: ").put(body);
                    } catch (HttpClientException e) {
                        actual.put("error: ").put(e.getFlyweightMessage());
                    }
                    actual.put('\n');
                }
                TestUtils.assertEquals(
                        """
                                4 4 4 -> body: abcd
                                5 5 4 -> error: response body exceeds the limit [contentLength=5, maxResponseBodySize=4]
                                10 4 4 -> body: abcd
                                4 4 none -> body: abcd
                                0 0 0 -> body:\s
                                """,
                        actual
                );

                // A rejected begin() resets stale pointers from an undrained body before throwing
                rsp.begin(mem + 2, mem + 10, 8, 8);
                try {
                    rsp.begin(mem, mem + 5, 5, 4);
                    Assert.fail("begin() must reject bodies over the limit");
                } catch (HttpClientException e) {
                    TestUtils.assertEquals("response body exceeds the limit [contentLength=5, maxResponseBodySize=4]", e.getFlyweightMessage());
                }
                Assert.assertEquals(mem, rsp.lo());
                Assert.assertEquals(mem, rsp.hi());
                Assert.assertNull(rsp.recv());

                rsp.begin(mem, mem + 4, 4, 4);
                final Fragment recovered = rsp.recv();
                Assert.assertNotNull(recovered);
                final StringSink recoveredBody = new StringSink();
                for (long p = recovered.lo(); p < recovered.hi(); p++) {
                    recoveredBody.put((char) Unsafe.getByte(p));
                }
                TestUtils.assertEquals("abcd", recoveredBody);
                Assert.assertNull(rsp.recv());
            } finally {
                Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNoSplit() {
        String[] expectedFragments = {
                "abcdefghjklzxnmd0123456789"
        };
        String[] actualFragments = {
                "abcdefghjklzxnmd0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    @Test(timeout = 10_000)
    public void testRecvTimeoutAndZeroBudget() throws Exception {
        // {constructor default timeout, recv(timeout) argument or RECV_NO_ARG to call recv()}
        final int[][] cases = {
                {-1, 50},
                {50, RECV_NO_ARG},
                {-1, 0},
        };
        TestUtils.assertMemoryLeak(() -> {
            for (int[] c : cases) {
                assertRecvTimesOut(c[0], c[1]);
            }
        });
    }

    @Test
    public void testSplit1() {
        String[] expectedFragments = {
                "abcdefghjklzxnmd",
                "0123456789"
        };
        String[] actualFragments = {
                "abcdefghjklzxnmd",
                "0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    @Test
    public void testSplit2() {
        String[] expectedFragments = {
                "abcdefghjklzxnmd0123456789"
        };
        String[] actualFragments = {
                "",
                "",
                "",
                "",
                "abcdefghjklzxnmd0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    @Test
    public void testSplit3() {
        String[] expectedFragments = {
                "abcdefg",
                "hjklzxnmd",
                "0123456789"
        };
        String[] actualFragments = {
                "abcdefg",
                "hjklzxnmd",
                "0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    private static void assertRecvTimesOut(int defaultTimeout, int recvTimeout) {
        final long memSize = 64;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final long startNanos = System.nanoTime();
            // the peer stays connected but never sends a body byte
            final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, defaultTimeout) {
                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    if (System.nanoTime() - startNanos > SPIN_GUARD_NANOS) {
                        throw new AssertionError("recv() kept polling past its total timeout [defaultTimeout="
                                + defaultTimeout + ", recvTimeout=" + recvTimeout + ']');
                    }
                    Os.sleep(1);
                    return 0;
                }
            };
            rsp.begin(mem, mem, 10);
            try {
                if (recvTimeout == RECV_NO_ARG) {
                    rsp.recv();
                } else {
                    rsp.recv(recvTimeout);
                }
                Assert.fail("recv() must time out [defaultTimeout=" + defaultTimeout + ", recvTimeout=" + recvTimeout + ']');
            } catch (HttpClientException e) {
                TestUtils.assertContains(e.getMessage(), "timed out");
                Assert.assertTrue(e.isTimeout());
                Assert.assertFalse(e.isStopped());
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assertResponse(String[] expectedFragments, String[] actualFragments) {
        long memSize = 4096;
        long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, -1) {
                int fragIndex = 0;
                int fragOffset = 0;

                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    String frag = actualFragments[fragIndex];
                    int fragLen = frag.length() - fragOffset;
                    int bufRemaining = (int) (bufHi - bufLo);

                    final int n;
                    final int o = fragOffset;
                    if (fragLen <= bufRemaining) {
                        fragIndex++;
                        fragOffset = 0;
                        n = fragLen;
                    } else {
                        fragOffset += bufRemaining;
                        n = bufRemaining;
                    }
                    for (int i = 0; i < n; i++) {
                        Unsafe.putByte(bufLo + i, (byte) frag.charAt(o + i));
                    }
                    return n;
                }
            };

            StringSink sink = new StringSink();
            for (String expectedFragment : expectedFragments) {
                rsp.begin(mem, mem, expectedFragment.length());
                Fragment fragment = rsp.recv();
                Assert.assertNotNull(fragment);
                sink.clear();
                for (long p = rsp.lo(); p < rsp.hi(); p++) {
                    sink.put((char) Unsafe.getByte(p));
                }
                TestUtils.assertEquals(expectedFragment, sink);
            }
            Assert.assertNull(rsp.recv());
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    static {
        Os.init();
    }
}