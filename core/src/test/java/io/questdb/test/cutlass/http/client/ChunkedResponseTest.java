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


import io.questdb.cutlass.http.client.AbstractChunkedResponse;
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

public class ChunkedResponseTest {
    private static final int RECV_NO_ARG = Integer.MIN_VALUE;
    // a recv() that never times out fails here instead of spinning until the JUnit timeout
    private static final long SPIN_GUARD_NANOS = TimeUnit.SECONDS.toNanos(2);

    @Test(timeout = 10_000)
    public void testChunkSizeOverflowAndPaddingTable() throws Exception {
        // each chunk-size line is followed by the one-byte chunk "A" and the last-chunk marker
        final String[] chunkSizes = {
                "8000000000000000", // 2^63 wraps to a negative long
                "10000000000000000", // 2^64 wraps to 0, the last-chunk marker
                "10000000000000001", // 2^64 + 1 wraps to 1
                "00000000000000000001", // leading zeros carry no magnitude
        };
        TestUtils.assertMemoryLeak(() -> {
            final StringSink actual = new StringSink();
            for (String chunkSize : chunkSizes) {
                actual.put(chunkSize).put(" -> ").put(recvOutcome(chunkSize + "\r\nA\r\n0\r\n\r\n", Long.MAX_VALUE)).put('\n');
            }
            TestUtils.assertEquals(
                    """
                            8000000000000000 -> error: malformed chunk size
                            10000000000000000 -> error: malformed chunk size
                            10000000000000001 -> error: malformed chunk size
                            00000000000000000001 -> body: A
                            """,
                    actual
            );
            // a chunk-size line that fills the buffer without CRLF fails instead of asking the socket for 0 bytes
            TestUtils.assertEquals("error: malformed chunk size", recvOutcome("1".repeat(4096), Long.MAX_VALUE));
            // CR without LF, a non-hex size, and chunk data not followed by CRLF
            TestUtils.assertEquals("error: malformed chunk size", recvOutcome("1\rX\r\nA\r\n0\r\n\r\n", Long.MAX_VALUE));
            TestUtils.assertEquals("error: malformed chunk size", recvOutcome("zz\r\nA\r\n0\r\n\r\n", Long.MAX_VALUE));
            TestUtils.assertEquals("error: malformed chunk", recvOutcome("1\r\nAB\r\n0\r\n\r\n", Long.MAX_VALUE));
        });
    }

    @Test
    public void testChunkSizeSplit() {
        String[] fragments = {
                """
                10\r
                abcdefghjklzxnmd\r
                0a""",
                """
                \r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSizeSplit2() {
        String[] fragments = {
                """
                10\r
                abcdefghjklzxnmd\r
                0a\r""",
                """
                
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSizeSplit3() {
        String[] fragments = {
                """
                10\r
                abcdefghjklzxnmd\r
                0a\r
                """,
                """
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSizeSplit4() {
        String[] fragments = {
                "10\r\n" +
                        "abcdefghjklzxnmd\r",
                """
                
                0a\r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSizeSplit5() {
        String[] fragments = {
                "10\r\n" +
                        "abcdefghjklzxnmd",
                """
                \r
                0a\r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSizeSplit6() {
        String[] fragments = {
                """
                10\r
                abcdefghjklzxnmd\r
                0""",
                """
                a\r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSizeSplit7() {
        String[] fragments = {
                "10\r\n" +
                        "abcdefghjklzxnmd",
                "\r",
                """
                
                0a\r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testChunkSplit() {
        String[] fragments = {
                """
                10\r
                abcdefghjklzxnmd\r
                """,
                """
                0a\r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    @Test
    public void testFuzz() {
        Rnd rnd = TestUtils.generateRandom(null);
        int strLen = Math.max(1, rnd.nextInt(1024));
        int chunkCount = Math.max(1, rnd.nextInt(strLen));
        int fragCount = Math.max(1, rnd.nextInt(strLen));
        String input = rnd.nextString(strLen);
        String[] chunks = createChunks(rnd, input, chunkCount);

        // verify that we split chunks correctly
        StringSink actual = new StringSink();
        for (String c : chunks) {
            actual.put(c);
        }
        TestUtils.assertEquals(input, actual);

        StringSink encoded = new StringSink();
        for (String c : chunks) {
            int len = c.length();
            if (len > 0) {
                Numbers.appendHex(encoded, len, false);
                encoded.put("\r\n");
                encoded.put(c);
                encoded.put("\r\n");
            }
        }
        encoded.put("00\r\n");
        encoded.put("\r\n");

        assertResponse(
                input,
                createChunks(rnd, encoded.toString(), fragCount)
        );
    }

    @Test
    public void testMaxResponseBodySizeTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String[][] cases = {
                    // {wire, maxResponseBodySize, expected outcome}
                    {"4\r\nabcd\r\n0\r\n\r\n", "4", "body: abcd"},
                    {"5\r\nabcde\r\n0\r\n\r\n", "4", "error: response body exceeds the limit [maxResponseBodySize=4]"},
                    {"2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n", "4", "body: abcd"},
                    {"2\r\nab\r\n3\r\ncde\r\n0\r\n\r\n", "4", "error: response body exceeds the limit [maxResponseBodySize=4]"},
                    {"0\r\n\r\n", "0", "body: "},
                    {"1\r\nA\r\n0\r\n\r\n", "0", "error: response body exceeds the limit [maxResponseBodySize=0]"},
            };
            for (String[] c : cases) {
                TestUtils.assertEquals(c[0], c[2], recvOutcome(c[0], Long.parseLong(c[1])));
            }
        });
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
    public void testRecvWithoutBeginUsesBufferStart() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long memSize = 4096;
            final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
            try {
                final String wire = "2\r\nok\r\n0\r\n\r\n";
                final AbstractChunkedResponse rsp = new AbstractChunkedResponse(mem, mem + memSize, -1) {
                    boolean isSent;

                    @Override
                    protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                        Assert.assertEquals(mem, bufLo);
                        Assert.assertEquals(mem + memSize, bufHi);
                        Assert.assertFalse(isSent);
                        for (int i = 0, n = wire.length(); i < n; i++) {
                            Unsafe.putByte(bufLo + i, (byte) wire.charAt(i));
                        }
                        isSent = true;
                        return wire.length();
                    }
                };
                Assert.assertEquals(mem, rsp.lo());
                Assert.assertEquals(mem, rsp.hi());
                final StringSink body = new StringSink();
                Fragment fragment;
                while ((fragment = rsp.recv()) != null) {
                    for (long p = fragment.lo(); p < fragment.hi(); p++) {
                        body.put((char) Unsafe.getByte(p));
                    }
                }
                TestUtils.assertEquals("ok", body);
                // After reading a chunk, dataAddr points past mem; begin(lo, hi) resets lo() and hi() to lo
                Assert.assertNotEquals(mem, rsp.lo());
                rsp.begin(mem + 1, mem + 1);
                Assert.assertEquals(mem + 1, rsp.lo());
                Assert.assertEquals(mem + 1, rsp.hi());
            } finally {
                Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSingleFragment() {
        String[] fragments = {
                """
                10\r
                abcdefghjklzxnmd\r
                0a\r
                0123456789\r
                00\r
                \r
                """
        };
        assertResponse("abcdefghjklzxnmd0123456789", fragments);
    }

    private static void assertRecvTimesOut(int defaultTimeout, int recvTimeout) {
        final long memSize = 4096;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final long startNanos = System.nanoTime();
            // the chunk-size line never ends: the peer dribbles '0' every 2 ms
            final AbstractChunkedResponse rsp = new AbstractChunkedResponse(mem, mem + memSize, defaultTimeout) {
                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    if (System.nanoTime() - startNanos > SPIN_GUARD_NANOS) {
                        throw new AssertionError("recv() kept reading past its total timeout [defaultTimeout="
                                + defaultTimeout + ", recvTimeout=" + recvTimeout + ']');
                    }
                    Os.sleep(2);
                    Unsafe.putByte(bufLo, (byte) '0');
                    return 1;
                }
            };
            rsp.begin(mem, mem);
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

    private static void assertResponse(CharSequence expected, String[] fragments) {
        long memSize = 4096;
        long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final AbstractChunkedResponse rsp = new AbstractChunkedResponse(mem, mem + memSize, -1) {
                int fragIndex = 0;
                int fragOffset = 0;

                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    String frag = fragments[fragIndex];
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
            Fragment fragment;
            rsp.begin(mem, mem);
            while ((fragment = rsp.recv()) != null) {
                for (long p = fragment.lo(); p < fragment.hi(); p++) {
                    sink.put((char) Unsafe.getByte(p));
                }
            }
            TestUtils.assertEquals(expected, sink);
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static String[] createChunks(Rnd rnd, String str, int chunkCount) {
        final ObjList<String> chunks = new ObjList<>();
        int len = str.length();
        int[] splits = new int[chunkCount + 1];
        splits[0] = 0;
        for (int i = 1; i < chunkCount; i++) {
            splits[i] = rnd.nextInt(len);
        }
        splits[chunkCount] = len;
        Arrays.sort(splits);
        for (int i = 0; i < chunkCount; i++) {
            int lo = splits[i];
            int hi = splits[i + 1];
            if (lo < hi) {
                chunks.add(str.substring(lo, hi));
            }
        }

        // copy non-zero len chunks
        String[] array = new String[chunks.size()];
        for (int i = 0, n = chunks.size(); i < n; i++) {
            array[i] = chunks.getQuick(i);
            Assert.assertNotEquals(0, array[i].length());
        }
        return array;
    }

    private static String recvOutcome(String wire, long maxResponseBodySize) {
        final long memSize = 4096;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final AbstractChunkedResponse rsp = new AbstractChunkedResponse(mem, mem + memSize, -1) {
                boolean isSent;

                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    if (isSent) {
                        throw new HttpClientException("peer disconnect");
                    }
                    Assert.assertTrue(bufHi - bufLo >= wire.length());
                    for (int i = 0, n = wire.length(); i < n; i++) {
                        Unsafe.putByte(bufLo + i, (byte) wire.charAt(i));
                    }
                    isSent = true;
                    return wire.length();
                }
            };
            final StringSink body = new StringSink();
            rsp.begin(mem, mem, maxResponseBodySize);
            try {
                Fragment fragment;
                while ((fragment = rsp.recv()) != null) {
                    for (long p = fragment.lo(); p < fragment.hi(); p++) {
                        body.put((char) Unsafe.getByte(p));
                    }
                }
                return "body: " + body;
            } catch (HttpClientException e) {
                return "error: " + e.getMessage();
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    static {
        Os.init();
    }
}