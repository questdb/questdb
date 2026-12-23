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

public class ChunkedResponseTest {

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

        String[] wireFragments = createChunks(rnd, encoded.toString(), fragCount);
        assertResponse(input, wireFragments);
        assertResponse(input, wireFragments, input.length());
        if (input.length() > 0) {
            assertChunkFailure(wireFragments, input.length() - 1, "response body exceeds the limit");
        }
    }

    @Test
    public void testMaxResponseBodySizeAndMalformedChunkSize() {
        final long memSize = 64;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            assertChunkFailure(mem, memSize, 4, "5\r\n12345\r\n0\r\n\r\n", "response body exceeds the limit");
            assertChunkFailure(mem, memSize, 4, "2\r\nab\r\n3\r\ncde\r\n0\r\n\r\n", "response body exceeds the limit");
            assertChunkFailure(mem, memSize, 1024, "1000000000000000\r\n", "malformed chunk size");
            assertChunkFailure(mem, memSize, 1024, "1".repeat(64), "malformed chunk size");
            assertChunkFailure(mem, memSize, 1024, "1\r\naXX", "malformed chunk");
            assertResponse("abcd", new String[]{"2\r\nab\r\n2\r\ncd\r\n0\r\n\r\n"}, 4);
            assertResponse("abcd", new String[]{"4\r\nabcd\r\n0\r\n\r\n"}, 4);
            assertResponse("", new String[]{"0\r\n\r\n"}, 0);

            final AbstractChunkedResponse timeoutRsp = new AbstractChunkedResponse(mem, mem + memSize, -1) {
                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    throw HttpClientException.instance("unexpected recv");
                }
            };
            timeoutRsp.begin(mem, mem, 64);
            try {
                timeoutRsp.recv(0);
                Assert.fail("expected timeout");
            } catch (HttpClientException expected) {
                Assert.assertTrue(expected.isTimeout());
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testRecvAfterCompletionReturnsNullWithoutReadingAgain() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long memSize = 64;
            final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
            try {
                final int[] completed = new int[1];
                final AbstractChunkedResponse rsp = new AbstractChunkedResponse(mem, mem + memSize, 1_000) {
                    @Override
                    protected void onResponseComplete(boolean hasTrailingBytes) {
                        completed[0]++;
                    }

                    @Override
                    protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                        throw new AssertionError("recvOrDie must not be called after the terminal chunk");
                    }
                };

                beginWith(rsp, mem, "2\r\nok\r\n0\r\n\r\n");
                Fragment f = rsp.recv();
                Assert.assertNotNull(f);
                Assert.assertEquals(2, f.hi() - f.lo());
                Assert.assertNull(rsp.recv());
                Assert.assertNull(rsp.recv());
                Assert.assertNull(rsp.recv(0));
                Assert.assertEquals(1, completed[0]);

                completed[0] = 0;
                beginWith(rsp, mem, "2\r\nok\r\n0\r\n\r\nEXTRA");
                Assert.assertNotNull(rsp.recv());
                Assert.assertNull(rsp.recv());
                Assert.assertNull(rsp.recv());
                Assert.assertEquals(1, completed[0]);

                completed[0] = 0;
                beginWith(rsp, mem, "0\r\n\r\n");
                Assert.assertNull(rsp.recv());
                Assert.assertNull(rsp.recv());
                Assert.assertEquals(1, completed[0]);

                // begin() must reset the terminal state for the next response.
                completed[0] = 0;
                beginWith(rsp, mem, "3\r\nabc\r\n0\r\n\r\n");
                f = rsp.recv();
                Assert.assertNotNull(f);
                Assert.assertEquals(3, f.hi() - f.lo());
                Assert.assertNull(rsp.recv());
                Assert.assertNull(rsp.recv());
                Assert.assertEquals(1, completed[0]);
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

    private static void assertChunkFailure(long mem, long memSize, long maxBodySize, String wire, String expectedError) {
        final AbstractChunkedResponse rsp = new AbstractChunkedResponse(mem, mem + memSize, -1) {
            int offset = 0;

            @Override
            protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                final int n = Math.min(wire.length() - offset, (int) (bufHi - bufLo));
                for (int i = 0; i < n; i++) {
                    Unsafe.putByte(bufLo + i, (byte) wire.charAt(offset++));
                }
                return n;
            }
        };
        rsp.begin(mem, mem, maxBodySize);
        try {
            while (rsp.recv(1_000) != null) {
            }
            Assert.fail("expected failure: " + expectedError);
        } catch (HttpClientException expected) {
            TestUtils.assertContains(expected.getMessage(), expectedError);
        }
    }

    private static void assertChunkFailure(String[] fragments, long maxBodySize, String expectedError) {
        try {
            assertResponse("", fragments, maxBodySize);
            Assert.fail("expected failure: " + expectedError);
        } catch (HttpClientException expected) {
            TestUtils.assertContains(expected.getMessage(), expectedError);
        }
    }

    private static void assertResponse(CharSequence expected, String[] fragments) {
        assertResponse(expected, fragments, Long.MAX_VALUE);
    }

    private static void assertResponse(CharSequence expected, String[] fragments, long maxResponseBodySize) {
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
            rsp.begin(mem, mem, maxResponseBodySize);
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

    private static void beginWith(AbstractChunkedResponse rsp, long mem, String wire) {
        for (int i = 0; i < wire.length(); i++) {
            Unsafe.putByte(mem + i, (byte) wire.charAt(i));
        }
        rsp.begin(mem, mem + wire.length(), Long.MAX_VALUE);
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

    static {
        Os.init();
    }
}