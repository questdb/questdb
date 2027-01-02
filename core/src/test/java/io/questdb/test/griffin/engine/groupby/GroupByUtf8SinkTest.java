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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.groupby.FastGroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByUtf8Sink;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class GroupByUtf8SinkTest extends AbstractCairoTest {

    @Test
    public void testClear() throws Exception {
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                sink.put("foobar");
                TestUtils.assertEquals("foobar", sink);

                sink.clear();
                Assert.assertEquals(0, sink.size());

                sink.put("barbaz");
                TestUtils.assertEquals("barbaz", sink);
            }
        });
    }

    @Test
    public void testPtrAddressesFirstByte() throws Exception {
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                DirectUtf8String view = new DirectUtf8String();

                // Utf8Sequence.ptr() returns -1 for a sequence without a native buffer.
                sink.of(0);
                Assert.assertEquals(-1, sink.ptr());
                Assert.assertEquals(0, sink.size());

                // A short value fits the initial allocation.
                sink.put("foo");
                TestUtils.assertEquals("foo", view.of(sink.ptr(), sink.ptr() + sink.size()));

                // Growing the buffer reallocates it; ptr() follows the new allocation.
                final String tail = Chars.repeat("0123456789", 20).toString();
                sink.put(tail);
                TestUtils.assertEquals("foo" + tail, view.of(sink.ptr(), sink.ptr() + sink.size()));

                // headerPtr() is the handle that of() accepts.
                GroupByUtf8Sink other = new GroupByUtf8Sink();
                other.of(sink.headerPtr());
                Assert.assertEquals(sink.ptr(), other.ptr());
                TestUtils.assertEquals("foo" + tail, other);

                // A cleared sink keeps its buffer: ptr() stays a valid address of an empty value.
                sink.clear();
                Assert.assertEquals(0, sink.size());
                Assert.assertTrue(sink.ptr() > 0);

                final String multiByte = "prívet мир 😀";
                sink.put(multiByte);
                TestUtils.assertEquals(multiByte, view.of(sink.ptr(), sink.ptr() + sink.size()));
            }
        });
    }

    @Test
    public void testPtrAddressesFirstByteRandom() throws Exception {
        final int N = 300;
        assertMemoryLeak(() -> {
            // 64-byte chunks: the buffer grows in place, then moves to chunks of its own
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                Rnd rnd = TestUtils.generateRandom(LOG);
                Utf8StringSink piece = new Utf8StringSink();
                Utf8StringSink expected = new Utf8StringSink();
                DirectUtf8String view = new DirectUtf8String();
                for (int i = 0; i < N; i++) {
                    piece.clear();
                    rnd.nextUtf8Str(rnd.nextInt(12), piece);
                    sink.put(piece);
                    expected.put(piece);

                    TestUtils.assertPtrCompliance(sink);
                    TestUtils.assertEquals(expected, view.of(sink.ptr(), sink.ptr() + sink.size()));
                }
            }
        });
    }

    @Test
    public void testPutCharSequence() throws Exception {
        final int N = 1000;
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                int len = 0;
                for (int i = 0; i < N; i++) {
                    sink.put(Chars.repeat("a", i));
                    len += i;
                }
                Assert.assertEquals(len, sink.size());
                for (int i = 0; i < len; i++) {
                    Assert.assertEquals('a', sink.byteAt(i));
                }
            }
        });
    }

    @Test
    public void testPutUtf8Sequence() throws Exception {
        final int N = 1000;
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                Rnd rnd = new Rnd();
                Utf8StringSink expectedSink = new Utf8StringSink();
                for (int i = 0; i < N; i++) {
                    int len = rnd.nextPositiveInt() % 20;
                    rnd.nextUtf8Str(len, expectedSink);

                    sink.put(expectedSink);
                    TestUtils.assertEquals(expectedSink, sink);
                    Assert.assertEquals(expectedSink.size(), sink.size());
                    Assert.assertEquals(expectedSink.isAscii(), sink.isAscii());
                    sink.clear();
                }
            }
        });
    }

    @Test
    public void testZeroPaddedSixPrefix() throws Exception {
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                // a long value first, so that a shorter one must not see its bytes after clear()
                final String[] values = {"abcdefghijk", "", "a", "ab", "abcde", "abcdef", "abcdefg", "żółw", "x", "😀"};
                for (String value : values) {
                    sink.clear();
                    sink.put(new Utf8String(value));
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    long expected = 0;
                    for (int i = 0, n = Math.min(bytes.length, 6); i < n; i++) {
                        expected |= (bytes[i] & 0xffL) << (8 * i);
                    }
                    Assert.assertEquals(value, expected, sink.zeroPaddedSixPrefix());
                }
            }
        });
    }

    @Test
    public void testPutUtf8SequenceAscii() throws Exception {
        final int N = 1000;
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                Rnd rnd = new Rnd();
                Utf8StringSink expectedSink = new Utf8StringSink();
                TestUtils.assertEquals(expectedSink.asAsciiCharSequence(), sink.asAsciiCharSequence());
                Assert.assertEquals(expectedSink.size(), sink.size());
                Assert.assertEquals(expectedSink.isAscii(), sink.isAscii());
                for (int i = 0; i < N; i++) {
                    int len = rnd.nextPositiveInt() % 20;
                    rnd.nextUtf8AsciiStr(len, expectedSink);

                    sink.put(expectedSink);
                    TestUtils.assertEquals(expectedSink, sink);
                    TestUtils.assertEquals(expectedSink.asAsciiCharSequence(), sink.asAsciiCharSequence());
                    Assert.assertEquals(expectedSink.size(), sink.size());
                    Assert.assertEquals(expectedSink.isAscii(), sink.isAscii());
                    sink.clear();
                }
            }
        });
    }

    @Test
    public void testToStringAndInSymbolSubqueryParity() throws Exception {
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB)) {
                GroupByUtf8Sink sink = new GroupByUtf8Sink();
                sink.setAllocator(allocator);
                Assert.assertEquals("", sink.toString());
                Assert.assertEquals("", sink.asAsciiCharSequence().toString());
                for (String value : new String[]{"", "alpha", "żółw", "😀🚀", "a,b,c"}) {
                    sink.clear();
                    sink.put(new Utf8String(value));
                    Assert.assertEquals(value, sink.toString());
                    Assert.assertEquals(value, sink.asAsciiCharSequence().toString());
                }
            }

            execute("CREATE TABLE t (x INT, s SYMBOL)");
            execute("INSERT INTO t VALUES (1, 'alpha'), (2, 'zeta'), (3, 'żółw'), (4, 'alpha,zeta'), (5, ''), (6, NULL)");
            execute("CREATE TABLE w (v VARCHAR)");
            execute("INSERT INTO w VALUES ('alpha'), ('zeta'), (NULL)");

            final String[] queries = {
                    "SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT max(v) FROM w) ORDER BY x",
                    "SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT min(v) FROM w) ORDER BY x",
                    "SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT string_agg(v, ',') FROM w) ORDER BY x",
            };
            final String[] expected = {
                    "x\n2\n2\n",
                    "x\n1\n1\n",
                    "x\n4\n4\n",
            };

            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (int i = 0; i < queries.length; i++) {
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        if (mode == QueryEngine.BATCH) {
                            assertQuery(queries[i]).noRandomAccess().returns(expected[i]);
                        } else {
                            assertQuery(queries[i]).returns(expected[i]);
                        }
                    }
                }
                // Multi-byte UTF-8 and empty string values through max(v) / min(v) / string_agg(v, ',').
                execute("TRUNCATE TABLE w");
                execute("INSERT INTO w VALUES (''), ('żółw')");
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    if (mode == QueryEngine.BATCH) {
                        assertQuery("SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT max(v) FROM w) ORDER BY x")
                                .noRandomAccess()
                                .returns("x\n3\n3\n");
                        assertQuery("SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT min(v) FROM w) ORDER BY x")
                                .noRandomAccess()
                                .returns("x\n5\n5\n");
                    } else {
                        assertQuery("SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT max(v) FROM w) ORDER BY x")
                                .returns("x\n3\n3\n");
                        assertQuery("SELECT x FROM (SELECT x, s FROM t UNION ALL SELECT x, s FROM t) WHERE s IN (SELECT min(v) FROM w) ORDER BY x")
                                .returns("x\n5\n5\n");
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }
}
