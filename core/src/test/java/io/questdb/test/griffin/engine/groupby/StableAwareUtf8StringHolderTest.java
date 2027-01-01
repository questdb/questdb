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

import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.engine.groupby.FastGroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.StableAwareUtf8StringHolder;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestDirectUtf8String;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class StableAwareUtf8StringHolderTest extends AbstractCairoTest {

    @Test
    public void testClearAndSet() throws Exception {
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1GB)) {
                StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);
                holder.clearAndSet(new Utf8String("foobar"));
                TestUtils.assertEquals("foobar", holder);

                holder.clearAndSet(new Utf8String("barbaz"));
                TestUtils.assertEquals("barbaz", holder);
            }
        });
    }

    @Test
    public void testClearAndSetDirect() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1GB);
                    DirectUtf8Sink directSink = new DirectUtf8Sink(16)
            ) {
                directSink.put("barbaz");
                TestDirectUtf8String stableDirectString = new TestDirectUtf8String(true);
                stableDirectString.of(directSink.lo(), directSink.hi());
                StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);

                // store a non-stable sequence
                holder.of(0).clearAndSet(new Utf8String("foobar"));
                Assert.assertTrue(holder.isAscii());
                TestUtils.assertEquals("foobar", holder);
                assertPtrAddressesContent(holder);
                long foobarPtr = holder.colouredPtr();

                // store a direct sequence into a new location
                holder.of(0).clearAndSet(stableDirectString);
                // direct string doesn't copy ascii flag
                Assert.assertFalse(holder.isAscii());
                TestUtils.assertEquals("barbaz", holder);
                assertPtrAddressesContent(holder);
                long barbazPtr = holder.colouredPtr();

                // store a direct sequence into the original location of the non-direct string
                holder.of(foobarPtr).clearAndSet(stableDirectString);
                Assert.assertFalse(holder.isAscii());
                assertPtrAddressesContent(holder);
                TestUtils.assertEquals("barbaz", holder);

                // now add a non-direct string without changing the address
                holder.clearAndSet(new Utf8String("something_else"));
                Assert.assertTrue(holder.isAscii());
                assertPtrAddressesContent(holder);
                TestUtils.assertEquals("something_else", holder);

                // and re-add the direct string. again, without changing the address
                holder.clearAndSet(stableDirectString);
                Assert.assertFalse(holder.isAscii());
                assertPtrAddressesContent(holder);
                TestUtils.assertEquals("barbaz", holder);

                // store a non-direct long char sequence into the original location of the direct string
                holder.of(barbazPtr).clearAndSet(new Utf8String("foobarfoobarfoobarfoobarfoobarfoobarfoobarfoobarfoobar"));
                Assert.assertTrue(holder.isAscii());
                assertPtrAddressesContent(holder);
                TestUtils.assertEquals("foobarfoobarfoobarfoobarfoobarfoobarfoobarfoobarfoobar", holder);
            }
        });
    }

    @Test
    public void testClearAndSetDirect_fuzzed() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1GB);
                    DirectUtf8Sink directSink = new DirectUtf8Sink(16)
            ) {
                Utf8StringSink sink = new Utf8StringSink();
                final StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);
                Rnd rnd = TestUtils.generateRandom(null);
                TestDirectUtf8String stableDirectString = new TestDirectUtf8String(true);
                for (int i = 0; i < 1_000; i++) {
                    boolean useDirect = rnd.nextBoolean();
                    int size = rnd.nextPositiveInt() % 100;
                    if (size == 99) {
                        holder.clearAndSet(null);
                        assertPtrAddressesContent(holder);
                        Assert.assertTrue(holder.isAscii());
                        Assert.assertEquals(0, holder.size());
                    } else if (useDirect) {
                        directSink.clear();
                        rnd.nextUtf8Str(size, directSink);
                        stableDirectString.of(directSink.lo(), directSink.hi());
                        holder.clearAndSet(stableDirectString);
                        // Direct mode: ptr() is the address of the stable source.
                        Assert.assertEquals(directSink.lo(), holder.ptr());
                        assertPtrAddressesContent(holder);
                        Assert.assertFalse(holder.isAscii());
                        TestUtils.assertEquals(stableDirectString, holder);
                    } else {
                        sink.clear();
                        rnd.nextUtf8Str(size, sink);
                        holder.clearAndSet(sink);
                        assertPtrAddressesContent(holder);
                        Assert.assertEquals(sink.isAscii(), holder.isAscii());
                        TestUtils.assertEquals(sink, holder);
                    }
                }
            }
        });
    }

    @Test
    public void testPtrAddressesFirstByte() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1GB);
                    DirectUtf8Sink directSink = new DirectUtf8Sink(16)
            ) {
                final String directValue = "STATE STREET SPDR PORTFOLIO S&";
                directSink.put(directValue);
                TestDirectUtf8String stableDirectString = new TestDirectUtf8String(true);
                stableDirectString.of(directSink.lo(), directSink.hi());
                StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);
                DirectUtf8String view = new DirectUtf8String();

                // Utf8Sequence.ptr() returns -1 for a sequence without a native buffer.
                holder.of(0);
                Assert.assertEquals(-1, holder.ptr());

                // Copy mode: ptr() addresses the copied bytes, past the holder's header.
                holder.clearAndSet(new Utf8String("tiny"));
                TestUtils.assertEquals("tiny", view.of(holder.ptr(), holder.ptr() + holder.size()));

                // Direct mode at the same location: ptr() is the address of the stable source.
                holder.clearAndSet(stableDirectString);
                Assert.assertEquals(directSink.lo(), holder.ptr());
                TestUtils.assertEquals(directValue, view.of(holder.ptr(), holder.ptr() + holder.size()));

                // colouredPtr() is the handle that of() accepts: it restores direct mode.
                StableAwareUtf8StringHolder other = new StableAwareUtf8StringHolder();
                other.setAllocator(allocator);
                other.of(holder.colouredPtr());
                Assert.assertEquals(directSink.lo(), other.ptr());

                // Back to copy mode with a value that outgrows the buffer, so it reallocates.
                final String multiByte = "prívet мир 😀 " + Chars.repeat("0123456789", 10);
                holder.clearAndSet(new Utf8String(multiByte));
                TestUtils.assertEquals(multiByte, view.of(holder.ptr(), holder.ptr() + holder.size()));

                // An empty value keeps the buffer.
                holder.clearAndSet(Utf8String.EMPTY);
                Assert.assertEquals(0, holder.size());
                Assert.assertTrue(holder.ptr() > 0);
            }
        });
    }

    @Test
    public void testPutSplitString() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1GB);
                    MemoryCARW auxMem = Vm.getCARWInstance(1024, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
                    MemoryCARW dataMem = Vm.getCARWInstance(1024, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);
                Assert.assertEquals(0, holder.size());

                VarcharTypeDriver.appendValue(auxMem, dataMem, new Utf8String("foobarbaz"));
                Utf8Sequence splitString = VarcharTypeDriver.getSplitValue(auxMem, dataMem, 0, 1);

                holder.clearAndSet(splitString);
                Assert.assertEquals(holder.size(), 9);
                Assert.assertTrue(holder.isAscii());
                TestUtils.assertEquals("foobarbaz", splitString);
            }
        });
    }

    @Test
    public void testPutUtf8Sequence() throws Exception {
        final int N = 1000;
        assertMemoryLeak(() -> {
            try (GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1GB)) {
                StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);
                Assert.assertEquals(0, holder.size());

                for (int i = 0; i < 3; i++) {
                    holder.clearAndSet(Utf8String.EMPTY);
                    Assert.assertEquals(0, holder.size());
                }

                Utf8StringSink sink = new Utf8StringSink();
                sink.put(Chars.repeat("a", N));
                holder.clearAndSet(sink);
                Assert.assertEquals(holder.size(), N);
                for (int i = 0; i < N; i++) {
                    Assert.assertEquals((byte) 'a', holder.byteAt(i));
                }
            }
        });
    }

    @Test
    public void testToStringDirectAndCopied() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    GroupByAllocator allocator = new FastGroupByAllocator(64, Numbers.SIZE_1MB);
                    DirectUtf8Sink directSink = new DirectUtf8Sink(64)
            ) {
                StableAwareUtf8StringHolder holder = new StableAwareUtf8StringHolder();
                holder.setAllocator(allocator);
                Assert.assertEquals("", holder.toString());
                Assert.assertEquals("", holder.asAsciiCharSequence().toString());

                TestDirectUtf8String stableDirectString = new TestDirectUtf8String(true);
                for (String value : new String[]{"", "hello", "żółw", "😀🚀"}) {
                    // Non-stable (copied) path
                    holder.clearAndSet(new Utf8String(value));
                    Assert.assertEquals(value, holder.toString());
                    Assert.assertEquals(value, holder.asAsciiCharSequence().toString());

                    // Stable (direct pointer) path
                    directSink.clear();
                    directSink.put(value);
                    stableDirectString.of(directSink.lo(), directSink.hi());
                    holder.clearAndSet(stableDirectString);
                    Assert.assertEquals(value, holder.toString());
                    Assert.assertEquals(value, holder.asAsciiCharSequence().toString());
                }

                holder.clearAndSet(null);
                Assert.assertEquals("", holder.toString());
            }
        });
    }

    /**
     * Asserts the {@link Utf8Sequence#ptr()} contract: -1 for a holder without a buffer, otherwise
     * the address of the first byte. A positive address also shows that the colour bit of
     * {@link StableAwareUtf8StringHolder#colouredPtr()} does not leak into it.
     */
    private static void assertPtrAddressesContent(StableAwareUtf8StringHolder holder) {
        final long ptr = holder.ptr();
        final int size = holder.size();
        if (ptr == -1) {
            Assert.assertEquals("no buffer, but non-zero size [size=" + size + "]", 0, size);
            return;
        }
        Assert.assertTrue("invalid pointer [ptr=" + ptr + ", size=" + size + "]", ptr > 0);
        for (int i = 0; i < size; i++) {
            Assert.assertEquals("byte mismatch at [index=" + i + ']', holder.byteAt(i), Unsafe.getByte(ptr + i));
        }
    }
}
