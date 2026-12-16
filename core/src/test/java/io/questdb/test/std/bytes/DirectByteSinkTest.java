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

package io.questdb.test.std.bytes;

import io.questdb.cairo.CairoException;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.bytes.ByteSequence;
import io.questdb.std.bytes.DirectByteSink;
import io.questdb.std.bytes.NativeByteSink;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.function.Supplier;

public class DirectByteSinkTest {

    @Test
    public void testBasics() {
        final long mallocCount0 = Unsafe.getMallocCount();
        final long reallocCount0 = Unsafe.getReallocCount();
        final long freeCount0 = Unsafe.getFreeCount();
        final long memUsed0 = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK);
        final Supplier<Long> getMallocCount = () -> Unsafe.getMallocCount() - mallocCount0;
        final Supplier<Long> getReallocCount = () -> Unsafe.getReallocCount() - reallocCount0;
        final Supplier<Long> getFreeCount = () -> Unsafe.getFreeCount() - freeCount0;
        final Supplier<Long> getMemUsed = () -> Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK) - memUsed0;

        try (DirectByteSink sink = new DirectByteSink(0, MemoryTag.NATIVE_DIRECT_BYTE_SINK)) {
            Assert.assertEquals(0, sink.size());
            Assert.assertEquals(32, sink.allocatedCapacity());
            final long ptr = sink.ptr();
            Assert.assertNotEquals(0, ptr);
            Assert.assertEquals(ptr, sink.lo());
            Assert.assertEquals(1, getMallocCount.get().longValue());
            Assert.assertEquals(0, getReallocCount.get().longValue());
            Assert.assertEquals(0, getFreeCount.get().longValue());
            Assert.assertEquals(32, getMemUsed.get().longValue());

            sink.put((byte) 'a');
            Assert.assertEquals(1, sink.size());
            Assert.assertEquals(32, sink.allocatedCapacity());
            Assert.assertEquals(ptr, sink.ptr());
            Assert.assertEquals(ptr + sink.size(), sink.hi());
            Assert.assertEquals(1, getMallocCount.get().longValue());
            Assert.assertEquals(0, getReallocCount.get().longValue());
            Assert.assertEquals(0, getFreeCount.get().longValue());
            Assert.assertEquals(32, getMemUsed.get().longValue());

            sink.clear();
            Assert.assertEquals(0, sink.size());
            Assert.assertEquals(32, sink.allocatedCapacity());
            Assert.assertEquals(ptr, sink.ptr());
            Assert.assertEquals(1, getMallocCount.get().longValue());
            Assert.assertEquals(0, getReallocCount.get().longValue());
            Assert.assertEquals(0, getFreeCount.get().longValue());
            Assert.assertEquals(32, getMemUsed.get().longValue());

            final ByteSequence bs = new ByteSequence() {
                @Override
                public byte byteAt(int index) {
                    return (byte) 'a';
                }

                @Override
                public int size() {
                    return 40;
                }
            };

            sink.put(bs);
            Assert.assertEquals(40, sink.size());
            Assert.assertEquals(64, sink.allocatedCapacity());
            Assert.assertEquals(1, getMallocCount.get().longValue());
            Assert.assertEquals(1, getReallocCount.get().longValue());
            Assert.assertEquals(0, getFreeCount.get().longValue());
            Assert.assertEquals(64, getMemUsed.get().longValue());

            Assert.assertEquals(1, getMallocCount.get().longValue());
            Assert.assertEquals(1, getReallocCount.get().longValue());
            Assert.assertEquals(0, getFreeCount.get().longValue());
            Assert.assertEquals(64, getMemUsed.get().longValue());

            try (DirectByteSink other = new DirectByteSink(32, MemoryTag.NATIVE_DIRECT_BYTE_SINK)) {
                Assert.assertEquals(2, getMallocCount.get().longValue());
                other.put((byte) 'x');
                other.put((byte) 'y');
                other.put((byte) 'z');
                Assert.assertEquals(3, other.size());
                Assert.assertEquals(32, other.allocatedCapacity());
                sink.put(null).put(other);  // passed in as DirectByteSequence
                Assert.assertEquals(43, sink.size());
                Assert.assertEquals(64, sink.allocatedCapacity());
                Assert.assertEquals(96, getMemUsed.get().longValue());
            }

            Assert.assertEquals(2, getMallocCount.get().longValue());
            Assert.assertEquals(1, getReallocCount.get().longValue());
            Assert.assertEquals(1, getFreeCount.get().longValue());
            Assert.assertEquals(64, getMemUsed.get().longValue());
        }

        Assert.assertEquals(2, getMallocCount.get().longValue());
        Assert.assertEquals(1, getReallocCount.get().longValue());
        Assert.assertEquals(2, getFreeCount.get().longValue());
        Assert.assertEquals(0, getMemUsed.get().longValue());
    }

    @Test
    public void testBorrowNativeByteSink() {
        try (DirectByteSink sink = new DirectByteSink(16, MemoryTag.NATIVE_DIRECT_BYTE_SINK)) {
            final long ptr = sink.ptr();
            Assert.assertNotEquals(0, ptr);
            Assert.assertEquals(32, sink.allocatedCapacity());
            sink.put((byte) 'a');
            sink.put((byte) 'b');
            sink.put((byte) 'c');
            Assert.assertEquals(3, sink.size());
            Assert.assertEquals((byte) 'a', sink.byteAt(0));
            Assert.assertEquals((byte) 'b', sink.byteAt(1));
            Assert.assertEquals((byte) 'c', sink.byteAt(2));

            try (NativeByteSink directSink = sink.borrowDirectByteSink()) {
                final long impl = directSink.ptr();
                Assert.assertNotEquals(ptr, impl);
                final long implPtr = Unsafe.getLong(impl);
                Unsafe.putByte(implPtr, (byte) 'd');
                Unsafe.putLong(impl, implPtr + 1);
                Assert.assertEquals(4, sink.size());
                Assert.assertEquals(32, sink.allocatedCapacity());
                final long newImplPtr = DirectByteSink.implBook(impl, 400);
                final long newImplPtr2 = DirectByteSink.implBook(impl, 400);  // idempotent
                Assert.assertEquals(newImplPtr, newImplPtr2);
                Assert.assertEquals(newImplPtr, Unsafe.getLong(impl));
                Assert.assertEquals(512, sink.allocatedCapacity());
                final long implLo = Unsafe.getLong(impl + 8);
                final long implHi = Unsafe.getLong(impl + 16);
                Assert.assertEquals(512, implHi - implLo);
            }

            Assert.assertEquals(4, sink.size());
            Assert.assertEquals((byte) 'a', sink.byteAt(0));
            Assert.assertEquals((byte) 'b', sink.byteAt(1));
            Assert.assertEquals((byte) 'c', sink.byteAt(2));
            Assert.assertEquals((byte) 'd', sink.byteAt(3));
            Assert.assertEquals(512, sink.allocatedCapacity());
        }
    }

    @Test
    public void testCloseIfOversized() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long byteMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK);
            final long utf8MemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(4096)) {
                // Tracked DirectByteSink with initialCapacity=64 (> C++ 32-byte floor): closed no-op,
                // below/at boundary stays open, above boundary deflates and retains memoryTracker.
                try (DirectByteSink sink = new DirectByteSink(64, MemoryTag.NATIVE_DIRECT_BYTE_SINK, true)) {
                    sink.setMemoryTracker(tracker);
                    Assert.assertFalse(sink.closeIfOversized(0));
                    Assert.assertEquals(0, tracker.getUsed());

                    sink.reopen();
                    sink.put((byte) 'a');
                    Assert.assertEquals(64, sink.allocatedCapacity());
                    Assert.assertEquals(64, tracker.getUsed());

                    // Exact boundary and above capacity keep the sink open and contents intact.
                    Assert.assertFalse(sink.closeIfOversized(128));
                    Assert.assertFalse(sink.closeIfOversized(64));
                    Assert.assertEquals(1, sink.size());
                    Assert.assertEquals((byte) 'a', sink.byteAt(0));
                    Assert.assertEquals(64, tracker.getUsed());

                    sink.ensureCapacity(127);
                    Assert.assertEquals(128, sink.allocatedCapacity());
                    Assert.assertEquals(128, tracker.getUsed());
                    Assert.assertFalse(sink.closeIfOversized(128));

                    // One byte below capacity deflates the native buffer and releases tracker bytes.
                    Assert.assertTrue(sink.closeIfOversized(127));
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK) - byteMemBefore);

                    // Calling again on an already deflated sink is a safe no-op.
                    Assert.assertFalse(sink.closeIfOversized(0));

                    // Reopening closed with minCapacity < initialCapacity respects initialCapacity (64 > 32).
                    sink.reopen(10);
                    Assert.assertEquals(64, sink.allocatedCapacity());
                    Assert.assertEquals(64, tracker.getUsed());
                    sink.close();
                    Assert.assertEquals(0, tracker.getUsed());

                    // Reopening closed past the per-query memory limit fails before native malloc and leaves sink closed.
                    try {
                        sink.reopen(5_000);
                        Assert.fail("expected query memory limit exceeded");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK) - byteMemBefore);
                    Assert.assertFalse(sink.closeIfOversized(0));

                    // Requesting capacity above 2 GiB throws CairoException identically under -ea and -da.
                    try {
                        sink.reopen((long) Integer.MAX_VALUE + 1L);
                        Assert.fail("expected buffer overflow");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "buffer overflow");
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertFalse(sink.closeIfOversized(0));

                    // Reopening with an explicit capacity allocates that exact capacity in a single malloc
                    // when closed, and clears/reserves when already open.
                    sink.reopen(200);
                    Assert.assertEquals(200, sink.allocatedCapacity());
                    Assert.assertEquals(200, tracker.getUsed());
                    sink.put((byte) 'z');
                    Assert.assertEquals((byte) 'z', sink.byteAt(0));

                    sink.reopen(100);
                    Assert.assertEquals(0, sink.size());
                    Assert.assertEquals(200, sink.allocatedCapacity());

                    sink.reopen(300);
                    Assert.assertEquals(0, sink.size());
                    Assert.assertTrue(sink.allocatedCapacity() >= 300);
                    Assert.assertEquals(sink.allocatedCapacity(), tracker.getUsed());

                    sink.close();
                    sink.setMemoryTracker(null);
                }

                // Untracked DirectUtf8Sink delegates cleanly through closeIfOversized() and reopen(long).
                try (DirectUtf8Sink utf8Sink = new DirectUtf8Sink(64, false)) {
                    Assert.assertFalse(utf8Sink.closeIfOversized(0));
                    utf8Sink.reopen(10);
                    Assert.assertEquals(64, utf8Sink.capacity());
                    utf8Sink.close();

                    utf8Sink.reopen(200);
                    utf8Sink.putAscii("hello");
                    Assert.assertEquals(200, utf8Sink.capacity());
                    Assert.assertFalse(utf8Sink.closeIfOversized(200));
                    Assert.assertEquals(5, utf8Sink.size());

                    utf8Sink.reopen(300);
                    Assert.assertEquals(0, utf8Sink.size());
                    Assert.assertTrue(utf8Sink.capacity() >= 300);
                    Assert.assertTrue(utf8Sink.closeIfOversized(64));
                    Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - utf8MemBefore);
                    Assert.assertFalse(utf8Sink.closeIfOversized(0));

                    utf8Sink.reopen();
                    utf8Sink.putAscii("ok");
                    Assert.assertEquals(64, utf8Sink.capacity());
                    Assert.assertEquals("ok", utf8Sink.toString());
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK) - byteMemBefore);
            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - utf8MemBefore);
        });
    }

    @Test
    public void testMemoryTrackerTracksInflateGrowBorrowAndDeflate() {
        final long memUsed0 = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK);
        try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(128)) {
            try (DirectByteSink sink = new DirectByteSink(32, MemoryTag.NATIVE_DIRECT_BYTE_SINK, true)) {
                sink.setMemoryTracker(tracker);
                Assert.assertEquals(0, tracker.getUsed());

                sink.reopen();
                Assert.assertEquals(32, sink.allocatedCapacity());
                Assert.assertEquals(32, tracker.getUsed());

                sink.ensureCapacity(64);
                Assert.assertEquals(64, sink.allocatedCapacity());
                Assert.assertEquals(64, tracker.getUsed());

                // Growth beyond the 128-byte limit throws before C realloc and leaves trackedBytes intact.
                try {
                    sink.ensureCapacity(200);
                    Assert.fail("expected query memory limit exceeded");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertEquals(64, sink.allocatedCapacity());
                Assert.assertEquals(64, tracker.getUsed());

                // Native C++ growth through borrowDirectByteSink() past the limit throws on close()
                // without underflowing tracker.release() when the sink closes.
                try (NativeByteSink borrowed = sink.borrowDirectByteSink()) {
                    DirectByteSink.implBook(borrowed.ptr(), 400);
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                Assert.assertEquals(64, tracker.getUsed());

                sink.close();
                Assert.assertEquals(0, tracker.getUsed());
                sink.setMemoryTracker(null);
            }
            Assert.assertEquals(0, tracker.getUsed());
        }
        Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_BYTE_SINK) - memUsed0);
    }

    @Test
    public void testOver2GiB() {
        // The 2GiB overflow boundary this guards is platform-independent, but filling >2GB of
        // native memory is very slow on the hosted Mac and Windows runners, so run on Linux only.
        Assume.assumeTrue(Os.isLinux());
        try (
                DirectByteSink oneMegChunk = new DirectByteSink(32, MemoryTag.NATIVE_DIRECT_BYTE_SINK);
                DirectByteSink dbs = new DirectByteSink(32, MemoryTag.NATIVE_DIRECT_BYTE_SINK)
        ) {
            final int oneMiB = 1024 * 1024;
            for (int i = 0; i < oneMiB; i++) {
                oneMegChunk.put((byte) '0');
            }
            Assert.assertEquals(oneMiB, oneMegChunk.size());

            dbs.ensureCapacity(Integer.MAX_VALUE);

            final int numChunks = Integer.MAX_VALUE / oneMiB;
            for (int i = 0; i < numChunks; i++) {
                dbs.put(oneMegChunk);
            }

            for (int i = 0; i < (oneMiB - 1); i++) {
                dbs.put((byte) '0');
            }

            Assert.assertEquals(Integer.MAX_VALUE, dbs.size());
            Assert.assertEquals(Integer.MAX_VALUE, dbs.allocatedCapacity());
            Assert.assertEquals(Integer.MAX_VALUE, dbs.hi() - dbs.lo());

            // The next byte will overflow.
            Assert.assertThrows(CairoException.class, () -> dbs.put((byte) '0'));
        }
    }
}
