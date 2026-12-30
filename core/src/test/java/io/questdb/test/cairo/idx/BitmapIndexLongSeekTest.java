/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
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

package io.questdb.test.cairo.idx;

import io.questdb.cairo.IndexFrameCursor;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.BitmapIndexWriter;
import io.questdb.cairo.idx.IndexFrame;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.BitmapIndexTest;
import org.junit.Test;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class BitmapIndexLongSeekTest extends AbstractCairoTest {
    @Test
    public void testActiveCursorsKeepTheirOwnPosition() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int plen = path.size();
                BitmapIndexTest.create(configuration, path, "shared", 32);
                try (BitmapIndexWriter writer = new BitmapIndexWriter(configuration, path.trimTo(plen), "shared", COLUMN_NAME_TXN_NONE)) {
                    for (int i = 0; i < 8192; i++) {
                        writer.add((i & 1) == 0 ? 1 : 3, i);
                    }
                }
                try (BitmapIndexFwdReader reader = new BitmapIndexFwdReader(configuration, path.trimTo(plen), "shared", COLUMN_NAME_TXN_NONE, -1, 0)) {
                    BitmapIndexFwdReader.isBlockHopCounterEnabled = true;
                    BitmapIndexFwdReader.resetTestCounters();
                    try (
                            RowCursor even = reader.getCursor(1, 8126, 8132);
                            RowCursor odd = reader.getCursor(3, 8185, 8191);
                            RowCursor empty = reader.getCursor(2, 8185, 8191)
                    ) {
                        assertFalse(empty.hasNext());
                        for (int i = 0; i < 4; i++) {
                            assertTrue(even.hasNext());
                            assertEquals(2 * i, even.next());
                            assertTrue(odd.hasNext());
                            assertEquals(2 * i, odd.next());
                        }
                        assertFalse(even.hasNext());
                        assertFalse(odd.hasNext());
                        // One forward hop per key. Only the even lookup crosses back one block.
                        assertEquals(4, BitmapIndexFwdReader.testRangeCountBlockHops.get());
                    } finally {
                        BitmapIndexFwdReader.isBlockHopCounterEnabled = false;
                        BitmapIndexFwdReader.resetTestCounters();
                    }
                }
            }
        });
    }

    @Test
    public void testFrameSeekAndNullPrefix() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    Path path = new Path().of(configuration.getDbRoot());
                    DirectLongList rows = new DirectLongList(2, MemoryTag.NATIVE_LONG_LIST)
            ) {
                final int plen = path.size();
                BitmapIndexTest.create(configuration, path, "frames", 32);
                try (BitmapIndexFwdReader reader = new BitmapIndexFwdReader(configuration, path.trimTo(plen), "frames", COLUMN_NAME_TXN_NONE, -1, 3)) {
                    final IndexFrameCursor nulls = reader.getFrameCursor(0, 1, 10, null, rows);
                    assertEquals(2, nulls.nextIndexFrame().getSize());
                    assertEquals(1, rows.get(0));
                    assertEquals(2, rows.get(1));
                    assertEquals(IndexFrame.NULL_INSTANCE, nulls.nextIndexFrame());
                }
                try (BitmapIndexWriter writer = new BitmapIndexWriter(configuration, path.trimTo(plen), "frames", COLUMN_NAME_TXN_NONE)) {
                    for (int i = 3; i < 131; i++) {
                        writer.add(1, i);
                    }
                }
                try (BitmapIndexFwdReader reader = new BitmapIndexFwdReader(configuration, path.trimTo(plen), "frames", COLUMN_NAME_TXN_NONE, -1, 3)) {
                    final IndexFrameCursor cursor = reader.getFrameCursor(1, 128, 130);
                    final IndexFrame frame = cursor.nextIndexFrame();
                    assertEquals(3, frame.getSize());
                    for (int i = 0; i < 3; i++) {
                        assertEquals(128 + i, Unsafe.getLong(frame.getAddress() + i * Long.BYTES));
                    }
                    assertEquals(IndexFrame.NULL_INSTANCE, cursor.nextIndexFrame());
                }
            }
        });
    }

    @Test
    public void testGlobalFrontRangeKeepsForwardSeek() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int pathLen = path.size();
                BitmapIndexTest.create(configuration, path.trimTo(pathLen), "global_front", 32);
                try (BitmapIndexWriter writer = new BitmapIndexWriter(configuration, path.trimTo(pathLen), "global_front", COLUMN_NAME_TXN_NONE)) {
                    for (int i = 0; i < 16_384; i++) {
                        writer.add(1, i);
                    }
                    for (int i = 30_000; i < 30_064; i++) {
                        writer.add(3, i);
                    }
                    writer.add(2, 40_000);
                }
                try (BitmapIndexFwdReader reader = new BitmapIndexFwdReader(configuration, path.trimTo(pathLen), "global_front", COLUMN_NAME_TXN_NONE, -1, 0)) {
                    assertEquals(40_000, reader.getMaxValue());
                    BitmapIndexFwdReader.isBlockHopCounterEnabled = true;
                    try {
                        BitmapIndexFwdReader.resetTestCounters();
                        try (RowCursor cursor = reader.getCursor(1, 12_000, 12_003)) {
                            for (long value = 12_000; value <= 12_003; value++) {
                                assertTrue(cursor.hasNext());
                                assertEquals(value - 12_000, cursor.next());
                            }
                            assertFalse(cursor.hasNext());
                        }
                        assertEquals("front range must use forward seek", 0, BitmapIndexFwdReader.testRangeCountBlockHops.get());
                        try (RowCursor cursor = reader.getCursor(3, 30_032, 30_035)) {
                            for (long value = 30_032; value <= 30_035; value++) {
                                assertTrue(cursor.hasNext());
                                assertEquals(value - 30_032, cursor.next());
                            }
                            assertFalse(cursor.hasNext());
                        }
                    } finally {
                        BitmapIndexFwdReader.isBlockHopCounterEnabled = false;
                        BitmapIndexFwdReader.resetTestCounters();
                    }
                }
                final FilesFacade ff = configuration.getFilesFacade();
                final long fd = ff.openRW(BitmapIndexUtils.keyFileName(path.trimTo(pathLen), "global_front", COLUMN_NAME_TXN_NONE), configuration.getWriterFileOpenOpts());
                assertTrue(fd >= 0);
                try {
                    final long headerValue = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Unsafe.putLong(headerValue, 0);
                        assertEquals(Long.BYTES, ff.write(fd, headerValue, Long.BYTES, BitmapIndexUtils.KEY_RESERVED_OFFSET_MAX_VALUE));
                    } finally {
                        Unsafe.free(headerValue, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    ff.close(fd);
                }
                try (BitmapIndexFwdReader reader = new BitmapIndexFwdReader(configuration, path.trimTo(pathLen), "global_front", COLUMN_NAME_TXN_NONE, -1, 0)) {
                    assertEquals(-1, reader.getMaxValue());
                    BitmapIndexFwdReader.isBlockHopCounterEnabled = true;
                    try {
                        BitmapIndexFwdReader.resetTestCounters();
                        try (RowCursor cursor = reader.getCursor(1, 16_000, 16_003)) {
                            for (long value = 16_000; value <= 16_003; value++) {
                                assertTrue(cursor.hasNext());
                                assertEquals(value - 16_000, cursor.next());
                            }
                            assertFalse(cursor.hasNext());
                        }
                        assertEquals("old index must use forward seek", 0, BitmapIndexFwdReader.testRangeCountBlockHops.get());
                    } finally {
                        BitmapIndexFwdReader.isBlockHopCounterEnabled = false;
                        BitmapIndexFwdReader.resetTestCounters();
                    }
                }
            }
        });
    }

    @Test
    public void testLongListRangeBoundariesAndRepeatedCursorUse() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int pathLen = path.size();
                BitmapIndexTest.create(configuration, path.trimTo(pathLen), "long_seek", 32);
                try (BitmapIndexWriter writer = new BitmapIndexWriter(configuration, path.trimTo(pathLen), "long_seek", COLUMN_NAME_TXN_NONE)) {
                    for (int i = 0; i < 16_384; i++) {
                        writer.add(1, i);
                        if (i < 16) {
                            writer.add(2, i);
                        }
                        if (i < 33) {
                            writer.add(3, i);
                        }
                    }
                }
                try (BitmapIndexFwdReader reader = new BitmapIndexFwdReader(configuration, path.trimTo(pathLen), "long_seek", COLUMN_NAME_TXN_NONE, -1, 0)) {
                    BitmapIndexFwdReader.isBlockHopCounterEnabled = true;
                    try {
                        BitmapIndexFwdReader.resetTestCounters();
                        try (RowCursor cursor = reader.getCursor(1, 16_380, 16_383)) {
                            for (long value = 16_380; value <= 16_383; value++) {
                                assertTrue(cursor.hasNext());
                                assertEquals(value - 16_380, cursor.next());
                            }
                            assertFalse(cursor.hasNext());
                        }
                        final long blockHops = BitmapIndexFwdReader.testRangeCountBlockHops.get();
                        assertTrue("tail seek did not record block hops", blockHops > 0);
                        assertTrue("tail seek walked too many blocks: " + blockHops, blockHops < 16);
                        BitmapIndexFwdReader.resetTestCounters();
                        try (RowCursor cursor = reader.getCursor(1, 4_096, 4_099)) {
                            for (long value = 4_096; value <= 4_099; value++) {
                                assertTrue(cursor.hasNext());
                                assertEquals(value - 4_096, cursor.next());
                            }
                            assertFalse(cursor.hasNext());
                        }
                        assertEquals("near-front seek should keep the forward walk", 0, BitmapIndexFwdReader.testRangeCountBlockHops.get());
                    } finally {
                        BitmapIndexFwdReader.isBlockHopCounterEnabled = false;
                        BitmapIndexFwdReader.resetTestCounters();
                    }
                    try (RowCursor cursor = reader.getCursor(2, 0, 15)) {
                        for (int i = 0; i < 16; i++) {
                            assertTrue(cursor.hasNext());
                            assertEquals(i, cursor.next());
                        }
                        assertFalse(cursor.hasNext());
                    }
                    try (RowCursor cursor = reader.getCursor(3, 30, 32)) {
                        for (int i = 0; i < 3; i++) {
                            assertTrue(cursor.hasNext());
                            assertEquals(i, cursor.next());
                        }
                        assertFalse(cursor.hasNext());
                    }
                    long[] bounds = {-1, 0, 1, 31, 32, 33, 8_191, 8_192, 8_193, 16_351, 16_352, 16_383, 16_384, Long.MAX_VALUE};
                    for (long lo : bounds) {
                        for (long hi : bounds) {
                            if (lo > hi) {
                                continue;
                            }
                            final long expectedLo = Math.max(0, lo);
                            final long expectedHi = Math.min(16_383, hi);
                            try (RowCursor cursor = reader.getCursor(1, lo, hi)) {
                                for (long value = expectedLo; value <= expectedHi; value++) {
                                    assertTrue("missing row " + value + " in [" + lo + ", " + hi + "]", cursor.hasNext());
                                    assertEquals("row " + value + " in [" + lo + ", " + hi + "]", value - lo, cursor.next());
                                }
                                assertFalse("extra row in [" + lo + ", " + hi + "]", cursor.hasNext());
                            }
                        }
                    }
                }
            }
        });
    }
}
