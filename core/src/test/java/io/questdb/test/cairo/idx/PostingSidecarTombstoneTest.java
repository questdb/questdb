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

package io.questdb.test.cairo.idx;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

public class PostingSidecarTombstoneTest extends AbstractCairoTest {

    @Test
    public void testStreamingSealWithMultipleTombstonesDoesNotCollide() throws Exception {
        assertMemoryLeak(() -> {
            final int rowCount = 4;
            final long bufSize = (long) rowCount * Long.BYTES;
            final long tomb0Addr = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            final long liveAddr = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            final long tomb2Addr = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            try (Path path = new Path();
                 ColumnVersionReader versions = new ColumnVersionReader()) {
                for (int i = 0; i < rowCount; i++) {
                    Unsafe.getUnsafe().putLong(tomb0Addr + (long) i * Long.BYTES, Long.MIN_VALUE);
                    Unsafe.getUnsafe().putLong(liveAddr + (long) i * Long.BYTES, 500L + i);
                    Unsafe.getUnsafe().putLong(tomb2Addr + (long) i * Long.BYTES, Long.MIN_VALUE);
                }

                path.of(root);
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_ADAPTIVE)) {
                    writer.of(path, "tomb_idx", COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(0);
                    writer.enableCoverStreaming();

                    LongList dataAddrs = new LongList();
                    dataAddrs.add(tomb0Addr);
                    dataAddrs.add(liveAddr);
                    dataAddrs.add(tomb2Addr);
                    LongList auxAddrs = new LongList();
                    auxAddrs.add(0L);
                    auxAddrs.add(0L);
                    auxAddrs.add(0L);
                    LongList dataSizes = new LongList();
                    dataSizes.add(bufSize);
                    dataSizes.add(bufSize);
                    dataSizes.add(bufSize);
                    LongList auxSizes = new LongList();
                    auxSizes.add(0L);
                    auxSizes.add(0L);
                    auxSizes.add(0L);
                    LongList tops = new LongList();
                    tops.add(0L);
                    tops.add(0L);
                    tops.add(0L);
                    IntList shifts = new IntList();
                    shifts.add(ColumnType.pow2SizeOf(ColumnType.LONG));
                    shifts.add(ColumnType.pow2SizeOf(ColumnType.LONG));
                    shifts.add(ColumnType.pow2SizeOf(ColumnType.LONG));
                    IntList indices = new IntList();
                    indices.add(-1);
                    indices.add(4);
                    indices.add(-1);
                    IntList types = new IntList();
                    types.add(ColumnType.LONG);
                    types.add(ColumnType.LONG);
                    types.add(ColumnType.LONG);

                    writer.configureCovering(dataAddrs, auxAddrs, tops, shifts, indices, types, 3, -1);
                    writer.setCoveredColumnAddrSizes(dataSizes, auxSizes);
                    for (int row = 0; row < rowCount; row++) {
                        writer.add(TableUtils.toIndexKey(row & 1), row);
                    }
                    writer.commit();
                    writer.setMaxValue(rowCount - 1);
                    // Previously threw CairoException.duplicateColumn("c-1") in PostingSidecarSource.
                    writer.seal();
                }

                GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata(
                        "live_col", ColumnType.LONG, IndexType.NONE, 0, false, null,
                        4, false, 0, false, 0, 4
                ));

                try (PostingIndexFwdReader reader = new PostingIndexFwdReader(
                        configuration, path, "tomb_idx", COLUMN_NAME_TXN_NONE, 0, 0, metadata, versions, 0)) {
                    CoveringRowCursor cursor =
                            (CoveringRowCursor) reader.getCursor(
                                    TableUtils.toIndexKey(1), 0, Long.MAX_VALUE, new int[]{0, 1, 2});
                    try {
                        Assert.assertFalse(cursor.isCoveredAvailable(0));
                        Assert.assertTrue(cursor.isCoveredAvailable(1));
                        Assert.assertFalse(cursor.isCoveredAvailable(2));
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1L, cursor.next());
                        Assert.assertEquals(501L, cursor.getCoveredLong(1));
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(3L, cursor.next());
                        Assert.assertEquals(503L, cursor.getCoveredLong(1));
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        cursor.close();
                    }
                }
            } finally {
                Unsafe.free(tomb0Addr, bufSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(liveAddr, bufSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(tomb2Addr, bufSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }
}
