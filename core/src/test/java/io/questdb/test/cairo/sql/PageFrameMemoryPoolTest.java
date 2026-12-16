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

package io.questdb.test.cairo.sql;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

/**
 * The pool's projection: an owner that reads only some columns of every Parquet frame binds them
 * with the query, and the pool decodes no other column of a Parquet frame until the query ends.
 * The pool's column resolution: each query column decodes the file column that its frame cursor
 * maps it to, and query columns of one file column share its decoded buffer.
 */
public class PageFrameMemoryPoolTest extends AbstractCairoTest {
    // The table's first two days, 1_000 rows each, are a Parquet row group each, and its third is native.
    private static final int A = 0;
    private static final int B = 1;
    private static final int MSG = 2;
    private static final int ROWS_PER_DAY = 1_000;

    @Test
    public void testColumnSubsetAndLateMaterializationKeepTheProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final IntHashSet projection = columns(B);
            final IntHashSet subset = columns(A, B);
            try (RecordCursorFactory factory = select("t");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration);
                 DirectLongList rows = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT)) {
                loadFrames(factory, frameCursor, addressCache);
                for (int row = 0; row < 10; row++) {
                    rows.add(row);
                }
                // Without a projection, the subset decodes A and B, and the late materialization MSG.
                pool.of(addressCache);
                PageFrameMemory frameMemory = pool.navigateTo(0, subset);
                Assert.assertNotEquals(0, frameMemory.getPageAddress(A));
                Assert.assertNotEquals(0, frameMemory.getPageAddress(B));
                Assert.assertEquals(0, frameMemory.getAuxPageAddress(MSG));
                Assert.assertTrue(frameMemory.populateRemainingColumns(subset, rows, false));
                Assert.assertNotEquals(0, frameMemory.getAuxPageAddress(MSG));
                // With the projection, both decode B alone.
                pool.of(addressCache, ParquetDecodeHint.MONOTONIC, projection);
                frameMemory = pool.navigateTo(0, subset);
                Assert.assertEquals(0, frameMemory.getPageAddress(A));
                Assert.assertNotEquals(0, frameMemory.getPageAddress(B));
                Assert.assertTrue(frameMemory.hasColumnTops());
                Assert.assertTrue(frameMemory.populateRemainingColumns(subset, rows, false));
                Assert.assertEquals(0, frameMemory.getAuxPageAddress(MSG));
                Assert.assertEquals(0, frameMemory.getPageAddress(MSG));
                Assert.assertEquals(0.5, Unsafe.getDouble(frameMemory.getPageAddress(B)), 0);
            }
        });
    }

    @Test
    public void testConvertedColumnSharedByTwoQueryColumns() throws Exception {
        // ALTER COLUMN TYPE leaves the Parquet days of pt with b in its old type, which the pool decodes and
        // converts on read. b and b2 read the same file column; tw is the native twin.
        for (String[] conversion : new String[][]{{"INT", "VARCHAR"}, {"VARCHAR", "INT"}, {"SYMBOL", "INT"}, {"INT", "LONG"}}) {
            final String sourceType = conversion[0];
            final String targetType = conversion[1];
            assertMemoryLeak(() -> {
                for (String table : new String[]{"pt", "tw"}) {
                    execute("CREATE TABLE " + table + " (v LONG, b " + sourceType + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("INSERT INTO " + table + " SELECT x, CASE WHEN x % 4 = 0 THEN NULL ELSE x % 5 END::" + sourceType
                            + ", timestamp_sequence('2024-01-01', 21_600_000_000) FROM long_sequence(16)");
                }
                drainWalQueue();
                execute("ALTER TABLE pt CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                for (String table : new String[]{"pt", "tw"}) {
                    execute("ALTER TABLE " + table + " ALTER COLUMN b TYPE " + targetType);
                }
                drainWalQueue();
                assertQuery("SELECT name, isParquet FROM table_partitions('pt')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                name\tisParquet
                                2024-01-01\ttrue
                                2024-01-02\ttrue
                                2024-01-03\tfalse
                                2024-01-04\tfalse
                                """);
                final String query = "SELECT b, b2, count() c FROM (SELECT b, b b2 FROM %s) ORDER BY b";
                assertSqlCursors(query.replace("%s", "tw"), query.replace("%s", "pt"));
                execute("DROP TABLE pt");
                execute("DROP TABLE tw");
                drainWalQueue();
            });
        }
    }

    @Test
    public void testCustomDecodeEmptyWindowDoesNotClaimCoverage() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 10;
            final long state = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT);
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                for (int i = 0; i < rows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 100L + i);
                }
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(state, 0, rows, 0, baseBuf, (long) rows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    pool.of(addressCache);

                    // Empty-window bind on a custom-decode frame binds nullColumnAddresses
                    // with currentDecodedFrameBuffers == null.
                    final PageFrameMemory empty = pool.navigateTo(0, 0, 0);
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    try {
                        empty.getRowCount();
                        Assert.fail("expected CairoException for undecoded inexact empty window");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "row count of an inexact page frame is unknown before decode");
                    }

                    // A subsequent full navigateTo(0) must NOT treat the empty-window null binding
                    // as a fully-mapped native frame; it must decode and return real data.
                    final PageFrameMemory full = pool.navigateTo(0);
                    Assert.assertEquals(1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(rows, full.getRowCount());
                    final long pageAddr = full.getPageAddress(0);
                    Assert.assertNotEquals(0, pageAddr);
                    for (int i = 0; i < rows; i++) {
                        Assert.assertEquals(1000L + i, Unsafe.getUnsafe().getLong(pageAddr + (long) i * Long.BYTES));
                    }
                }
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testCountRowsContractViolationsAndExceptions() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 10;
            final long state = allocCustomFrameState(
                    rows,
                    PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT
            );
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.add(new TableColumnMetadata("v1", ColumnType.LONG));
                metadata.setTimestampIndex(0);
                decoder.survivorsPerFrame = new int[]{5};
                decoder.columnCount = 2;
                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            2,
                            new SyntheticCustomFrame(state, 0, rows, 0, baseBuf, (long) rows * Long.BYTES, 2)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    pool.of(addressCache);

                    // Exception during prepareWindow -> releases window, zero leaks, reusable.
                    decoder.throwOnPrepareWindow = true;
                    final int relWinBefore = decoder.releaseWindowCalls;
                    try {
                        pool.countRows(0);
                        Assert.fail("expected prepareWindow failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "synthetic prepareWindow failure");
                    } finally {
                        decoder.throwOnPrepareWindow = false;
                    }
                    Assert.assertTrue(decoder.releaseWindowCalls > relWinBefore);
                    Assert.assertFalse(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);

                    // Exception during 3-arg decodeSubframe -> releases window, reusable.
                    decoder.throwOnSubframe = true;
                    final int relWinSubBefore = decoder.releaseWindowCalls;
                    try {
                        pool.countRows(0);
                        Assert.fail("expected 3-arg decodeSubframe failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "synthetic subframe decode failure");
                    } finally {
                        decoder.throwOnSubframe = false;
                    }
                    Assert.assertTrue(decoder.releaseWindowCalls > relWinSubBefore);
                    Assert.assertEquals(5, pool.countRows(0));

                    // Exception during 4-arg decodeSubframe -> releases window, reusable.
                    decoder.throwOnLeading = true;
                    final int relWinLeadBefore = decoder.releaseWindowCalls;
                    try {
                        pool.countRows(0, 3);
                        Assert.fail("expected 4-arg decodeSubframe failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "synthetic leading decode failure");
                    } finally {
                        decoder.throwOnLeading = false;
                    }
                    Assert.assertTrue(decoder.releaseWindowCalls > relWinLeadBefore);
                    Assert.assertEquals(3, pool.countRows(0, 3));

                    // Violation 1: reported = -1 on unbounded countRows -> throws and releases resource.
                    decoder.overrideDecodedRows = -1;
                    try {
                        pool.countRows(0);
                        Assert.fail("expected missing row count error");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder did not report a row count for an inexact frame");
                    }

                    // Violation 2: reported > requestedRows on unbounded countRows -> throws and releases resource.
                    decoder.overrideDecodedRows = rows + 1;
                    try {
                        pool.countRows(0);
                        Assert.fail("expected overflow row count error");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder produced more rows than the frame declares");
                    }

                    // Violation 3: reportedInput < reported on bounded countRows.
                    decoder.overrideDecodedRows = 4;
                    decoder.overrideConsumedInput = 3;
                    try {
                        pool.countRows(0, 4);
                        Assert.fail("expected consumed input out of bounds error");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder consumed input row count is out of bounds");
                    }

                    // Violation 4: reportedInput > requestedRows on bounded countRows.
                    decoder.overrideDecodedRows = 4;
                    decoder.overrideConsumedInput = rows + 1;
                    try {
                        pool.countRows(0, 4);
                        Assert.fail("expected consumed input out of bounds error");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder consumed input row count is out of bounds");
                    }

                    // Violation 5: reported < maxRows && reportedInput < requestedRows on bounded countRows.
                    decoder.overrideDecodedRows = 3;
                    decoder.overrideConsumedInput = 6;
                    try {
                        pool.countRows(0, 5);
                        Assert.fail("expected early stop error");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder stopped before reaching requested output rows or frame end");
                    }

                    // Every failed resource was released and the pool remains usable.
                    Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
                    decoder.overrideDecodedRows = Integer.MIN_VALUE;
                    decoder.overrideConsumedInput = -2;
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(3, pool.countRows(0, 3));
                    Assert.assertEquals(0, pool.getCachedFrameCount());
                }
                Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testCountRowsTrailingTransientFrameAndFaultCleanup() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 10;
            final long state = allocCustomFrameState(
                    rows,
                    PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT
            );
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.add(new TableColumnMetadata("v1", ColumnType.LONG));
                metadata.setTimestampIndex(0);
                decoder.survivorsPerFrame = new int[]{6};
                decoder.columnCount = 2;

                final PageFrame exactFrame = new SyntheticCustomFrame(0, 0, rows, rows, baseBuf, (long) rows * Long.BYTES, 2);
                final PageFrame resolvedFrame = new SyntheticCustomFrame(state, 0, rows, 0, baseBuf, (long) rows * Long.BYTES, 2) {
                    @Override
                    public long getResolvedRowCount() {
                        return 6;
                    }
                };
                final PageFrame wholeUnresolvedFrame = new SyntheticCustomFrame(state, 0, rows, 0, baseBuf, (long) rows * Long.BYTES, 2);
                final PageFrame subWindowUnresolvedFrame = new SyntheticCustomFrame(state, 0, 8, 0, baseBuf, (long) rows * Long.BYTES, 2);

                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(2, wholeUnresolvedFrame);
                    addressCache.of(metadata, cursor);
                    pool.of(addressCache);

                    // 1. maxRows <= 0 returns 0 without decoding.
                    Assert.assertEquals(0, pool.countRowsTrailing(wholeUnresolvedFrame, 0));
                    Assert.assertEquals(0, pool.countRowsTrailing(wholeUnresolvedFrame, -1));
                    Assert.assertEquals(0, pool.countRowsTrailing(wholeUnresolvedFrame, Integer.MIN_VALUE));
                    Assert.assertEquals(0, decoder.decodeSubframeCalls + decoder.decodeTrailingCalls);

                    // 2. Exact frame returns min(frameSize, maxRows) without decoding.
                    Assert.assertEquals(4, pool.countRowsTrailing(exactFrame, 4));
                    Assert.assertEquals(10, pool.countRowsTrailing(exactFrame, 20));
                    Assert.assertEquals(0, decoder.decodeSubframeCalls + decoder.decodeTrailingCalls);

                    // 3. Resolved inexact frame returns min(resolved, maxRows) without decoding.
                    Assert.assertEquals(4, pool.countRowsTrailing(resolvedFrame, 4));
                    Assert.assertEquals(6, pool.countRowsTrailing(resolvedFrame, 9));
                    Assert.assertEquals(0, decoder.decodeSubframeCalls + decoder.decodeTrailingCalls);

                    // 4. Bounded whole-window unresolved frame: uses prepareWindowTrailing + decodeTrailingSubframe,
                    //    leaves addressCache and byFrameIndex untouched.
                    Assert.assertEquals(4, pool.countRowsTrailing(wholeUnresolvedFrame, 4));
                    Assert.assertEquals(1, decoder.decodeTrailingCalls);
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);
                    Assert.assertEquals(0, addressCache.getFrameCount());
                    Assert.assertEquals(0, pool.getCachedFrameCount());

                    // 5. Unbounded (maxRows >= requestedRows): falls back to prepareWindow + 3-arg decodeSubframe.
                    Assert.assertEquals(6, pool.countRowsTrailing(wholeUnresolvedFrame, rows));
                    Assert.assertEquals(1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);

                    // 6. Sub-window (rowGroupHi < logicalRowCount): falls back to prepareWindow + decodeTrailingSubframe.
                    Assert.assertEquals(3, pool.countRowsTrailing(subWindowUnresolvedFrame, 3));
                    Assert.assertEquals(2, decoder.decodeTrailingCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);

                    // 7. Fault cleanup in catch (Throwable): prepareWindow and decodeTrailingSubframe failures
                    //    release the partition frame window, leak zero resources, and leave the pool reusable.
                    pool.releasePartitionFrameWindow();
                    decoder.throwOnPrepareWindow = true;
                    final int relBeforePrep = decoder.releaseWindowCalls;
                    try {
                        pool.countRowsTrailing(wholeUnresolvedFrame, 4);
                        Assert.fail("expected prepareWindow failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "synthetic prepareWindow failure");
                    } finally {
                        decoder.throwOnPrepareWindow = false;
                    }
                    Assert.assertTrue(decoder.releaseWindowCalls > relBeforePrep);
                    Assert.assertFalse(pool.isPartitionFrameWindowPrepared());

                    decoder.throwOnTrailing = true;
                    final int relBeforeTrail = decoder.releaseWindowCalls;
                    try {
                        pool.countRowsTrailing(wholeUnresolvedFrame, 4);
                        Assert.fail("expected trailing decode failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "synthetic trailing decode failure");
                    } finally {
                        decoder.throwOnTrailing = false;
                    }
                    Assert.assertTrue(decoder.releaseWindowCalls > relBeforeTrail);
                    Assert.assertFalse(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);

                    // Pool remains usable after fault cleanup.
                    Assert.assertEquals(4, pool.countRowsTrailing(wholeUnresolvedFrame, 4));
                    Assert.assertEquals(0, addressCache.getFrameCount());
                    Assert.assertEquals(0, pool.getCachedFrameCount());
                }
                Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testCountRowsCustomInexactAndCachePaths() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 10;
            final long inexactState = allocCustomFrameState(
                    rows,
                    PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT
            );
            final long exactState = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA);
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                for (int i = 0; i < rows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 100L + i);
                }
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.add(new TableColumnMetadata("v1", ColumnType.LONG));
                metadata.add(new TableColumnMetadata("v2", ColumnType.LONG));
                metadata.setTimestampIndex(0);

                // Frame 0: inexact (10 input -> 5 survivors)
                // Frame 1: inexact (10 input -> 0 survivors)
                // Frame 2: exact custom-decode (10 rows)
                // Frame 3: empty inexact (rowGroupLo == rowGroupHi == 4 -> 0 requested rows)
                decoder.survivorsPerFrame = new int[]{5, 0, 10, 0};
                decoder.columnCount = 3;
                try (LimitedMemoryTracker tracker1 = new LimitedMemoryTracker(16 * 1024 * 1024L);
                     LimitedMemoryTracker tracker2 = new LimitedMemoryTracker(16 * 1024 * 1024L);
                     PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig, Long.MAX_VALUE);
                     PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            3,
                            new SyntheticCustomFrame(inexactState, 0, rows, 0, baseBuf, (long) rows * Long.BYTES, 3),
                            new SyntheticCustomFrame(inexactState, 0, rows, 0, baseBuf, (long) rows * Long.BYTES, 3),
                            new SyntheticCustomFrame(exactState, 0, rows, rows, baseBuf, (long) rows * Long.BYTES, 3),
                            new SyntheticCustomFrame(inexactState, 4, 4, 0, baseBuf, (long) rows * Long.BYTES, 3)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    addressCache.add(1, cursor.next());
                    addressCache.add(2, cursor.next());
                    addressCache.add(3, cursor.next());
                    pool.of(addressCache);
                    record.of(cursor);

                    // maxRows <= 0 returns 0 with no decode.
                    Assert.assertEquals(0, pool.countRows(0, 0));
                    Assert.assertEquals(0, pool.countRows(0, -1));
                    Assert.assertEquals(0, pool.countRows(0, Integer.MIN_VALUE));
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);

                    // Exact frame returns min(frameSize, maxRows) with no decode.
                    Assert.assertEquals(4, pool.countRows(2, 4));
                    Assert.assertEquals(10, pool.countRows(2, 20));
                    Assert.assertEquals(10, pool.countRows(2));
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);

                    // Empty inexact frame (requestedRows <= 0) returns 0 with no decode.
                    Assert.assertEquals(0, pool.countRows(3));
                    Assert.assertEquals(0, pool.countRows(3, 5));
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);

                    // Uncached inexact frame 0: keys-only empty projection, no cache mutation, resource released.
                    decoder.activeFrame = 0;
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);
                    Assert.assertEquals(0, decoder.lastPrimaryColumnCount);
                    Assert.assertEquals(0, pool.getCachedFrameCount());
                    Assert.assertEquals(0, pool.getCachedBytes());
                    Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);

                    // maxRows == requestedRows takes the unbounded 3-arg decodeSubframe path.
                    Assert.assertEquals(5, pool.countRows(0, rows));
                    Assert.assertEquals(2, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);

                    // Bounded countRows: maxRows < survivors, == survivors, > survivors (< requestedRows).
                    Assert.assertEquals(3, pool.countRows(0, 3));
                    Assert.assertEquals(1, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);
                    Assert.assertEquals(5, pool.countRows(0, 5));
                    Assert.assertEquals(2, decoder.decodeLeadingCalls);
                    Assert.assertEquals(5, pool.countRows(0, 7));
                    Assert.assertEquals(3, decoder.decodeLeadingCalls);

                    // Zero-survivor inexact frame 1: bounded and unbounded both return 0.
                    decoder.activeFrame = 1;
                    Assert.assertEquals(0, pool.countRows(1, 3));
                    Assert.assertEquals(4, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, pool.countRows(1));
                    Assert.assertEquals(3, decoder.decodeSubframeCalls);

                    // Decoder returning resource == 0 does not call releaseDecodeResource.
                    decoder.activeFrame = 0;
                    decoder.returnZeroResource = true;
                    final int relBeforeZero = decoder.releasedResources;
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(relBeforeZero, decoder.releasedResources);
                    decoder.returnZeroResource = false;

                    // Fallback PartitionFrameDecoder whose 4-arg decodeSubframe delegates to 3-arg,
                    // returning reported (5) > maxRows (3) with decodedInputRowCount == -1:
                    // exercises reportedInput < 0 and proves Math.min(reported, maxRows) clamps to 3.
                    decoder.useDefaultLeading = true;
                    final int subBeforeFallback = decoder.decodeSubframeCalls;
                    Assert.assertEquals(3, pool.countRows(0, 3));
                    Assert.assertEquals(subBeforeFallback + 1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);
                    decoder.useDefaultLeading = false;

                    // Cache-hit fast paths and LRU non-mutation:
                    // Seed frame 0 in byFrameIndex with partial leading decode (3 rows, decodedRowHi=6 < 10).
                    final PageFrameMemory leadingMem = pool.navigateToLeadingRows(0, 3);
                    Assert.assertEquals(3, leadingMem.getRowCount());
                    Assert.assertEquals(3, decoder.lastProjectionPairCount);
                    Assert.assertEquals(1, pool.getCachedFrameCount());
                    final long cachedBytesAfterSeed = pool.getCachedBytes();
                    final long bindGenAfterSeed = pool.getBindGeneration();
                    final int leadBeforeCacheHits = decoder.decodeLeadingCalls;
                    final int subBeforeCacheHits = decoder.decodeSubframeCalls;

                    // Partial cache hit: cached.rowCount (3) >= maxRows -> 0 decoder calls!
                    Assert.assertEquals(2, pool.countRows(0, 2));
                    Assert.assertEquals(3, pool.countRows(0, 3));
                    Assert.assertEquals(leadBeforeCacheHits, decoder.decodeLeadingCalls);
                    Assert.assertEquals(subBeforeCacheHits, decoder.decodeSubframeCalls);
                    Assert.assertEquals(1, pool.getCachedFrameCount());
                    Assert.assertEquals(cachedBytesAfterSeed, pool.getCachedBytes());
                    Assert.assertEquals(bindGenAfterSeed, pool.getBindGeneration());

                    // Under-covering cache miss: cached.rowCount (3) < 4 && decodedRowHi (6) < 10 ->
                    // falls through to keys-only decode without mutating cache or bindGeneration!
                    Assert.assertEquals(4, pool.countRows(0, 4));
                    Assert.assertEquals(leadBeforeCacheHits + 1, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);
                    Assert.assertEquals(1, pool.getCachedFrameCount());
                    Assert.assertEquals(cachedBytesAfterSeed, pool.getCachedBytes());
                    Assert.assertEquals(bindGenAfterSeed, pool.getBindGeneration());

                    // Subsequent full navigateTo(0) restores full projection (hasFullProjectionMap was cleared).
                    final PageFrameMemory fullMem = pool.navigateTo(0);
                    Assert.assertEquals(5, fullMem.getRowCount());
                    Assert.assertEquals(3, decoder.lastProjectionPairCount);
                    Assert.assertEquals(3, decoder.lastPrimaryColumnCount);
                    Assert.assertEquals(1004L, Unsafe.getUnsafe().getLong(fullMem.getPageAddress(0) + 4L * Long.BYTES));

                    // Full cache hit (decodedRowHi == 10 >= rowGroupHi): 0 decoder calls for any maxRows!
                    final int leadBeforeFullHit = decoder.decodeLeadingCalls;
                    final int subBeforeFullHit = decoder.decodeSubframeCalls;
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(3, pool.countRows(0, 3));
                    Assert.assertEquals(5, pool.countRows(0, 20));
                    Assert.assertEquals(leadBeforeFullHit, decoder.decodeLeadingCalls);
                    Assert.assertEquals(subBeforeFullHit, decoder.decodeSubframeCalls);

                    // Charge both countRowGroupBuffers (via installExternalColumnViews) and the
                    // prepared window (via prepareWindow) so tracker.getUsed() proves native
                    // allocator rebinding and window release on setMemoryTracker, of(), clear(),
                    // releaseQueryResources(), and close().
                    decoder.chargeCountBuffers = true;
                    decoder.chargePreparedWindow = true;
                    pool.releaseQueryResources();
                    pool.of(addressCache);
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(0L, tracker1.getUsed());
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(tracker1.nativeAddress(), decoder.lastMemoryTrackerAddress);
                    Assert.assertTrue(pool.isPartitionFrameWindowPrepared());
                    final long usedOnTracker1 = tracker1.getUsed();
                    Assert.assertTrue(usedOnTracker1 > SyntheticCustomDecoder.WINDOW_CHARGE_BYTES);

                    // Re-setting the same tracker leaves both countRowGroupBuffers and the
                    // prepared window open and charged.
                    final int relWinBeforeSame = decoder.releaseWindowCalls;
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(relWinBeforeSame, decoder.releaseWindowCalls);
                    Assert.assertTrue(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(usedOnTracker1, tracker1.getUsed());
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(tracker1.nativeAddress(), decoder.lastMemoryTrackerAddress);
                    Assert.assertEquals(usedOnTracker1, tracker1.getUsed());

                    // Switching to tracker2 immediately releases the prepared window and closes
                    // countRowGroupBuffers (dropping tracker1 to 0); the next countRows(0) reopens
                    // both and charges tracker2.
                    final int relWinBeforeSwitch = decoder.releaseWindowCalls;
                    pool.setMemoryTracker(tracker2);
                    Assert.assertEquals(relWinBeforeSwitch + 1, decoder.releaseWindowCalls);
                    Assert.assertFalse(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(0L, tracker1.getUsed());
                    Assert.assertEquals(0L, tracker2.getUsed());
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(tracker2.nativeAddress(), decoder.lastMemoryTrackerAddress);
                    Assert.assertTrue(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(0L, tracker1.getUsed());
                    Assert.assertTrue(tracker2.getUsed() > SyntheticCustomDecoder.WINDOW_CHARGE_BYTES);

                    // Switching back to null tracker immediately frees tracker2's window and
                    // countRowGroupBuffers allocations, and reopens untracked.
                    final int relWinBeforeNull = decoder.releaseWindowCalls;
                    pool.setMemoryTracker(null);
                    Assert.assertEquals(relWinBeforeNull + 1, decoder.releaseWindowCalls);
                    Assert.assertFalse(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(0L, tracker2.getUsed());
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertEquals(0L, decoder.lastMemoryTrackerAddress);
                    Assert.assertEquals(0L, tracker1.getUsed());
                    Assert.assertEquals(0L, tracker2.getUsed());

                    // Switching tracker after navigateTo() (when countRowGroupBuffers is null)
                    // still releases the prepared window immediately.
                    pool.releaseQueryResources();
                    pool.of(addressCache);
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(5, pool.navigateTo(0).getRowCount());
                    Assert.assertTrue(pool.isPartitionFrameWindowPrepared());
                    final long navUsedOnTracker1 = tracker1.getUsed();
                    Assert.assertTrue(navUsedOnTracker1 >= SyntheticCustomDecoder.WINDOW_CHARGE_BYTES);
                    final int relWinBeforeNavSwitch = decoder.releaseWindowCalls;
                    pool.setMemoryTracker(tracker2);
                    Assert.assertEquals(relWinBeforeNavSwitch + 1, decoder.releaseWindowCalls);
                    Assert.assertFalse(pool.isPartitionFrameWindowPrepared());
                    Assert.assertEquals(navUsedOnTracker1 - SyntheticCustomDecoder.WINDOW_CHARGE_BYTES, tracker1.getUsed());
                    pool.releaseQueryResources();
                    Assert.assertEquals(0L, tracker1.getUsed());
                    pool.of(addressCache);

                    // Calling of() directly while countRowGroupBuffers is allocated frees it immediately.
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertTrue(tracker1.getUsed() > 0);
                    pool.of(addressCache);
                    Assert.assertEquals(0L, tracker1.getUsed());

                    // Calling clear() directly while countRowGroupBuffers is allocated frees it immediately.
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertTrue(tracker1.getUsed() > 0);
                    pool.clear();
                    Assert.assertEquals(0L, tracker1.getUsed());

                    // Calling releaseQueryResources() directly while countRowGroupBuffers is allocated frees it immediately.
                    pool.of(addressCache);
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertTrue(tracker1.getUsed() > 0);
                    pool.releaseQueryResources();
                    Assert.assertEquals(0L, tracker1.getUsed());

                    // Calling close() while countRowGroupBuffers is allocated frees it immediately.
                    pool.of(addressCache);
                    pool.setMemoryTracker(tracker1);
                    Assert.assertEquals(5, pool.countRows(0));
                    Assert.assertTrue(tracker1.getUsed() > 0);
                    pool.close();
                    Assert.assertEquals(0L, tracker1.getUsed());
                    Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
                }
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(exactState, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNavigateToLeadingRows() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Native and Parquet frames delegate to navigateTo(frameIndex, 0, maxRows).
            createTable();
            try (RecordCursorFactory factory = select("t");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration)) {
                final int frameCount = loadFrames(factory, frameCursor, addressCache);
                Assert.assertEquals(3, frameCount);
                pool.of(addressCache);
                // Frame 0 is Parquet (exact): leading 5 rows.
                final PageFrameMemory parquetMem = pool.navigateToLeadingRows(0, 5);
                Assert.assertEquals(ROWS_PER_DAY, parquetMem.getRowCount());
                Assert.assertEquals(1, Unsafe.getUnsafe().getInt(parquetMem.getPageAddress(A)));
                // Frame 2 is Native (stable): leading 5 rows, repeat visit hits isFrameStable.
                final PageFrameMemory nativeMem = pool.navigateToLeadingRows(2, 5);
                Assert.assertEquals(ROWS_PER_DAY, nativeMem.getRowCount());
                Assert.assertSame(nativeMem, pool.navigateToLeadingRows(2, 10));
            }

            // 2. Exact & inexact custom-decode frames: maxRows <= 0, partial decode, fast hit,
            // pool cache hit, cache widen, full-frame widen via navigateTo and recordAt,
            // default PartitionFrameDecoder fallback, 0-column projection, 0-survivor frame,
            // sourceRowRefsAddress, and exception cleanup.
            final int rows = 10;
            final long inexactState = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT);
            final long exactState = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA);
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long srcRefsBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long srcTsBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                for (int i = 0; i < rows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 100L + i);
                    Unsafe.getUnsafe().putLong(srcRefsBuf + (long) i * Long.BYTES, i);
                    Unsafe.getUnsafe().putLong(srcTsBuf + (long) i * Long.BYTES, 1000L + i);
                }
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);

                // Frame 0: inexact (10 input rows -> 5 survivors; leading 3 consumes 6 input rows).
                // Frame 1: inexact (10 input rows -> 0 survivors).
                // Frame 2: exact custom-decode (10 rows).
                decoder.survivorsPerFrame = new int[]{5, 0, 10};
                decoder.sourceRefsAddr = srcRefsBuf;
                decoder.sourceTsAddr = srcTsBuf;
                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig, Long.MAX_VALUE);
                     PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(inexactState, 0, rows, 0, baseBuf, (long) rows * Long.BYTES),
                            new SyntheticCustomFrame(inexactState, 0, rows, 0, baseBuf, (long) rows * Long.BYTES),
                            new SyntheticCustomFrame(exactState, 0, rows, rows, baseBuf, (long) rows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    addressCache.add(1, cursor.next());
                    addressCache.add(2, cursor.next());
                    pool.of(addressCache);
                    record.of(cursor);

                    // maxRows <= 0 (0, -5, Integer.MIN_VALUE) on exact and inexact custom frames:
                    // must not underflow decodeHi < decodeLo or claim coverage on later navigateTo.
                    pool.navigateToLeadingRows(2, 0);
                    pool.navigateToLeadingRows(2, -5);
                    pool.navigateToLeadingRows(2, Integer.MIN_VALUE);
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    final PageFrameMemory exactMem = pool.navigateToLeadingRows(2, 4);
                    Assert.assertEquals(1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);
                    Assert.assertEquals(10, exactMem.getRowCount());

                    pool.navigateToLeadingRows(0, 0);
                    pool.navigateToLeadingRows(0, -5);
                    Assert.assertEquals(0, decoder.decodeLeadingCalls);

                    // Partial leading decode on inexact frame 0: maxRows=3 -> 3 survivors, consumed=6.
                    // Must NOT hit empty-window null binding from navigateToLeadingRows(0, -5).
                    decoder.activeFrame = 0;
                    final PageFrameMemory partial = pool.navigateToLeadingRows(0, 3);
                    Assert.assertEquals(1, decoder.decodeLeadingCalls);
                    Assert.assertEquals(3, partial.getRowCount());
                    Assert.assertNotSame(IndexReader.SourceRowResolver.NONE, partial.getSourceRowResolver());
                    for (int i = 0; i < 3; i++) {
                        Assert.assertEquals(1000L + i, Unsafe.getUnsafe().getLong(partial.getPageAddress(0) + (long) i * Long.BYTES));
                    }

                    // Fast hit via isFrameMemoryCoveringLeadingRows (rowCount=3 >= maxRows).
                    Assert.assertSame(partial, pool.navigateToLeadingRows(0, 3));
                    Assert.assertSame(partial, pool.navigateToLeadingRows(0, 2));
                    Assert.assertEquals(1, decoder.decodeLeadingCalls);

                    // Direct widen on the currently bound frame (hits isFrameMemoryCoveringLeadingRows returning false).
                    final PageFrameMemory directWiden = pool.navigateToLeadingRows(0, 4);
                    Assert.assertEquals(2, decoder.decodeLeadingCalls);
                    Assert.assertEquals(4, directWiden.getRowCount());

                    // Switch to frame 1 (0 survivors, consumed=10 -> full frame exhausted).
                    decoder.activeFrame = 1;
                    final PageFrameMemory emptyInexact = pool.navigateToLeadingRows(1, 3);
                    Assert.assertEquals(3, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, emptyInexact.getRowCount());
                    Assert.assertNotSame(IndexReader.SourceRowResolver.NONE, emptyInexact.getSourceRowResolver());
                    // Repeat visit with larger maxRows hits fast path because decodedRowHi >= rowGroupHi!
                    Assert.assertSame(emptyInexact, pool.navigateToLeadingRows(1, 8));
                    Assert.assertEquals(3, decoder.decodeLeadingCalls);

                    // Pool cache hit on frame 0 (switching back with maxRows=4 -> 0 extra decodes).
                    decoder.activeFrame = 0;
                    final PageFrameMemory hit0 = pool.navigateToLeadingRows(0, 4);
                    Assert.assertEquals(3, decoder.decodeLeadingCalls);
                    Assert.assertEquals(4, hit0.getRowCount());

                    // Pool cache hit on frame 1 (decodedRowHi >= rowGroupHi even though rowCount=0 < 8).
                    decoder.activeFrame = 1;
                    final PageFrameMemory hit1 = pool.navigateToLeadingRows(1, 8);
                    Assert.assertEquals(3, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, hit1.getRowCount());

                    // Widen frame 0 in place: ask for maxRows=5 (rowCount=4 < 5 && decodedRowHi=8 < 10).
                    decoder.activeFrame = 0;
                    final PageFrameMemory widened = pool.navigateToLeadingRows(0, 5);
                    Assert.assertEquals(4, decoder.decodeLeadingCalls);
                    Assert.assertEquals(5, widened.getRowCount());

                    // Fast hit on frame 0 with maxRows=9 (decodedRowHi=10 >= rowGroupHi=10).
                    Assert.assertSame(widened, pool.navigateToLeadingRows(0, 9));
                    Assert.assertEquals(4, decoder.decodeLeadingCalls);

                    // Cold maxRows >= rowGroupHi - rowGroupLo delegates directly to full navigateTo(0, 0, Integer.MAX_VALUE).
                    pool.clear();
                    pool.of(addressCache);
                    final int fullBefore = decoder.decodeSubframeCalls;
                    final PageFrameMemory fullViaLeading = pool.navigateToLeadingRows(0, rows);
                    Assert.assertEquals(4, decoder.decodeLeadingCalls);
                    Assert.assertEquals(fullBefore + 1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(5, fullViaLeading.getRowCount());

                    // Re-seed partial decode on frame 0 via fresh pool, then test full-frame widen
                    // via navigateTo(0, record) AND partial sourceRowRefs (refs != 0, timestamps == 0).
                    pool.clear();
                    pool.of(addressCache);
                    decoder.activeFrame = 0;
                    decoder.sourceTsAddr = 0;
                    final PageFrameMemory p2 = pool.navigateToLeadingRows(0, 2);
                    Assert.assertEquals(5, decoder.decodeLeadingCalls);
                    Assert.assertEquals(2, p2.getRowCount());
                    Assert.assertSame(IndexReader.SourceRowResolver.NONE, p2.getSourceRowResolver());
                    decoder.sourceTsAddr = srcTsBuf;
                    // navigateTo(0, record) sees decodedRowHi=4 < 10 and widens to full frame via 3-arg decodeSubframe!
                    pool.navigateTo(0, record);
                    Assert.assertEquals(fullBefore + 2, decoder.decodeSubframeCalls);
                    record.setRowIndex(4);
                    Assert.assertEquals(1004L, record.getTimestamp(0));

                    // Exception during leading decode cleans up frameMemory and allows subsequent use.
                    pool.clear();
                    pool.of(addressCache);
                    decoder.throwOnLeading = true;
                    try {
                        pool.navigateToLeadingRows(0, 2);
                        Assert.fail("expected decode failure");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "synthetic leading decode failure");
                    } finally {
                        decoder.throwOnLeading = false;
                    }
                    // Pool remains usable after failure and re-decodes cleanly.
                    final PageFrameMemory recovered = pool.navigateToLeadingRows(0, 2);
                    Assert.assertEquals(2, recovered.getRowCount());

                    // Zero-budget pool (isAccountingEnabled() == false) with a non-empty column list.
                    final SyntheticCustomDecoder zeroBudgetDecoder = new SyntheticCustomDecoder(rows);
                    zeroBudgetDecoder.survivorsPerFrame = new int[]{5, 0, 10};
                    final CairoConfiguration zeroBudgetConfig = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return zeroBudgetDecoder;
                        }
                    };
                    try (PageFrameMemoryPool zeroBudgetPool = new PageFrameMemoryPool(zeroBudgetConfig, 0L)) {
                        zeroBudgetPool.of(addressCache);
                        final PageFrameMemory mem = zeroBudgetPool.navigateToLeadingRows(0, 2);
                        Assert.assertEquals(2, mem.getRowCount());
                        Assert.assertEquals(1000L, Unsafe.getUnsafe().getLong(mem.getPageAddress(0)));
                        Assert.assertEquals(1001L, Unsafe.getUnsafe().getLong(mem.getPageAddress(0) + Long.BYTES));
                    } finally {
                        zeroBudgetDecoder.freeData();
                    }

                    // 0-column metadata (columns.size() == 0, e.g. SELECT 1 FROM t LIMIT 2) + zero-budget pool.
                    final SyntheticCustomDecoder zeroColDecoder = new SyntheticCustomDecoder(rows);
                    zeroColDecoder.survivorsPerFrame = new int[]{5, 0, 10};
                    zeroColDecoder.columnCount = 0;
                    final CairoConfiguration zeroColConfig = new DefaultTestCairoConfiguration(root) {
                        @Override
                        public PartitionFrameDecoder newPartitionFrameDecoder() {
                            return zeroColDecoder;
                        }
                    };
                    final GenericRecordMetadata emptyMeta = new GenericRecordMetadata();
                    try (PageFrameAddressCache zeroColCache = new PageFrameAddressCache();
                         PageFrameMemoryPool zeroBudgetPool = new PageFrameMemoryPool(zeroColConfig, 0L)) {
                        final SyntheticCustomFrameCursor zeroColCursor = new SyntheticCustomFrameCursor(
                                0, new SyntheticCustomFrame(inexactState, 0, rows, 0, baseBuf, (long) rows * Long.BYTES)
                        );
                        zeroColCache.of(emptyMeta, zeroColCursor);
                        zeroColCache.add(0, zeroColCursor.next());
                        zeroBudgetPool.of(zeroColCache);
                        final PageFrameMemory zeroCol = zeroBudgetPool.navigateToLeadingRows(0, 2);
                        Assert.assertEquals(2, zeroCol.getRowCount());
                    } finally {
                        zeroColDecoder.freeData();
                    }

                    // Default PartitionFrameDecoder methods (4-arg decodeSubframe delegates to 3-arg,
                    // decodedInputRowCount returns -1 -> consumed = requestedRows).
                    decoder.useDefaultLeading = true;
                    pool.clear();
                    pool.of(addressCache);
                    final int beforeSubframe = decoder.decodeSubframeCalls;
                    final PageFrameMemory fallback = pool.navigateToLeadingRows(0, 2);
                    Assert.assertEquals(beforeSubframe + 1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(5, fallback.getRowCount());
                    // Because reportedInput was -1, consumed = requestedRows (10), so asking for 8 hits cache.
                    Assert.assertSame(fallback, pool.navigateToLeadingRows(0, 8));
                    Assert.assertEquals(beforeSubframe + 1, decoder.decodeSubframeCalls);
                }
            } finally {
                decoder.freeData();
                Unsafe.free(srcTsBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(srcRefsBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(exactState, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(inexactState, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNavigateToLeadingRowsContractViolations() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 10;
            final long state = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT);
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(state, 0, rows, 0, baseBuf, (long) rows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    pool.of(addressCache);

                    // Violation 1: decodedInputRowCount < decodedRowCount.
                    decoder.overrideDecodedRows = 4;
                    decoder.overrideConsumedInput = 3;
                    try {
                        pool.navigateToLeadingRows(0, 4);
                        Assert.fail("expected CairoException");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder consumed input row count is out of bounds");
                    }

                    // Violation 2: decodedInputRowCount > requestedRows.
                    decoder.overrideDecodedRows = 4;
                    decoder.overrideConsumedInput = 11;
                    try {
                        pool.navigateToLeadingRows(0, 4);
                        Assert.fail("expected CairoException");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder consumed input row count is out of bounds");
                    }

                    // Violation 3: decodedRowCount < maxRows && decodedInputRowCount < requestedRows.
                    decoder.overrideDecodedRows = 3;
                    decoder.overrideConsumedInput = 6;
                    try {
                        pool.navigateToLeadingRows(0, 5);
                        Assert.fail("expected CairoException");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "decoder stopped before reaching requested output rows or frame end");
                    }

                    // Every failed resource was released and the pool remains usable.
                    Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
                    decoder.overrideDecodedRows = Integer.MIN_VALUE;
                    decoder.overrideConsumedInput = -2;
                    final PageFrameMemory ok = pool.navigateToLeadingRows(0, 3);
                    Assert.assertEquals(3, ok.getRowCount());
                }
                Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNavigateToLeadingRowsWithNonZeroRowGroupLo() throws Exception {
        assertMemoryLeak(() -> {
            final int rowGroupLo = 10;
            final int rowGroupHi = 20;
            final int totalRows = 20;
            final long state = allocCustomFrameState(
                    totalRows,
                    PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT
            );
            final long baseBuf = Unsafe.malloc((long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(totalRows);
            try {
                for (int i = 0; i < totalRows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 100L + i);
                }
                decoder.survivorsPerFrame = new int[]{5};
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig, Long.MAX_VALUE)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(state, rowGroupLo, rowGroupHi, 0, baseBuf, (long) totalRows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    pool.of(addressCache);

                    // Exhaust subframe [10, 20) with maxRows=8: returns 5 survivors with consumed=10,
                    // setting decodedRowHi = rowLo + consumed = 20 == rowGroupHi.
                    final PageFrameMemory first = pool.navigateToLeadingRows(0, 8);
                    Assert.assertEquals(1, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    Assert.assertEquals(5, first.getRowCount());
                    for (int i = 0; i < 5; i++) {
                        Assert.assertEquals(1010L + i, Unsafe.getUnsafe().getLong(first.getPageAddress(0) + (long) i * Long.BYTES));
                    }

                    // Repeat calls with larger maxRows and full navigateTo(0) hit cache with 0 extra decodes.
                    Assert.assertSame(first, pool.navigateToLeadingRows(0, 9));
                    Assert.assertSame(first, pool.navigateTo(0));
                    Assert.assertEquals(1, decoder.decodeLeadingCalls);
                    Assert.assertEquals(0, decoder.decodeSubframeCalls);
                    Assert.assertEquals(5, first.getRowCount());

                    // Cold navigateToLeadingRows(0, 10) where maxRows == rowGroupHi - rowGroupLo (10)
                    // delegates directly to 3-arg decodeSubframe instead of 4-arg leading decode.
                    pool.clear();
                    pool.of(addressCache);
                    final PageFrameMemory coldFull = pool.navigateToLeadingRows(0, 10);
                    Assert.assertEquals(1, decoder.decodeLeadingCalls);
                    Assert.assertEquals(1, decoder.decodeSubframeCalls);
                    Assert.assertEquals(5, coldFull.getRowCount());
                    for (int i = 0; i < 5; i++) {
                        Assert.assertEquals(1010L + i, Unsafe.getUnsafe().getLong(coldFull.getPageAddress(0) + (long) i * Long.BYTES));
                    }
                }
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNavigateToTrailingRowsAndRecordAt() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 20;
            final long state = allocCustomFrameState(
                    rows,
                    PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT
            );
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                for (int i = 0; i < rows; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 100L + i);
                }
                decoder.survivorsPerFrame = new int[]{10};
                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);
                try (PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig, Long.MAX_VALUE);
                     PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(state, 0, rows, 0, baseBuf, (long) rows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    pool.of(addressCache);
                    record.of(cursor);

                    // 1. countRowsTrailing(0, 3) returns 3 without populating the frame cache.
                    Assert.assertEquals(3, pool.countRowsTrailing(0, 3));
                    Assert.assertEquals(1, decoder.decodeTrailingCalls);
                    Assert.assertEquals(0, decoder.lastProjectionPairCount);

                    // 2. navigateToTrailingRows(0, 3) caches a partial trailing buffer (packed at 0..2).
                    final PageFrameMemory trailing = pool.navigateToTrailingRows(0, 3);
                    Assert.assertEquals(2, decoder.decodeTrailingCalls);
                    Assert.assertEquals(3, trailing.getRowCount());
                    Assert.assertTrue(pool.isTrailingPartial(0));
                    for (int i = 0; i < 3; i++) {
                        Assert.assertEquals(1000L + (rows - 3) + i, Unsafe.getUnsafe().getLong(trailing.getPageAddress(0) + (long) i * Long.BYTES));
                    }

                    // 3. Repeat navigateToTrailingRows(0, 3) and record-binding navigateToTrailingRows(0, 3, record) hit cache!
                    Assert.assertSame(trailing, pool.navigateToTrailingRows(0, 3));
                    pool.navigateToTrailingRows(0, 3, record);
                    Assert.assertEquals(2, decoder.decodeTrailingCalls);
                    for (int i = 0; i < 3; i++) {
                        record.setRowIndex(i);
                        Assert.assertEquals(1000L + (rows - 3) + i, record.getTimestamp(0));
                    }

                    // 4. Full navigateTo(0, record) or navigateTo(0) MUST re-decode (never serve packed trailing buffer as full frame).
                    pool.navigateTo(0, record);
                    Assert.assertEquals(1, decoder.decodeSubframeCalls);
                    Assert.assertFalse(pool.isTrailingPartial(0));
                    record.setRowIndex(0);
                    Assert.assertEquals(1000L, record.getTimestamp(0));

                    // 5. After full decode is cached, navigateToTrailingRows(0, 3) hits the full buffer with 0 extra decodes.
                    final PageFrameMemory fromFull = pool.navigateToTrailingRows(0, 3);
                    Assert.assertEquals(2, decoder.decodeTrailingCalls);
                    Assert.assertEquals(10, fromFull.getRowCount());
                    Assert.assertFalse(pool.isTrailingPartial(0));
                }
                Assert.assertEquals(decoder.allocatedResources, decoder.releasedResources);
            } finally {
                decoder.freeData();
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(state, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testNullProjectionDecodesEveryColumn() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final long fullBytes = decodedParquetBytes("t");
            try (RecordCursorFactory factory = select("t");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration, Long.MAX_VALUE);
                 PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                final int frameCount = loadFrames(factory, frameCursor, addressCache);
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, null);
                Assert.assertNull(pool.getProjection());
                record.of(frameCursor);
                assertFrames(pool, record, addressCache, frameCount, null);
                Assert.assertEquals(fullBytes, pool.getCachedBytes());
            }
        });
    }

    @Test
    public void testPartitionColumnIdsOtherThanPositions() throws Exception {
        // The Parquet days of tp, converted after DROP COLUMN b, hold c, of writer index 2, at position 1:
        // the pool finds a column of a table partition by its writer index. c and c2 read the same file
        // column; tw is the native twin.
        assertMemoryLeak(() -> {
            for (String table : new String[]{"tp", "tw"}) {
                execute("CREATE TABLE " + table + " (a INT, b LONG, c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " SELECT x::INT, x * 10, (x * 100)::INT, timestamp_sequence('2024-01-01', 21_600_000_000)"
                        + " FROM long_sequence(16)");
                execute("ALTER TABLE " + table + " DROP COLUMN b");
            }
            execute("ALTER TABLE tp CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            for (String query : new String[]{
                    "SELECT c, a FROM %s",
                    "SELECT sum(c) s1, sum(c2) s2, sum(a) s3 FROM (SELECT c, c c2, a FROM %s)",
                    "SELECT c, c2, count() n FROM (SELECT c, c c2 FROM %s) ORDER BY c"
            }) {
                assertSqlCursors(query.replace("%s", "tw"), query.replace("%s", "tp"));
            }
        });
    }

    @Test
    public void testProjectionDecodesListedColumnsOnly() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // An unprojected pool caches this much for a scan of B alone, and this much for every column.
            final long payloadBytes = decodedParquetBytes("SELECT b FROM t");
            final long fullBytes = decodedParquetBytes("t");
            Assert.assertTrue("payload " + payloadBytes + ", full " + fullBytes, payloadBytes * 10 < fullBytes);
            final IntHashSet projection = columns(B);
            try (RecordCursorFactory factory = select("t");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration, Long.MAX_VALUE);
                 PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                final int frameCount = loadFrames(factory, frameCursor, addressCache);
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                Assert.assertSame(projection, pool.getProjection());
                record.of(frameCursor);
                // The record path reads B on every frame, and the other columns of a Parquet frame as NULL.
                assertFrames(pool, record, addressCache, frameCount, projection);
                Assert.assertEquals(payloadBytes, pool.getCachedBytes());
                Assert.assertEquals(2, pool.getCachedFrameCount());
                // A repeat visit hits the cache, decodes nothing more and reads the same values.
                assertFrames(pool, record, addressCache, frameCount, projection);
                Assert.assertEquals(payloadBytes, pool.getCachedBytes());
                // The flyweight path decodes B alone too.
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                for (int frameIndex = 0; frameIndex < frameCount; frameIndex++) {
                    final PageFrameMemory frameMemory = pool.navigateTo(frameIndex);
                    final boolean isParquet = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
                    Assert.assertNotEquals(0, frameMemory.getPageAddress(B));
                    Assert.assertEquals(isParquet, frameMemory.getPageAddress(A) == 0);
                    Assert.assertEquals(isParquet, frameMemory.getAuxPageAddress(MSG) == 0);
                    Assert.assertEquals(isParquet, frameMemory.hasColumnTops());
                }
                Assert.assertEquals(payloadBytes, pool.getCachedBytes());
                // The projection never changes.
                Assert.assertEquals(1, projection.size());
                Assert.assertTrue(projection.contains(B));
            }
        });
    }

    @Test
    public void testProjectionDropsAtQueryBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final long payloadBytes = decodedParquetBytes("SELECT b FROM t");
            final long fullBytes = decodedParquetBytes("t");
            final IntHashSet projection = columns(B);
            try (RecordCursorFactory factory = select("t");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration, Long.MAX_VALUE);
                 PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                final int frameCount = loadFrames(factory, frameCursor, addressCache);
                record.of(frameCursor);
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                assertFrames(pool, record, addressCache, frameCount, projection);
                Assert.assertEquals(payloadBytes, pool.getCachedBytes());
                // The next of() without a projection decodes every column again, in the same file.
                pool.of(addressCache, ParquetDecodeHint.SCATTERED);
                Assert.assertNull(pool.getProjection());
                assertFrames(pool, record, addressCache, frameCount, null);
                Assert.assertEquals(fullBytes, pool.getCachedBytes());
                // And a projection that follows an unprojected query decodes B alone.
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                assertFrames(pool, record, addressCache, frameCount, projection);
                Assert.assertEquals(payloadBytes, pool.getCachedBytes());
                pool.of(addressCache);
                Assert.assertNull(pool.getProjection());
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                pool.releaseQueryResources();
                Assert.assertNull(pool.getProjection());
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                pool.clear();
                Assert.assertNull(pool.getProjection());
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, projection);
                pool.close();
                Assert.assertNull(pool.getProjection());
            }
        });
    }

    @Test
    public void testProjectionKeepsTypeConversionsAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO c
                    SELECT x::INT, (x * 3)::VARCHAR, timestamp_sequence('2020-01-01', 86_400_000L)
                    FROM long_sequence(3_000)
                    """);
            execute("ALTER TABLE c CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-03'");
            // The Parquet days keep s as text, which a read parses to LONG, and lack n, whose rows
            // sit below its column top, as do the native day's.
            execute("ALTER TABLE c ALTER COLUMN s TYPE LONG");
            execute("ALTER TABLE c ADD COLUMN n DOUBLE");
            execute("INSERT INTO c VALUES (3_001, 9_003, '2020-01-04', 1.5)");
            try (RecordCursorFactory factory = select("c");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration, Long.MAX_VALUE);
                 PageFrameMemoryRecord record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER)) {
                final int frameCount = loadFrames(factory, frameCursor, addressCache);
                final int a = factory.getMetadata().getColumnIndex("a");
                final int s = factory.getMetadata().getColumnIndex("s");
                final int n = factory.getMetadata().getColumnIndex("n");
                record.of(frameCursor);
                // With s and n projected, s converts from the stored text and n reads as NULL below
                // its column top, while a reads as NULL on the Parquet days.
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, columns(s, n));
                long x = 0;
                for (int frameIndex = 0; frameIndex < frameCount; frameIndex++) {
                    pool.navigateTo(frameIndex, record);
                    final boolean isParquet = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
                    for (long row = 0, frameRows = addressCache.getFrameSize(frameIndex); row < frameRows; row++) {
                        x++;
                        record.setRowIndex(row);
                        Assert.assertEquals(x * 3, record.getLong(s));
                        Assert.assertEquals(isParquet ? Numbers.INT_NULL : x, record.getInt(a));
                        if (x <= 3 * ROWS_PER_DAY) {
                            Assert.assertTrue(Double.isNaN(record.getDouble(n)));
                        } else {
                            Assert.assertEquals(1.5, record.getDouble(n), 0);
                        }
                    }
                }
                Assert.assertEquals(3_001, x);
                // With a alone projected, a Parquet day reads s as NULL, with no conversion to run.
                pool.of(addressCache, ParquetDecodeHint.SCATTERED, columns(a));
                pool.navigateTo(0, record);
                record.setRowIndex(0);
                Assert.assertEquals(1, record.getInt(a));
                Assert.assertEquals(Numbers.LONG_NULL, record.getLong(s));
                Assert.assertTrue(Double.isNaN(record.getDouble(n)));
            }
        });
    }

    @Test
    public void testSharedParquetColumnReadAsTwoTypes() throws Exception {
        // A frame cursor whose column mapping gives b, a DOUBLE, the writer index of a, an INT, asks the pool to
        // read one decoded file column as two types. The pool refuses, and serves the next query.
        assertMemoryLeak(() -> {
            createTable();
            try (RecordCursorFactory factory = select("t");
                 PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
                 PageFrameAddressCache addressCache = new PageFrameAddressCache();
                 PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration)) {
                loadFrames(factory, new RemappedPageFrameCursor(frameCursor, B, A), addressCache);
                Assert.assertEquals(PartitionFormat.PARQUET, addressCache.getFrameFormat(0));
                pool.of(addressCache);
                try {
                    pool.navigateTo(0);
                    Assert.fail("the pool must not read one decoded column as two types");
                } catch (CairoException e) {
                    TestUtils.assertEquals(
                            "parquet column requested as two types [parquetColumn=0, type=INT, otherType=DOUBLE]",
                            e.getFlyweightMessage()
                    );
                }

                frameCursor.toTop();
                loadFrames(factory, frameCursor, addressCache);
                pool.of(addressCache);
                final PageFrameMemory frameMemory = pool.navigateTo(0);
                Assert.assertEquals(1, Unsafe.getInt(frameMemory.getPageAddress(A)));
                Assert.assertEquals(0.5, Unsafe.getDouble(frameMemory.getPageAddress(B)), 0);
            }
        });
    }

    @Test
    public void testSortedTieGroupOffHeapShrinkAndFree() throws Exception {
        assertMemoryLeak(() -> {
            final int mediumGroupSize = 200;
            final int smallGroupSize = 20;
            final int hugeGroupSize = 150_000; // 300,000 longs = 2.4 MB > 2 MiB retain cap
            final long retainBytes = 256L * 1024 * Long.BYTES;
            final int frame0Rows = mediumGroupSize + 2 * smallGroupSize;
            final int rows = hugeGroupSize;
            final long frame0State = allocCustomFrameState(frame0Rows, PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT);
            final long frame1State = allocCustomFrameState(rows, PartitionFrameState.WINDOW_HAS_DELTA | PartitionFrameState.WINDOW_ROW_COUNT_INEXACT);
            final long baseBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long frame0RefsBuf = Unsafe.malloc((long) frame0Rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long frame0TsBuf = Unsafe.malloc((long) frame0Rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long frame1RefsBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final long frame1TsBuf = Unsafe.malloc((long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            final SyntheticCustomDecoder decoder = new SyntheticCustomDecoder(rows);
            try {
                // Frame 0, group 1 (rows 0..199, ts=1000): unsorted positive (base) and negative (delta, bit 63 set) refs,
                // plus duplicate ref on rows 5 and 150 to exercise findNext.
                for (int i = 0; i < mediumGroupSize; i++) {
                    Unsafe.getUnsafe().putLong(baseBuf + (long) i * Long.BYTES, 100L + i);
                    Unsafe.getUnsafe().putLong(frame0TsBuf + (long) i * Long.BYTES, 1000L);
                    final long ref = (i & 1) == 0
                            ? (mediumGroupSize - i)
                            : (Long.MIN_VALUE + (mediumGroupSize - i));
                    Unsafe.getUnsafe().putLong(frame0RefsBuf + (long) i * Long.BYTES, ref);
                }
                final long dupRef = Long.MIN_VALUE + 42L;
                Unsafe.getUnsafe().putLong(frame0RefsBuf + 5L * Long.BYTES, dupRef);
                Unsafe.getUnsafe().putLong(frame0RefsBuf + 150L * Long.BYTES, dupRef);
                Unsafe.getUnsafe().putLong(frame0RefsBuf + 199L * Long.BYTES, -1L);
                Unsafe.getUnsafe().putLong(frame0RefsBuf + 0L, 0L);

                // Frame 0, group 2 (rows 200..219, ts=2000): smaller >16 group (pdqsort path).
                for (int i = 0; i < smallGroupSize; i++) {
                    final int row = mediumGroupSize + i;
                    Unsafe.getUnsafe().putLong(baseBuf + (long) row * Long.BYTES, 200L + i);
                    Unsafe.getUnsafe().putLong(frame0TsBuf + (long) row * Long.BYTES, 2000L);
                    final long ref = (i & 1) == 0 ? (smallGroupSize - i) : (-100L - i);
                    Unsafe.getUnsafe().putLong(frame0RefsBuf + (long) row * Long.BYTES, ref);
                }

                // Frame 0, group 3 (rows 220..239, ts=2500): positive refs 1..20, all below group 1's
                // sorted index-20 entry (ref=40, row=160) so searching for 40 lands at lo == count < cap.
                for (int i = 0; i < smallGroupSize; i++) {
                    final int row = mediumGroupSize + smallGroupSize + i;
                    Unsafe.getUnsafe().putLong(baseBuf + (long) row * Long.BYTES, 200L + smallGroupSize + i);
                    Unsafe.getUnsafe().putLong(frame0TsBuf + (long) row * Long.BYTES, 2500L);
                    Unsafe.getUnsafe().putLong(frame0RefsBuf + (long) row * Long.BYTES, smallGroupSize - i);
                }

                // Frame 1 (rows 0..hugeGroupSize-1, ts=3000): oversized tie group exceeding the 2 MiB retain cap.
                for (int i = 0; i < hugeGroupSize; i++) {
                    Unsafe.getUnsafe().putLong(frame1TsBuf + (long) i * Long.BYTES, 3000L);
                    final long ref = (i & 1) == 0 ? (hugeGroupSize - i) : (Long.MIN_VALUE + (hugeGroupSize - i));
                    Unsafe.getUnsafe().putLong(frame1RefsBuf + (long) i * Long.BYTES, ref);
                }

                final CairoConfiguration customConfig = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public PartitionFrameDecoder newPartitionFrameDecoder() {
                        return decoder;
                    }
                };
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                metadata.setTimestampIndex(0);

                decoder.survivorsPerFrame = new int[]{frame0Rows, hugeGroupSize, frame0Rows};
                final long tagBaseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER);
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(16 * 1024 * 1024L);
                     PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig, Long.MAX_VALUE)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(frame0State, 0, frame0Rows, 0, baseBuf, (long) frame0Rows * Long.BYTES),
                            new SyntheticCustomFrame(frame1State, 0, hugeGroupSize, 0, baseBuf, (long) hugeGroupSize * Long.BYTES),
                            new SyntheticCustomFrame(frame0State, 0, frame0Rows, 0, baseBuf, (long) frame0Rows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    addressCache.add(1, cursor.next());
                    addressCache.add(2, cursor.next());
                    pool.of(addressCache);
                    pool.setMemoryTracker(tracker);

                    decoder.activeFrame = 0;
                    decoder.sourceRefsAddr = frame0RefsBuf;
                    decoder.sourceTsAddr = frame0TsBuf;
                    final PageFrameMemory mem0 = pool.navigateTo(0);
                    final IndexReader.SourceRowResolver resolver0 = mem0.getSourceRowResolver();
                    final long usedBeforeSort = tracker.getUsed();
                    Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    // First lookup scans linearly without allocating sortedTieGroup.
                    Assert.assertEquals(0, resolver0.find(1000L, 0L));
                    Assert.assertEquals(usedBeforeSort, tracker.getUsed());
                    Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    // Second lookup into the same group allocates exact 16 * mediumGroupSize bytes off-heap.
                    final long mediumBytes = 2L * mediumGroupSize * Long.BYTES;
                    Assert.assertEquals(199, resolver0.find(1000L, -1L));
                    Assert.assertEquals(usedBeforeSort + mediumBytes, tracker.getUsed());
                    Assert.assertEquals(tagBaseline + mediumBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    // Binary search handles min/max unsigned, missing, and duplicate refs via findNext,
                    // including lo == count when count == cap (past the max unsigned entry -1L at row 199).
                    Assert.assertEquals(0, resolver0.find(1000L, 0L));
                    Assert.assertEquals(5, resolver0.find(1000L, dupRef));
                    Assert.assertEquals(150, resolver0.findNext(1000L, dupRef, 5));
                    Assert.assertEquals(-1, resolver0.findNext(1000L, dupRef, 150));
                    Assert.assertEquals(-1, resolver0.findNext(1000L, -1L, 199));
                    Assert.assertEquals(-1, resolver0.find(1000L, 999_999L));

                    // Switching to a smaller tie group inside the same frame reuses the buffer with no realloc.
                    final long reallocsBeforeSmall = Unsafe.getReallocCount();
                    final long freesBeforeSmall = Unsafe.getFreeCount();
                    Assert.assertEquals(mediumGroupSize, resolver0.find(2000L, smallGroupSize));
                    Assert.assertEquals(mediumGroupSize + 1, resolver0.find(2000L, -101L));
                    Assert.assertEquals(reallocsBeforeSmall, Unsafe.getReallocCount());
                    Assert.assertEquals(freesBeforeSmall, Unsafe.getFreeCount());
                    Assert.assertEquals(usedBeforeSort + mediumBytes, tracker.getUsed());
                    Assert.assertEquals(mediumGroupSize + 19, resolver0.find(2000L, -119L));
                    Assert.assertEquals(-1, resolver0.find(2000L, 999_999L));

                    // Group 3 (count=20 < cap=200) leaves group 1's sorted entry (ref=40, row=160) at
                    // index 20; searching for 40 hits lo == count < cap and must return -1, not stale row 160.
                    Assert.assertEquals(mediumGroupSize + smallGroupSize, resolver0.find(2500L, smallGroupSize));
                    Assert.assertEquals(mediumGroupSize + 2 * smallGroupSize - 1, resolver0.find(2500L, 1L));
                    Assert.assertEquals(-1, resolver0.find(2500L, 40L));
                    Assert.assertEquals(reallocsBeforeSmall, Unsafe.getReallocCount());

                    // Navigating to another frame with a group under the retain cap reuses the same shared buffer with no realloc.
                    decoder.activeFrame = 2;
                    decoder.sourceRefsAddr = frame0RefsBuf;
                    decoder.sourceTsAddr = frame0TsBuf;
                    final IndexReader.SourceRowResolver resolver2 = pool.navigateTo(2).getSourceRowResolver();
                    Assert.assertEquals(tagBaseline + mediumBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                    final long reallocsBeforeFrame2 = Unsafe.getReallocCount();
                    final long freesBeforeFrame2 = Unsafe.getFreeCount();
                    Assert.assertEquals(mediumGroupSize, resolver2.find(2000L, smallGroupSize));
                    Assert.assertEquals(mediumGroupSize + 1, resolver2.find(2000L, -101L));
                    Assert.assertEquals(reallocsBeforeFrame2, Unsafe.getReallocCount());
                    Assert.assertEquals(freesBeforeFrame2, Unsafe.getFreeCount());
                    Assert.assertEquals(tagBaseline + mediumBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    // An oversized tie group grows above the 2 MiB cap, then shrinks back to the cap on frame switch.
                    decoder.activeFrame = 1;
                    decoder.sourceRefsAddr = frame1RefsBuf;
                    decoder.sourceTsAddr = frame1TsBuf;
                    final IndexReader.SourceRowResolver resolver1 = pool.navigateTo(1).getSourceRowResolver();
                    final long hugeBytes = 2L * hugeGroupSize * Long.BYTES;
                    Assert.assertEquals(0, resolver1.find(3000L, hugeGroupSize));
                    Assert.assertEquals(1, resolver1.find(3000L, Long.MIN_VALUE + (hugeGroupSize - 1)));
                    Assert.assertEquals(tagBaseline + hugeBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                    Assert.assertEquals(hugeGroupSize - 1, resolver1.find(3000L, Long.MIN_VALUE + 1));

                    // Switching back to frame 0 shrinks the shared buffer to the 2 MiB retain cap.
                    decoder.activeFrame = 0;
                    final IndexReader.SourceRowResolver resolver0Again = pool.navigateTo(0).getSourceRowResolver();
                    Assert.assertEquals(tagBaseline + retainBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    // Subsequent small tie group reuses the retained 2 MiB buffer without reallocating.
                    final long reallocsAfterShrink = Unsafe.getReallocCount();
                    Assert.assertEquals(mediumGroupSize, resolver0Again.find(2000L, smallGroupSize));
                    Assert.assertEquals(mediumGroupSize + 1, resolver0Again.find(2000L, -101L));
                    Assert.assertEquals(reallocsAfterShrink, Unsafe.getReallocCount());
                    Assert.assertEquals(tagBaseline + retainBytes, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                    // releaseDecodedFrameBuffers() frees the shared buffer completely.
                    pool.releaseDecodedFrameBuffers();
                    Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                }
                Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));

                // Tight MemoryTracker rejects sortTieGroup allocation without leaking or corrupting state.
                try (LimitedMemoryTracker tightTracker = new LimitedMemoryTracker(16 * 1024 * 1024L);
                     PageFrameAddressCache addressCache = new PageFrameAddressCache();
                     PageFrameMemoryPool pool = new PageFrameMemoryPool(customConfig, Long.MAX_VALUE)) {
                    final SyntheticCustomFrameCursor cursor = new SyntheticCustomFrameCursor(
                            new SyntheticCustomFrame(frame0State, 0, frame0Rows, 0, baseBuf, (long) frame0Rows * Long.BYTES)
                    );
                    addressCache.of(metadata, cursor);
                    addressCache.add(0, cursor.next());
                    pool.of(addressCache);
                    pool.setMemoryTracker(tightTracker);

                    decoder.activeFrame = 0;
                    decoder.sourceRefsAddr = frame0RefsBuf;
                    decoder.sourceTsAddr = frame0TsBuf;
                    final IndexReader.SourceRowResolver resolver = pool.navigateTo(0).getSourceRowResolver();
                    tightTracker.setLimit(tightTracker.getUsed() + 1024L);

                    Assert.assertEquals(0, resolver.find(1000L, 0L));
                    try {
                        resolver.find(1000L, -1L);
                        Assert.fail("expected memory limit exception");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                    Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
                }
                Assert.assertEquals(tagBaseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_INDEX_READER));
            } finally {
                decoder.freeData();
                Unsafe.free(frame1TsBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(frame1RefsBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(frame0TsBuf, (long) frame0Rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(frame0RefsBuf, (long) frame0Rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(baseBuf, (long) rows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(frame1State, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(frame0State, customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    // Reads every row of every frame through the record path, which binds the record to each frame,
    // and checks every column: a column outside the projection reads as NULL on a Parquet frame.
    private static void assertFrames(
            PageFrameMemoryPool pool,
            PageFrameMemoryRecord record,
            PageFrameAddressCache addressCache,
            int frameCount,
            IntHashSet projection
    ) {
        long x = 0;
        for (int frameIndex = 0; frameIndex < frameCount; frameIndex++) {
            pool.navigateTo(frameIndex, record);
            final boolean isParquet = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
            for (long row = 0, frameRows = addressCache.getFrameSize(frameIndex); row < frameRows; row++) {
                x++;
                record.setRowIndex(row);
                final boolean isAProjected = !isParquet || projection == null || projection.contains(A);
                final boolean isBProjected = !isParquet || projection == null || projection.contains(B);
                final boolean isMsgProjected = !isParquet || projection == null || projection.contains(MSG);
                Assert.assertEquals(isAProjected ? x : Numbers.INT_NULL, record.getInt(A));
                if (isBProjected) {
                    Assert.assertEquals(x * 0.5, record.getDouble(B), 0);
                } else {
                    Assert.assertTrue(Double.isNaN(record.getDouble(B)));
                }
                final Utf8Sequence msg = record.getVarcharA(MSG);
                if (isMsgProjected) {
                    Assert.assertNotNull(msg);
                    TestUtils.assertEquals(Long.toString(x), msg.toString().substring(0, Long.toString(x).length()));
                    Assert.assertEquals(300, msg.size());
                } else {
                    Assert.assertNull(msg);
                }
            }
        }
        Assert.assertEquals(3 * ROWS_PER_DAY, x);
    }

    private static IntHashSet columns(int... columnIndexes) {
        final IntHashSet set = new IntHashSet();
        for (int columnIndex : columnIndexes) {
            set.add(columnIndex);
        }
        return set;
    }

    private static void createTable() throws Exception {
        // msg is 300 bytes of text a row that compress well, so a Parquet row group decodes it to a
        // 16-byte slice entry a row and to the decompressed pages that the entries point into.
        execute("CREATE TABLE t (a INT, b DOUBLE, msg VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t
                SELECT x::INT, x * 0.5, rpad(x::VARCHAR, 300, ' compressible log line'), timestamp_sequence('2020-01-01', 86_400_000L)
                FROM long_sequence(3_000)
                """);
        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2020-01-03'");
    }

    // Decodes every Parquet frame of the scan whole into an unprojected pool, and returns the bytes
    // that the pool's budget counts for them.
    private static long decodedParquetBytes(String scan) throws Exception {
        try (RecordCursorFactory factory = select(scan);
             PageFrameCursor frameCursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC);
             PageFrameAddressCache addressCache = new PageFrameAddressCache();
             PageFrameMemoryPool pool = new PageFrameMemoryPool(configuration, Long.MAX_VALUE)) {
            final int frameCount = loadFrames(factory, frameCursor, addressCache);
            pool.of(addressCache, ParquetDecodeHint.SCATTERED);
            for (int frameIndex = 0; frameIndex < frameCount; frameIndex++) {
                if (addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET) {
                    pool.navigateTo(frameIndex);
                }
            }
            Assert.assertEquals(2, pool.getCachedFrameCount());
            return pool.getCachedBytes();
        }
    }

    private static int loadFrames(RecordCursorFactory factory, PageFrameCursor frameCursor, PageFrameAddressCache addressCache) {
        addressCache.of(factory.getMetadata(), frameCursor);
        int frameCount = 0;
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            addressCache.add(frameCount++, frame);
        }
        return frameCount;
    }

    private static final int CUSTOM_HEADER_LONGS = 13;

    private static long allocCustomFrameState(long rows, long flags) {
        final long addr = Unsafe.malloc(customFrameStateBytes(), MemoryTag.NATIVE_DEFAULT);
        final long summaries = addr + CUSTOM_HEADER_LONGS * Long.BYTES;
        Unsafe.getUnsafe().putLong(addr, summaries);
        Unsafe.getUnsafe().putLong(addr + Long.BYTES, 1);
        Unsafe.getUnsafe().putLong(addr + 2 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(addr + 3 * Long.BYTES, 1);
        Unsafe.getUnsafe().putLong(addr + 4 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(addr + 5 * Long.BYTES, rows);
        for (int cell = 6; cell < CUSTOM_HEADER_LONGS; cell++) {
            Unsafe.getUnsafe().putLong(addr + cell * Long.BYTES, 0);
        }
        Unsafe.getUnsafe().putLong(summaries, rows);
        Unsafe.getUnsafe().putLong(summaries + Long.BYTES, 0);
        Unsafe.getUnsafe().putLong(summaries + 2 * Long.BYTES, rows);
        Unsafe.getUnsafe().putLong(summaries + 3 * Long.BYTES, flags);
        return addr;
    }

    private static long customFrameStateBytes() {
        return (CUSTOM_HEADER_LONGS + PartitionFrameState.SUMMARY_LONGS) * Long.BYTES;
    }

    private static class SyntheticCustomDecoder implements PartitionFrameDecoder {
        static final long WINDOW_CHARGE_BYTES = 1024L;
        private final DirectLongList viewBuf = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT);
        private final int totalRows;
        int activeFrame;
        int allocatedResources;
        boolean chargeCountBuffers;
        boolean chargePreparedWindow;
        int columnCount = 1;
        int decodeLeadingCalls;
        int decodeSubframeCalls;
        int decodeTrailingCalls;
        long lastMemoryTrackerAddress;
        int lastPrimaryColumnCount = -1;
        int lastProjectionPairCount = -1;
        int overrideConsumedInput = -2;
        int overrideDecodedRows = Integer.MIN_VALUE;
        int releaseWindowCalls;
        int releasedResources;
        boolean returnZeroResource;
        long sourceRefsAddr;
        long sourceTsAddr;
        int[] survivorsPerFrame;
        boolean throwOnLeading;
        boolean throwOnPrepareWindow;
        boolean throwOnSubframe;
        boolean throwOnTrailing;
        boolean useDefaultLeading;
        private long chargedWindowTrackerAddr;
        private long dataAddr;
        private int lastConsumedInput = -1;
        private int lastDecodedRows;
        private long nextResource = 1;

        SyntheticCustomDecoder(int totalRows) {
            this.totalRows = totalRows;
            this.lastDecodedRows = totalRows;
            this.dataAddr = Unsafe.malloc((long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < totalRows; i++) {
                Unsafe.getUnsafe().putLong(dataAddr + (long) i * Long.BYTES, 1000L + i);
            }
        }

        @Override
        public void bind(long state) {
            if (viewBuf.getAddress() == 0) {
                viewBuf.reopen();
            }
        }

        @Override
        public void close() {
            releaseWindowCharge();
            viewBuf.close();
        }

        void freeData() {
            releaseWindowCharge();
            viewBuf.close();
            if (dataAddr != 0) {
                Unsafe.free(dataAddr, (long) totalRows * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                dataAddr = 0;
            }
        }

        @Override
        public long decodeFilteredSubframe(
                RowGroupBuffers buffers,
                int columnOffset,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi) {
            if (throwOnSubframe) {
                throw CairoException.nonCritical().put("synthetic subframe decode failure");
            }
            decodeSubframeCalls++;
            final int survivors = survivorsPerFrame != null ? survivorsPerFrame[activeFrame] : totalRows;
            lastDecodedRows = overrideDecodedRows != Integer.MIN_VALUE ? overrideDecodedRows : Math.min(survivors, rowHi - rowLo);
            lastConsumedInput = -1;
            return install(buffers, rowLo, lastDecodedRows);
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows) {
            if (useDefaultLeading) {
                return PartitionFrameDecoder.super.decodeSubframe(buffers, rowLo, rowHi, maxRows);
            }
            if (throwOnLeading) {
                throw CairoException.nonCritical().put("synthetic leading decode failure");
            }
            decodeLeadingCalls++;
            final int requested = rowHi - rowLo;
            final int survivors = survivorsPerFrame != null ? survivorsPerFrame[activeFrame] : totalRows;
            final int kept = Math.min(survivors, maxRows);
            lastDecodedRows = overrideDecodedRows != Integer.MIN_VALUE ? overrideDecodedRows : kept;
            if (overrideConsumedInput >= -1) {
                lastConsumedInput = overrideConsumedInput;
            } else {
                // Simulate 2:1 dedup until frame end.
                lastConsumedInput = kept < maxRows ? requested : Math.min(requested, kept * 2);
            }
            return install(buffers, rowLo, lastDecodedRows);
        }

        @Override
        public long decodeTrailingSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows, boolean retainRuns) {
            if (throwOnTrailing) {
                throw CairoException.nonCritical().put("synthetic trailing decode failure");
            }
            decodeTrailingCalls++;
            final int requested = rowHi - rowLo;
            final int survivors = survivorsPerFrame != null ? survivorsPerFrame[activeFrame] : totalRows;
            final int kept = Math.min(survivors, maxRows);
            lastDecodedRows = kept;
            lastConsumedInput = kept < maxRows ? requested : Math.min(requested, kept * 2);
            return install(buffers, rowHi - kept, kept);
        }

        @Override
        public long decodedInputRowCount(long resource) {
            if (useDefaultLeading) {
                return PartitionFrameDecoder.super.decodedInputRowCount(resource);
            }
            return lastConsumedInput;
        }

        @Override
        public long decodedRowCount(long resource) {
            return lastDecodedRows;
        }

        @Override
        public long materializeRemaining(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void prepareWindow(
                int windowIndex,
                DirectIntList projectionPairs,
                int primaryColumnCount,
                long baseViewsAddress,
                int baseViewCount,
                long baseDedupSortVersion,
                long memoryTrackerAddress
        ) {
            if (throwOnPrepareWindow) {
                throw CairoException.nonCritical().put("synthetic prepareWindow failure");
            }
            releaseWindowCharge();
            if (chargePreparedWindow && memoryTrackerAddress != 0) {
                Unsafe.getUnsafe().getAndAddLong(null, memoryTrackerAddress + Unsafe.MEMORY_TRACKER_USED_OFFSET, WINDOW_CHARGE_BYTES);
                chargedWindowTrackerAddr = memoryTrackerAddress;
            }
            lastPrimaryColumnCount = primaryColumnCount;
            lastProjectionPairCount = (int) (projectionPairs.size() / 2);
            lastMemoryTrackerAddress = memoryTrackerAddress;
        }

        @Override
        public void releaseDecodeResource(long resource) {
            releasedResources++;
        }

        @Override
        public void releaseWindow() {
            releaseWindowCharge();
            releaseWindowCalls++;
        }

        private void releaseWindowCharge() {
            if (chargedWindowTrackerAddr != 0) {
                Unsafe.getUnsafe().getAndAddLong(null, chargedWindowTrackerAddr + Unsafe.MEMORY_TRACKER_USED_OFFSET, -WINDOW_CHARGE_BYTES);
                chargedWindowTrackerAddr = 0;
            }
        }

        @Override
        public long sourceRowRefsAddress(long resource) {
            return lastDecodedRows > 0 ? sourceRefsAddr : 0;
        }

        @Override
        public long sourceRowTimestampsAddress(long resource) {
            return lastDecodedRows > 0 ? sourceTsAddr : 0;
        }

        private long install(RowGroupBuffers buffers, int rowLo, int count) {
            if (returnZeroResource) {
                return 0;
            }
            allocatedResources++;
            if (columnCount > 0 && (lastProjectionPairCount != 0 || chargeCountBuffers)) {
                viewBuf.clear();
                final int cols = lastProjectionPairCount > 0 ? lastProjectionPairCount : columnCount;
                for (int c = 0; c < cols; c++) {
                    viewBuf.add(count > 0 ? dataAddr + (long) rowLo * Long.BYTES : 0);
                    viewBuf.add((long) count * Long.BYTES);
                    viewBuf.add(0);
                    viewBuf.add(0);
                }
                buffers.installExternalColumnViews(0, viewBuf.getAddress(), cols);
            }
            return nextResource++;
        }
    }

    private static class SyntheticCustomFrame implements PageFrame {
        private final long baseAddr;
        private final long baseSize;
        private final int columnCount;
        private final long partitionHi;
        private final long partitionLo;
        private final long rowCountLo;
        private final long state;

        SyntheticCustomFrame(long state, long partitionLo, long partitionHi, long rowCountLo, long baseAddr, long baseSize) {
            this(state, partitionLo, partitionHi, rowCountLo, baseAddr, baseSize, 1);
        }

        SyntheticCustomFrame(long state, long partitionLo, long partitionHi, long rowCountLo, long baseAddr, long baseSize, int columnCount) {
            this.state = state;
            this.partitionLo = partitionLo;
            this.partitionHi = partitionHi;
            this.rowCountLo = rowCountLo;
            this.baseAddr = baseAddr;
            this.baseSize = baseSize;
            this.columnCount = columnCount;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return 0;
        }

        @Override
        public long getAuxPageSize(int columnIndex) {
            return 0;
        }

        @Override
        public int getColumnCount() {
            return columnCount;
        }

        @Override
        public byte getFormat() {
            return PartitionFormat.NATIVE;
        }

        @Override
        public IndexReader getIndexReader(int columnIndex, int direction) {
            return null;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return columnIndex >= 0 && columnIndex < columnCount ? baseAddr : 0;
        }

        @Override
        public long getPageSize(int columnIndex) {
            return columnIndex >= 0 && columnIndex < columnCount ? baseSize : 0;
        }

        @Override
        public int getParquetRowGroup() {
            return 0;
        }

        @Override
        public int getParquetRowGroupHi() {
            return (int) partitionHi;
        }

        @Override
        public int getParquetRowGroupLo() {
            return (int) partitionLo;
        }

        @Override
        public long getPartitionFrameState() {
            return state;
        }

        @Override
        public long getPartitionHi() {
            return partitionHi;
        }

        @Override
        public int getPartitionIndex() {
            return 0;
        }

        @Override
        public long getPartitionLo() {
            return partitionLo;
        }

        @Override
        public long getRowCountLo() {
            return rowCountLo;
        }
    }

    private static class SyntheticCustomFrameCursor implements PageFrameCursor {
        private final ColumnMapping columnMapping = new ColumnMapping();
        private final PageFrame[] frames;
        private int index;

        SyntheticCustomFrameCursor(PageFrame... frames) {
            this(1, frames);
        }

        SyntheticCustomFrameCursor(int columnCount, PageFrame... frames) {
            this.frames = frames;
            for (int c = 0; c < columnCount; c++) {
                columnMapping.addColumn(c, c, c);
            }
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
        }

        @Override
        public void close() {
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return columnMapping;
        }

        @Override
        public long getRemainingRowsInInterval() {
            return 0;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public boolean hasCustomFrames() {
            return true;
        }

        @Override
        public boolean isExternal() {
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            if (index >= frames.length) {
                return null;
            }
            return frames[index++];
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public boolean supportsSizeCalculation() {
            return false;
        }

        @Override
        public void toTop() {
            index = 0;
        }
    }

    // Reports the writer index of one column of its base cursor for another column.
    private static class RemappedPageFrameCursor implements PageFrameCursor {
        private final PageFrameCursor base;
        private final ColumnMapping columnMapping = new ColumnMapping();

        RemappedPageFrameCursor(PageFrameCursor base, int columnIndex, int columnIndexOfWriterIndex) {
            this.base = base;
            final ColumnMapping baseMapping = base.getColumnMapping();
            for (int i = 0, n = baseMapping.getColumnCount(); i < n; i++) {
                final int writerIndex = baseMapping.getWriterIndex(i == columnIndex ? columnIndexOfWriterIndex : i);
                columnMapping.addColumn(baseMapping.getColumnIndex(i), writerIndex, writerIndex);
            }
        }

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
            base.calculateSize(counter);
        }

        @Override
        public void close() {
            // the test closes the base cursor
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return columnMapping;
        }

        @Override
        public long getRemainingRowsInInterval() {
            return base.getRemainingRowsInInterval();
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return base.getSymbolTable(columnIndex);
        }

        @Override
        public boolean isExternal() {
            return base.isExternal();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return base.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            return base.next(skipTarget);
        }

        @Override
        public long size() {
            return base.size();
        }

        @Override
        public boolean supportsSizeCalculation() {
            return base.supportsSizeCalculation();
        }

        @Override
        public void toTop() {
            base.toTop();
        }
    }
}
