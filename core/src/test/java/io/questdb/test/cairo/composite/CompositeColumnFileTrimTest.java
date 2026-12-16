/*******************************************************************************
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

package io.questdb.test.cairo.composite;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * A merge-append plan grows each column file once, up front, to the extent the whole plan can reach. The forecast
 * sizes every dedup merge, so a fixed-width file gets exactly the rows the merge writes, but the var-size data of the
 * rows the dedup drops is still reserved. The column frames the plan writes through give back what nobody wrote when
 * they close, so the partition does not carry the over-estimate on disk until something rewrites it. The trim of a
 * fixed-width file, which a column top can leave over-reserved, is pinned in {@link O3PartitionCompactionTest}.
 * <p>
 * The dedup fixture is a merge whose every incoming row replaces one the piece holds, with a different value: the
 * merge writes only the piece's rows. 20,000 rows of the narrowest column are 160,000 bytes, more than a 64KiB page on
 * Windows, so an over-estimate cannot hide in the page-rounded slack of the last allocation.
 */
public class CompositeColumnFileTrimTest extends AbstractCairoTest {
    private static final String REPLAY = "INSERT INTO x SELECT x + 100_000, 'abc', timestamp_sequence('2024-01-01T01:00:00', 1_000_000L) FROM long_sequence(20_000)";

    /**
     * A dedup merge the forecast sized reserves the rows it writes, not the piece's rows plus the incoming ones: with
     * the trim refused, as on Windows while the partition is mapped, an over-estimate would stay on disk.
     */
    @Test
    public void testDedupMergeReservesOnlyRowsItWritesWhenTrimIsRefused() throws Exception {
        final WindowsMappedTruncateFacade ff = new WindowsMappedTruncateFacade();
        assertMemoryLeak(ff, () -> assertDedupMergeFileLengths(false, ff));
    }

    @Test
    public void testDedupMergeTrimsUnwrittenReservation() throws Exception {
        assertMemoryLeak(() -> assertDedupMergeFileLengths(false, null));
    }

    @Test
    public void testDedupMergeTrimsUnwrittenReservationWithMixedIo() throws Exception {
        assertMemoryLeak(() -> assertDedupMergeFileLengths(true, null));
    }

    @Test
    public void testFullyDuplicateCommitLeavesFilesUntouched() throws Exception {
        assertMemoryLeak(() -> assertFullyDuplicateCommitLeavesFilesUntouched(false, false, false, false));
    }

    @Test
    public void testFullyDuplicateCommitLeavesFilesUntouchedOnCompositePartitions() throws Exception {
        assertMemoryLeak(() -> assertFullyDuplicateCommitLeavesFilesUntouched(false, false, true, false));
    }

    @Test
    public void testFullyDuplicateCommitLeavesFilesUntouchedOnIndexedTable() throws Exception {
        assertMemoryLeak(() -> assertFullyDuplicateCommitLeavesFilesUntouched(false, true, false, false));
    }

    @Test
    public void testFullyDuplicateCommitLeavesFilesUntouchedWhenTrimIsRefused() throws Exception {
        assertMemoryLeak(new WindowsMappedTruncateFacade(), () -> assertFullyDuplicateCommitLeavesFilesUntouched(false, false, false, true));
    }

    @Test
    public void testFullyDuplicateCommitLeavesFilesUntouchedWithMixedIo() throws Exception {
        assertMemoryLeak(() -> assertFullyDuplicateCommitLeavesFilesUntouched(true, false, false, false));
    }

    /**
     * Windows refuses to shorten a file while any view of it is mapped, and a reader of the partition maps its column
     * files. The trim is best-effort: the refused bytes stay, exactly as they did before files were trimmed, and the
     * close and the commits after it go on.
     */
    @Test
    public void testRefusedTrimLeavesTheFileUsable() throws Exception {
        final WindowsMappedTruncateFacade ff = new WindowsMappedTruncateFacade();
        assertMemoryLeak(ff, () -> {
            engine.resetFrameFactory();
            createDedupDay();
            try (TableReader reader = engine.getReader("x")) {
                reader.openPartition(0);
                execute(REPLAY);
                drainWalQueue();
                engine.releaseAllWriters();
                Assert.assertTrue("no trim was refused under a mapped reader", ff.getRefusedTruncateCount() > 0);
            }
            final TableToken token = engine.verifyTableName("x");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            execute(REPLAY.replace("x + 100_000", "x + 200_000"));
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT count() c, sum(v) s, count_distinct(s) d FROM x")
                    .noRandomAccess()
                    .expectSize()
                    .returns("c\ts\td\n40001\t4728020000\t1\n");
        });
    }

    /**
     * The file holds the page-rounded {@code liveBytes}. A file the plan reserved exactly for has that length
     * everywhere; one it over-reserved for has it once the trim gives the rest back, which Windows refuses while any
     * view of the file is mapped, as the read-only frame the writer caches over the partition maps these same files.
     */
    private static void assertFileLength(FilesFacade ff, Path partitionPath, String fileName, long liveBytes, boolean isReservedExactly) {
        final int plen = partitionPath.size();
        try {
            final long length = ff.length(partitionPath.concat(fileName).$());
            if (isReservedExactly || !Os.isWindows()) {
                Assert.assertEquals(fileName + " kept bytes nobody wrote [liveBytes=" + liveBytes + ']',
                        Files.ceilPageSize(liveBytes), length);
            } else {
                Assert.assertTrue(fileName + " is shorter than its rows [length=" + length + ", liveBytes=" + liveBytes + ']',
                        length >= liveBytes);
            }
        } finally {
            partitionPath.trimTo(plen);
        }
    }

    private static void createDedupDay() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
        // The merge leaves as many dead rows as live ones; nothing may fold them away before the files are looked at.
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
        execute("CREATE TABLE x (v LONG, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts)");
        execute("INSERT INTO x SELECT x, 'abc', timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(40_000)");
        execute("INSERT INTO x VALUES (0, 'abc', '2024-01-03')");
        drainWalQueue();
    }

    private static TreeMap<String, Long> partitionFileLengths(TableToken token, boolean isGeometryIgnored) throws IOException {
        final TreeMap<String, Long> lengths = new TreeMap<>();
        final java.nio.file.Path tableDir = Paths.get(configuration.getDbRoot(), token.getDirName());
        try (Stream<java.nio.file.Path> files = java.nio.file.Files.walk(tableDir)) {
            files.filter(java.nio.file.Files::isRegularFile)
                    .filter(f -> f.getParent().getFileName().toString().startsWith("2024-"))
                    .filter(f -> !isGeometryIgnored || !f.getFileName().toString().startsWith("_geometry"))
                    .forEach(f -> lengths.put(tableDir.relativize(f).toString(), f.toFile().length()));
        }
        Assert.assertFalse(lengths.isEmpty());
        return lengths;
    }

    private static void setPartitionPath(Path path, TableReader reader, TableToken token) {
        path.of(configuration.getDbRoot()).concat(token.getDirName());
        TableUtils.setPathForNativePartition(
                path,
                reader.getMetadata().getTimestampType(),
                reader.getPartitionedBy(),
                reader.getPartitionTimestampByIndex(0),
                reader.getTxFile().getPartitionNameTxn(0)
        );
    }

    private void assertDedupMergeFileLengths(boolean isMixedIo, WindowsMappedTruncateFacade refusingFacade) throws Exception {
        node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, isMixedIo);
        // Pooled frame columns capture the FilesFacade they were built with; start from a fresh pool.
        engine.resetFrameFactory();
        createDedupDay();
        final TableToken token = engine.verifyTableName("x");
        if (refusingFacade != null) {
            try (TableReader reader = engine.getReader(token)) {
                reader.openPartition(0);
                execute(REPLAY);
                drainWalQueue();
                engine.releaseAllWriters();
            }
            Assert.assertTrue("no trim was refused under a mapped reader", refusingFacade.getRefusedTruncateCount() > 0);
        } else {
            execute(REPLAY);
            drainWalQueue();
            // Closes the writer, and with it every frame it kept open across commits.
            engine.releaseAllWriters();
        }

        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
        try (TableReader reader = engine.getReader(token); Path path = new Path()) {
            // The fixture, not the fix: a composite day whose plan merged in place.
            Assert.assertTrue(reader.getTxFile().isPartitionComposite(0));
            final long e = reader.getGeometry().getE(0);
            Assert.assertTrue("the merge did not write at the tail [e=" + e + ']', e > 40_000);
            setPartitionPath(path, reader, token);
            final FilesFacade ff = configuration.getFilesFacade();
            assertFileLength(ff, path, "v.d", e * Long.BYTES, true);
            assertFileLength(ff, path, "ts.d", e * Long.BYTES, true);
            // STRING: an N+1 aux vector of 8-byte offsets, and 4 + 2 * 3 data bytes per 'abc'.
            assertFileLength(ff, path, "s.i", (e + 1) * Long.BYTES, true);
            if (refusingFacade == null) {
                assertFileLength(ff, path, "s.d", e * 10, false);
            }
        }
        assertQuery("SELECT count() c, sum(v) s, count_distinct(s) d FROM x")
                .noRandomAccess()
                .expectSize()
                .returns("c\ts\td\n40001\t2728020000\t1\n");
    }

    /**
     * Three hourly partitions, the last one included, through a frame cache of two: a commit whose every row matches a
     * stored one, values included, must leave every file of every partition as it was, as the non-composite path does.
     * A composite partition appends a geometry record on every commit, so its {@code _geometry} files are left out.
     */
    private void assertFullyDuplicateCommitLeavesFilesUntouched(
            boolean isMixedIo,
            boolean isIndexed,
            boolean isComposite,
            boolean isTrimRefused
    ) throws Exception {
        node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, isMixedIo);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, 2);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
        engine.resetFrameFactory();
        execute("CREATE TABLE x (v LONG, i INT, s STRING, vc VARCHAR, sym SYMBOL" + (isIndexed ? " INDEX" : "")
                + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, vc)");
        final String insert = """
                INSERT INTO x
                SELECT x + %d, x::INT, 'str' || x, 'vc-' || x, 'sym' || (x %% 7), timestamp_sequence('2024-01-01', 1_000_000L)
                FROM long_sequence(9_000)
                """;
        execute(String.format(insert, 0));
        drainWalQueue();
        long vOffset = 0;
        if (isComposite) {
            // Every row replaced with another value: each partition merges in place and turns composite.
            vOffset = 1_000_000;
            execute(String.format(insert, vOffset));
            drainWalQueue();
        }
        final TableToken token = engine.verifyTableName("x");
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals(3, reader.getPartitionCount());
            for (int p = 0; p < 3; p++) {
                Assert.assertEquals(isComposite, reader.getTxFile().isPartitionComposite(p));
            }
        }
        final TreeMap<String, Long> before = partitionFileLengths(token, isComposite);
        final String expected = "c\tv\ti\tvc\tsym\n9000\t" + (40_504_500L + 9_000 * vOffset) + "\t40504500\t9000\t7\n";
        for (int i = 0; i < 2; i++) {
            if (isTrimRefused) {
                // A reader maps every partition, so the facade refuses to shorten any of their files.
                try (TableReader reader = engine.getReader(token)) {
                    for (int p = 0; p < 3; p++) {
                        reader.openPartition(p);
                    }
                    execute(String.format(insert, vOffset));
                    drainWalQueue();
                }
            } else {
                execute(String.format(insert, vOffset));
                drainWalQueue();
            }
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            Assert.assertEquals("duplicate commit " + i, before, partitionFileLengths(token, isComposite));
        }
        engine.releaseAllWriters();
        Assert.assertEquals(before, partitionFileLengths(token, isComposite));
        assertQuery("SELECT count() c, sum(v) v, sum(i) i, count_distinct(vc) vc, count_distinct(sym) sym FROM x")
                .noRandomAccess()
                .expectSize()
                .returns(expected);
    }
}
